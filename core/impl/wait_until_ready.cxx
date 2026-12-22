/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2026-Present Couchbase, Inc.
 *
 *   Licensed under the Apache License, Version 2.0 (the "License");
 *   you may not use this file except in compliance with the License.
 *   You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 *   Unless required by applicable law or agreed to in writing, software
 *   distributed under the License is distributed on an "AS IS" BASIS,
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *   See the License for the specific language governing permissions and
 *   limitations under the License.
 */

#include "wait_until_ready.hxx"

#include "core/diagnostics.hxx"
#include "core/impl/internal_error_context.hxx"
#include "core/logger/logger.hxx"
#include "core/logger/redaction.hxx"
#include "core/topology/configuration.hxx"
#include "with_bucket_config_or_timeout.hxx"

#include <couchbase/best_effort_retry_strategy.hxx>
#include <couchbase/error.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/fmt/retry_reason.hxx>
#include <couchbase/retry_reason.hxx>

#include <asio/post.hpp>
#include <asio/steady_timer.hpp>
#include <spdlog/fmt/bundled/format.h>
#include <tao/json/value.hpp>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <utility>

namespace couchbase::core::impl
{
namespace
{
// The SDK refreshes the cluster map on its own interval (2.5s by default), so a freshly created
// bucket's vbucket map will not change faster than that regardless; a short poll just keeps latency
// low once it does.
constexpr std::chrono::milliseconds poll_interval{ 100 };

auto
health_status_name(protostellar_health_status status) -> std::string_view
{
  switch (status) {
    case protostellar_health_status::serving:
      return "SERVING";
    case protostellar_health_status::not_serving:
      return "NOT_SERVING";
    case protostellar_health_status::service_unknown:
      return "SERVICE_UNKNOWN";
    case protostellar_health_status::unknown:
    default:
      return "UNKNOWN";
  }
}

auto
data_node_count(const topology::configuration& config) -> std::uint32_t
{
  return static_cast<std::uint32_t>(
    std::count_if(config.nodes.begin(), config.nodes.end(), [](const auto& node) {
      return node.services_plain.key_value.has_value() || node.services_tls.key_value.has_value();
    }));
}
} // namespace

// online   : every requested service has at least one endpoint and ALL of them are ok.
// degraded : every requested service has at least one endpoint that is ok.
// When no services were requested we consider whatever the report contains; an empty report
// (nothing pinged back yet) is treated as not-ready.
auto
ping_predicate_satisfied(const diag::ping_result& report,
                         couchbase::cluster_state state,
                         const std::set<service_type>& requested) -> bool
{
  const auto& endpoints = report.services;

  std::set<service_type> services = requested;
  if (services.empty()) {
    for (const auto& [service, reports] : endpoints) {
      services.insert(service);
    }
    if (services.empty()) {
      return false;
    }
  }

  for (const auto service : services) {
    const auto it = endpoints.find(service);
    if (it == endpoints.end() || it->second.empty()) {
      return false;
    }
    const auto& reports = it->second;
    const auto is_ok = [](const diag::endpoint_ping_info& r) {
      return r.state == diag::ping_state::ok;
    };
    const bool ok = (state == couchbase::cluster_state::online)
                      ? std::all_of(reports.begin(), reports.end(), is_ok)
                      : std::any_of(reports.begin(), reports.end(), is_ok);
    if (!ok) {
      return false;
    }
  }
  return true;
}

// One replica per data node besides the one holding the active, up to num_replicas. The server
// leaves a replica slot at -1 for as long as there is no node to place it on. A configuration
// listing no data node is not capped.
auto
placeable_replicas(const topology::configuration& config) -> std::uint32_t
{
  const auto data_nodes = data_node_count(config);
  if (data_nodes == 0) {
    return config.num_replicas.value_or(0); // no node list to cap against
  }
  return std::min(config.num_replicas.value_or(0), data_nodes - 1);
}

auto
unplaceable_replicas(const topology::configuration& config) -> std::uint32_t
{
  return config.num_replicas.value_or(0) - placeable_replicas(config);
}

void
warn_if_replicas_unplaceable(const topology::configuration& config,
                             std::string_view bucket_name,
                             std::atomic_bool& logged)
{
  if (unplaceable_replicas(config) == 0 || logged.exchange(true)) {
    return;
  }
  CB_LOG_WARNING("bucket \"{}\" is configured with {} replica(s), but {} data node(s) can hold "
                 "only {} replica(s)",
                 logger::metadata(bucket_name),
                 config.num_replicas.value_or(0),
                 data_node_count(config),
                 placeable_replicas(config));
}

// True once every vbucket has its active and the placeable replica copies assigned to a node. A
// freshly created bucket reports an empty/partial vbucket map (replica slots set to -1) until the
// server finishes placing replicas; durable (MAJORITY) writes are ambiguous until then.
auto
vbucket_map_ready(const topology::configuration& config) -> bool
{
  if (!config.vbmap.has_value()) {
    return false;
  }
  const auto& vbmap = config.vbmap.value();
  if (vbmap.empty()) {
    return false;
  }
  // active + replicas
  const auto copies = static_cast<std::size_t>(placeable_replicas(config)) + 1;
  for (const auto& chain : vbmap) {
    if (chain.size() < copies) {
      return false;
    }
    for (std::size_t i = 0; i < copies; ++i) {
      if (chain[i] < 0 || static_cast<std::size_t>(chain[i]) >=
                            config.nodes.size()) { // -1 => copy not yet assigned to a node
        return false;
      }
    }
  }
  return true;
}

namespace
{
// Self-owning async poll loop. Exactly one continuation (config fetch, ping, or the poll timer) is
// in flight at a time, each holding a shared_ptr to keep the operation alive; every continuation
// returns to poll()/schedule_retry(), which re-check the deadline, so the whole operation is
// bounded by `timeout` without a separate deadline timer.
class wait_until_ready_operation : public std::enable_shared_from_this<wait_until_ready_operation>
{
public:
  wait_until_ready_operation(core::cluster core,
                             std::optional<std::string> bucket_name,
                             std::chrono::milliseconds timeout,
                             couchbase::cluster_state desired_state,
                             std::set<service_type> services,
                             utils::movable_function<void(couchbase::error)> handler)
    : core_{ std::move(core) }
    , bucket_name_{ std::move(bucket_name) }
    , deadline_{ std::chrono::steady_clock::now() + timeout }
    , desired_state_{ desired_state }
    , services_{ std::move(services) }
    , handler_{ std::move(handler) }
    , timer_{ core_.io_context() }
  {
  }

  wait_until_ready_operation(const wait_until_ready_operation&) = delete;
  wait_until_ready_operation(wait_until_ready_operation&&) = delete;
  auto operator=(const wait_until_ready_operation&) -> wait_until_ready_operation& = delete;
  auto operator=(wait_until_ready_operation&&) -> wait_until_ready_operation& = delete;

  ~wait_until_ready_operation()
  {
    // Fail closed if the io_context is torn down while a continuation is still queued. By the time
    // the destructor runs, the last shared_ptr is gone, so no other thread can run complete().
    if (!completed_.exchange(true) && handler_) {
      auto handler = std::move(handler_);
      try {
        handler(couchbase::error{ errc::network::cluster_closed });
      } catch (...) { // NOLINT(bugprone-empty-catch)
      }
    }
  }

  void run()
  {
    // close() completes a wait still in flight: the public cluster stops its io_context once
    // close()'s handler runs, so no timer or posted continuation of this wait would run after
    // that. A cluster already closed completes here, inline, as open_bucket() does.
    const std::weak_ptr<wait_until_ready_operation> weak_for_close = shared_from_this();
    if (!core_.add_close_hook(weak_for_close, [weak_for_close]() {
          if (auto self = weak_for_close.lock(); self) {
            self->complete(couchbase::error{ errc::network::cluster_closed });
          }
        })) {
      return complete(couchbase::error{ errc::network::cluster_closed });
    }
    if (core_.is_protostellar()) {
      // SDK-RFC 77: couchbase2 wait_until_ready polls grpc.health.v1.Health/Check and ignores
      // desired_state and service_types for both cluster and bucket calls. Posted onto the
      // io_context so completions always run on the io thread.
      auto self = shared_from_this();
      return asio::post(core_.io_context(), [self]() {
        self->poll();
      });
    }
    if (desired_state_ == couchbase::cluster_state::offline) {
      // Reject on the io_context, not inline, so the handler runs on the io thread as on the poll
      // path. A closed cluster is answered inline above, because its io_context may be stopped.
      auto self = shared_from_this();
      return asio::post(core_.io_context(), [self]() {
        self->complete(couchbase::error{ errc::common::invalid_argument });
      });
    }
    // Post classic startup onto the io_context so timer operations and completions run on the io
    // thread and never re-enter the caller synchronously.
    auto self = shared_from_this();
    asio::post(core_.io_context(), [self]() {
      self->start_classic();
    });
  }

private:
  void start_classic()
  {
    if (completed_) {
      return;
    }
    if (remaining() <= std::chrono::milliseconds::zero()) {
      return complete(couchbase::error{ errc::common::unambiguous_timeout });
    }
    if (bucket_name_) {
      const auto& bucket_name = *bucket_name_;
      // Opening the bucket makes its configuration (and therefore the vbucket map we poll)
      // available on the core cluster. It is idempotent for an already-open bucket.
      //
      // Capture a weak_ptr, not self: open_bucket parks the callback in the core's deferred queue
      // until the bucket opens, and the operation holds a strong core_ member. anchor() keeps the
      // operation alive on the io_context while the open is outstanding.
      if (!anchor()) {
        return;
      }
      const std::weak_ptr<wait_until_ready_operation> weak = shared_from_this();
      core_.open_bucket(bucket_name, [weak](std::error_code ec) {
        auto self = weak.lock();
        if (!self) {
          return;
        }
        self->cancel_timer();
        if (self->completed_) {
          return;
        }
        // A closed cluster will never open the bucket; fail fast with cluster_closed. Other open
        // errors (e.g. a missing bucket) are transient from the caller's point of view and resolve
        // through the poll loop.
        if (ec == errc::network::cluster_closed) {
          return self->complete(couchbase::error{ ec });
        }
        self->poll();
      });
    } else {
      poll();
    }
  }

  auto remaining() const -> std::chrono::milliseconds
  {
    const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
      deadline_ - std::chrono::steady_clock::now());
    return std::max(left, std::chrono::milliseconds::zero());
  }

  [[nodiscard]] auto make_protostellar_error(std::error_code ec) const -> couchbase::error
  {
    if (!ec) {
      return {};
    }
    tao::json::value ctx = tao::json::empty_object;
    ctx["retry_attempts"] = retry_attempts_;
    if (!retry_reasons_.empty()) {
      tao::json::value reasons = tao::json::empty_array;
      for (const auto reason : retry_reasons_) {
        reasons.emplace_back(fmt::format("{}", reason));
      }
      ctx["retry_reasons"] = std::move(reasons);
    }
    if (!last_error_.empty()) {
      ctx["last_error"] = last_error_;
    }
    return { ec, last_error_, internal_error_context::build_error_context(ctx) };
  }

  // The close hook can run on another io thread than a continuation of this wait.
  void complete(couchbase::error err)
  {
    utils::movable_function<void(couchbase::error)> handler{};
    {
      const std::scoped_lock lock(timer_mutex_);
      if (completed_.exchange(true)) {
        return;
      }
      timer_.cancel();
      // Moved out so the handler's captures are released when it returns, even if a cancelled
      // continuation remains queued on a stopped io_context.
      handler = std::move(handler_);
    }
    if (handler) {
      handler(std::move(err));
    }
  }

  void cancel_timer()
  {
    const std::scoped_lock lock(timer_mutex_);
    timer_.cancel();
  }

  void schedule_retry(std::chrono::milliseconds delay = poll_interval)
  {
    const auto left = remaining();
    if (left <= std::chrono::milliseconds::zero()) {
      return complete(core_.is_protostellar()
                        ? make_protostellar_error(errc::common::unambiguous_timeout)
                        : couchbase::error{ errc::common::unambiguous_timeout });
    }
    const std::scoped_lock lock(timer_mutex_);
    if (completed_) {
      return;
    }
    // Never sleep past the deadline: cap the delay to the remaining timeout budget.
    timer_.expires_after(std::min(delay, left));
    auto self = shared_from_this();
    timer_.async_wait([self](std::error_code timer_ec) {
      if (timer_ec) {
        return; // cancelled / io_context shutting down
      }
      self->poll();
    });
  }

  // Keep the operation alive on the io_context (via timer_, holding a strong self) while a core
  // call that captures only a weak_ptr is outstanding. The anchor doubles as the deadline guard for
  // the outstanding call: its continuation cancels the anchor, and if the deadline is reached first
  // the wait completes with unambiguous_timeout. Returns false if already completed.
  [[nodiscard]] auto anchor() -> bool
  {
    const std::scoped_lock lock(timer_mutex_);
    if (completed_) {
      return false;
    }
    timer_.expires_after(remaining());
    timer_.async_wait([self = shared_from_this()](std::error_code timer_ec) {
      if (timer_ec) {
        return; // cancelled by the core call's continuation, or io_context shutting down
      }
      self->complete(couchbase::error{ errc::common::unambiguous_timeout });
    });
    return true;
  }

  void handle_protostellar_health_check(protostellar_health_check_result result)
  {
    if (completed_) {
      return;
    }
    if (result.ec == errc::network::cluster_closed) {
      return complete(couchbase::error{ errc::network::cluster_closed });
    }
    if (!result.ec) {
      if (result.status == protostellar_health_status::serving) {
        return complete({});
      }
      last_error_ = fmt::format("couchbase2 server reported serving status {}",
                                health_status_name(result.status));
      retry_reasons_.insert(couchbase::retry_reason::service_not_available);
      const auto delay = couchbase::controlled_backoff(retry_attempts_);
      ++retry_attempts_;
      return schedule_retry(delay);
    }
    if (result.retryable) {
      if (!result.error_message.empty()) {
        last_error_ = std::move(result.error_message);
      }
      retry_reasons_.insert(couchbase::retry_reason::service_not_available);
      const auto delay = couchbase::controlled_backoff(retry_attempts_);
      ++retry_attempts_;
      return schedule_retry(delay);
    }
    if (result.ec == errc::common::unambiguous_timeout) {
      // Preserve an earlier UNAVAILABLE or non-SERVING detail across a final DEADLINE_EXCEEDED.
      if (last_error_.empty() && !result.error_message.empty()) {
        last_error_ = std::move(result.error_message);
      }
      return complete(make_protostellar_error(errc::common::unambiguous_timeout));
    }
    if (!result.error_message.empty()) {
      last_error_ = std::move(result.error_message);
    }
    return complete(make_protostellar_error(result.ec));
  }

  void poll()
  {
    if (completed_) {
      return;
    }
    const auto left = remaining();
    if (left <= std::chrono::milliseconds::zero()) {
      return complete(core_.is_protostellar()
                        ? make_protostellar_error(errc::common::unambiguous_timeout)
                        : couchbase::error{ errc::common::unambiguous_timeout });
    }
    if (core_.is_protostellar()) {
      auto self = shared_from_this();
      core_.protostellar_health_check(left, [self](protostellar_health_check_result result) {
        self->handle_protostellar_health_check(std::move(result));
      });
      return;
    }
    if (bucket_name_ && desired_state_ == couchbase::cluster_state::online) {
      // KV readiness (replica placement) first -- it is the condition durable writes need and the
      // one a fresh bucket fails; then confirm service health with a ping. Only gate on it for the
      // `online` target: `degraded` deliberately tolerates partial availability, so requiring full
      // replica placement there would contradict the state's meaning and could never be satisfied
      // by a genuinely degraded bucket.
      const auto& bucket_name = *bucket_name_;
      auto self = shared_from_this();
      // Bound each waiter to one poll interval, not the whole remaining budget: when a config never
      // arrives, a per-poll waiter armed for `remaining()` would leave one pending config callback
      // and steady_timer stacked up for every 100ms tick until the deadline. A short inner timeout
      // clears each waiter before the next poll (a cached config still fires its callback promptly,
      // so this adds no latency to the common ready path). The overall deadline is still enforced
      // by remaining() at the top of poll()/schedule_retry().
      with_bucket_config_or_timeout<bool>(
        core_,
        bucket_name,
        std::min(remaining(), poll_interval),
        [self](couchbase::error err, bool ready) {
          // A closed cluster is terminal: complete with the accurate error rather than retrying
          // until the deadline turns it into unambiguous_timeout. Any other error (including the
          // helper's own inner unambiguous_timeout when no config has arrived yet) just means "not
          // ready yet" and is retried.
          if (err.ec() == errc::network::cluster_closed) {
            return self->complete(couchbase::error{ err.ec() });
          }
          if (err.ec() || !ready) {
            return self->schedule_retry();
          }
          self->do_ping();
        },
        // Weak: the helper parks this resolver in the bucket's deferred queue, which must not pin
        // the operation and its handler.
        [weak = weak_from_this()](const std::shared_ptr<topology::configuration>& config)
          -> std::pair<std::error_code, bool> {
          auto self = weak.lock();
          if (!self || !config) {
            return { {}, false };
          }
          warn_if_replicas_unplaceable(
            *config, self->bucket_name_.value_or(""), self->unplaceable_replicas_logged_);
          return { {}, vbucket_map_ready(*config) };
        });
    } else {
      do_ping();
    }
  }

  void do_ping()
  {
    // Weak capture + anchor: core_.ping parks the callback in the core, so anchoring via timer_
    // keeps the operation alive while avoiding an op<->core reference cycle.
    if (!anchor()) {
      return;
    }
    const std::weak_ptr<wait_until_ready_operation> weak = shared_from_this();
    core_.ping(
      std::nullopt, bucket_name_, services_, remaining(), [weak](const diag::ping_result& report) {
        auto self = weak.lock();
        if (!self) {
          return;
        }
        self->cancel_timer();
        if (self->completed_) {
          return;
        }
        if (self->core_.is_closed()) {
          return self->complete(couchbase::error{ errc::network::cluster_closed });
        }
        if (ping_predicate_satisfied(report, self->desired_state_, self->services_)) {
          return self->complete({});
        }
        self->schedule_retry();
      });
  }

  core::cluster core_;
  std::optional<std::string> bucket_name_;
  std::chrono::steady_clock::time_point deadline_;
  couchbase::cluster_state desired_state_;
  std::set<service_type> services_;
  utils::movable_function<void(couchbase::error)> handler_;
  std::mutex timer_mutex_{};
  asio::steady_timer timer_;
  std::atomic_bool completed_{ false };
  // Every poll sees the same configuration until a node is added, so the warning is logged once.
  std::atomic_bool unplaceable_replicas_logged_{ false };
  std::size_t retry_attempts_{ 0 };
  std::set<couchbase::retry_reason> retry_reasons_{};
  std::string last_error_{};
};
} // namespace

void
wait_until_ready(core::cluster core,
                 std::optional<std::string> bucket_name,
                 std::chrono::milliseconds timeout,
                 couchbase::cluster_state desired_state,
                 std::set<service_type> services,
                 utils::movable_function<void(couchbase::error)> handler)
{
  auto op = std::make_shared<wait_until_ready_operation>(std::move(core),
                                                         std::move(bucket_name),
                                                         timeout,
                                                         desired_state,
                                                         std::move(services),
                                                         std::move(handler));
  op->run();
}
} // namespace couchbase::core::impl
