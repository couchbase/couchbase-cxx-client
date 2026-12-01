/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-Present Couchbase, Inc.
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

#include "observe_poll.hxx"

#include "core/cluster.hxx"
#include "core/impl/observe_seqno.hxx"
#include "core/impl/observe_status.hxx"
#include "core/utils/deadline.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/steady_timer.hpp>

#include <algorithm>
#include <memory>
#include <mutex>
#include <system_error>

namespace couchbase::core::impl
{
namespace
{
constexpr auto
touches_replica(couchbase::persist_to persist_to, couchbase::replicate_to replicate_to) -> bool
{

  switch (replicate_to) {
    case replicate_to::one:
    case replicate_to::two:
    case replicate_to::three:
      return true;

    case replicate_to::none:
      break;
  }

  switch (persist_to) {
    case persist_to::one:
    case persist_to::two:
    case persist_to::three:
    case persist_to::four:
      return true;

    case persist_to::none:
    case persist_to::active:
      break;
  }
  return false;
}

auto
validate_replicas(const std::shared_ptr<topology::configuration>& config,
                  couchbase::persist_to persist_to,
                  couchbase::replicate_to replicate_to) -> std::pair<std::error_code, std::uint32_t>
{
  if (config->node_locator != topology::configuration::node_locator_type::vbucket) {
    return { errc::common::feature_not_available, {} };
  }

  if (touches_replica(persist_to, replicate_to)) {
    auto number_of_replicas = config->num_replicas;
    if (!number_of_replicas.has_value()) {
      return { errc::key_value::durability_impossible, {} };
    }
    if (number_of_replica_nodes_required(persist_to) > number_of_replicas ||
        number_of_replica_nodes_required(replicate_to) > number_of_replicas) {
      return { errc::key_value::durability_impossible, {} };
    }
    return { {}, number_of_replicas.value() };
  }
  return { {}, 0 };
}

class observe_context;
void
observe_poll(const std::shared_ptr<observe_context>& ctx);

class observe_context : public std::enable_shared_from_this<observe_context>
{
public:
  observe_context(cluster core,
                  document_id id,
                  mutation_token token,
                  std::chrono::steady_clock::time_point deadline,
                  couchbase::persist_to persist_to,
                  couchbase::replicate_to replicate_to,
                  observe_handler&& handler)
    : poll_deadline_{ core.io_context() }
    , poll_backoff_{ core.io_context() }
    , core_{ std::move(core) }
    , id_{ std::move(id) }
    , status_{ std::move(token) }
    , deadline_{ deadline }
    , persist_to_{ persist_to }
    , replicate_to_{ replicate_to }
    , handler_{ std::move(handler) }
  {
  }

  observe_context(const observe_context&) = delete;
  observe_context(observe_context&&) = delete;
  auto operator=(const observe_context&) -> observe_context& = delete;
  auto operator=(observe_context&&) -> observe_context& = delete;

  ~observe_context()
  {
    // Fail closed. The context is anchored on the io_context by poll_deadline_ for the whole
    // operation, while the config wait captures a weak_ptr and the seqno requests are cancellable
    // core operations. If the io_context is torn down mid-poll, every continuation is dropped and
    // the context is destroyed here with handler_ still set. Deliver an error so a std::future
    // caller never observes broken_promise and a callback caller never hangs -- this is the
    // backstop for every legacy-durability mutation (persist_to / replicate_to), which routes its
    // handler through the observe poll.
    observe_handler handler{};
    {
      const std::scoped_lock lock(handler_mutex_);
      std::swap(handler_, handler);
    }
    if (handler) {
      try {
        handler(errc::network::cluster_closed);
      } catch (...) { // NOLINT(bugprone-empty-catch)
      }
    }
  }

  [[nodiscard]] auto core() const -> const cluster&
  {
    return core_;
  }

  void start()
  {
    poll_deadline_.expires_at(deadline_);
    poll_deadline_.async_wait([ctx = shared_from_this()](std::error_code ec) {
      if (ec == asio::error::operation_aborted) {
        return;
      }
      ctx->finish(errc::common::ambiguous_timeout);
    });
  }

  [[nodiscard]] auto id() const -> const document_id&
  {
    return id_;
  }

  [[nodiscard]] auto bucket_name() const -> const std::string&
  {
    return id_.bucket();
  }

  [[nodiscard]] auto partition_uuid() const -> std::uint64_t
  {
    return status_.token().partition_uuid();
  }

  [[nodiscard]] auto deadline() const -> std::chrono::steady_clock::time_point
  {
    return deadline_;
  }

  [[nodiscard]] auto persist_to() const -> couchbase::persist_to
  {
    return persist_to_;
  }

  [[nodiscard]] auto replicate_to() const -> couchbase::replicate_to
  {
    return replicate_to_;
  }

  void add_request(observe_seqno_request&& request)
  {
    requests_.emplace_back(std::move(request));
  }

  void handle_response(observe_seqno_response&& response)
  {
    --expect_number_of_responses_;
    status_.examine(response);
    maybe_finish();
  }

  void finish(std::error_code ec)
  {
    poll_backoff_.cancel();
    poll_deadline_.cancel();
    on_last_response(0, [](std::error_code) {
    });
    observe_handler handler{};
    {
      const std::scoped_lock lock(handler_mutex_);
      std::swap(handler_, handler);
    }
    if (handler) {
      handler(ec);
    }
  }

  void maybe_finish()
  {
    observe_handler handler{};
    {
      const std::scoped_lock lock(handler_mutex_);
      if (!handler_) {
        return;
      }
      if (status_.meets_condition(persist_to_, replicate_to_)) {
        poll_backoff_.cancel();
        poll_deadline_.cancel();
        on_last_response(0, [](std::error_code) {
        });
        std::swap(handler_, handler);
      } else if (expect_number_of_responses_ == 0) {
        if (auto on_last_response = std::move(on_last_response_); on_last_response) {
          poll_backoff_.expires_after(poll_backoff_interval_);
          return poll_backoff_.async_wait(std::move(on_last_response));
        }
      }
    }
    if (handler) {
      handler({});
    }
  }

  void on_last_response(std::size_t expected_number_of_responses,
                        utils::movable_function<void(std::error_code)> handler)
  {
    expect_number_of_responses_ = expected_number_of_responses;
    on_last_response_ = std::move(handler);
  }

  void execute()
  {
    auto requests = std::move(requests_);
    status_.reset();
    on_last_response(requests.size(), [weak = weak_from_this()](std::error_code ec) mutable {
      if (ec == asio::error::operation_aborted) {
        return;
      }
      if (auto ctx = weak.lock()) {
        observe_poll(ctx);
      }
    });
    for (auto&& request : requests) {
      core_.execute(std::move(request),
                    [ctx = shared_from_this()](observe_seqno_response&& response) {
                      ctx->handle_response(std::move(response));
                    });
    }
  }

private:
  asio::steady_timer poll_deadline_;
  asio::steady_timer poll_backoff_;
  cluster core_;
  const document_id id_;
  observe_status status_;
  std::chrono::steady_clock::time_point deadline_;
  couchbase::persist_to persist_to_;
  couchbase::replicate_to replicate_to_;
  std::vector<observe_seqno_request> requests_{};
  std::atomic_size_t expect_number_of_responses_{};
  std::mutex handler_mutex_{};
  observe_handler handler_{};
  utils::movable_function<void(std::error_code)> on_last_response_{};
  std::chrono::milliseconds poll_backoff_interval_{ 500 };
};

void
observe_poll(const std::shared_ptr<observe_context>& ctx)
{
  const std::string bucket_name = ctx->bucket_name();
  // Capture a weak_ptr, not the context or a core copy: with_bucket_configuration parks this
  // callback in the core (in the bucket-bootstrap window it is not drained on close). The context
  // is kept alive meanwhile by poll_deadline_ on the io_context, and it owns the core through its
  // core_ member -- capturing either strongly here would form a cycle that survives cluster close
  // and strand the handler.
  ctx->core().with_bucket_configuration(
    bucket_name,
    [weak = std::weak_ptr<observe_context>(ctx)](
      std::error_code ec, const std::shared_ptr<core::topology::configuration>& config) mutable {
      auto ctx = weak.lock();
      if (!ctx) {
        return;
      }
      if (ec) {
        return ctx->finish(ec);
      }
      auto [err, number_of_replicas] =
        validate_replicas(config, ctx->persist_to(), ctx->replicate_to());
      if (err) {
        return ctx->finish(err);
      }

      // A round ends only when every request completes. key_value_timeout bounds each request, so
      // an unresponsive node delays the next poll by at most that, not until the deadline.
      const auto request_timeout =
        std::min(utils::remaining_until(ctx->deadline()),
                 ctx->core().origin().second.options().key_value_timeout);

      if (ctx->persist_to() != persist_to::none) {
        ctx->add_request(
          observe_seqno_request{ ctx->id(), true, ctx->partition_uuid(), request_timeout });
      }

      if (touches_replica(ctx->persist_to(), ctx->replicate_to())) {
        for (std::uint32_t replica_index = 1; replica_index <= number_of_replicas;
             ++replica_index) {
          auto replica_id = ctx->id();
          replica_id.node_index(replica_index);
          ctx->add_request(
            observe_seqno_request{ replica_id, false, ctx->partition_uuid(), request_timeout });
        }
      }
      ctx->execute();
    });
}
} // namespace

void
initiate_observe_poll(const cluster& core,
                      document_id id,
                      mutation_token token,
                      std::chrono::steady_clock::time_point deadline,
                      couchbase::persist_to persist_to,
                      couchbase::replicate_to replicate_to,
                      observe_handler&& handler)
{
  auto ctx = std::make_shared<observe_context>(
    core, std::move(id), std::move(token), deadline, persist_to, replicate_to, std::move(handler));
  ctx->start();
  return observe_poll(ctx);
}
} // namespace couchbase::core::impl
