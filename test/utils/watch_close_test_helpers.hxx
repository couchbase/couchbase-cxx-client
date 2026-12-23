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

#pragma once

#include "framework/test_framework.hxx"

#include "core/cluster.hxx"
#include "core/impl/watch_query_indexes.hxx"
#include "core/origin.hxx"
#include "core/tracing/constants.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/tracing/request_span.hxx>
#include <couchbase/tracing/request_tracer.hxx>

#include <asio/io_context.hpp>
#include <asio/post.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase
{
auto
extract_core_cluster(const couchbase::cluster& cluster) -> const core::cluster&;
} // namespace couchbase

namespace couchbase::test::utils
{
struct watch_spec {
  std::vector<std::string> index_names{};
  bool watch_primary{ false };
  std::string label{};
};

// Thread-safe one-shot signal; repeated signal() calls are ignored instead of throwing.
class one_shot_signal
{
public:
  void signal()
  {
    const std::scoped_lock lock(mutex_);
    if (!signaled_) {
      signaled_ = true;
      promise_.set_value();
    }
  }

  [[nodiscard]] auto is_signaled() const -> bool
  {
    return future_.wait_for(std::chrono::milliseconds::zero()) == std::future_status::ready;
  }

  [[nodiscard]] auto wait_for(std::chrono::milliseconds budget) const -> bool
  {
    return future_.wait_for(budget) == std::future_status::ready;
  }

private:
  std::mutex mutex_{};
  bool signaled_{ false };
  std::promise<void> promise_{};
  std::shared_future<void> future_{ promise_.get_future().share() };
};

class watch_spy_tracer final : public couchbase::tracing::request_tracer
{
public:
  struct state {
    one_shot_signal get_all_ended{};
    std::atomic<int> watch_ended{ 0 };

    void on_span_end(const std::string& name)
    {
      if (name == core::tracing::operation::mgr_query_watch_indexes) {
        watch_ended.fetch_add(1, std::memory_order_acq_rel);
      } else if (name == core::tracing::operation::mgr_query_get_all_indexes) {
        get_all_ended.signal();
      }
    }
  };

  class spy_span final : public couchbase::tracing::request_span
  {
  public:
    spy_span(std::string name,
             std::shared_ptr<couchbase::tracing::request_span> parent,
             std::shared_ptr<state> shared)
      : couchbase::tracing::request_span(std::move(name), std::move(parent))
      , state_{ std::move(shared) }
    {
    }

    void add_tag(const std::string& /* name */, std::uint64_t /* value */) override
    {
    }

    void add_tag(const std::string& /* name */, const std::string& /* value */) override
    {
    }

    void end() override
    {
      state_->on_span_end(name());
    }

  private:
    std::shared_ptr<state> state_;
  };

  auto start_span(std::string name, std::shared_ptr<couchbase::tracing::request_span> parent)
    -> std::shared_ptr<couchbase::tracing::request_span> override
  {
    return std::make_shared<spy_span>(std::move(name), std::move(parent), state_);
  }

  [[nodiscard]] auto wait_for_get_all_ended(std::chrono::milliseconds budget) const -> bool
  {
    return state_->get_all_ended.wait_for(budget);
  }

  [[nodiscard]] auto watch_end_count() const -> int
  {
    return state_->watch_ended.load(std::memory_order_acquire);
  }

private:
  std::shared_ptr<state> state_{ std::make_shared<state>() };
};

// Captures watch_indexes completion, invocation count, and handler-capture release.
class watch_probe
{
public:
  auto make_handler() -> couchbase::watch_query_indexes_handler
  {
    auto sentinel = std::make_shared<int>(0);
    watched_ = sentinel;
    return [done = done_, calls = calls_, sentinel = std::move(sentinel)](couchbase::error err) {
      if (calls->fetch_add(1, std::memory_order_acq_rel) == 0) {
        done->set_value(std::move(err));
      }
    };
  }

  [[nodiscard]] auto is_pending() const -> bool
  {
    return future_.wait_for(std::chrono::milliseconds::zero()) == std::future_status::timeout;
  }

  void assert_closed(const std::string& label, const watch_spy_tracer& tracer)
  {
    assert_true(future_.wait_for(scaled_budget(std::chrono::seconds{ 5 })) ==
                  std::future_status::ready,
                label + ": watch completed on close");
    const auto err = future_.get();
    assert_true(err.ec() == couchbase::errc::network::cluster_closed,
                label + ": watch reports cluster_closed: " + err.ec().message());
    assert_eq(calls_->load(std::memory_order_acquire), 1, label + ": handler invoked once");
    assert_true(watched_.expired(), label + ": handler captures released");
    assert_eq(tracer.watch_end_count(), 1, label + ": watch span ended once");
  }

private:
  std::shared_ptr<std::promise<couchbase::error>> done_{
    std::make_shared<std::promise<couchbase::error>>()
  };
  std::future<couchbase::error> future_{ done_->get_future() };
  std::shared_ptr<std::atomic<int>> calls_{ std::make_shared<std::atomic<int>>(0) };
  std::weak_ptr<int> watched_{};
};

inline void
run_posted_handlers(asio::io_context& io)
{
  auto ran = std::make_shared<std::promise<void>>();
  asio::post(io, [ran]() {
    ran->set_value();
  });
  assert_true(ran->get_future().wait_for(scaled_budget(std::chrono::seconds{ 5 })) ==
                std::future_status::ready,
              "the io thread runs posted handlers");
}

// Owns a core::cluster and its io_context thread, verifying clean drain without io.stop().
class drainable_core_cluster
{
public:
  drainable_core_cluster()
    : core_{ io_ }
    , drained_future_{ io_drained_.get_future() }
    , io_thread_{ [this]() {
      io_.run();
      io_drained_.set_value();
    } }
  {
  }

  drainable_core_cluster(const drainable_core_cluster&) = delete;
  drainable_core_cluster(drainable_core_cluster&&) = delete;
  auto operator=(const drainable_core_cluster&) -> drainable_core_cluster& = delete;
  auto operator=(drainable_core_cluster&&) -> drainable_core_cluster& = delete;

  ~drainable_core_cluster()
  {
    if (opened_ && !closed_) {
      closed_ = true;
      auto closed = std::make_shared<std::promise<void>>();
      auto closed_future = closed->get_future();
      core_.close([closed]() {
        closed->set_value();
      });
      closed_future.wait_for(scaled_budget(std::chrono::seconds{ 5 }));
    }
    if (io_thread_.joinable()) {
      io_.stop();
      io_thread_.join();
    }
  }

  [[nodiscard]] auto io() -> asio::io_context&
  {
    return io_;
  }

  [[nodiscard]] auto core() -> couchbase::core::cluster&
  {
    return core_;
  }

  void open(const couchbase::core::origin& origin, const std::string& label)
  {
    auto opened = std::make_shared<std::promise<std::error_code>>();
    auto opened_future = opened->get_future();
    core_.open(origin, [opened](std::error_code ec) {
      opened->set_value(ec);
    });
    assert_true(opened_future.wait_for(scaled_budget(std::chrono::seconds{ 5 })) ==
                  std::future_status::ready,
                label + ": core.open completed");
    const auto ec = opened_future.get();
    assert_false(static_cast<bool>(ec), label + ": core.open succeeds: " + ec.message());
    opened_ = true;
  }

  [[nodiscard]] auto close_and_drain(std::chrono::milliseconds budget, const std::string& label)
    -> bool
  {
    closed_ = true;
    auto closed = std::make_shared<std::promise<void>>();
    auto closed_future = closed->get_future();
    core_.close([closed]() {
      closed->set_value();
    });
    assert_true(closed_future.wait_for(budget) == std::future_status::ready,
                label + ": core.close finished");

    const bool drained = drained_future_.wait_for(budget) == std::future_status::ready;
    if (!drained) {
      io_.stop();
    }
    if (io_thread_.joinable()) {
      io_thread_.join();
    }
    return drained;
  }

private:
  asio::io_context io_{};
  couchbase::core::cluster core_;
  std::promise<void> io_drained_{};
  std::future<void> drained_future_;
  std::thread io_thread_;
  bool opened_{ false };
  bool closed_{ false };
};

inline void
verify_public_watch_backoff_close(couchbase::cluster& cluster,
                                  const watch_spy_tracer& tracer,
                                  const watch_spec& spec)
{
  using namespace std::chrono_literals;
  watch_probe probe;
  cluster.query_indexes().watch_indexes("default",
                                        spec.index_names,
                                        couchbase::watch_query_indexes_options{}
                                          .watch_primary(spec.watch_primary)
                                          .timeout(scaled_budget(60s))
                                          .polling_interval(scaled_budget(30s)),
                                        probe.make_handler());

  assert_true(tracer.wait_for_get_all_ended(scaled_budget(5s)),
              spec.label + ": first get_all_indexes completed");
  run_posted_handlers(couchbase::extract_core_cluster(cluster).io_context());
  assert_true(probe.is_pending(), spec.label + ": watch is parked in backoff before close");

  cluster.close().get();

  probe.assert_closed(spec.label, tracer);
}

inline void
verify_core_watch_backoff_close(drainable_core_cluster& session,
                                const watch_spy_tracer& tracer,
                                const watch_spec& spec)
{
  using namespace std::chrono_literals;
  watch_probe probe;
  couchbase::core::impl::watch_query_indexes(session.core(),
                                             "default",
                                             {},
                                             {},
                                             spec.index_names,
                                             couchbase::watch_query_indexes_options{}
                                               .watch_primary(spec.watch_primary)
                                               .timeout(scaled_budget(60s))
                                               .polling_interval(scaled_budget(30s))
                                               .build(),
                                             probe.make_handler());

  assert_true(tracer.wait_for_get_all_ended(scaled_budget(5s)),
              spec.label + ": first get_all_indexes completed");
  run_posted_handlers(session.io());
  assert_true(probe.is_pending(), spec.label + ": watch is parked in backoff before close");

  const bool drained = session.close_and_drain(scaled_budget(5s), spec.label);

  assert_true(drained, spec.label + ": io.run() drains promptly without waiting for backoff timer");
  probe.assert_closed(spec.label, tracer);
}

inline void
assert_post_close_watches_fail_closed(couchbase::cluster& cluster)
{
  using namespace std::chrono_literals;
  const auto budget = scaled_budget(5s);
  auto named = cluster.query_indexes().watch_indexes("default", { "idx_a" }, {});
  auto primary = cluster.query_indexes().watch_indexes(
    "default", {}, couchbase::watch_query_indexes_options{}.watch_primary(true));
  auto coll =
    cluster.bucket("default").default_collection().query_indexes().watch_indexes({ "idx_a" }, {});

  assert_true(named.wait_for(budget) == std::future_status::ready,
              "named watch after close completes");
  assert_true(primary.wait_for(budget) == std::future_status::ready,
              "watch_primary after close completes");
  assert_true(coll.wait_for(budget) == std::future_status::ready,
              "collection watch after close completes");
  assert_true(named.get().ec() == couchbase::errc::network::cluster_closed,
              "named watch after close is cluster_closed");
  assert_true(primary.get().ec() == couchbase::errc::network::cluster_closed,
              "watch_primary after close is cluster_closed");
  assert_true(coll.get().ec() == couchbase::errc::network::cluster_closed,
              "collection watch after close is cluster_closed");
}
} // namespace couchbase::test::utils
