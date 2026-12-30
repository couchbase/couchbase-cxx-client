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

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "benchmark/fake_server.hxx"

#include "core/cluster.hxx"
#include "core/operations/document_get.hxx"
#include "core/origin.hxx"
#include "core/utils/connection_string.hxx"

#include <asio/io_context.hpp>

#include <couchbase/cluster.hxx>
#include <couchbase/cluster_options.hxx>
#include <couchbase/collection.hxx>
#include <couchbase/get_result.hxx>
#include <couchbase/node_id.hxx>
#include <couchbase/transactions/transaction_keyspace.hxx>

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase
{
auto
cluster_impl_use_count(const couchbase::cluster& cluster) -> long;

void
open_cluster_direct(std::string connection_string,
                    const cluster_options& options,
                    cluster_connect_handler&& handler);
} // namespace couchbase

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

struct open_outcome {
  couchbase::error err{};
  couchbase::cluster cluster{};
  long use_count{ -1 };
};

auto
make_options(const bench::fake_server& server,
             std::optional<std::string> metadata_bucket = std::nullopt)
  -> couchbase::cluster_options
{
  couchbase::cluster_options options{ server.username(), server.password() };
  options.timeouts().bootstrap_timeout(scaled_budget(5s));
  options.timeouts().connect_timeout(scaled_budget(5s));
  // Disable background cleanup workers. fake_server serves KV only and has no management HTTP
  // endpoint.
  options.transactions().cleanup_config().cleanup_lost_attempts(false);
  options.transactions().cleanup_config().cleanup_client_attempts(false);
  if (metadata_bucket.has_value()) {
    options.transactions().metadata_collection(
      couchbase::transactions::transaction_keyspace{ std::move(metadata_bucket.value()) });
  }
  return options;
}

// Regression for CXXCBC-1243. Neither lambda in cluster_impl::open() may retain a strong reference
// when the handle reaches the completion handler.
void
verify_open_transfers_sole_ownership_and_tears_down_cleanly(
  std::optional<std::string> metadata_bucket)
{
  bench::fake_server server{};
  const auto options = make_options(server, std::move(metadata_bucket));

  auto barrier = std::make_shared<std::promise<open_outcome>>();
  auto future = barrier->get_future();

  couchbase::open_cluster_direct(
    server.connection_string(), options, [barrier](couchbase::error err, couchbase::cluster c) {
      const long count = err ? -1L : couchbase::cluster_impl_use_count(c);
      barrier->set_value(open_outcome{ std::move(err), std::move(c), count });
    });

  assert_eq(future.wait_for(scaled_budget(5s)),
            std::future_status::ready,
            "cluster_impl::open() completes within budget");

  std::future<std::pair<couchbase::error, couchbase::get_result>> pending_get;
  {
    auto outcome = future.get();
    assert_success(outcome.err, "cluster connects to local fake server");
    assert_eq(outcome.use_count,
              1L,
              "cluster_impl::open() retains zero strong references on the I/O thread at handoff");

    pending_get = outcome.cluster.bucket("nonexistent_bucket").default_collection().get("k");
  }

  assert_eq(pending_get.wait_for(scaled_budget(5s)),
            std::future_status::ready,
            "in-flight get completes promptly when cluster is destroyed immediately after open");
  const auto get_err = pending_get.get().first;
  assert_true(static_cast<bool>(get_err), "in-flight get fails when cluster tears down");
}

void
open_hands_sole_ownership_to_caller_with_default_transactions_config([[maybe_unused]] context& ctx)
{
  verify_open_transfers_sole_ownership_and_tears_down_cleanly(std::nullopt);
}

void
open_hands_sole_ownership_to_caller_with_custom_metadata_collection([[maybe_unused]] context& ctx)
{
  verify_open_transfers_sole_ownership_and_tears_down_cleanly(std::string{ "default" });
}

void
connect_with_missing_metadata_collection_succeeds_and_tears_down_cleanly(
  [[maybe_unused]] context& ctx)
{
  bench::fake_server server{};
  auto options = make_options(server, std::string{ "nonexistent_bucket" });
  options.timeouts().bootstrap_timeout(scaled_budget(1s));
  options.transactions().cleanup_config().cleanup_lost_attempts(true);

  auto connect_future = couchbase::cluster::connect(server.connection_string(), options);
  assert_eq(connect_future.wait_for(scaled_budget(5s)),
            std::future_status::ready,
            "cluster::connect() succeeds without opening the global metadata bucket");
  auto [err, cluster] = connect_future.get();
  assert_success(err, "missing global metadata bucket does not fail cluster::connect()");

  auto close_future = cluster.close();
  // Unscaled bound well below the 3 s backoff regression even when CB_TEST_TIMEOUT_MULTIPLIER > 1.
  assert_eq(close_future.wait_for(800ms),
            std::future_status::ready,
            "cluster::close() tears down lost-attempt cleanup promptly on a missing bucket");
}

void
connect_failure_tears_down_without_deadlock([[maybe_unused]] context& ctx)
{
  bench::fake_server server{};
  couchbase::cluster_options options{ server.username(), "wrong-password" };
  options.timeouts().bootstrap_timeout(scaled_budget(1s));
  options.timeouts().connect_timeout(scaled_budget(1s));

  auto connect_future = couchbase::cluster::connect(server.connection_string(), options);
  assert_eq(connect_future.wait_for(scaled_budget(5s)),
            std::future_status::ready,
            "cluster::connect() fails cleanly on authentication error");
  const auto err = connect_future.get().first;
  assert_true(static_cast<bool>(err), "wrong credentials report a connect error");
}

void
connect_and_immediate_destroy_completes_in_flight_operations([[maybe_unused]] context& ctx)
{
  bench::fake_server server{};

  for (const auto& metadata_bucket :
       { std::optional<std::string>{}, std::optional<std::string>{ "default" } }) {
    const auto options = make_options(server, metadata_bucket);
    for (int i = 0; i < 5; ++i) {
      std::future<std::pair<couchbase::error, std::vector<couchbase::node_id>>> pending_node_ids;
      {
        auto connect_future = couchbase::cluster::connect(server.connection_string(), options);
        assert_eq(connect_future.wait_for(scaled_budget(5s)),
                  std::future_status::ready,
                  "cluster::connect() completes within budget");
        auto [err, cluster] = connect_future.get();
        assert_success(err, "cluster::connect() succeeds against fake server");
        pending_node_ids = cluster.bucket("nonexistent_bucket").default_collection().node_ids();
      }
      assert_eq(pending_node_ids.wait_for(scaled_budget(5s)),
                std::future_status::ready,
                "in-flight node_ids completes after immediate cluster destruction");
      const auto op_err = pending_node_ids.get().first;
      assert_true(static_cast<bool>(op_err), "in-flight node_ids fails when cluster tears down");
    }
  }
}

class io_thread_pool
{
public:
  io_thread_pool(asio::io_context& io, std::size_t count)
    : work_(asio::make_work_guard(io))
  {
    threads_.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
      threads_.emplace_back([&io]() {
        io.run();
      });
    }
  }

  void join()
  {
    work_.reset();
    for (auto& t : threads_) {
      if (t.joinable()) {
        t.join();
      }
    }
  }

  ~io_thread_pool()
  {
    join();
  }

  io_thread_pool(const io_thread_pool&) = delete;
  auto operator=(const io_thread_pool&) -> io_thread_pool& = delete;

private:
  asio::executor_work_guard<asio::io_context::executor_type> work_;
  std::vector<std::thread> threads_{};
};

// Declared after io_thread_pool so any throwing assertion stops io before ~io_thread_pool joins.
struct stop_io_on_exit {
  asio::io_context* io{ nullptr };

  void disarm() noexcept
  {
    io = nullptr;
  }

  ~stop_io_on_exit()
  {
    if (io != nullptr) {
      io->stop();
    }
  }
};

auto
make_core_origin(const bench::fake_server& server) -> couchbase::core::origin
{
  auto connstr = couchbase::core::utils::parse_connection_string(server.connection_string());
  connstr.options.bootstrap_timeout = scaled_budget(5s);
  connstr.options.connect_timeout = scaled_budget(5s);
  connstr.options.enable_dns_srv = false;
  return couchbase::core::origin(
    couchbase::core::cluster_credentials{ server.username(), server.password() }, connstr);
}

void
deferred_requests_with_deadlines_are_safe_on_multithreaded_io_context([[maybe_unused]] context& ctx)
{
  auto open_promise = std::make_shared<std::promise<std::error_code>>();
  auto open_future = open_promise->get_future();
  auto completed = std::make_shared<std::atomic<int>>(0);
  auto all_done = std::make_shared<std::promise<void>>();
  auto all_done_future = all_done->get_future();
  auto close_promise = std::make_shared<std::promise<void>>();
  auto close_future = close_promise->get_future();

  bench::fake_server server{};
  asio::io_context io{};
  auto cluster = couchbase::core::cluster(io);
  io_thread_pool pool{ io, 4 };
  stop_io_on_exit unwind{ &io };

  auto origin = make_core_origin(server);
  cluster.open(origin, [open_promise](std::error_code ec) mutable {
    open_promise->set_value(ec);
  });

  static constexpr int total_ops = 48;
  for (int i = 0; i < total_ops; ++i) {
    couchbase::core::operations::get_request req{
      couchbase::core::document_id{
        "nonexistent_bucket", "_default", "_default", "k" + std::to_string(i) },
    };
    if (i % 6 == 0) {
      req.timeout = std::chrono::milliseconds::max();
    } else {
      req.timeout = std::chrono::milliseconds{ (i % 5) + 1 };
    }
    cluster.execute(std::move(req), [completed, all_done](const auto& /*resp*/) {
      if (completed->fetch_add(1, std::memory_order_acq_rel) + 1 == total_ops) {
        all_done->set_value();
      }
    });
  }

  assert_eq(open_future.wait_for(scaled_budget(5s)),
            std::future_status::ready,
            "core::cluster::open() completed");
  assert_false(static_cast<bool>(open_future.get()), "core::cluster::open() succeeded");

  cluster.close([close_promise]() mutable {
    close_promise->set_value();
  });
  assert_eq(close_future.wait_for(scaled_budget(5s)),
            std::future_status::ready,
            "core::cluster::close() completed");
  assert_eq(all_done_future.wait_for(scaled_budget(5s)),
            std::future_status::ready,
            "all deferred requests completed exactly once");

  unwind.disarm();
  pool.join();
}

void
wait_until_off_io_thread_cancel_is_tsan_clean([[maybe_unused]] context& ctx)
{
  bench::fake_server server{};
  for (int iter = 0; iter < 16; ++iter) {
    auto open_promise = std::make_shared<std::promise<std::error_code>>();
    auto open_future = open_promise->get_future();
    auto close_promise = std::make_shared<std::promise<void>>();
    auto close_future = close_promise->get_future();
    static constexpr int total_ops = 16;
    auto completed = std::make_shared<std::atomic<int>>(0);
    auto all_done = std::make_shared<std::promise<void>>();
    auto all_done_future = all_done->get_future();

    asio::io_context io{};
    auto cluster = couchbase::core::cluster(io);
    io_thread_pool pool{ io, 4 };
    stop_io_on_exit unwind{ &io };

    cluster.open(make_core_origin(server), [open_promise](std::error_code ec) mutable {
      open_promise->set_value(ec);
    });
    assert_eq(open_future.wait_for(scaled_budget(5s)),
              std::future_status::ready,
              "cluster opened before racing wait_until()");
    assert_false(static_cast<bool>(open_future.get()), "cluster open succeeded");

    // Issue execute() on an already-open cluster from a non-IO thread against distinct unopened
    // buckets while another thread calls cluster.close(), exercising wait_until()'s off-IO-thread
    // complete_off_io_thread() + cancel_deadline() path under TSan for every request.
    std::atomic<int> ready{ 0 };
    std::thread issuer([&]() {
      ready.fetch_add(1, std::memory_order_acq_rel);
      while (ready.load(std::memory_order_acquire) < 2) {
        std::this_thread::yield();
      }
      for (int i = 0; i < total_ops; ++i) {
        couchbase::core::operations::get_request req{
          couchbase::core::document_id{ "nonexistent_bucket_" + std::to_string(i),
                                        "_default",
                                        "_default",
                                        "w" + std::to_string(i) },
        };
        req.timeout = std::chrono::milliseconds{ (i % 2) + 1 };
        cluster.execute(std::move(req), [completed, all_done](const auto& /*resp*/) {
          if (completed->fetch_add(1, std::memory_order_acq_rel) + 1 == total_ops) {
            all_done->set_value();
          }
        });
      }
    });
    std::thread closer([&]() {
      ready.fetch_add(1, std::memory_order_acq_rel);
      while (ready.load(std::memory_order_acquire) < 2) {
        std::this_thread::yield();
      }
      cluster.close([close_promise]() mutable {
        close_promise->set_value();
      });
    });

    issuer.join();
    closer.join();

    const auto close_status = close_future.wait_for(scaled_budget(5s));
    const auto ops_status = all_done_future.wait_for(scaled_budget(5s));
    if (close_status != std::future_status::ready || ops_status != std::future_status::ready) {
      io.stop();
    }
    unwind.disarm();
    pool.join();

    assert_eq(close_status, std::future_status::ready, "cluster::close() completed");
    assert_eq(ops_status, std::future_status::ready, "all wait_until() requests completed once");
  }
}

void
multithreaded_cluster_close_drains_mcbp_sessions_and_races_open([[maybe_unused]] context& ctx)
{
  bench::fake_server server{};

  // Verify that cluster::close() awaits all MCBP sessions on a 4-thread io_context and notifies
  // concurrent close() callers in order behind the same barrier.
  for (int iter = 0; iter < 5; ++iter) {
    auto open_promise = std::make_shared<std::promise<std::error_code>>();
    auto open_future = open_promise->get_future();
    auto bucket_promise = std::make_shared<std::promise<std::error_code>>();
    auto bucket_future = bucket_promise->get_future();
    auto first_done = std::make_shared<std::atomic_bool>(false);
    auto second_saw_first = std::make_shared<std::atomic_bool>(false);
    auto close_promise = std::make_shared<std::promise<void>>();
    auto close_future = close_promise->get_future();
    auto second_close_promise = std::make_shared<std::promise<void>>();
    auto second_close_future = second_close_promise->get_future();

    asio::io_context io{};
    auto cluster = couchbase::core::cluster(io);
    io_thread_pool pool{ io, 4 };
    stop_io_on_exit unwind{ &io };

    cluster.open(make_core_origin(server), [open_promise](std::error_code ec) mutable {
      open_promise->set_value(ec);
    });
    assert_eq(open_future.wait_for(scaled_budget(5s)),
              std::future_status::ready,
              "cluster::open() completed");
    assert_false(static_cast<bool>(open_future.get()), "cluster::open() succeeded");

    cluster.open_bucket("default", [bucket_promise](std::error_code ec) mutable {
      bucket_promise->set_value(ec);
    });
    assert_eq(bucket_future.wait_for(scaled_budget(5s)),
              std::future_status::ready,
              "cluster::open_bucket() completed");
    assert_false(static_cast<bool>(bucket_future.get()), "cluster::open_bucket() succeeded");

    cluster.close([first_done, close_promise]() mutable {
      first_done->store(true, std::memory_order_release);
      close_promise->set_value();
    });
    cluster.close([first_done, second_saw_first, second_close_promise]() mutable {
      second_saw_first->store(first_done->load(std::memory_order_acquire),
                              std::memory_order_release);
      second_close_promise->set_value();
    });

    const auto c1 = close_future.wait_for(scaled_budget(5s));
    const auto c2 = second_close_future.wait_for(scaled_budget(5s));
    if (c1 != std::future_status::ready || c2 != std::future_status::ready) {
      io.stop();
    }
    unwind.disarm();
    pool.join();

    assert_eq(
      c1, std::future_status::ready, "cluster::close() waited for MCBP and bucket session drain");
    assert_eq(c2,
              std::future_status::ready,
              "concurrent cluster::close() completed behind the same barrier");
    assert_true(second_saw_first->load(std::memory_order_acquire),
                "second close waiter ran after the first close waiter on the same barrier");
  }

  // Race open() against close() from two barrier-synchronized threads across 4 IO threads so
  // do_open() genuinely contends with close() under update_credentials_mutex_.
  for (int iter = 0; iter < 40; ++iter) {
    auto open_promise = std::make_shared<std::promise<std::error_code>>();
    auto open_future = open_promise->get_future();
    auto close_promise = std::make_shared<std::promise<void>>();
    auto close_future = close_promise->get_future();

    asio::io_context io{};
    auto cluster = couchbase::core::cluster(io);
    io_thread_pool pool{ io, 4 };
    stop_io_on_exit unwind{ &io };
    auto origin = make_core_origin(server);

    std::atomic<int> ready{ 0 };
    std::thread opener([&]() {
      ready.fetch_add(1, std::memory_order_acq_rel);
      while (ready.load(std::memory_order_acquire) < 2) {
        std::this_thread::yield();
      }
      cluster.open(origin, [open_promise](std::error_code ec) mutable {
        open_promise->set_value(ec);
      });
    });
    std::thread closer([&]() {
      ready.fetch_add(1, std::memory_order_acq_rel);
      while (ready.load(std::memory_order_acquire) < 2) {
        std::this_thread::yield();
      }
      cluster.close([close_promise]() mutable {
        close_promise->set_value();
      });
    });
    opener.join();
    closer.join();

    const auto close_status = close_future.wait_for(scaled_budget(5s));
    const auto open_status = open_future.wait_for(scaled_budget(5s));
    if (close_status != std::future_status::ready || open_status != std::future_status::ready) {
      io.stop();
    }
    unwind.disarm();
    pool.join();

    assert_eq(close_status, std::future_status::ready, "racing close() completed");
    assert_eq(open_status, std::future_status::ready, "racing open() completed without hanging");
  }
}

void
cluster_close_waits_for_in_progress_close_bucket_drain([[maybe_unused]] context& ctx)
{
  bench::fake_server server{};
  for (int iter = 0; iter < 30; ++iter) {
    auto open_promise = std::make_shared<std::promise<std::error_code>>();
    auto open_future = open_promise->get_future();
    auto bucket_promise = std::make_shared<std::promise<std::error_code>>();
    auto bucket_future = bucket_promise->get_future();
    auto close_bucket_done = std::make_shared<std::atomic_bool>(false);
    auto cluster_close_saw_bucket_done = std::make_shared<std::atomic_bool>(false);
    auto close_bucket_promise = std::make_shared<std::promise<std::error_code>>();
    auto close_bucket_future = close_bucket_promise->get_future();
    auto close_promise = std::make_shared<std::promise<void>>();
    auto close_future = close_promise->get_future();

    asio::io_context io{};
    auto cluster = couchbase::core::cluster(io);
    io_thread_pool pool{ io, 4 };
    stop_io_on_exit unwind{ &io };

    cluster.open(make_core_origin(server), [open_promise](std::error_code ec) mutable {
      open_promise->set_value(ec);
    });
    assert_eq(open_future.wait_for(scaled_budget(5s)), std::future_status::ready, "cluster opened");
    assert_false(static_cast<bool>(open_future.get()), "cluster open succeeded");

    cluster.open_bucket("default", [bucket_promise](std::error_code ec) mutable {
      bucket_promise->set_value(ec);
    });
    assert_eq(
      bucket_future.wait_for(scaled_budget(5s)), std::future_status::ready, "bucket opened");
    assert_false(static_cast<bool>(bucket_future.get()), "bucket open succeeded");

    // Start close_bucket() and immediately call cluster.close(): cluster.close() must track the
    // draining bucket in closing_buckets_ and wait for its session close and callback before firing
    // its own callback.
    cluster.close_bucket("default",
                         [close_bucket_done, close_bucket_promise](std::error_code ec) mutable {
                           close_bucket_done->store(true, std::memory_order_release);
                           close_bucket_promise->set_value(ec);
                         });
    cluster.close([close_bucket_done, cluster_close_saw_bucket_done, close_promise]() mutable {
      cluster_close_saw_bucket_done->store(close_bucket_done->load(std::memory_order_acquire),
                                           std::memory_order_release);
      close_promise->set_value();
    });

    const auto c_status = close_future.wait_for(scaled_budget(5s));
    const auto cb_status = close_bucket_future.wait_for(scaled_budget(5s));
    if (c_status != std::future_status::ready || cb_status != std::future_status::ready) {
      io.stop();
    }
    unwind.disarm();
    pool.join();

    assert_eq(c_status, std::future_status::ready, "cluster::close() completed");
    assert_eq(cb_status, std::future_status::ready, "in-progress close_bucket() completed");
    assert_true(cluster_close_saw_bucket_done->load(std::memory_order_acquire),
                "cluster::close() waited for in-progress close_bucket() to finish draining");
  }
}

void
close_after_empty_bootstrap_nodes_open_completes_immediately([[maybe_unused]] context& ctx)
{
  auto open_promise = std::make_shared<std::promise<std::error_code>>();
  auto open_future = open_promise->get_future();
  auto close_promise = std::make_shared<std::promise<void>>();
  auto close_future = close_promise->get_future();

  asio::io_context io{};
  auto connstr = couchbase::core::utils::parse_connection_string("couchbase://");
  assert_true(connstr.bootstrap_nodes.empty(), "connection string has no bootstrap nodes");
  auto origin = couchbase::core::origin({}, connstr);
  couchbase::core::cluster cluster(io);
  io_thread_pool pool{ io, 1 };
  stop_io_on_exit unwind{ &io };

  cluster.open(origin, [open_promise](std::error_code ec) mutable {
    open_promise->set_value(ec);
  });

  const auto open_status = open_future.wait_for(scaled_budget(2s));
  if (open_status != std::future_status::ready) {
    io.stop();
  }
  assert_eq(open_status, std::future_status::ready, "open() with empty bootstrap nodes completes");
  assert_eq(open_future.get(),
            std::error_code{ couchbase::errc::common::invalid_argument },
            "open() reports invalid_argument");

  cluster.close([close_promise]() mutable {
    close_promise->set_value();
  });

  const auto close_status = close_future.wait_for(scaled_budget(2s));
  if (close_status != std::future_status::ready) {
    io.stop();
  }
  assert_eq(close_status,
            std::future_status::ready,
            "close() after failed open() completes without hanging");
  unwind.disarm();
  pool.join();
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(open_hands_sole_ownership_to_caller_with_default_transactions_config),
        {},
        timeout::network },
      { CASE(open_hands_sole_ownership_to_caller_with_custom_metadata_collection),
        {},
        timeout::network },
      { CASE(connect_with_missing_metadata_collection_succeeds_and_tears_down_cleanly),
        {},
        timeout::network },
      { CASE(connect_failure_tears_down_without_deadlock), {}, timeout::network },
      { CASE(connect_and_immediate_destroy_completes_in_flight_operations), {}, timeout::network },
      { CASE(deferred_requests_with_deadlines_are_safe_on_multithreaded_io_context),
        {},
        timeout::network },
      { CASE(wait_until_off_io_thread_cancel_is_tsan_clean), {}, timeout::network },
      { CASE(multithreaded_cluster_close_drains_mcbp_sessions_and_races_open),
        {},
        timeout::network },
      { CASE(cluster_close_waits_for_in_progress_close_bucket_drain), {}, timeout::network },
      { CASE(close_after_empty_bootstrap_nodes_open_completes_immediately) },
    },
  };
}

} // namespace couchbase::test
