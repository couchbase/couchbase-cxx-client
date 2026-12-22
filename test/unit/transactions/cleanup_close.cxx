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
#include "core/origin.hxx"
#include "core/transactions.hxx"
#include "core/transactions/cleanup_testing_hooks.hxx"
#include "core/transactions/error_class.hxx"
#include "core/transactions/internal/transactions_cleanup.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/fork_event.hxx>
#include <couchbase/transactions/transaction_keyspace.hxx>
#include <couchbase/transactions/transactions_config.hxx>

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

using couchbase::core::transactions::cleanup_testing_hooks;
using couchbase::core::transactions::error_class;

struct fake_cleanup_fixture {
  bench::fake_server server{};
  asio::io_context io{};
  asio::executor_work_guard<asio::io_context::executor_type> guard{ asio::make_work_guard(io) };
  std::thread io_thread;
  core::cluster cluster;

  fake_cleanup_fixture()
    : io_thread([this] {
      io.run();
    })
    , cluster(io)
  {
    core::cluster_credentials auth{};
    auth.username = server.username();
    auth.password = server.password();
    auto origin =
      core::origin(auth, core::utils::parse_connection_string(server.connection_string()));

    {
      std::promise<std::error_code> p;
      cluster.open(origin, [&p](std::error_code ec) {
        p.set_value(ec);
      });
      assert_success(p.get_future().get(), "open cluster against fake_server");
    }
    {
      std::promise<std::error_code> p;
      cluster.open_bucket("default", [&p](std::error_code ec) {
        p.set_value(ec);
      });
      assert_success(p.get_future().get(), "open default bucket");
    }
  }

  void close_cluster()
  {
    if (!cluster.is_closed()) {
      std::promise<void> p;
      cluster.close([&p]() {
        p.set_value();
      });
      p.get_future().get();
    }
  }

  ~fake_cleanup_fixture()
  {
    close_cluster();
    guard.reset();
    if (io_thread.joinable()) {
      io_thread.join();
    }
  }
};

// Two or more threads calling transactions::close() concurrently run teardown once and wait until
// it finishes before any caller returns.
void
concurrent_close_runs_removal_once_and_waits_for_completion([[maybe_unused]] context& ctx)
{
  fake_cleanup_fixture env;

  auto hooks = std::make_shared<cleanup_testing_hooks>();
  std::atomic<int> remove_calls{ 0 };
  std::atomic<bool> remove_finished{ false };
  hooks->client_record_before_remove_client =
    [&](const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      remove_calls.fetch_add(1, std::memory_order_relaxed);
      std::this_thread::sleep_for(120ms);
      remove_finished.store(true, std::memory_order_release);
      handler(couchbase::core::transactions::FAIL_DOC_NOT_FOUND);
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_client_attempts(true);
  cfg.cleanup_config().cleanup_lost_attempts(true);
  cfg.cleanup_config().add_collection({ "default", "_default", "_default" });
  auto built = cfg.build();
  built.cleanup_hooks = hooks;

  auto [ec, created] = core::transactions::transactions::create(env.cluster, built).get();
  assert_success(ec, "create transactions");
  auto txns = std::move(created);
  txns->cleanup().add_client_record_collection({ "default", "_default", "_default" });

  constexpr std::size_t num_threads = 8;
  std::atomic<std::size_t> arrived{ 0 };
  std::atomic<std::size_t> returned_before_completion{ 0 };
  std::vector<std::thread> callers;
  callers.reserve(num_threads);

  for (std::size_t i = 0; i < num_threads; ++i) {
    callers.emplace_back([&]() {
      arrived.fetch_add(1, std::memory_order_acq_rel);
      while (arrived.load(std::memory_order_acquire) < num_threads) {
        std::this_thread::yield();
      }
      txns->close();
      if (!remove_finished.load(std::memory_order_acquire)) {
        returned_before_completion.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }
  for (auto& t : callers) {
    t.join();
  }

  assert_eq(remove_calls.load(), 1, "client record removal executes exactly once");
  assert_eq(returned_before_completion.load(),
            std::size_t{ 0 },
            "every concurrent close() waits for teardown to complete");
}

// Explicit close() followed by releasing the last reference either on the test thread or on the
// I/O thread does not run a second removal or trigger the I/O-thread destructor check.
void
explicit_close_followed_by_destruction_sends_no_second_removal([[maybe_unused]] context& ctx)
{
  fake_cleanup_fixture env;

  auto hooks = std::make_shared<cleanup_testing_hooks>();
  std::atomic<int> remove_calls{ 0 };
  hooks->client_record_before_remove_client =
    [&](const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      remove_calls.fetch_add(1, std::memory_order_relaxed);
      handler(couchbase::core::transactions::FAIL_DOC_NOT_FOUND);
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_client_attempts(true);
  cfg.cleanup_config().cleanup_lost_attempts(true);
  cfg.cleanup_config().add_collection({ "default", "_default", "_default" });
  auto built = cfg.build();
  built.cleanup_hooks = hooks;

  // First instance: destroy on the test thread so a repeated removal is observable even under
  // NDEBUG without running on the I/O thread.
  {
    auto [ec, created] = core::transactions::transactions::create(env.cluster, built).get();
    assert_success(ec, "create first transactions instance");
    auto txns = std::move(created);
    txns->cleanup().add_client_record_collection({ "default", "_default", "_default" });

    txns->close();
    assert_eq(remove_calls.load(), 1, "explicit close runs client record removal once");
    txns.reset();
    assert_eq(
      remove_calls.load(), 1, "destroying closed transactions off I/O thread skips removal");
  }

  // Second instance: destroy on the SDK I/O thread after explicit close().
  {
    auto [ec, created] = core::transactions::transactions::create(env.cluster, built).get();
    assert_success(ec, "create second transactions instance");
    auto txns = std::move(created);
    txns->cleanup().add_client_record_collection({ "default", "_default", "_default" });

    txns->close();
    assert_eq(remove_calls.load(), 2, "second instance runs client record removal once");

    std::promise<void> destroyed;
    auto destroyed_future = destroyed.get_future();
    asio::post(env.io, [txns = std::move(txns), destroyed = std::move(destroyed)]() mutable {
      txns.reset();
      destroyed.set_value();
    });
    assert_eq(destroyed_future.wait_for(5s),
              std::future_status::ready,
              "destroying closed transactions on I/O thread returns immediately");
    assert_eq(remove_calls.load(), 2, "I/O-thread destructor does not repeat removal");
  }
}

// Blocking client-record removal skips immediately when invoked on the SDK I/O thread.
void
remove_client_record_on_io_thread_skips_blocking_removal([[maybe_unused]] context& ctx)
{
  fake_cleanup_fixture env;

  auto hooks = std::make_shared<cleanup_testing_hooks>();
  std::atomic<int> remove_calls{ 0 };
  hooks->client_record_before_remove_client =
    [&](const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      remove_calls.fetch_add(1, std::memory_order_relaxed);
      handler(couchbase::core::transactions::FAIL_DOC_NOT_FOUND);
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_client_attempts(false);
  cfg.cleanup_config().cleanup_lost_attempts(false);
  auto built = cfg.build();
  built.cleanup_hooks = hooks;

  auto [ec, created] = core::transactions::transactions::create(env.cluster, built).get();
  assert_success(ec, "create transactions");
  auto txns = std::move(created);
  txns->cleanup().add_client_record_collection({ "default", "_default", "_default" });

  std::promise<void> done;
  auto done_future = done.get_future();
  asio::post(env.io, [&txns, &done]() {
    txns->cleanup().remove_client_record_from_all_buckets(txns->cleanup().client_uuid());
    done.set_value();
  });
  assert_eq(done_future.wait_for(5s),
            std::future_status::ready,
            "I/O-thread client record removal returns immediately");
  assert_eq(
    remove_calls.load(), 0, "removal skips dispatching when called directly on the I/O thread");

  txns->close();
  assert_eq(remove_calls.load(), 1, "subsequent close() off the I/O thread removes the record");
}

// close() returns within a bounded time when the cluster's io_context has stopped while
// lost-attempt workers are actively blocked on KV operations.
void
close_against_stopped_io_context_with_active_workers_returns_promptly([[maybe_unused]] context& ctx)
{
  // Silent TCP acceptor so bootstrap stays pending while worker requests park on io_context.
  asio::io_context blackhole_io{};
  asio::ip::tcp::acceptor acceptor(blackhole_io,
                                   asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
  const auto port = acceptor.local_endpoint().port();

  asio::io_context io{};
  auto guard = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });
  core::cluster cluster{ io };

  core::cluster_credentials auth{};
  auth.username = "Administrator";
  auth.password = "password";
  auto origin = core::origin(
    auth, core::utils::parse_connection_string("couchbase://127.0.0.1:" + std::to_string(port)));
  cluster.open(origin, [](std::error_code) {
  });

  auto hooks = std::make_shared<cleanup_testing_hooks>();
  std::promise<void> worker_dispatched;
  auto worker_dispatched_future = worker_dispatched.get_future();
  std::atomic<bool> signaled{ false };
  hooks->client_record_before_get =
    [&](const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      if (!signaled.exchange(true)) {
        worker_dispatched.set_value();
      }
      handler({});
    };

  std::atomic<int> remove_calls{ 0 };
  hooks->client_record_before_remove_client =
    [&](const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      remove_calls.fetch_add(1, std::memory_order_relaxed);
      handler({});
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_client_attempts(true);
  cfg.cleanup_config().cleanup_lost_attempts(true);
  cfg.cleanup_config().add_collection({ "default", "_default", "_default" });
  auto built = cfg.build();
  built.cleanup_hooks = hooks;

  auto [ec, created] = core::transactions::transactions::create(cluster, built).get();
  assert_success(ec, "create transactions");
  auto txns = std::move(created);
  txns->cleanup().add_client_record_collection({ "default", "_default", "_default" });

  assert_eq(worker_dispatched_future.wait_for(5s),
            std::future_status::ready,
            "lost-attempt cleanup worker entered get_active_clients");
  std::this_thread::sleep_for(20ms);

  io.stop();
  guard.reset();
  io_thread.join();

  const auto start = std::chrono::steady_clock::now();
  txns->close();
  const auto elapsed = std::chrono::steady_clock::now() - start;

  assert_true(elapsed < 1500ms, "close() returns promptly without blocking on stopped io_context");
  assert_eq(
    remove_calls.load(), 0, "client record removal is skipped when io_context is already stopped");

  txns.reset();
  io.restart();
  auto cleanup_guard = asio::make_work_guard(io);
  std::thread cleanup_io_thread([&io]() {
    io.run();
  });
  {
    std::promise<void> closed;
    cluster.close([&closed]() {
      closed.set_value();
    });
    closed.get_future().get();
  }
  cleanup_guard.reset();
  cleanup_io_thread.join();
}

// close() skips removal on a stopped io_context while the bucket is still registered.
void
close_with_open_bucket_and_stopped_io_context_skips_removal([[maybe_unused]] context& ctx)
{
  fake_cleanup_fixture env;

  auto hooks = std::make_shared<cleanup_testing_hooks>();
  std::atomic<int> remove_calls{ 0 };
  hooks->client_record_before_remove_client =
    [&](const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      remove_calls.fetch_add(1, std::memory_order_relaxed);
      handler({});
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_client_attempts(false);
  cfg.cleanup_config().cleanup_lost_attempts(false);
  auto built = cfg.build();
  built.cleanup_hooks = hooks;

  auto [ec, created] = core::transactions::transactions::create(env.cluster, built).get();
  assert_success(ec, "create transactions");
  auto txns = std::move(created);
  txns->cleanup().add_client_record_collection({ "default", "_default", "_default" });

  env.io.stop();
  env.io_thread.join();

  txns->close();
  const auto calls = remove_calls.load();

  // The fixture needs a running io_context to close the cluster.
  env.io.restart();
  env.io_thread = std::thread([&env]() {
    env.io.run();
  });
  assert_eq(calls, 0, "removal is skipped on stopped io_context while bucket is still registered");
}

// When io_context is not being polled (io.stopped() is false), close() dispatches all tracked
// keyspaces under one shared 500 ms deadline rather than multiplying by keyspace count.
void
close_against_unstarted_io_context_bounds_multiple_keyspaces([[maybe_unused]] context& ctx)
{
  fake_cleanup_fixture env;

  auto hooks = std::make_shared<cleanup_testing_hooks>();
  std::atomic<int> remove_calls{ 0 };
  hooks->client_record_before_remove_client =
    [&](const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      remove_calls.fetch_add(1, std::memory_order_relaxed);
      handler({});
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_client_attempts(false);
  cfg.cleanup_config().cleanup_lost_attempts(false);
  auto built = cfg.build();
  built.cleanup_hooks = hooks;

  auto txns = std::make_shared<core::transactions::transactions>(env.cluster, built);
  for (int i = 0; i < 6; ++i) {
    txns->cleanup().add_client_record_collection(
      { "default", "_default", "col_" + std::to_string(i) });
  }

  // Stop the I/O thread and reset io_context so io.stopped() is false while no thread polls it.
  env.io.stop();
  env.io_thread.join();
  env.io.restart();

  const auto start = std::chrono::steady_clock::now();
  txns->close();
  const auto elapsed = std::chrono::steady_clock::now() - start;

  // Resume the I/O thread so fixture teardown closes the cluster cleanly.
  env.io_thread = std::thread([&env]() {
    env.io.run();
  });

  assert_eq(remove_calls.load(), 6, "every tracked keyspace is dispatched once in parallel");
  assert_true(elapsed >= 400ms && elapsed < 2000ms,
              "close() completes within one shared 500 ms removal window");
  txns.reset();
}

// Closing transactions after cluster::close() begins skips remote removal immediately even while
// the bucket is still registered and io_context is not stopped.
void
close_after_cluster_close_skips_removal_immediately([[maybe_unused]] context& ctx)
{
  fake_cleanup_fixture env;

  auto hooks = std::make_shared<cleanup_testing_hooks>();
  std::atomic<int> remove_calls{ 0 };
  hooks->client_record_before_remove_client =
    [&](const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      remove_calls.fetch_add(1, std::memory_order_relaxed);
      handler({});
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_client_attempts(false);
  cfg.cleanup_config().cleanup_lost_attempts(false);
  auto built = cfg.build();
  built.cleanup_hooks = hooks;

  auto [ec, created] = core::transactions::transactions::create(env.cluster, built).get();
  assert_success(ec, "create transactions");
  auto txns = std::move(created);
  for (int i = 0; i < 4; ++i) {
    txns->cleanup().add_client_record_collection(
      { "default", "_default", "col_" + std::to_string(i) });
  }

  // Pause io_context so cluster.close() sets is_closed() while the bucket remains registered and
  // io_context.stopped() stays false.
  env.io.stop();
  env.io_thread.join();
  env.io.restart();

  std::promise<void> cluster_closed;
  auto cluster_closed_future = cluster_closed.get_future();
  env.cluster.close([&cluster_closed]() {
    cluster_closed.set_value();
  });
  assert_true(env.cluster.is_closed(), "cluster reports closed immediately after cluster::close()");
  assert_true(env.cluster.find_bucket_by_name("default") != nullptr,
              "bucket remains registered until io_context runs close teardown");

  const auto start = std::chrono::steady_clock::now();
  txns->close();
  const auto elapsed = std::chrono::steady_clock::now() - start;

  env.io_thread = std::thread([&env]() {
    env.io.run();
  });
  assert_eq(cluster_closed_future.wait_for(5s),
            std::future_status::ready,
            "cluster::close() completes once io_context resumes");

  assert_eq(remove_calls.load(), 0, "remote removal is skipped once cluster::is_closed() is true");
  assert_true(elapsed < 500ms, "close() against a closed cluster returns immediately");
}

// notify_fork(parent) after close() is a no-op and does not respawn worker threads.
void
notify_fork_parent_after_close_does_not_respawn_workers([[maybe_unused]] context& ctx)
{
  fake_cleanup_fixture env;

  auto hooks = std::make_shared<cleanup_testing_hooks>();
  std::atomic<int> get_calls{ 0 };
  std::atomic<int> remove_calls{ 0 };
  hooks->client_record_before_get =
    [&](const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      get_calls.fetch_add(1, std::memory_order_relaxed);
      handler({});
    };
  hooks->client_record_before_remove_client =
    [&](const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      remove_calls.fetch_add(1, std::memory_order_relaxed);
      handler(couchbase::core::transactions::FAIL_DOC_NOT_FOUND);
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_client_attempts(true);
  cfg.cleanup_config().cleanup_lost_attempts(true);
  cfg.cleanup_config().add_collection({ "default", "_default", "_default" });
  auto built = cfg.build();
  built.cleanup_hooks = hooks;

  auto [ec, created] = core::transactions::transactions::create(env.cluster, built).get();
  assert_success(ec, "create transactions");
  auto txns = std::move(created);
  txns->cleanup().add_client_record_collection({ "default", "_default", "_default" });

  txns->close();
  const int gets_after_close = get_calls.load();
  txns->notify_fork(couchbase::fork_event::parent);
  std::this_thread::sleep_for(50ms);

  assert_eq(get_calls.load(),
            gets_after_close,
            "notify_fork(parent) after close() spawns no cleanup workers");
  assert_eq(remove_calls.load(), 1, "removal stays once-only");
  txns.reset();
}

// Hook execution time in client_record_before_remove_client is excluded from the 500 ms KV removal
// budget so slow test hooks do not starve the mutate_in request.
void
blocking_remove_hook_does_not_starve_kv_removal_budget([[maybe_unused]] context& ctx)
{
  fake_cleanup_fixture env;

  auto hooks = std::make_shared<cleanup_testing_hooks>();
  std::atomic<int> remove_calls{ 0 };
  hooks->client_record_before_remove_client =
    [&](const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      const int call = remove_calls.fetch_add(1, std::memory_order_relaxed);
      if (call == 0) {
        std::this_thread::sleep_for(650ms);
        // fake_server answers the request with a retryable error. A wait deadline that included the
        // hook would already have expired, and removal would not be retried.
        return handler({});
      }
      handler(couchbase::core::transactions::FAIL_DOC_NOT_FOUND);
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_client_attempts(false);
  cfg.cleanup_config().cleanup_lost_attempts(false);
  auto built = cfg.build();
  built.cleanup_hooks = hooks;

  auto [ec, created] = core::transactions::transactions::create(env.cluster, built).get();
  assert_success(ec, "create transactions");
  auto txns = std::move(created);
  txns->cleanup().add_client_record_collection({ "default", "_default", "_default" });

  txns->close();
  assert_eq(
    remove_calls.load(), 2, "KV roundtrip ran after >500ms blocking hook and retried cleanly");
}

// A removal that never completes in one keyspace does not prevent removal in the next.
void
stalled_keyspace_does_not_skip_removal_from_the_next([[maybe_unused]] context& ctx)
{
  fake_cleanup_fixture env;

  auto hooks = std::make_shared<cleanup_testing_hooks>();
  std::atomic<int> calls{ 0 };
  std::atomic<int> completed{ 0 };
  hooks->client_record_before_remove_client =
    [&](const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      if (calls.fetch_add(1, std::memory_order_relaxed) == 0) {
        return handler({}); // sent, but never answered: nothing polls io_context
      }
      // The first keyspace is still in flight, so this call belongs to the second one.
      completed.fetch_add(1, std::memory_order_relaxed);
      handler(couchbase::core::transactions::FAIL_DOC_NOT_FOUND);
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_client_attempts(false);
  cfg.cleanup_config().cleanup_lost_attempts(false);
  auto built = cfg.build();
  built.cleanup_hooks = hooks;

  auto [ec, created] = core::transactions::transactions::create(env.cluster, built).get();
  assert_success(ec, "create transactions");
  auto txns = std::move(created);
  txns->cleanup().add_client_record_collection({ "default", "_default", "col_0" });
  txns->cleanup().add_client_record_collection({ "default", "_default", "col_1" });

  env.io.stop();
  env.io_thread.join();
  env.io.restart();

  txns->close();

  // The fixture needs a running io_context to close the cluster.
  env.io_thread = std::thread([&env]() {
    env.io.run();
  });
  assert_eq(completed.load(), 1, "removal runs in the keyspace after the stalled one");
}

// On a live cluster, close() waits up to the grace period for an in-flight client-record write to
// finish before issuing client-record removal.
void
close_waits_grace_period_for_in_flight_client_record_write([[maybe_unused]] context& ctx)
{
  // Outlives env, whose I/O thread may still write to it when an assertion fails.
  std::atomic<bool> io_delay_done{ false };
  fake_cleanup_fixture env;

  auto hooks = std::make_shared<cleanup_testing_hooks>();
  std::promise<void> ready_to_close;
  auto ready_to_close_future = ready_to_close.get_future();
  std::atomic<bool> create_seen{ false };
  std::atomic<bool> write_finished_before_remove{ false };

  hooks->client_record_before_create =
    [&](const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      if (!create_seen.exchange(true)) {
        // Hold the I/O thread for 120 ms so the create_client_record mutate_in sits in flight while
        // close() runs and finishes within the 500 ms live_write_stop_grace window.
        std::promise<void> blocker_started;
        auto blocker_started_future = blocker_started.get_future();
        asio::post(env.io, [&blocker_started, &io_delay_done]() {
          blocker_started.set_value();
          std::this_thread::sleep_for(120ms);
          io_delay_done.store(true, std::memory_order_release);
        });
        blocker_started_future.wait();
        ready_to_close.set_value();
      }
      handler({});
    };
  hooks->client_record_before_remove_client =
    [&](const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      write_finished_before_remove.store(io_delay_done.load(std::memory_order_acquire),
                                         std::memory_order_release);
      handler(couchbase::core::transactions::FAIL_DOC_NOT_FOUND);
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_client_attempts(false);
  cfg.cleanup_config().cleanup_lost_attempts(true);
  cfg.cleanup_config().add_collection({ "default", "_default", "_default" });
  auto built = cfg.build();
  built.cleanup_hooks = hooks;

  auto [ec, created] = core::transactions::transactions::create(env.cluster, built).get();
  assert_success(ec, "create transactions");
  auto txns = std::move(created);
  txns->cleanup().add_client_record_collection({ "default", "_default", "_default" });

  assert_eq(ready_to_close_future.wait_for(5s),
            std::future_status::ready,
            "worker reached create_client_record");
  // Let the worker enter wait_for_kv_op(wait_mode::grace_on_stop) before close() signals stop.
  std::this_thread::sleep_for(20ms);

  txns->close();
  assert_true(write_finished_before_remove.load(std::memory_order_acquire),
              "close() waited for the in-flight client-record write within the grace window");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(concurrent_close_runs_removal_once_and_waits_for_completion), {}, timeout::network },
      { CASE(explicit_close_followed_by_destruction_sends_no_second_removal),
        {},
        timeout::network },
      { CASE(remove_client_record_on_io_thread_skips_blocking_removal), {}, timeout::network },
      { CASE(close_against_stopped_io_context_with_active_workers_returns_promptly),
        {},
        timeout::slow },
      { CASE(close_with_open_bucket_and_stopped_io_context_skips_removal), {}, timeout::network },
      { CASE(close_against_unstarted_io_context_bounds_multiple_keyspaces), {}, timeout::slow },
      { CASE(close_after_cluster_close_skips_removal_immediately), {}, timeout::network },
      { CASE(notify_fork_parent_after_close_does_not_respawn_workers), {}, timeout::network },
      { CASE(blocking_remove_hook_does_not_starve_kv_removal_budget), {}, timeout::network },
      { CASE(stalled_keyspace_does_not_skip_removal_from_the_next), {}, timeout::network },
      { CASE(close_waits_grace_period_for_in_flight_client_record_write), {}, timeout::network },
    },
  };
}

} // namespace couchbase::test
