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
#include "core/document_id.hxx"
#include "core/origin.hxx"
#include "core/transactions.hxx"
#include "core/transactions/attempt_context_impl.hxx"
#include "core/transactions/attempt_context_testing_hooks.hxx"
#include "core/transactions/cleanup_testing_hooks.hxx"
#include "core/transactions/error_class.hxx"
#include "core/transactions/internal/transactions_cleanup.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/codec/encoded_value.hxx>
#include <couchbase/transactions/transactions_config.hxx>

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/steady_timer.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

using couchbase::core::transactions::async_attempt_context;
using couchbase::core::transactions::attempt_context;
using couchbase::core::transactions::attempt_context_testing_hooks;
using couchbase::core::transactions::cleanup_testing_hooks;
using couchbase::core::transactions::error_class;
using couchbase::core::transactions::transaction_exception;
using couchbase::core::transactions::transaction_get_result;

auto
make_encoded_json() -> codec::encoded_value
{
  const std::string payload = R"({"k":"v"})";
  std::vector<std::byte> bytes;
  bytes.reserve(payload.size());
  for (const char ch : payload) {
    bytes.push_back(static_cast<std::byte>(ch));
  }
  return { std::move(bytes), 0x02U << 24U };
}

struct core_txn_fixture {
  bench::fake_server server{};
  asio::io_context io{};
  asio::executor_work_guard<asio::io_context::executor_type> guard{ asio::make_work_guard(io) };
  std::thread io_thread;
  core::cluster cluster;
  std::shared_ptr<core::transactions::transactions> txns;

  explicit core_txn_fixture(std::shared_ptr<attempt_context_testing_hooks> hooks,
                            bool cleanup_client_attempts = false)
    : io_thread([this] {
      io.run();
    })
    , cluster(io)
  {
    try {
      core::cluster_credentials auth{};
      auth.username = server.username();
      auth.password = server.password();
      core::cluster_options opts{};
      opts.bootstrap_timeout = scaled_budget(5s);
      opts.connect_timeout = scaled_budget(5s);
      const core::origin origin(
        std::move(auth), core::utils::parse_connection_string(server.connection_string(), opts));

      auto open_p = std::make_shared<std::promise<std::error_code>>();
      auto open_f = open_p->get_future();
      cluster.open(origin, [open_p](std::error_code ec) {
        open_p->set_value(ec);
      });
      assert_eq(open_f.wait_for(scaled_budget(5s)),
                std::future_status::ready,
                "core::cluster::open completes");
      assert_success(open_f.get(), "core::cluster::open succeeds");

      auto bkt_p = std::make_shared<std::promise<std::error_code>>();
      auto bkt_f = bkt_p->get_future();
      cluster.open_bucket("default", [bkt_p](std::error_code ec) {
        bkt_p->set_value(ec);
      });
      assert_eq(bkt_f.wait_for(scaled_budget(5s)),
                std::future_status::ready,
                "open_bucket(default) completes");
      assert_success(bkt_f.get(), "open_bucket(default) succeeds");

      couchbase::transactions::transactions_config cfg{};
      cfg.timeout(scaled_budget(5s));
      cfg.cleanup_config().cleanup_lost_attempts(false);
      cfg.cleanup_config().cleanup_client_attempts(cleanup_client_attempts);
      cfg.test_factories(std::move(hooks), std::make_shared<cleanup_testing_hooks>());

      auto [ec, created] = core::transactions::transactions::create(cluster, cfg).get();
      assert_success(ec, "transactions::create succeeds");
      txns = std::move(created);
    } catch (...) {
      tear_down();
      throw;
    }
  }

  ~core_txn_fixture()
  {
    tear_down();
  }

  void tear_down() noexcept
  {
    if (txns) {
      txns->close();
      txns.reset();
    }
    auto close_p = std::make_shared<std::promise<void>>();
    auto close_f = close_p->get_future();
    cluster.close([close_p]() {
      close_p->set_value();
    });
    close_f.wait_for(scaled_budget(5s));
    guard.reset();
    if (io_thread.joinable()) {
      io_thread.join();
    }
  }
};

// Runs one transaction inserting id1 with a wait shorter than timeout::network so a dropped-waiter
// stall reports the in-test assertion before the runner timeout.
auto
run_insert_and_wait(core_txn_fixture& env,
                    const core::document_id& id1,
                    std::shared_ptr<async_attempt_context>& captured_actx,
                    std::function<void(std::exception_ptr)> on_done) -> std::future_status
{
  auto done_p = std::make_shared<std::promise<void>>();
  auto done_f = done_p->get_future();
  env.txns->run(
    [&captured_actx, id1, on_done = std::move(on_done)](
      std::shared_ptr<async_attempt_context> actx) {
      captured_actx = actx;
      actx->insert(id1,
                   make_encoded_json(),
                   [on_done](std::exception_ptr e, std::optional<transaction_get_result>) {
                     on_done(std::move(e));
                   });
    },
    [done_p](std::optional<transaction_exception>,
             std::optional<couchbase::transactions::transaction_result>) {
      done_p->set_value();
    });
  return done_f.wait_for(scaled_budget(2s));
}

// FAIL_AMBIGUOUS retries SetATRPending; FAIL_PATH_ALREADY_EXISTS on the retry marks the attempt
// PENDING.
void
fail_ambiguous_then_path_exists_marks_attempt_pending([[maybe_unused]] context& ctx)
{
  auto hooks = std::make_shared<attempt_context_testing_hooks>();
  std::atomic<int> atr_pending_calls{ 0 };
  std::atomic<int> staged_insert_calls{ 0 };
  std::atomic<bool> observed_pending_state{ false };
  std::shared_ptr<async_attempt_context> captured_actx;

  hooks->before_atr_pending =
    [&atr_pending_calls](std::shared_ptr<attempt_context>,
                         core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      const int call = ++atr_pending_calls;
      if (call <= 2) {
        return cb(error_class::FAIL_AMBIGUOUS);
      }
      // Simulate the retried ATR pending finding its own entry already written.
      return cb(error_class::FAIL_PATH_ALREADY_EXISTS);
    };

  hooks->before_staged_insert =
    [&staged_insert_calls, &observed_pending_state](
      std::shared_ptr<attempt_context> actx,
      const std::string&,
      core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      auto impl = std::static_pointer_cast<core::transactions::attempt_context_impl>(actx);
      observed_pending_state.store(impl->state() == core::transactions::attempt_state::PENDING,
                                   std::memory_order_release);
      ++staged_insert_calls;
      return cb(error_class::FAIL_HARD);
    };

  core_txn_fixture env(hooks, /*cleanup_client_attempts=*/true);
  // Stop the background worker so add_attempt() entries remain observable in atr_queue_.
  env.txns->cleanup().stop();
  const core::document_id id{ "default", "_default", "_default", "doc-ambiguous" };

  assert_eq(run_insert_and_wait(env,
                                id,
                                captured_actx,
                                [](std::exception_ptr) {
                                }),
            std::future_status::ready,
            "transaction finishes after FAIL_AMBIGUOUS ATR pending retries");
  assert_eq(atr_pending_calls.load(), 3, "set_atr_pending retried twice on FAIL_AMBIGUOUS");
  assert_eq(staged_insert_calls.load(),
            1,
            "staged insert runs once FAIL_PATH_ALREADY_EXISTS resolves ATR pending");
  assert_true(observed_pending_state.load(std::memory_order_acquire),
              "FAIL_PATH_ALREADY_EXISTS marks the attempt state as PENDING");
  assert_eq(env.txns->cleanup().cleanup_queue_length(),
            std::size_t{ 1 },
            "failed PENDING attempt without rollback is queued for client-attempt cleanup");
}

// A FAIL_AMBIGUOUS retry that resolves through FAIL_PATH_ALREADY_EXISTS leaves an ATR entry, so a
// later rollback must abort it and an unsuccessful rollback must queue client-attempt cleanup.
void
path_already_exists_then_rollback_aborts_atr_entry([[maybe_unused]] context& ctx)
{
  auto hooks = std::make_shared<attempt_context_testing_hooks>();
  std::atomic<int> atr_pending_calls{ 0 };
  std::atomic<int> atr_aborted_calls{ 0 };
  const core::document_id id1{ "default", "_default", "_default", "doc-ambiguous-rollback" };
  std::shared_ptr<async_attempt_context> captured_actx;

  hooks->before_atr_pending =
    [&](std::shared_ptr<attempt_context>,
        core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      return cb(++atr_pending_calls == 1 ? error_class::FAIL_AMBIGUOUS
                                         : error_class::FAIL_PATH_ALREADY_EXISTS);
    };
  hooks->before_staged_insert =
    [](std::shared_ptr<attempt_context>,
       const std::string&,
       core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      return cb(error_class::FAIL_OTHER); // triggers rollback
    };
  hooks->before_atr_aborted =
    [&](std::shared_ptr<attempt_context>,
        core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      ++atr_aborted_calls;
      return cb(error_class::FAIL_HARD); // fake_server cannot answer the ATR abort write
    };

  core_txn_fixture env(hooks, /*cleanup_client_attempts=*/true);
  // Stop the background worker so add_attempt() entries remain observable in atr_queue_.
  env.txns->cleanup().stop();

  assert_eq(run_insert_and_wait(env,
                                id1,
                                captured_actx,
                                [](std::exception_ptr) {
                                }),
            std::future_status::ready,
            "transaction finishes");
  assert_eq(atr_pending_calls.load(), 2, "FAIL_AMBIGUOUS retried once");
  assert_true(atr_aborted_calls.load() >= 1, "rollback aborts the ATR entry");
  assert_eq(env.txns->cleanup().cleanup_queue_length(),
            std::size_t{ 1 },
            "failed PENDING attempt is queued for client-attempt cleanup");
}

// Concurrent mutations serialize behind one in-flight ATR pending write while mutex_ stays
// unlocked across hooks and continuations.
void
concurrent_mutations_serialize_atr_pending_without_holding_mutex([[maybe_unused]] context& ctx)
{
  auto hooks = std::make_shared<attempt_context_testing_hooks>();
  std::atomic<int> atr_pending_calls{ 0 };
  std::atomic<bool> atr_pending_finished{ false };
  std::atomic<int> staged_before_atr_ready{ 0 };
  std::atomic<int> staged_insert_calls{ 0 };

  const core::document_id id1{ "default", "_default", "_default", "doc-concurrent-1" };
  const core::document_id id2{ "default", "_default", "_default", "doc-concurrent-2" };
  const core::document_id id3{ "default", "_default", "_default", "doc-concurrent-3" };
  const core::document_id id4{ "default", "_default", "_default", "doc-concurrent-4" };

  std::shared_ptr<async_attempt_context> captured_actx;
  asio::io_context* io_ptr{ nullptr };

  hooks->before_atr_pending =
    [&](std::shared_ptr<attempt_context>,
        core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      ++atr_pending_calls;
      // Re-enter ATR selection from before_atr_pending(); mutex_ must be unlocked.
      captured_actx->insert(
        id2, make_encoded_json(), [](std::exception_ptr, std::optional<transaction_get_result>) {
        });

      auto timer = std::make_shared<asio::steady_timer>(*io_ptr, 25ms);
      auto shared_cb =
        std::make_shared<core::utils::movable_function<void(std::optional<error_class>)>>(
          std::move(cb));
      timer->async_wait([timer, shared_cb, &atr_pending_finished](std::error_code) {
        atr_pending_finished.store(true, std::memory_order_release);
        (*shared_cb)(error_class::FAIL_PATH_ALREADY_EXISTS);
      });
    };

  hooks->before_staged_insert =
    [&](std::shared_ptr<attempt_context>,
        const std::string& doc_key,
        core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      if (!atr_pending_finished.load(std::memory_order_acquire)) {
        ++staged_before_atr_ready;
      }
      ++staged_insert_calls;
      // id1 starts id3 on the ready path; id3 starts id4 from inside the ready continuation.
      if (doc_key == id1.key()) {
        captured_actx->insert(
          id3, make_encoded_json(), [](std::exception_ptr, std::optional<transaction_get_result>) {
          });
      } else if (doc_key == id3.key()) {
        captured_actx->insert(
          id4, make_encoded_json(), [](std::exception_ptr, std::optional<transaction_get_result>) {
          });
      }
      return cb(error_class::FAIL_HARD);
    };

  core_txn_fixture env(hooks);
  io_ptr = &env.io;

  assert_eq(run_insert_and_wait(env,
                                id1,
                                captured_actx,
                                [](std::exception_ptr) {
                                }),
            std::future_status::ready,
            "concurrent mutations finish without deadlocking mutex_");
  assert_eq(
    atr_pending_calls.load(), 1, "only one ATR pending write runs for concurrent mutations");
  assert_eq(
    staged_before_atr_ready.load(), 0, "no staged insert starts before ATR pending completes");
  assert_eq(staged_insert_calls.load(),
            4,
            "all four mutations reach before_staged_insert after ATR pending");
}

// SetATRPending failing must deliver its error to every mutation queued behind it without staging.
void
atr_pending_error_fails_every_queued_mutation([[maybe_unused]] context& ctx)
{
  auto hooks = std::make_shared<attempt_context_testing_hooks>();
  std::atomic<int> failed{ 0 };
  std::atomic<int> staged_insert_calls{ 0 };
  const core::document_id id1{ "default", "_default", "_default", "doc-error-1" };
  const core::document_id id2{ "default", "_default", "_default", "doc-error-2" };
  std::shared_ptr<async_attempt_context> captured_actx;
  auto on_done = [&failed](std::exception_ptr e) {
    if (e) {
      ++failed;
    }
  };

  hooks->before_atr_pending =
    [&](std::shared_ptr<attempt_context>,
        core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      captured_actx->insert(id2,
                            make_encoded_json(),
                            [on_done](std::exception_ptr e, std::optional<transaction_get_result>) {
                              on_done(std::move(e));
                            });
      return cb(error_class::FAIL_OTHER);
    };
  hooks->before_staged_insert =
    [&](std::shared_ptr<attempt_context>,
        const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      ++staged_insert_calls;
      return cb(error_class::FAIL_HARD);
    };

  core_txn_fixture env(hooks);
  assert_eq(run_insert_and_wait(env, id1, captured_actx, on_done),
            std::future_status::ready,
            "transaction finishes after SetATRPending fails");
  assert_eq(failed.load(), 2, "both mutations receive the SetATRPending error");
  assert_eq(staged_insert_calls.load(), 0, "no mutation stages after SetATRPending fails");
}

// An exception during ATR selection must fail every mutation queued behind it without staging.
void
throwing_atr_selection_fails_every_queued_mutation([[maybe_unused]] context& ctx)
{
  auto hooks = std::make_shared<attempt_context_testing_hooks>();
  std::atomic<int> failed{ 0 };
  std::atomic<int> staged_insert_calls{ 0 };
  const core::document_id id1{ "default", "_default", "_default", "doc-select-throw-1" };
  const core::document_id id2{ "default", "_default", "_default", "doc-select-throw-2" };
  std::shared_ptr<async_attempt_context> captured_actx;
  auto on_done = [&failed](std::exception_ptr e) {
    if (e) {
      ++failed;
    }
  };

  hooks->random_atr_id_for_vbucket =
    [&](std::shared_ptr<attempt_context>) -> std::optional<const std::string> {
    captured_actx->insert(id2,
                          make_encoded_json(),
                          [on_done](std::exception_ptr e, std::optional<transaction_get_result>) {
                            on_done(std::move(e));
                          });
    throw std::runtime_error("random_atr_id_for_vbucket throws");
  };
  hooks->before_staged_insert =
    [&](std::shared_ptr<attempt_context>,
        const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      ++staged_insert_calls;
      return cb(error_class::FAIL_HARD);
    };

  core_txn_fixture env(hooks);
  assert_eq(run_insert_and_wait(env, id1, captured_actx, on_done),
            std::future_status::ready,
            "transaction finishes after ATR selection throws");
  assert_eq(failed.load(), 2, "both mutations receive the ATR selection error");
  assert_eq(staged_insert_calls.load(), 0, "no mutation stages after ATR selection throws");
}

// An exception thrown out of a waiter continuation after invoking its completion callback must
// not abort waiter fan-out or double-complete the operation.
void
hook_exception_after_callback_does_not_abandon_queued_mutations([[maybe_unused]] context& ctx)
{
  const core::document_id id1{ "default", "_default", "_default", "atr-fanout-1" };
  const core::document_id id2{ "default", "_default", "_default", "atr-fanout-2" };

  auto hooks = std::make_shared<attempt_context_testing_hooks>();
  std::atomic<int> cb1_calls{ 0 };
  std::atomic<int> cb2_calls{ 0 };
  std::shared_ptr<async_attempt_context> captured_actx;
  asio::io_context* io_ptr{ nullptr };

  hooks->before_atr_pending =
    [&](std::shared_ptr<attempt_context>,
        core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      captured_actx->insert(
        id2,
        make_encoded_json(),
        [&cb2_calls](std::exception_ptr, std::optional<transaction_get_result>) {
          ++cb2_calls;
        });

      auto timer = std::make_shared<asio::steady_timer>(*io_ptr, 25ms);
      auto shared_cb =
        std::make_shared<core::utils::movable_function<void(std::optional<error_class>)>>(
          std::move(cb));
      timer->async_wait([timer, shared_cb](std::error_code) {
        (*shared_cb)(error_class::FAIL_PATH_ALREADY_EXISTS);
      });
    };

  hooks->before_staged_insert =
    [&](std::shared_ptr<attempt_context>,
        const std::string& doc_key,
        core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      cb(error_class::FAIL_HARD);
      if (doc_key == id1.key()) {
        throw std::runtime_error("post-callback hook failure");
      }
    };

  core_txn_fixture env(hooks);
  io_ptr = &env.io;

  assert_eq(run_insert_and_wait(env,
                                id1,
                                captured_actx,
                                [&cb1_calls](std::exception_ptr) {
                                  ++cb1_calls;
                                }),
            std::future_status::ready,
            "queued mutations still complete after an earlier waiter throws");
  assert_eq(cb1_calls.load(), 1, "first mutation callback runs exactly once");
  assert_eq(cb2_calls.load(), 1, "second queued mutation callback runs exactly once");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(fail_ambiguous_then_path_exists_marks_attempt_pending), {}, timeout::network },
      { CASE(path_already_exists_then_rollback_aborts_atr_entry), {}, timeout::network },
      { CASE(concurrent_mutations_serialize_atr_pending_without_holding_mutex),
        {},
        timeout::network },
      { CASE(atr_pending_error_fails_every_queued_mutation), {}, timeout::network },
      { CASE(throwing_atr_selection_fails_every_queued_mutation), {}, timeout::network },
      { CASE(hook_exception_after_callback_does_not_abandon_queued_mutations),
        {},
        timeout::network },
    },
  };
}

} // namespace couchbase::test
