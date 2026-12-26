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
#include "utils/topology_fixtures.hxx"

#include "core/cluster.hxx"
#include "core/document_id.hxx"
#include "core/operations.hxx"
#include "core/origin.hxx"
#include "core/transactions.hxx"
#include "core/transactions/attempt_context_impl.hxx"
#include "core/transactions/attempt_context_testing_hooks.hxx"
#include "core/transactions/cleanup_testing_hooks.hxx"
#include "core/transactions/error_class.hxx"
#include "core/transactions/error_list.hxx"
#include "core/transactions/forward_compat.hxx"
#include "core/transactions/get_multi_fetch.hxx"
#include "core/transactions/internal/exceptions_internal.hxx"
#include "core/transactions/internal/transaction_context.hxx"
#include "core/transactions/internal/utils.hxx"
#include "core/transactions/result.hxx"
#include "core/transactions/staged_mutation.hxx"
#include "core/transactions/waitable_op_list.hxx"
#include "core/utils/binary.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/codec/encoded_value.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/transactions.hxx>

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/steady_timer.hpp>
#include <tao/json/value.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <deque>
#include <exception>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;
namespace txns = couchbase::core::transactions;
using hook_cb = core::utils::movable_function<void(std::optional<txns::error_class>)>;

constexpr auto long_txn_timeout = 60s;
constexpr auto prompt_wait_limit = 5s;

struct scoped_thread {
  std::thread t;

  template<typename Fn>
  explicit scoped_thread(Fn&& fn)
    : t(std::forward<Fn>(fn))
  {
  }

  ~scoped_thread()
  {
    join();
  }

  scoped_thread(const scoped_thread&) = delete;
  auto operator=(const scoped_thread&) -> scoped_thread& = delete;
  scoped_thread(scoped_thread&&) = delete;
  auto operator=(scoped_thread&&) -> scoped_thread& = delete;

  void join()
  {
    if (t.joinable()) {
      t.join();
    }
  }
};

struct signal_gate {
  std::shared_ptr<std::promise<void>> promise{ std::make_shared<std::promise<void>>() };
  std::shared_ptr<std::atomic<bool>> fired{ std::make_shared<std::atomic<bool>>(false) };

  [[nodiscard]] auto future() const -> std::future<void>
  {
    return promise->get_future();
  }

  void release() const noexcept
  {
    if (!fired->exchange(true, std::memory_order_acq_rel)) {
      promise->set_value();
    }
  }

  ~signal_gate()
  {
    release();
  }

  signal_gate() = default;
  signal_gate(const signal_gate&) = delete;
  auto operator=(const signal_gate&) -> signal_gate& = delete;
  signal_gate(signal_gate&&) = delete;
  auto operator=(signal_gate&&) -> signal_gate& = delete;
};

void
wait_ready(std::future<void>& f,
           std::string_view message,
           source_location loc = source_location::current())
{
  assert_eq(f.wait_for(scaled_budget(prompt_wait_limit)), std::future_status::ready, message, loc);
  f.get();
}

template<typename T>
auto
wait_ready(std::future<T>& f,
           std::string_view message,
           source_location loc = source_location::current()) -> T
{
  assert_eq(f.wait_for(scaled_budget(prompt_wait_limit)), std::future_status::ready, message, loc);
  return f.get();
}

auto
make_doc_id(std::string key) -> core::document_id
{
  return { "default", "_default", "_default", std::move(key) };
}

auto
make_encoded_json() -> codec::encoded_value
{
  return { core::utils::to_binary(R"({"k":"v"})"), 0x02U << 24U };
}

auto
key_for_vbucket_parity(bool odd) -> std::string
{
  const ::test::utils::vbucket_map vbuckets(1024, { 0 });
  const auto config = ::test::utils::config_with_vbmap(vbuckets, 0, 1);
  for (std::size_t i = 0;; ++i) {
    auto key = (odd ? "odd-key-" : "even-key-") + std::to_string(i);
    if ((config.map_key(key, 0).first % 2 == 1) == odd) {
      return key;
    }
  }
}

auto
make_staged_mutation(txns::staged_mutation_type type, std::string op_id, std::string key)
  -> txns::staged_mutation
{
  return {
    type,
    make_doc_id(std::move(key)),
    couchbase::cas{},
    std::optional<couchbase::codec::binary>{},
    0U,
    0U,
    std::nullopt,
    std::move(op_id),
  };
}

template<typename Exception>
auto
extract_exception(const std::exception_ptr& err) -> std::optional<Exception>
{
  if (!err) {
    return std::nullopt;
  }
  try {
    std::rethrow_exception(err);
  } catch (const Exception& e) {
    return e;
  } catch (...) {
    return std::nullopt;
  }
}

void
assert_fail_hard(const txns::transaction_operation_failed& tof,
                 std::string_view label,
                 std::optional<txns::final_error> expected_raise = std::nullopt,
                 source_location loc = source_location::current())
{
  assert_eq(tof.ec(), txns::FAIL_HARD, label, loc);
  assert_false(tof.should_retry(), label, loc);
  assert_false(tof.should_rollback(), label, loc);
  if (expected_raise) {
    assert_true(tof.to_raise() == *expected_raise, label, loc);
  }
}

auto
fail_hook(txns::error_class ec)
{
  return [ec](std::shared_ptr<txns::attempt_context>, hook_cb&& cb) {
    cb(ec);
  };
}

auto
fail_doc_hook(txns::error_class ec)
{
  return [ec](std::shared_ptr<txns::attempt_context>, const std::string&, hook_cb&& cb) {
    cb(ec);
  };
}

auto
pause_hook(std::shared_ptr<std::promise<hook_cb>> p)
{
  return [p = std::move(p)](std::shared_ptr<txns::attempt_context>, hook_cb&& cb) {
    p->set_value(std::move(cb));
  };
}

auto
pause_doc_hook(std::shared_ptr<std::promise<hook_cb>> p)
{
  return
    [p = std::move(p)](std::shared_ptr<txns::attempt_context>, const std::string&, hook_cb&& cb) {
      p->set_value(std::move(cb));
    };
}

auto
dispatch_and_signal(std::shared_ptr<std::promise<void>> p)
{
  return [p = std::move(p)](std::shared_ptr<txns::attempt_context>, hook_cb&& cb) {
    cb(std::nullopt);
    p->set_value();
  };
}

auto
dispatch_doc_and_signal(std::shared_ptr<std::promise<void>> p)
{
  return
    [p = std::move(p)](std::shared_ptr<txns::attempt_context>, const std::string&, hook_cb&& cb) {
      cb(std::nullopt);
      p->set_value();
    };
}

// Signals once the Nth retry hook invocation completes, clearing initial short/inline retries
// so the backoff timer is armed when the caller closes the cluster.
auto
fail_n_then_signal(
  txns::error_class ec,
  int signal_at,
  std::shared_ptr<std::promise<void>> p,
  std::shared_ptr<std::atomic<int>> calls = std::make_shared<std::atomic<int>>(0),
  std::shared_ptr<std::atomic<bool>> signaled = std::make_shared<std::atomic<bool>>(false))
{
  return
    [ec, signal_at, p = std::move(p), calls = std::move(calls), signaled = std::move(signaled)](
      std::shared_ptr<txns::attempt_context>, hook_cb&& cb) {
      const int call = ++(*calls);
      cb(ec);
      if (call == signal_at && !signaled->exchange(true, std::memory_order_acq_rel)) {
        p->set_value();
      }
    };
}

auto
fail_doc_n_then_signal(
  txns::error_class ec,
  int signal_at,
  std::shared_ptr<std::promise<void>> p,
  std::shared_ptr<std::atomic<int>> calls = std::make_shared<std::atomic<int>>(0),
  std::shared_ptr<std::atomic<bool>> signaled = std::make_shared<std::atomic<bool>>(false))
{
  return
    [ec, signal_at, p = std::move(p), calls = std::move(calls), signaled = std::move(signaled)](
      std::shared_ptr<txns::attempt_context>, const std::string&, hook_cb&& cb) {
      const int call = ++(*calls);
      cb(ec);
      if (call == signal_at && !signaled->exchange(true, std::memory_order_acq_rel)) {
        p->set_value();
      }
    };
}

template<typename Logic>
auto
start_async_txn(txns::transactions& txns_mgr, Logic&& logic)
  -> std::future<std::optional<txns::failure_type>>
{
  auto done_p = std::make_shared<std::promise<std::optional<txns::failure_type>>>();
  auto done_f = done_p->get_future();
  txns_mgr.run(std::forward<Logic>(logic),
               [done_p](std::optional<txns::transaction_exception> err,
                        std::optional<couchbase::transactions::transaction_result>) {
                 done_p->set_value(err ? std::optional{ err->type() } : std::nullopt);
               });
  return done_f;
}

auto
connect_public_cluster(const bench::fake_server& server) -> couchbase::cluster
{
  couchbase::cluster_options options(server.username(), server.password());
  options.timeouts().key_value_timeout(30s);
  options.behavior().preserve_bootstrap_nodes_order(true);
  options.transactions().cleanup_config().cleanup_lost_attempts(false);
  options.transactions().cleanup_config().cleanup_client_attempts(false);

  auto [err, cluster] = couchbase::cluster::connect(server.connection_string(), options).get();
  assert_success(err, "connect public cluster");
  return std::move(cluster);
}

// Mirrors couchbase::cluster::close(), where io_.stop() runs inside core::cluster::close()'s
// completion callback right after close hooks execute.
struct close_io_stop_fixture {
  bench::fake_server server;
  asio::io_context io{};
  asio::executor_work_guard<asio::io_context::executor_type> guard{ asio::make_work_guard(io) };
  std::thread io_thread;
  core::cluster cluster;
  std::shared_ptr<txns::attempt_context_testing_hooks> hooks;
  std::shared_ptr<txns::transactions> transactions;
  std::atomic<bool> closed{ false };

  explicit close_io_stop_fixture(std::shared_ptr<txns::attempt_context_testing_hooks> custom_hooks =
                                   std::make_shared<txns::attempt_context_testing_hooks>(),
                                 bench::fake_server::nodes nodes = bench::fake_server::nodes::one,
                                 bool accept_subdoc_mutations = false)
    : server(nodes, accept_subdoc_mutations)
    , io_thread([this] {
      io.run();
    })
    , cluster(io)
    , hooks(std::move(custom_hooks))
  {
    try {
      core::cluster_credentials auth{};
      auth.username = server.username();
      auth.password = server.password();
      core::cluster_options opts{};
      opts.bootstrap_timeout = scaled_budget(5s);
      opts.connect_timeout = scaled_budget(5s);
      opts.key_value_timeout = 30s;
      opts.preserve_bootstrap_nodes_order = true;
      const core::origin origin(
        std::move(auth), core::utils::parse_connection_string(server.connection_string(), opts));

      auto open_p = std::make_shared<std::promise<std::error_code>>();
      auto open_f = open_p->get_future();
      cluster.open(origin, [open_p](std::error_code ec) {
        open_p->set_value(ec);
      });
      assert_success(wait_ready(open_f, "core::cluster::open completes"),
                     "core::cluster::open succeeds");

      auto bkt_p = std::make_shared<std::promise<std::error_code>>();
      auto bkt_f = bkt_p->get_future();
      cluster.open_bucket("default", [bkt_p](std::error_code ec) {
        bkt_p->set_value(ec);
      });
      assert_success(wait_ready(bkt_f, "open_bucket(default) completes"),
                     "open_bucket(default) succeeds");

      couchbase::transactions::transactions_config cfg{};
      cfg.timeout(long_txn_timeout);
      cfg.durability_level(couchbase::durability_level::none);
      cfg.cleanup_config().cleanup_lost_attempts(false);
      cfg.cleanup_config().cleanup_client_attempts(false);
      cfg.test_factories(hooks, std::make_shared<txns::cleanup_testing_hooks>());

      auto [ec, created] = txns::transactions::create(cluster, cfg).get();
      assert_success(ec, "transactions::create succeeds");
      transactions = std::move(created);
    } catch (...) {
      close_like_public_cluster();
      throw;
    }
  }

  ~close_io_stop_fixture()
  {
    close_like_public_cluster();
  }

  close_io_stop_fixture(const close_io_stop_fixture&) = delete;
  auto operator=(const close_io_stop_fixture&) -> close_io_stop_fixture& = delete;
  close_io_stop_fixture(close_io_stop_fixture&&) = delete;
  auto operator=(close_io_stop_fixture&&) -> close_io_stop_fixture& = delete;

  void close_like_public_cluster() noexcept
  {
    if (!closed.exchange(true)) {
      auto done_p = std::make_shared<std::promise<void>>();
      auto done_f = done_p->get_future();
      cluster.close([this, done_p]() {
        io.stop();
        done_p->set_value();
      });
      done_f.wait_for(scaled_budget(prompt_wait_limit));
    }
    guard.reset();
    if (io_thread.joinable()) {
      io_thread.join();
    }
  }
};

auto
make_atr_abort_backoff_hooks(std::shared_ptr<std::promise<void>> armed_p)
  -> std::shared_ptr<txns::attempt_context_testing_hooks>
{
  auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
  hooks->before_atr_pending = fail_hook(txns::FAIL_PATH_ALREADY_EXISTS);
  hooks->before_staged_insert = fail_doc_hook(txns::FAIL_OTHER);
  hooks->before_atr_aborted = fail_n_then_signal(txns::FAIL_AMBIGUOUS, 5, std::move(armed_p));
  return hooks;
}

void
error_classification_maps_cluster_closed_to_fail_hard([[maybe_unused]] context& ctx)
{
  core::operations::lookup_in_response closed_resp{};
  closed_resp.ctx.override_ec(errc::network::cluster_closed);
  assert_eq(txns::error_class_from_response(closed_resp, false),
            std::optional<txns::error_class>{ txns::FAIL_HARD },
            "cluster_closed maps to FAIL_HARD");
  assert_eq(txns::error_class_from_response(closed_resp, true),
            std::optional<txns::error_class>{ txns::FAIL_HARD },
            "cluster_closed maps to FAIL_HARD when cluster_closed flag is set");

  core::operations::lookup_in_response canceled_resp{};
  canceled_resp.ctx.override_ec(errc::common::request_canceled);
  assert_eq(txns::error_class_from_response(canceled_resp, false),
            std::optional<txns::error_class>{ txns::FAIL_AMBIGUOUS },
            "request_canceled on open cluster stays FAIL_AMBIGUOUS");
  assert_eq(txns::error_class_from_response(canceled_resp, true),
            std::optional<txns::error_class>{ txns::FAIL_HARD },
            "request_canceled on closed cluster maps to FAIL_HARD");

  txns::result closed_res{};
  closed_res.ec = errc::network::cluster_closed;
  assert_eq(txns::client_error(closed_res, false).ec(),
            txns::FAIL_HARD,
            "client_error maps cluster_closed to FAIL_HARD");

  txns::result canceled_res{};
  canceled_res.ec = errc::common::request_canceled;
  assert_eq(txns::client_error(canceled_res, false).ec(),
            txns::FAIL_AMBIGUOUS,
            "client_error keeps open-cluster request_canceled as FAIL_AMBIGUOUS");
  assert_eq(txns::client_error(canceled_res, true).ec(),
            txns::FAIL_HARD,
            "client_error maps closed-cluster request_canceled to FAIL_HARD");

  assert_eq(txns::classify_get_multi_fetch_error(txns::FAIL_HARD, std::nullopt, false),
            txns::get_multi_fetch_outcome::fail_without_rollback,
            "get_multi fetch FAIL_HARD fails without rollback");
  assert_eq(txns::classify_get_multi_atr_error(errc::network::cluster_closed, true, false),
            txns::get_multi_atr_error_outcome::fail_without_rollback,
            "get_multi ATR cluster_closed fails without rollback");
  assert_eq(txns::classify_get_multi_atr_error(errc::common::request_canceled, true, false),
            txns::get_multi_atr_error_outcome::retry_round,
            "get_multi ATR open-cluster request_canceled retries the round");
  assert_eq(txns::classify_get_multi_atr_error(errc::common::request_canceled, true, true),
            txns::get_multi_atr_error_outcome::fail_without_rollback,
            "get_multi ATR closed-cluster request_canceled fails without rollback");
}

void
merge_errors_prioritizes_fail_hard_and_preserves_commit_outcomes([[maybe_unused]] context& ctx)
{
  const auto retry_no_rollback =
    txns::transaction_operation_failed(txns::FAIL_TRANSIENT, "transient").no_rollback().retry();
  const auto hard_closed = txns::make_hard_failure();

  bool caught{ false };
  try {
    (void)txns::transaction_operation_failed::merge_errors({ retry_no_rollback, hard_closed });
  } catch (const txns::transaction_operation_failed& merged) {
    caught = true;
    assert_fail_hard(merged, "FAIL_HARD overrides a prior no-rollback retry error");
  }
  assert_true(caught, "merge_errors throws merged transaction_operation_failed");

  txns::error_list list;
  list.push_back(retry_no_rollback);
  list.push_back(hard_closed);
  const auto merged = list.merge_error();
  assert_true(merged.has_value(), "error_list::merge_error returns merged failure");
  assert_fail_hard(*merged, "FAIL_HARD overrides retryable error");

  // merge_errors() preserves rollback and retry flags regardless of ec_.
  txns::error_list hard_with_rollback;
  hard_with_rollback.push_back(
    txns::transaction_operation_failed(txns::FAIL_HARD, "staged-insert exists fail_hard"));
  const auto preserved_flags = hard_with_rollback.merge_error();
  assert_true(preserved_flags.has_value(), "FAIL_HARD rollback entry merges");
  assert_eq(preserved_flags->ec(), txns::FAIL_HARD, "FAIL_HARD error_class is preserved");
  assert_true(preserved_flags->should_rollback(),
              "merge_errors respects rollback=true on FAIL_HARD");
  assert_false(preserved_flags->should_retry(), "merge_errors keeps retry=false");

  // Combining [!rollback && retry] with [rollback && !retry] must disable both rollback and retry.
  txns::error_list mixed_flags;
  mixed_flags.push_back(retry_no_rollback);
  mixed_flags.push_back(txns::transaction_operation_failed(txns::FAIL_OTHER, "non-retryable"));
  const auto mixed = mixed_flags.merge_error();
  assert_true(mixed.has_value(), "mixed flags list merges");
  assert_false(mixed->should_rollback(), "mixed merge preserves no_rollback");
  assert_false(mixed->should_retry(), "mixed merge clears retry when any error is non-retryable");

  // First non-retryable, no-rollback error is preserved when followed by another non-HARD error.
  txns::error_list preserve_first;
  preserve_first.push_back(
    txns::transaction_operation_failed(txns::FAIL_EXPIRY, "expired").no_rollback().expired());
  preserve_first.push_back(
    txns::transaction_operation_failed(txns::FAIL_OTHER, "other").no_rollback());
  const auto first_kept = preserve_first.merge_error();
  assert_true(first_kept.has_value(), "preserve_first merges");
  assert_eq(first_kept->ec(), txns::FAIL_EXPIRY, "first non-retryable no-rollback error is kept");
  assert_true(first_kept->to_raise() == txns::final_error::EXPIRED,
              "first error final_error::EXPIRED is preserved");

  // Monotonic FinalErrorToRaise: EXPIRED is never downgraded to FAILED by a later rollback error,
  // and first-wins retains the earlier specific cause at the same behavioural tier.
  txns::error_list expired_then_other;
  expired_then_other.push_back(txns::transaction_operation_failed(txns::FAIL_EXPIRY, "expired")
                                 .expired()
                                 .cause(txns::CONCURRENT_OPERATIONS_DETECTED_ON_SAME_DOCUMENT));
  expired_then_other.push_back(txns::transaction_operation_failed(txns::FAIL_OTHER, "later"));
  const auto expired_merged = expired_then_other.merge_error();
  assert_true(expired_merged.has_value(), "expired_then_other merges");
  assert_true(expired_merged->to_raise() == txns::final_error::EXPIRED,
              "EXPIRED is not downgraded to FAILED by a later rollback error");
  assert_eq(expired_merged->cause(),
            txns::CONCURRENT_OPERATIONS_DETECTED_ON_SAME_DOCUMENT,
            "first error cause is preserved at equal tier");

  // Explicit cause override applies on top of the merged behavioural state.
  const auto overridden_cause = expired_then_other.merge_error(txns::PREVIOUS_OPERATION_FAILED);
  assert_true(overridden_cause.has_value(), "explicit cause merge returns value");
  assert_true(overridden_cause->to_raise() == txns::final_error::EXPIRED,
              "explicit cause override preserves EXPIRED");
  assert_eq(overridden_cause->cause(),
            txns::PREVIOUS_OPERATION_FAILED,
            "explicit cause override sets requested cause");

  // Monotonic ordering across commit outcomes: FAILED < EXPIRED < AMBIGUOUS < FAILED_POST_COMMIT.
  const auto ambiguous_err =
    txns::transaction_operation_failed(txns::FAIL_OTHER, "ambiguous").no_rollback().ambiguous();
  const auto post_commit_err = txns::transaction_operation_failed(txns::FAIL_OTHER, "post-commit")
                                 .no_rollback()
                                 .failed_post_commit();

  for (const bool post_first : { false, true }) {
    txns::error_list commit_pair;
    if (post_first) {
      commit_pair.push_back(post_commit_err);
      commit_pair.push_back(ambiguous_err);
    } else {
      commit_pair.push_back(ambiguous_err);
      commit_pair.push_back(post_commit_err);
    }
    const auto out = commit_pair.merge_error();
    assert_true(out.has_value(), "AMBIGUOUS + FAILED_POST_COMMIT merges");
    assert_true(out->to_raise() == txns::final_error::FAILED_POST_COMMIT,
                "FAILED_POST_COMMIT outranks AMBIGUOUS in either order");
  }

  for (const auto& [outcome_err, expected_raise] :
       std::initializer_list<std::pair<txns::transaction_operation_failed, txns::final_error>>{
         { ambiguous_err, txns::final_error::AMBIGUOUS },
         { post_commit_err, txns::final_error::FAILED_POST_COMMIT },
       }) {
    for (const bool hard_first : { false, true }) {
      txns::error_list pair_list;
      if (hard_first) {
        pair_list.push_back(hard_closed);
        pair_list.push_back(outcome_err);
      } else {
        pair_list.push_back(outcome_err);
        pair_list.push_back(hard_closed);
      }
      const auto out = pair_list.merge_error();
      assert_true(out.has_value(), "commit outcome + FAIL_HARD merges");
      assert_false(out->should_rollback(), "commit outcome + FAIL_HARD skips rollback");
      assert_false(out->should_retry(), "commit outcome + FAIL_HARD disables retry");
      assert_true(out->to_raise() == expected_raise,
                  "commit outcome + FAIL_HARD preserves commit outcome");
    }
  }
}

void
shutdown_registry_and_cancellable_wait_fire_before_io_stop([[maybe_unused]] context& ctx)
{
  asio::io_context io{ 1 };
  auto shutdown = std::make_shared<txns::shutdown_registry>();
  auto timer = std::make_shared<asio::steady_timer>(io);

  int timer_calls{ 0 };
  bool timer_closed{ false };
  (void)txns::arm_cancellable_wait(timer, shutdown, 60s, [&](std::error_code, bool is_closed) {
    ++timer_calls;
    timer_closed = is_closed;
  });

  int post_calls{ 0 };
  bool post_closed{ false };
  txns::post_or_abort_on_close(io, shutdown, [&](bool is_closed) {
    ++post_calls;
    post_closed = is_closed;
  });

  assert_eq(timer_calls, 0, "armed timer waits before close");
  assert_eq(post_calls, 0, "posted callback waits before close");

  shutdown->close();
  io.stop();

  assert_eq(timer_calls, 1, "shutdown->close() invokes armed timer callback synchronously");
  assert_true(timer_closed, "timer callback observes closed=true");
  assert_eq(post_calls, 1, "shutdown->close() invokes pending posted callback synchronously");
  assert_true(post_closed, "posted callback observes closed=true");

  io.restart();
  io.run();
  assert_eq(timer_calls, 1, "draining io_context delivers timer callback once");
  assert_eq(post_calls, 1, "draining io_context delivers posted callback once");

  int late_timer_calls{ 0 };
  bool late_timer_closed{ false };
  (void)txns::arm_cancellable_wait(timer, shutdown, 60s, [&](std::error_code, bool is_closed) {
    ++late_timer_calls;
    late_timer_closed = is_closed;
  });
  assert_eq(late_timer_calls, 1, "late arm_cancellable_wait completes synchronously");
  assert_true(late_timer_closed, "late arm_cancellable_wait observes closed=true");

  int late_post_calls{ 0 };
  bool late_post_closed{ false };
  txns::post_or_abort_on_close(io, shutdown, [&](bool is_closed) {
    ++late_post_calls;
    late_post_closed = is_closed;
  });
  assert_eq(late_post_calls, 1, "late post_or_abort_on_close completes synchronously");
  assert_true(late_post_closed, "late post_or_abort_on_close observes closed=true");
}

void
async_delays_and_forward_compat_abort_on_shutdown_close([[maybe_unused]] context& ctx)
{
  asio::io_context io{ 1 };
  auto shutdown = std::make_shared<txns::shutdown_registry>();

  txns::async_exp_delay exp_delay(std::make_shared<asio::steady_timer>(io), 60s, 60s, 10, shutdown);
  std::exception_ptr exp_err{};
  int exp_calls{ 0 };
  exp_delay([&](const std::exception_ptr& err) {
    ++exp_calls;
    exp_err = err;
  });

  txns::async_constant_delay const_delay(
    std::make_shared<asio::steady_timer>(io), 60s, 10, shutdown);
  std::exception_ptr const_err{};
  int const_calls{ 0 };
  const_delay([&](const std::exception_ptr& err) {
    ++const_calls;
    const_err = err;
  });

  txns::async_timed_exp_delay timed_delay(
    std::make_shared<asio::steady_timer>(io), 60s, 60s, 120s, shutdown);
  bool timed_started{ false };
  timed_delay([&](const std::exception_ptr& err) {
    timed_started = (err == nullptr);
  });
  assert_true(timed_started, "async_timed_exp_delay initial call runs inline");
  std::exception_ptr timed_err{};
  int timed_calls{ 0 };
  timed_delay([&](const std::exception_ptr& err) {
    ++timed_calls;
    timed_err = err;
  });

  const tao::json::value fc{
    { "G",
      tao::json::value::array({ { { "e", "UNSUPPORTED_EXT" }, { "b", "r" }, { "ra", 60000U } } }) },
  };
  int fc_calls{ 0 };
  std::optional<txns::transaction_operation_failed> fc_err;
  txns::check_forward_compat(
    io,
    txns::forward_compat_stage::GETS,
    fc,
    [&](std::optional<txns::transaction_operation_failed> err) {
      ++fc_calls;
      fc_err = std::move(err);
    },
    shutdown);

  // Arm past-deadline async_exp_delay before close() to exercise the posted close-abort path.
  txns::async_exp_delay past_deadline_delay(
    std::make_shared<asio::steady_timer>(io), 60s, 60s, 10, shutdown);
  std::exception_ptr past_deadline_err{};
  int past_deadline_calls{ 0 };
  past_deadline_delay(
    [&](const std::exception_ptr& err) {
      ++past_deadline_calls;
      past_deadline_err = err;
    },
    std::chrono::steady_clock::now() - 1s);
  assert_eq(past_deadline_calls, 0, "past-deadline delay posts onto io_context before close");

  shutdown->close();
  io.stop();

  assert_eq(exp_calls, 1, "async_exp_delay aborts synchronously on close");
  assert_true(extract_exception<txns::retry_operation_cluster_closed>(exp_err).has_value(),
              "async_exp_delay reports retry_operation_cluster_closed");
  assert_eq(const_calls, 1, "async_constant_delay aborts synchronously on close");
  assert_true(extract_exception<txns::retry_operation_cluster_closed>(const_err).has_value(),
              "async_constant_delay reports retry_operation_cluster_closed");
  assert_eq(timed_calls, 1, "async_timed_exp_delay aborts synchronously on close");
  assert_true(extract_exception<txns::retry_operation_cluster_closed>(timed_err).has_value(),
              "async_timed_exp_delay reports retry_operation_cluster_closed");
  assert_eq(fc_calls, 1, "check_forward_compat aborts synchronously on close");
  assert_true(fc_err.has_value(), "check_forward_compat reports an error on close");
  assert_fail_hard(*fc_err, "check_forward_compat maps close to FAIL_HARD");
  assert_eq(past_deadline_calls, 1, "past-deadline posted delay aborts synchronously on close");
  assert_true(
    extract_exception<txns::retry_operation_cluster_closed>(past_deadline_err).has_value(),
    "past-deadline posted delay reports retry_operation_cluster_closed");
}

void
bounded_async_batch_aborts_on_shutdown_close([[maybe_unused]] context& ctx)
{
  asio::io_context io{ 1 };
  auto shutdown = std::make_shared<txns::shutdown_registry>();

  std::size_t launched{ 0 };
  std::deque<core::utils::movable_function<void(std::exception_ptr)>> in_flight;
  int callbacks{ 0 };
  std::exception_ptr observed{};

  txns::detail::run_bounded_async_batch(
    io,
    /*item_count=*/2,
    /*max_parallelism=*/1,
    /*remaining=*/60s,
    [&](std::size_t, core::utils::movable_function<void(std::exception_ptr)>&& done) {
      ++launched;
      in_flight.push_back(std::move(done));
    },
    []() {
      return std::make_exception_ptr(txns::retry_operation_timeout("batch timeout"));
    },
    [&](std::exception_ptr err) {
      ++callbacks;
      observed = std::move(err);
    },
    shutdown);

  assert_eq(launched, std::size_t{ 1 }, "batch launches initial item within parallelism");
  assert_eq(callbacks, 0, "batch waits while item is in flight");

  shutdown->close();
  io.stop();

  while (!in_flight.empty()) {
    auto done = std::move(in_flight.front());
    in_flight.pop_front();
    done({});
  }

  assert_eq(launched, std::size_t{ 1 }, "item 2 stays unlaunched after shutdown close");
  assert_eq(callbacks, 1, "batch completion fires once after in-flight item drains");
  assert_true(extract_exception<txns::retry_operation_cluster_closed>(observed).has_value(),
              "batch reports retry_operation_cluster_closed on shutdown");

  std::size_t late_launched{ 0 };
  int late_callbacks{ 0 };
  std::exception_ptr late_observed{};
  txns::detail::run_bounded_async_batch(
    io,
    /*item_count=*/2,
    /*max_parallelism=*/1,
    /*remaining=*/60s,
    [&](std::size_t, core::utils::movable_function<void(std::exception_ptr)>&&) {
      ++late_launched;
    },
    []() {
      return std::make_exception_ptr(txns::retry_operation_timeout("batch timeout"));
    },
    [&](std::exception_ptr err) {
      ++late_callbacks;
      late_observed = std::move(err);
    },
    shutdown);
  assert_eq(late_launched, std::size_t{ 0 }, "closed batch launches zero items");
  assert_eq(late_callbacks, 1, "closed batch invokes completion synchronously");
  assert_true(extract_exception<txns::retry_operation_cluster_closed>(late_observed).has_value(),
              "closed batch reports retry_operation_cluster_closed");
}

void
waitable_op_list_drains_waiters_on_shutdown_close([[maybe_unused]] context& ctx)
{
  {
    asio::io_context io{ 1 };
    auto shutdown = std::make_shared<txns::shutdown_registry>();
    txns::waitable_op_list ops(io.get_executor(), shutdown);
    ops.increment_ops();

    int waiter_calls{ 0 };
    ops.wait_and_block_ops([&]() {
      ++waiter_calls;
    });
    assert_eq(waiter_calls, 0, "wait_and_block_ops waits while op is in flight");

    shutdown->close();
    io.stop();
    ops.decrement_in_flight();
    ops.decrement_ops();
    assert_eq(waiter_calls, 1, "wait_and_block_ops drains synchronously after close + io.stop()");
  }

  {
    asio::io_context io{ 1 };
    auto shutdown = std::make_shared<txns::shutdown_registry>();
    txns::waitable_op_list ops(io.get_executor(), shutdown);
    ops.increment_ops();
    ops.increment_ops();

    int query_waiters{ 0 };
    ops.set_query_mode([&](bool) {
      ++query_waiters;
    });
    assert_eq(query_waiters, 0, "query waiter waits while KV op is in flight");

    shutdown->close();
    io.stop();
    ops.decrement_in_flight();
    ops.decrement_ops();
    assert_eq(query_waiters, 1, "query waiter drains synchronously after close + io.stop()");
  }
}

void
close_during_atr_abort_backoff_sync_and_async([[maybe_unused]] context& ctx)
{
  // Sync transactions::run() blocked on atr_abort retry backoff.
  {
    auto armed_p = std::make_shared<std::promise<void>>();
    auto armed_f = armed_p->get_future();
    close_io_stop_fixture env(make_atr_abort_backoff_hooks(armed_p));
    const auto id = make_doc_id("doc-atr-abort-sync");

    auto run_p = std::make_shared<std::promise<std::optional<txns::failure_type>>>();
    auto run_f = run_p->get_future();
    scoped_thread runner([&env, id, run_p]() {
      try {
        (void)env.transactions->run([id](std::shared_ptr<txns::attempt_context> actx) {
          (void)actx->insert(id, make_encoded_json());
        });
        run_p->set_value(std::nullopt);
      } catch (const txns::transaction_exception& e) {
        run_p->set_value(e.type());
      } catch (...) {
        run_p->set_exception(std::current_exception());
      }
    });

    wait_ready(armed_f, "sync atr_abort enters retry backoff");
    env.close_like_public_cluster();

    const auto outcome =
      wait_ready(run_f, "sync transactions::run() completes promptly on close + io.stop()");
    runner.join();
    assert_eq(
      outcome, std::optional{ txns::failure_type::FAIL }, "closed sync atr_abort reports FAIL");
  }

  // Async transactions::run() blocked on atr_abort retry backoff.
  {
    auto armed_p = std::make_shared<std::promise<void>>();
    auto armed_f = armed_p->get_future();
    close_io_stop_fixture env(make_atr_abort_backoff_hooks(armed_p));
    const auto id = make_doc_id("doc-atr-abort-async");

    auto done_f = start_async_txn(*env.transactions, [id](auto actx) {
      actx->insert(id, make_encoded_json(), [](std::exception_ptr, auto) {
      });
    });

    wait_ready(armed_f, "async atr_abort enters retry backoff");
    env.close_like_public_cluster();

    assert_eq(
      wait_ready(done_f, "async transactions::run() completes promptly on close + io.stop()"),
      std::optional{ txns::failure_type::FAIL },
      "closed async atr_abort reports FAIL");
  }
}

void
close_during_atr_rollback_complete_backoff([[maybe_unused]] context& ctx)
{
  auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
  auto armed_p = std::make_shared<std::promise<void>>();
  auto armed_f = armed_p->get_future();
  hooks->before_atr_rolled_back = fail_n_then_signal(txns::FAIL_AMBIGUOUS, 5, armed_p);

  close_io_stop_fixture env(
    hooks, bench::fake_server::nodes::one, /*accept_subdoc_mutations=*/true);
  const auto id = make_doc_id("doc-atr-rb-complete");
  auto insert_failed = std::make_shared<std::atomic<bool>>(false);

  auto done_f = start_async_txn(*env.transactions, [id, insert_failed](auto actx) {
    actx->insert(id, make_encoded_json(), [insert_failed](std::exception_ptr err, auto) {
      if (err) {
        insert_failed->store(true, std::memory_order_release);
        return;
      }
      throw std::runtime_error("trigger rollback after staged insert");
    });
  });

  wait_ready(armed_f, "atr_rollback_complete enters retry backoff");
  env.close_like_public_cluster();

  const auto outcome =
    wait_ready(done_f, "atr_rollback_complete completes promptly on close + io.stop()");
  assert_false(insert_failed->load(std::memory_order_acquire),
               "staged insert succeeded before triggering rollback");
  assert_eq(outcome,
            std::optional{ txns::failure_type::FAIL },
            "closed atr_rollback_complete reports FAIL");
}

void
close_during_staged_mutation_rollback_backoff([[maybe_unused]] context& ctx)
{
  auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
  auto armed_p = std::make_shared<std::promise<void>>();
  auto armed_f = armed_p->get_future();
  auto insert_calls = std::make_shared<std::atomic<int>>(0);
  auto replace_calls = std::make_shared<std::atomic<int>>(0);
  auto signaled = std::make_shared<std::atomic<bool>>(false);

  hooks->before_rollback_delete_inserted =
    fail_doc_n_then_signal(txns::FAIL_AMBIGUOUS, 5, armed_p, insert_calls, signaled);
  hooks->before_doc_rolled_back =
    fail_doc_n_then_signal(txns::FAIL_AMBIGUOUS, 5, armed_p, replace_calls, signaled);

  txns::staged_mutation_queue queue;
  queue.add(make_staged_mutation(txns::staged_mutation_type::INSERT, "op1", "doc-rb-insert"));
  queue.add(make_staged_mutation(txns::staged_mutation_type::REPLACE, "op2", "doc-rb-replace"));

  close_io_stop_fixture env(hooks);
  auto tctx = txns::transaction_context::create(*env.transactions);
  tctx->add_attempt();
  auto actx = txns::attempt_context_impl::create(tctx);

  auto done_p = std::make_shared<std::promise<std::exception_ptr>>();
  auto done_f = done_p->get_future();
  asio::post(env.io, [&queue, actx, done_p]() {
    queue.rollback(actx, [done_p](std::exception_ptr err) {
      done_p->set_value(std::move(err));
    });
  });

  wait_ready(armed_f, "staged_mutation_queue::rollback enters retry backoff");
  env.close_like_public_cluster();

  const auto err =
    wait_ready(done_f, "staged_mutation_queue::rollback completes promptly on close + io.stop()");
  assert_true(static_cast<bool>(err), "closed rollback reports an error");
  if (const auto tof = extract_exception<txns::transaction_operation_failed>(err);
      tof.has_value()) {
    assert_fail_hard(*tof, "closed rollback TOF reports FAIL_HARD");
  } else {
    assert_true(extract_exception<txns::retry_operation_cluster_closed>(err).has_value(),
                "closed rollback reports retry_operation_cluster_closed");
  }
  assert_true(insert_calls->load(std::memory_order_acquire) > 0 &&
                replace_calls->load(std::memory_order_acquire) > 0,
              "both insert and replace rollback paths ran before close");
}

void
close_during_staged_mutation_commit_backoff([[maybe_unused]] context& ctx)
{
  // End-to-end commit interrupted during post-commit unstaging returns unstaging_complete=false.
  {
    auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
    auto saved_cb_p = std::make_shared<std::promise<hook_cb>>();
    auto saved_cb_f = saved_cb_p->get_future();
    auto calls = std::make_shared<std::atomic<int>>(0);

    hooks->before_doc_committed = [calls, saved_cb_p](std::shared_ptr<txns::attempt_context>,
                                                      const std::string&,
                                                      hook_cb&& cb) {
      if (++(*calls) == 1) {
        saved_cb_p->set_value(std::move(cb));
        return;
      }
      cb(txns::FAIL_AMBIGUOUS);
    };

    close_io_stop_fixture env(
      hooks, bench::fake_server::nodes::one, /*accept_subdoc_mutations=*/true);
    const auto id = make_doc_id("doc-post-commit");

    auto done_p = std::make_shared<
      std::promise<std::pair<std::optional<txns::transaction_exception>,
                             std::optional<couchbase::transactions::transaction_result>>>>();
    auto done_f = done_p->get_future();
    env.transactions->run(
      [id](std::shared_ptr<txns::async_attempt_context> actx) {
        actx->insert(id, make_encoded_json(), [](std::exception_ptr err, auto) {
          assert_false(static_cast<bool>(err), "insert succeeds before commit");
        });
      },
      [done_p](std::optional<txns::transaction_exception> err,
               std::optional<couchbase::transactions::transaction_result> res) {
        done_p->set_value({ std::move(err), std::move(res) });
      });

    auto resume_doc_commit =
      wait_ready(saved_cb_f, "post-commit doc unstaging reached before_doc_committed");
    auto armed_p = std::make_shared<std::promise<void>>();
    auto armed_f = armed_p->get_future();
    asio::post(env.io, [cb = std::move(resume_doc_commit), armed_p]() mutable {
      cb(txns::FAIL_AMBIGUOUS);
      armed_p->set_value();
    });
    wait_ready(armed_f, "post-commit retry backoff armed on I/O thread");
    env.close_like_public_cluster();

    const auto [err, res] =
      wait_ready(done_f, "post-commit transaction completes promptly on close + io.stop()");
    assert_false(err.has_value(), "post-commit close does not fail an already-committed txn");
    assert_true(res.has_value(), "post-commit close returns transaction_result");
    assert_false(res->unstaging_complete, "post-commit close reports unstaging_complete=false");
    assert_true(calls->load(std::memory_order_acquire) < 100,
                "post-commit unstaging stopped before exhausting retries");
  }

  // Direct remove_doc path hitting cluster_closed returns FAIL_HARD + FAILED_POST_COMMIT.
  {
    auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
    auto saved_cb_p = std::make_shared<std::promise<hook_cb>>();
    auto saved_cb_f = saved_cb_p->get_future();
    hooks->before_doc_removed = pause_doc_hook(saved_cb_p);

    txns::staged_mutation_queue queue;
    queue.add(make_staged_mutation(txns::staged_mutation_type::REMOVE, "op1", "doc-remove"));

    close_io_stop_fixture env(hooks);
    auto tctx = txns::transaction_context::create(*env.transactions);
    tctx->add_attempt();
    auto actx = txns::attempt_context_impl::create(tctx);

    auto done_p = std::make_shared<std::promise<std::exception_ptr>>();
    auto done_f = done_p->get_future();
    asio::post(env.io, [&queue, actx, done_p]() {
      queue.commit(actx, [done_p](std::exception_ptr err) {
        done_p->set_value(std::move(err));
      });
    });

    auto resume_remove =
      wait_ready(saved_cb_f, "staged_mutation_queue::commit(REMOVE) reached before_doc_removed");
    env.close_like_public_cluster();
    resume_remove(std::nullopt);

    const auto tof = extract_exception<txns::transaction_operation_failed>(
      wait_ready(done_f, "closed staged_mutation_queue::commit(REMOVE) completes promptly"));
    assert_true(tof.has_value(), "closed remove_doc reports transaction_operation_failed");
    assert_fail_hard(
      *tof, "remove_doc close preserves FAIL_HARD + FAILED_POST_COMMIT", txns::FAILED_POST_COMMIT);
  }

  // commit_doc encountering FAIL_HARD in expiry overtime preserves FAIL_HARD + FAILED_POST_COMMIT.
  {
    auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
    hooks->has_expired_client_side = [](std::shared_ptr<txns::attempt_context>,
                                        const std::string& stage,
                                        std::optional<const std::string>) -> bool {
      return stage == txns::STAGE_COMMIT_DOC;
    };
    hooks->before_doc_committed = fail_doc_hook(txns::FAIL_HARD);

    txns::staged_mutation_queue queue;
    queue.add(make_staged_mutation(txns::staged_mutation_type::INSERT, "op1", "doc-overtime-hard"));

    close_io_stop_fixture env(hooks);
    auto tctx = txns::transaction_context::create(*env.transactions);
    tctx->add_attempt();
    auto actx = txns::attempt_context_impl::create(tctx);

    auto done_p = std::make_shared<std::promise<std::exception_ptr>>();
    auto done_f = done_p->get_future();
    asio::post(env.io, [&queue, actx, done_p]() {
      queue.commit(actx, [done_p](std::exception_ptr err) {
        done_p->set_value(std::move(err));
      });
    });

    const auto tof = extract_exception<txns::transaction_operation_failed>(
      wait_ready(done_f, "overtime commit_doc FAIL_HARD completes promptly"));
    assert_true(tof.has_value(), "overtime commit_doc reports transaction_operation_failed");
    assert_fail_hard(
      *tof, "overtime commit_doc preserves FAIL_HARD", txns::final_error::FAILED_POST_COMMIT);
  }
}

void
close_during_atr_commit_ambiguity_resolution_backoff([[maybe_unused]] context& ctx)
{
  auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
  auto armed_p = std::make_shared<std::promise<void>>();
  auto armed_f = armed_p->get_future();

  hooks->before_atr_commit = fail_hook(txns::FAIL_PATH_ALREADY_EXISTS);
  hooks->before_atr_commit_ambiguity_resolution =
    fail_n_then_signal(txns::FAIL_TRANSIENT, 2, armed_p);

  close_io_stop_fixture env(
    hooks, bench::fake_server::nodes::one, /*accept_subdoc_mutations=*/true);
  const auto id = make_doc_id("doc-amb-res");

  auto done_f = start_async_txn(*env.transactions, [id](auto actx) {
    actx->insert(id, make_encoded_json(), [](std::exception_ptr err, auto) {
      assert_false(static_cast<bool>(err), "insert succeeds before atr_commit");
    });
  });

  wait_ready(armed_f, "atr_commit_ambiguity_resolution enters retry backoff");
  env.close_like_public_cluster();

  assert_eq(
    wait_ready(done_f, "atr_commit_ambiguity_resolution completes promptly on close + io.stop()"),
    std::optional{ txns::failure_type::COMMIT_AMBIGUOUS },
    "closed ambiguity resolution preserves COMMIT_AMBIGUOUS");
}

void
close_during_atr_commit_in_flight_and_pre_dispatch([[maybe_unused]] context& ctx)
{
  const auto even_doc_key = key_for_vbucket_parity(/*odd=*/false);
  const auto odd_atr_key = key_for_vbucket_parity(/*odd=*/true);

  // In-flight atr_commit cancelled by cluster::close() reports COMMIT_AMBIGUOUS.
  {
    auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
    auto dispatched_p = std::make_shared<std::promise<void>>();
    auto dispatched_f = dispatched_p->get_future();

    hooks->random_atr_id_for_vbucket =
      [odd_atr_key](std::shared_ptr<txns::attempt_context>) -> std::optional<const std::string> {
      return odd_atr_key;
    };
    hooks->before_atr_pending = fail_hook(txns::FAIL_PATH_ALREADY_EXISTS);
    hooks->before_atr_commit = dispatch_and_signal(dispatched_p);

    close_io_stop_fixture env(hooks,
                              bench::fake_server::nodes::with_refusing_node,
                              /*accept_subdoc_mutations=*/true);
    const auto id = make_doc_id(even_doc_key);

    auto done_f = start_async_txn(*env.transactions, [id](auto actx) {
      actx->insert(id, make_encoded_json(), [](std::exception_ptr err, auto) {
        assert_false(static_cast<bool>(err), "even-vbucket insert succeeds");
      });
    });

    wait_ready(dispatched_f, "atr_commit is dispatched to refusing node");
    env.close_like_public_cluster();

    assert_eq(wait_ready(done_f, "in-flight atr_commit completes promptly on close + io.stop()"),
              std::optional{ txns::failure_type::COMMIT_AMBIGUOUS },
              "in-flight atr_commit cancellation reports COMMIT_AMBIGUOUS");
  }

  // Pre-dispatch atr_commit rejected with cluster_closed reports FAIL.
  {
    auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
    auto saved_cb_p = std::make_shared<std::promise<hook_cb>>();
    auto saved_cb_f = saved_cb_p->get_future();
    hooks->before_atr_commit = pause_hook(saved_cb_p);

    close_io_stop_fixture env(
      hooks, bench::fake_server::nodes::one, /*accept_subdoc_mutations=*/true);
    const auto id = make_doc_id(even_doc_key);

    auto done_f = start_async_txn(*env.transactions, [id](auto actx) {
      actx->insert(id, make_encoded_json(), [](std::exception_ptr err, auto) {
        assert_false(static_cast<bool>(err), "insert succeeds before atr_commit");
      });
    });

    auto resume_atr_commit = wait_ready(saved_cb_f, "reached before_atr_commit hook");
    env.close_like_public_cluster();
    resume_atr_commit(std::nullopt);

    assert_eq(wait_ready(done_f, "pre-dispatch atr_commit completes promptly on close"),
              std::optional{ txns::failure_type::FAIL },
              "pre-dispatch cluster_closed atr_commit reports FAIL");
  }
}

void
close_during_inter_attempt_retry_backoff([[maybe_unused]] context& ctx)
{
  close_io_stop_fixture env;
  auto attempts = std::make_shared<std::atomic<int>>(0);
  auto before_retry_calls = std::make_shared<std::atomic<int>>(0);
  auto armed_p = std::make_shared<std::promise<void>>();
  auto armed_f = armed_p->get_future();

  env.hooks->has_expired_client_side =
    [&io = env.io, before_retry_calls, armed_p](std::shared_ptr<txns::attempt_context>,
                                                const std::string& stage,
                                                std::optional<const std::string>) -> bool {
    if (stage == txns::STAGE_BEFORE_RETRY && ++(*before_retry_calls) == 6) {
      asio::post(io, [armed_p]() {
        armed_p->set_value();
      });
    }
    return false;
  };

  auto done_f = start_async_txn(*env.transactions, [attempts](auto) {
    ++(*attempts);
    throw txns::transaction_operation_failed(txns::FAIL_TRANSIENT, "retryable error")
      .retry()
      .no_rollback();
  });

  wait_ready(armed_f, "inter-attempt retry backoff timer is armed");
  env.close_like_public_cluster();

  assert_eq(
    wait_ready(done_f, "inter-attempt retry backoff completes promptly on close + io.stop()"),
    std::optional{ txns::failure_type::FAIL },
    "inter-attempt close reports FAIL");
  assert_true(attempts->load(std::memory_order_acquire) >= 6,
              "reached attempt 6 backoff before cluster close");
}

void
close_during_set_atr_pending_and_staged_insert_retry([[maybe_unused]] context& ctx)
{
  // Close while set_atr_pending waits on transaction_context::after_delay.
  {
    auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
    auto armed_p = std::make_shared<std::promise<void>>();
    auto armed_f = armed_p->get_future();
    auto abort_calls = std::make_shared<std::atomic<int>>(0);

    hooks->before_atr_pending = fail_n_then_signal(txns::FAIL_AMBIGUOUS, 2, armed_p);
    hooks->before_atr_aborted = [abort_calls](std::shared_ptr<txns::attempt_context>,
                                              hook_cb&& cb) {
      ++(*abort_calls);
      cb(txns::FAIL_HARD);
    };

    close_io_stop_fixture env(hooks);
    const auto id = make_doc_id("doc-atr-pending-close");
    auto done_f = start_async_txn(*env.transactions, [id](auto actx) {
      actx->insert(id, make_encoded_json(), [](std::exception_ptr, auto) {
      });
    });

    wait_ready(armed_f, "set_atr_pending enters retry backoff");
    env.close_like_public_cluster();

    assert_eq(wait_ready(done_f, "set_atr_pending completes promptly on close + io.stop()"),
              std::optional{ txns::failure_type::FAIL },
              "closed set_atr_pending reports FAIL");
    assert_eq(
      abort_calls->load(std::memory_order_acquire), 0, "closed set_atr_pending skips atr_abort");
  }

  // Close while retry_create_staged_insert waits on async_timed_exp_delay.
  {
    auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
    auto armed_p = std::make_shared<std::promise<void>>();
    auto armed_f = armed_p->get_future();
    auto abort_calls = std::make_shared<std::atomic<int>>(0);

    hooks->before_atr_pending = fail_hook(txns::FAIL_PATH_ALREADY_EXISTS);
    hooks->before_staged_insert = fail_doc_n_then_signal(txns::FAIL_AMBIGUOUS, 4, armed_p);
    hooks->before_atr_aborted = [abort_calls](std::shared_ptr<txns::attempt_context>,
                                              hook_cb&& cb) {
      ++(*abort_calls);
      cb(txns::FAIL_HARD);
    };

    close_io_stop_fixture env(hooks);
    const auto id = make_doc_id("doc-staged-insert-close");
    auto done_f = start_async_txn(*env.transactions, [id](auto actx) {
      actx->insert(id, make_encoded_json(), [](std::exception_ptr, auto) {
      });
    });

    wait_ready(armed_f, "create_staged_insert enters retry backoff");
    env.close_like_public_cluster();

    assert_eq(wait_ready(done_f, "create_staged_insert completes promptly on close + io.stop()"),
              std::optional{ txns::failure_type::FAIL },
              "closed staged insert reports FAIL");
    assert_eq(
      abort_calls->load(std::memory_order_acquire), 0, "closed staged insert skips atr_abort");
  }
}

void
close_during_in_flight_kv_op_skips_rollback([[maybe_unused]] context& ctx)
{
  const auto even_id = make_doc_id(key_for_vbucket_parity(/*odd=*/false));
  const auto odd_id = make_doc_id(key_for_vbucket_parity(/*odd=*/true));

  auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
  auto in_flight_p = std::make_shared<std::promise<void>>();
  auto in_flight_f = in_flight_p->get_future();
  auto abort_calls = std::make_shared<std::atomic<int>>(0);

  hooks->before_doc_get = dispatch_doc_and_signal(in_flight_p);
  hooks->before_atr_aborted = [abort_calls](std::shared_ptr<txns::attempt_context>, hook_cb&& cb) {
    ++(*abort_calls);
    cb(txns::FAIL_HARD);
  };

  close_io_stop_fixture env(hooks,
                            bench::fake_server::nodes::with_refusing_node,
                            /*accept_subdoc_mutations=*/true);

  auto done_f = start_async_txn(*env.transactions, [even_id, odd_id](auto actx) {
    actx->insert(even_id, make_encoded_json(), [actx, odd_id](std::exception_ptr err, auto) {
      assert_false(static_cast<bool>(err), "even-vbucket insert establishes PENDING ATR");
      actx->get_optional(odd_id, [](std::exception_ptr, auto) {
      });
    });
  });

  wait_ready(in_flight_f, "get_optional is dispatched to refusing node");
  env.close_like_public_cluster();

  assert_eq(wait_ready(done_f, "in-flight KV op completes promptly on close + io.stop()"),
            std::optional{ txns::failure_type::FAIL },
            "in-flight KV op close reports FAIL");
  assert_eq(abort_calls->load(std::memory_order_acquire),
            0,
            "closed-cluster request_canceled maps to FAIL_HARD and skips atr_abort");
}

void
close_during_get_multi_and_replicas_fails_hard([[maybe_unused]] context& ctx)
{
  const auto odd_id = make_doc_id(key_for_vbucket_parity(/*odd=*/true));

  for (const bool use_replicas : { false, true }) {
    close_io_stop_fixture env(std::make_shared<txns::attempt_context_testing_hooks>(),
                              bench::fake_server::nodes::with_refusing_node);
    auto attempts = std::make_shared<std::atomic<int>>(0);
    auto reported_absent = std::make_shared<std::atomic<int>>(0);
    auto dispatched = std::make_shared<std::atomic<bool>>(false);
    auto dispatched_p = std::make_shared<std::promise<void>>();
    auto dispatched_f = dispatched_p->get_future();

    env.hooks->has_expired_client_side =
      [&io = env.io, dispatched, dispatched_p](std::shared_ptr<txns::attempt_context>,
                                               const std::string& stage,
                                               std::optional<const std::string>) -> bool {
      if (stage == txns::STAGE_GET_MULTI_INDIVIDUAL_DOCUMENT &&
          !dispatched->exchange(true, std::memory_order_acq_rel)) {
        asio::post(io, [dispatched_p]() {
          dispatched_p->set_value();
        });
      }
      return false;
    };

    auto done_f = start_async_txn(
      *env.transactions, [attempts, reported_absent, odd_id, use_replicas](auto actx) {
        ++(*attempts);
        auto check_absent = [reported_absent](std::exception_ptr err, auto docs) {
          if (!err && docs && !docs->content()[0].has_value()) {
            ++(*reported_absent);
          }
        };
        if (use_replicas) {
          actx->get_multi_replicas_from_preferred_server_group(
            { odd_id },
            txns::transaction_get_multi_replicas_from_preferred_server_group_mode::
              prioritise_latency,
            std::move(check_absent));
          return;
        }
        actx->get_multi({ odd_id },
                        txns::transaction_get_multi_mode::prioritise_latency,
                        std::move(check_absent));
      });

    wait_ready(dispatched_f, "get_multi KV lookup dispatched to refusing node");
    env.close_like_public_cluster();

    assert_eq(wait_ready(done_f, "get_multi completes promptly on close + io.stop()"),
              std::optional{ txns::failure_type::FAIL },
              "get_multi cluster close reports FAIL");
    assert_eq(reported_absent->load(std::memory_order_acquire),
              0,
              "get_multi never reports absent on cluster close");
    assert_eq(
      attempts->load(std::memory_order_acquire), 1, "get_multi does not retry after cluster close");
  }
}

void
closed_cluster_with_stopped_io_fails_promptly([[maybe_unused]] context& ctx)
{
  close_io_stop_fixture env;
  env.close_like_public_cluster();

  bool sync_caught{ false };
  try {
    (void)env.transactions->run([](std::shared_ptr<txns::attempt_context>) {
    });
  } catch (const txns::transaction_exception& e) {
    sync_caught = true;
    assert_eq(e.type(), txns::failure_type::FAIL, "sync run after close reports FAIL");
  }
  assert_true(sync_caught, "sync run on closed cluster throws transaction_exception");

  for (const std::size_t max_attempts : { std::size_t{ 10 }, std::size_t{ 0 } }) {
    bool completed{ false };
    std::optional<txns::failure_type> failure;
    env.transactions->max_attempts(max_attempts);
    env.transactions->run(
      [](std::shared_ptr<txns::async_attempt_context>) {
      },
      [&](std::optional<txns::transaction_exception> err,
          std::optional<couchbase::transactions::transaction_result>) {
        completed = true;
        if (err) {
          failure = err->type();
        }
      });
    assert_true(completed, "async run after close completes without io.run()");
    assert_eq(failure, std::optional{ txns::failure_type::FAIL }, "async run reports FAIL");
  }
}

void
public_cluster_close_during_active_txn_and_post_close([[maybe_unused]] context& ctx)
{
  const auto even_key = key_for_vbucket_parity(/*odd=*/false);
  const auto odd_key = key_for_vbucket_parity(/*odd=*/true);

  // Active sync run + post-close calls on both cluster.transactions() and a saved handle.
  {
    const bench::fake_server server{ bench::fake_server::nodes::with_refusing_node };
    auto cluster = connect_public_cluster(server);
    auto saved_txns = cluster.transactions();
    const auto coll = cluster.bucket("default").default_collection();
    assert_error(coll.get(even_key).get().first,
                 errc::key_value::document_not_found,
                 "pre-open bucket via active-node get");

    auto signaled = std::make_shared<std::atomic<bool>>(false);
    auto started_p = std::make_shared<std::promise<void>>();
    auto started_f = started_p->get_future();
    auto run_p = std::make_shared<std::promise<couchbase::error>>();
    auto run_f = run_p->get_future();

    scoped_thread worker([saved_txns, coll, odd_key, signaled, started_p, run_p]() {
      auto [err, res] = saved_txns->run(
        [coll, odd_key, signaled, started_p](
          std::shared_ptr<couchbase::transactions::attempt_context> actx) -> couchbase::error {
          if (!signaled->exchange(true, std::memory_order_acq_rel)) {
            started_p->set_value();
          }
          auto [gerr, doc] = actx->get(coll, odd_key);
          return gerr;
        },
        couchbase::transactions::transaction_options{}.timeout(long_txn_timeout));
      run_p->set_value(std::move(err));
    });

    wait_ready(started_f, "active public sync transaction started");
    cluster.close().get();
    cluster.close().get();

    const auto err =
      wait_ready(run_f, "active public sync transaction completes promptly on cluster.close()");
    worker.join();
    assert_error(err, errc::transaction::failed, "active public sync txn reports failed");

    auto [after_err1, res1] = cluster.transactions()->run(
      [](std::shared_ptr<couchbase::transactions::attempt_context>) -> couchbase::error {
        return {};
      });
    assert_error(
      after_err1, errc::transaction::failed, "cluster.transactions()->run() after close");

    auto [after_err2, res2] = saved_txns->run(
      [](std::shared_ptr<couchbase::transactions::attempt_context>) -> couchbase::error {
        return {};
      });
    assert_error(after_err2, errc::transaction::failed, "saved handle sync run() after close");

    auto async_after_p = std::make_shared<std::promise<couchbase::error>>();
    auto async_after_f = async_after_p->get_future();
    saved_txns->run(
      [](std::shared_ptr<couchbase::transactions::async_attempt_context>) -> couchbase::error {
        return {};
      },
      [async_after_p](couchbase::error err, couchbase::transactions::transaction_result) {
        async_after_p->set_value(std::move(err));
      });
    assert_error(wait_ready(async_after_f, "saved handle async run() after close completes"),
                 errc::transaction::failed,
                 "saved handle async run() after close reports failed");
  }

  // Active async run interrupted by cluster.close().
  {
    const bench::fake_server server{ bench::fake_server::nodes::with_refusing_node };
    auto cluster = connect_public_cluster(server);
    const auto coll = cluster.bucket("default").default_collection();
    assert_error(coll.get(even_key).get().first,
                 errc::key_value::document_not_found,
                 "pre-open bucket for async run via active-node get");

    auto signaled = std::make_shared<std::atomic<bool>>(false);
    auto started_p = std::make_shared<std::promise<void>>();
    auto started_f = started_p->get_future();
    auto done_p = std::make_shared<std::promise<couchbase::error>>();
    auto done_f = done_p->get_future();

    cluster.transactions()->run(
      [coll, odd_key, signaled, started_p](
        std::shared_ptr<couchbase::transactions::async_attempt_context> actx) -> couchbase::error {
        actx->get(
          coll, odd_key, [](couchbase::error, couchbase::transactions::transaction_get_result) {
          });
        if (!signaled->exchange(true, std::memory_order_acq_rel)) {
          started_p->set_value();
        }
        return {};
      },
      [done_p](couchbase::error err, couchbase::transactions::transaction_result) {
        done_p->set_value(std::move(err));
      },
      couchbase::transactions::transaction_options{}.timeout(long_txn_timeout));

    wait_ready(started_f, "active public async transaction started");
    cluster.close().get();

    assert_error(
      wait_ready(done_f, "active public async txn completes promptly on cluster.close()"),
      errc::transaction::failed,
      "active public async transaction reports failed");
  }
}

void
shutdown_registry_concurrent_timer_expiry_vs_close([[maybe_unused]] context& ctx)
{
  constexpr int rounds = 200;
  constexpr int timers_per_round = 4;

  for (int round = 0; round < rounds; ++round) {
    asio::io_context io{};
    // Declare io_thread before work so reverse-order destruction resets work before joining.
    scoped_thread io_thread([&io]() {
      io.run();
    });
    auto work = asio::make_work_guard(io);

    auto shutdown = std::make_shared<txns::shutdown_registry>();
    std::vector<std::shared_ptr<std::atomic<int>>> counts;
    counts.reserve(timers_per_round);

    for (int i = 0; i < timers_per_round; ++i) {
      auto count = std::make_shared<std::atomic<int>>(0);
      counts.push_back(count);
      auto timer = std::make_shared<asio::steady_timer>(io);
      const auto delay = std::chrono::microseconds{ (round + i) % 500 };
      (void)txns::arm_cancellable_wait(timer, shutdown, delay, [count](std::error_code, bool) {
        count->fetch_add(1, std::memory_order_acq_rel);
      });
    }

    shutdown->close();
    work.reset();
    io_thread.join();

    for (const auto& count : counts) {
      assert_eq(count->load(std::memory_order_acquire),
                1,
                "each timer callback fires once under concurrent expiry vs close");
    }
  }
}

void
lookup_in_any_replica_reports_cluster_closed_on_cancel([[maybe_unused]] context& ctx)
{
  const auto id = make_doc_id("doc-replica-cancel");
  auto upsert_doc = [&id](core::cluster& c) {
    core::operations::upsert_request up{ id, core::utils::to_binary(R"({"a":1})") };
    auto p = std::make_shared<std::promise<std::error_code>>();
    auto f = p->get_future();
    c.execute(up, [p](core::operations::upsert_response resp) {
      p->set_value(resp.ctx.ec());
    });
    assert_success(wait_ready(f, "upsert completes"), "upsert succeeds on active node");
  };

  // Open cluster with unreachable replica: timeout yields document_irretrievable + timed_out=true.
  {
    close_io_stop_fixture env(std::make_shared<txns::attempt_context_testing_hooks>(),
                              bench::fake_server::nodes::with_unreachable_replica);
    upsert_doc(env.cluster);

    core::operations::lookup_in_any_replica_request req{ id };
    req.specs = couchbase::lookup_in_specs{ couchbase::lookup_in_specs::get("a") }.specs();
    req.timeout = 100ms;

    auto p = std::make_shared<std::promise<core::operations::lookup_in_any_replica_response>>();
    auto f = p->get_future();
    env.cluster.execute(req, [p](core::operations::lookup_in_any_replica_response resp) {
      p->set_value(std::move(resp));
    });

    const auto resp = wait_ready(f, "open-cluster lookup_in_any_replica completes on timeout");
    assert_error(resp.ctx.ec(),
                 errc::key_value::document_irretrievable,
                 "open-cluster timeout reports document_irretrievable");
    assert_true(resp.timed_out, "open-cluster timeout sets timed_out=true");
  }

  // Closing the cluster while replica sub-op is in flight reports cluster_closed + timed_out=false.
  {
    close_io_stop_fixture env(std::make_shared<txns::attempt_context_testing_hooks>(),
                              bench::fake_server::nodes::with_unreachable_replica);
    upsert_doc(env.cluster);

    core::operations::lookup_in_any_replica_request req{ id };
    req.specs = couchbase::lookup_in_specs{ couchbase::lookup_in_specs::get("a") }.specs();
    req.timeout = 30s;

    auto p = std::make_shared<std::promise<core::operations::lookup_in_any_replica_response>>();
    auto f = p->get_future();
    env.cluster.execute(req, [p](core::operations::lookup_in_any_replica_response resp) {
      p->set_value(std::move(resp));
    });

    // Round-trip on the active node ensures the active sub-op has answered and only the replica
    // sub-op remains in flight when cluster.close() runs.
    upsert_doc(env.cluster);
    env.close_like_public_cluster();

    const auto resp = wait_ready(f, "closed lookup_in_any_replica completes promptly");
    assert_error(resp.ctx.ec(),
                 errc::network::cluster_closed,
                 "replica cancellation during cluster close reports cluster_closed");
    assert_false(resp.timed_out, "cluster_closed replica cancellation sets timed_out=false");
  }
}

void
transactions_close_on_open_cluster_lets_txn_commit([[maybe_unused]] context& ctx)
{
  auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
  auto saved_cb_p = std::make_shared<std::promise<hook_cb>>();
  auto saved_cb_f = saved_cb_p->get_future();
  hooks->before_atr_commit = pause_hook(saved_cb_p);

  close_io_stop_fixture env(
    hooks, bench::fake_server::nodes::one, /*accept_subdoc_mutations=*/true);
  const auto id = make_doc_id("doc-txns-close-open-cluster");
  std::weak_ptr<txns::transactions> weak_txns = env.transactions;

  auto done_f = start_async_txn(*env.transactions, [id](auto actx) {
    actx->insert(id, make_encoded_json(), [](std::exception_ptr err, auto) {
      assert_false(static_cast<bool>(err), "insert succeeds before transactions::close()");
    });
  });

  auto resume_commit = wait_ready(saved_cb_f, "transaction paused at before_atr_commit");

  // Closing and releasing transactions while core::cluster stays open lets the active run commit.
  env.transactions->close();
  env.transactions.reset();
  assert_false(weak_txns.expired(), "active transaction keeps transactions instance alive");

  asio::post(env.io, [cb = std::move(resume_commit)]() mutable {
    cb(std::nullopt);
  });

  assert_false(
    wait_ready(done_f, "active transaction completes after transactions::close() on open cluster")
      .has_value(),
    "transactions::close() on an open cluster does not abort an active transaction");
  assert_true(weak_txns.expired(), "transactions handle expires once active run finishes");
}

void
releasing_transactions_after_async_completion_tears_down_off_io_thread(
  [[maybe_unused]] context& ctx)
{
  close_io_stop_fixture env(std::make_shared<txns::attempt_context_testing_hooks>(),
                            bench::fake_server::nodes::one,
                            /*accept_subdoc_mutations=*/true);

  // Enable client-attempt cleanup so ~transactions_cleanup() verifies off-I/O-thread teardown.
  couchbase::transactions::transactions_config cfg{};
  cfg.timeout(long_txn_timeout);
  cfg.durability_level(couchbase::durability_level::none);
  cfg.cleanup_config().cleanup_lost_attempts(false);
  cfg.cleanup_config().cleanup_client_attempts(true);

  auto [ec, txn] = txns::transactions::create(env.cluster, cfg).get();
  assert_success(ec, "transactions::create with client cleanup succeeds");
  std::weak_ptr<txns::transactions> weak_txn = txn;

  const auto id = make_doc_id("doc-release-after-complete");
  auto done_p = std::make_shared<std::promise<std::optional<txns::failure_type>>>();
  auto done_f = done_p->get_future();
  signal_gate release_gate;
  auto release_f = release_gate.future().share();
  txn->run(
    [id](std::shared_ptr<txns::async_attempt_context> actx) {
      actx->insert(id, make_encoded_json(), [](std::exception_ptr err, auto) {
        assert_false(static_cast<bool>(err), "insert succeeds");
      });
    },
    [done_p, release_f](std::optional<txns::transaction_exception> err,
                        std::optional<couchbase::transactions::transaction_result>) {
      done_p->set_value(err ? std::optional{ err->type() } : std::nullopt);
      // Keep the completion frame on the I/O thread alive until the caller drops its handle.
      release_f.wait_for(scaled_budget(prompt_wait_limit));
    });

  assert_false(wait_ready(done_f, "async transaction completes").has_value(),
               "async transaction commits cleanly");

  // Dropping the caller's reference destroys transactions and transactions_cleanup on this thread.
  txn.reset();
  assert_true(weak_txn.expired(), "caller owns the final transactions reference");
  release_gate.release();

  auto probe_p = std::make_shared<std::promise<void>>();
  auto probe_f = probe_p->get_future();
  asio::post(env.io, [probe_p]() {
    probe_p->set_value();
  });
  wait_ready(probe_f, "I/O thread remains responsive after releasing transactions");
}

void
staged_insert_exists_fail_hard_rolls_back_when_open_and_skips_when_closed(
  [[maybe_unused]] context& ctx)
{
  // Open cluster: FAIL_HARD from before_get_doc_in_exists_during_staged_insert rolls back and
  // preserves FAIL_HARD as the operation's error_class.
  {
    auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
    auto abort_calls = std::make_shared<std::atomic<int>>(0);
    auto op_ec = std::make_shared<std::atomic<int>>(-1);

    hooks->before_atr_pending = fail_hook(txns::FAIL_PATH_ALREADY_EXISTS);
    hooks->before_staged_insert = fail_doc_hook(txns::FAIL_DOC_ALREADY_EXISTS);
    hooks->before_get_doc_in_exists_during_staged_insert = fail_doc_hook(txns::FAIL_HARD);
    hooks->before_atr_aborted = [abort_calls](std::shared_ptr<txns::attempt_context>,
                                              hook_cb&& cb) {
      ++(*abort_calls);
      cb(std::nullopt);
    };

    close_io_stop_fixture env(hooks,
                              bench::fake_server::nodes::one,
                              /*accept_subdoc_mutations=*/true);
    const auto id = make_doc_id("doc-staged-insert-exists-open-fail-hard");
    auto done_f = start_async_txn(*env.transactions, [id, op_ec](auto actx) {
      actx->insert(id, make_encoded_json(), [op_ec](std::exception_ptr err, auto) {
        if (err) {
          try {
            std::rethrow_exception(err);
          } catch (const txns::transaction_operation_failed& tof) {
            op_ec->store(static_cast<int>(tof.ec()), std::memory_order_release);
          } catch (...) {
          }
        }
      });
    });

    assert_eq(wait_ready(done_f, "open staged-insert exists FAIL_HARD completes"),
              std::optional{ txns::failure_type::FAIL },
              "open staged-insert exists FAIL_HARD reports FAIL");
    assert_eq(op_ec->load(std::memory_order_acquire),
              static_cast<int>(txns::FAIL_HARD),
              "open staged-insert exists FAIL_HARD preserves FAIL_HARD error_class");
    assert_eq(abort_calls->load(std::memory_order_acquire),
              1,
              "open staged-insert exists FAIL_HARD triggers atr_abort rollback");
  }

  // Closed cluster: get_doc failure during staged-insert exists resolution skips rollback.
  {
    const auto odd_id = make_doc_id(key_for_vbucket_parity(/*odd=*/true));
    auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
    auto in_flight_p = std::make_shared<std::promise<void>>();
    auto in_flight_f = in_flight_p->get_future();
    auto abort_calls = std::make_shared<std::atomic<int>>(0);

    hooks->before_atr_pending = fail_hook(txns::FAIL_PATH_ALREADY_EXISTS);
    hooks->before_staged_insert = fail_doc_hook(txns::FAIL_DOC_ALREADY_EXISTS);
    hooks->before_get_doc_in_exists_during_staged_insert = dispatch_doc_and_signal(in_flight_p);
    hooks->before_atr_aborted = [abort_calls](std::shared_ptr<txns::attempt_context>,
                                              hook_cb&& cb) {
      ++(*abort_calls);
      cb(txns::FAIL_HARD);
    };

    close_io_stop_fixture env(hooks,
                              bench::fake_server::nodes::with_refusing_node,
                              /*accept_subdoc_mutations=*/true);
    auto done_f = start_async_txn(*env.transactions, [odd_id](auto actx) {
      actx->insert(odd_id, make_encoded_json(), [](std::exception_ptr, auto) {
      });
    });

    wait_ready(in_flight_f, "staged-insert exists get_doc is dispatched to refusing node");
    env.close_like_public_cluster();

    assert_eq(wait_ready(done_f, "closed staged-insert exists get_doc completes promptly"),
              std::optional{ txns::failure_type::FAIL },
              "closed staged-insert exists get_doc reports FAIL");
    assert_eq(abort_calls->load(std::memory_order_acquire),
              0,
              "closed staged-insert exists get_doc skips atr_abort");
  }

  // Public API: propagating a follow-up op's error after a caught failure preserves
  // previous_operation_failed across rollback and no-rollback tiers, while swallowing both keeps
  // the original error cause because begin_op() does not append to errors_.
  for (const auto first_ec : { txns::FAIL_OTHER, txns::FAIL_HARD }) {
    for (const bool propagate_second : { true, false }) {
      auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
      auto abort_calls = std::make_shared<std::atomic<int>>(0);
      hooks->before_atr_pending = fail_hook(txns::FAIL_PATH_ALREADY_EXISTS);
      hooks->before_staged_insert = fail_doc_hook(first_ec);
      hooks->before_atr_aborted = [abort_calls](std::shared_ptr<txns::attempt_context>,
                                                hook_cb&& cb) {
        ++(*abort_calls);
        cb(std::nullopt);
      };

      close_io_stop_fixture env(hooks,
                                bench::fake_server::nodes::one,
                                /*accept_subdoc_mutations=*/true);
      auto pub_cluster = connect_public_cluster(env.server);
      const auto coll = pub_cluster.bucket("default").default_collection();
      couchbase::transactions::transactions pub_txns{ env.transactions };

      auto [txn_err, res] = pub_txns.run(
        [&coll, propagate_second](
          std::shared_ptr<couchbase::transactions::attempt_context> actx) -> couchbase::error {
          auto [err1, r1] = actx->insert(coll, "doc-caught-first", tao::json::empty_object);
          assert_error(err1, errc::transaction_op::transaction_op_failed, "first insert fails");
          auto [err2, r2] = actx->insert(coll, "doc-caught-second", tao::json::empty_object);
          assert_error(err2, errc::transaction_op::transaction_op_failed, "second insert fails");
          assert_true(err2.cause().has_value(), "second insert reports cause");
          assert_error(*err2.cause(),
                       errc::transaction_op::previous_operation_failed,
                       "begin_op rejects follow-up op with previous_operation_failed");
          return propagate_second ? err2 : couchbase::error{};
        });

      pub_cluster.close().get();

      assert_error(txn_err, errc::transaction::failed, "transaction reports failed");
      assert_true(txn_err.cause().has_value(), "transaction failure carries cause");
      const auto expected_cause = propagate_second ? errc::transaction_op::previous_operation_failed
                                                   : errc::transaction_op::generic;
      assert_error(*txn_err.cause(), expected_cause, "transaction cause matches propagation");
      assert_eq(abort_calls->load(std::memory_order_acquire),
                first_ec == txns::FAIL_HARD ? 0 : 1,
                "rollback behaviour follows the initial failure tier");
    }
  }

  // Public API: propagating any specific transaction_op cause preserves that exact cause.
  {
    auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
    hooks->before_atr_pending = fail_hook(txns::FAIL_PATH_ALREADY_EXISTS);
    hooks->before_staged_insert = fail_doc_hook(txns::FAIL_OTHER);

    close_io_stop_fixture env(hooks,
                              bench::fake_server::nodes::one,
                              /*accept_subdoc_mutations=*/true);
    auto pub_cluster = connect_public_cluster(env.server);
    const auto coll = pub_cluster.bucket("default").default_collection();
    couchbase::transactions::transactions pub_txns{ env.transactions };

    auto [txn_err, res] = pub_txns.run(
      [&coll](std::shared_ptr<couchbase::transactions::attempt_context> actx) -> couchbase::error {
        auto [err1, r1] = actx->insert(coll, "doc-caught-specific", tao::json::empty_object);
        assert_error(err1, errc::transaction_op::transaction_op_failed, "first insert fails");
        return { errc::transaction_op::transaction_op_failed,
                 "concurrent op",
                 {},
                 couchbase::error(
                   errc::transaction_op::concurrent_operations_detected_on_same_document) };
      });

    pub_cluster.close().get();

    assert_error(txn_err, errc::transaction::failed, "transaction reports failed");
    assert_true(txn_err.cause().has_value(), "transaction failure carries cause");
    assert_error(*txn_err.cause(),
                 errc::transaction_op::concurrent_operations_detected_on_same_document,
                 "specific propagated transaction_op cause is preserved verbatim");
  }
}

void
transaction_context_outlives_transactions([[maybe_unused]] context& ctx)
{
  auto hooks = std::make_shared<txns::attempt_context_testing_hooks>();
  auto saved_cb_p = std::make_shared<std::promise<hook_cb>>();
  auto saved_cb_f = saved_cb_p->get_future();
  hooks->before_atr_commit = pause_hook(saved_cb_p);
  // Stop unstaging so finalize() stays in COMMITTED and add_attempt() accesses cleanup state.
  hooks->before_doc_committed = fail_doc_hook(txns::FAIL_HARD);

  close_io_stop_fixture env(std::make_shared<txns::attempt_context_testing_hooks>(),
                            bench::fake_server::nodes::one,
                            /*accept_subdoc_mutations=*/true);

  couchbase::transactions::transactions_config cfg{};
  cfg.timeout(long_txn_timeout);
  cfg.durability_level(couchbase::durability_level::none);
  cfg.cleanup_config().cleanup_lost_attempts(false);
  cfg.cleanup_config().cleanup_client_attempts(true);
  auto built = cfg.build();
  built.attempt_context_hooks = hooks;

  auto [ec, txn] = txns::transactions::create(env.cluster, built).get();
  assert_success(ec, "transactions::create succeeds");
  std::weak_ptr<txns::transactions> weak_txn = txn;

  auto overall = txns::transaction_context::create(*txn, {});
  auto attempt_p = std::make_shared<std::promise<std::exception_ptr>>();
  auto attempt_f = attempt_p->get_future();
  overall->new_attempt_context([attempt_p](const std::exception_ptr& err) {
    attempt_p->set_value(err);
  });
  assert_false(static_cast<bool>(wait_ready(attempt_f, "new_attempt_context completes")),
               "new_attempt_context succeeds");

  auto insert_p = std::make_shared<std::promise<std::exception_ptr>>();
  auto insert_f = insert_p->get_future();
  overall->insert(make_doc_id("doc-ctx-outlives-txns"),
                  make_encoded_json(),
                  [insert_p](const std::exception_ptr& err, auto) {
                    insert_p->set_value(err);
                  });
  assert_false(static_cast<bool>(wait_ready(insert_f, "insert completes")), "insert succeeds");

  using finalize_outcome = std::pair<std::optional<txns::failure_type>,
                                     std::optional<couchbase::transactions::transaction_result>>;
  auto done_p = std::make_shared<std::promise<finalize_outcome>>();
  auto done_f = done_p->get_future();
  // Drop the last transaction_context handle inside the I/O-thread completion callback.
  auto* raw_overall = overall.get();
  raw_overall->finalize([overall = std::move(overall), done_p](
                          std::optional<txns::transaction_exception> err,
                          std::optional<couchbase::transactions::transaction_result> res) mutable {
    overall.reset();
    done_p->set_value({ err ? std::optional{ err->type() } : std::nullopt, std::move(res) });
  });

  auto resume_commit = wait_ready(saved_cb_f, "attempt paused at before_atr_commit");

  txn.reset();
  assert_true(weak_txn.expired(), "transactions destroyed while transaction_context is in flight");

  asio::post(env.io, [cb = std::move(resume_commit)]() mutable {
    cb(std::nullopt);
  });

  const auto [err, res] = wait_ready(done_f, "finalize completes after ~transactions()");
  assert_false(err.has_value(), "attempt commits without error after ~transactions()");
  assert_true(res.has_value(), "attempt produces a transaction_result");
  assert_false(res->unstaging_complete, "aborted unstaging leaves unstaging_complete false");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(error_classification_maps_cluster_closed_to_fail_hard), {}, timeout::instant },
      { CASE(merge_errors_prioritizes_fail_hard_and_preserves_commit_outcomes),
        {},
        timeout::instant },
      { CASE(shutdown_registry_and_cancellable_wait_fire_before_io_stop), {}, timeout::instant },
      { CASE(async_delays_and_forward_compat_abort_on_shutdown_close), {}, timeout::instant },
      { CASE(bounded_async_batch_aborts_on_shutdown_close), {}, timeout::instant },
      { CASE(waitable_op_list_drains_waiters_on_shutdown_close), {}, timeout::instant },
      { CASE(close_during_atr_abort_backoff_sync_and_async), {}, timeout::fast },
      { CASE(close_during_atr_rollback_complete_backoff), {}, timeout::fast },
      { CASE(close_during_staged_mutation_rollback_backoff), {}, timeout::fast },
      { CASE(close_during_staged_mutation_commit_backoff), {}, timeout::fast },
      { CASE(close_during_atr_commit_ambiguity_resolution_backoff), {}, timeout::fast },
      { CASE(close_during_atr_commit_in_flight_and_pre_dispatch), {}, timeout::fast },
      { CASE(close_during_inter_attempt_retry_backoff), {}, timeout::fast },
      { CASE(close_during_set_atr_pending_and_staged_insert_retry), {}, timeout::fast },
      { CASE(close_during_in_flight_kv_op_skips_rollback), {}, timeout::fast },
      { CASE(close_during_get_multi_and_replicas_fails_hard), {}, timeout::fast },
      { CASE(closed_cluster_with_stopped_io_fails_promptly), {}, timeout::fast },
      { CASE(public_cluster_close_during_active_txn_and_post_close), {}, timeout::fast },
      { CASE(shutdown_registry_concurrent_timer_expiry_vs_close), {}, timeout::fast },
      { CASE(lookup_in_any_replica_reports_cluster_closed_on_cancel), {}, timeout::fast },
      { CASE(transactions_close_on_open_cluster_lets_txn_commit), {}, timeout::fast },
      { CASE(releasing_transactions_after_async_completion_tears_down_off_io_thread),
        {},
        timeout::fast },
      { CASE(staged_insert_exists_fail_hard_rolls_back_when_open_and_skips_when_closed),
        {},
        timeout::fast },
      { CASE(transaction_context_outlives_transactions), {}, timeout::fast },
    },
  };
}

} // namespace couchbase::test
