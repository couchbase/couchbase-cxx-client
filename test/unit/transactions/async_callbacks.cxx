/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2026. Couchbase, Inc.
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
#include "core/transactions.hxx"
#include "core/transactions/attempt_context_impl.hxx"
#include "core/transactions/attempt_context_testing_hooks.hxx"
#include "core/transactions/error_list.hxx"
#include "core/transactions/internal/transaction_context.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/codec/codec_flags.hxx>
#include <couchbase/codec/encoded_value.hxx>
#include <couchbase/transactions/transaction_query_options.hxx>

#include <asio/io_context.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <exception>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
namespace transactions = couchbase::core::transactions;

// Core async transaction callback aliases are move-only so internal paths cannot copy handlers.
static_assert(!std::is_copy_constructible_v<transactions::async_attempt_context::Callback>);
static_assert(!std::is_copy_constructible_v<transactions::async_attempt_context::VoidCallback>);
static_assert(!std::is_copy_constructible_v<transactions::async_attempt_context::QueryCallback>);
static_assert(!std::is_copy_constructible_v<transactions::async_attempt_context::GetMultiCallback>);
static_assert(
  !std::is_copy_constructible_v<transactions::async_attempt_context::GetMultiReplicasCallback>);

struct fake_txn_fixture {
  bench::fake_server server{};
  asio::io_context io{};
  asio::executor_work_guard<asio::io_context::executor_type> work{ asio::make_work_guard(io) };
  std::thread io_thread{};
  couchbase::core::cluster cluster{ io };
  std::shared_ptr<transactions::transactions> txns{};

  explicit fake_txn_fixture(
    std::unique_ptr<transactions::attempt_context_testing_hooks> hooks = nullptr)
    : io_thread([this]() {
      io.run();
    })
  {
    auto origin = couchbase::core::origin(
      couchbase::core::cluster_credentials{ server.username(), server.password() },
      couchbase::core::utils::parse_connection_string(server.connection_string()));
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

    couchbase::transactions::transactions_config cfg{};
    cfg.cleanup_config().cleanup_lost_attempts(false);
    cfg.cleanup_config().cleanup_client_attempts(false);
    auto built = cfg.build();
    if (hooks) {
      built.attempt_context_hooks =
        std::shared_ptr<transactions::attempt_context_testing_hooks>(std::move(hooks));
    }
    auto [ec, created] = transactions::transactions::create(cluster, built).get();
    assert_success(ec, "create core transactions instance");
    txns = std::move(created);
  }

  ~fake_txn_fixture()
  {
    if (txns) {
      txns->close();
    }
    std::promise<void> p;
    cluster.close([&p]() {
      p.set_value();
    });
    p.get_future().get();
    work.reset();
    if (io_thread.joinable()) {
      io_thread.join();
    }
  }

  auto new_attempt() -> std::pair<std::shared_ptr<transactions::transaction_context>,
                                  std::shared_ptr<transactions::attempt_context_impl>>
  {
    auto tctx = transactions::transaction_context::create(*txns);
    tctx->add_attempt();
    auto actx = transactions::attempt_context_impl::create(tctx);
    return { std::move(tctx), std::move(actx) };
  }
};

auto
extract_txn_error(const std::exception_ptr& err)
  -> std::optional<transactions::transaction_operation_failed>
{
  if (!err) {
    return std::nullopt;
  }
  try {
    std::rethrow_exception(err);
  } catch (const transactions::transaction_operation_failed& e) {
    return e;
  } catch (...) {
    return std::nullopt;
  }
}

void
error_list_merge_error_returns_nullopt_when_empty([[maybe_unused]] context& ctx)
{
  transactions::error_list errors;
  assert_true(errors.empty(), "new error_list is empty");
  assert_false(errors.merge_error().has_value(), "merge_error returns nullopt on empty list");
  assert_false(errors.merge_error(transactions::PREVIOUS_OPERATION_FAILED).has_value(),
               "merge_error with cause returns nullopt on empty list");
}

void
error_list_merge_error_preserves_precedence_and_cause_without_throwing(
  [[maybe_unused]] context& ctx)
{
  transactions::error_list errors;
  errors.push_back(
    transactions::transaction_operation_failed(transactions::FAIL_TRANSIENT, "transient failure")
      .retry());
  errors.push_back(
    transactions::transaction_operation_failed(transactions::FAIL_OTHER, "fatal failure")
      .no_rollback());

  auto merged = errors.merge_error(transactions::PREVIOUS_OPERATION_FAILED);
  assert_true(merged.has_value(), "merge_error returns composite error without throwing");
  assert_eq(merged->cause(),
            transactions::PREVIOUS_OPERATION_FAILED,
            "requested cause overrides merged error cause");
  assert_false(merged->should_retry(), "no_rollback error clears retry");
  assert_false(merged->should_rollback(), "no_rollback takes precedence over retryable error");
}

void
error_list_merge_error_keeps_no_rollback_when_listed_first([[maybe_unused]] context& ctx)
{
  transactions::error_list errors;
  errors.push_back(
    transactions::transaction_operation_failed(transactions::FAIL_OTHER, "fatal failure")
      .no_rollback());
  errors.push_back(
    transactions::transaction_operation_failed(transactions::FAIL_TRANSIENT, "later failure"));

  auto merged = errors.merge_error(transactions::PREVIOUS_OPERATION_FAILED);
  assert_true(merged.has_value(), "merge_error returns composite error");
  assert_eq(merged->ec(), transactions::FAIL_OTHER, "no_rollback error is kept");
  assert_false(merged->should_rollback(), "later error does not override no_rollback");
}

void
move_only_handlers_accepted_by_all_core_async_operations([[maybe_unused]] context& ctx)
{
  fake_txn_fixture fix;
  const couchbase::core::document_id id{ "default", "_default", "_default", "missing-move-only" };
  const transactions::transaction_get_result dummy_doc{
    id, couchbase::codec::encoded_value{ {}, couchbase::codec::codec_flags::json_common_flags },
    1,  {},
    {},
  };

  // Exercise KV get_optional against fake_server with a move-only handler.
  {
    auto [tctx, actx] = fix.new_attempt();
    std::shared_ptr<transactions::async_attempt_context> async_ctx = actx;
    {
      using get_outcome =
        std::tuple<int, std::exception_ptr, std::optional<transactions::transaction_get_result>>;
      auto token = std::make_unique<int>(101);
      std::promise<get_outcome> p;
      async_ctx->get_optional(
        id,
        [tok = std::move(token), &p](std::exception_ptr err,
                                     std::optional<transactions::transaction_get_result> res) {
          p.set_value({ *tok, std::move(err), std::move(res) });
        });
      auto [got_tok, err, res] = p.get_future().get();
      assert_eq(got_tok, 101, "move-only get_optional callback runs");
      assert_false(static_cast<bool>(err), "get_optional on missing doc succeeds");
      assert_false(res.has_value(), "missing doc yields empty optional");
    }

    // Commit with a move-only handler, then verify every core async entry point accepts a
    // move-only handler on begin_op() rejection.
    {
      auto token = std::make_unique<int>(202);
      std::promise<std::pair<int, std::exception_ptr>> p;
      async_ctx->commit([tok = std::move(token), &p](std::exception_ptr err) {
        p.set_value({ *tok, std::move(err) });
      });
      auto [got_tok, err] = p.get_future().get();
      assert_eq(got_tok, 202, "move-only commit callback runs");
      assert_false(static_cast<bool>(err), "empty commit succeeds");
    }

    auto expect_move_only_reject = [](auto&& invoke, int expected) {
      auto token = std::make_unique<int>(expected);
      std::promise<std::pair<int, std::exception_ptr>> p;
      invoke([tok = std::move(token), &p](std::exception_ptr err, auto&&...) {
        p.set_value({ *tok, std::move(err) });
      });
      auto [got_tok, err] = p.get_future().get();
      assert_eq(got_tok, expected, "move-only callback ran with owned token");
      assert_true(static_cast<bool>(err), "post-commit op reports conflict error");
    };

    expect_move_only_reject(
      [&](auto&& h) {
        async_ctx->get(id, std::move(h));
      },
      1);
    expect_move_only_reject(
      [&](auto&& h) {
        async_ctx->get_optional(id, std::move(h));
      },
      2);
    expect_move_only_reject(
      [&](auto&& h) {
        async_ctx->get_replica_from_preferred_server_group(id, std::move(h));
      },
      3);
    expect_move_only_reject(
      [&](auto&& h) {
        async_ctx->get_multi(
          { id }, transactions::transaction_get_multi_mode::prioritise_latency, std::move(h));
      },
      4);
    expect_move_only_reject(
      [&](auto&& h) {
        async_ctx->get_multi_replicas_from_preferred_server_group(
          { id },
          transactions::transaction_get_multi_replicas_from_preferred_server_group_mode::
            prioritise_latency,
          std::move(h));
      },
      5);
    expect_move_only_reject(
      [&](auto&& h) {
        async_ctx->insert(
          id,
          couchbase::codec::encoded_value{ {}, couchbase::codec::codec_flags::json_common_flags },
          std::move(h));
      },
      6);
    expect_move_only_reject(
      [&](auto&& h) {
        async_ctx->replace(
          dummy_doc,
          couchbase::codec::encoded_value{ {}, couchbase::codec::codec_flags::json_common_flags },
          std::move(h));
      },
      7);
    expect_move_only_reject(
      [&](auto&& h) {
        async_ctx->remove(dummy_doc, std::move(h));
      },
      8);
    expect_move_only_reject(
      [&](auto&& h) {
        async_ctx->query("SELECT 1", {}, std::nullopt, std::move(h));
      },
      9);
  }

  // Exercise rollback with a move-only handler as well.
  {
    auto [tctx, actx] = fix.new_attempt();
    std::shared_ptr<transactions::async_attempt_context> async_ctx = actx;
    auto token = std::make_unique<int>(303);
    std::promise<std::pair<int, std::exception_ptr>> p;
    async_ctx->rollback([tok = std::move(token), &p](std::exception_ptr err) {
      p.set_value({ *tok, std::move(err) });
    });
    auto [got_tok, err] = p.get_future().get();
    assert_eq(got_tok, 303, "move-only rollback callback runs");
    assert_false(static_cast<bool>(err), "empty rollback succeeds");
  }
}

void
begin_op_rejects_after_error_and_maps_terminal_states([[maybe_unused]] context& ctx)
{
  fake_txn_fixture fix;
  const couchbase::core::document_id id{ "default", "_default", "_default", "state-map-doc" };

  // 1. Missing-doc get fails with FAIL_DOC_NOT_FOUND; subsequent op reports
  // PREVIOUS_OPERATION_FAILED from begin_op().
  {
    auto [tctx, actx] = fix.new_attempt();
    {
      std::promise<std::exception_ptr> p;
      actx->get(id,
                [&p](std::exception_ptr err, std::optional<transactions::transaction_get_result>) {
                  p.set_value(std::move(err));
                });
      auto err = extract_txn_error(p.get_future().get());
      assert_true(err.has_value(), "missing get reports transaction_operation_failed");
      assert_eq(
        err->ec(), transactions::FAIL_DOC_NOT_FOUND, "missing get reports FAIL_DOC_NOT_FOUND");
    }
    {
      std::promise<std::exception_ptr> p;
      actx->get_optional(
        id, [&p](std::exception_ptr err, std::optional<transactions::transaction_get_result>) {
          p.set_value(std::move(err));
        });
      auto err = extract_txn_error(p.get_future().get());
      assert_true(err.has_value(),
                  "subsequent op after error reports transaction_operation_failed");
      assert_eq(err->cause(),
                transactions::PREVIOUS_OPERATION_FAILED,
                "begin_op reports PREVIOUS_OPERATION_FAILED");
    }
  }

  // 2. Post-rollback prologue rejection across every begin_op() state mapping.
  {
    auto attempt = fix.new_attempt();
    auto& actx = attempt.second;
    {
      std::promise<std::exception_ptr> p;
      actx->rollback([&p](std::exception_ptr err) {
        p.set_value(std::move(err));
      });
      assert_false(static_cast<bool>(p.get_future().get()), "rollback succeeds");
    }
    auto check_reject = [&actx, &id](transactions::attempt_state state,
                                     transactions::external_exception expected_cause,
                                     const char* label) {
      actx->state(state);
      std::promise<std::exception_ptr> p;
      actx->get(id,
                [&p](std::exception_ptr err, std::optional<transactions::transaction_get_result>) {
                  p.set_value(std::move(err));
                });
      auto err = extract_txn_error(p.get_future().get());
      assert_true(err.has_value(), std::string(label) + ": reports transaction_operation_failed");
      assert_eq(err->cause(), expected_cause, std::string(label) + ": reports expected cause");
    };
    check_reject(transactions::attempt_state::NOT_STARTED,
                 transactions::CONCURRENT_OPERATIONS_DETECTED_ON_SAME_DOCUMENT,
                 "pending/empty-rollback state");
    check_reject(transactions::attempt_state::ABORTED,
                 transactions::TRANSACTION_ALREADY_ABORTED,
                 "aborted state");
    check_reject(transactions::attempt_state::ROLLED_BACK,
                 transactions::TRANSACTION_ALREADY_ABORTED,
                 "rolled-back state");
    check_reject(transactions::attempt_state::COMMITTED,
                 transactions::TRANSACTION_ALREADY_COMMITTED,
                 "committed state");
    check_reject(transactions::attempt_state::COMPLETED,
                 transactions::TRANSACTION_ALREADY_COMMITTED,
                 "completed state");
  }
}

void
throwing_expiry_hooks_complete_callback_with_error([[maybe_unused]] context& ctx)
{
  enum class mode {
    none,
    throw_runtime_in_get,
    throw_tof_expiry_in_get,
    throw_runtime_in_insert,
    throw_client_expiry_in_replace,
    throw_runtime_in_replace,
    throw_runtime_in_remove,
    throw_runtime_in_begin_work,
    throw_runtime_in_wrap_query,
  };
  auto active_mode = std::make_shared<std::atomic<mode>>(mode::none);

  auto hooks = std::make_unique<transactions::attempt_context_testing_hooks>();
  hooks->has_expired_client_side = [active_mode](std::shared_ptr<transactions::attempt_context>,
                                                 const std::string& stage,
                                                 std::optional<const std::string>) -> bool {
    const auto m = active_mode->load(std::memory_order_acquire);
    if (m == mode::throw_runtime_in_get && stage == transactions::STAGE_GET) {
      throw std::runtime_error("injected do_get failure");
    }
    if (m == mode::throw_tof_expiry_in_get && stage == transactions::STAGE_GET) {
      throw transactions::transaction_operation_failed(transactions::FAIL_EXPIRY, "injected expiry")
        .expired();
    }
    if (m == mode::throw_runtime_in_insert && stage == transactions::STAGE_INSERT) {
      throw std::runtime_error("injected insert runtime error");
    }
    if (m == mode::throw_client_expiry_in_replace && stage == transactions::STAGE_REPLACE) {
      throw transactions::client_error(transactions::FAIL_EXPIRY,
                                       "injected replace expiry client_error");
    }
    if (m == mode::throw_runtime_in_replace && stage == transactions::STAGE_REPLACE) {
      throw std::runtime_error("injected replace runtime error");
    }
    if (m == mode::throw_runtime_in_remove && stage == transactions::STAGE_REMOVE) {
      throw std::runtime_error("injected remove runtime error");
    }
    if (m == mode::throw_runtime_in_begin_work && stage == transactions::STAGE_QUERY_BEGIN_WORK) {
      throw std::runtime_error("injected begin_work runtime error");
    }
    if (m == mode::throw_runtime_in_wrap_query && stage == transactions::STAGE_QUERY_ROLLBACK) {
      throw std::runtime_error("injected wrap_query runtime error");
    }
    return false;
  };

  fake_txn_fixture fix(std::move(hooks));
  const couchbase::core::document_id id{ "default", "_default", "_default", "hook-fault-doc" };
  const transactions::transaction_get_result doc{
    id, couchbase::codec::encoded_value{ {}, couchbase::codec::codec_flags::json_common_flags },
    42, {},
    {},
  };

  // 1. Throw inside do_get() completes move-only callback with FAIL_OTHER.
  {
    active_mode->store(mode::throw_runtime_in_get, std::memory_order_release);
    auto [tctx, actx] = fix.new_attempt();
    auto token = std::make_unique<int>(11);
    std::promise<std::pair<int, std::exception_ptr>> p;
    actx->get(id,
              [tok = std::move(token), &p](std::exception_ptr err,
                                           std::optional<transactions::transaction_get_result>) {
                p.set_value({ *tok, std::move(err) });
              });
    auto [got_tok, err_ptr] = p.get_future().get();
    assert_eq(got_tok, 11, "move-only callback ran for do_get throw");
    auto err = extract_txn_error(err_ptr);
    assert_true(err.has_value(), "do_get throw yields transaction_operation_failed");
    assert_eq(err->ec(), transactions::FAIL_OTHER, "do_get throw reports FAIL_OTHER");
  }

  // 2. Structured transaction_operation_failed(FAIL_EXPIRY) inside do_get() preserves EXPIRED.
  {
    active_mode->store(mode::throw_tof_expiry_in_get, std::memory_order_release);
    auto [tctx, actx] = fix.new_attempt();
    auto token = std::make_unique<int>(12);
    std::atomic<int> calls{ 0 };
    std::promise<std::pair<int, std::exception_ptr>> p;
    actx->get(id,
              [tok = std::move(token), &calls, &p](
                std::exception_ptr err, std::optional<transactions::transaction_get_result>) {
                calls.fetch_add(1, std::memory_order_relaxed);
                p.set_value({ *tok, std::move(err) });
              });
    auto [got_tok, err_ptr] = p.get_future().get();
    assert_eq(calls.load(), 1, "do_get expiry callback invoked once");
    assert_eq(got_tok, 12, "move-only callback ran for do_get expiry throw");
    auto err = extract_txn_error(err_ptr);
    assert_true(err.has_value(), "do_get expiry throw yields transaction_operation_failed");
    assert_eq(err->ec(), transactions::FAIL_EXPIRY, "do_get preserves FAIL_EXPIRY");
    assert_eq(err->to_raise(), transactions::EXPIRED, "do_get preserves EXPIRED");
  }

  // 3. Generic std::runtime_error inside insert() completes callback with FAIL_OTHER and drains.
  {
    active_mode->store(mode::throw_runtime_in_insert, std::memory_order_release);
    auto [tctx, actx] = fix.new_attempt();
    std::shared_ptr<transactions::async_attempt_context> async_ctx = actx;
    auto token = std::make_unique<int>(21);
    std::atomic<int> calls{ 0 };
    std::promise<std::pair<int, std::exception_ptr>> p;
    async_ctx->insert(
      id,
      couchbase::codec::encoded_value{ {}, couchbase::codec::codec_flags::json_common_flags },
      [tok = std::move(token), &calls, &p](std::exception_ptr err,
                                           std::optional<transactions::transaction_get_result>) {
        calls.fetch_add(1, std::memory_order_relaxed);
        p.set_value({ *tok, std::move(err) });
      });
    auto [got_tok, err_ptr] = p.get_future().get();
    assert_eq(calls.load(), 1, "insert throw invokes callback once");
    assert_eq(got_tok, 21, "move-only callback ran for insert std::exception");
    auto err = extract_txn_error(err_ptr);
    assert_true(err.has_value(), "insert runtime_error yields transaction_operation_failed");
    assert_eq(err->ec(), transactions::FAIL_OTHER, "insert runtime_error reports FAIL_OTHER");

    std::promise<std::exception_ptr> rb_done;
    async_ctx->rollback([&rb_done](std::exception_ptr err) {
      rb_done.set_value(std::move(err));
    });
    assert_false(static_cast<bool>(rb_done.get_future().get()),
                 "rollback drains cleanly after insert hook throw");
  }

  // 4. client_error(FAIL_EXPIRY) inside replace() completes callback with EXPIRED.
  {
    active_mode->store(mode::throw_client_expiry_in_replace, std::memory_order_release);
    auto [tctx, actx] = fix.new_attempt();
    std::shared_ptr<transactions::async_attempt_context> async_ctx = actx;
    auto token = std::make_unique<int>(22);
    std::promise<std::pair<int, std::exception_ptr>> p;
    async_ctx->replace(
      doc,
      couchbase::codec::encoded_value{ {}, couchbase::codec::codec_flags::json_common_flags },
      [tok = std::move(token), &p](std::exception_ptr err,
                                   std::optional<transactions::transaction_get_result>) {
        p.set_value({ *tok, std::move(err) });
      });
    auto [got_tok, err_ptr] = p.get_future().get();
    assert_eq(got_tok, 22, "move-only callback ran for replace client_error");
    auto err = extract_txn_error(err_ptr);
    assert_true(err.has_value(), "replace client_error yields transaction_operation_failed");
    assert_eq(err->ec(), transactions::FAIL_EXPIRY, "replace client_error preserves FAIL_EXPIRY");
    assert_eq(err->to_raise(), transactions::EXPIRED, "replace client_error marks EXPIRED");
  }

  // 5. Generic std::runtime_error inside replace() completes callback with FAIL_OTHER.
  {
    active_mode->store(mode::throw_runtime_in_replace, std::memory_order_release);
    auto [tctx, actx] = fix.new_attempt();
    std::shared_ptr<transactions::async_attempt_context> async_ctx = actx;
    auto token = std::make_unique<int>(33);
    std::promise<std::pair<int, std::exception_ptr>> p;
    async_ctx->replace(
      doc,
      couchbase::codec::encoded_value{ {}, couchbase::codec::codec_flags::json_common_flags },
      [tok = std::move(token), &p](std::exception_ptr err,
                                   std::optional<transactions::transaction_get_result>) {
        p.set_value({ *tok, std::move(err) });
      });
    auto [got_tok, err_ptr] = p.get_future().get();
    assert_eq(got_tok, 33, "move-only callback ran for replace std::exception");
    auto err = extract_txn_error(err_ptr);
    assert_true(err.has_value(), "replace runtime_error yields transaction_operation_failed");
    assert_eq(err->ec(), transactions::FAIL_OTHER, "replace runtime_error reports FAIL_OTHER");
  }

  // 6. Generic std::runtime_error inside remove() completes callback with FAIL_OTHER and drains.
  {
    active_mode->store(mode::throw_runtime_in_remove, std::memory_order_release);
    auto [tctx, actx] = fix.new_attempt();
    std::shared_ptr<transactions::async_attempt_context> async_ctx = actx;
    auto token = std::make_unique<int>(44);
    std::atomic<int> calls{ 0 };
    std::promise<std::pair<int, std::exception_ptr>> p;
    async_ctx->remove(doc, [tok = std::move(token), &calls, &p](std::exception_ptr err) {
      calls.fetch_add(1, std::memory_order_relaxed);
      p.set_value({ *tok, std::move(err) });
    });
    auto [got_tok, err_ptr] = p.get_future().get();
    assert_eq(calls.load(), 1, "remove throw invokes callback once");
    assert_eq(got_tok, 44, "move-only callback ran for remove std::exception");
    auto err = extract_txn_error(err_ptr);
    assert_true(err.has_value(), "remove runtime_error yields transaction_operation_failed");
    assert_eq(err->ec(), transactions::FAIL_OTHER, "remove runtime_error reports FAIL_OTHER");

    std::promise<std::exception_ptr> rb_done;
    async_ctx->rollback([&rb_done](std::exception_ptr err) {
      rb_done.set_value(std::move(err));
    });
    assert_false(static_cast<bool>(rb_done.get_future().get()),
                 "rollback drains cleanly after remove hook throw");
  }

  // 7. Generic std::runtime_error inside query_begin_work() completes callback with FAIL_OTHER,
  // drains op_list_, and rollback catches a throw from wrap_query()'s expiry check.
  {
    active_mode->store(mode::throw_runtime_in_begin_work, std::memory_order_release);
    auto [tctx, actx] = fix.new_attempt();
    std::shared_ptr<transactions::async_attempt_context> async_ctx = actx;
    auto token = std::make_unique<int>(55);
    std::atomic<int> calls{ 0 };
    std::promise<std::pair<int, std::exception_ptr>> p;
    async_ctx->query(
      "SELECT 1",
      {},
      std::nullopt,
      [tok = std::move(token), &calls, &p](
        std::exception_ptr err, std::optional<couchbase::core::operations::query_response>) {
        calls.fetch_add(1, std::memory_order_relaxed);
        p.set_value({ *tok, std::move(err) });
      });
    auto [got_tok, err_ptr] = p.get_future().get();
    assert_eq(calls.load(), 1, "begin_work throw invokes callback once");
    assert_eq(got_tok, 55, "move-only callback ran for begin_work std::exception");
    auto err = extract_txn_error(err_ptr);
    assert_true(err.has_value(), "begin_work runtime_error yields transaction_operation_failed");
    assert_eq(err->ec(), transactions::FAIL_OTHER, "begin_work runtime_error reports FAIL_OTHER");

    active_mode->store(mode::throw_runtime_in_wrap_query, std::memory_order_release);
    auto rb_token = std::make_unique<int>(66);
    std::atomic<int> rb_calls{ 0 };
    std::promise<std::pair<int, std::exception_ptr>> rb_done;
    async_ctx->rollback([tok = std::move(rb_token), &rb_calls, &rb_done](std::exception_ptr err) {
      rb_calls.fetch_add(1, std::memory_order_relaxed);
      rb_done.set_value({ *tok, std::move(err) });
    });
    auto [got_rb_tok, rb_err_ptr] = rb_done.get_future().get();
    assert_eq(rb_calls.load(), 1, "wrap_query throw invokes rollback callback once");
    assert_eq(got_rb_tok, 66, "move-only rollback callback ran after wrap_query throw");
    auto rb_err = extract_txn_error(rb_err_ptr);
    assert_true(rb_err.has_value(), "wrap_query runtime_error yields transaction_operation_failed");
    assert_eq(
      rb_err->ec(), transactions::FAIL_OTHER, "wrap_query runtime_error reports FAIL_OTHER");
    assert_eq(std::string(rb_err->what()),
              std::string("injected wrap_query runtime error"),
              "wrap_query runtime_error preserves thrown message");
  }
}

void
attempt_stays_alive_when_rejection_callback_drops_last_shared_ptr([[maybe_unused]] context& ctx)
{
  auto hooks = std::make_unique<transactions::attempt_context_testing_hooks>();
  hooks->has_expired_client_side = [](std::shared_ptr<transactions::attempt_context>,
                                      const std::string& stage,
                                      std::optional<const std::string>) -> bool {
    if (stage == transactions::STAGE_GET) {
      throw std::runtime_error("seed error synchronously");
    }
    return false;
  };

  fake_txn_fixture fix(std::move(hooks));
  const couchbase::core::document_id id{ "default", "_default", "_default", "lifetime-doc" };

  auto attempt = fix.new_attempt();
  auto& actx = attempt.second;
  // Seed errors_ synchronously so the next get() rejects inside begin_op().
  {
    std::promise<std::exception_ptr> p;
    actx->get(id,
              [&p](std::exception_ptr err, std::optional<transactions::transaction_get_result>) {
                p.set_value(std::move(err));
              });
    auto seed_err = extract_txn_error(p.get_future().get());
    assert_true(seed_err.has_value(), "seed get fails via hook");
  }

  const std::weak_ptr<transactions::attempt_context_impl> weak_actx = actx;
  bool alive_in_callback{ false };
  std::exception_ptr observed_err;
  // Reset the caller's last shared_ptr from inside the synchronous rejection callback;
  // complete_op_with_error_ptr() retains a strong reference until op_list_.decrement_ops()
  // finishes.
  auto* raw_actx = actx.get();
  raw_actx->get(id,
                [&actx, &weak_actx, &alive_in_callback, &observed_err](
                  std::exception_ptr err, std::optional<transactions::transaction_get_result>) {
                  actx.reset();
                  alive_in_callback = !weak_actx.expired();
                  observed_err = std::move(err);
                });

  assert_true(alive_in_callback, "attempt stays alive while rejection callback runs");
  assert_true(weak_actx.expired(), "attempt is destroyed once rejection completes");
  auto err = extract_txn_error(observed_err);
  assert_true(err.has_value(), "rejection callback received transaction_operation_failed");
  assert_eq(err->cause(),
            transactions::PREVIOUS_OPERATION_FAILED,
            "rejection reports PREVIOUS_OPERATION_FAILED");
}

void
attempt_stays_alive_when_void_rejection_callback_drops_last_shared_ptr(
  [[maybe_unused]] context& ctx)
{
  auto hooks = std::make_unique<transactions::attempt_context_testing_hooks>();
  hooks->has_expired_client_side = [](std::shared_ptr<transactions::attempt_context>,
                                      const std::string& stage,
                                      std::optional<const std::string>) -> bool {
    if (stage == transactions::STAGE_GET) {
      throw std::runtime_error("seed error synchronously");
    }
    return false;
  };

  fake_txn_fixture fix(std::move(hooks));
  const couchbase::core::document_id id{ "default", "_default", "_default", "void-lifetime-doc" };
  const transactions::transaction_get_result doc{
    id, couchbase::codec::encoded_value{ {}, couchbase::codec::codec_flags::json_common_flags },
    42, {},
    {},
  };

  auto attempt = fix.new_attempt();
  auto& actx = attempt.second;
  {
    std::promise<std::exception_ptr> p;
    actx->get(id,
              [&p](std::exception_ptr err, std::optional<transactions::transaction_get_result>) {
                p.set_value(std::move(err));
              });
    assert_true(extract_txn_error(p.get_future().get()).has_value(), "seed get fails via hook");
  }

  const std::weak_ptr<transactions::attempt_context_impl> weak_actx = actx;
  bool alive_in_callback{ false };
  std::exception_ptr observed_err;
  // Reset the caller's last shared_ptr from inside the synchronous VoidCallback rejection path.
  auto* raw_actx = actx.get();
  raw_actx->remove(doc,
                   [&actx, &weak_actx, &alive_in_callback, &observed_err](std::exception_ptr err) {
                     actx.reset();
                     alive_in_callback = !weak_actx.expired();
                     observed_err = std::move(err);
                   });

  assert_true(alive_in_callback, "attempt stays alive while void rejection callback runs");
  assert_true(weak_actx.expired(), "attempt is destroyed once void rejection completes");
  auto err = extract_txn_error(observed_err);
  assert_true(err.has_value(), "void rejection callback received transaction_operation_failed");
  assert_eq(err->cause(),
            transactions::PREVIOUS_OPERATION_FAILED,
            "void rejection reports PREVIOUS_OPERATION_FAILED");
}

void
query_after_successful_kv_op_is_not_blocked_by_its_in_flight_slot([[maybe_unused]] context& ctx)
{
  fake_txn_fixture fix;
  auto [tctx, actx] = fix.new_attempt();
  const couchbase::core::document_id id{ "default", "_default", "_default", "in-flight-doc" };
  {
    std::promise<std::exception_ptr> p;
    actx->get_optional(
      id, [&p](std::exception_ptr err, std::optional<transactions::transaction_get_result>) {
        p.set_value(std::move(err));
      });
    assert_false(static_cast<bool>(p.get_future().get()), "get_optional succeeds");
  }

  // op_completed_with_callback() releases the KV op's in_flight_ slot so set_query_mode() grants
  // the following query immediately.
  auto p = std::make_shared<std::promise<std::exception_ptr>>();
  actx->query(
    "SELECT 1",
    {},
    std::nullopt,
    [p](std::exception_ptr err, std::optional<couchbase::core::operations::query_response>) {
      p->set_value(std::move(err));
    });
  auto future = p->get_future();
  assert_true(future.wait_for(std::chrono::seconds(2)) == std::future_status::ready,
              "query is granted once the earlier get_optional has completed");
  auto err = extract_txn_error(future.get());
  assert_true(err.has_value(), "query without query service reports error");
}

void
query_without_service_completes_move_only_callback([[maybe_unused]] context& ctx)
{
  fake_txn_fixture fix;
  auto [tctx, actx] = fix.new_attempt();
  std::shared_ptr<transactions::async_attempt_context> async_ctx = actx;

  auto token = std::make_unique<int>(77);
  std::promise<std::pair<int, std::exception_ptr>> p;
  async_ctx->query(
    "SELECT 1",
    {},
    std::nullopt,
    [tok = std::move(token), &p](std::exception_ptr err,
                                 std::optional<couchbase::core::operations::query_response>) {
      p.set_value({ *tok, std::move(err) });
    });
  auto [got_tok, err_ptr] = p.get_future().get();
  assert_eq(got_tok, 77, "move-only query callback ran");
  auto err = extract_txn_error(err_ptr);
  assert_true(err.has_value(), "query without query service yields transaction_operation_failed");
  assert_eq(err->cause(),
            transactions::SERVICE_NOT_AVAILABLE_EXCEPTION,
            "query reports SERVICE_NOT_AVAILABLE_EXCEPTION");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(error_list_merge_error_returns_nullopt_when_empty) },
      { CASE(error_list_merge_error_preserves_precedence_and_cause_without_throwing) },
      { CASE(error_list_merge_error_keeps_no_rollback_when_listed_first) },
      { CASE(move_only_handlers_accepted_by_all_core_async_operations) },
      { CASE(begin_op_rejects_after_error_and_maps_terminal_states) },
      { CASE(throwing_expiry_hooks_complete_callback_with_error) },
      { CASE(attempt_stays_alive_when_rejection_callback_drops_last_shared_ptr) },
      { CASE(attempt_stays_alive_when_void_rejection_callback_drops_last_shared_ptr) },
      { CASE(query_after_successful_kv_op_is_not_blocked_by_its_in_flight_slot) },
      { CASE(query_without_service_completes_move_only_callback) },
    },
  };
}

} // namespace couchbase::test
