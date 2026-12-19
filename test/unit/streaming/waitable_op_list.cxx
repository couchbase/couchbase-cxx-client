/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *     Copyright 2021 Couchbase, Inc.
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

#include "framework/test_registry.hxx"

#include "core/transactions/waitable_op_list.hxx"

#include <asio/io_context.hpp>

#include <atomic>
#include <chrono>
#include <future>
#include <list>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace couchbase::test
{
namespace
{
namespace transactions = couchbase::core::transactions;

const std::string node_address{ "someipaddress" };

auto
read_mode_now(transactions::waitable_op_list& op_list) -> transactions::attempt_mode
{
  transactions::attempt_mode observed{};
  bool delivered{ false };
  op_list.get_mode([&observed, &delivered](transactions::attempt_mode mode) {
    observed = std::move(mode);
    delivered = true;
  });
  assert_true(delivered, "get_mode delivers immediately when mode is resolved");
  return observed;
}

void
defaults_to_kv_mode([[maybe_unused]] context& ctx)
{
  transactions::waitable_op_list op_list;
  auto mode = read_mode_now(op_list);
  assert_true(mode.query_node.empty(), "no query node is chosen before query mode is entered");
  assert_eq(mode.mode, transactions::attempt_mode::modes::KV, "the initial mode");
}

void
set_query_mode_enters_query_mode_and_runs_begin_work([[maybe_unused]] context& ctx)
{
  transactions::waitable_op_list op_list;
  std::atomic<bool> begin_work_called{ false };
  std::atomic<bool> do_work_called{ false };
  op_list.increment_ops();
  op_list.set_query_mode([&op_list, &begin_work_called, &do_work_called](bool needs_begin_work) {
    if (needs_begin_work) {
      op_list.set_query_node(node_address);
      begin_work_called = true;
    } else {
      do_work_called = true;
    }
  });

  auto mode = read_mode_now(op_list);
  assert_eq(mode.query_node, node_address, "the node the begin-work callback selected");
  assert_eq(mode.mode, transactions::attempt_mode::modes::QUERY, "the mode after the transition");
  assert_true(begin_work_called.load(), "the first caller runs the begin-work path");
  assert_false(do_work_called.load(), "the first caller does not run the do-work path");
}

void
set_query_mode_waits_on_in_flight_ops([[maybe_unused]] context& ctx)
{
  transactions::waitable_op_list op_list;
  op_list.increment_ops();
  op_list.increment_ops();
  bool begin_work_called{ false };
  bool do_work_called{ false };

  op_list.set_query_mode([&op_list, &begin_work_called, &do_work_called](bool needs_begin_work) {
    if (needs_begin_work) {
      op_list.set_query_node(node_address);
      begin_work_called = true;
    } else {
      do_work_called = true;
    }
  });

  assert_false(begin_work_called, "begin_work waits while a second op is in flight");
  assert_false(do_work_called, "do_work does not run while a second op is in flight");

  op_list.decrement_in_flight();

  assert_true(begin_work_called, "draining the second op triggers begin_work");
  assert_false(do_work_called, "the first caller does not run the do-work path");
  auto mode = read_mode_now(op_list);
  assert_eq(mode.mode, transactions::attempt_mode::modes::QUERY, "the mode after the transition");
}

void
only_the_first_concurrent_caller_runs_begin_work([[maybe_unused]] context& ctx)
{
  constexpr int num_futures{ 10 };
  transactions::waitable_op_list op_list;
  std::atomic<int> do_work_calls{ 0 };
  std::atomic<int> begin_work_calls{ 0 };
  auto call_set_query_mode = [&op_list, &begin_work_calls, &do_work_calls]() {
    op_list.increment_ops();
    op_list.set_query_mode([&op_list, &begin_work_calls, &do_work_calls](bool needs_begin_work) {
      if (needs_begin_work) {
        begin_work_calls++;
        op_list.set_query_node(node_address);
      } else {
        do_work_calls++;
      }
      op_list.decrement_in_flight();
      op_list.decrement_ops();
    });
  };

  std::list<std::future<void>> futures;
  for (int i = 0; i < num_futures; i++) {
    futures.emplace_back(std::async(std::launch::async, call_set_query_mode));
  }
  for (auto& f : futures) {
    f.get();
  }
  assert_eq(do_work_calls.load(), num_futures - 1, "every caller but one runs the do-work path");
  assert_eq(begin_work_calls.load(), 1, "exactly one caller runs the begin-work path");
}

void
get_mode_waits_for_the_query_node([[maybe_unused]] context& ctx)
{
  transactions::waitable_op_list op_list;
  bool begin_work_called{ false };
  bool do_work_called{ false };
  op_list.increment_ops();
  op_list.set_query_mode([&begin_work_called, &do_work_called](bool needs_begin_work) {
    if (needs_begin_work) {
      begin_work_called = true;
    } else {
      do_work_called = true;
    }
  });
  bool delivered{ false };
  transactions::attempt_mode observed{};
  op_list.get_mode([&delivered, &observed](transactions::attempt_mode mode) {
    delivered = true;
    observed = std::move(mode);
  });
  assert_false(delivered, "get_mode queues until the query node is published");
  op_list.set_query_node(node_address);
  assert_true(delivered, "publishing the query node delivers the queued get_mode callback");
  assert_eq(observed.query_node, node_address, "the queued reader sees the published node");
  assert_eq(observed.mode, transactions::attempt_mode::modes::QUERY, "the mode after transition");
  auto mode = read_mode_now(op_list);
  assert_eq(mode.query_node, node_address, "the published node");
  assert_eq(mode.mode, transactions::attempt_mode::modes::QUERY, "the mode after the transition");
}

void
reset_query_mode_returns_to_kv_mode([[maybe_unused]] context& ctx)
{
  transactions::waitable_op_list op_list;
  op_list.increment_ops();
  op_list.set_query_mode([&op_list](bool needs_begin_work) {
    if (needs_begin_work) {
      op_list.set_query_node(node_address);
    }
  });
  assert_true(op_list.query_mode_entered(), "query mode is entered");

  op_list.reset_query_mode();
  assert_false(op_list.query_mode_entered(), "resetting returns the list to KV mode");
}

void
reset_query_mode_is_synchronized_against_readers([[maybe_unused]] context& ctx)
{
  // Regression guard for the unsynchronized write in reset_query_mode(): it must hold mutex_ while
  // mutating mode_ and notifying, otherwise it races the locked readers get_mode()/
  // query_mode_entered(). The data race is surfaced by ThreadSanitizer; this test drives both sides
  // concurrently so a TSan build can observe it, and asserts the functional outcome (mode reset to
  // KV) on any build.
  for (int i = 0; i < 100; ++i) {
    transactions::waitable_op_list op_list;
    op_list.increment_ops();
    op_list.set_query_mode([&op_list](bool needs_begin_work) {
      if (needs_begin_work) {
        op_list.set_query_node(node_address);
      }
    });

    std::thread reader([&op_list]() {
      for (int j = 0; j < 100; ++j) {
        (void)op_list.query_mode_entered();
      }
    });
    op_list.reset_query_mode();
    reader.join();

    assert_false(op_list.query_mode_entered(), "resetting returns the list to KV mode");
  }
}

void
query_mode_entered_reflects_the_current_mode([[maybe_unused]] context& ctx)
{
  transactions::waitable_op_list op_list;
  assert_false(op_list.query_mode_entered(), "query mode is not entered before the transition");

  op_list.increment_ops();
  op_list.set_query_mode([&op_list](bool needs_begin_work) {
    if (needs_begin_work) {
      op_list.set_query_node(node_address);
    }
  });
  assert_true(op_list.query_mode_entered(), "query mode is entered after the transition");
}

void
query_mode_entered_stays_false_until_in_flight_ops_drain([[maybe_unused]] context& ctx)
{
  // The register-then-check invariant: a counted (in-flight) KV op observes KV mode while a
  // concurrent set_query_mode() is queued waiting for in-flight ops to drain. Query mode becomes
  // observable only once that drain completes, so a KV op that sees KV mode is part of BEGIN WORK.
  transactions::waitable_op_list op_list;
  op_list.increment_ops(); // the op that calls set_query_mode
  op_list.increment_ops(); // a second in-flight op that must drain before query mode is entered

  bool begin_work_called{ false };
  op_list.set_query_mode([&op_list, &begin_work_called](bool needs_begin_work) {
    if (needs_begin_work) {
      op_list.set_query_node(node_address);
      begin_work_called = true;
    }
  });

  assert_false(begin_work_called, "begin_work waits while a second op is in flight");
  assert_false(op_list.query_mode_entered(), "the mode is still KV while the drain is pending");

  op_list.decrement_in_flight();
  assert_true(begin_work_called, "draining the second op invokes begin_work");
  assert_true(op_list.query_mode_entered(), "the completed drain makes query mode observable");
}

void
operations_after_commit_or_rollback_are_rejected_with_a_conflict([[maybe_unused]] context& ctx)
{
  transactions::waitable_op_list op_list;
  bool drained{ false };
  op_list.wait_and_block_ops([&drained]() {
    drained = true;
  });
  assert_true(drained, "idle wait_and_block_ops invokes callback immediately");

  assert_false(op_list.try_increment_ops(),
               "try_increment_ops returns false after commit/rollback without throwing");
  assert_throws<transactions::async_operation_conflict>(
    [&op_list]() {
      op_list.increment_ops();
    },
    "an operation started after commit/rollback is rejected");
}

void
try_increment_ops_counts_and_drains_cleanly([[maybe_unused]] context& ctx)
{
  transactions::waitable_op_list op_list;
  assert_true(op_list.try_increment_ops(), "try_increment_ops succeeds while ops are allowed");

  bool drained{ false };
  op_list.wait_and_block_ops([&drained]() {
    drained = true;
  });
  assert_false(drained, "drain waits while op counted by try_increment_ops is active");

  op_list.decrement_in_flight();
  op_list.decrement_ops();
  assert_true(drained, "drain completes once counted op finishes");
  assert_false(op_list.try_increment_ops(), "try_increment_ops rejects ops after drain");
}

void
wait_and_block_ops_async_drains_and_allows_chained_ops([[maybe_unused]] context& ctx)
{
  transactions::waitable_op_list op_list;
  op_list.increment_ops(); // op 1

  bool drained{ false };
  op_list.wait_and_block_ops([&drained]() {
    drained = true;
  });
  assert_false(drained, "drain callback waits while op 1 is active");

  // Chained op started from op 1's callback before op 1 decrements count_.
  op_list.increment_ops(); // op 2
  op_list.decrement_in_flight();
  op_list.decrement_ops(); // op 1 finishes
  assert_false(drained, "drain callback waits while chained op 2 is active");

  op_list.decrement_in_flight();
  op_list.decrement_ops(); // op 2 finishes
  assert_true(drained, "drain callback runs once count_ reaches zero");

  assert_throws<transactions::async_operation_conflict>(
    [&op_list]() {
      op_list.increment_ops();
    },
    "operations started after async drain completes are rejected");
}

void
wait_and_block_ops_async_blocks_immediately_when_idle([[maybe_unused]] context& ctx)
{
  transactions::waitable_op_list op_list;
  bool drained{ false };
  op_list.wait_and_block_ops([&drained]() {
    drained = true;
  });
  assert_true(drained, "drain callback runs immediately when count_ is zero");
  assert_throws<transactions::async_operation_conflict>(
    [&op_list]() {
      op_list.increment_ops();
    },
    "new ops are rejected once idle drain runs");
}

void
three_consecutive_set_query_mode_calls_serialize_on_one_thread([[maybe_unused]] context& ctx)
{
  transactions::waitable_op_list op_list;
  std::vector<std::string> order;

  op_list.increment_ops();
  op_list.set_query_mode([&order](bool needs_begin_work) {
    order.emplace_back(needs_begin_work ? "q1:begin_work" : "q1:do_query");
  });

  op_list.increment_ops();
  op_list.set_query_mode([&order](bool needs_begin_work) {
    order.emplace_back(needs_begin_work ? "q2:begin_work" : "q2:do_query");
  });

  op_list.increment_ops();
  op_list.set_query_mode([&order](bool needs_begin_work) {
    order.emplace_back(needs_begin_work ? "q3:begin_work" : "q3:do_query");
  });

  assert_eq(order.size(), std::size_t{ 1 }, "only q1 begins work immediately");
  assert_eq(order[0], std::string{ "q1:begin_work" }, "first caller runs begin_work");

  op_list.set_query_node(node_address);
  assert_eq(order.size(), std::size_t{ 1 }, "q2 still waits while q1 is in flight");

  op_list.decrement_in_flight();
  op_list.decrement_ops();
  assert_eq(order.size(), std::size_t{ 2 }, "q2 runs after q1 completes");
  assert_eq(order[1], std::string{ "q2:do_query" }, "q2 runs do_query");

  op_list.decrement_in_flight();
  op_list.decrement_ops();
  assert_eq(order.size(), std::size_t{ 3 }, "q3 runs after q2 completes");
  assert_eq(order[2], std::string{ "q3:do_query" }, "q3 runs do_query");

  op_list.decrement_in_flight();
  op_list.decrement_ops();
}

void
get_mode_async_waits_for_query_node_on_one_thread([[maybe_unused]] context& ctx)
{
  transactions::waitable_op_list op_list;
  op_list.increment_ops();
  op_list.set_query_mode([](bool) {
  });

  bool delivered{ false };
  transactions::attempt_mode observed{};
  op_list.get_mode([&delivered, &observed](transactions::attempt_mode mode) {
    delivered = true;
    observed = std::move(mode);
  });
  assert_false(delivered, "get_mode(cb) queues while query_node is empty");

  op_list.set_query_node(node_address);
  assert_true(delivered, "set_query_node delivers the resolved mode");
  assert_eq(observed.mode, transactions::attempt_mode::modes::QUERY, "observed mode is QUERY");
  assert_eq(observed.query_node, node_address, "observed query_node matches published node");
}

void
reset_query_mode_wakes_get_mode_with_kv_and_runs_begin_work_not_do_query(
  [[maybe_unused]] context& ctx)
{
  transactions::waitable_op_list op_list;
  op_list.increment_ops(); // q1
  op_list.set_query_mode([](bool) {
  });

  // KV op calls get_mode while q1's BEGIN WORK is in flight.
  op_list.increment_ops(); // kv op
  bool kv_mode_delivered{ false };
  transactions::attempt_mode kv_observed{};
  op_list.get_mode([&kv_mode_delivered, &kv_observed](transactions::attempt_mode mode) {
    kv_mode_delivered = true;
    kv_observed = std::move(mode);
  });
  assert_false(kv_mode_delivered, "kv op waits while BEGIN WORK is pending");

  // q2 queues behind q1.
  op_list.increment_ops(); // q2
  bool q2_begin_work{ false };
  bool q2_do_query{ false };
  op_list.set_query_mode([&op_list, &q2_begin_work, &q2_do_query](bool needs_begin_work) {
    if (needs_begin_work) {
      assert_true(op_list.query_mode_entered(), "mode is QUERY when q2 begins work");
      q2_begin_work = true;
    } else {
      q2_do_query = true;
    }
  });

  // q1's BEGIN WORK fails and resets mode to KV.
  op_list.reset_query_mode();
  assert_true(kv_mode_delivered, "reset_query_mode wakes queued get_mode waiters");
  assert_eq(kv_observed.mode, transactions::attempt_mode::modes::KV, "get_mode observes KV mode");
  assert_true(kv_observed.query_node.empty(), "query_node is empty on KV reset");
  assert_false(q2_do_query, "reset_query_mode never runs do_query while mode is KV");
  assert_false(q2_begin_work, "q2 waits until q1 and kv op finish");

  // q1 completes, then kv op completes.
  op_list.decrement_in_flight();
  op_list.decrement_ops();
  assert_false(q2_begin_work, "q2 still waits while kv op is in flight");

  op_list.decrement_in_flight();
  op_list.decrement_ops();
  assert_true(q2_begin_work, "q2 runs begin_work once in_flight reaches zero");
  assert_false(q2_do_query, "q2 never runs do_query after KV reset");
}

void
reentrant_op_list_calls_inside_callbacks_do_not_deadlock([[maybe_unused]] context& ctx)
{
  transactions::waitable_op_list op_list;
  op_list.increment_ops();

  bool nested_mode_checked{ false };
  bool nested_drain_checked{ false };

  op_list.set_query_mode([&op_list, &nested_mode_checked](bool needs_begin_work) {
    if (needs_begin_work) {
      op_list.set_query_node(node_address);
      op_list.get_mode([&op_list, &nested_mode_checked](transactions::attempt_mode mode) {
        assert_true(mode.is_query(), "nested get_mode sees QUERY mode");
        assert_true(op_list.query_mode_entered(), "query_mode_entered is callable re-entrantly");
        nested_mode_checked = true;
      });
    }
  });
  assert_true(nested_mode_checked,
              "re-entrant get_mode inside set_query_mode runs without deadlock");

  op_list.wait_and_block_ops([&op_list, &nested_drain_checked]() {
    op_list.wait_and_block_ops([&nested_drain_checked]() {
      nested_drain_checked = true;
    });
  });

  op_list.decrement_in_flight();
  op_list.decrement_ops();
  assert_true(nested_drain_checked, "re-entrant wait_and_block_ops inside drain callback succeeds");
}

void
executor_posts_queued_waiters_without_reentering_caller_lock([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  transactions::waitable_op_list op_list(io.get_executor());
  std::mutex hook_mutex;
  int queries_ran{ 0 };

  // First query enters query mode and sets the query node.
  op_list.increment_ops();
  op_list.set_query_mode([&op_list](bool needs_begin_work) {
    if (needs_begin_work) {
      op_list.set_query_node(node_address);
    }
  });

  // Queue two follow-up queries whose hooks share a non-recursive mutex.
  auto queue_query = [&]() {
    op_list.increment_ops();
    op_list.set_query_mode([&](bool needs_begin_work) {
      assert_false(needs_begin_work, "follow-up query must not run begin_work");
      const std::scoped_lock lock(hook_mutex);
      ++queries_ran;
      op_list.decrement_in_flight();
      op_list.decrement_ops();
    });
  };
  queue_query();
  queue_query();

  op_list.decrement_in_flight();
  op_list.decrement_ops();
  assert_eq(queries_ran, 0, "queued queries are posted onto the executor rather than run inline");

  io.run();
  assert_eq(queries_ran, 2, "both queued queries complete sequentially without re-entering lock");
}

void
set_query_mode_posts_previously_queued_waiter_instead_of_running_inline(
  [[maybe_unused]] context& ctx)
{
  asio::io_context io;
  transactions::waitable_op_list op_list(io.get_executor());
  std::mutex shared_mutex;
  bool caller_lock_held{ false };
  int q1_begin_work_calls{ 0 };
  int q2_do_query_calls{ 0 };

  op_list.increment_ops();
  op_list.increment_ops();

  // q1 queues while q2 is still in flight (in_flight_ drops 2 -> 1).
  op_list.set_query_mode([&](bool needs_begin_work) {
    assert_true(needs_begin_work, "q1 must run begin_work, not do_query");
    assert_false(caller_lock_held, "q1 must not run inline while q2 holds caller lock");
    const std::scoped_lock lock(shared_mutex);
    ++q1_begin_work_calls;
    op_list.set_query_node(node_address);
    op_list.decrement_in_flight();
    op_list.decrement_ops();
  });
  assert_eq(q1_begin_work_calls, 0, "q1 waits while q2 is in flight");

  // q2 releases the last in-flight slot while holding shared_mutex; q1 must be posted onto the
  // executor rather than invoked inline on q2's stack.
  {
    const std::scoped_lock lock(shared_mutex);
    caller_lock_held = true;
    op_list.set_query_mode([&](bool needs_begin_work) {
      assert_false(needs_begin_work, "q2 must not run begin_work");
      const std::scoped_lock inner_lock(shared_mutex);
      ++q2_do_query_calls;
      op_list.decrement_in_flight();
      op_list.decrement_ops();
    });
    assert_eq(q1_begin_work_calls, 0, "q1 stays queued until q2 returns and the executor runs");
    caller_lock_held = false;
  }

  io.run();
  assert_eq(q1_begin_work_calls, 1, "q1 runs begin_work once on the executor");
  assert_eq(q2_do_query_calls, 1, "q2 runs do_query once after q1 publishes the query node");
}

void
set_query_mode_accepts_move_only_handler([[maybe_unused]] context& ctx)
{
  transactions::waitable_op_list op_list;
  op_list.increment_ops();
  op_list.increment_ops();

  int observed_token{ 0 };
  bool observed_begin_work{ false };
  auto token = std::make_unique<int>(42);
  op_list.set_query_mode(
    [tok = std::move(token), &observed_token, &observed_begin_work](bool needs_begin_work) {
      observed_token = *tok;
      observed_begin_work = needs_begin_work;
    });

  op_list.decrement_in_flight();
  assert_eq(observed_token, 42, "move-only handler runs after drain");
  assert_true(observed_begin_work, "first queued waiter receives needs_begin_work=true");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(defaults_to_kv_mode) },
      { CASE(set_query_mode_enters_query_mode_and_runs_begin_work) },
      { CASE(set_query_mode_waits_on_in_flight_ops) },
      { CASE(only_the_first_concurrent_caller_runs_begin_work) },
      { CASE(get_mode_waits_for_the_query_node) },
      { CASE(reset_query_mode_returns_to_kv_mode) },
      { CASE(reset_query_mode_is_synchronized_against_readers) },
      { CASE(query_mode_entered_reflects_the_current_mode) },
      { CASE(query_mode_entered_stays_false_until_in_flight_ops_drain) },
      { CASE(operations_after_commit_or_rollback_are_rejected_with_a_conflict) },
      { CASE(try_increment_ops_counts_and_drains_cleanly) },
      { CASE(wait_and_block_ops_async_drains_and_allows_chained_ops) },
      { CASE(wait_and_block_ops_async_blocks_immediately_when_idle) },
      { CASE(three_consecutive_set_query_mode_calls_serialize_on_one_thread) },
      { CASE(get_mode_async_waits_for_query_node_on_one_thread) },
      { CASE(reset_query_mode_wakes_get_mode_with_kv_and_runs_begin_work_not_do_query) },
      { CASE(reentrant_op_list_calls_inside_callbacks_do_not_deadlock) },
      { CASE(executor_posts_queued_waiters_without_reentering_caller_lock) },
      { CASE(set_query_mode_posts_previously_queued_waiter_instead_of_running_inline) },
      { CASE(set_query_mode_accepts_move_only_handler) },
    },
  };
}

} // namespace couchbase::test
