/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2021-Present Couchbase, Inc.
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

#include "core/transactions/staged_mutation.hxx"

#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/steady_timer.hpp>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <deque>
#include <exception>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using couchbase::core::transactions::staged_mutation;
using couchbase::core::transactions::staged_mutation_type;

auto
make_staged_mutation(staged_mutation_type type, std::string operation_id) -> staged_mutation
{
  return staged_mutation{
    type,
    couchbase::core::document_id{ "b", "s", "c", "key" },
    /*cas=*/couchbase::cas{},
    /*staged_content=*/std::optional<couchbase::codec::binary>{},
    /*staged_flags=*/0U,
    /*current_user_flags=*/0U,
    /*doc_metadata=*/std::nullopt,
    std::move(operation_id),
  };
}

// Checked at compile time, so this case asserts nothing at runtime. Returning std::string by value
// would leave every caller copying the label, and the ATR write in attempt_context_impl takes it
// by view.
void
type_as_string_returns_a_string_view([[maybe_unused]] context& ctx)
{
  static_assert(
    std::is_same_v<decltype(std::declval<staged_mutation>().type_as_string()), std::string_view>,
    "type_as_string must return std::string_view");
}

// The three labels below are the value of the ATR entry's "type" field, so a changed spelling is a
// wire-format change a server-side cleanup would no longer recognise.
void
an_insert_is_labelled_insert([[maybe_unused]] context& ctx)
{
  const auto sm = make_staged_mutation(staged_mutation_type::INSERT, "op1");

  assert_eq(sm.type_as_string(), "INSERT", "the ATR label for a staged insert");
}

void
a_replace_is_labelled_replace([[maybe_unused]] context& ctx)
{
  const auto sm = make_staged_mutation(staged_mutation_type::REPLACE, "op2");

  assert_eq(sm.type_as_string(), "REPLACE", "the ATR label for a staged replace");
}

void
a_remove_is_labelled_remove([[maybe_unused]] context& ctx)
{
  const auto sm = make_staged_mutation(staged_mutation_type::REMOVE, "op3");

  assert_eq(sm.type_as_string(), "REMOVE", "the ATR label for a staged remove");
}

void
bounded_batch_empty_completes_inline([[maybe_unused]] context& ctx)
{
  asio::io_context io{ 1 };
  bool called{ false };
  std::exception_ptr observed{};

  couchbase::core::transactions::detail::run_bounded_async_batch(
    io,
    0,
    2,
    std::chrono::seconds{ 5 },
    [](std::size_t, auto) {
      throw std::runtime_error("must not launch for empty batch");
    },
    []() {
      return std::make_exception_ptr(std::runtime_error("timeout"));
    },
    [&called, &observed](std::exception_ptr err) {
      called = true;
      observed = std::move(err);
    });

  assert_true(called, "empty batch invokes callback inline");
  assert_false(static_cast<bool>(observed), "empty batch succeeds with no error");
}

void
bounded_batch_respects_max_parallelism_on_single_io_thread([[maybe_unused]] context& ctx)
{
  asio::io_context io{ 1 };
  std::size_t in_flight{ 0 };
  std::size_t peak_in_flight{ 0 };
  std::size_t launched{ 0 };
  std::deque<couchbase::core::utils::movable_function<void(std::exception_ptr)>> pending;
  bool probe_ran{ false };
  bool done{ false };
  std::exception_ptr observed{};

  couchbase::core::transactions::detail::run_bounded_async_batch(
    io,
    5,
    2,
    std::chrono::seconds{ 5 },
    [&](std::size_t, auto complete) {
      launched++;
      in_flight++;
      peak_in_flight = std::max(peak_in_flight, in_flight);
      pending.emplace_back(std::move(complete));
    },
    []() {
      return std::make_exception_ptr(std::runtime_error("timeout"));
    },
    [&](std::exception_ptr err) {
      done = true;
      observed = std::move(err);
    });

  assert_eq(launched, std::size_t{ 2 }, "only max_parallelism items launch initially");
  assert_eq(peak_in_flight, std::size_t{ 2 }, "peak concurrency is capped at max_parallelism");
  assert_false(done, "batch waits for in-flight items");

  asio::post(io, [&probe_ran]() {
    probe_ran = true;
  });
  io.poll();
  assert_true(probe_ran, "single-threaded io_context stays unblocked while batch is in flight");

  while (!pending.empty()) {
    auto cb = std::move(pending.front());
    pending.pop_front();
    in_flight--;
    cb({});
  }

  assert_eq(launched, std::size_t{ 5 }, "all 5 items eventually launch");
  assert_eq(peak_in_flight, std::size_t{ 2 }, "peak concurrency never exceeds max_parallelism");
  assert_true(done, "batch invokes completion callback once all items finish");
  assert_false(static_cast<bool>(observed), "successful batch delivers empty exception_ptr");
}

void
bounded_batch_first_error_aborts_unlaunched_and_waits_for_in_flight([[maybe_unused]] context& ctx)
{
  asio::io_context io{ 1 };
  std::size_t launched{ 0 };
  std::deque<couchbase::core::utils::movable_function<void(std::exception_ptr)>> pending;
  int callback_count{ 0 };
  std::string observed_msg;

  couchbase::core::transactions::detail::run_bounded_async_batch(
    io,
    5,
    2,
    std::chrono::seconds{ 5 },
    [&](std::size_t, auto complete) {
      launched++;
      pending.emplace_back(std::move(complete));
    },
    []() {
      return std::make_exception_ptr(std::runtime_error("timeout"));
    },
    [&](std::exception_ptr err) {
      callback_count++;
      try {
        if (err) {
          std::rethrow_exception(err);
        }
      } catch (const std::exception& e) {
        observed_msg = e.what();
      }
    });

  assert_eq(launched, std::size_t{ 2 }, "initial window launches 2 items");

  auto first = std::move(pending.front());
  pending.pop_front();
  first(std::make_exception_ptr(std::runtime_error("first failure")));

  assert_eq(launched, std::size_t{ 2 }, "failure prevents unlaunched items from starting");
  assert_eq(callback_count, 0, "callback waits until remaining in-flight item settles");

  auto second = std::move(pending.front());
  pending.pop_front();
  second(std::make_exception_ptr(std::runtime_error("second failure")));

  assert_eq(callback_count, 1, "callback runs exactly once after all in-flight items settle");
  assert_eq(observed_msg, std::string{ "first failure" }, "first error is preserved");
}

void
bounded_batch_timeout_aborts_unlaunched_and_waits_for_in_flight([[maybe_unused]] context& ctx)
{
  asio::io_context io{ 1 };
  std::size_t launched{ 0 };
  std::deque<couchbase::core::utils::movable_function<void(std::exception_ptr)>> pending;
  int callback_count{ 0 };
  std::string observed_msg;

  couchbase::core::transactions::detail::run_bounded_async_batch(
    io,
    4,
    2,
    std::chrono::milliseconds{ 20 },
    [&](std::size_t, auto complete) {
      launched++;
      pending.emplace_back(std::move(complete));
    },
    []() {
      return std::make_exception_ptr(std::runtime_error("commit aborted"));
    },
    [&](std::exception_ptr err) {
      callback_count++;
      try {
        if (err) {
          std::rethrow_exception(err);
        }
      } catch (const std::exception& e) {
        observed_msg = e.what();
      }
    });

  assert_eq(launched, std::size_t{ 2 }, "initial window launches 2 items");

  // Run io_context until the 20 ms slot-wait timer expires.
  io.run();
  assert_eq(launched, std::size_t{ 2 }, "timeout prevents remaining items from launching");
  assert_eq(callback_count, 0, "callback still waits for in-flight items to settle");

  while (!pending.empty()) {
    auto cb = std::move(pending.front());
    pending.pop_front();
    cb({});
  }

  assert_eq(callback_count, 1, "callback fires once after in-flight items settle");
  assert_eq(observed_msg, std::string{ "commit aborted" }, "timeout error is delivered");
}

void
bounded_batch_launches_initial_window_even_when_remaining_is_non_positive(
  [[maybe_unused]] context& ctx)
{
  asio::io_context io{ 1 };
  std::size_t launched{ 0 };
  std::deque<couchbase::core::utils::movable_function<void(std::exception_ptr)>> pending;
  bool done{ false };
  std::exception_ptr observed{};

  couchbase::core::transactions::detail::run_bounded_async_batch(
    io,
    2,
    2,
    std::chrono::milliseconds{ -50 },
    [&](std::size_t, auto complete) {
      launched++;
      pending.emplace_back(std::move(complete));
    },
    []() {
      return std::make_exception_ptr(std::runtime_error("rollback aborted"));
    },
    [&](std::exception_ptr err) {
      done = true;
      observed = std::move(err);
    });

  assert_eq(
    launched, std::size_t{ 2 }, "all items <= max_parallelism launch even when remaining <= 0");
  io.poll();
  while (!pending.empty()) {
    auto cb = std::move(pending.front());
    pending.pop_front();
    cb({});
  }
  assert_true(done, "batch completes after items finish");
  assert_false(static_cast<bool>(observed), "no timeout abort occurs when no items are queued");
}

void
bounded_batch_handles_synchronous_completion_without_recursion([[maybe_unused]] context& ctx)
{
  asio::io_context io{ 1 };
  std::size_t launched{ 0 };
  int callback_count{ 0 };

  couchbase::core::transactions::detail::run_bounded_async_batch(
    io,
    500,
    4,
    std::chrono::seconds{ 5 },
    [&](std::size_t idx, auto complete) {
      assert_eq(idx, launched, "items launch in index order");
      launched++;
      complete({});
    },
    []() {
      return std::make_exception_ptr(std::runtime_error("timeout"));
    },
    [&](std::exception_ptr err) {
      assert_false(static_cast<bool>(err), "batch succeeds");
      callback_count++;
    });

  assert_eq(launched, std::size_t{ 500 }, "all 500 items complete");
  assert_eq(callback_count, 1, "callback runs exactly once");
}

void
bounded_batch_honors_absolute_deadline_from_start_when_launch_is_delayed(
  [[maybe_unused]] context& ctx)
{
  asio::io_context io{ 1 };
  std::size_t launched{ 0 };
  std::deque<couchbase::core::utils::movable_function<void(std::exception_ptr)>> pending;
  int callback_count{ 0 };
  std::string observed_msg;

  couchbase::core::transactions::detail::run_bounded_async_batch(
    io,
    3,
    2,
    std::chrono::milliseconds{ 15 },
    [&](std::size_t idx, auto complete) {
      if (idx == 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds{ 25 });
      }
      launched++;
      pending.emplace_back(std::move(complete));
    },
    []() {
      return std::make_exception_ptr(std::runtime_error("commit aborted"));
    },
    [&](std::exception_ptr err) {
      callback_count++;
      try {
        if (err) {
          std::rethrow_exception(err);
        }
      } catch (const std::exception& e) {
        observed_msg = e.what();
      }
    });

  assert_eq(launched, std::size_t{ 2 }, "initial window still launches 2 items");

  // Because item 0 delayed past the original 15 ms deadline, the absolute deadline has already
  // expired; releasing item 0 must not launch item 2.
  io.poll();
  while (!pending.empty()) {
    auto cb = std::move(pending.front());
    pending.pop_front();
    cb({});
  }

  assert_eq(launched, std::size_t{ 2 }, "item 2 is not launched after the original deadline");
  assert_eq(callback_count, 1, "callback fires once after in-flight items drain");
  assert_eq(observed_msg, std::string{ "commit aborted" }, "timeout error is delivered");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(type_as_string_returns_a_string_view), {}, timeout::instant },
      { CASE(an_insert_is_labelled_insert), {}, timeout::instant },
      { CASE(a_replace_is_labelled_replace), {}, timeout::instant },
      { CASE(a_remove_is_labelled_remove), {}, timeout::instant },
      { CASE(bounded_batch_empty_completes_inline), {}, timeout::instant },
      { CASE(bounded_batch_respects_max_parallelism_on_single_io_thread), {}, timeout::instant },
      { CASE(bounded_batch_first_error_aborts_unlaunched_and_waits_for_in_flight),
        {},
        timeout::instant },
      { CASE(bounded_batch_timeout_aborts_unlaunched_and_waits_for_in_flight),
        {},
        timeout::instant },
      { CASE(bounded_batch_launches_initial_window_even_when_remaining_is_non_positive),
        {},
        timeout::instant },
      { CASE(bounded_batch_handles_synchronous_completion_without_recursion),
        {},
        timeout::instant },
      { CASE(bounded_batch_honors_absolute_deadline_from_start_when_launch_is_delayed),
        {},
        timeout::fast },
    },
  };
}

} // namespace couchbase::test
