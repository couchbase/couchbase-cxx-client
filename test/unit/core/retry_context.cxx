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

#include "framework/test_registry.hxx"

#include "core/io/http_retry.hxx"
#include "core/io/retry_context.hxx"

#include <couchbase/best_effort_retry_strategy.hxx>
#include <couchbase/fail_fast_retry_strategy.hxx>
#include <couchbase/retry_reason.hxx>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <limits>
#include <memory>
#include <set>
#include <thread>
#include <vector>

namespace couchbase::test
{
namespace
{
using core::io::cap_http_retry_target;
using core::io::decide_http_retry;
using core::io::retry_context;
using core::io::retry_context_base;

class recording_retry_strategy : public retry_strategy
{
public:
  explicit recording_retry_strategy(retry_action action)
    : action_{ action }
  {
  }

  auto retry_after(const retry_request& request, retry_reason reason) -> retry_action override
  {
    ++calls;
    last_idempotent = request.idempotent();
    last_identifier = request.identifier();
    last_reason = reason;
    return action_;
  }

  [[nodiscard]] auto to_string() const -> std::string override
  {
    return "recording";
  }

  std::size_t calls{ 0 };
  bool last_idempotent{ false };
  std::string last_identifier{};
  retry_reason last_reason{ retry_reason::do_not_retry };

private:
  retry_action action_;
};

void
a_fresh_context_reports_no_attempts_and_no_reasons([[maybe_unused]] context& ctx)
{
  const retry_context<false> retries{};
  assert_eq(retries.retry_attempts(), std::size_t{ 0 }, "attempts");
  assert_true(retries.retry_reasons().empty(), "reasons");
}

void
recorded_attempts_are_counted_and_their_reasons_kept([[maybe_unused]] context& ctx)
{
  retry_context<false> retries{};
  retries.record_retry_attempt(retry_reason::key_value_temporary_failure);
  retries.record_retry_attempt(retry_reason::key_value_temporary_failure);
  retries.record_retry_attempt(retry_reason::key_value_locked);

  assert_eq(retries.retry_attempts(), std::size_t{ 3 }, "attempts");
  const auto reasons = retries.retry_reasons();
  assert_eq(reasons.size(), std::size_t{ 2 }, "distinct reasons");
  assert_eq(reasons.count(retry_reason::key_value_temporary_failure), std::size_t{ 1 }, "tmpfail");
  assert_eq(reasons.count(retry_reason::key_value_locked), std::size_t{ 1 }, "locked");
}

// add_reason records a reason without incrementing retry_attempts.
void
a_reason_added_without_an_attempt_is_reported([[maybe_unused]] context& ctx)
{
  retry_context<false> retries{};
  retries.add_reason(retry_reason::key_value_collection_outdated);

  assert_eq(retries.retry_attempts(), std::size_t{ 0 }, "attempts");
  assert_eq(retries.retry_reasons(),
            std::set<retry_reason>{ retry_reason::key_value_collection_outdated },
            "reasons");
}

void
attempts_recorded_from_many_threads_are_all_counted([[maybe_unused]] context& ctx)
{
  constexpr std::size_t thread_count = 8;
  constexpr std::size_t attempts_per_thread = 1'000;
  retry_context<true> retries{};

  std::atomic<bool> go{ false };
  std::vector<std::thread> threads;
  threads.reserve(thread_count);
  for (std::size_t t = 0; t < thread_count; ++t) {
    threads.emplace_back([&retries, &go, t] {
      while (!go.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      for (std::size_t i = 0; i < attempts_per_thread; ++i) {
        retries.record_retry_attempt(static_cast<retry_reason>(t + 1));
      }
    });
  }
  go.store(true, std::memory_order_release);
  for (auto& thread : threads) {
    thread.join();
  }

  assert_eq(retries.retry_attempts(), thread_count * attempts_per_thread, "attempts");
  assert_eq(retries.retry_reasons().size(), thread_count, "one reason per thread");
}

void
a_reason_is_visible_once_its_attempt_is([[maybe_unused]] context& ctx)
{
  for (int iteration = 0; iteration < 1'000; ++iteration) {
    retry_context<false> retries{};
    std::atomic<bool> go{ false };

    std::thread writer([&retries, &go] {
      while (!go.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      retries.record_retry_attempt(retry_reason::key_value_locked);
    });

    go.store(true, std::memory_order_release);
    while (retries.retry_attempts() == 0) {
      std::this_thread::yield();
    }
    const auto reasons = retries.retry_reasons();
    writer.join();

    assert_eq(reasons.count(retry_reason::key_value_locked), std::size_t{ 1 }, "the reason");
  }
}

void
a_copy_keeps_the_counts_it_was_taken_with([[maybe_unused]] context& ctx)
{
  retry_context<false> original{ nullptr, "id" };
  original.record_retry_attempt(retry_reason::key_value_locked);

  const retry_context<false> copy{ original };
  original.record_retry_attempt(retry_reason::key_value_temporary_failure);

  assert_eq(copy.identifier(), std::string{ "id" }, "identifier");
  assert_eq(copy.retry_attempts(), std::size_t{ 1 }, "attempts at the time of the copy");
  assert_eq(copy.retry_reasons(),
            std::set<retry_reason>{ retry_reason::key_value_locked },
            "reasons at the time of the copy");
  assert_eq(original.retry_attempts(), std::size_t{ 2 }, "the original keeps counting");
}

void
every_retry_reason_round_trips_through_the_mask([[maybe_unused]] context& ctx)
{
  const auto last = static_cast<int>(retry_reason::views_no_active_partition);
  for (int value = static_cast<int>(retry_reason::do_not_retry); value <= last; ++value) {
    const auto reason = static_cast<retry_reason>(value);
    retry_context<false> retries{};
    retries.record_retry_attempt(reason);
    assert_eq(retries.retry_reasons(), std::set<retry_reason>{ reason }, "the one reason");
  }
}

void
runtime_retry_context_carries_idempotency_identifier_and_strategy([[maybe_unused]] context& ctx)
{
  auto strat = make_fail_fast_retry_strategy();
  retry_context_base ro{ strat, "ctx-ro", true };
  retry_context_base rw{ nullptr, "ctx-rw", false };

  assert_true(ro.idempotent(), "read-only context is idempotent");
  assert_false(rw.idempotent(), "mutating context is not idempotent");
  assert_eq(ro.identifier(), std::string{ "ctx-ro" }, "identifier is preserved");
  assert_eq(ro.strategy(), strat, "strategy is preserved");
  assert_true(rw.strategy() == nullptr, "unset strategy stays null");

  ro.record_retry_attempt(retry_reason::service_response_code_indicated);
  const retry_context_base snapshot{ ro };
  assert_true(snapshot.idempotent(), "copy preserves idempotency");
  assert_eq(snapshot.retry_attempts(), std::size_t{ 1 }, "copy preserves attempts");
}

void
cap_http_retry_target_clamps_extreme_durations_and_rejects_expired_deadlines(
  [[maybe_unused]] context& ctx)
{
  using namespace std::chrono_literals;
  const auto now = std::chrono::steady_clock::now();

  assert_false(cap_http_retry_target(10ms, now, now).has_value(),
               "deadline equal to now returns empty");
  assert_false(cap_http_retry_target(10ms, now, now - 1ms).has_value(),
               "expired deadline returns empty");

  const auto zero = cap_http_retry_target(0ms, now, now + 500ms);
  assert_true(zero.has_value(), "zero delay is accepted before deadline");
  assert_eq(zero->delay, 0ms, "zero delay stays zero");
  assert_true(zero->target == now, "zero delay targets now");

  const auto neg = cap_http_retry_target(-5ms, now, now + 500ms);
  assert_true(neg.has_value(), "negative delay clamps to zero");
  assert_eq(neg->delay, 0ms, "negative delay becomes zero");

  const auto capped = cap_http_retry_target(std::chrono::milliseconds::max(), now, now + 250ms);
  assert_true(capped.has_value(), "milliseconds::max clamps to deadline without overflow");
  assert_eq(capped->delay, 250ms, "capped delay equals remaining budget");
  assert_true(capped->target == now + 250ms, "capped target equals deadline");

  const auto exact = cap_http_retry_target(50ms, now, now + 500ms);
  assert_true(exact.has_value(), "in-budget delay is preserved");
  assert_eq(exact->delay, 50ms, "in-budget delay matches requested backoff");
  assert_true(exact->target == now + 50ms, "in-budget target is now + delay");

  const auto sub_ms = cap_http_retry_target(50ms, now, now + 500us);
  assert_true(sub_ms.has_value(), "sub-millisecond remaining budget stays positive");
  assert_eq(sub_ms->delay, 1ms, "positive backoff does not truncate to 0ms");
  assert_true(sub_ms->target == now + 500us, "sub-millisecond target equals deadline");

  assert_true(couchbase::core::io::compute_http_deadline(now, std::chrono::milliseconds::max()) ==
                std::chrono::steady_clock::time_point::max(),
              "extreme timeout clamps to steady_clock::time_point::max without overflow");
  assert_true(couchbase::core::io::compute_http_deadline(now, 0ms) == now,
              "zero timeout yields now");
}

void
decide_http_retry_respects_per_operation_precedence_and_fallbacks([[maybe_unused]] context& ctx)
{
  using namespace std::chrono_literals;
  const auto now = std::chrono::steady_clock::now();
  const auto deadline = now + 1000ms;

  auto per_op = std::make_shared<recording_retry_strategy>(retry_action{ 25ms });
  auto fallback = std::make_shared<recording_retry_strategy>(retry_action{ 99ms });

  // do_not_retry never invokes any strategy.
  {
    const retry_context_base retries{ per_op, "id-0", true };
    const auto decision =
      decide_http_retry(retries, fallback, retry_reason::do_not_retry, deadline, now);
    assert_false(decision.should_retry(), "do_not_retry does not retry");
    assert_false(decision.deadline_expired(), "do_not_retry is declined, not expired");
    assert_eq(per_op->calls, std::size_t{ 0 }, "per-op strategy is not called for do_not_retry");
    assert_eq(fallback->calls, std::size_t{ 0 }, "default strategy is not called for do_not_retry");
  }

  // Per-operation strategy overrides cluster default.
  {
    const retry_context_base retries{ per_op, "id-1", true };
    const auto decision = decide_http_retry(
      retries, fallback, retry_reason::service_response_code_indicated, deadline, now);
    assert_true(decision.should_retry(), "per-op strategy approves retry");
    assert_eq(decision.delay, 25ms, "per-op backoff overrides default");
    assert_eq(per_op->calls, std::size_t{ 1 }, "per-op strategy called once");
    assert_eq(fallback->calls, std::size_t{ 0 }, "default strategy skipped when per-op set");
    assert_true(per_op->last_idempotent, "strategy receives runtime idempotent=true");
    assert_eq(per_op->last_identifier, std::string{ "id-1" }, "strategy receives identifier");
    assert_eq(per_op->last_reason,
              retry_reason::service_response_code_indicated,
              "strategy receives exact reason");
  }

  // Null per-operation strategy falls back to cluster default.
  {
    const retry_context_base retries{ nullptr, "id-2", false };
    const auto decision = decide_http_retry(
      retries, fallback, retry_reason::analytics_temporary_failure, deadline, now);
    assert_true(decision.should_retry(), "default strategy approves retry");
    assert_eq(decision.delay, 99ms, "default backoff is used");
    assert_eq(fallback->calls, std::size_t{ 1 }, "default strategy called once");
    assert_false(fallback->last_idempotent, "strategy receives runtime idempotent=false");
  }

  // Fail-fast per-operation strategy overrides best-effort default, even past deadline.
  {
    const retry_context_base retries{ make_fail_fast_retry_strategy(), "id-3", true };
    const auto decision = decide_http_retry(retries,
                                            make_best_effort_retry_strategy(),
                                            retry_reason::search_too_many_requests,
                                            now - 1ms,
                                            now);
    assert_false(decision.should_retry(), "fail-fast per-op strategy declines retry");
    assert_false(decision.deadline_expired(),
                 "declined retry reports declined rather than deadline_expired");
  }

  // Approved retry after deadline reports deadline_expired.
  {
    const retry_context_base retries{ make_best_effort_retry_strategy(), "id-3b", true };
    const auto decision = decide_http_retry(
      retries, make_best_effort_retry_strategy(), retry_reason::service_not_available, now, now);
    assert_false(decision.should_retry(), "expired deadline does not schedule retry");
    assert_true(decision.deadline_expired(), "approved retry at expired deadline reports expired");
  }

  // Both strategies null declines retry.
  {
    const retry_context_base retries{ nullptr, "id-4", true };
    const auto decision =
      decide_http_retry(retries, nullptr, retry_reason::service_not_available, deadline, now);
    assert_false(decision.should_retry(), "null strategies decline retry");
    assert_false(decision.deadline_expired(), "null strategies report declined");
  }
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_fresh_context_reports_no_attempts_and_no_reasons), {}, timeout::instant },
      { CASE(recorded_attempts_are_counted_and_their_reasons_kept), {}, timeout::instant },
      { CASE(a_reason_added_without_an_attempt_is_reported), {}, timeout::instant },
      { CASE(attempts_recorded_from_many_threads_are_all_counted), {}, timeout::fast },
      { CASE(a_reason_is_visible_once_its_attempt_is), {}, timeout::slow },
      { CASE(a_copy_keeps_the_counts_it_was_taken_with), {}, timeout::instant },
      { CASE(every_retry_reason_round_trips_through_the_mask), {}, timeout::instant },
      { CASE(runtime_retry_context_carries_idempotency_identifier_and_strategy),
        {},
        timeout::instant },
      { CASE(cap_http_retry_target_clamps_extreme_durations_and_rejects_expired_deadlines),
        {},
        timeout::instant },
      { CASE(decide_http_retry_respects_per_operation_precedence_and_fallbacks),
        {},
        timeout::instant },
    },
  };
}

} // namespace couchbase::test
