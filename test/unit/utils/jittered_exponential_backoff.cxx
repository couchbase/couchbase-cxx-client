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

#include "core/utils/jittered_exponential_backoff.hxx"

#include <couchbase/best_effort_retry_strategy.hxx>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <limits>
#include <string>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;
using core::utils::jittered_exponential_backoff;

struct draw_range {
  std::chrono::milliseconds lowest{ std::chrono::milliseconds::max() };
  std::chrono::milliseconds highest{ std::chrono::milliseconds::min() };
};

template<typename Calculator>
auto
draw(const Calculator& calculator, std::size_t retry_attempts) -> draw_range
{
  draw_range range;
  for (int i = 0; i < 1000; ++i) {
    const auto delay = calculator(retry_attempts);
    range.lowest = std::min(range.lowest, delay);
    range.highest = std::max(range.highest, delay);
  }
  return range;
}

void
base_delay_grows_by_growth_factor_up_to_max_base_delay([[maybe_unused]] context& ctx)
{
  const jittered_exponential_backoff backoff{ 100ms, 1000ms, 3.0, { 1.0, 1.0 } };
  const std::vector<std::pair<std::size_t, std::chrono::milliseconds>> expected{
    { 0, 100ms },  { 1, 300ms },   { 2, 900ms },
    { 3, 1000ms }, { 64, 1000ms }, { std::numeric_limits<std::size_t>::max(), 1000ms },
  };
  for (const auto& [retry_attempts, base_delay] : expected) {
    assert_eq(backoff.base_delay(retry_attempts),
              base_delay,
              "base delay after " + std::to_string(retry_attempts) + " retries");
  }
}

// The jitter must apply after the cap: a cap applied to the jittered delay would give every caller
// that reached it the same delay.
void
delays_are_drawn_from_the_jitter_window_of_the_capped_base_delay([[maybe_unused]] context& ctx)
{
  const jittered_exponential_backoff backoff{ 100ms, 1000ms, 2.0, { 0.5, 1.5 } };
  for (const std::size_t retry_attempts :
       { std::size_t{ 0 }, std::size_t{ 2 }, std::size_t{ 10 } }) {
    const auto base_delay = backoff.base_delay(retry_attempts);
    const auto range = draw(backoff, retry_attempts);
    const auto label = std::to_string(retry_attempts) + " retries: draws in [" +
                       std::to_string(range.lowest.count()) + ", " +
                       std::to_string(range.highest.count()) + "]ms around a base delay of " +
                       std::to_string(base_delay.count()) + "ms";
    assert_true(range.lowest >= base_delay / 2, label + ", below the window");
    assert_true(range.highest < base_delay * 3 / 2, label + ", above the window");
    assert_true(range.highest - range.lowest >= base_delay / 2,
                label + ", narrower than half the window");
  }
}

void
a_jitter_window_of_one_value_gives_the_base_delay([[maybe_unused]] context& ctx)
{
  const jittered_exponential_backoff backoff{ 100ms, 1000ms, 2.0, { 1.0, 1.0 } };
  const auto range = draw(backoff, 2);
  assert_eq(range.lowest, 400ms, "lowest draw");
  assert_eq(range.highest, 400ms, "highest draw");
}

void
serves_as_the_backoff_calculator_of_a_retry_strategy([[maybe_unused]] context& ctx)
{
  const couchbase::backoff_calculator calculator =
    jittered_exponential_backoff{ 100ms, 1000ms, 2.0, { 1.0, 2.0 } };
  const auto strategy = couchbase::make_best_effort_retry_strategy(calculator);
  assert_true(strategy != nullptr, "retry strategy built from the backoff");
  const auto range = draw(calculator, 1);
  assert_true(range.lowest >= 200ms && range.highest < 400ms,
              "draws after one retry in [" + std::to_string(range.lowest.count()) + ", " +
                std::to_string(range.highest.count()) + "]ms, outside [200, 400)ms");
}

void
clamps_non_positive_and_sub_floor_bounds([[maybe_unused]] context& ctx)
{
  const std::vector<std::size_t> attempts{
    0, 1, 2, 10, 64, 1024, 2000, std::numeric_limits<std::size_t>::max(),
  };

  struct expectation {
    std::chrono::milliseconds initial;
    std::chrono::milliseconds max_base;
    std::chrono::milliseconds expected_base;
  };
  const std::vector<expectation> cases{
    { 100ms, std::chrono::milliseconds::min(), 0ms },
    { 100ms, -5ms, 0ms },
    { 100ms, 0ms, 0ms },
    { 100ms, 1ms, 1ms },
    { 100ms, 20ms, 20ms },
    { 100ms, 99ms, 99ms },
    { 100ms, 100ms, 100ms },
    { 0ms, 500ms, 0ms },
    { -10ms, 500ms, 0ms },
  };

  for (const auto& entry : cases) {
    const jittered_exponential_backoff backoff{ entry.initial, entry.max_base, 2.0, { 0.5, 1.0 } };
    for (const auto attempt : attempts) {
      const auto base = backoff.base_delay(attempt);
      assert_eq(base,
                entry.expected_base,
                "base delay for initial=" + std::to_string(entry.initial.count()) + "ms max=" +
                  std::to_string(entry.max_base.count()) + "ms attempt=" + std::to_string(attempt));
      const auto delay = backoff(attempt);
      assert_true(delay >= 0ms && delay <= entry.expected_base,
                  "jittered delay " + std::to_string(delay.count()) + "ms outside [0, " +
                    std::to_string(entry.expected_base.count()) + "]ms");
    }
  }
}

void
normalizes_invalid_growth_factor_and_jitter_window([[maybe_unused]] context& ctx)
{
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();

  for (const double bad_factor : { -2.0, 0.0, 0.5, nan, inf, -inf }) {
    const jittered_exponential_backoff backoff{ 100ms, 500ms, bad_factor, { 1.0, 1.0 } };
    assert_eq(backoff.base_delay(5), 100ms, "invalid growth factor clamps to 1.0");
    assert_eq(backoff(5), 100ms, "delay stays at initial_delay");
  }

  constexpr jittered_exponential_backoff inverted{ 100ms, 500ms, 2.0, { 1.5, 0.5 } };
  assert_eq(inverted(0), 150ms, "inverted jitter window uses low");

  for (const core::utils::jitter_window bad_window : {
         core::utils::jitter_window{ -1.0, -0.5 },
         core::utils::jitter_window{ nan, nan },
         core::utils::jitter_window{ -inf, inf },
       }) {
    const jittered_exponential_backoff backoff{ 100ms, 500ms, 2.0, bad_window };
    assert_eq(backoff(2), 0ms, "invalid jitter window clamps to zero");
  }
}

void
caps_large_delays_to_steady_clock_duration([[maybe_unused]] context& ctx)
{
  constexpr jittered_exponential_backoff backoff{
    100ms, std::chrono::milliseconds::max(), 2.0, { 1.0, 2.0 }
  };
  for (const std::size_t attempt : { std::size_t{ 0 },
                                     std::size_t{ 1 },
                                     std::size_t{ 10 },
                                     std::size_t{ 40 },
                                     std::size_t{ 64 },
                                     std::size_t{ 1024 },
                                     std::size_t{ 2000 },
                                     std::numeric_limits<std::size_t>::max() }) {
    const auto delay = backoff(attempt);
    assert_true(delay >= 100ms && delay <= jittered_exponential_backoff::max_delay(),
                "attempt=" + std::to_string(attempt) + " delay=" + std::to_string(delay.count()) +
                  "ms stays within steady_clock bounds");
    assert_true(delay <= std::chrono::duration_cast<std::chrono::milliseconds>(
                           std::chrono::steady_clock::duration::max()),
                "delay fits steady_clock::duration");
  }
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(base_delay_grows_by_growth_factor_up_to_max_base_delay) },
      { CASE(delays_are_drawn_from_the_jitter_window_of_the_capped_base_delay) },
      { CASE(a_jitter_window_of_one_value_gives_the_base_delay) },
      { CASE(serves_as_the_backoff_calculator_of_a_retry_strategy) },
      { CASE(clamps_non_positive_and_sub_floor_bounds) },
      { CASE(normalizes_invalid_growth_factor_and_jitter_window) },
      { CASE(caps_large_delays_to_steady_clock_duration) },
    },
  };
}
} // namespace couchbase::test
