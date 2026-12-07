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
    },
  };
}
} // namespace couchbase::test
