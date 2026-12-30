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

#pragma once

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <limits>
#include <random>

namespace couchbase::core::utils
{
// Range of the random factor a base delay is multiplied by: the delay is drawn uniformly from
// [base_delay * low, base_delay * high). Callers that failed at the same moment draw different
// factors and so retry apart.
struct jitter_window {
  double low;
  double high;
};

// Delays between retries of one operation. The base delay starts at initial_delay, is multiplied
// by growth_factor after every retry and stops growing at max_base_delay. The jitter applies to
// the capped base delay, so retries stay spread out once the cap is reached.
//
// The call operator matches couchbase::backoff_calculator: its argument is the number of retries
// already made, 0 before the first one.
class jittered_exponential_backoff
{
public:
  using rep = std::chrono::milliseconds::rep;

  // The longest delay that steady_clock::duration can hold.
  [[nodiscard]] static constexpr auto max_delay() -> std::chrono::milliseconds
  {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::duration::max());
  }

  // Out-of-range arguments are clamped: the delays to 0 <= initial_delay <= max_base_delay <=
  // max_delay(), a growth_factor that is non-finite or below 1 to 1, and a jitter window that is
  // negative, inverted or non-finite to one with 0 <= low <= high.
  constexpr jittered_exponential_backoff(std::chrono::milliseconds initial_delay,
                                         std::chrono::milliseconds max_base_delay,
                                         double growth_factor,
                                         jitter_window jitter)
    : max_base_delay_{ std::clamp(max_base_delay, std::chrono::milliseconds::zero(), max_delay()) }
    , initial_delay_{ std::clamp(initial_delay,
                                 std::chrono::milliseconds::zero(),
                                 max_base_delay_) }
    , growth_factor_{ normalize_growth_factor(growth_factor) }
    , jitter_{ normalize_jitter(jitter) }
  {
  }

  // The delay before jitter: initial_delay * growth_factor^retry_attempts, at most max_base_delay.
  [[nodiscard]] auto base_delay(std::size_t retry_attempts) const -> std::chrono::milliseconds
  {
    const rep initial_ms = initial_delay_.count();
    const rep max_ms = max_base_delay_.count();
    // 0 * inf is NaN, so a zero initial delay must not reach the product below.
    if (initial_ms == 0) {
      return initial_delay_;
    }

    // pow() overflows to infinity for a large retry_attempts, which the comparison turns into the
    // cap.
    const double grown_delay = static_cast<double>(initial_ms) *
                               std::pow(growth_factor_, static_cast<double>(retry_attempts));
    if (grown_delay >= static_cast<double>(max_ms)) {
      return max_base_delay_;
    }
    return std::chrono::milliseconds{ static_cast<rep>(grown_delay) };
  }

  auto operator()(std::size_t retry_attempts) const -> std::chrono::milliseconds
  {
    const auto base = base_delay(retry_attempts);
    if (base == std::chrono::milliseconds::zero()) {
      return std::chrono::milliseconds::zero();
    }

    const double factor = draw_jitter_factor();
    const double jittered_delay = static_cast<double>(base.count()) * factor;
    constexpr auto limit = static_cast<double>(max_delay().count());
    if (jittered_delay >= limit) {
      return max_delay();
    }
    return std::chrono::milliseconds{ static_cast<rep>(jittered_delay) };
  }

private:
  static constexpr auto is_finite(double value) -> bool
  {
    constexpr double inf = std::numeric_limits<double>::infinity();
    return value > -inf && value < inf;
  }

  static constexpr auto normalize_growth_factor(double factor) -> double
  {
    return (is_finite(factor) && factor >= 1.0) ? factor : 1.0;
  }

  static constexpr auto normalize_jitter(jitter_window jitter) -> jitter_window
  {
    const double low = (is_finite(jitter.low) && jitter.low > 0.0) ? jitter.low : 0.0;
    const double high = (is_finite(jitter.high) && jitter.high > low) ? jitter.high : low;
    return { low, high };
  }

  [[nodiscard]] auto draw_jitter_factor() const -> double
  {
    if (jitter_.low >= jitter_.high) {
      return jitter_.low;
    }
    static thread_local std::mt19937 jitter_engine{ std::random_device{}() };
    std::uniform_real_distribution<double> jitter_factor(jitter_.low, jitter_.high);
    return jitter_factor(jitter_engine);
  }

  std::chrono::milliseconds max_base_delay_;
  std::chrono::milliseconds initial_delay_;
  double growth_factor_;
  jitter_window jitter_;
};
} // namespace couchbase::core::utils
