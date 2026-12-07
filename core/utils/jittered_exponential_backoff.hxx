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
#include <random>

namespace couchbase::core::utils
{
// Range of the random factor a base delay is multiplied by: the delay is drawn uniformly from
// [base_delay * low, base_delay * high). Callers that failed at the same moment draw different
// factors and so retry apart. Requires 0 <= low <= high.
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
  // Requires initial_delay <= max_base_delay and growth_factor >= 1.
  constexpr jittered_exponential_backoff(std::chrono::milliseconds initial_delay,
                                         std::chrono::milliseconds max_base_delay,
                                         double growth_factor,
                                         jitter_window jitter)
    : initial_delay_{ initial_delay }
    , max_base_delay_{ max_base_delay }
    , growth_factor_{ growth_factor }
    , jitter_{ jitter }
  {
  }

  // The delay before jitter: initial_delay * growth_factor^retry_attempts, at most max_base_delay.
  [[nodiscard]] auto base_delay(std::size_t retry_attempts) const -> std::chrono::milliseconds
  {
    // pow() overflows to infinity for a large retry_attempts, and min() turns that into the cap.
    const double grown_delay = static_cast<double>(initial_delay_.count()) *
                               std::pow(growth_factor_, static_cast<double>(retry_attempts));
    const double capped_delay = std::min(grown_delay, static_cast<double>(max_base_delay_.count()));
    return std::chrono::milliseconds{ static_cast<std::chrono::milliseconds::rep>(capped_delay) };
  }

  auto operator()(std::size_t retry_attempts) const -> std::chrono::milliseconds
  {
    static thread_local std::mt19937 jitter_engine{ std::random_device{}() };
    std::uniform_real_distribution<double> jitter_factor(jitter_.low, jitter_.high);
    const double jittered_delay =
      static_cast<double>(base_delay(retry_attempts).count()) * jitter_factor(jitter_engine);
    return std::chrono::milliseconds{ static_cast<std::chrono::milliseconds::rep>(jittered_delay) };
  }

private:
  std::chrono::milliseconds initial_delay_;
  std::chrono::milliseconds max_base_delay_;
  double growth_factor_;
  jitter_window jitter_;
};
} // namespace couchbase::core::utils
