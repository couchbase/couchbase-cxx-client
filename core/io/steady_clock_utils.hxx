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

namespace couchbase::core::io
{

// Clamps a millisecond duration into [0, steady_clock::duration::max()] before converting to
// steady_clock::duration, preventing signed integer overflow when scaling to nanoseconds.
[[nodiscard]] inline auto
clamp_steady_duration(std::chrono::milliseconds duration) noexcept
  -> std::chrono::steady_clock::duration
{
  if (duration <= std::chrono::milliseconds::zero()) {
    return std::chrono::steady_clock::duration::zero();
  }
  constexpr auto max_steady_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
    std::chrono::steady_clock::duration::max());
  const auto clamped = std::min(duration, max_steady_ms);
  return std::chrono::duration_cast<std::chrono::steady_clock::duration>(clamped);
}

// Computes now + duration without signed overflow, saturating at steady_clock::time_point::max().
[[nodiscard]] inline auto
saturating_steady_expiry(std::chrono::steady_clock::time_point now,
                         std::chrono::steady_clock::duration duration) noexcept
  -> std::chrono::steady_clock::time_point
{
  if (duration <= std::chrono::steady_clock::duration::zero()) {
    return now;
  }
  if (now >= std::chrono::steady_clock::time_point{} &&
      duration >= std::chrono::steady_clock::time_point::max() - now) {
    return std::chrono::steady_clock::time_point::max();
  }
  return now + duration;
}

[[nodiscard]] inline auto
saturating_steady_expiry(std::chrono::steady_clock::time_point now,
                         std::chrono::milliseconds duration) noexcept
  -> std::chrono::steady_clock::time_point
{
  return saturating_steady_expiry(now, clamp_steady_duration(duration));
}

[[nodiscard]] inline auto
saturating_steady_expiry(std::chrono::milliseconds duration) noexcept
  -> std::chrono::steady_clock::time_point
{
  return saturating_steady_expiry(std::chrono::steady_clock::now(), duration);
}

// Computes expiry - now without signed overflow, matching
// asio::detail::chrono_time_traits::subtract.
[[nodiscard]] inline auto
saturating_steady_remaining(std::chrono::steady_clock::time_point expiry,
                            std::chrono::steady_clock::time_point now) noexcept
  -> std::chrono::steady_clock::duration
{
  constexpr std::chrono::steady_clock::time_point epoch{};
  if (expiry >= epoch) {
    if (now >= epoch) {
      return expiry - now;
    }
    if (now == std::chrono::steady_clock::time_point::min() ||
        std::chrono::steady_clock::time_point::max() - expiry < epoch - now) {
      return std::chrono::steady_clock::duration::max();
    }
    return expiry - now;
  }
  if (now < epoch) {
    return expiry - now;
  }
  if (expiry == std::chrono::steady_clock::time_point::min() ||
      std::chrono::steady_clock::time_point::max() - now < epoch - expiry) {
    return std::chrono::steady_clock::duration::min();
  }
  return -(now - expiry);
}

[[nodiscard]] inline auto
saturating_steady_remaining(std::chrono::steady_clock::time_point expiry) noexcept
  -> std::chrono::steady_clock::duration
{
  return saturating_steady_remaining(expiry, std::chrono::steady_clock::now());
}

} // namespace couchbase::core::io
