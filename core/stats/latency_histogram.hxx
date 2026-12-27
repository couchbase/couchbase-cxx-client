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
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <vector>

namespace couchbase::core::stats
{
// Cumulative latency counts in log-linear buckets. Each power of two is split into sub_bucket_count
// buckets of equal width, so midpoint() is within 0.8 % of every value in the bucket. Values below
// 2 * sub_bucket_count have a bucket each. The counters are never reset: a reader subtracts its
// previous reading, so an increment that races a read is counted by the next one.
class latency_histogram
{
public:
  static constexpr std::size_t sub_bucket_bits = 6;
  static constexpr std::size_t sub_bucket_count = std::size_t{ 1 } << sub_bucket_bits;
  static constexpr std::size_t range_bits = 30;
  // About 17.9 minutes. A larger value counts in the last bucket, a negative one in the first.
  static constexpr std::chrono::microseconds highest_value{ (std::int64_t{ 1 } << range_bits) - 1 };
  static constexpr std::size_t bucket_count = (range_bits - sub_bucket_bits + 1) * sub_bucket_count;

  void record(std::chrono::microseconds value) noexcept
  {
    buckets_[bucket_index(value)].fetch_add(1, std::memory_order_relaxed);
  }

  // Adds to totals the increments since the reading in previous, which this reading replaces. Both
  // hold bucket_count elements. A counter that wrapped in between gives the right number, as long
  // as it took fewer than 2^32 increments.
  void read_increments(std::vector<std::uint32_t>& previous,
                       std::vector<std::uint64_t>& totals) const noexcept
  {
    for (std::size_t index = 0; index < bucket_count; ++index) {
      const auto current = buckets_[index].load(std::memory_order_relaxed);
      const std::uint32_t increment = current - previous[index];
      totals[index] += increment;
      previous[index] = current;
    }
  }

  // The value that stands for every value counted in the bucket.
  [[nodiscard]] static constexpr auto midpoint(std::size_t index) -> std::chrono::microseconds
  {
    if (index < 2 * sub_bucket_count) {
      return std::chrono::microseconds{ index };
    }
    const std::size_t shift = (index / sub_bucket_count) - 1;
    const std::uint64_t lowest = std::uint64_t{ sub_bucket_count + (index % sub_bucket_count) }
                                 << shift;
    const std::uint64_t width = std::uint64_t{ 1 } << shift;
    return std::chrono::microseconds{ lowest + ((width - 1) / 2) };
  }

private:
  [[nodiscard]] static auto bucket_index(std::chrono::microseconds value) noexcept -> std::size_t
  {
    const auto clamped = std::clamp(value, std::chrono::microseconds::zero(), highest_value);
    if (clamped.count() < static_cast<std::int64_t>(sub_bucket_count)) {
      return static_cast<std::size_t>(clamped.count());
    }
    // The exponent of an IEEE 754 double is the power of two, and the top bits of its mantissa are
    // the sub-bucket. Together they number the buckets consecutively. The subtraction maps
    // sub_bucket_count to the bucket of that index.
    static_assert(std::numeric_limits<double>::is_iec559);
    constexpr std::size_t mantissa_bits = 52;
    constexpr std::size_t exponent_bias = 1023;
    constexpr std::size_t first = (exponent_bias + sub_bucket_bits - 1) << sub_bucket_bits;
    const auto real = static_cast<double>(clamped.count());
    std::uint64_t bits{};
    std::memcpy(&bits, &real, sizeof(bits));
    return (bits >> (mantissa_bits - sub_bucket_bits)) - first;
  }

  static_assert(std::atomic<std::uint32_t>::is_always_lock_free);
  std::array<std::atomic<std::uint32_t>, bucket_count> buckets_{};
};
} // namespace couchbase::core::stats
