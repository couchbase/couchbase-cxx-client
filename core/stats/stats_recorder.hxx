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

#include "latency_histogram.hxx"

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <vector>

namespace couchbase::core::stats
{
enum class phase : std::uint8_t {
  sdk,
  conn,
  io_wait,
  compress,
  out,
  net,
  srv,
  retry,
  stream,
  user,
};

inline constexpr std::size_t phase_count = static_cast<std::size_t>(phase::user) + 1;

struct latency_maximum {
  std::chrono::microseconds value{};
  // When the attempt that first reached value completed, to the millisecond.
  std::chrono::steady_clock::time_point completed{};
};

struct latency_delta {
  // Indexed as the buckets of latency_histogram.
  std::vector<std::uint64_t> buckets = std::vector<std::uint64_t>(latency_histogram::bucket_count);
  std::optional<latency_maximum> maximum{};

  [[nodiscard]] auto count() const -> std::uint64_t;
  // percentile is between 0 and 100. Empty when nothing was recorded.
  [[nodiscard]] auto value_at_percentile(double percentile) const
    -> std::optional<std::chrono::microseconds>;
  void merge(const latency_delta& other);
  // Keeps the larger maximum or, of equal ones, the earlier.
  void merge_maximum(const latency_maximum& other) noexcept;
};

// What one or more harvests yield.
struct recorder_delta {
  latency_delta app{};
  latency_delta srv{};
  // The largest total of each phase, indexed by phase. Zero when none was recorded.
  std::array<std::chrono::microseconds, phase_count> phase_maxima{};
  std::uint64_t untimed_attempts{ 0 };

  [[nodiscard]] auto attempts() const -> std::uint64_t;
  void merge(const recorder_delta& other);
};

// Attempt latencies and phase maxima of one session, bucket or service. The record functions may be
// called from any thread. They do not lock, allocate or read a clock. Every atomic operation is
// relaxed. A harvest that races an attempt can hold its latency without its maximum, or its maximum
// without its latency. The next harvest holds the other.
class stats_recorder
{
public:
  // The maximum of app and of srv is exact up to 2^32 - 1 microseconds, about 71.6 minutes, and
  // saturates there. A negative duration is recorded as zero.
  void record_attempt(std::chrono::microseconds app,
                      std::optional<std::chrono::microseconds> srv,
                      std::chrono::steady_clock::time_point completed) noexcept;
  // Counts an attempt that was not sampled or never answered.
  void record_untimed_attempt() noexcept;
  void record_phase(phase p, std::chrono::microseconds total) noexcept;

  // Adds to total what was recorded since the previous harvest, without allocating. Only one thread
  // may harvest at a time, and at least every 24 days, the range in which the completion time of a
  // maximum is unambiguous. now is the current time of the clock that the completion times were
  // read from.
  void harvest_into(recorder_delta& total, std::chrono::steady_clock::time_point now) noexcept;
  // The same, into a new recorder_delta.
  [[nodiscard]] auto harvest(
    std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now()) -> recorder_delta;

private:
  struct latency_series {
    latency_histogram histogram{};
    // Zero when there is none, or a maximum packed by pack_maximum(). A zero latency packs to zero,
    // and so reads as none, when the low 32 bits of its completion time in milliseconds are all
    // ones.
    std::atomic<std::uint64_t> maximum{ 0 };
    // The reading of the previous harvest. Only harvest_into() uses it.
    std::vector<std::uint32_t> harvested =
      std::vector<std::uint32_t>(latency_histogram::bucket_count);

    void record(std::chrono::microseconds value,
                std::chrono::steady_clock::time_point completed) noexcept;
    void harvest_into(latency_delta& total, std::chrono::steady_clock::time_point now) noexcept;
  };

  static_assert(std::atomic<std::uint64_t>::is_always_lock_free);

  latency_series app_{};
  latency_series srv_{};
  std::array<std::atomic<std::uint64_t>, phase_count> phase_maxima_{};
  std::atomic<std::uint64_t> untimed_attempts_{ 0 };
};
} // namespace couchbase::core::stats
