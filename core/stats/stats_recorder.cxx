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

#include "stats_recorder.hxx"

#include <algorithm>
#include <cmath>
#include <functional>
#include <limits>
#include <numeric>
#include <utility>

namespace couchbase::core::stats
{
namespace
{
constexpr std::uint64_t low_half = std::numeric_limits<std::uint32_t>::max();

auto
milliseconds_since_epoch(std::chrono::steady_clock::time_point when) noexcept -> std::int64_t
{
  return std::chrono::duration_cast<std::chrono::milliseconds>(when.time_since_epoch()).count();
}

auto
non_negative(std::chrono::microseconds value) noexcept -> std::uint64_t
{
  return static_cast<std::uint64_t>(std::max(value, std::chrono::microseconds::zero()).count());
}

// The latency is in the high half and the inverted low 32 bits of the completion time, in
// milliseconds, are in the low half. The larger of two packed values is the larger latency or, of
// equal latencies, the earlier completion. The exception is equal latencies completed on either
// side of a wrap of those 32 bits, every 49.7 days: the later completion is then the larger.
auto
pack_maximum(std::chrono::microseconds value,
             std::chrono::steady_clock::time_point completed) noexcept -> std::uint64_t
{
  const auto time = static_cast<std::uint64_t>(milliseconds_since_epoch(completed));
  return (std::min(non_negative(value), low_half) << 32U) | (~time & low_half);
}

// Restores the dropped high bits of the completion time from the current time.
auto
unpack_maximum(std::uint64_t packed, std::chrono::steady_clock::time_point now) -> latency_maximum
{
  const auto now_ms = milliseconds_since_epoch(now);
  const auto age = static_cast<std::int32_t>(static_cast<std::uint32_t>(now_ms) -
                                             static_cast<std::uint32_t>(~packed & low_half));
  return {
    std::chrono::microseconds{ packed >> 32U },
    std::chrono::steady_clock::time_point{ std::chrono::milliseconds{ now_ms - age } },
  };
}

void
raise(std::atomic<std::uint64_t>& maximum, std::uint64_t candidate) noexcept
{
  auto current = maximum.load(std::memory_order_relaxed);
  while (current < candidate &&
         !maximum.compare_exchange_weak(current, candidate, std::memory_order_relaxed)) {
  }
}
} // namespace

auto
latency_delta::count() const -> std::uint64_t
{
  return std::accumulate(buckets.begin(), buckets.end(), std::uint64_t{ 0 });
}

auto
latency_delta::value_at_percentile(double percentile) const
  -> std::optional<std::chrono::microseconds>
{
  const auto total = count();
  if (total == 0) {
    return {};
  }
  const auto rank = std::clamp(
    static_cast<std::uint64_t>(std::ceil(percentile / 100.0 * static_cast<double>(total))),
    std::uint64_t{ 1 },
    total);
  std::size_t index = 0;
  for (auto seen = buckets.front(); seen < rank; seen += buckets[index]) {
    ++index;
  }
  return latency_histogram::midpoint(index);
}

void
latency_delta::merge(const latency_delta& other)
{
  std::transform(
    buckets.begin(), buckets.end(), other.buckets.begin(), buckets.begin(), std::plus<>{});
  if (!other.maximum) {
    return;
  }
  if (!maximum || maximum->value < other.maximum->value ||
      (maximum->value == other.maximum->value && other.maximum->completed < maximum->completed)) {
    maximum = other.maximum;
  }
}

auto
recorder_delta::attempts() const -> std::uint64_t
{
  return app.count() + untimed_attempts;
}

void
recorder_delta::merge(const recorder_delta& other)
{
  app.merge(other.app);
  srv.merge(other.srv);
  std::transform(phase_maxima.begin(),
                 phase_maxima.end(),
                 other.phase_maxima.begin(),
                 phase_maxima.begin(),
                 [](auto lhs, auto rhs) {
                   return std::max(lhs, rhs);
                 });
  untimed_attempts += other.untimed_attempts;
}

auto
bucket_increments(const std::vector<std::uint32_t>& previous,
                  const std::vector<std::uint32_t>& current) -> std::vector<std::uint64_t>
{
  std::vector<std::uint64_t> increments(current.size());
  std::transform(current.begin(),
                 current.end(),
                 previous.begin(),
                 increments.begin(),
                 [](std::uint32_t now, std::uint32_t before) -> std::uint32_t {
                   return now - before;
                 });
  return increments;
}

void
stats_recorder::latency_series::record(std::chrono::microseconds value,
                                       std::chrono::steady_clock::time_point completed) noexcept
{
  histogram.record(value);
  raise(maximum, pack_maximum(value, completed));
}

auto
stats_recorder::latency_series::harvest(std::chrono::steady_clock::time_point now) -> latency_delta
{
  std::vector<std::uint32_t> current{};
  histogram.read(current);
  latency_delta delta{};
  delta.buckets = bucket_increments(harvested, current);
  harvested = std::move(current);
  if (const auto packed = maximum.exchange(0, std::memory_order_relaxed); packed != 0) {
    delta.maximum = unpack_maximum(packed, now);
  }
  return delta;
}

void
stats_recorder::record_attempt(std::chrono::microseconds app,
                               std::optional<std::chrono::microseconds> srv,
                               std::chrono::steady_clock::time_point completed) noexcept
{
  app_.record(app, completed);
  if (srv) {
    srv_.record(*srv, completed);
  }
}

void
stats_recorder::record_untimed_attempt() noexcept
{
  untimed_attempts_.fetch_add(1, std::memory_order_relaxed);
}

void
stats_recorder::record_phase(phase p, std::chrono::microseconds total) noexcept
{
  raise(phase_maxima_[static_cast<std::size_t>(p)], non_negative(total));
}

auto
stats_recorder::harvest(std::chrono::steady_clock::time_point now) -> recorder_delta
{
  recorder_delta delta{};
  delta.app = app_.harvest(now);
  delta.srv = srv_.harvest(now);
  std::transform(
    phase_maxima_.begin(), phase_maxima_.end(), delta.phase_maxima.begin(), [](auto& maximum) {
      return std::chrono::microseconds{ maximum.exchange(0, std::memory_order_relaxed) };
    });
  delta.untimed_attempts = untimed_attempts_.exchange(0, std::memory_order_relaxed);
  return delta;
}
} // namespace couchbase::core::stats
