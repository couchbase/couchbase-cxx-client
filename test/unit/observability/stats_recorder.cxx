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

#include "core/stats/latency_histogram.hxx"
#include "core/stats/stats_recorder.hxx"

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;
using core::stats::latency_delta;
using core::stats::latency_histogram;
using core::stats::phase;
using core::stats::recorder_delta;
using core::stats::stats_recorder;
using clock = std::chrono::steady_clock;

void
assert_percentile(const latency_delta& delta, double percentile, std::chrono::microseconds expected)
{
  const auto actual = delta.value_at_percentile(percentile);
  const auto what = "p" + std::to_string(percentile) + " of " + std::to_string(expected.count());
  assert_true(actual.has_value(), what + " has a value");
  const auto exact = static_cast<double>(expected.count());
  assert_near(static_cast<double>(actual->count()), exact, exact * 0.01, what);
}

auto
maximum_of(const latency_delta& delta) -> std::chrono::microseconds
{
  assert_true(delta.maximum.has_value(), "a maximum was harvested");
  return delta.maximum->value;
}

auto
to_milliseconds(clock::time_point when) -> std::int64_t
{
  return std::chrono::duration_cast<std::chrono::milliseconds>(when.time_since_epoch()).count();
}

// The last multiple of 2^22 milliseconds since the clock's epoch. The low 32 bits of the
// millisecond count do not wrap in the 69 minutes after it, so packed completion times in them keep
// their order.
auto
aligned_start() -> clock::time_point
{
  constexpr std::chrono::milliseconds alignment{ std::int64_t{ 1 } << 22U };
  const auto now = clock::now();
  return now - (now.time_since_epoch() % alignment);
}

auto
phase_maximum(const recorder_delta& delta, phase p) -> std::chrono::microseconds
{
  return delta.phase_maxima.at(static_cast<std::size_t>(p));
}

void
percentiles_of_a_known_distribution_are_within_one_percent([[maybe_unused]] context& ctx)
{
  stats_recorder recorder{};
  const auto now = clock::now();
  for (std::int64_t i = 1; i <= 100'000; ++i) {
    recorder.record_attempt(
      std::chrono::microseconds{ i }, std::chrono::microseconds{ i * 7 }, now);
  }
  const auto delta = recorder.harvest();
  assert_eq(delta.app.count(), std::uint64_t{ 100'000 }, "every app latency is counted");
  assert_eq(delta.srv.count(), std::uint64_t{ 100'000 }, "every srv latency is counted");
  assert_percentile(delta.app, 50, 50'000us);
  assert_percentile(delta.app, 99, 99'000us);
  assert_percentile(delta.srv, 50, 350'000us);
  assert_percentile(delta.srv, 99, 693'000us);
  assert_eq(maximum_of(delta.app).count(), std::int64_t{ 100'000 }, "the app maximum is exact");
  assert_eq(maximum_of(delta.srv).count(), std::int64_t{ 700'000 }, "the srv maximum is exact");
}

void
one_value_is_within_one_percent_over_the_whole_range([[maybe_unused]] context& ctx)
{
  latency_histogram histogram{};
  std::vector<std::uint32_t> previous(latency_histogram::bucket_count);
  const auto check = [&](std::int64_t value) {
    histogram.record(std::chrono::microseconds{ value });
    latency_delta delta{};
    histogram.read_increments(previous, delta.buckets);
    assert_eq(delta.count(), std::uint64_t{ 1 }, "one value is counted once");
    assert_percentile(delta, 50, std::chrono::microseconds{ value });
  };
  // The values on both sides of each power of two, where the bucket width changes, and one between.
  for (std::int64_t power = 1; power <= latency_histogram::highest_value.count(); power *= 2) {
    check(power - 1);
    check(power);
    check(power + (power / 3));
  }
  check(latency_histogram::highest_value.count());
}

void
a_value_outside_the_range_is_counted_at_its_end([[maybe_unused]] context& ctx)
{
  stats_recorder recorder{};
  const auto now = clock::now();
  recorder.record_attempt(0us, -1us, now);
  recorder.record_attempt(std::chrono::microseconds::min(), {}, now);
  auto delta = recorder.harvest();
  assert_eq(delta.attempts(), std::uint64_t{ 2 }, "zero and negative latencies are attempts");
  assert_eq(delta.app.buckets.front(), std::uint64_t{ 2 }, "they count in the first bucket");
  assert_eq(delta.srv.buckets.front(), std::uint64_t{ 1 }, "as does a negative srv");
  assert_eq(maximum_of(delta.app).count(), std::int64_t{ 0 }, "their maximum is zero");

  recorder.record_attempt(latency_histogram::highest_value + 1us, 1us, now);
  delta = recorder.harvest();
  assert_eq(delta.app.buckets.back(), std::uint64_t{ 1 }, "a long latency counts in the last one");
  assert_eq(maximum_of(delta.app).count(),
            latency_histogram::highest_value.count() + 1,
            "the maximum is exact above the histogram's range");

  recorder.record_attempt(std::chrono::microseconds::max(), {}, now);
  delta = recorder.harvest();
  assert_eq(delta.app.buckets.back(), std::uint64_t{ 1 }, "the longest one does too");
  assert_eq(maximum_of(delta.app).count(),
            std::int64_t{ std::numeric_limits<std::uint32_t>::max() },
            "the maximum saturates");
}

void
the_maximum_carries_the_time_it_was_first_reached([[maybe_unused]] context& ctx)
{
  stats_recorder recorder{};
  const auto start = aligned_start();
  recorder.record_attempt(10us, 5us, start);
  recorder.record_attempt(30us, 4us, start + 1min);
  recorder.record_attempt(30us, 5us, start + 2min);
  recorder.record_attempt(20us, {}, start + 3min);
  const auto delta = recorder.harvest();
  assert_eq(maximum_of(delta.app).count(), std::int64_t{ 30 }, "the largest app latency");
  assert_eq(to_milliseconds(delta.app.maximum->completed),
            to_milliseconds(start + 1min),
            "an equal app latency later does not move the time");
  assert_eq(maximum_of(delta.srv).count(), std::int64_t{ 5 }, "the largest srv latency");
  assert_eq(to_milliseconds(delta.srv.maximum->completed),
            to_milliseconds(start),
            "an equal srv latency later does not move the time");
}

void
the_time_of_a_maximum_is_restored_from_the_time_of_the_harvest([[maybe_unused]] context& ctx)
{
  stats_recorder recorder{};
  const auto completed = clock::now() + 24h * 30;
  recorder.record_attempt(10us, {}, completed);
  const auto delta = recorder.harvest(completed + 1min);
  assert_eq(to_milliseconds(delta.app.maximum->completed),
            to_milliseconds(completed),
            "a clock 30 days ahead of the host's");
}

void
a_harvest_holds_only_what_was_recorded_since_the_previous_one([[maybe_unused]] context& ctx)
{
  stats_recorder recorder{};
  recorder.record_attempt(100us, 50us, clock::now());
  recorder.record_untimed_attempt();
  recorder.record_phase(phase::net, 40us);
  assert_eq(recorder.harvest().attempts(), std::uint64_t{ 2 }, "timed and untimed attempts");

  auto delta = recorder.harvest();
  assert_eq(delta.attempts(), std::uint64_t{ 0 }, "no attempt is harvested twice");
  assert_false(delta.app.maximum.has_value(), "nor is the app maximum");
  assert_false(delta.srv.maximum.has_value(), "nor the srv maximum");
  assert_false(delta.app.value_at_percentile(50).has_value(), "no latency has no percentile");
  assert_eq(phase_maximum(delta, phase::net).count(), std::int64_t{ 0 }, "nor a phase maximum");

  recorder.record_attempt(10us, {}, clock::now());
  delta = recorder.harvest();
  assert_eq(delta.app.count(), std::uint64_t{ 1 }, "a later attempt is harvested");
  assert_eq(delta.srv.count(), std::uint64_t{ 0 }, "an absent srv is not counted");
  assert_eq(maximum_of(delta.app).count(), std::int64_t{ 10 }, "with its own maximum");
}

void
each_phase_keeps_its_own_maximum([[maybe_unused]] context& ctx)
{
  stats_recorder recorder{};
  recorder.record_phase(phase::sdk, 5us);
  recorder.record_phase(phase::sdk, 9us);
  recorder.record_phase(phase::sdk, 7us);
  recorder.record_phase(phase::user, 3us);
  recorder.record_phase(phase::retry, -1us);
  const auto delta = recorder.harvest();
  assert_eq(phase_maximum(delta, phase::sdk).count(), std::int64_t{ 9 }, "the largest total");
  assert_eq(phase_maximum(delta, phase::user).count(), std::int64_t{ 3 }, "the last phase");
  assert_eq(phase_maximum(delta, phase::retry).count(), std::int64_t{ 0 }, "a negative total");
  assert_eq(delta.attempts(), std::uint64_t{ 0 }, "a phase is not an attempt");
}

void
a_wrapped_counter_gives_the_right_increment([[maybe_unused]] context& ctx)
{
  constexpr auto highest = std::numeric_limits<std::uint32_t>::max();
  latency_histogram histogram{};
  for (int i = 0; i < 5; ++i) {
    histogram.record(0us);
  }
  std::vector<std::uint32_t> previous(latency_histogram::bucket_count);
  previous[0] = highest - 1;
  previous[2] = highest;
  std::vector<std::uint64_t> totals(latency_histogram::bucket_count);
  totals[0] = 10;
  histogram.read_increments(previous, totals);
  assert_eq(totals[0], std::uint64_t{ 17 }, "added, from two below the wrap to five above it");
  assert_eq(totals[1], std::uint64_t{ 0 }, "an unchanged counter");
  assert_eq(totals[2], std::uint64_t{ 1 }, "exactly onto the wrap");
  assert_eq(previous[0], std::uint32_t{ 5 }, "the reading replaces the previous one");
}

void
merging_harvests_gives_the_interval([[maybe_unused]] context& ctx)
{
  stats_recorder recorder{};
  const auto start = aligned_start();
  recorder.record_attempt(10us, 1us, start);
  recorder.record_attempt(40us, {}, start + 2min);
  recorder.record_phase(phase::out, 8us);
  auto interval = recorder.harvest();

  stats_recorder other{};
  other.record_attempt(40us, 2us, start + 1min);
  other.record_attempt(20us, {}, start + 3min);
  other.record_phase(phase::out, 6us);
  other.record_phase(phase::net, 4us);
  other.record_untimed_attempt();
  interval.merge(other.harvest());
  interval.merge(recorder_delta{});

  assert_eq(interval.attempts(), std::uint64_t{ 5 }, "attempts add up");
  assert_eq(interval.untimed_attempts, std::uint64_t{ 1 }, "untimed attempts add up");
  assert_eq(interval.srv.count(), std::uint64_t{ 2 }, "srv latencies add up");
  assert_percentile(interval.app, 50, 20us);
  assert_percentile(interval.app, 99, 40us);
  assert_eq(maximum_of(interval.app).count(), std::int64_t{ 40 }, "the larger app maximum");
  assert_eq(to_milliseconds(interval.app.maximum->completed),
            to_milliseconds(start + 1min),
            "equal maxima keep the earlier time");
  assert_eq(maximum_of(interval.srv).count(), std::int64_t{ 2 }, "the larger srv maximum");
  assert_eq(phase_maximum(interval, phase::out).count(), std::int64_t{ 8 }, "the larger phase");
  assert_eq(phase_maximum(interval, phase::net).count(), std::int64_t{ 4 }, "a phase of one side");
}

void
concurrent_harvests_lose_and_duplicate_nothing([[maybe_unused]] context& ctx)
{
  constexpr std::size_t threads = 8;
  constexpr std::int64_t attempts_per_thread = 20'000;
  stats_recorder recorder{};
  std::atomic<std::size_t> running{ threads };
  std::vector<std::thread> writers{};
  writers.reserve(threads);
  for (std::size_t t = 0; t < threads; ++t) {
    writers.emplace_back([&recorder, &running, t]() {
      for (std::int64_t i = 1; i <= attempts_per_thread; ++i) {
        const auto latency = std::chrono::microseconds{ (i * static_cast<std::int64_t>(threads)) +
                                                        static_cast<std::int64_t>(t) };
        recorder.record_attempt(latency, latency / 2, clock::now());
        recorder.record_untimed_attempt();
        recorder.record_phase(phase::net, latency);
      }
      running.fetch_sub(1);
    });
  }
  recorder_delta total{};
  while (running.load() > 0) {
    total.merge(recorder.harvest());
  }
  for (auto& writer : writers) {
    writer.join();
  }
  total.merge(recorder.harvest());

  constexpr std::uint64_t recorded = threads * attempts_per_thread;
  constexpr std::int64_t longest = (attempts_per_thread * threads) + threads - 1;
  assert_eq(total.app.count(), recorded, "every app latency is harvested once");
  assert_eq(total.srv.count(), recorded, "every srv latency is harvested once");
  assert_eq(total.untimed_attempts, recorded, "every untimed attempt is harvested once");
  assert_eq(total.attempts(), 2 * recorded, "attempts are both kinds");
  assert_eq(maximum_of(total.app).count(), longest, "the app maximum is not lost");
  assert_eq(maximum_of(total.srv).count(), longest / 2, "the srv maximum is not lost");
  assert_eq(phase_maximum(total, phase::net).count(), longest, "the phase maximum is not lost");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(percentiles_of_a_known_distribution_are_within_one_percent), {}, timeout::fast },
      { CASE(one_value_is_within_one_percent_over_the_whole_range), {}, timeout::fast },
      { CASE(a_value_outside_the_range_is_counted_at_its_end), {}, timeout::instant },
      { CASE(the_maximum_carries_the_time_it_was_first_reached), {}, timeout::instant },
      { CASE(the_time_of_a_maximum_is_restored_from_the_time_of_the_harvest),
        {},
        timeout::instant },
      { CASE(a_harvest_holds_only_what_was_recorded_since_the_previous_one), {}, timeout::instant },
      { CASE(each_phase_keeps_its_own_maximum), {}, timeout::instant },
      { CASE(a_wrapped_counter_gives_the_right_increment), {}, timeout::instant },
      { CASE(merging_harvests_gives_the_interval), {}, timeout::instant },
      { CASE(concurrent_harvests_lose_and_duplicate_nothing), {}, timeout::slow },
    },
  };
}
} // namespace couchbase::test
