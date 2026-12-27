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
#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "benchmark/fake_server.hxx"

#include "core/cluster.hxx"
#include "core/logger/logger.hxx"
#include "core/origin.hxx"
#include "core/stats/periodic_stats_collector.hxx"
#include "core/stats/stats_formatter.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/fork_event.hxx>

#include <asio/error.hpp>
#include <asio/io_context.hpp>
#include <gsl/util>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#ifndef _WIN32
#include <sys/wait.h>
#include <unistd.h>
#endif

#if defined(__SANITIZE_THREAD__)
#define COUCHBASE_PERIODIC_STATS_TSAN 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define COUCHBASE_PERIODIC_STATS_TSAN 1
#endif
#endif

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;
using core::service_type;
using core::stats::collector_hooks;
using core::stats::error_counters;
using core::stats::interval_stats;
using core::stats::periodic_stats_collector;
using core::stats::recorder_delta;
using core::stats::service_stats;
using core::stats::stats_recorder;
using options = couchbase::periodic_stats_options::built;
using system_time = std::chrono::system_clock::time_point;
using steady_time = std::chrono::steady_clock::time_point;

constexpr std::string_view client_id{ "a1b2" };
constexpr std::string_view header{ "[a1b2]: periodic stats" };

// Today at a local time of day.
auto
local_time(int hour, int minute, int second) -> system_time
{
  const auto now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
  std::tm time{};
#ifdef _WIN32
  localtime_s(&time, &now);
#else
  localtime_r(&now, &time);
#endif
  time.tm_hour = hour;
  time.tm_min = minute;
  time.tm_sec = second;
  time.tm_isdst = -1;
  return std::chrono::system_clock::from_time_t(std::mktime(&time));
}

void
record(stats_recorder& recorder,
       int attempts,
       std::chrono::microseconds app,
       std::optional<std::chrono::microseconds> srv,
       steady_time completed)
{
  for (int i = 0; i < attempts; ++i) {
    recorder.record_attempt(app, srv, completed);
  }
}

void
scale(recorder_delta& delta, std::uint64_t factor)
{
  for (auto* latencies : { &delta.app, &delta.srv }) {
    for (auto& bucket : latencies->buckets) {
      bucket *= factor;
    }
  }
}

// An interval that ended at 14:05:00 local time.
auto
make_interval(service_type service, service_stats stats) -> interval_stats
{
  interval_stats interval{
    std::string{ client_id }, local_time(14, 5, 0), std::chrono::steady_clock::now(), {}
  };
  interval.total.services.emplace(service, std::move(stats));
  return interval;
}

// The line that follows the header.
auto
service_line(const interval_stats& interval) -> std::string
{
  const auto text = format_interval(interval);
  assert_starts_with(text, std::string{ header } + "\n", "the header comes first");
  return text.substr(header.size() + 1);
}

// The latencies of the RFC's sample line, with the maximum 1 min 48 s before the interval ended.
auto
sample_attempts() -> recorder_delta
{
  stats_recorder recorder{};
  const auto now = std::chrono::steady_clock::now();
  record(recorder, 1180, 400us, 100us, now - 200s);
  record(recorder, 19, 2100us, 400us, now - 200s);
  record(recorder, 1, 31ms, 6ms, now - 108s + 500ms);
  auto delta = recorder.harvest();
  scale(delta, 1000);
  return delta;
}

void
the_key_value_line_matches_the_rfc_sample(context& /* ctx */)
{
  service_stats stats{ sample_attempts(), {}, core::stats::connection_counts{} };
  assert_eq(service_line(make_interval(service_type::key_value, std::move(stats))),
            std::string{ "kv    n=1.2M err=0 srv/app ms p50=0.1/0.4 p99=0.4/2.1 max=6/31@14:03:12 "
                         "\xC2\xB7 connect ok=0 fail=0 \xC2\xB7 disconnect unexpected=0 closed=0" },
            "the line has the format of RFC 0087");
}

void
an_http_line_lists_nonzero_categories(context& /* ctx */)
{
  stats_recorder recorder{};
  const auto now = std::chrono::steady_clock::now();
  record(recorder, 79, 12ms, {}, now - 200s);
  record(recorder, 1, 410ms, {}, now - 200s + 500ms);
  service_stats stats{ recorder.harvest(), {}, {} };
  scale(stats.attempts, 100);
  stats.attempts.untimed_attempts = 49;
  stats.errors = { { "InternalServerFailure", 1 }, { "UnambiguousTimeout", 1200 } };
  auto interval = make_interval(service_type::query, stats);
  assert_eq(service_line(interval),
            std::string{ "query n=8.0k err=1.2k(UnambiguousTimeout=1.2k InternalServerFailure=1) "
                         "ms p50=12 p99=410 max=410@14:01:40" },
            "connection fields are absent while nothing counts connections");

  interval.total.services.at(service_type::query).connections = core::stats::connection_counts{
    12, { { "ConnectTimeout", 2 }, { "ConnectionRefused", 1 } }, 1, 12, 12
  };
  assert_contains(service_line(interval),
                  " \xC2\xB7 connect ok=12 fail=3(ConnectTimeout=2 ConnectionRefused=1) \xC2\xB7 "
                  "disconnect unexpected=1 closed=12(idle=12)",
                  "connection failures and idle closes are listed");
}

void
services_have_rfc_names_and_idle_ones_have_no_line(context& /* ctx */)
{
  interval_stats interval{ std::string{ client_id }, {}, {}, {} };
  assert_eq(format_interval(interval), std::string{ header }, "an idle interval has a header");
  interval.total.services[service_type::query];
  interval.total.services[service_type::analytics].connections.emplace();
  assert_eq(format_interval(interval), std::string{ header }, "an idle service has no line");

  for (const auto service : { service_type::key_value,
                              service_type::query,
                              service_type::analytics,
                              service_type::search,
                              service_type::view,
                              service_type::management,
                              service_type::eventing }) {
    interval.total.services[service].attempts.untimed_attempts = 999;
  }
  const auto text = format_interval(interval);
  std::size_t position = 0;
  for (const auto* line : { "\nkv    n=999 err=0 srv/app ms p50=-/- p99=-/- max=-/-\n",
                            "\nquery n=999 err=0 ms p50=- p99=- max=-\n",
                            "\nsearch n=",
                            "\nanalytics n=",
                            "\nviews n=",
                            "\nmanagement n=",
                            "\neventing n=" }) {
    const auto found = text.find(line, position);
    assert_true(found != std::string::npos, std::string{ "in order: " } + line);
    position = found + 1;
  }
}

// A harvest that races an attempt can separate a maximum from its latency.
void
a_maximum_and_its_latency_in_different_windows_are_formatted(context& /* ctx */)
{
  stats_recorder recorder{};
  record(recorder, 1, 10ms, 5ms, std::chrono::steady_clock::now());
  const service_stats whole{ recorder.harvest(), {}, {} };

  auto only_maximum = whole;
  scale(only_maximum.attempts, 0);
  assert_eq(format_interval(make_interval(service_type::key_value, only_maximum)),
            std::string{ header },
            "a maximum alone is not activity");
  only_maximum.errors = { { "UnambiguousTimeout", 1 } };
  assert_eq(service_line(make_interval(service_type::key_value, only_maximum)),
            std::string{ "kv    n=0 err=1(UnambiguousTimeout=1) srv/app ms p50=-/- p99=-/- "
                         "max=-/-" },
            "no latency is shown for zero attempts");

  auto only_server = whole;
  std::fill(only_server.attempts.app.buckets.begin(), only_server.attempts.app.buckets.end(), 0U);
  only_server.errors = only_maximum.errors;
  assert_contains(service_line(make_interval(service_type::key_value, only_server)),
                  "n=0 err=1(UnambiguousTimeout=1) srv/app ms p50=-/- p99=-/- max=-/-",
                  "no server duration is shown for zero attempts");

  auto only_latency = whole;
  only_latency.attempts.app.maximum.reset();
  only_latency.attempts.srv.maximum.reset();
  assert_contains(service_line(make_interval(service_type::key_value, only_latency)),
                  "n=1 err=0 srv/app ms p50=5/10 p99=5/10 max=-/-",
                  "a missing maximum is not shown as zero");
}

void
a_percentile_above_the_maximum_is_limited_to_the_bucket_error(context& /* ctx */)
{
  const auto line_of = [](std::chrono::microseconds latency, std::chrono::microseconds maximum) {
    stats_recorder recorder{};
    record(recorder, 1, latency, {}, std::chrono::steady_clock::now());
    service_stats stats{ recorder.harvest(), {}, {} };
    stats.attempts.app.maximum->value = maximum;
    return service_line(make_interval(service_type::query, std::move(stats)));
  };
  // 2^20 us is the lowest value of a bucket whose midpoint is 8 ms higher.
  assert_contains(line_of(1048576us, 1048576us),
                  "p50=1049 p99=1049 max=1049@",
                  "the approximation does not exceed the maximum");
  assert_contains(line_of(500ms, 20ms),
                  "p50=502 p99=502 max=20@",
                  "a latency whose maximum is in another window is shown as it is");
}

void
errors_and_retry_reasons_have_rfc_names(context& /* ctx */)
{
  using core::stats::error_name;
  assert_eq(error_name(errc::common::unambiguous_timeout), std::string{ "UnambiguousTimeout" });
  assert_eq(error_name(errc::common::request_canceled), std::string{ "RequestCanceled" });
  assert_eq(error_name(errc::network::request_cancelled), std::string{ "RequestCanceled" });
  assert_eq(error_name(errc::key_value::durable_write_re_commit_in_progress),
            std::string{ "DurableWriteReCommitInProgress" });
  assert_eq(error_name(errc::query::dml_failure), std::string{ "DmlFailure" });
  assert_eq(error_name({ 9999, core::impl::key_value_category() }),
            std::string{ "couchbase.key_value:9999" },
            "an unknown code of a known category");
  assert_eq(error_name(asio::error::eof),
            "asio.misc:" + std::to_string(static_cast<int>(asio::error::eof)),
            "an error from another library");

  using core::stats::retry_reason_name;
  assert_eq(retry_reason_name(retry_reason::key_value_not_my_vbucket),
            std::string{ "KV_NOT_MY_VBUCKET" });
  std::set<std::string> names{};
  constexpr auto last = static_cast<int>(retry_reason::views_no_active_partition);
  for (int reason = 0; reason <= last; ++reason) {
    names.insert(retry_reason_name(static_cast<retry_reason>(reason)));
  }
  assert_eq(names.size(), static_cast<std::size_t>(last) + 1, "each reason has its own name");
}

// A collector whose clocks move only when the test moves them. Nothing runs its io_context, so
// only the test ticks.
struct fixture {
  // A multiple of every interval used here.
  static constexpr system_time midnight{ std::chrono::hours{ 24 * 20000 } };

  explicit fixture(std::chrono::milliseconds interval = 5min,
                   std::int64_t sub_windows = 5,
                   system_time start = midnight)
    : wall{ start }
    , collector{ std::make_shared<periodic_stats_collector>(
        io,
        std::string{ client_id },
        options{ periodic_stats_mode::log, interval, sub_windows },
        collector_hooks{ [this] {
                          return wall;
                        },
                         [this] {
                           return steady;
                         },
                         [this](const interval_stats& stats) {
                           emitted.push_back(stats);
                           if (fail_to_emit) {
                             throw std::runtime_error("the log is full");
                           }
                         } }) }
  {
  }

  void advance(std::chrono::milliseconds by)
  {
    wall += by;
    steady += by;
  }

  auto advance_and_tick(std::chrono::milliseconds by) -> std::chrono::milliseconds
  {
    advance(by);
    return collector->tick();
  }

  asio::io_context io{};
  system_time wall;
  steady_time steady{ std::chrono::steady_clock::now() };
  bool fail_to_emit{ false };
  std::vector<interval_stats> emitted{};
  std::shared_ptr<periodic_stats_collector> collector;
};

auto
attempts(const interval_stats& stats, service_type service = service_type::key_value)
  -> std::uint64_t
{
  const auto found = stats.total.services.find(service);
  return found == stats.total.services.end() ? 0 : found->second.attempts.attempts();
}

void
windows_are_aligned_to_the_wall_clock(context& /* ctx */)
{
  fixture f{ 5min, 5, fixture::midnight + 2min + 30s + 250ms };
  f.collector->start();
  const auto recorder = f.collector->make_recorder(service_type::key_value);
  recorder->record_untimed_attempt();
  assert_eq(f.advance_and_tick(10s), 19750ms, "an early tick waits for the boundary");
  assert_eq(f.advance_and_tick(19750ms), 60s, "the second sub-window starts on a minute");
  assert_eq(f.advance_and_tick(60s), 60s, "so does the third");
  recorder->record_untimed_attempt();
  assert_true(f.emitted.empty(), "the interval is not over");
  assert_eq(f.advance_and_tick(60s), 60s, "the interval ends at a multiple of its length");
  assert_eq(f.emitted.size(), std::size_t{ 1 }, "the first interval is reported once");
  assert_eq(attempts(f.emitted[0]), std::uint64_t{ 2 }, "an interval merges its sub-windows");

  recorder->record_untimed_attempt();
  for (int i = 0; i < 4; ++i) {
    assert_eq(f.advance_and_tick(60s), 60s, "a full interval has equal sub-windows");
  }
  assert_eq(f.emitted.size(), std::size_t{ 1 }, "the second interval is not over");
  f.advance_and_tick(60s);
  assert_eq(f.emitted.size(), std::size_t{ 2 }, "the second interval is reported");
  assert_eq(attempts(f.emitted[1]), std::uint64_t{ 1 }, "it holds only its own attempts");
}

void
zero_or_one_sub_window_means_the_whole_interval(context& /* ctx */)
{
  for (const std::int64_t sub_windows : { 0, 1 }) {
    fixture f{ 10s, sub_windows };
    f.collector->start();
    assert_eq(f.advance_and_tick(10s), 10s, "the next tick ends the next interval");
    assert_eq(f.emitted.size(), std::size_t{ 1 }, "each tick reports");
  }
  fixture uneven{ 10s, 3 };
  uneven.collector->start();
  assert_eq(uneven.advance_and_tick(3333ms), 3333ms, "the second of three");
  assert_eq(uneven.advance_and_tick(3333ms), 3334ms, "the last takes the remainder");
  assert_eq(uneven.advance_and_tick(3334ms), 3333ms, "the next interval");
  assert_eq(uneven.emitted.size(), std::size_t{ 1 }, "one interval has passed");
}

void
a_wall_clock_step_does_not_stop_or_repeat_intervals(context& /* ctx */)
{
  for (const auto step : { -std::chrono::milliseconds{ 24h * 365 },
                           -std::chrono::milliseconds{ 1h },
                           -std::chrono::milliseconds{ 2min },
                           -std::chrono::milliseconds{ 20s },
                           -std::chrono::milliseconds{ 1ms },
                           std::chrono::milliseconds{ 20s },
                           std::chrono::milliseconds{ 2min },
                           std::chrono::milliseconds{ 1h } }) {
    const auto what = " after a step of " + std::to_string(step.count()) + " ms";
    fixture f{};
    f.collector->start();
    const auto recorder = f.collector->make_recorder(service_type::key_value);
    f.advance_and_tick(60s);
    f.wall += step;
    auto wait = 60000ms;
    constexpr int ticks = 30;
    for (int i = 0; i < ticks; ++i) {
      recorder->record_untimed_attempt();
      wait = f.advance_and_tick(wait);
      assert_true(wait >= 1ms && wait <= 90s, "the wait is sane" + what);
    }
    // Thirty ticks are six intervals. The step can end one early and shorten the next.
    assert_true(f.emitted.size() >= 6 && f.emitted.size() <= 8,
                "intervals keep their rate" + what + ": " + std::to_string(f.emitted.size()));
    f.collector->stop();
    std::uint64_t total = 0;
    for (const auto& interval : f.emitted) {
      total += attempts(interval);
    }
    assert_eq(total, std::uint64_t{ ticks }, "each attempt is reported once" + what);
  }
}

void
a_wall_clock_slightly_behind_the_timer_has_reached_the_boundary(context& /* ctx */)
{
  fixture f{};
  f.collector->start();
  for (int i = 0; i < 4; ++i) {
    f.advance_and_tick(60s);
  }
  f.wall -= 3ms;
  assert_eq(f.advance_and_tick(60s), 60003ms, "the next boundary is a whole sub-window away");
  assert_eq(f.emitted.size(), std::size_t{ 1 }, "the interval is reported");
  assert_eq(f.advance_and_tick(60003ms), 60s, "the sub-windows are aligned again");
  assert_eq(f.emitted.size(), std::size_t{ 1 }, "the interval is not reported twice");
}

void
a_wall_clock_that_steps_back_repeatedly_does_not_extend_an_interval(context& /* ctx */)
{
  fixture f{};
  f.collector->start();
  for (int i = 0; i < 20; ++i) {
    f.advance_and_tick(60s);
    f.wall -= 60s;
  }
  assert_true(f.emitted.size() >= 4, "an interval has at most its number of sub-windows");
}

void
a_long_interval_is_harvested_often_enough(context& /* ctx */)
{
  constexpr auto harvest_limit = std::chrono::milliseconds{ 1h };
  {
    fixture f{ 24h * 30, 1 };
    f.collector->start();
    const auto recorder = f.collector->make_recorder(service_type::key_value);
    auto wait = f.advance_and_tick(1ms);
    int ticks = 0;
    while (f.emitted.empty()) {
      assert_true(wait > 0ms && wait <= harvest_limit, "a recorder is harvested in time");
      recorder->record_untimed_attempt();
      ++ticks;
      assert_true(ticks < 1000, "the interval ends");
      wait = f.advance_and_tick(wait);
    }
    assert_eq(attempts(f.emitted[0]), static_cast<std::uint64_t>(ticks), "nothing is lost");
  }
  for (const std::int64_t sub_windows : { 1, 5 }) {
    fixture f{ std::chrono::milliseconds::max(), sub_windows };
    f.collector->start();
    const auto wait = f.advance_and_tick(1s);
    assert_true(wait > 0ms && wait <= harvest_limit, "the longest interval does not overflow");
    assert_true(f.emitted.empty(), "the interval is not over");
  }
}

void
stop_reports_the_final_interval_once(context& /* ctx */)
{
  fixture f{};
  f.collector->stop();
  assert_true(f.emitted.empty(), "a collector that was not started reports nothing");

  fixture started{};
  started.collector->start();
  const auto recorder = started.collector->make_recorder(service_type::query);
  recorder->record_untimed_attempt();
  started.collector->count_error(service_type::query, errc::common::unambiguous_timeout);
  started.collector->count_retry(retry_reason::key_value_not_my_vbucket);
  started.advance(10s);
  started.collector->stop();
  assert_eq(started.emitted.size(), std::size_t{ 1 }, "stop() reports");
  const auto& stats = started.emitted[0];
  assert_eq(attempts(stats, service_type::query), std::uint64_t{ 1 }, "with the attempts");
  assert_eq(stats.total.services.at(service_type::query).errors,
            core::stats::named_counts{ { "UnambiguousTimeout", 1 } },
            "with the errors");
  assert_eq(stats.total.retries,
            core::stats::named_counts{ { "KV_NOT_MY_VBUCKET", 1 } },
            "with the retries");
  assert_starts_with(format_interval(stats), header, "the client ID comes first");

  started.collector->stop();
  assert_eq(started.advance_and_tick(5min), 0ms, "a stopped collector does not tick");
  started.collector->count_error(service_type::query, errc::common::unambiguous_timeout);
  started.collector->count_retry(retry_reason::unknown);
  const std::weak_ptr<stats_recorder> late =
    started.collector->make_recorder(service_type::key_value);
  assert_true(late.expired(), "a recorder made after stop() is not kept");
  assert_eq(recorder.use_count(), 1L, "nor are the earlier ones");
  assert_eq(started.emitted.size(), std::size_t{ 1 }, "nothing more is reported");
}

void
silence_prevents_every_report(context& /* ctx */)
{
  fixture f{};
  f.collector->start();
  const auto recorder = f.collector->make_recorder(service_type::key_value);
  recorder->record_untimed_attempt();
  f.advance_and_tick(60s);
  f.collector->silence();
  assert_eq(f.advance_and_tick(5min), 0ms, "a silenced collector does not tick");
  f.collector->stop();
  f.collector->stop();
  assert_true(f.emitted.empty(), "nothing is reported");
  f.io.run();
}

// In a forked child, the thread that holds the mutex can be missing.
void
silence_and_stop_do_not_wait_for_a_held_mutex(context& /* ctx */)
{
  asio::io_context io{};
  std::shared_ptr<periodic_stats_collector> collector{};
  bool finished = false;
  collector = std::make_shared<periodic_stats_collector>(
    io,
    std::string{ client_id },
    options{ periodic_stats_mode::log, 10s, 1 },
    collector_hooks{ {}, {}, [&](const interval_stats& /* stats */) {
                      // This thread is inside stop() and holds the mutex.
                      auto other = std::async(std::launch::async, [&] {
                        collector->silence();
                        collector->stop();
                        static_cast<void>(collector->make_recorder(service_type::key_value));
                      });
                      finished = other.wait_for(scaled_budget(5s)) == std::future_status::ready;
                      if (!finished) {
                        std::_Exit(1);
                      }
                    } });
  collector->start();
  collector->stop();
  assert_true(finished, "the other thread did not wait");
}

void
a_released_recorder_is_harvested_once_more(context& /* ctx */)
{
  fixture f{};
  f.collector->start();
  auto recorder = f.collector->make_recorder(service_type::key_value);
  const std::weak_ptr<stats_recorder> observer = recorder;
  recorder->record_untimed_attempt();
  f.advance_and_tick(60s);
  assert_false(observer.expired(), "the collector keeps a recorder");
  recorder->record_untimed_attempt();
  recorder.reset();
  assert_false(observer.expired(), "until the next harvest");
  f.advance_and_tick(60s);
  assert_true(observer.expired(), "which drops it");
  f.collector->stop();
  assert_eq(attempts(f.emitted.at(0)), std::uint64_t{ 2 }, "its last attempts are reported");
}

// A maximum's completion time is restored from the injected clock, not from the host's.
void
a_maximum_is_timed_by_the_injected_steady_clock(context& /* ctx */)
{
  fixture f{ 5min, 1 };
  f.steady += 24h * 30;
  f.collector->start();
  const auto recorder = f.collector->make_recorder(service_type::key_value);
  const auto completed = f.steady - 500ms;
  recorder->record_attempt(42ms, {}, completed);
  f.advance_and_tick(5min);
  const auto& maximum =
    f.emitted.at(0).total.services.at(service_type::key_value).attempts.app.maximum;
  assert_true(maximum.has_value(), "the maximum is reported");
  assert_eq(std::chrono::floor<std::chrono::milliseconds>(maximum->completed.time_since_epoch()),
            std::chrono::floor<std::chrono::milliseconds>(completed.time_since_epoch()),
            "its completion time");
}

void
a_failure_to_report_does_not_stop_the_collector(context& /* ctx */)
{
  fixture f{ 10s, 1 };
  f.fail_to_emit = true;
  f.collector->start();
  const auto recorder = f.collector->make_recorder(service_type::key_value);
  recorder->record_untimed_attempt();
  assert_eq(f.advance_and_tick(10s), 10s, "the next tick is scheduled");
  recorder->record_untimed_attempt();
  f.advance_and_tick(10s);
  assert_eq(f.emitted.size(), std::size_t{ 2 }, "the next interval is reported");
  assert_eq(attempts(f.emitted[1]), std::uint64_t{ 1 }, "with its own attempts");
  f.collector->stop();
  assert_eq(f.emitted.size(), std::size_t{ 3 }, "and so is the final one");
}

void
expected_key_value_outcomes_are_not_errors(context& /* ctx */)
{
  fixture f{};
  f.collector->start();
  for (const std::error_code ec : { std::error_code{},
                                    make_error_code(errc::common::cas_mismatch),
                                    make_error_code(errc::key_value::document_not_found),
                                    make_error_code(errc::key_value::document_irretrievable),
                                    make_error_code(errc::key_value::document_exists),
                                    make_error_code(errc::key_value::document_locked),
                                    make_error_code(errc::key_value::path_not_found),
                                    make_error_code(errc::key_value::path_exists),
                                    make_error_code(errc::key_value::path_mismatch),
                                    make_error_code(errc::key_value::range_scan_completed) }) {
    f.collector->count_error(service_type::key_value, ec);
  }
  f.collector->count_error(service_type::key_value, errc::key_value::value_too_large);
  f.collector->count_error(service_type::query, errc::common::cas_mismatch);
  f.collector->stop();
  const auto& services = f.emitted.at(0).total.services;
  assert_eq(services.at(service_type::key_value).errors,
            core::stats::named_counts{ { "ValueTooLarge", 1 } },
            "only a real failure counts for key-value");
  assert_eq(services.at(service_type::query).errors,
            core::stats::named_counts{ { "CasMismatch", 1 } },
            "every error counts for an HTTP service");
}

void
a_full_error_table_counts_the_rest_as_other(context& /* ctx */)
{
  fixture f{ 10s, 1 };
  f.collector->start();
  constexpr int excess = 5;
  const auto count_all = [&] {
    for (int value = 1; value <= static_cast<int>(error_counters::capacity) + excess; ++value) {
      f.collector->count_error(service_type::query, { value, std::generic_category() });
    }
  };
  count_all();
  f.advance_and_tick(10s);
  f.collector->count_error(service_type::search, errc::common::unambiguous_timeout);
  count_all();
  f.advance_and_tick(10s);
  for (const auto& interval : f.emitted) {
    const auto& errors = interval.total.services.at(service_type::query).errors;
    assert_eq(errors.size(), error_counters::capacity + 1, "the table has its capacity");
    assert_eq(errors.at("Other"), std::uint64_t{ excess }, "the rest is not lost");
    assert_eq(errors.at("generic:1"), std::uint64_t{ 1 }, "an entry is counted per interval");
  }
  assert_eq(f.emitted.at(1).total.services.at(service_type::search).errors,
            core::stats::named_counts{ { "Other", 1 } },
            "the rest is counted for its own service");
}

void
concurrent_use_loses_and_repeats_nothing(context& /* ctx */)
{
  asio::io_context io{};
  std::atomic<std::int64_t> elapsed{ 0 };
  const auto steady_start = std::chrono::steady_clock::now();
  std::uint64_t reported_attempts = 0;
  std::map<service_type, std::uint64_t> reported_errors{};
  std::uint64_t reported_retries = 0;
  std::atomic<int> reports{ 0 };
  const auto collector = std::make_shared<periodic_stats_collector>(
    io,
    std::string{ client_id },
    options{ periodic_stats_mode::log, 10s, 5 },
    collector_hooks{ [&] {
                      return fixture::midnight + std::chrono::milliseconds{ elapsed };
                    },
                     [&] {
                       return steady_start + std::chrono::milliseconds{ elapsed };
                     },
                     [&](const interval_stats& stats) {
                       ++reports;
                       reported_attempts += attempts(stats);
                       for (const auto& [type, service] : stats.total.services) {
                         for (const auto& [name, count] : service.errors) {
                           reported_errors[type] += count;
                         }
                       }
                       for (const auto& [name, count] : stats.total.retries) {
                         reported_retries += count;
                       }
                     } });
  collector->start();

  constexpr int writers = 4;
  constexpr int rounds = 200;
  constexpr int attempts_per_round = 10;
  std::atomic_bool done{ false };
  std::atomic<int> ticks{ 0 };
  // The busy loops yield. Under Valgrind, which runs one thread at a time, a loop that does not
  // yield keeps the writers and stop() off the CPU, and the ticker retakes the tick mutex before a
  // blocked stop() acquires it.
  std::thread ticker{ [&] {
    while (!done) {
      elapsed += 2000;
      collector->tick();
      ++ticks;
      std::this_thread::yield();
    }
  } };
  std::atomic<std::uint64_t> query_errors{ 0 };
  std::atomic_bool stopping{ false };
  std::thread counter{ [&] {
    for (int recorders = 0; !done;) {
      // Made against stop() and limited, because an endless loop makes recorders faster than a tick
      // can harvest them.
      if (stopping && recorders++ < 1000) {
        static_cast<void>(collector->make_recorder(service_type::query));
      }
      // An error counted against stop() would offset a tick's loss in the lower bound.
      if (!stopping) {
        collector->count_error(service_type::query, errc::common::unambiguous_timeout);
        ++query_errors;
      }
      std::this_thread::yield();
    }
  } };
  // The ticks harvest while the counter counts, so a tick that loses an error leaves fewer reported
  // than were counted before stop(). The error count ensures the counter ran between the ticks
  // under Valgrind, which runs one thread at a time.
  const int ticks_before_counter = ticks;
  while (query_errors < 2000 || ticks < ticks_before_counter + 100) {
    std::this_thread::yield();
  }
  std::vector<std::thread> threads{};
  threads.reserve(writers);
  for (int writer = 0; writer < writers; ++writer) {
    threads.emplace_back([&] {
      for (int round = 0; round < rounds; ++round) {
        const auto recorder = collector->make_recorder(service_type::key_value);
        for (int i = 0; i < attempts_per_round; ++i) {
          recorder->record_untimed_attempt();
        }
        collector->count_error(service_type::key_value,
                               { round % 50 + 1, std::generic_category() });
        collector->count_retry(retry_reason::unknown);
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }

  // stop() runs against the ticks, against itself and against the counters.
  stopping = true;
  const auto query_errors_before_stop = query_errors.load();
  std::thread other_stop{ [&] {
    collector->stop();
  } };
  collector->stop();
  const int reports_at_stop = reports;
  other_stop.join();
  elapsed += 60000;
  assert_eq(collector->tick(), 0ms, "a stopped collector does not tick");
  done = true;
  ticker.join();
  counter.join();

  assert_eq(reports.load(), reports_at_stop, "nothing is reported after stop() returns");
  constexpr std::uint64_t total = writers * rounds;
  assert_eq(reported_attempts, total * attempts_per_round, "each attempt is reported once");
  assert_eq(reported_errors[service_type::key_value], total, "each error is reported once");
  assert_true(reported_errors[service_type::query] >= query_errors_before_stop,
              "an error counted before stop() is reported");
  assert_true(reported_errors[service_type::query] <= query_errors.load(),
              "an error is reported at most once");
  assert_eq(reported_retries, total, "each retry is reported once");
}

// The wall clock starts 5 ms before a boundary, so the timer fires at once.
void
the_timer_ticks_until_the_collector_is_stopped_or_destroyed(context& /* ctx */)
{
  asio::io_context io{};
  int reports = 0;
  const auto make = [&] {
    auto collector = std::make_shared<periodic_stats_collector>(
      io,
      std::string{ client_id },
      options{ periodic_stats_mode::log, 1h, 1 },
      collector_hooks{ [] {
                        return fixture::midnight - 5ms;
                      },
                       {},
                       [&](const interval_stats& /* stats */) {
                         ++reports;
                       } });
    collector->start();
    return collector;
  };
  auto collector = make();
  io.run_one();
  assert_eq(reports, 1, "the timer reports the interval");
  collector->stop();
  assert_eq(reports, 2, "stop() reports the final one");
  io.restart();
  io.run();
  assert_eq(reports, 2, "no timer is left after stop()");

  make().reset();
  io.restart();
  io.run();
  assert_eq(reports, 2, "a destroyed collector leaves a cancelled timer");
}

void
a_report_that_nothing_receives_is_skipped(context& /* ctx */)
{
  std::vector<std::pair<std::shared_ptr<spdlog::logger>, spdlog::level::level_enum>> levels{};
  spdlog::apply_all([&levels](const std::shared_ptr<spdlog::logger>& logger) {
    levels.emplace_back(logger, logger->level());
  });
  const auto restore = gsl::finally([&levels] {
    core::logger::unregister_log_callback();
    for (const auto& [logger, level] : levels) {
      logger->set_level(level);
    }
  });
  core::logger::set_log_levels(core::logger::level::off);

  // report() is the only reader of the wall clock in stop().
  asio::io_context io{};
  int wall_reads = 0;
  const auto wall_reads_in_stop = [&] {
    const auto collector = std::make_shared<periodic_stats_collector>(
      io,
      std::string{ client_id },
      options{ periodic_stats_mode::log, 5min, 5 },
      collector_hooks{ [&wall_reads] {
                        ++wall_reads;
                        return std::chrono::system_clock::now();
                      },
                       {},
                       {} });
    collector->start();
    wall_reads = 0;
    collector->stop();
    return wall_reads;
  };
  assert_eq(wall_reads_in_stop(), 0, "no report is built while logging is off");

  std::size_t messages = 0;
  core::logger::register_log_callback([&messages](std::string_view message, auto, auto) {
    if (message.find(header) == 0) {
      ++messages;
    }
  });
  assert_eq(wall_reads_in_stop(), 1, "a log callback receives the report at any level");
  assert_eq(messages, std::size_t{ 1 }, "in one message");
}

void
options_have_rfc_defaults_and_propagate(context& /* ctx */)
{
  const auto parse = [](const std::string& parameters) {
    return core::utils::parse_connection_string("couchbase://127.0.0.1" + parameters, {});
  };
  const auto defaults = couchbase::cluster_options{ "user", "password" }.build().periodic_stats;
  assert_true(defaults.mode == periodic_stats_mode::disabled, "disabled by default");
  assert_eq(defaults.interval, 300000ms, "five minutes");
  assert_eq(defaults.sub_windows, std::int64_t{ 5 }, "five sub-windows");

  const auto configured = parse("?periodic_stats_mode=log&periodic_stats_interval=30s");
  assert_true(configured.warnings.empty(), "both parameters are known");
  assert_true(configured.options.periodic_stats.mode == periodic_stats_mode::log,
              "the mode is parsed");
  assert_eq(configured.options.periodic_stats.interval, 30000ms, "the interval is parsed");
  core::cluster_options enabled{};
  enabled.periodic_stats.mode = periodic_stats_mode::log;
  const auto disabled = core::utils::parse_connection_string(
    "couchbase://127.0.0.1?periodic_stats_mode=disabled", enabled);
  assert_true(disabled.warnings.empty(), "disabled is a known mode");
  assert_true(disabled.options.periodic_stats.mode == periodic_stats_mode::disabled,
              "the connection string overrides the options");
  for (const std::string_view mode : { "LOUD", "collect_only" }) {
    const auto invalid = parse("?periodic_stats_mode=" + std::string{ mode });
    assert_eq(invalid.warnings.size(),
              std::size_t{ 1 },
              "an unknown mode is a warning: " + std::string{ mode });
    assert_true(invalid.options.periodic_stats.mode == periodic_stats_mode::disabled,
                "and keeps the default: " + std::string{ mode });
  }
}

auto
cluster_options_with(periodic_stats_mode mode) -> couchbase::cluster_options
{
  couchbase::cluster_options result{ "user", "password" };
  // Intervals are aligned to the epoch. This one ends in 2069, so only the final one is reported.
  result.periodic_stats().mode(mode).interval(24h * 36500);
  result.timeouts().bootstrap_timeout(scaled_budget(5s));
  result.transactions().cleanup_config().cleanup_lost_attempts(false);
  result.transactions().cleanup_config().cleanup_client_attempts(false);
  return result;
}

void
invalid_options_fail_connect(context& /* ctx */)
{
  const auto connect = [](const std::string& parameters, const couchbase::cluster_options& with) {
    auto future = couchbase::cluster::connect("couchbase://127.0.0.1:1" + parameters, with);
    assert_eq(future.wait_for(scaled_budget(10s)), std::future_status::ready, "connect() ends");
    return future.get().first.ec();
  };
  const auto with = [](std::chrono::milliseconds interval, std::int64_t sub_windows) {
    auto result = cluster_options_with(periodic_stats_mode::disabled);
    result.periodic_stats().interval(interval).sub_windows(sub_windows);
    return result;
  };
  const std::error_code invalid = errc::common::invalid_argument;
  assert_eq(connect("", with(9s, 5)), invalid, "9 s");
  assert_eq(connect("", with(9999ms, 1)), invalid, "just below the minimum");
  assert_eq(connect("", with(-1ms, 5)), invalid, "a negative interval");
  assert_eq(connect("", with(std::chrono::milliseconds::min(), 5)), invalid, "the most negative");
  assert_eq(connect("", with(5min, -1)), invalid, "a negative number of sub-windows");
  assert_eq(connect("", with(10s, 11)), invalid, "sub-windows below one second");
  for (const auto* value : { "9s", "9000", "-5s", "-60000", "0" }) {
    assert_eq(connect(std::string{ "?periodic_stats_interval=" } + value, with(5min, 5)),
              invalid,
              std::string{ "from the connection string: " } + value);
  }

  for (const std::int64_t sub_windows : { 0, 1, 10 }) {
    assert_true(core::stats::is_valid({ periodic_stats_mode::log, 10s, sub_windows }),
                "the minimum interval is valid");
  }
}

// Collects what a cluster logs about statistics.
class log_capture
{
public:
  log_capture()
  {
    core::logger::register_log_callback([this](std::string_view message, auto level, auto) {
      if (message.find("]: periodic stats") != std::string_view::npos) {
        const std::scoped_lock lock(mutex_);
        all_info_ = all_info_ && level == core::logger::level::info;
        messages_.emplace_back(message);
      }
    });
  }

  ~log_capture()
  {
    core::logger::unregister_log_callback();
  }

  log_capture(const log_capture&) = delete;
  log_capture(log_capture&&) = delete;
  auto operator=(const log_capture&) -> log_capture& = delete;
  auto operator=(log_capture&&) -> log_capture& = delete;

  [[nodiscard]] auto messages() -> std::vector<std::string>
  {
    const std::scoped_lock lock(mutex_);
    assert_true(all_info_, "statistics are logged at INFO");
    return messages_;
  }

private:
  std::mutex mutex_{};
  bool all_info_{ true };
  std::vector<std::string> messages_{};
};

auto
connect_to(const bench::fake_server& server, periodic_stats_mode mode) -> couchbase::cluster
{
  auto future = couchbase::cluster::connect(server.connection_string(), cluster_options_with(mode));
  assert_eq(future.wait_for(scaled_budget(10s)), std::future_status::ready, "connect() ends");
  auto [err, cluster] = future.get();
  assert_success(err, "connect() succeeds");
  return cluster;
}

void
a_cluster_logs_its_final_interval_before_close_completes(context& /* ctx */)
{
  const bench::fake_server server{};
  log_capture log{};
  {
    auto cluster = connect_to(server, periodic_stats_mode::log);
    assert_true(log.messages().empty(), "nothing is logged before the interval ends");
    std::promise<std::size_t> logged_at_close{};
    cluster.close([&] {
      logged_at_close.set_value(log.messages().size());
    });
    assert_eq(logged_at_close.get_future().get(), std::size_t{ 1 }, "close() reports first");
  }
  assert_eq(log.messages().size(), std::size_t{ 1 }, "destruction after close() reports nothing");
  {
    const auto cluster = connect_to(server, periodic_stats_mode::log);
  }
  assert_eq(log.messages().size(), std::size_t{ 2 }, "a cluster destroyed without close() reports");
  assert_ne(log.messages()[0], log.messages()[1], "each cluster has its own ID");
  connect_to(server, periodic_stats_mode::disabled).close().get();
  assert_eq(log.messages().size(), std::size_t{ 2 }, "the disabled mode does not log");
}

// io.run() returns only when no timer is pending.
void
a_cluster_that_fails_to_open_leaves_no_timer(context& /* ctx */)
{
  for (const auto* parameters : { "?periodic_stats_mode=log&bootstrap_timeout=200ms",
                                  "?periodic_stats_mode=log&periodic_stats_interval=1s" }) {
    asio::io_context io{};
    const core::cluster cluster{ io };
    std::error_code ec{};
    int calls = 0;
    cluster.open(core::origin{ {},
                               core::utils::parse_connection_string(
                                 std::string{ "couchbase://127.0.0.1:1" } + parameters, {}) },
                 [&ec, &calls](std::error_code result) {
                   ++calls;
                   ec = result;
                 });
    io.run_for(scaled_budget(10s));
    assert_eq(calls, 1, "open() answers once");
    assert_true(static_cast<bool>(ec), "open() fails");
    assert_true(io.stopped(), "nothing is pending");
  }
}

void
a_forked_child_reports_only_its_own_statistics([[maybe_unused]] context& ctx)
{
#if defined(_WIN32)
  skip("fork() is not available on Windows");
#elif defined(COUCHBASE_PERIODIC_STATS_TSAN)
  skip("ThreadSanitizer kills a child that starts a thread after a multithreaded fork");
#else
  const bench::fake_server server{};
  log_capture log{};
  auto cluster = connect_to(server, periodic_stats_mode::log);
  cluster.notify_fork(fork_event::prepare);
  const auto child = fork();
  if (child == 0) {
    // A hang ends the child.
    alarm(60);
    cluster.notify_fork(fork_event::child);
    if (!log.messages().empty()) {
      std::_Exit(2);
    }
    // The fake server does not exist in this process, but its listening socket does.
    cluster.close().get();
    std::_Exit(log.messages().size() == 1 ? 0 : 3);
  }
  cluster.notify_fork(fork_event::parent);
  assert_true(child > 0, "fork() succeeds");
  int status = 0;
  waitpid(child, &status, 0);
  assert_true(WIFEXITED(status), "the child exits");
  assert_eq(WEXITSTATUS(status), 0, "2: reported the parent's statistics, 3: not its own once");
  assert_true(log.messages().empty(), "the parent's interval is still open");
  cluster.close().get();
  assert_eq(log.messages().size(), std::size_t{ 1 }, "the parent reports its own");
#endif
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(the_key_value_line_matches_the_rfc_sample), {}, timeout::instant },
      { CASE(an_http_line_lists_nonzero_categories), {}, timeout::instant },
      { CASE(services_have_rfc_names_and_idle_ones_have_no_line), {}, timeout::instant },
      { CASE(a_maximum_and_its_latency_in_different_windows_are_formatted), {}, timeout::instant },
      { CASE(a_percentile_above_the_maximum_is_limited_to_the_bucket_error), {}, timeout::instant },
      { CASE(errors_and_retry_reasons_have_rfc_names), {}, timeout::instant },
      { CASE(windows_are_aligned_to_the_wall_clock), {}, timeout::instant },
      { CASE(zero_or_one_sub_window_means_the_whole_interval), {}, timeout::instant },
      { CASE(a_wall_clock_step_does_not_stop_or_repeat_intervals), {}, timeout::fast },
      { CASE(a_wall_clock_slightly_behind_the_timer_has_reached_the_boundary),
        {},
        timeout::instant },
      { CASE(a_wall_clock_that_steps_back_repeatedly_does_not_extend_an_interval),
        {},
        timeout::instant },
      { CASE(a_long_interval_is_harvested_often_enough), {}, timeout::instant },
      { CASE(stop_reports_the_final_interval_once), {}, timeout::instant },
      { CASE(silence_prevents_every_report), {}, timeout::instant },
      { CASE(silence_and_stop_do_not_wait_for_a_held_mutex), {}, timeout::network },
      { CASE(a_released_recorder_is_harvested_once_more), {}, timeout::instant },
      { CASE(a_maximum_is_timed_by_the_injected_steady_clock), {}, timeout::instant },
      { CASE(a_failure_to_report_does_not_stop_the_collector), {}, timeout::instant },
      { CASE(expected_key_value_outcomes_are_not_errors), {}, timeout::instant },
      { CASE(a_full_error_table_counts_the_rest_as_other), {}, timeout::instant },
      { CASE(concurrent_use_loses_and_repeats_nothing), {}, timeout::slow },
      { CASE(the_timer_ticks_until_the_collector_is_stopped_or_destroyed), {}, timeout::fast },
      { CASE(a_report_that_nothing_receives_is_skipped), {}, timeout::instant },
      { CASE(options_have_rfc_defaults_and_propagate), {}, timeout::instant },
      { CASE(invalid_options_fail_connect), {}, timeout::network },
      { CASE(a_cluster_logs_its_final_interval_before_close_completes), {}, timeout::network },
      { CASE(a_cluster_that_fails_to_open_leaves_no_timer), {}, timeout::network },
      { CASE(a_forked_child_reports_only_its_own_statistics), {}, timeout::network },
    },
  };
}
} // namespace couchbase::test
