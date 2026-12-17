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

#include "core/service_type.hxx"
#include "stats_formatter.hxx"
#include "stats_recorder.hxx"

#include <couchbase/periodic_stats_options.hxx>
#include <couchbase/retry_reason.hxx>

#include <asio/io_context.hpp>
#include <asio/steady_timer.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

namespace couchbase::core::stats
{
// False when the interval is below the minimum, the number of sub-windows is negative, or a
// sub-window is shorter than one second.
[[nodiscard]] auto
is_valid(const periodic_stats_options::built& options) -> bool;

// Counts errors by service and code in a fixed table. count() may be called from any thread. It
// does not lock, allocate or throw.
class error_counters
{
public:
  // Distinct pairs of service and code. An error that finds no room counts as "Other".
  static constexpr std::size_t capacity = 128;

  void count(service_type service, std::error_code ec) noexcept;
  // Adds what was counted since the previous call. Only one thread may harvest at a time.
  void harvest(stats_window& window);

private:
  struct entry {
    // Zero when free. Once set, it never changes.
    std::atomic<std::uint64_t> key{ 0 };
    std::atomic<std::uint64_t> count{ 0 };
  };

  static constexpr std::size_t category_capacity = 32;
  static constexpr std::size_t service_count = static_cast<std::size_t>(service_type::eventing) + 1;

  [[nodiscard]] auto find(service_type service, std::error_code ec) noexcept
    -> std::atomic<std::uint64_t>&;

  static_assert(std::atomic<std::uint64_t>::is_always_lock_free);
  static_assert(std::atomic<const std::error_category*>::is_always_lock_free);

  // A key holds an index into this array. Once set, an element never changes.
  std::array<std::atomic<const std::error_category*>, category_capacity> categories_{};
  std::array<entry, capacity> entries_{};
  std::array<std::atomic<std::uint64_t>, service_count> other_{};
};

// Replaces what the collector reads and writes. An empty member selects the default.
struct collector_hooks {
  std::function<std::chrono::system_clock::time_point()> wall_clock{};
  // Also the time base against which recorded completion times are restored, so the completion
  // times passed to the recorders must be read from this clock.
  std::function<std::chrono::steady_clock::time_point()> steady_clock{};
  // Receives each interval. The default logs it at INFO, unless the mode is collect_only.
  std::function<void(const interval_stats&)> emit{};
};

// Collects the statistics of one cluster and reports them once per interval. Must be owned by a
// std::shared_ptr. The io_context must outlive the timer, which exists from start() to stop().
class periodic_stats_collector : public std::enable_shared_from_this<periodic_stats_collector>
{
public:
  // options must satisfy is_valid().
  periodic_stats_collector(asio::io_context& ctx,
                           std::string client_id,
                           const periodic_stats_options::built& options,
                           collector_hooks hooks = {});

  // The collector harvests the recorder until the caller releases it. After stop() or silence() the
  // recorder works, but nothing reads it.
  [[nodiscard]] auto make_recorder(service_type service) -> std::shared_ptr<stats_recorder>;

  // These may be called from any thread at any time. They do not lock or allocate.
  void count_retry(retry_reason reason) noexcept;
  // Ignores success, and the key-value outcomes that RFC 0087 does not regard as errors.
  void count_error(service_type service, std::error_code ec) noexcept;

  // Called once.
  void start();
  // Waits for a running tick, then reports the final interval. Only the first call after start()
  // reports.
  void stop();
  // For a forked child: nothing is reported from now on, also not by stop(). Takes no lock, because
  // a thread that exists only in the parent can hold it.
  void silence() noexcept;

  // Called by the timer. Harvests, reports the interval if it is over, and schedules the next tick.
  // Returns the time until then, or zero when the collector is not running.
  auto tick() -> std::chrono::milliseconds;

private:
  using milliseconds = std::chrono::milliseconds;
  using wall_time = std::chrono::time_point<std::chrono::system_clock, milliseconds>;

  static constexpr std::size_t retry_reason_count =
    static_cast<std::size_t>(retry_reason::views_no_active_partition) + 1;

  [[nodiscard]] auto wall_now() const -> std::chrono::system_clock::time_point;
  [[nodiscard]] auto steady_now() const -> std::chrono::steady_clock::time_point;

  // These are called with tick_mutex_ held.
  void open_interval(wall_time from);
  void open_window(wall_time from, wall_time now, std::chrono::steady_clock::time_point steady);
  [[nodiscard]] auto schedule(milliseconds elapsed) -> milliseconds;
  void collect(bool window_over, bool interval_over) noexcept;
  void harvest();
  void report(const std::vector<stats_window>& windows) const;

  asio::io_context& ctx_;
  const std::string client_id_;
  const periodic_stats_mode mode_;
  const milliseconds interval_;
  const std::int64_t sub_windows_;
  const milliseconds sub_window_;
  const collector_hooks hooks_;

  std::atomic_bool silenced_{ false };
  std::array<std::atomic<std::uint64_t>, retry_reason_count> retries_{};
  error_counters errors_{};

  // Guards the two members below. Taken after tick_mutex_, and never held while a recorder is read,
  // because a session is created under a lock that requests wait for. harvest() empties the list in
  // the meantime. A list, so that nothing is allocated when it is put back.
  std::mutex recorders_mutex_{};
  std::list<std::pair<service_type, std::shared_ptr<stats_recorder>>> recorders_{};
  bool stopped_{ false };

  // Serialises start(), tick() and stop(), and guards the members below.
  std::mutex tick_mutex_{};
  std::unique_ptr<asio::steady_timer> timer_{};
  wall_time interval_start_{};
  wall_time interval_end_{};
  wall_time window_end_{};
  std::chrono::steady_clock::time_point window_opened_{};
  milliseconds window_length_{};
  // The finished sub-windows of the current interval, and the one being filled.
  std::vector<stats_window> windows_{};
  stats_window window_{};
};
} // namespace couchbase::core::stats
