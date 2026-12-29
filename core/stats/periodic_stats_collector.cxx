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
#include "periodic_stats_collector.hxx"

#include "core/logger/logger.hxx"

#include <couchbase/error_codes.hxx>

#include <algorithm>
#include <iterator>

namespace couchbase::core::stats
{
namespace
{
constexpr std::chrono::milliseconds minimum_sub_window{ std::chrono::seconds{ 1 } };

// stats_recorder::harvest_into() has to be called at least every 24 days, and before one bucket
// gets 2^32 increments. An hour allows more than a million of them per second.
constexpr std::chrono::milliseconds longest_wait{ std::chrono::hours{ 1 } };

// A key is nonzero: | 1 | service | category index | value (32 bits) |
constexpr std::uint64_t used_bit = std::uint64_t{ 1 } << 63U;
constexpr std::uint64_t service_shift = 48;
constexpr std::uint64_t category_shift = 32;

auto
is_expected_outcome(std::error_code ec) noexcept -> bool
{
  if (ec == errc::common::cas_mismatch) {
    return true;
  }
  if (ec.category() != core::impl::key_value_category()) {
    return false;
  }
  switch (static_cast<errc::key_value>(ec.value())) {
    case errc::key_value::document_not_found:
    case errc::key_value::document_irretrievable:
    case errc::key_value::document_exists:
    case errc::key_value::document_locked:
    case errc::key_value::path_not_found:
    case errc::key_value::path_exists:
    case errc::key_value::path_mismatch:
    // The normal end of a scan.
    case errc::key_value::range_scan_completed:
      return true;
    default:
      return false;
  }
}
} // namespace

auto
is_valid(const periodic_stats_options::built& options) -> bool
{
  return options.interval >= periodic_stats_options::minimum_interval && options.sub_windows >= 0 &&
         options.interval / std::max<std::int64_t>(options.sub_windows, 1) >= minimum_sub_window;
}

auto
error_counters::find(service_type service, std::error_code ec) noexcept
  -> std::atomic<std::uint64_t>&
{
  auto& other = other_[static_cast<std::size_t>(service)];

  std::size_t category = 0;
  for (; category < categories_.size(); ++category) {
    const auto* current = categories_[category].load(std::memory_order_relaxed);
    if (current == nullptr && categories_[category].compare_exchange_strong(
                                current, &ec.category(), std::memory_order_relaxed)) {
      break;
    }
    if (current == &ec.category()) {
      break;
    }
  }
  if (category == categories_.size()) {
    return other;
  }

  const std::uint64_t category_index = category;
  const auto key = used_bit | (static_cast<std::uint64_t>(service) << service_shift) |
                   (category_index << category_shift) | static_cast<std::uint32_t>(ec.value());
  for (auto& entry : entries_) {
    auto current = entry.key.load(std::memory_order_relaxed);
    // Release: harvest() reads the category after it has read the key.
    if (current == 0 && entry.key.compare_exchange_strong(
                          current, key, std::memory_order_release, std::memory_order_relaxed)) {
      return entry.count;
    }
    if (current == key) {
      return entry.count;
    }
  }
  return other;
}

void
error_counters::count(service_type service, std::error_code ec) noexcept
{
  find(service, ec).fetch_add(1, std::memory_order_relaxed);
}

void
error_counters::harvest(stats_window& window)
{
  for (auto& entry : entries_) {
    const auto key = entry.key.load(std::memory_order_acquire);
    if (key == 0) {
      break;
    }
    const auto count = entry.count.exchange(0, std::memory_order_relaxed);
    if (count == 0) {
      continue;
    }
    const auto service = static_cast<service_type>((key & ~used_bit) >> service_shift);
    const auto category = static_cast<std::uint16_t>(key >> category_shift);
    const std::error_code ec{
      static_cast<int>(static_cast<std::uint32_t>(key)),
      *categories_[category].load(std::memory_order_relaxed),
    };
    window.services[service].errors[error_name(ec)] += count;
  }
  for (std::size_t service = 0; service < other_.size(); ++service) {
    if (const auto count = other_[service].exchange(0, std::memory_order_relaxed); count != 0) {
      window.services[static_cast<service_type>(service)].errors["Other"] += count;
    }
  }
}

periodic_stats_collector::periodic_stats_collector(asio::io_context& ctx,
                                                   std::string client_id,
                                                   const periodic_stats_options::built& options,
                                                   collector_hooks hooks)
  : ctx_{ ctx }
  , client_id_{ std::move(client_id) }
  , interval_{ options.interval }
  , sub_windows_{ std::max<std::int64_t>(options.sub_windows, 1) }
  , sub_window_{ interval_ / sub_windows_ }
  , hooks_{ std::move(hooks) }
{
}

auto
periodic_stats_collector::make_recorder(service_type service) -> std::shared_ptr<stats_recorder>
{
  auto recorder = std::make_shared<stats_recorder>();
  if (silenced_) {
    return recorder;
  }
  const std::scoped_lock lock(recorders_mutex_);
  if (!stopped_) {
    recorders_.emplace_back(service, recorder);
  }
  return recorder;
}

void
periodic_stats_collector::count_retry(retry_reason reason) noexcept
{
  retries_[static_cast<std::size_t>(reason)].fetch_add(1, std::memory_order_relaxed);
}

void
periodic_stats_collector::count_error(service_type service, std::error_code ec) noexcept
{
  if (!ec || (service == service_type::key_value && is_expected_outcome(ec))) {
    return;
  }
  errors_.count(service, ec);
}

void
periodic_stats_collector::start()
{
  const std::scoped_lock lock(tick_mutex_);
  const auto now = std::chrono::floor<milliseconds>(wall_now());
  open_interval(now);
  open_window(now, now, steady_now());
  timer_ = std::make_unique<asio::steady_timer>(ctx_);
  static_cast<void>(schedule(milliseconds::zero()));
}

void
periodic_stats_collector::stop()
{
  if (silenced_) {
    // Without waiting: the holder of the mutex may not exist in this process.
    if (const std::unique_lock lock(tick_mutex_, std::try_to_lock); lock.owns_lock()) {
      timer_.reset();
    }
    return;
  }
  const std::scoped_lock lock(tick_mutex_);
  if (!timer_) {
    return;
  }
  timer_.reset();
  collect(true, true);
  // Also when the last harvest failed.
  const std::scoped_lock recorders_lock(recorders_mutex_);
  stopped_ = true;
  recorders_.clear();
}

void
periodic_stats_collector::silence() noexcept
{
  silenced_ = true;
}

auto
periodic_stats_collector::tick() -> std::chrono::milliseconds
{
  if (silenced_) {
    return milliseconds::zero();
  }
  const std::scoped_lock lock(tick_mutex_);
  if (!timer_) {
    return milliseconds::zero();
  }
  const auto steady = steady_now();
  const auto elapsed = std::chrono::floor<milliseconds>(steady - window_opened_);
  if (elapsed < window_length_) {
    collect(false, false);
    return schedule(elapsed);
  }

  // The steady clock ends a sub-window, so a step of the wall clock neither delays nor repeats it.
  // The wall clock can then be slightly before the boundary, which counts as reached.
  const auto now = std::chrono::floor<milliseconds>(wall_now());
  const bool early = now < window_end_ && window_end_ - now <= sub_window_ / 2;
  const auto reached = early ? window_end_ : now;
  // The number of sub-windows is limited as well, because the wall clock can step back within the
  // interval.
  const bool interval_over = reached < interval_start_ || reached >= interval_end_ ||
                             static_cast<std::int64_t>(windows_.size()) + 1 >= sub_windows_;
  if (interval_over) {
    open_interval(reached);
  }
  open_window(reached, now, steady);
  collect(true, interval_over);
  return schedule(milliseconds::zero());
}

auto
periodic_stats_collector::wall_now() const -> std::chrono::system_clock::time_point
{
  return hooks_.wall_clock ? hooks_.wall_clock() : std::chrono::system_clock::now();
}

auto
periodic_stats_collector::steady_now() const -> std::chrono::steady_clock::time_point
{
  return hooks_.steady_clock ? hooks_.steady_clock() : std::chrono::steady_clock::now();
}

void
periodic_stats_collector::open_interval(wall_time from)
{
  interval_start_ = from - (from.time_since_epoch() % interval_);
  interval_end_ = interval_start_ + interval_;
}

void
periodic_stats_collector::open_window(wall_time from,
                                      wall_time now,
                                      std::chrono::steady_clock::time_point steady)
{
  // The last sub-window also takes the remainder of the division.
  const auto next = ((from - interval_start_) / sub_window_) + 1;
  window_end_ = next < sub_windows_ ? interval_start_ + (sub_window_ * next) : interval_end_;
  window_opened_ = steady;
  window_length_ = window_end_ - now;
}

auto
periodic_stats_collector::schedule(milliseconds elapsed) -> milliseconds
{
  const auto wait = std::min(window_length_ - elapsed, longest_wait);
  timer_->expires_after(wait);
  timer_->async_wait([weak_self = weak_from_this()](std::error_code ec) {
    if (ec == asio::error::operation_aborted) {
      return;
    }
    if (const auto self = weak_self.lock()) {
      self->tick();
    }
  });
  return wait;
}

// A failed report loses its interval. A failed harvest loses at most the counter it was reading:
// what it had read before stays in window_, what it had not reached stays where it is, and the next
// successful collect() reports both. After the one in stop() there is no next one.
void
periodic_stats_collector::collect(bool window_over, bool interval_over) noexcept
{
  try {
    harvest();
    if (window_over) {
      windows_.push_back(std::exchange(window_, {}));
    }
    if (interval_over) {
      report(std::exchange(windows_, {}));
    }
  } catch (...) { // NOLINT(bugprone-empty-catch)
  }
}

void
periodic_stats_collector::harvest()
{
  for (std::size_t reason = 0; reason < retries_.size(); ++reason) {
    if (const auto count = retries_[reason].exchange(0, std::memory_order_relaxed); count != 0) {
      window_.retries[retry_reason_name(static_cast<retry_reason>(reason))] += count;
    }
  }
  errors_.harvest(window_);

  const auto now = steady_now();
  decltype(recorders_) recorders{};
  {
    const std::scoped_lock lock(recorders_mutex_);
    recorders.swap(recorders_);
  }
  const auto put_back = [&] {
    const std::scoped_lock lock(recorders_mutex_);
    recorders_.splice(recorders_.begin(), recorders);
  };
  try {
    for (auto it = recorders.begin(); it != recorders.end();) {
      auto& [service, recorder] = *it;
      const bool released = recorder.use_count() == 1;
      // use_count() is a relaxed read. The fence orders this harvest after everything that the last
      // owner recorded, so nothing is left in a recorder that is dropped.
      std::atomic_thread_fence(std::memory_order_acquire);
      recorder->harvest_into(window_.services[service].attempts, now);
      it = released ? recorders.erase(it) : std::next(it);
    }
  } catch (...) {
    put_back();
    throw;
  }
  put_back();
}

void
periodic_stats_collector::report(const std::vector<stats_window>& windows) const
{
  if (!hooks_.emit && !logger::should_log(logger::level::info) && !logger::has_custom_callback()) {
    return;
  }
  interval_stats interval{ client_id_, wall_now(), steady_now(), {} };
  for (const auto& window : windows) {
    interval.total.merge(window);
  }
  if (hooks_.emit) {
    return hooks_.emit(interval);
  }
  // One record, so that the lines of two clusters cannot interleave.
  const auto message = format_interval(interval);
  CB_LOG_INFO_RAW(message);
}
} // namespace couchbase::core::stats
