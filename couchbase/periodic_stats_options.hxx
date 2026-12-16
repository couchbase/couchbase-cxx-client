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

#include <chrono>
#include <cstdint>

namespace couchbase
{
/**
 * Selects what the SDK does with the statistics it collects about its requests.
 *
 * @since 1.6.0
 * @uncommitted
 */
enum class periodic_stats_mode {
  /**
   * Collect statistics and log them at INFO level once per interval.
   */
  log,

  /**
   * Collect statistics without logging them.
   */
  collect_only,

  /**
   * Do not collect statistics.
   */
  disabled,
};

/**
 * Options of the periodic statistics.
 *
 * Intervals and their sub-windows are aligned to the wall clock, so the first interval is usually
 * shorter. Closing the cluster ends the last interval early.
 *
 * @since 1.6.0
 * @uncommitted
 */
class periodic_stats_options
{
public:
  static constexpr periodic_stats_mode default_mode{ periodic_stats_mode::disabled };
  static constexpr std::chrono::milliseconds default_interval{ std::chrono::minutes{ 5 } };
  static constexpr std::chrono::milliseconds minimum_interval{ std::chrono::seconds{ 10 } };
  static constexpr std::int64_t default_sub_windows{ 5 };

  /**
   * Selects whether statistics are collected and logged.
   *
   * @param mode the mode.
   * @return this options object for chaining.
   *
   * @since 1.6.0
   * @uncommitted
   */
  auto mode(periodic_stats_mode mode) -> periodic_stats_options&
  {
    mode_ = mode;
    return *this;
  }

  /**
   * Sets how often statistics are reported.
   *
   * @param interval the interval. With less than @ref minimum_interval, @ref cluster::connect()
   * fails with @ref errc::common::invalid_argument.
   * @return this options object for chaining.
   *
   * @since 1.6.0
   * @uncommitted
   */
  auto interval(std::chrono::milliseconds interval) -> periodic_stats_options&
  {
    interval_ = interval;
    return *this;
  }

  /**
   * Sets the number of sub-windows an interval is divided into.
   *
   * @param number_of_sub_windows number of sub-windows. 0 and 1 both leave the interval undivided.
   * With a negative number, or with sub-windows shorter than one second, @ref cluster::connect()
   * fails with @ref errc::common::invalid_argument.
   * @return this options object for chaining.
   *
   * @since 1.6.0
   * @uncommitted
   */
  auto sub_windows(std::int64_t number_of_sub_windows) -> periodic_stats_options&
  {
    sub_windows_ = number_of_sub_windows;
    return *this;
  }

  struct built {
    periodic_stats_mode mode{ default_mode };
    std::chrono::milliseconds interval{ default_interval };
    std::int64_t sub_windows{ default_sub_windows };
  };

  [[nodiscard]] auto build() const -> built
  {
    return {
      mode_,
      interval_,
      sub_windows_,
    };
  }

private:
  periodic_stats_mode mode_{ default_mode };
  std::chrono::milliseconds interval_{ default_interval };
  std::int64_t sub_windows_{ default_sub_windows };
};
} // namespace couchbase
