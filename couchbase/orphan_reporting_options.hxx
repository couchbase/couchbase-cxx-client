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
#include <cstddef>
#include <optional>

namespace couchbase
{
class orphan_reporting_options
{
public:
  static constexpr std::size_t default_sample_size{ 64 };
  static constexpr std::chrono::milliseconds default_emit_interval{ std::chrono::seconds{ 10 } };

  /**
   * Controls whether orphaned response reporting is enabled.
   *
   * @param enable true to enable orphaned response reporting, false to disable it.
   * @return this options object for chaining.
   *
   * @since 1.6.0
   * @committed
   */
  auto enable(bool enable) -> orphan_reporting_options&
  {
    enabled_ = enable;
    return *this;
  }

  /**
   * Sets how often orphaned responses are logged.
   *
   * @param interval emit interval in milliseconds.
   * @return this options object for chaining.
   *
   * @since 1.6.0
   * @committed
   */
  auto emit_interval(std::chrono::milliseconds interval) -> orphan_reporting_options&
  {
    emit_interval_ = interval;
    return *this;
  }

  /**
   * Sets the maximum number of orphaned responses included per report.
   *
   * @param number_of_samples maximum number of sampled orphaned responses.
   * @return this options object for chaining.
   *
   * @since 1.6.0
   * @committed
   */
  auto sample_size(std::size_t number_of_samples) -> orphan_reporting_options&
  {
    sample_size_ = number_of_samples;
    return *this;
  }

  struct built {
    bool enabled;
    std::optional<std::chrono::milliseconds> emit_interval;
    std::optional<std::size_t> sample_size;
  };

  [[nodiscard]] auto build() const -> built
  {
    return {
      enabled_,
      emit_interval_,
      sample_size_,
    };
  }

private:
  bool enabled_{ true };
  std::optional<std::chrono::milliseconds> emit_interval_{};
  std::optional<std::size_t> sample_size_{};
};
} // namespace couchbase
