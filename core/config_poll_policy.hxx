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

#include "timeout_defaults.hxx"

#include <algorithm>
#include <chrono>
#include <optional>

namespace couchbase::core
{
inline constexpr std::chrono::milliseconds rebalance_config_poll_interval{ std::chrono::seconds{
  1 } };
inline constexpr std::chrono::milliseconds min_config_fetch_timeout{ std::chrono::seconds{ 1 } };
inline constexpr std::chrono::milliseconds max_config_fetch_timeout{ std::chrono::seconds{ 5 } };

/**
 * Computes the periodic config poll interval.
 *
 * Returns `std::nullopt` when `configured_interval <= 0ms`. Otherwise returns
 * `max(configured_interval, floor)`, capped at `rebalance_config_poll_interval` while
 * `rebalancing` is true.
 */
[[nodiscard]] constexpr auto
effective_config_poll_interval(std::chrono::milliseconds configured_interval,
                               std::chrono::milliseconds floor,
                               bool rebalancing = false) noexcept
  -> std::optional<std::chrono::milliseconds>
{
  if (configured_interval <= std::chrono::milliseconds::zero()) {
    return std::nullopt;
  }
  auto interval = std::max(configured_interval, floor);
  if (rebalancing) {
    interval = std::min(interval, rebalance_config_poll_interval);
  }
  return interval;
}

/**
 * Clamps the per-node config fetch timeout to `[min_config_fetch_timeout,
 * max_config_fetch_timeout]`. Returns `min_config_fetch_timeout` when periodic polling is disabled.
 */
[[nodiscard]] constexpr auto
config_fetch_timeout(std::optional<std::chrono::milliseconds> effective_poll_interval) noexcept
  -> std::chrono::milliseconds
{
  return std::clamp(effective_poll_interval.value_or(std::chrono::milliseconds::zero()),
                    min_config_fetch_timeout,
                    max_config_fetch_timeout);
}

/**
 * Returns the follow-up poll delay: `floor` when positive, otherwise
 * `timeout_defaults::config_poll_floor`.
 */
[[nodiscard]] constexpr auto
followup_config_poll_delay(std::chrono::milliseconds floor) noexcept -> std::chrono::milliseconds
{
  return floor > std::chrono::milliseconds::zero() ? floor : timeout_defaults::config_poll_floor;
}
} // namespace couchbase::core
