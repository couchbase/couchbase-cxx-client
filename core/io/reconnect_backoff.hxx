/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2026. Couchbase, Inc.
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
#include <chrono>
#include <cstddef>
#include <random>

namespace couchbase::core::io
{
// Delay before reconnect attempt `attempt` (from 1) to a KV node, drawn uniformly in whole
// milliseconds from [d, 2d). d is 50ms for attempt 1, doubles with each further attempt and is
// capped at 4s. The jitter keeps clients that lost the node together from reconnecting in step. The
// first delay is short because a session to a healthy node is usually lost to the network path (a
// reset idle connection, a brief outage), and the next login succeeds.
inline auto
reconnect_backoff(std::size_t attempt) -> std::chrono::milliseconds
{
  constexpr std::chrono::milliseconds initial_delay{ 50 };
  constexpr std::chrono::milliseconds max_base_delay{ 4'000 };
  auto base_delay = initial_delay;
  for (std::size_t i = 1; i < attempt && base_delay < max_base_delay; ++i) {
    base_delay *= 2;
  }
  base_delay = std::min(base_delay, max_base_delay);
  static thread_local std::mt19937 jitter_engine{ std::random_device{}() };
  std::uniform_int_distribution<std::chrono::milliseconds::rep> jittered_delay(
    base_delay.count(), (2 * base_delay.count()) - 1);
  return std::chrono::milliseconds{ jittered_delay(jitter_engine) };
}

// How long a session must stay bootstrapped for its loss to restart reconnect_backoff() from the
// first attempt. Equal to the largest base delay, so a node that keeps accepting and dropping
// sessions is not reconnected to more often than about once per that delay.
inline constexpr std::chrono::seconds kv_stable_session_age{ 4 };
} // namespace couchbase::core::io
