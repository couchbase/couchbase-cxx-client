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

#include "core/utils/jittered_exponential_backoff.hxx"

#include <chrono>

namespace couchbase::core::io
{
// Delays between connection attempts to a KV node that keeps failing: 50ms doubling to 4s, each
// multiplied by a random factor in [1, 2), so clients that lost the node together reconnect apart.
// The first delay is short because a session to a healthy node is usually lost to the network
// path (a reset idle connection, a brief outage), and the next login succeeds.
inline constexpr utils::jittered_exponential_backoff kv_reconnect_backoff{
  std::chrono::milliseconds{ 50 },
  std::chrono::seconds{ 4 },
  /* growth_factor */ 2.0,
  utils::jitter_window{ 1.0, 2.0 },
};

// How long a session must stay bootstrapped for its loss to restart kv_reconnect_backoff from the
// first delay. Equal to the largest base delay, so a node that keeps accepting and dropping
// sessions is not reconnected to more often than about once per that delay.
inline constexpr std::chrono::seconds kv_stable_session_age{ 4 };
} // namespace couchbase::core::io
