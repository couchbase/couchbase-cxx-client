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

#include "core/utils/jittered_exponential_backoff.hxx"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <map>
#include <memory>
#include <optional>
#include <string>

namespace couchbase::core::io
{
// When each KV node of a bucket may be connected to again. A session lost before it has been
// bootstrapped for stable_session_age counts as a consecutive failure of its node, so a node that
// accepts logins and then drops the sessions is paced like a node that refuses them. A session
// that stayed up that long restarts its node's count.
//
// Not thread-safe: the owner serialises calls.
class reconnect_schedule
{
public:
  using clock = std::chrono::steady_clock;

  reconnect_schedule(utils::jittered_exponential_backoff backoff,
                     clock::duration stable_session_age)
    : backoff_{ backoff }
    , stable_session_age_{ stable_session_age }
  {
  }

  // The earliest time a session to `address` may start. Not in the future for a node that has no
  // recorded loss, or whose delay has passed.
  [[nodiscard]] auto not_before(const std::string& address) const -> clock::time_point
  {
    const auto it = nodes_.find(address);
    return it == nodes_.end() ? clock::time_point{} : it->second.not_before;
  }

  void session_bootstrapped(const std::string& address, clock::time_point now)
  {
    nodes_[address].bootstrapped_at = now;
  }

  // Records the loss of the session to `address` and returns when the next one may start.
  auto session_lost(const std::string& address, clock::time_point now) -> clock::time_point
  {
    auto& node = nodes_[address];
    if (node.bootstrapped_at && now - *node.bootstrapped_at >= stable_session_age_) {
      node.consecutive_failures = 0;
    }
    node.bootstrapped_at.reset();
    node.not_before = now + backoff_(node.consecutive_failures++);
    return node.not_before;
  }

  // The number of connection attempts to `address` since its connection was last ready. The
  // sessions to the address share it, so the count continues when one session replaces another.
  auto connect_attempts(const std::string& address) -> std::shared_ptr<std::atomic<std::size_t>>
  {
    return nodes_[address].connect_attempts;
  }

private:
  struct node_state {
    std::shared_ptr<std::atomic<std::size_t>> connect_attempts{
      std::make_shared<std::atomic<std::size_t>>(0)
    };
    std::size_t consecutive_failures{ 0 };
    clock::time_point not_before{};
    // Set while the node's current session is bootstrapped.
    std::optional<clock::time_point> bootstrapped_at{};
  };

  utils::jittered_exponential_backoff backoff_;
  clock::duration stable_session_age_;
  std::map<std::string, node_state> nodes_{};
};
} // namespace couchbase::core::io
