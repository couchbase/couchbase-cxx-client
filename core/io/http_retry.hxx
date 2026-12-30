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

#include "core/io/retry_context.hxx"

#include <couchbase/best_effort_retry_strategy.hxx>
#include <couchbase/retry_action.hxx>
#include <couchbase/retry_reason.hxx>
#include <couchbase/retry_strategy.hxx>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>

namespace couchbase::core::io
{

struct http_retry_classification {
  retry_reason reason{ retry_reason::do_not_retry };
  bool avoid_current_node{ false };
};

enum class http_retry_status : std::uint8_t {
  retry,
  declined,
  deadline_expired,
};

struct http_retry_decision {
  http_retry_status status{ http_retry_status::declined };
  std::chrono::milliseconds delay{};
  std::chrono::steady_clock::time_point target{};

  [[nodiscard]] constexpr auto should_retry() const noexcept -> bool
  {
    return status == http_retry_status::retry;
  }

  [[nodiscard]] constexpr auto deadline_expired() const noexcept -> bool
  {
    return status == http_retry_status::deadline_expired;
  }
};

// Computes now + timeout without overflowing steady_clock::time_point for extreme timeouts.
[[nodiscard]] inline auto
compute_http_deadline(std::chrono::steady_clock::time_point now, std::chrono::milliseconds timeout)
  -> std::chrono::steady_clock::time_point
{
  if (timeout <= std::chrono::milliseconds::zero()) {
    return now;
  }
  const auto max_remaining = std::chrono::steady_clock::time_point::max() - now;
  const auto max_remaining_ms =
    std::chrono::duration_cast<std::chrono::milliseconds>(max_remaining);
  if (timeout >= max_remaining_ms) {
    return std::chrono::steady_clock::time_point::max();
  }
  return now + timeout;
}

// Clamps an uncapped retry backoff to [now, deadline] without overflowing steady_clock::duration
// when a strategy returns extreme values such as std::chrono::milliseconds::max(). Returns empty
// once the deadline has passed so callers complete immediately with a timeout.
[[nodiscard]] inline auto
cap_http_retry_target(std::chrono::milliseconds uncapped,
                      std::chrono::steady_clock::time_point now,
                      std::chrono::steady_clock::time_point deadline)
  -> std::optional<http_retry_decision>
{
  if (deadline <= now) {
    return std::nullopt;
  }
  if (uncapped <= std::chrono::milliseconds::zero()) {
    return http_retry_decision{ http_retry_status::retry, std::chrono::milliseconds::zero(), now };
  }
  constexpr auto max_steady_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
    std::chrono::steady_clock::duration::max());
  const auto clamped_uncapped = std::min(uncapped, max_steady_ms);
  const auto remaining = deadline - now;
  if (clamped_uncapped >= remaining) {
    const auto remaining_ms = remaining >= max_steady_ms
                                ? max_steady_ms
                                : std::chrono::ceil<std::chrono::milliseconds>(remaining);
    return http_retry_decision{ http_retry_status::retry, remaining_ms, deadline };
  }
  return http_retry_decision{ http_retry_status::retry, clamped_uncapped, now + clamped_uncapped };
}

// Consults the per-operation retry strategy (falling back to default_strategy) and caps the delay
// to deadline. Callers must hold no mutex across this call because retry_after() executes user
// code.
[[nodiscard]] inline auto
decide_http_retry(const retry_context_base& retries,
                  const std::shared_ptr<retry_strategy>& default_strategy,
                  retry_reason reason,
                  std::chrono::steady_clock::time_point deadline,
                  std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now())
  -> http_retry_decision
{
  if (reason == retry_reason::do_not_retry) {
    return { http_retry_status::declined };
  }
  std::chrono::milliseconds uncapped{};
  if (always_retry(reason)) {
    uncapped = controlled_backoff(retries.retry_attempts());
  } else {
    auto strategy = retries.strategy();
    if (strategy == nullptr) {
      strategy = default_strategy;
    }
    if (strategy == nullptr) {
      return { http_retry_status::declined };
    }
    const retry_action action = strategy->retry_after(retries, reason);
    if (!action.need_to_retry()) {
      return { http_retry_status::declined };
    }
    uncapped = action.duration();
  }
  if (auto capped = cap_http_retry_target(uncapped, now, deadline); capped.has_value()) {
    return *capped;
  }
  return { http_retry_status::deadline_expired };
}

} // namespace couchbase::core::io
