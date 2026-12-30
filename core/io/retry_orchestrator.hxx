/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-2021 Couchbase, Inc.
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

#include "core/io/steady_clock_utils.hxx"
#include "core/logger/logger.hxx"
#include "core/logger/redaction.hxx"
#include "core/protocol/client_opcode_fmt.hxx"
#include "core/stats/periodic_stats_collector.hxx"

#include <couchbase/best_effort_retry_strategy.hxx>
#include <couchbase/fmt/retry_reason.hxx>
#include <couchbase/retry_action.hxx>
#include <couchbase/retry_reason.hxx>
#include <couchbase/retry_strategy.hxx>

#include <algorithm>
#include <chrono>
#include <memory>
#include <system_error>
#include <type_traits>
#include <utility>

namespace couchbase::core::io::retry_orchestrator
{

struct retry_decision {
  enum class action {
    do_not_retry,
    retry,
    timed_out,
  };

  action kind{ action::do_not_retry };
  std::chrono::milliseconds backoff{ std::chrono::milliseconds::zero() };

  [[nodiscard]] auto should_retry() const noexcept -> bool
  {
    return kind == action::retry;
  }

  [[nodiscard]] auto is_timed_out() const noexcept -> bool
  {
    return kind == action::timed_out;
  }
};

namespace priv
{
// A command that arbitrates its own completion provides accept_retry(), which refuses a retry once
// the command has completed. Other commands schedule every accepted retry as before.
template<typename Command, typename = void>
struct has_accept_retry : std::false_type {
};

template<typename Command>
struct has_accept_retry<Command, std::void_t<decltype(std::declval<Command&>().accept_retry())>>
  : std::true_type {
};

template<class Command>
[[nodiscard]] auto
cap_duration(std::chrono::milliseconds uncapped, const std::shared_ptr<Command>& command)
  -> retry_decision
{
  const auto remaining =
    saturating_steady_remaining(command->deadline_expiry_, std::chrono::steady_clock::now());
  if (remaining <= std::chrono::steady_clock::duration::zero()) {
    return { retry_decision::action::timed_out, std::chrono::milliseconds::zero() };
  }
  if (uncapped <= std::chrono::milliseconds::zero()) {
    return { retry_decision::action::retry, std::chrono::milliseconds::zero() };
  }
  constexpr auto max_steady_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
    std::chrono::steady_clock::duration::max());
  const auto clamped_uncapped = std::min(uncapped, max_steady_ms);
  const auto remaining_ms = remaining >= max_steady_ms
                              ? max_steady_ms
                              : std::chrono::ceil<std::chrono::milliseconds>(remaining);
  return { retry_decision::action::retry, std::min(clamped_uncapped, remaining_ms) };
}

template<class Manager, class Command>
void
retry_with_duration(std::shared_ptr<Manager> manager,
                    std::shared_ptr<Command> command,
                    retry_reason reason,
                    std::chrono::milliseconds duration)
{
  if constexpr (has_accept_retry<Command>::value) {
    if (!command->accept_retry()) {
      return;
    }
  }
  command->request.retries.record_retry_attempt(reason);
  if (auto* collector = manager->stats_collector(); collector != nullptr) {
    collector->count_retry(reason);
  }
  CB_LOG_TRACE(
    R"({} retrying operation {} (duration={}ms, id="{}", vbucket_id={}, reason={}, attempts={}, last_dispatched_to="{}"))",
    manager->log_prefix(),
    decltype(command->request)::encoded_request_type::body_type::opcode,
    duration.count(),
    command->id(),
    command->request.partition,
    reason,
    command->request.retries.retry_attempts(),
    logger::system_data(command->session_ ? command->session_->remote_address() : ""));
  manager->schedule_for_retry(command, duration);
}

} // namespace priv

template<class Manager, class Command>
[[nodiscard]] auto
decide_retry(const std::shared_ptr<Manager>& manager,
             const std::shared_ptr<Command>& command,
             retry_reason reason) -> retry_decision
{
  if (always_retry(reason)) {
    return priv::cap_duration(controlled_backoff(command->request.retries.retry_attempts()),
                              command);
  }

  auto retry_strategy = command->request.retries.strategy();
  if (retry_strategy == nullptr) {
    retry_strategy = manager->default_retry_strategy();
  }
  if (retry_strategy == nullptr) {
    return {};
  }
  if (const retry_action action = retry_strategy->retry_after(command->request.retries, reason);
      action.need_to_retry()) {
    return priv::cap_duration(action.duration(), command);
  }
  return {};
}

template<class Manager, class Command>
void
maybe_retry(std::shared_ptr<Manager> manager,
            std::shared_ptr<Command> command,
            retry_reason reason,
            std::error_code ec)
{
  const auto decision = decide_retry(manager, command, reason);
  if (decision.should_retry()) {
    return priv::retry_with_duration(
      std::move(manager), std::move(command), reason, decision.backoff);
  }
  if (decision.is_timed_out()) {
    return command->cancel(retry_reason::do_not_retry, /* is_timeout = */ true);
  }

  CB_LOG_TRACE(R"({} not retrying operation {} (id="{}", reason={}, attempts={}, ec={} ({})))",
               manager->log_prefix(),
               decltype(command->request)::encoded_request_type::body_type::opcode,
               command->id(),
               reason,
               command->request.retries.retry_attempts(),
               ec.value(),
               ec.message());
  return command->invoke_handler(ec);
}

} // namespace couchbase::core::io::retry_orchestrator
