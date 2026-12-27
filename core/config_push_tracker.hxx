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

#include "logger/logger.hxx"
#include "topology/configuration.hxx"
#include "topology/configuration_log.hxx"
#include "utils/movable_function.hxx"

#include <asio/io_context.hpp>
#include <asio/steady_timer.hpp>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

namespace couchbase::core
{

/**
 * Computes bounded exponential backoff for brief-push config fetch retries:
 * 10 ms doubling up to 500 ms.
 */
[[nodiscard]] constexpr auto
config_push_retry_delay(std::size_t retry_attempt) noexcept -> std::chrono::milliseconds
{
  constexpr std::int64_t base_ms{ 10 };
  constexpr std::int64_t cap_ms{ 500 };
  const std::size_t shift = retry_attempt < 6U ? retry_attempt : 6U;
  const std::int64_t candidate_ms = base_ms * (std::int64_t{ 1 } << shift);
  return std::chrono::milliseconds{ candidate_ms < cap_ms ? candidate_ms : cap_ms };
}

/**
 * Pure state machine that coalesces brief cluster-map change notifications and
 * tracks bounded retries for a single target (one bucket or the cluster GCCCP
 * view). Callers serialize access under their own poll mutex.
 */
class config_push_tracker
{
public:
  using revision_id = topology::configuration::revision_id;

  static constexpr std::size_t max_retries{ 20 };

  struct pass_plan {
    bool should_run{ false };
    std::optional<revision_id> target{};
    bool unversioned{ false };
    std::uint64_t generation{ 0 };
  };

  enum class completion_kind : std::uint8_t {
    idle,
    run_now,
    retry_after,
    exhausted,
  };

  struct completion_outcome {
    completion_kind kind{ completion_kind::idle };
    std::chrono::milliseconds delay{ 0 };
    std::optional<revision_id> target{};
    std::size_t retries{ 0 };
  };

  /**
   * Records an announced push version (or std::nullopt for an unversioned push
   * such as unknown extras length). Returns true if a fetch is needed.
   */
  [[nodiscard]] auto note_push(const std::optional<revision_id>& announced,
                               const std::optional<revision_id>& current) -> bool
  {
    if (!announced.has_value()) {
      unversioned_refresh_ = true;
      return true;
    }
    if (current.has_value() && !(*current < *announced)) {
      return false;
    }
    if (target_version_.has_value() && !(*target_version_ < *announced)) {
      return false;
    }
    target_version_ = announced;
    return true;
  }

  /**
   * True when a pending versioned target exceeds @p current or an unversioned
   * refresh has been queued.
   */
  [[nodiscard]] auto has_pending(const std::optional<revision_id>& current) const -> bool
  {
    if (unversioned_refresh_) {
      return true;
    }
    return target_version_.has_value() && (!current.has_value() || *current < *target_version_);
  }

  /**
   * Snapshots the target for the next fetch pass. Clears targets already
   * covered by @p current.
   */
  [[nodiscard]] auto begin_pass(const std::optional<revision_id>& current) -> pass_plan
  {
    if (target_version_.has_value() && current.has_value() && !(*current < *target_version_)) {
      clear_versioned_target();
    }
    if (target_version_.has_value()) {
      const bool unversioned = unversioned_refresh_;
      unversioned_refresh_ = false;
      return pass_plan{ true, target_version_, unversioned, generation_ };
    }
    if (unversioned_refresh_) {
      unversioned_refresh_ = false;
      return pass_plan{ true, std::nullopt, true, generation_ };
    }
    return pass_plan{ false, std::nullopt, false, generation_ };
  }

  /**
   * Completes a pass started with @p plan against the confirmed @p current
   * revision and decides whether to idle, run immediately, back off, or forget
   * an exhausted target.
   */
  [[nodiscard]] auto finish_pass(const pass_plan& plan,
                                 const std::optional<revision_id>& current,
                                 bool unversioned_succeeded = true) -> completion_outcome
  {
    if (plan.generation != generation_) {
      return {};
    }
    if (target_version_.has_value() && current.has_value() && !(*current < *target_version_)) {
      clear_versioned_target();
    }

    // A newer target or fresh unversioned request arrived while the pass ran.
    if (target_version_.has_value() &&
        (!plan.target.has_value() || *plan.target < *target_version_)) {
      reset_retries();
      return completion_outcome{ completion_kind::run_now, {}, target_version_, 0 };
    }
    if (unversioned_refresh_) {
      return completion_outcome{ completion_kind::run_now, {}, target_version_, 0 };
    }

    if (target_version_.has_value()) {
      if (retry_target_ != target_version_ ||
          (current.has_value() && (!retry_progress_.has_value() || *retry_progress_ < *current))) {
        retry_target_ = target_version_;
        retry_progress_ = current;
        retries_ = 0;
      }
      if (retries_ >= max_retries) {
        const auto forgotten = target_version_;
        const auto total = retries_;
        clear_versioned_target();
        return completion_outcome{ completion_kind::exhausted, {}, forgotten, total };
      }
      const auto delay = config_push_retry_delay(retries_);
      ++retries_;
      return completion_outcome{ completion_kind::retry_after, delay, target_version_, retries_ };
    }

    if (plan.unversioned && !unversioned_succeeded) {
      if (retry_target_.has_value()) {
        reset_retries();
      }
      if (retries_ >= max_retries) {
        const auto total = retries_;
        reset_retries();
        return completion_outcome{ completion_kind::exhausted, {}, std::nullopt, total };
      }
      const auto delay = config_push_retry_delay(retries_);
      ++retries_;
      unversioned_refresh_ = true;
      return completion_outcome{ completion_kind::retry_after, delay, std::nullopt, retries_ };
    }

    reset_retries();
    return {};
  }

  /**
   * Clears pending targets and advances the generation so an in-flight pass
   * from before a forced rebootstrap or close cannot schedule retries.
   */
  void forget()
  {
    ++generation_;
    unversioned_refresh_ = false;
    clear_versioned_target();
  }

private:
  void clear_versioned_target()
  {
    target_version_.reset();
    reset_retries();
  }

  void reset_retries()
  {
    retry_target_.reset();
    retry_progress_.reset();
    retries_ = 0;
  }

  std::uint64_t generation_{ 0 };
  std::optional<revision_id> target_version_{};
  bool unversioned_refresh_{ false };
  std::optional<revision_id> retry_target_{};
  std::optional<revision_id> retry_progress_{};
  std::size_t retries_{ 0 };
};

/**
 * Shared push-fetch coordinator owning a config_push_tracker, its fork-safe
 * retry timer, and cancellation token. Callers invoke all methods while
 * holding their poll mutex.
 */
class config_push_coordinator
{
public:
  using revision_id = config_push_tracker::revision_id;
  using pass_plan = config_push_tracker::pass_plan;

  explicit config_push_coordinator(asio::io_context& ctx)
    : ctx_{ ctx }
  {
  }

  [[nodiscard]] auto note_push_locked(const std::optional<revision_id>& announced,
                                      const std::optional<revision_id>& current) -> bool
  {
    if (!tracker_.note_push(announced, current)) {
      return false;
    }
    cancel_retry_timer_locked();
    return true;
  }

  [[nodiscard]] auto has_pending_locked(const std::optional<revision_id>& current) const -> bool
  {
    return tracker_.has_pending(current);
  }

  [[nodiscard]] auto begin_pass_locked(const std::optional<revision_id>& current,
                                       bool from_push,
                                       std::optional<std::uint64_t> retry_token)
    -> std::optional<pass_plan>
  {
    if (retry_token.has_value() && *retry_token != retry_timer_token_) {
      return std::nullopt;
    }
    if (!from_push) {
      return pass_plan{};
    }
    cancel_retry_timer_locked();
    auto plan = tracker_.begin_pass(current);
    if (!plan.should_run) {
      return std::nullopt;
    }
    return plan;
  }

  /**
   * Processes completion of a push or periodic pass. Arms the retry timer via
   * @p on_retry_timer when backoff is needed and returns true if the caller
   * should immediately post another push-triggered fetch pass.
   */
  template<typename RetryCallback>
  [[nodiscard]] auto finish_pass_locked(const pass_plan& plan,
                                        const std::optional<revision_id>& current,
                                        bool unversioned_succeeded,
                                        std::string_view log_prefix,
                                        RetryCallback&& on_retry_timer) -> bool
  {
    if (!plan.should_run) {
      return tracker_.has_pending(current);
    }
    const auto outcome = tracker_.finish_pass(plan, current, unversioned_succeeded);
    switch (outcome.kind) {
      case config_push_tracker::completion_kind::run_now:
        return true;
      case config_push_tracker::completion_kind::retry_after: {
        CB_LOG_TRACE(R"({} retrying brief push target rev={} in {} (retry={}))",
                     log_prefix,
                     outcome.target ? topology::revision_text(*outcome.target) : "(unversioned)",
                     outcome.delay,
                     outcome.retries);
        const auto token = ++retry_timer_token_;
        if (!retry_timer_.has_value()) {
          retry_timer_.emplace(ctx_);
        }
        retry_timer_->expires_after(outcome.delay);
        retry_timer_->async_wait(
          [cb = std::forward<RetryCallback>(on_retry_timer), token](std::error_code ec) mutable {
            if (ec == asio::error::operation_aborted) {
              return;
            }
            cb(token);
          });
        return false;
      }
      case config_push_tracker::completion_kind::exhausted:
        CB_LOG_WARNING(R"({} forgetting brief push target rev={} after {} failed retries)",
                       log_prefix,
                       outcome.target ? topology::revision_text(*outcome.target) : "(unversioned)",
                       outcome.retries);
        return false;
      case config_push_tracker::completion_kind::idle:
        return false;
    }
    return false;
  }

  void forget_locked()
  {
    tracker_.forget();
    cancel_retry_timer_locked();
  }

  void close_locked()
  {
    tracker_.forget();
    ++retry_timer_token_;
    if (retry_timer_.has_value()) {
      retry_timer_->cancel();
      retry_timer_.reset();
    }
  }

private:
  void cancel_retry_timer_locked()
  {
    ++retry_timer_token_;
    if (retry_timer_.has_value()) {
      retry_timer_->cancel();
    }
  }

  asio::io_context& ctx_;
  config_push_tracker tracker_{};
  std::optional<asio::steady_timer> retry_timer_{};
  std::uint64_t retry_timer_token_{ 0 };
};

} // namespace couchbase::core
