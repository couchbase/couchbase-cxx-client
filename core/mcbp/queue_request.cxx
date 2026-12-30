/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2022-Present Couchbase, Inc.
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

#include "queue_request.hxx"

#include "../operation_map.hxx"
#include "core/logger/logger.hxx"
#include "core/service_type.hxx"
#include "core/stats/periodic_stats_collector.hxx"
#include "core/stats/stats_recorder.hxx"
#include "core/tracing/constants.hxx"
#include "operation_queue.hxx"
#include "queue_response.hxx"

#include <couchbase/error_codes.hxx>
#include <couchbase/tracing/request_span.hxx>

#include <spdlog/fmt/fmt.h>

#include <couchbase/fmt/retry_reason.hxx>

#include <atomic>
#include <utility>

namespace couchbase::core::mcbp
{
queue_request::queue_request(protocol::magic magic,
                             protocol::client_opcode opcode,
                             queue_callback&& callback)
  : mcbp::packet{ magic, opcode }
  , callback_{ std::move(callback) }
{
}

auto
queue_request::retry_attempts() const -> std::size_t
{
  const std::scoped_lock lock(retry_mutex_);
  return retry_count_;
}

auto
queue_request::identifier() const -> std::string
{
  return std::to_string(opaque_);
}

auto
queue_request::idempotent() const -> bool
{
  return mcbp::is_idempotent(command_);
}

auto
queue_request::retry_reasons() const -> std::set<retry_reason>
{
  const std::scoped_lock lock(retry_mutex_);
  return retry_reasons_;
}

void
queue_request::record_retry_attempt(retry_reason reason)
{
  if (stats_collector_) {
    stats_collector_->count_retry(reason);
  }
  const std::scoped_lock lock(retry_mutex_);
  ++retry_count_;
  retry_reasons_.insert(reason);
}

auto
queue_request::retries() const -> std::pair<std::size_t, std::set<retry_reason>>
{
  const std::scoped_lock lock(retry_mutex_);
  return { retry_count_, retry_reasons_ };
}

auto
queue_request::connection_info() const -> queue_request_connection_info
{
  const std::scoped_lock lock(connection_info_mutex_);
  return connection_info_;
}

auto
queue_request::is_cancelled() const -> bool
{
  return is_completed_.load();
}

namespace
{
inline void
cancel_timer(std::shared_ptr<asio::steady_timer> timer)
{
  if (auto t = std::move(timer); t) {
    t->cancel();
  }
}
} // namespace

auto
queue_request::claim_terminal(std::error_code reason,
                              bool deliver_callback,
                              std::shared_ptr<queue_response> response,
                              queue_callback& immediate_cb) -> bool
{
  {
    const std::scoped_lock lock(processing_mutex_);

    if (bool expected_state{ false };
        !is_completed_.compare_exchange_strong(expected_state, true)) {
      return false;
    }

    cancel_timer(std::move(deadline_));
    cancel_timer(std::move(retry_backoff_));

    if (auto* queued_with = queued_with_.load(); queued_with) {
      queued_with->remove(shared_from_this());
    }
    if (auto* waiting_in = waiting_in_.load(); waiting_in) {
      waiting_in->remove_request(shared_from_this());
    }

    if (deliver_callback) {
      if (active_persistent_callbacks_ > 0) {
        terminal_callback_pending_ = true;
        terminal_response_ = std::move(response);
        terminal_error_ = reason;
      } else {
        immediate_cb = std::move(callback_);
      }
    } else if (active_persistent_callbacks_ > 0) {
      clear_callback_on_idle_ = true;
    } else {
      callback_ = {};
    }
  }

  end_dispatch_span();
  count_failure(reason);
  return true;
}

auto
queue_request::internal_cancel(std::error_code reason) -> bool
{
  queue_callback unused{};
  return claim_terminal(reason, /* deliver_callback = */ false, {}, unused);
}

void
queue_request::cancel(std::error_code error)
{
  auto self = shared_from_this();
  queue_callback cb{};
  if (claim_terminal(error, /* deliver_callback = */ true, {}, cb) && cb) {
    cb({}, std::move(self), error);
  }
}

void
queue_request::set_deadline(std::shared_ptr<asio::steady_timer> timer)
{
  const std::scoped_lock lock(processing_mutex_);
  if (is_completed_.load()) {
    cancel_timer(std::move(timer));
    return;
  }
  deadline_ = std::move(timer);
}

void
queue_request::set_retry_backoff(std::shared_ptr<asio::steady_timer> timer)
{
  const std::scoped_lock lock(processing_mutex_);
  if (is_completed_.load()) {
    cancel_timer(std::move(timer));
    return;
  }
  retry_backoff_ = std::move(timer);
}

void
queue_request::set_dispatch_span(std::shared_ptr<couchbase::tracing::request_span> span,
                                 std::string peer_address,
                                 std::uint16_t peer_port,
                                 std::string server_address,
                                 std::uint16_t server_port)
{
  dispatch_attempt attempt{
    std::move(span), std::move(peer_address), peer_port, std::move(server_address), server_port,
  };
  {
    const std::scoped_lock lock(dispatch_mutex_);
    // A request completed before this attempt was traced has nothing left to end its span.
    if (!is_completed_) {
      std::swap(attempt, dispatch_attempt_);
    }
  }
  end_dispatch_span(std::move(attempt));
}

void
queue_request::record_dispatch_response(std::optional<std::chrono::microseconds> server_duration,
                                        bool final_frame)
{
  if (stats_collector_) {
    record_answer(server_duration, !persistent_ || final_frame);
  }
  dispatch_attempt attempt{};
  {
    const std::scoped_lock lock(dispatch_mutex_);
    if (!dispatch_attempt_.span) {
      return;
    }
    dispatch_attempt_.server_duration =
      dispatch_attempt_.server_duration.value_or(std::chrono::microseconds::zero()) +
      server_duration.value_or(std::chrono::microseconds::zero());
    if (!persistent_ || final_frame) {
      std::swap(attempt, dispatch_attempt_);
    }
  }
  end_dispatch_span(std::move(attempt));
}

void
queue_request::end_dispatch_span()
{
  dispatch_attempt attempt{};
  {
    const std::scoped_lock lock(dispatch_mutex_);
    std::swap(attempt, dispatch_attempt_);
  }
  end_dispatch_span(std::move(attempt));
}

void
queue_request::begin_attempt(std::shared_ptr<stats::stats_recorder> recorder)
{
  record_unanswered_attempt();
  if (is_completed_) {
    // The caller writes the request all the same.
    return recorder->record_untimed_attempt();
  }
  attempt_recorder_ = std::move(recorder);
  attempt_server_duration_.reset();
  attempt_start_ = std::chrono::steady_clock::now().time_since_epoch().count();
  if (is_completed_.load()) {
    record_unanswered_attempt();
  }
}

void
queue_request::record_answer(std::optional<std::chrono::microseconds> server_duration,
                             bool final_frame)
{
  if (server_duration) {
    attempt_server_duration_ =
      attempt_server_duration_.value_or(std::chrono::microseconds::zero()) + *server_duration;
  }
  if (!final_frame) {
    return;
  }
  if (const auto start = attempt_start_.exchange(0); start != 0) {
    const auto completed = std::chrono::steady_clock::now();
    const auto sent = std::chrono::steady_clock::duration{ start };
    std::exchange(attempt_recorder_, {})
      ->record_attempt(
        std::chrono::duration_cast<std::chrono::microseconds>(completed.time_since_epoch() - sent),
        attempt_server_duration_,
        completed);
  }
}

void
queue_request::record_unanswered_attempt()
{
  if (attempt_start_.exchange(0) != 0) {
    std::exchange(attempt_recorder_, {})->record_untimed_attempt();
  }
}

void
queue_request::count_failure(std::error_code ec)
{
  if (!stats_collector_) {
    return;
  }
  record_unanswered_attempt();
  if (ec && !error_counted_.exchange(true)) {
    stats_collector_->count_error(service_type::key_value, ec);
  }
}

void
queue_request::end_dispatch_span(dispatch_attempt attempt)
{
  const auto& span = attempt.span;
  if (!span) {
    return;
  }
  // An attempt that got no response, because it was cancelled or timed out, carries no result.
  if (attempt.server_duration.has_value() && span->uses_tags()) {
    const auto server_duration_us = static_cast<std::uint64_t>(attempt.server_duration->count());
    if (!span->try_set_dispatch_result(
          server_duration_us, attempt.peer_address, attempt.peer_port)) {
      span->add_tag(tracing::attributes::dispatch::server_duration, server_duration_us);
      span->add_tag(tracing::attributes::dispatch::peer_address, attempt.peer_address);
      span->add_tag(tracing::attributes::dispatch::peer_port, attempt.peer_port);
    }
    span->add_tag(tracing::attributes::dispatch::server_address, attempt.server_address);
    span->add_tag(tracing::attributes::dispatch::server_port, attempt.server_port);
  }
  span->end();
}

void
queue_request::try_callback(std::shared_ptr<queue_response> response, std::error_code error)
{
  auto self = shared_from_this();
  if (persistent_) {
    if (error) {
      queue_callback cb{};
      if (claim_terminal(error, /* deliver_callback = */ true, response, cb) && cb) {
        cb(std::move(response), std::move(self), error);
      }
      return;
    }

    {
      const std::scoped_lock lock(processing_mutex_);
      cancel_timer(std::move(retry_backoff_));
      if (is_completed_.load() || !callback_) {
        return;
      }
      ++active_persistent_callbacks_;
    }

    struct deferred_terminal {
      queue_callback cb{};
      std::shared_ptr<queue_response> resp{};
      std::error_code ec{};
    };

    struct persistent_callback_guard {
      std::shared_ptr<queue_request> req;
      bool finished{ false };

      [[nodiscard]] auto finish() -> deferred_terminal
      {
        finished = true;
        deferred_terminal out{};
        queue_callback discarded{};
        {
          const std::scoped_lock lock(req->processing_mutex_);
          --req->active_persistent_callbacks_;
          if (req->active_persistent_callbacks_ == 0) {
            if (req->terminal_callback_pending_) {
              req->terminal_callback_pending_ = false;
              out.cb = std::move(req->callback_);
              out.resp = std::move(req->terminal_response_);
              out.ec = req->terminal_error_;
            } else if (req->clear_callback_on_idle_) {
              req->clear_callback_on_idle_ = false;
              discarded = std::move(req->callback_);
            }
          }
        }
        return out;
      }

      ~persistent_callback_guard()
      {
        if (finished) {
          return;
        }
        // Only reached when callback_() exited via exception. Keep destructor noexcept-safe.
        auto pending = finish();
        if (pending.cb) {
          try {
            pending.cb(std::move(pending.resp), req, pending.ec);
          } catch (const std::exception& e) {
            CB_LOG_WARNING("deferred terminal callback threw during stack unwind: {}", e.what());
          } catch (...) {
            CB_LOG_WARNING("deferred terminal callback threw unknown exception during unwind");
          }
        }
      }
    };

    persistent_callback_guard guard{ self };
    callback_(std::move(response), self, error);
    // Run deferred terminal delivery outside the destructor so user exceptions propagate normally.
    auto pending = guard.finish();
    if (pending.cb) {
      pending.cb(std::move(pending.resp), self, pending.ec);
    }
    return;
  }

  queue_callback cb{};
  {
    const std::scoped_lock lock(processing_mutex_);
    if (bool expected_state{ false };
        !is_completed_.compare_exchange_strong(expected_state, true)) {
      return;
    }
    cancel_timer(std::move(deadline_));
    cancel_timer(std::move(retry_backoff_));
    cb = std::move(callback_);
  }
  end_dispatch_span();
  count_failure(error);
  if (cb) {
    cb(std::move(response), std::move(self), error);
  }
}

void
queue_request::cancel()
{
  // Try to perform the cancellation, if it succeeds, we call the callback immediately on the user's
  // behalf.
  return cancel(errc::common::request_canceled);
}

auto
queue_request::retry_strategy() const -> std::shared_ptr<couchbase::retry_strategy>
{
  return retry_strategy_;
}
} // namespace couchbase::core::mcbp
