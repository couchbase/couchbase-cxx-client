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

#include "core/utils/movable_function.hxx"

#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/steady_timer.hpp>

#include <memory>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

namespace couchbase::core::io
{

class http_session_manager;

// Generation-tracked retry wait owned jointly by the waiting operation and http_session_manager.
// All timer operations and completion state transitions serialize under mutex_ so concurrent
// operation cancel(), manager close(), and timer expiry never race on steady_timer or invoke
// on_complete_ more than once.
class http_retry_wait : public std::enable_shared_from_this<http_retry_wait>
{
public:
  using callback_type = utils::movable_function<void(bool closed)>;

  http_retry_wait(asio::io_context& ctx, callback_type on_complete)
    : ctx_(ctx)
    , on_complete_(std::move(on_complete))
  {
  }

  // Cancels a pending wait from the owning operation (cancel() or deadline expiry). Returns true
  // when this call claimed and suppressed on_complete_; the caller completes the operation itself.
  auto cancel() -> bool
  {
    callback_type dropped{};
    std::vector<utils::movable_function<void()>> drain_waiters{};
    {
      const std::scoped_lock lock(mutex_);
      if (completed_) {
        return false;
      }
      completed_ = true;
      drained_ = true;
      if (timer_.has_value()) {
        timer_->cancel();
        timer_.reset();
      }
      dropped = std::move(on_complete_);
      drain_waiters = std::exchange(on_drained_, {});
    }
    for (auto& fn : drain_waiters) {
      asio::post(ctx_, std::move(fn));
    }
    return true;
  }

private:
  friend class http_session_manager;

  // Claims on_complete_ for http_session_manager::close() when not yet completed, or attaches
  // on_in_flight_drained when the expiry callback already set completed_ and is still executing.
  // Returns true when close() must wait for one completion before signalling on_stopped.
  auto close_or_await_drain(callback_type& claimed_cb,
                            utils::movable_function<void()> on_in_flight_drained) -> bool
  {
    const std::scoped_lock lock(mutex_);
    if (!completed_) {
      completed_ = true;
      if (timer_.has_value()) {
        timer_->cancel();
        timer_.reset();
      }
      claimed_cb = std::move(on_complete_);
      if (claimed_cb) {
        return true;
      }
      drained_ = true;
      return false;
    }
    if (!drained_) {
      on_drained_.push_back(std::move(on_in_flight_drained));
      return true;
    }
    return false;
  }

  void finish_drain()
  {
    std::vector<utils::movable_function<void()>> waiters{};
    {
      const std::scoped_lock lock(mutex_);
      drained_ = true;
      waiters = std::exchange(on_drained_, {});
    }
    for (auto& fn : waiters) {
      asio::post(ctx_, std::move(fn));
    }
  }

  asio::io_context& ctx_;
  std::mutex mutex_{};
  std::optional<asio::steady_timer> timer_{};
  callback_type on_complete_{};
  bool completed_{ false };
  bool drained_{ false };
  std::vector<utils::movable_function<void()>> on_drained_{};
};

} // namespace couchbase::core::io
