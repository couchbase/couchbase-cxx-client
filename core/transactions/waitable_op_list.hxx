/*
 *     Copyright 2021-Present Couchbase, Inc.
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
#include "internal/logging.hxx"

#include <asio/any_io_executor.hpp>
#include <asio/post.hpp>

#include <cassert>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

namespace couchbase::core::transactions
{

class async_operation_conflict : public std::runtime_error
{
public:
  async_operation_conflict(const std::string& msg)
    : std::runtime_error(msg)
  {
  }
};
struct attempt_mode {
  enum class modes {
    KV,
    QUERY
  };
  modes mode;
  std::string query_node;

  attempt_mode()
    : mode(modes::KV)
  {
  }

  auto is_query() const -> bool
  {
    return mode == modes::QUERY;
  }
};

class waitable_op_list
{
public:
  waitable_op_list()
    : count_(0)
    , allow_ops_(true)
    , mode_()
    , in_flight_(0)
  {
  }

  explicit waitable_op_list(asio::any_io_executor executor)
    : count_(0)
    , allow_ops_(true)
    , mode_()
    , in_flight_(0)
    , executor_(std::move(executor))
  {
  }

  void increment_ops()
  {
    change_count(1);
  }
  void decrement_ops()
  {
    change_count(-1);
  }
  void wait_and_block_ops()
  {
    std::unique_lock<std::mutex> lock(mutex_);
    cv_ops_.wait(lock, [this]() {
      return (0 == count_);
    });
    allow_ops_ = false;
  }
  template<typename Handler>
  void wait_and_block_ops(Handler&& cb)
  {
    bool ready{ false };
    {
      const std::scoped_lock lock(mutex_);
      if (0 == count_) {
        allow_ops_ = false;
        ready = true;
      } else {
        // Keep allow_ops_ true while count_ > 0 so callbacks of in-flight ops can chain work.
        drain_waiters_.emplace_back(std::forward<Handler>(cb));
      }
    }
    if (ready) {
      std::forward<Handler>(cb)();
    }
  }
  // Peek at whether query mode has already been entered. Briefly acquires mutex_ and returns
  // immediately. Used by invariant checks ensuring a KV mutation is never staged once query mode
  // is entered.
  auto query_mode_entered() const -> bool
  {
    const std::scoped_lock lock(mutex_);
    return mode_.mode == attempt_mode::modes::QUERY;
  }
  auto get_mode() -> attempt_mode
  {
    std::unique_lock<std::mutex> lock(mutex_);
    if (mode_.mode == attempt_mode::modes::KV) {
      return attempt_mode{};
    }
    if (!mode_.query_node.empty()) {
      return mode_;
    }
    cv_query_.wait(lock, [this]() {
      return mode_.mode == attempt_mode::modes::KV || !mode_.query_node.empty();
    });
    if (mode_.mode == attempt_mode::modes::KV) {
      return attempt_mode{};
    }
    return mode_;
  }
  template<typename Handler>
  void get_mode(Handler&& cb)
  {
    attempt_mode ready_mode{};
    bool ready{ false };
    {
      const std::scoped_lock lock(mutex_);
      if (mode_.mode == attempt_mode::modes::KV) {
        ready = true;
      } else if (!mode_.query_node.empty()) {
        ready_mode = mode_;
        ready = true;
      } else {
        mode_waiters_.emplace_back(std::forward<Handler>(cb));
      }
    }
    if (ready) {
      std::forward<Handler>(cb)(std::move(ready_mode));
    }
  }

  template<typename BeginWorkHandler, typename DoQueryHandler>
  void set_query_mode(BeginWorkHandler&& begin_work_cb, DoQueryHandler&& cb)
  {
    utils::movable_function<void()> ready_cb;
    bool wake_queued_waiter{ false };
    {
      const std::scoped_lock lock(mutex_);
      // Called within an op counted by increment_ops(); release this op's in_flight_ slot until it
      // is granted permission to run.
      in_flight_--;
      assert(in_flight_ >= 0);
      wake_queued_waiter = !query_mode_waiters_.empty();
      query_mode_waiters_.push_back(query_mode_waiter{
        std::forward<BeginWorkHandler>(begin_work_cb), std::forward<DoQueryHandler>(cb) });
      ready_cb = pop_ready_query_waiter_locked();
    }
    if (ready_cb) {
      if (wake_queued_waiter) {
        dispatch_waiter(std::move(ready_cb));
      } else {
        ready_cb();
      }
    }
  }
  void reset_query_mode()
  {
    std::deque<utils::movable_function<void(attempt_mode)>> ready_mode_waiters;
    utils::movable_function<void()> ready_query_cb;
    {
      const std::scoped_lock lock(mutex_);
      mode_.mode = attempt_mode::modes::KV;
      mode_.query_node.clear();
      ready_mode_waiters.swap(mode_waiters_);
      cv_query_.notify_all();
      ready_query_cb = pop_ready_query_waiter_locked();
    }
    for (auto& cb : ready_mode_waiters) {
      dispatch_waiter([cb = std::move(cb)]() mutable {
        cb(attempt_mode{});
      });
    }
    dispatch_waiter(std::move(ready_query_cb));
  }

  void set_query_node(const std::string& node)
  {
    attempt_mode ready_mode{};
    std::deque<utils::movable_function<void(attempt_mode)>> ready_mode_waiters;
    utils::movable_function<void()> ready_query_cb;
    {
      const std::scoped_lock lock(mutex_);
      assert(mode_.mode == attempt_mode::modes::QUERY);
      mode_.query_node = node;
      ready_mode = mode_;
      ready_mode_waiters.swap(mode_waiters_);
      cv_query_.notify_all();
      ready_query_cb = pop_ready_query_waiter_locked();
    }
    for (auto& cb : ready_mode_waiters) {
      dispatch_waiter([cb = std::move(cb), ready_mode]() mutable {
        cb(ready_mode);
      });
    }
    dispatch_waiter(std::move(ready_query_cb));
  }
  void decrement_in_flight()
  {
    utils::movable_function<void()> ready_cb;
    {
      const std::scoped_lock lock(mutex_);
      in_flight_--;
      CB_TXN_LOG_TRACE("in_flight decremented to {}", in_flight_);
      assert(in_flight_ >= 0);
      ready_cb = pop_ready_query_waiter_locked();
    }
    dispatch_waiter(std::move(ready_cb));
  }

private:
  struct query_mode_waiter {
    utils::movable_function<void()> begin_work_cb;
    utils::movable_function<void()> do_query_cb;
  };

  auto pop_ready_query_waiter_locked() -> utils::movable_function<void()>
  {
    if (query_mode_waiters_.empty() || in_flight_ != 0) {
      return {};
    }
    if (mode_.mode == attempt_mode::modes::KV) {
      auto waiter = std::move(query_mode_waiters_.front());
      query_mode_waiters_.pop_front();
      CB_TXN_LOG_TRACE("set_query_mode: in_flight ops = 0, setting mode to query");
      mode_.mode = attempt_mode::modes::QUERY;
      mode_.query_node.clear();
      in_flight_++;
      return std::move(waiter.begin_work_cb);
    }
    if (mode_.query_node.empty()) {
      return {};
    }
    auto waiter = std::move(query_mode_waiters_.front());
    query_mode_waiters_.pop_front();
    in_flight_++;
    CB_TXN_LOG_TRACE("set_query_mode: node set, continuing...");
    return std::move(waiter.do_query_cb);
  }

  void change_count(int32_t val)
  {
    std::deque<utils::movable_function<void()>> ready_drain_waiters;
    {
      const std::scoped_lock lock(mutex_);
      if (!allow_ops_) {
        CB_TXN_LOG_ERROR("operation attempted after commit/rollback");
        throw async_operation_conflict("Operation attempted after commit or rollback");
      }
      count_ += val;
      if (val > 0) {
        in_flight_ += val;
      }
      CB_TXN_LOG_TRACE("op count changed by {} to {}, {} in_flight", val, count_, in_flight_);
      assert(count_ >= 0);
      assert(in_flight_ >= 0);
      if (0 == count_) {
        cv_ops_.notify_all();
        if (!drain_waiters_.empty()) {
          allow_ops_ = false;
          ready_drain_waiters.swap(drain_waiters_);
        }
      }
    }
    for (auto& cb : ready_drain_waiters) {
      dispatch_waiter(std::move(cb));
    }
  }

  // Post queued waiters onto the executor so waking the next op runs on a fresh stack frame,
  // avoiding re-entrancy into locks held by the completing callback or hook.
  void dispatch_waiter(utils::movable_function<void()>&& cb) const
  {
    if (!cb) {
      return;
    }
    if (executor_) {
      asio::post(*executor_, std::move(cb));
    } else {
      cb();
    }
  }

private:
  int32_t count_;
  bool allow_ops_;
  attempt_mode mode_;
  int32_t in_flight_;
  std::optional<asio::any_io_executor> executor_{};
  std::condition_variable cv_ops_;
  std::condition_variable cv_query_;
  std::deque<utils::movable_function<void()>> drain_waiters_;
  std::deque<utils::movable_function<void(attempt_mode)>> mode_waiters_;
  std::deque<query_mode_waiter> query_mode_waiters_;
  mutable std::mutex mutex_;
};
} // namespace couchbase::core::transactions
