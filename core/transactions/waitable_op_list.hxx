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
#include "internal/utils.hxx"

#include <asio/any_io_executor.hpp>

#include <cassert>
#include <deque>
#include <memory>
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

  explicit waitable_op_list(asio::any_io_executor executor,
                            std::shared_ptr<shutdown_registry> shutdown = nullptr)
    : count_(0)
    , allow_ops_(true)
    , mode_()
    , in_flight_(0)
    , executor_(std::move(executor))
    , shutdown_(std::move(shutdown))
  {
  }

  void increment_ops()
  {
    change_count(1);
  }
  [[nodiscard]] auto try_increment_ops() -> bool
  {
    const std::scoped_lock lock(mutex_);
    if (!allow_ops_) {
      CB_TXN_LOG_ERROR("operation attempted after commit/rollback");
      return false;
    }
    count_ += 1;
    in_flight_ += 1;
    CB_TXN_LOG_TRACE("op count changed by {} to {}, {} in_flight", 1, count_, in_flight_);
    assert(count_ >= 0);
    assert(in_flight_ >= 0);
    return true;
  }
  void decrement_ops()
  {
    change_count(-1);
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

  template<typename Handler>
  void set_query_mode(Handler&& cb)
  {
    ready_query_waiter ready{};
    bool run_inline{ false };
    bool inline_needs_begin_work{ false };
    {
      const std::scoped_lock lock(mutex_);
      // Called within a counted operation; release this op's in_flight_ slot until it is granted
      // permission to run.
      in_flight_--;
      assert(in_flight_ >= 0);
      if (query_mode_waiters_.empty() && in_flight_ == 0) {
        if (mode_.mode == attempt_mode::modes::KV) {
          CB_TXN_LOG_TRACE("set_query_mode: in_flight ops = 0, setting mode to query");
          mode_.mode = attempt_mode::modes::QUERY;
          mode_.query_node.clear();
          in_flight_++;
          run_inline = true;
          inline_needs_begin_work = true;
        } else if (!mode_.query_node.empty()) {
          in_flight_++;
          CB_TXN_LOG_TRACE("set_query_mode: node set, continuing...");
          run_inline = true;
          inline_needs_begin_work = false;
        } else {
          query_mode_waiters_.emplace_back(std::forward<Handler>(cb));
        }
      } else {
        query_mode_waiters_.emplace_back(std::forward<Handler>(cb));
        ready = pop_ready_query_waiter_locked();
      }
    }
    if (run_inline) {
      std::forward<Handler>(cb)(inline_needs_begin_work);
      return;
    }
    dispatch_query_waiter(std::move(ready));
  }
  void reset_query_mode()
  {
    std::deque<utils::movable_function<void(attempt_mode)>> ready_mode_waiters;
    ready_query_waiter ready_query{};
    {
      const std::scoped_lock lock(mutex_);
      mode_.mode = attempt_mode::modes::KV;
      mode_.query_node.clear();
      ready_mode_waiters.swap(mode_waiters_);
      ready_query = pop_ready_query_waiter_locked();
    }
    for (auto& cb : ready_mode_waiters) {
      dispatch_waiter([cb = std::move(cb)]() mutable {
        cb(attempt_mode{});
      });
    }
    dispatch_query_waiter(std::move(ready_query));
  }

  void set_query_node(const std::string& node)
  {
    attempt_mode ready_mode{};
    std::deque<utils::movable_function<void(attempt_mode)>> ready_mode_waiters;
    ready_query_waiter ready_query{};
    {
      const std::scoped_lock lock(mutex_);
      assert(mode_.mode == attempt_mode::modes::QUERY);
      mode_.query_node = node;
      ready_mode = mode_;
      ready_mode_waiters.swap(mode_waiters_);
      ready_query = pop_ready_query_waiter_locked();
    }
    for (auto& cb : ready_mode_waiters) {
      dispatch_waiter([cb = std::move(cb), ready_mode]() mutable {
        cb(ready_mode);
      });
    }
    dispatch_query_waiter(std::move(ready_query));
  }
  void decrement_in_flight()
  {
    ready_query_waiter ready_query{};
    {
      const std::scoped_lock lock(mutex_);
      in_flight_--;
      CB_TXN_LOG_TRACE("in_flight decremented to {}", in_flight_);
      assert(in_flight_ >= 0);
      ready_query = pop_ready_query_waiter_locked();
    }
    dispatch_query_waiter(std::move(ready_query));
  }

private:
  struct ready_query_waiter {
    utils::movable_function<void(bool)> cb{};
    bool needs_begin_work{ false };

    explicit operator bool() const noexcept
    {
      return static_cast<bool>(cb);
    }
  };

  auto pop_ready_query_waiter_locked() -> ready_query_waiter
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
      return { std::move(waiter), true };
    }
    if (mode_.query_node.empty()) {
      return {};
    }
    auto waiter = std::move(query_mode_waiters_.front());
    query_mode_waiters_.pop_front();
    in_flight_++;
    CB_TXN_LOG_TRACE("set_query_mode: node set, continuing...");
    return { std::move(waiter), false };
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
      if (0 == count_ && !drain_waiters_.empty()) {
        allow_ops_ = false;
        ready_drain_waiters.swap(drain_waiters_);
      }
    }
    for (auto& cb : ready_drain_waiters) {
      dispatch_waiter(std::move(cb));
    }
  }

  // Post queued waiters onto the executor so waking the next op runs on a fresh stack frame,
  // avoiding re-entrancy into locks held by the completing callback or hook. When shutdown closes
  // before the posted task runs, run inline so waiters unblock before io_context::stop().
  void dispatch_waiter(utils::movable_function<void()>&& cb) const
  {
    if (!cb) {
      return;
    }
    if (executor_) {
      post_or_abort_on_close(*executor_, shutdown_, [cb = std::move(cb)](bool) mutable {
        cb();
      });
    } else {
      cb();
    }
  }

  void dispatch_query_waiter(ready_query_waiter&& waiter) const
  {
    if (!waiter) {
      return;
    }
    dispatch_waiter(
      [cb = std::move(waiter.cb), needs_begin_work = waiter.needs_begin_work]() mutable {
        cb(needs_begin_work);
      });
  }

private:
  int32_t count_;
  bool allow_ops_;
  attempt_mode mode_;
  int32_t in_flight_;
  std::optional<asio::any_io_executor> executor_{};
  std::shared_ptr<shutdown_registry> shutdown_{};
  std::deque<utils::movable_function<void()>> drain_waiters_;
  std::deque<utils::movable_function<void(attempt_mode)>> mode_waiters_;
  std::deque<utils::movable_function<void(bool)>> query_mode_waiters_;
  mutable std::mutex mutex_;
};
} // namespace couchbase::core::transactions
