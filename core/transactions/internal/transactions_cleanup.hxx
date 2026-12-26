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

#include "atr_cleanup_entry.hxx"
#include "client_record.hxx"
#include "core/cluster.hxx"

#include <couchbase/transactions/transactions_config.hxx>

#include <asio/thread_pool.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>

namespace couchbase::core
{

class cluster;
namespace transactions
{
// only really used when we force cleanup, in tests
class transactions_cleanup_attempt
{
private:
  const core::document_id atr_id_;
  const std::string attempt_id_;
  const std::string atr_bucket_name_;
  bool success_;
  attempt_state state_;

public:
  explicit transactions_cleanup_attempt(const atr_cleanup_entry&);

  [[nodiscard]] auto success() const -> bool
  {
    return success_;
  }

  void success(bool success)
  {
    success_ = success;
  }

  [[nodiscard]] auto atr_id() const -> const core::document_id&
  {
    return atr_id_;
  }

  [[nodiscard]] auto attempt_id() const -> std::string
  {
    return attempt_id_;
  }

  [[nodiscard]] auto atr_bucket_name() const -> std::string
  {
    return atr_bucket_name_;
  }

  [[nodiscard]] auto state() const -> attempt_state
  {
    return state_;
  }

  void state(attempt_state state)
  {
    state_ = state;
  }
};

struct atr_cleanup_stats {
  bool exists{};
  std::size_t num_entries{};
};

class transactions_cleanup
{
public:
  transactions_cleanup(core::cluster cluster,
                       couchbase::transactions::transactions_config::built config);
  ~transactions_cleanup();

  [[nodiscard]] auto cluster_ref() const -> const core::cluster&
  {
    return cluster_;
  };

  [[nodiscard]] auto config() const -> const couchbase::transactions::transactions_config::built&
  {
    return config_;
  }
  [[nodiscard]] auto config() -> couchbase::transactions::transactions_config::built&
  {
    return config_;
  };

  // Add an attempt cleanup later.
  void add_attempt(const std::shared_ptr<attempt_context>& ctx);

  auto cleanup_queue_length() const -> std::size_t
  {
    return atr_queue_.size();
  }

  void add_collection(const couchbase::transactions::transaction_keyspace& keyspace);
  auto collections() -> std::list<couchbase::transactions::transaction_keyspace>
  {
    std::scoped_lock<std::mutex> lock(mutex_);
    return collections_;
  }
  auto client_record_collections() -> std::list<couchbase::transactions::transaction_keyspace>
  {
    const std::scoped_lock<std::mutex> lock(mutex_);
    return client_record_collections_;
  }
  void add_client_record_collection(const couchbase::transactions::transaction_keyspace& keyspace)
  {
    const std::scoped_lock<std::mutex> lock(mutex_);
    if (std::find(client_record_collections_.begin(), client_record_collections_.end(), keyspace) ==
        client_record_collections_.end()) {
      client_record_collections_.emplace_back(keyspace);
    }
  }

  // only used for testing.
  void force_cleanup_attempts(std::vector<transactions_cleanup_attempt>& results);
  // only used for testing
  void force_cleanup_entry(atr_cleanup_entry& entry, transactions_cleanup_attempt& attempt);
  // only used for testing
  [[nodiscard]] auto client_uuid() const -> const std::string&
  {
    return client_uuid_;
  }
  // only used for testing
  auto force_cleanup_atr(const core::document_id& atr_id,
                         std::vector<transactions_cleanup_attempt>& results) -> atr_cleanup_stats;
  // Shared wakeup signal for blocking cleanup KV waits. Held as an immutable shared_ptr so
  // operation callbacks own it independently of transactions_cleanup.
  struct wait_signal {
    std::mutex mutex{};
    std::condition_variable cv{};
    bool stopped{ false };
  };

  enum class wait_mode {
    interrupt_on_stop,
    grace_on_stop,
    foreground,
  };

  template<typename Response, typename Dispatch>
  auto wait_for_kv_op(Dispatch&& dispatch,
                      wait_mode mode,
                      std::optional<std::chrono::steady_clock::time_point> deadline =
                        std::nullopt) const -> std::optional<Response>
  {
    if (cluster_.is_closed() || cluster_.io_context().stopped()) {
      return std::nullopt;
    }
    {
      const std::scoped_lock lock(stop_signal_->mutex);
      if (mode == wait_mode::interrupt_on_stop && stop_signal_->stopped) {
        return std::nullopt;
      }
    }

    struct op_state {
      std::shared_ptr<wait_signal> signal;
      std::optional<Response> response{};
      bool ready{ false };
    };

    auto state = std::make_shared<op_state>(op_state{ stop_signal_, std::nullopt, false });
    std::forward<Dispatch>(dispatch)([state](Response resp) mutable {
      {
        const std::scoped_lock lock(state->signal->mutex);
        state->response.emplace(std::move(resp));
        state->ready = true;
      }
      state->signal->cv.notify_all();
    });

    constexpr auto stopped_io_poll_interval = std::chrono::milliseconds{ 50 };
    constexpr auto live_write_stop_grace = std::chrono::milliseconds{ 500 };
    std::optional<std::chrono::steady_clock::time_point> grace_deadline{};

    std::unique_lock lock(stop_signal_->mutex);
    while (true) {
      if (state->ready) {
        return std::move(state->response);
      }
      if (cluster_.is_closed() || cluster_.io_context().stopped()) {
        return std::nullopt;
      }
      if (stop_signal_->stopped) {
        if (mode == wait_mode::interrupt_on_stop) {
          return std::nullopt;
        }
        if (mode == wait_mode::grace_on_stop) {
          if (!grace_deadline.has_value()) {
            grace_deadline = std::chrono::steady_clock::now() + live_write_stop_grace;
          }
          if (std::chrono::steady_clock::now() >= *grace_deadline) {
            return std::nullopt;
          }
        }
      }
      if (deadline.has_value() && std::chrono::steady_clock::now() >= *deadline) {
        return std::nullopt;
      }

      auto next_wake = std::chrono::steady_clock::now() + stopped_io_poll_interval;
      if (deadline.has_value() && *deadline < next_wake) {
        next_wake = *deadline;
      }
      if (grace_deadline.has_value() && *grace_deadline < next_wake) {
        next_wake = *grace_deadline;
      }
      stop_signal_->cv.wait_until(lock, next_wake, [&]() {
        return state->ready ||
               (stop_signal_->stopped &&
                (mode == wait_mode::interrupt_on_stop ||
                 (mode == wait_mode::grace_on_stop && !grace_deadline.has_value())));
      });
    }
  }

  auto get_active_clients(const couchbase::transactions::transaction_keyspace& keyspace,
                          const std::string& uuid,
                          bool background = false) -> client_record_details;
  void remove_client_record_from_all_buckets(const std::string& uuid);
  void start();
  void stop();
  void close();
  void close_on_destroy();

private:
  core::cluster cluster_;
  couchbase::transactions::transactions_config::built config_;
  const std::chrono::milliseconds cleanup_loop_delay_{ 100 };

  // Lock order: lifecycle_mutex_ -> mutex_ -> stop_signal_->mutex. Workers never take
  // lifecycle_mutex_.
  std::mutex lifecycle_mutex_{};
  bool started_{ false };
  std::thread cleanup_thr_;
  atr_cleanup_queue atr_queue_;
  mutable std::condition_variable cv_;
  mutable std::mutex mutex_;
  std::list<std::thread> lost_attempt_cleanup_workers_;

  // Bounded, shared pool of threads for the blocking per-ATR cleanup checks. These checks block on
  // KV, so they must not run on the single Asio IO thread. The pool is shared across every
  // collection cleanup worker, so this count bounds the TOTAL number of concurrent get_atr checks
  // across the whole cleanup subsystem -- deliberately, to cap load on the cluster regardless of
  // how many keyspaces are registered for cleanup. The same value doubles as each worker's
  // in-flight cap: with one collection a worker saturates the pool; with many collections the
  // shared pool multiplexes them (fair FIFO) and per-collection throughput drops accordingly, which
  // is the intended trade-off (bounded cluster load over guaranteed per-collection pacing).
  static constexpr std::size_t max_in_flight_atr_checks_{ 16 };
  std::optional<asio::thread_pool> atr_cleanup_pool_;

  const std::string client_uuid_;
  // The process that registered client_uuid_. A forked child inherits the uuid but not the record.
  const std::int64_t client_record_owner_pid_;
  std::list<couchbase::transactions::transaction_keyspace> collections_;
  // Keyspaces where this client has issued a client-record update, so close() skips removal on
  // keyspaces that never reached the client record (for example missing buckets or collections).
  std::list<couchbase::transactions::transaction_keyspace> client_record_collections_;
  const std::shared_ptr<wait_signal> stop_signal_{ std::make_shared<wait_signal>() };
  // Published with release ordering at the end of close() under lifecycle_mutex_; acquire-read on
  // the unlocked fast path so concurrent callers wait for teardown and later destructor calls
  // return immediately.
  std::atomic<bool> closed_{ false };

  void attempts_loop();
  void stop_locked();

  auto is_running() const -> bool
  {
    const std::unique_lock<std::mutex> lock(mutex_);
    return running_;
  }

  template<class R, class P>
  auto interruptable_wait(std::chrono::duration<R, P> time) -> bool;

  void lost_attempts_loop();
  void clean_collection(const couchbase::transactions::transaction_keyspace& keyspace);
  void create_client_record(const couchbase::transactions::transaction_keyspace& keyspace,
                            bool background = false);
  auto handle_atr_cleanup(const core::document_id& atr_id,
                          std::vector<transactions_cleanup_attempt>* result = nullptr)
    -> atr_cleanup_stats;
  bool running_{ false };
};
} // namespace transactions
} // namespace couchbase::core
