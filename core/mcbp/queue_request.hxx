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

#pragma once

#include "core/pending_operation.hxx"
#include "packet.hxx"
#include "queue_callback.hxx"
#include "queue_request_connection_info.hxx"

#include <couchbase/retry_strategy.hxx>

#include <asio/steady_timer.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>

namespace couchbase::core
{
class operation_map;
} // namespace couchbase::core

namespace couchbase::core::stats
{
class periodic_stats_collector;
class stats_recorder;
} // namespace couchbase::core::stats

namespace couchbase::tracing
{
class request_span;
} // namespace couchbase::tracing

namespace couchbase::core::mcbp
{
class operation_queue;

enum class [[nodiscard]] unknown_collection_outcome {
  not_applicable,
  retried,
  declined,
};

class queue_request
  : public std::enable_shared_from_this<queue_request>
  , public packet
  , public retry_request
  , public pending_operation
{
public:
  queue_request(protocol::magic magic, protocol::client_opcode opcode, queue_callback&& callback);
  ~queue_request() override = default;

  [[nodiscard]] auto retry_attempts() const -> std::size_t override;
  [[nodiscard]] auto identifier() const -> std::string override;
  [[nodiscard]] auto idempotent() const -> bool override;
  [[nodiscard]] auto retry_reasons() const -> std::set<retry_reason> override;

  [[nodiscard]] auto retries() const -> std::pair<std::size_t, std::set<retry_reason>>;
  [[nodiscard]] auto connection_info() const -> queue_request_connection_info;

  void record_retry_attempt(retry_reason reason) override;
  [[nodiscard]] auto retry_strategy() const -> std::shared_ptr<retry_strategy>;

  [[nodiscard]] auto is_cancelled() const -> bool;
  void cancel() override;
  void cancel(std::error_code error);
  void try_callback(std::shared_ptr<queue_response> response, std::error_code error);
  // Completes the request without calling its callback. `reason` is the error to count, if any.
  auto internal_cancel(std::error_code reason = {}) -> bool;

  void set_deadline(std::shared_ptr<asio::steady_timer> timer);
  void set_retry_backoff(std::shared_ptr<asio::steady_timer> timer);

  // Traces one dispatch attempt with `span`, ending the span of the previous attempt. The span
  // ends at the attempt's response, or when the request completes without one.
  void set_dispatch_span(std::shared_ptr<couchbase::tracing::request_span> span,
                         std::string peer_address,
                         std::uint16_t peer_port,
                         std::string server_address,
                         std::uint16_t server_port);
  // A persistent request sums the server duration of every frame of the attempt, and its span ends
  // at the frame that ends the attempt: any status other than success.
  // The attempt is recorded at the same frame.
  void record_dispatch_response(std::optional<std::chrono::microseconds> server_duration,
                                bool final_frame);

  // Begins an attempt in the statistics, just before the request is written to the session that has
  // this recorder. Records the previous attempt if it got no answer. Takes no lock.
  void begin_attempt(std::shared_ptr<stats::stats_recorder> recorder);
  // Records the attempt that got no answer, and counts the error unless one was counted. Called
  // where the request completes, and by a caller that reports the error itself. Takes no lock.
  void count_failure(std::error_code ec);

  std::string collection_name_{};
  std::string scope_name_{};
  // Collection ID assigned by collections_component for the last dispatch attempt, including
  // commands such as range_scan_create that encode the ID in JSON rather than
  // packet::collection_id_.
  std::optional<std::uint32_t> resolved_collection_id_{};
  std::size_t replica_index_{ 0 };
  std::uint32_t dispatched_config_generation_{ 0 };
  std::uint32_t refused_config_generation_{ 0 };

  // Set by collections_component when a request is dispatched through the collection-id cache.
  // Invoked by the KV response path on an unknown_collection status to invalidate the cached id,
  // re-resolve it (GetCollectionID), and retry the request. Returns retried if a retry was
  // scheduled, declined if the retry strategy refused, or not_applicable when the request carries
  // no collection names. Left empty for requests that bypass the cache (e.g. GetCollectionID
  // lookups), which must not recurse.
  std::function<unknown_collection_outcome()> on_unknown_collection_{};
  // This tracks when the request was dispatched so that we can properly prioritize older requests
  // to try and meet timeout requirements.
  std::chrono::steady_clock::time_point dispatched_time_{};
  bool persistent_{ false };

  // Set before the request is dispatched. Null when periodic statistics are disabled, and for
  // requests that they do not count.
  std::shared_ptr<stats::periodic_stats_collector> stats_collector_{};

  // This stores a pointer to the operation_map that currently is holding this request.  This allows
  // us to remove it form that list whenever the request is cancelled
  std::atomic<operation_map*> waiting_in_{ nullptr };

  // This is used to determine what, if any, retry strategy to use when deciding whether to retry
  // the request and calculating any back-off time period.
  std::shared_ptr<couchbase::retry_strategy> retry_strategy_{};

  // The parent tracing span for this operation, set by crud_component before dispatching.
  // Kept alive here so the span outlives any retry loops.
  std::shared_ptr<couchbase::tracing::request_span> parent_span_{ nullptr };

private:
  struct dispatch_attempt {
    std::shared_ptr<couchbase::tracing::request_span> span{};
    std::string peer_address{};
    std::uint16_t peer_port{ 0 };
    std::string server_address{};
    std::uint16_t server_port{ 0 };
    std::optional<std::chrono::microseconds> server_duration{};
  };

  void end_dispatch_span();
  static void end_dispatch_span(dispatch_attempt attempt);

  // The per-dispatch child span of parent_span_, representing a single attempt on a specific node.
  dispatch_attempt dispatch_attempt_{};
  std::mutex dispatch_mutex_{};

  void record_answer(std::optional<std::chrono::microseconds> server_duration, bool final_frame);
  void record_unanswered_attempt();

  // The start of the attempt that was not recorded yet, or zero. Whoever exchanges it for zero owns
  // attempt_recorder_ and records the attempt. begin_attempt() exchanges it before it reads
  // is_completed_, and a completion sets is_completed_ before it exchanges. So a completion that
  // still uses the recorder is seen, and the recorder is not overwritten. begin_attempt() reads
  // is_completed_ again after the store, so one of the two records the new attempt. This needs the
  // sequentially consistent default of both atomics.
  std::atomic<std::chrono::steady_clock::rep> attempt_start_{ 0 };
  std::shared_ptr<stats::stats_recorder> attempt_recorder_{};
  // Not atomic: the answers of an attempt end before the next one begins.
  std::optional<std::chrono::microseconds> attempt_server_duration_{};
  std::atomic_bool error_counted_{ false };

  // Static routing properties
  queue_callback callback_;

  // This stores a pointer to the server that currently own this request.  This allows us to remove
  // it from that list whenever the request is cancelled.
  std::atomic<operation_queue*> queued_with_{ nullptr };

  // This keeps track of whether the request has been 'completed' which is synonymous with the
  // callback having been invoked. This is an integer to allow us to atomically control it.
  std::atomic_bool is_completed_{ false };

  // This is used to lock access to the request when processing a timeout, a response or spans
  mutable std::mutex processing_mutex_{};

  // This stores the number of times that the item has been retried. It is used for various
  // non-linear retry algorithms.
  std::size_t retry_count_{ 0 };

  // This is the set of reasons why this request has been retried.
  std::set<retry_reason> retry_reasons_{};

  // This is used to lock access to the request when processing retry reasons or attempts.
  mutable std::mutex retry_mutex_{};

  queue_request_connection_info connection_info_{};
  mutable std::mutex connection_info_mutex_{};

  std::shared_ptr<asio::steady_timer> deadline_{};
  std::shared_ptr<asio::steady_timer> retry_backoff_{};

  // Guards persistent callback_ lifetimes against concurrent terminal cancel() / try_callback().
  auto claim_terminal(std::error_code reason,
                      bool deliver_callback,
                      std::shared_ptr<queue_response> response,
                      queue_callback& immediate_cb) -> bool;

  std::size_t active_persistent_callbacks_{ 0 };
  bool terminal_callback_pending_{ false };
  bool clear_callback_on_idle_{ false };
  std::shared_ptr<queue_response> terminal_response_{};
  std::error_code terminal_error_{};

  friend operation_queue;
};
} // namespace couchbase::core::mcbp
