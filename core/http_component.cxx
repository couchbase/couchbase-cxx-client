/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2024. Couchbase, Inc.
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

#include "http_component.hxx"

#include "free_form_http_request.hxx"
#include "io/http_retry.hxx"
#include "io/http_retry_wait.hxx"
#include "io/http_session_manager.hxx"
#include "io/retry_context.hxx"
#include "logger/redaction.hxx"
#include "pending_operation.hxx"
#include "pending_operation_connection_info.hxx"
#include "stats/periodic_stats_collector.hxx"
#include "tracing/constants.hxx"
#include "tracing/tracer_wrapper.hxx"

#include <couchbase/fmt/retry_reason.hxx>

#include <asio/error.hpp>
#include <spdlog/fmt/chrono.h>
#include <spdlog/fmt/fmt.h>
#include <tl/expected.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <system_error>
#include <utility>

namespace couchbase::core
{
namespace
{
auto
encode_http_request(const http_request& req) -> io::http_request
{
  return io::http_request{
    req.service, req.method, req.path, req.headers, req.body, {}, req.client_context_id,
  };
}

auto
resolve_retry_context(const http_request& req) -> std::shared_ptr<io::retry_context_base>
{
  if (req.internal.retry_context) {
    return req.internal.retry_context;
  }
  return std::make_shared<io::retry_context_base>(
    req.retry_strategy, req.client_context_id, req.is_read_only || req.is_idempotent);
}

auto
check_out_for_generation(io::http_session_manager& session_manager,
                         std::uint64_t expected_generation,
                         const http_request& request,
                         const std::string& undesired_endpoint,
                         bool is_retry)
  -> std::pair<std::error_code, std::shared_ptr<io::http_session>>
{
  if (!request.internal.target_node_uuid.empty()) {
    return session_manager.check_out_by_node_uuid_in_generation(
      expected_generation, request.service, request.internal.target_node_uuid);
  }
  // target_node_uuid is a strict pin (used by chat operations); request.endpoint is an initial
  // node preference that fails over to another node on retry.
  const std::string& preferred = is_retry ? std::string{} : request.endpoint;
  const std::string& undesired =
    undesired_endpoint.empty() ? request.internal.undesired_endpoint : undesired_endpoint;
  return session_manager.check_out_in_generation(
    expected_generation, request.service, preferred, undesired);
}

auto
format_session_address(const std::shared_ptr<io::http_session>& session) -> std::string
{
  if (!session) {
    return {};
  }
  return fmt::format("{}:{}", session->hostname(), session->port());
}

struct busy_guard {
  std::mutex& mutex;
  bool& busy;
  bool active{ true };

  busy_guard(std::mutex& m, bool& b)
    : mutex{ m }
    , busy{ b }
  {
  }

  ~busy_guard()
  {
    if (active) {
      const std::scoped_lock lock(mutex);
      busy = false;
    }
  }

  busy_guard(const busy_guard&) = delete;
  busy_guard(busy_guard&&) = delete;
  auto operator=(const busy_guard&) -> busy_guard& = delete;
  auto operator=(busy_guard&&) -> busy_guard& = delete;

  void dismiss()
  {
    active = false;
  }
};
} // namespace

class pending_http_operation
  : public std::enable_shared_from_this<pending_http_operation>
  , public pending_operation
  , public pending_operation_connection_info
{
public:
  pending_http_operation(asio::io_context& io,
                         http_request request,
                         std::weak_ptr<io::http_session_manager> session_manager,
                         std::uint64_t pool_generation,
                         std::shared_ptr<retry_strategy> default_retry_strategy,
                         std::shared_ptr<stats::periodic_stats_collector> stats_collector)
    : deadline_{ io }
    , request_{ std::move(request) }
    , encoded_{ encode_http_request(request_) }
    , session_manager_{ std::move(session_manager) }
    , pool_generation_{ pool_generation }
    , retries_{ resolve_retry_context(request_) }
    , default_retry_strategy_{ std::move(default_retry_strategy) }
    , stats_collector_{ std::move(stats_collector) }
    , deadline_expiry_{ request_.internal.deadline.value_or(
        io::compute_http_deadline(std::chrono::steady_clock::now(), request_.timeout)) }
  {
  }

  ~pending_http_operation() override = default;
  pending_http_operation(const pending_http_operation&) = delete;
  pending_http_operation(pending_http_operation&&) = delete;
  auto operator=(const pending_http_operation&) -> pending_http_operation = delete;
  auto operator=(pending_http_operation&&) -> pending_http_operation = delete;

  [[nodiscard]] auto timeout_ec() const -> std::error_code
  {
    if (retries_->idempotent()) {
      return errc::common::unambiguous_timeout;
    }
    if (ever_dispatched_.load(std::memory_order_acquire)) {
      return errc::common::ambiguous_timeout;
    }
    std::shared_ptr<io::http_session> session{};
    {
      const std::scoped_lock lock(callback_mutex_);
      session = session_.lock();
    }
    if (session && session->current_request_written()) {
      return errc::common::ambiguous_timeout;
    }
    return errc::common::unambiguous_timeout;
  }

  void start(free_form_http_request_callback&& callback)
  {
    callback_ = std::move(callback);
    encoded_.headers["client-context-id"] = request_.client_context_id;
    deadline_expiry_ = request_.internal.deadline.value_or(
      io::compute_http_deadline(std::chrono::steady_clock::now(), request_.timeout));
    deadline_.expires_at(deadline_expiry_);
    deadline_.async_wait([self = shared_from_this()](auto ec) {
      if (ec == asio::error::operation_aborted) {
        return;
      }
      // deadline_.cancel() does not retract a completion already queued. A response that took
      // the callback first has handed the session to the stream or to the pool.
      if (!self->trigger_timeout()) {
        return;
      }
      CB_LOG_DEBUG(
        R"(HTTP request timed out: {}, method={}, path="{}", timeout={}, client_context_id={})",
        self->encoded_.type,
        self->encoded_.method,
        logger::user_data(self->encoded_.path),
        self->request_.timeout,
        self->encoded_.client_context_id);
    });
  }

  // Receives the session the stream was dispatched on, which a failover makes different from the
  // one checked out.
  void set_stream_end_callback(
    utils::movable_function<void(std::shared_ptr<io::http_session>)>&& stream_end_callback)
  {
    stream_end_callback_ = std::move(stream_end_callback);
  }

  void set_tracer(std::shared_ptr<tracing::tracer_wrapper> tracer)
  {
    tracer_ = std::move(tracer);
  }

  void dispatch_session(std::shared_ptr<io::http_session> session)
  {
    if (!session) {
      invoke_response_handler(errc::common::request_canceled, {});
      return;
    }
    if (session->is_connected()) {
      send_to(std::move(session));
      return;
    }
    {
      std::unique_lock lock(callback_mutex_);
      if (!callback_) {
        lock.unlock();
        session->stop("request already completed");
        return;
      }
      session_ = session;
      if (connect_attempts_ > 0) {
        session->set_connect_attempts(connect_attempts_);
      }
    }
    session->connect(
      [self = shared_from_this(), session]() {
        self->on_connect_complete(session);
      },
      /* backoff_on_failure */ false);
  }

  // Once the stream has ended its connection is back in the pool, possibly serving another
  // request, so cancel() leaves it alone. A cancel that comes first keeps the stream end from
  // checking the connection in.
  void cancel() override
  {
    free_form_http_request_callback callback{};
    std::shared_ptr<couchbase::tracing::request_span> dispatch_span{};
    std::shared_ptr<io::http_session> session;
    std::shared_ptr<io::http_retry_wait> retry_wait;
    {
      const std::scoped_lock lock(callback_mutex_);
      if (stream_ended_) {
        return;
      }
      cancelled_ = true;
      if (busy_) {
        if (!pending_cancel_ec_) {
          pending_cancel_ec_ = errc::common::request_canceled;
        }
        return;
      }
      std::swap(callback, callback_);
      std::swap(dispatch_span, dispatch_span_);
      session = session_.lock();
      std::swap(retry_wait, active_retry_wait_);
    }
    if (retry_wait) {
      retry_wait->cancel();
    }
    if (callback) {
      // Single-owner cancellation: only the thread that claimed callback_ cancels deadline_.
      deadline_.cancel();
    }
    if (dispatch_span) {
      dispatch_span->end();
    }
    if (session) {
      session->stop("request_canceled");
    }
    if (callback) {
      callback(http_response{ io::http_streaming_response{} }, errc::common::request_canceled);
    }
  }

  // Returns whether this call took the callback, which is the token for completing the request.
  auto invoke_response_handler(std::error_code err, io::http_streaming_response resp) -> bool
  {
    free_form_http_request_callback callback{};
    std::shared_ptr<couchbase::tracing::request_span> dispatch_span{};
    std::shared_ptr<io::http_retry_wait> retry_wait{};
    {
      const std::scoped_lock lock(callback_mutex_);
      std::swap(callback, callback_);
      std::swap(dispatch_span, dispatch_span_);
      std::swap(retry_wait, active_retry_wait_);
    }
    if (retry_wait) {
      retry_wait->cancel();
    }
    // The dispatch span covers the request up to the response headers, not the streamed body.
    if (dispatch_span) {
      dispatch_span->end();
    }
    if (!callback) {
      return false;
    }
    // Single-owner cancellation: only the thread that claimed callback_ cancels deadline_.
    deadline_.cancel();
    callback(http_response{ std::move(resp) }, err);
    return true;
  }

  void send_to(std::shared_ptr<io::http_session> session)
  {
    std::uint64_t attempt = 0;
    {
      // The deadline or a cancel can complete the operation concurrently. Checking the callback and
      // storing the span under the lock that invoke_response_handler takes means the span is either
      // stored before the handler runs, and ended by it, or never created.
      std::unique_lock lock(callback_mutex_);
      if (!callback_) {
        // The session is listed busy and nothing checks it in; on_stop removes it.
        lock.unlock();
        return session->stop("request already completed");
      }
      attempt = ++attempt_id_;
      session_ = session;
      dispatched_to_ = session->remote_address();
      dispatched_from_ = session->local_address();
      dispatched_to_host_ = fmt::format("{}:{}", session->hostname(), session->port());
      dispatch_span_ = create_dispatch_span(*session);
    }

    auto attempt_request = encoded_;
    if (session->write_and_stream(
          attempt_request,
          [self = shared_from_this(), session, attempt](std::error_code ec,
                                                        io::http_streaming_response resp) {
            if (ec == asio::error::operation_aborted) {
              return;
            }
            self->handle_stream_response(attempt, session, ec, std::move(resp));
          },
          [self = shared_from_this(), attempt]() {
            self->handle_stream_end(attempt);
          })) {
      ever_dispatched_.store(true, std::memory_order_release);
    }
  }

  [[nodiscard]] auto deadline_expiry() const -> std::chrono::time_point<std::chrono::steady_clock>
  {
    return deadline_expiry_;
  }

  [[nodiscard]] auto request() const -> http_request
  {
    return request_;
  }

  [[nodiscard]] auto dispatched_to() const -> std::string override
  {
    const std::scoped_lock lock(callback_mutex_);
    return dispatched_to_;
  }

  [[nodiscard]] auto dispatched_from() const -> std::string override
  {
    const std::scoped_lock lock(callback_mutex_);
    return dispatched_from_;
  }

  [[nodiscard]] auto dispatched_to_host() const -> std::string override
  {
    const std::scoped_lock lock(callback_mutex_);
    return dispatched_to_host_;
  }

private:
  void on_connect_complete(const std::shared_ptr<io::http_session>& session)
  {
    if (session->is_stopped()) {
      invoke_response_handler(errc::common::request_canceled, {});
      return;
    }
    const auto manager = session_manager_.lock();
    if (!manager || session->pool_generation() != manager->current_generation()) {
      session->stop("cluster closed");
      invoke_response_handler(errc::common::request_canceled, {});
      return;
    }
    if (session->is_connected()) {
      if (std::chrono::steady_clock::now() >= deadline_expiry_) {
        session->stop("request deadline expired");
        invoke_response_handler(timeout_ec(), {});
        return;
      }
      if (!manager->publish_busy_session(session, /* leaving_pending */ true)) {
        session->stop("cluster closed");
        invoke_response_handler(errc::common::request_canceled, {});
        return;
      }
      {
        const std::scoped_lock lock(callback_mutex_);
        connect_attempts_ = 0;
      }
      send_to(session);
      return;
    }

    const auto connect_ec = session->last_connect_error();
    const auto failure_ec = connect_ec ? connect_ec : errc::common::service_not_available;
    {
      std::unique_lock lock(callback_mutex_);
      if (!callback_) {
        lock.unlock();
        session->stop();
        return;
      }
      if (busy_) {
        if (!pending_cancel_ec_) {
          pending_cancel_ec_ = failure_ec;
        }
        return;
      }
      busy_ = true;
      connect_attempts_ = session->connect_attempts();
      session_.reset();
    }

    busy_guard guard(callback_mutex_, busy_);
    const auto failed_address = format_session_address(session);
    session->stop();

    if (finish_deferred_cancel()) {
      guard.dismiss();
      return;
    }

    const auto decision = io::decide_http_retry(
      *retries_, default_retry_strategy_, retry_reason::socket_not_available, deadline_expiry_);
    if (decision.should_retry()) {
      guard.dismiss();
      schedule_backoff(retry_reason::socket_not_available, decision, failed_address);
      return;
    }

    if (finish_deferred_cancel()) {
      guard.dismiss();
      return;
    }
    const auto final_ec = decision.deadline_expired() ? timeout_ec() : failure_ec;
    guard.dismiss();
    complete_from_busy(final_ec, {});
  }

  void handle_stream_response(std::uint64_t attempt,
                              const std::shared_ptr<io::http_session>& session,
                              std::error_code ec,
                              io::http_streaming_response resp)
  {
    refresh_dispatched();
    if (!ec) {
      invoke_response_handler({}, std::move(resp));
      return;
    }

    std::shared_ptr<couchbase::tracing::request_span> dispatch_span{};
    {
      const std::scoped_lock lock(callback_mutex_);
      if (!callback_ || attempt != attempt_id_) {
        return;
      }
      if (busy_) {
        if (!pending_cancel_ec_) {
          pending_cancel_ec_ = ec;
        }
        return;
      }
      busy_ = true;
      std::swap(dispatch_span, dispatch_span_);
    }
    busy_guard guard(callback_mutex_, busy_);
    if (dispatch_span) {
      dispatch_span->end();
    }

    const auto manager = session_manager_.lock();
    const bool retired =
      !manager || !session || session->pool_generation() != manager->current_generation();
    if (!retired && !session->has_protocol_error() && ec != errc::common::ambiguous_timeout &&
        ec != errc::common::unambiguous_timeout) {
      const auto reason = session->current_request_written()
                            ? retry_reason::socket_closed_while_in_flight
                            : retry_reason::socket_not_available;
      const auto decision =
        io::decide_http_retry(*retries_, default_retry_strategy_, reason, deadline_expiry_);
      if (decision.should_retry()) {
        const auto failed_address = format_session_address(session);
        {
          const std::scoped_lock lock(callback_mutex_);
          // Advance attempt_id_ so any stream_end_handler fired by this failed attempt is ignored.
          ++attempt_id_;
          session_.reset();
        }
        if (!session->is_stopped()) {
          session->stop();
        }
        guard.dismiss();
        schedule_backoff(reason, decision, failed_address);
        return;
      }
      if (decision.deadline_expired()) {
        if (finish_deferred_cancel()) {
          guard.dismiss();
          return;
        }
        guard.dismiss();
        complete_from_busy(timeout_ec(), {});
        return;
      }
    }

    if (finish_deferred_cancel()) {
      guard.dismiss();
      return;
    }
    guard.dismiss();
    complete_from_busy(ec, std::move(resp));
  }

  void handle_stream_end(std::uint64_t attempt)
  {
    std::shared_ptr<io::http_session> to_check_in{};
    {
      const std::scoped_lock lock(callback_mutex_);
      if (attempt != attempt_id_) {
        return;
      }
      stream_ended_ = true;
      if (!cancelled_) {
        to_check_in = session_.lock();
      }
    }
    if (stream_end_callback_) {
      stream_end_callback_(std::move(to_check_in));
    }
  }

  void schedule_backoff(retry_reason reason,
                        const io::http_retry_decision& decision,
                        std::string failed_address)
  {
    std::error_code cancel_ec{};
    free_form_http_request_callback cancel_cb{};
    std::uint64_t wait_gen = 0;
    {
      const std::scoped_lock lock(callback_mutex_);
      busy_ = false;
      if (pending_cancel_ec_) {
        cancel_ec = std::exchange(pending_cancel_ec_, {});
        std::swap(cancel_cb, callback_);
      } else if (!callback_) {
        return;
      } else {
        wait_gen = ++retry_wait_generation_;
      }
    }
    if (cancel_ec) {
      if (cancel_cb) {
        deadline_.cancel();
        cancel_cb(http_response{ io::http_streaming_response{} }, cancel_ec);
      }
      return;
    }

    const auto manager = session_manager_.lock();
    if (!manager) {
      invoke_response_handler(errc::common::request_canceled, {});
      return;
    }

    auto wait = manager->schedule_retry(
      pool_generation_,
      decision.delay,
      decision.target,
      [self = shared_from_this(), wait_gen, failed_address = std::move(failed_address)](
        bool closed) mutable {
        self->on_retry_timer(wait_gen, closed, failed_address);
      },
      [this, reason, delay = decision.delay]() {
        static_cast<void>(delay);
        retries_->record_retry_attempt(reason);
        if (stats_collector_) {
          stats_collector_->count_retry(reason);
        }
        CB_LOG_DEBUG(R"(Scheduling streaming HTTP retry: {}, client_context_id="{}", attempt={}, )"
                     R"(reason={}, delay={}ms)",
                     request_.service,
                     request_.client_context_id,
                     retries_->retry_attempts(),
                     reason,
                     delay.count());
      });
    if (!wait) {
      invoke_response_handler(errc::common::request_canceled, {});
      return;
    }

    std::shared_ptr<io::http_retry_wait> to_cancel{};
    {
      const std::scoped_lock lock(callback_mutex_);
      if (!callback_) {
        to_cancel = std::move(wait);
      } else if (retry_wait_generation_ == wait_gen) {
        active_retry_wait_ = std::move(wait);
      }
    }
    if (to_cancel) {
      to_cancel->cancel();
    }
  }

  void on_retry_timer(std::uint64_t wait_gen, bool closed, const std::string& failed_address)
  {
    free_form_http_request_callback close_cb{};
    {
      const std::scoped_lock lock(callback_mutex_);
      if (!callback_) {
        return;
      }
      if (retry_wait_generation_ == wait_gen) {
        ++retry_wait_generation_;
        active_retry_wait_.reset();
      }
      if (closed) {
        std::swap(close_cb, callback_);
      } else {
        busy_ = true;
      }
    }
    if (closed) {
      if (close_cb) {
        deadline_.cancel();
        close_cb(http_response{ io::http_streaming_response{} }, errc::common::request_canceled);
      }
      return;
    }

    busy_guard guard(callback_mutex_, busy_);

    if (std::chrono::steady_clock::now() >= deadline_expiry_) {
      if (finish_deferred_cancel()) {
        guard.dismiss();
        return;
      }
      guard.dismiss();
      complete_from_busy(timeout_ec(), {});
      return;
    }

    const auto manager = session_manager_.lock();
    if (!manager) {
      guard.dismiss();
      complete_from_busy(errc::common::request_canceled, {});
      return;
    }

    const std::string undesired =
      request_.internal.target_node_uuid.empty() ? failed_address : std::string{};
    auto [ec, next_session] = check_out_for_generation(
      *manager, pool_generation_, request_, undesired, /* is_retry */ true);

    if (ec == errc::common::service_not_available && !next_session &&
        request_.internal.target_node_uuid.empty() && request_.endpoint.empty()) {
      if (finish_deferred_cancel()) {
        guard.dismiss();
        return;
      }
      const auto decision = io::decide_http_retry(
        *retries_, default_retry_strategy_, retry_reason::service_not_available, deadline_expiry_);
      if (decision.should_retry()) {
        guard.dismiss();
        schedule_backoff(retry_reason::service_not_available, decision, failed_address);
        return;
      }
      if (finish_deferred_cancel()) {
        guard.dismiss();
        return;
      }
      guard.dismiss();
      complete_from_busy(decision.deadline_expired() ? timeout_ec() : ec, {});
      return;
    }

    std::error_code cancel_ec{};
    free_form_http_request_callback done_cb{};
    {
      const std::scoped_lock lock(callback_mutex_);
      busy_ = false;
      guard.dismiss();
      if (pending_cancel_ec_) {
        cancel_ec = std::exchange(pending_cancel_ec_, {});
        std::swap(done_cb, callback_);
      } else if (ec || !next_session) {
        std::swap(done_cb, callback_);
      }
    }

    if (cancel_ec) {
      if (next_session) {
        if (next_session->is_connected()) {
          manager->check_in(request_.service, std::move(next_session));
        } else {
          next_session->stop(cancel_ec.message());
        }
      }
      if (done_cb) {
        deadline_.cancel();
        done_cb(http_response{ io::http_streaming_response{} }, cancel_ec);
      }
      return;
    }
    if (ec || !next_session) {
      if (done_cb) {
        deadline_.cancel();
        done_cb(http_response{ io::http_streaming_response{} },
                ec ? ec : errc::common::request_canceled);
      }
      return;
    }

    dispatch_session(std::move(next_session));
  }

  auto finish_deferred_cancel() -> bool
  {
    std::error_code cancel_ec{};
    free_form_http_request_callback callback{};
    std::shared_ptr<couchbase::tracing::request_span> dispatch_span{};
    std::shared_ptr<io::http_session> session;
    std::shared_ptr<io::http_retry_wait> retry_wait;
    {
      const std::scoped_lock lock(callback_mutex_);
      if (!pending_cancel_ec_) {
        return false;
      }
      busy_ = false;
      cancel_ec = std::exchange(pending_cancel_ec_, {});
      std::swap(callback, callback_);
      std::swap(dispatch_span, dispatch_span_);
      session = session_.lock();
      std::swap(retry_wait, active_retry_wait_);
    }
    if (retry_wait) {
      retry_wait->cancel();
    }
    if (dispatch_span) {
      dispatch_span->end();
    }
    if (session) {
      session->stop(cancel_ec.message());
    }
    if (callback) {
      deadline_.cancel();
      callback(http_response{ io::http_streaming_response{} }, cancel_ec);
    }
    return true;
  }

  void complete_from_busy(std::error_code ec, io::http_streaming_response resp)
  {
    free_form_http_request_callback callback{};
    std::shared_ptr<couchbase::tracing::request_span> dispatch_span{};
    {
      const std::scoped_lock lock(callback_mutex_);
      busy_ = false;
      std::swap(callback, callback_);
      std::swap(dispatch_span, dispatch_span_);
    }
    if (dispatch_span) {
      dispatch_span->end();
    }
    if (!callback) {
      return;
    }
    deadline_.cancel();
    callback(http_response{ std::move(resp) }, ec);
  }

  // Rereads the endpoints from the session. A resend after a refused client certificate writes the
  // request on a new connection.
  void refresh_dispatched()
  {
    const std::scoped_lock lock(callback_mutex_);
    if (const auto session = session_.lock(); session) {
      if (auto [from, to] = session->dispatched_endpoints(); !to.empty()) {
        dispatched_from_ = std::move(from);
        dispatched_to_ = std::move(to);
      }
    }
  }

  // Ends the request with a timeout unless a response took the callback first. The session is
  // stopped before the callback runs, and a stream end does not check it in. Returns whether this
  // call took the callback.
  auto trigger_timeout() -> bool
  {
    refresh_dispatched();
    const std::error_code ec = timeout_ec();
    free_form_http_request_callback callback{};
    std::shared_ptr<couchbase::tracing::request_span> dispatch_span{};
    std::shared_ptr<io::http_session> session;
    std::shared_ptr<io::http_retry_wait> retry_wait;
    {
      const std::scoped_lock lock(callback_mutex_);
      if (busy_) {
        if (!pending_cancel_ec_) {
          pending_cancel_ec_ = ec;
          cancelled_ = true;
        }
        return false;
      }
      std::swap(callback, callback_);
      std::swap(dispatch_span, dispatch_span_);
      if (callback) {
        cancelled_ = true;
      }
      session = session_.lock();
      std::swap(retry_wait, active_retry_wait_);
    }
    if (retry_wait) {
      retry_wait->cancel();
    }
    if (dispatch_span) {
      dispatch_span->end();
    }
    if (!callback) {
      return false;
    }
    if (session) {
      session->stop(ec.message());
    }
    callback(http_response{ io::http_streaming_response{} }, ec);
    return true;
  }

  // Carries the same tags as http_command::create_dispatch_span, so a streamed request reports the
  // same dispatch_to_server span as a buffered one. It is parented to the caller's span because no
  // operation span exists in core for a streamed request.
  [[nodiscard]] auto create_dispatch_span(io::http_session& session) const
    -> std::shared_ptr<couchbase::tracing::request_span>
  {
    if (!tracer_) {
      return {};
    }
    auto dispatch_span =
      tracer_->create_span(tracing::operation::step_dispatch, request_.parent_span);
    if (dispatch_span->uses_tags()) {
      dispatch_span->add_tag(tracing::attributes::dispatch::network_transport, "tcp");
      dispatch_span->add_tag(tracing::attributes::dispatch::operation_id,
                             request_.client_context_id);
      dispatch_span->add_tag(tracing::attributes::dispatch::local_id, session.id());
      dispatch_span->add_tag(tracing::attributes::dispatch::server_address,
                             session.http_context().canonical_hostname);
      dispatch_span->add_tag(tracing::attributes::dispatch::server_port,
                             session.http_context().canonical_port);

      const auto& peer_endpoint = session.remote_endpoint();
      dispatch_span->add_tag(tracing::attributes::dispatch::peer_address,
                             peer_endpoint.address().to_string());
      dispatch_span->add_tag(tracing::attributes::dispatch::peer_port, peer_endpoint.port());
    }
    return dispatch_span;
  }

  asio::steady_timer deadline_;
  http_request request_;
  io::http_request encoded_;
  std::weak_ptr<io::http_session_manager> session_manager_;
  std::uint64_t pool_generation_{ 0 };
  std::shared_ptr<io::retry_context_base> retries_;
  std::shared_ptr<retry_strategy> default_retry_strategy_{ nullptr };
  std::shared_ptr<stats::periodic_stats_collector> stats_collector_{ nullptr };
  std::chrono::steady_clock::time_point deadline_expiry_{};
  std::atomic<bool> ever_dispatched_{ false };
  free_form_http_request_callback callback_;
  std::shared_ptr<tracing::tracer_wrapper> tracer_{};
  std::shared_ptr<couchbase::tracing::request_span> dispatch_span_{};
  utils::movable_function<void(std::shared_ptr<io::http_session>)> stream_end_callback_;
  std::weak_ptr<io::http_session> session_;
  std::shared_ptr<io::http_retry_wait> active_retry_wait_{ nullptr };
  std::uint64_t retry_wait_generation_{ 0 };
  std::uint64_t attempt_id_{ 0 };
  std::size_t connect_attempts_{ 0 };
  // Endpoints of the session send_to() dispatched on, guarded by callback_mutex_. Recorded because
  // session_ expires once the session is released.
  std::string dispatched_to_;
  std::string dispatched_from_;
  std::string dispatched_to_host_;
  // Guarded by callback_mutex_.
  bool busy_{ false };
  std::error_code pending_cancel_ec_{};
  bool stream_ended_{ false };
  bool cancelled_{ false };
  mutable std::mutex callback_mutex_;
};

class pending_buffered_http_operation
  : public std::enable_shared_from_this<pending_buffered_http_operation>
  , public pending_operation
  , public pending_operation_connection_info
{
public:
  pending_buffered_http_operation(asio::io_context& io,
                                  http_request request,
                                  std::weak_ptr<io::http_session_manager> session_manager,
                                  std::uint64_t pool_generation,
                                  std::shared_ptr<retry_strategy> default_retry_strategy,
                                  std::shared_ptr<stats::periodic_stats_collector> stats_collector)
    : deadline_{ io }
    , request_{ std::move(request) }
    , encoded_{ encode_http_request(request_) }
    , session_manager_{ std::move(session_manager) }
    , pool_generation_{ pool_generation }
    , retries_{ resolve_retry_context(request_) }
    , default_retry_strategy_{ std::move(default_retry_strategy) }
    , stats_collector_{ std::move(stats_collector) }
    , deadline_expiry_{ request_.internal.deadline.value_or(
        io::compute_http_deadline(std::chrono::steady_clock::now(), request_.timeout)) }
  {
  }

  ~pending_buffered_http_operation() override = default;
  pending_buffered_http_operation(const pending_buffered_http_operation&) = delete;
  pending_buffered_http_operation(pending_buffered_http_operation&&) = delete;
  auto operator=(const pending_buffered_http_operation&)
    -> pending_buffered_http_operation = delete;
  auto operator=(pending_buffered_http_operation&&) -> pending_buffered_http_operation = delete;

  [[nodiscard]] auto timeout_ec() const -> std::error_code
  {
    if (retries_->idempotent()) {
      return errc::common::unambiguous_timeout;
    }
    if (ever_dispatched_.load(std::memory_order_acquire)) {
      return errc::common::ambiguous_timeout;
    }
    std::shared_ptr<io::http_session> session{};
    {
      const std::scoped_lock lock(callback_mutex_);
      session = session_.lock();
    }
    if (session && session->current_request_written()) {
      return errc::common::ambiguous_timeout;
    }
    return errc::common::unambiguous_timeout;
  }

  void start(buffered_free_form_http_request_callback&& callback)
  {
    callback_ = std::move(callback);
    encoded_.headers["client-context-id"] = request_.client_context_id;
    deadline_expiry_ = request_.internal.deadline.value_or(
      io::compute_http_deadline(std::chrono::steady_clock::now(), request_.timeout));
    deadline_.expires_at(deadline_expiry_);
    deadline_.async_wait([self = shared_from_this()](auto ec) {
      if (ec == asio::error::operation_aborted) {
        return;
      }
      // deadline_.cancel() does not retract a completion already queued. A response that took
      // the callback first has handed the session back to the pool.
      if (!self->trigger_timeout()) {
        return;
      }
      CB_LOG_DEBUG(
        R"(HTTP request timed out: {}, method={}, path="{}", timeout={}, client_context_id={})",
        self->encoded_.type,
        self->encoded_.method,
        logger::user_data(self->encoded_.path),
        self->request_.timeout,
        self->encoded_.client_context_id);
    });
  }

  void dispatch_session(std::shared_ptr<io::http_session> session)
  {
    if (!session) {
      invoke_response_handler(errc::common::request_canceled, {});
      return;
    }
    if (session->is_connected()) {
      send_to(std::move(session));
      return;
    }
    {
      std::unique_lock lock(callback_mutex_);
      if (!callback_) {
        lock.unlock();
        session->stop("request already completed");
        return;
      }
      session_ = session;
      if (connect_attempts_ > 0) {
        session->set_connect_attempts(connect_attempts_);
      }
    }
    session->connect(
      [self = shared_from_this(), session]() {
        self->on_connect_complete(session);
      },
      /* backoff_on_failure */ false);
  }

  // Takes the callback, then stops the session before running it: the callback checks the session
  // in, and check_in refuses a stopped one. With no callback left the operation has completed, and
  // its connection may be serving another request.
  void cancel() override
  {
    buffered_free_form_http_request_callback callback{};
    std::shared_ptr<io::http_session> session;
    std::shared_ptr<io::http_retry_wait> retry_wait;
    {
      const std::scoped_lock lock(callback_mutex_);
      if (busy_) {
        if (!pending_cancel_ec_) {
          pending_cancel_ec_ = errc::common::request_canceled;
        }
        return;
      }
      std::swap(callback, callback_);
      session = session_.lock();
      std::swap(retry_wait, active_retry_wait_);
    }
    if (retry_wait) {
      retry_wait->cancel();
    }
    if (!callback) {
      return;
    }
    // Single-owner cancellation: only the thread that claimed callback_ cancels deadline_.
    deadline_.cancel();
    if (session) {
      session->stop("request_canceled");
    }
    callback(buffered_http_response{ io::http_response{} }, errc::common::request_canceled);
  }

  // Returns whether this call took the callback, which is the token for completing the request.
  auto invoke_response_handler(std::error_code ec, io::http_response resp) -> bool
  {
    buffered_free_form_http_request_callback callback{};
    std::shared_ptr<io::http_retry_wait> retry_wait{};
    {
      const std::scoped_lock lock(callback_mutex_);
      std::swap(callback, callback_);
      std::swap(retry_wait, active_retry_wait_);
    }
    if (retry_wait) {
      retry_wait->cancel();
    }
    if (!callback) {
      return false;
    }
    // Single-owner cancellation: only the thread that claimed callback_ cancels deadline_.
    deadline_.cancel();
    callback(buffered_http_response{ std::move(resp) }, ec);
    return true;
  }

  void send_to(std::shared_ptr<io::http_session> session)
  {
    {
      // Checked and stored under the lock invoke_response_handler takes the callback with: a
      // deadline completion that took the callback reads this session, and after it took the
      // callback nothing is stored.
      std::unique_lock lock(callback_mutex_);
      if (!callback_) {
        // The completion checks in only a session stored here, so this one stays listed busy
        // until on_stop removes it.
        lock.unlock();
        return session->stop("request already completed");
      }
      session_ = session;
      dispatched_to_ = session->remote_address();
      dispatched_from_ = session->local_address();
      dispatched_to_host_ = fmt::format("{}:{}", session->hostname(), session->port());
    }

    auto attempt_request = encoded_;
    if (session->write_and_subscribe(
          attempt_request,
          [self = shared_from_this(), session](std::error_code ec, io::http_response resp) {
            if (ec == asio::error::operation_aborted) {
              return;
            }
            self->handle_buffered_response(session, ec, std::move(resp));
          })) {
      ever_dispatched_.store(true, std::memory_order_release);
    }
  }

  // The session send_to() dispatched on, which a failover makes different from the one checked
  // out. Null if send_to() never ran or the session is gone: the operation does not keep its
  // session alive.
  [[nodiscard]] auto session() const -> std::shared_ptr<io::http_session>
  {
    const std::scoped_lock lock(callback_mutex_);
    return session_.lock();
  }

  [[nodiscard]] auto deadline_expiry() const -> std::chrono::time_point<std::chrono::steady_clock>
  {
    return deadline_expiry_;
  }

  [[nodiscard]] auto request() const -> http_request
  {
    return request_;
  }

  [[nodiscard]] auto dispatched_to() const -> std::string override
  {
    const std::scoped_lock lock(callback_mutex_);
    return dispatched_to_;
  }

  [[nodiscard]] auto dispatched_from() const -> std::string override
  {
    const std::scoped_lock lock(callback_mutex_);
    return dispatched_from_;
  }

  [[nodiscard]] auto dispatched_to_host() const -> std::string override
  {
    const std::scoped_lock lock(callback_mutex_);
    return dispatched_to_host_;
  }

private:
  void on_connect_complete(const std::shared_ptr<io::http_session>& session)
  {
    if (session->is_stopped()) {
      invoke_response_handler(errc::common::request_canceled, {});
      return;
    }
    const auto manager = session_manager_.lock();
    if (!manager || session->pool_generation() != manager->current_generation()) {
      session->stop("cluster closed");
      invoke_response_handler(errc::common::request_canceled, {});
      return;
    }
    if (session->is_connected()) {
      if (std::chrono::steady_clock::now() >= deadline_expiry_) {
        session->stop("request deadline expired");
        invoke_response_handler(timeout_ec(), {});
        return;
      }
      if (!manager->publish_busy_session(session, /* leaving_pending */ true)) {
        session->stop("cluster closed");
        invoke_response_handler(errc::common::request_canceled, {});
        return;
      }
      {
        const std::scoped_lock lock(callback_mutex_);
        connect_attempts_ = 0;
      }
      send_to(session);
      return;
    }

    const auto connect_ec = session->last_connect_error();
    const auto failure_ec = connect_ec ? connect_ec : errc::common::service_not_available;
    {
      std::unique_lock lock(callback_mutex_);
      if (!callback_) {
        lock.unlock();
        session->stop();
        return;
      }
      if (busy_) {
        if (!pending_cancel_ec_) {
          pending_cancel_ec_ = failure_ec;
        }
        return;
      }
      busy_ = true;
      connect_attempts_ = session->connect_attempts();
      session_.reset();
    }

    busy_guard guard(callback_mutex_, busy_);
    const auto failed_address = format_session_address(session);
    session->stop();

    if (finish_deferred_cancel()) {
      guard.dismiss();
      return;
    }

    const auto decision = io::decide_http_retry(
      *retries_, default_retry_strategy_, retry_reason::socket_not_available, deadline_expiry_);
    if (decision.should_retry()) {
      guard.dismiss();
      schedule_backoff(retry_reason::socket_not_available, decision, failed_address);
      return;
    }

    if (finish_deferred_cancel()) {
      guard.dismiss();
      return;
    }
    const auto final_ec = decision.deadline_expired() ? timeout_ec() : failure_ec;
    guard.dismiss();
    complete_from_busy(final_ec, {});
  }

  void handle_buffered_response(const std::shared_ptr<io::http_session>& session,
                                std::error_code ec,
                                io::http_response resp)
  {
    refresh_dispatched();
    if (!ec) {
      invoke_response_handler({}, std::move(resp));
      return;
    }

    {
      const std::scoped_lock lock(callback_mutex_);
      if (!callback_) {
        return;
      }
      if (busy_) {
        if (!pending_cancel_ec_) {
          pending_cancel_ec_ = ec;
        }
        return;
      }
      busy_ = true;
    }
    busy_guard guard(callback_mutex_, busy_);

    const auto manager = session_manager_.lock();
    const bool retired =
      !manager || !session || session->pool_generation() != manager->current_generation();
    if (!retired && !session->has_protocol_error() && ec != errc::common::ambiguous_timeout &&
        ec != errc::common::unambiguous_timeout) {
      const auto reason = session->current_request_written()
                            ? retry_reason::socket_closed_while_in_flight
                            : retry_reason::socket_not_available;
      const auto decision =
        io::decide_http_retry(*retries_, default_retry_strategy_, reason, deadline_expiry_);
      if (decision.should_retry()) {
        const auto failed_address = format_session_address(session);
        {
          const std::scoped_lock lock(callback_mutex_);
          session_.reset();
        }
        if (!session->is_stopped()) {
          session->stop();
        }
        guard.dismiss();
        schedule_backoff(reason, decision, failed_address);
        return;
      }
      if (decision.deadline_expired()) {
        if (finish_deferred_cancel()) {
          guard.dismiss();
          return;
        }
        guard.dismiss();
        complete_from_busy(timeout_ec(), {});
        return;
      }
    }

    if (finish_deferred_cancel()) {
      guard.dismiss();
      return;
    }
    guard.dismiss();
    complete_from_busy(ec, std::move(resp));
  }

  void schedule_backoff(retry_reason reason,
                        const io::http_retry_decision& decision,
                        std::string failed_address)
  {
    std::error_code cancel_ec{};
    buffered_free_form_http_request_callback cancel_cb{};
    std::uint64_t wait_gen = 0;
    {
      const std::scoped_lock lock(callback_mutex_);
      busy_ = false;
      if (pending_cancel_ec_) {
        cancel_ec = std::exchange(pending_cancel_ec_, {});
        std::swap(cancel_cb, callback_);
      } else if (!callback_) {
        return;
      } else {
        wait_gen = ++retry_wait_generation_;
      }
    }
    if (cancel_ec) {
      if (cancel_cb) {
        deadline_.cancel();
        cancel_cb(buffered_http_response{ io::http_response{} }, cancel_ec);
      }
      return;
    }

    const auto manager = session_manager_.lock();
    if (!manager) {
      invoke_response_handler(errc::common::request_canceled, {});
      return;
    }

    auto wait = manager->schedule_retry(
      pool_generation_,
      decision.delay,
      decision.target,
      [self = shared_from_this(), wait_gen, failed_address = std::move(failed_address)](
        bool closed) mutable {
        self->on_retry_timer(wait_gen, closed, failed_address);
      },
      [this, reason, delay = decision.delay]() {
        static_cast<void>(delay);
        retries_->record_retry_attempt(reason);
        if (stats_collector_) {
          stats_collector_->count_retry(reason);
        }
        CB_LOG_DEBUG(R"(Scheduling buffered HTTP retry: {}, client_context_id="{}", attempt={}, )"
                     R"(reason={}, delay={}ms)",
                     request_.service,
                     request_.client_context_id,
                     retries_->retry_attempts(),
                     reason,
                     delay.count());
      });
    if (!wait) {
      invoke_response_handler(errc::common::request_canceled, {});
      return;
    }

    std::shared_ptr<io::http_retry_wait> to_cancel{};
    {
      const std::scoped_lock lock(callback_mutex_);
      if (!callback_) {
        to_cancel = std::move(wait);
      } else if (retry_wait_generation_ == wait_gen) {
        active_retry_wait_ = std::move(wait);
      }
    }
    if (to_cancel) {
      to_cancel->cancel();
    }
  }

  void on_retry_timer(std::uint64_t wait_gen, bool closed, const std::string& failed_address)
  {
    buffered_free_form_http_request_callback close_cb{};
    {
      const std::scoped_lock lock(callback_mutex_);
      if (!callback_) {
        return;
      }
      if (retry_wait_generation_ == wait_gen) {
        ++retry_wait_generation_;
        active_retry_wait_.reset();
      }
      if (closed) {
        std::swap(close_cb, callback_);
      } else {
        busy_ = true;
      }
    }
    if (closed) {
      if (close_cb) {
        deadline_.cancel();
        close_cb(buffered_http_response{ io::http_response{} }, errc::common::request_canceled);
      }
      return;
    }

    busy_guard guard(callback_mutex_, busy_);

    if (std::chrono::steady_clock::now() >= deadline_expiry_) {
      if (finish_deferred_cancel()) {
        guard.dismiss();
        return;
      }
      guard.dismiss();
      complete_from_busy(timeout_ec(), {});
      return;
    }

    const auto manager = session_manager_.lock();
    if (!manager) {
      guard.dismiss();
      complete_from_busy(errc::common::request_canceled, {});
      return;
    }

    const std::string undesired =
      request_.internal.target_node_uuid.empty() ? failed_address : std::string{};
    auto [ec, next_session] = check_out_for_generation(
      *manager, pool_generation_, request_, undesired, /* is_retry */ true);

    if (ec == errc::common::service_not_available && !next_session &&
        request_.internal.target_node_uuid.empty() && request_.endpoint.empty()) {
      if (finish_deferred_cancel()) {
        guard.dismiss();
        return;
      }
      const auto decision = io::decide_http_retry(
        *retries_, default_retry_strategy_, retry_reason::service_not_available, deadline_expiry_);
      if (decision.should_retry()) {
        guard.dismiss();
        schedule_backoff(retry_reason::service_not_available, decision, failed_address);
        return;
      }
      if (finish_deferred_cancel()) {
        guard.dismiss();
        return;
      }
      guard.dismiss();
      complete_from_busy(decision.deadline_expired() ? timeout_ec() : ec, {});
      return;
    }

    std::error_code cancel_ec{};
    buffered_free_form_http_request_callback done_cb{};
    {
      const std::scoped_lock lock(callback_mutex_);
      busy_ = false;
      guard.dismiss();
      if (pending_cancel_ec_) {
        cancel_ec = std::exchange(pending_cancel_ec_, {});
        std::swap(done_cb, callback_);
      } else if (ec || !next_session) {
        std::swap(done_cb, callback_);
      }
    }

    if (cancel_ec) {
      if (next_session) {
        if (next_session->is_connected()) {
          manager->check_in(request_.service, std::move(next_session));
        } else {
          next_session->stop(cancel_ec.message());
        }
      }
      if (done_cb) {
        deadline_.cancel();
        done_cb(buffered_http_response{ io::http_response{} }, cancel_ec);
      }
      return;
    }
    if (ec || !next_session) {
      if (done_cb) {
        deadline_.cancel();
        done_cb(buffered_http_response{ io::http_response{} },
                ec ? ec : errc::common::request_canceled);
      }
      return;
    }

    dispatch_session(std::move(next_session));
  }

  auto finish_deferred_cancel() -> bool
  {
    std::error_code cancel_ec{};
    buffered_free_form_http_request_callback callback{};
    std::shared_ptr<io::http_session> session;
    std::shared_ptr<io::http_retry_wait> retry_wait;
    {
      const std::scoped_lock lock(callback_mutex_);
      if (!pending_cancel_ec_) {
        return false;
      }
      busy_ = false;
      cancel_ec = std::exchange(pending_cancel_ec_, {});
      std::swap(callback, callback_);
      session = session_.lock();
      std::swap(retry_wait, active_retry_wait_);
    }
    if (retry_wait) {
      retry_wait->cancel();
    }
    if (session) {
      session->stop(cancel_ec.message());
    }
    if (callback) {
      deadline_.cancel();
      callback(buffered_http_response{ io::http_response{} }, cancel_ec);
    }
    return true;
  }

  void complete_from_busy(std::error_code ec, io::http_response resp)
  {
    buffered_free_form_http_request_callback callback{};
    {
      const std::scoped_lock lock(callback_mutex_);
      busy_ = false;
      std::swap(callback, callback_);
    }
    if (!callback) {
      return;
    }
    deadline_.cancel();
    callback(buffered_http_response{ std::move(resp) }, ec);
  }

  // Rereads the endpoints from the session. A resend after a refused client certificate writes the
  // request on a new connection.
  void refresh_dispatched()
  {
    const std::scoped_lock lock(callback_mutex_);
    if (const auto session = session_.lock(); session) {
      if (auto [from, to] = session->dispatched_endpoints(); !to.empty()) {
        dispatched_from_ = std::move(from);
        dispatched_to_ = std::move(to);
      }
    }
  }

  // Ends the request with a timeout unless a response took the callback first. The session is
  // stopped before the callback runs: the callback checks the session in, and check_in refuses a
  // stopped one. Returns whether this call took the callback.
  auto trigger_timeout() -> bool
  {
    refresh_dispatched();
    const std::error_code ec = timeout_ec();
    buffered_free_form_http_request_callback callback{};
    std::shared_ptr<io::http_session> session;
    std::shared_ptr<io::http_retry_wait> retry_wait;
    {
      const std::scoped_lock lock(callback_mutex_);
      if (busy_) {
        if (!pending_cancel_ec_) {
          pending_cancel_ec_ = ec;
        }
        return false;
      }
      std::swap(callback, callback_);
      session = session_.lock();
      std::swap(retry_wait, active_retry_wait_);
    }
    if (retry_wait) {
      retry_wait->cancel();
    }
    if (!callback) {
      return false;
    }
    if (session) {
      session->stop(ec.message());
    }
    callback(buffered_http_response{ io::http_response{} }, ec);
    return true;
  }

  asio::steady_timer deadline_;
  http_request request_;
  io::http_request encoded_;
  std::weak_ptr<io::http_session_manager> session_manager_;
  std::uint64_t pool_generation_{ 0 };
  std::shared_ptr<io::retry_context_base> retries_;
  std::shared_ptr<retry_strategy> default_retry_strategy_{ nullptr };
  std::shared_ptr<stats::periodic_stats_collector> stats_collector_{ nullptr };
  std::chrono::steady_clock::time_point deadline_expiry_{};
  std::atomic<bool> ever_dispatched_{ false };
  buffered_free_form_http_request_callback callback_;
  std::weak_ptr<io::http_session> session_;
  std::shared_ptr<io::http_retry_wait> active_retry_wait_{ nullptr };
  std::uint64_t retry_wait_generation_{ 0 };
  std::size_t connect_attempts_{ 0 };
  // Endpoints of the session send_to() dispatched on, guarded by callback_mutex_. Recorded because
  // session_ expires once the session is released.
  std::string dispatched_to_;
  std::string dispatched_from_;
  std::string dispatched_to_host_;
  bool busy_{ false };
  std::error_code pending_cancel_ec_{};
  mutable std::mutex callback_mutex_;
};

class http_component_impl
{
public:
  http_component_impl(asio::io_context& io,
                      core_sdk_shim shim,
                      std::shared_ptr<retry_strategy> default_retry_strategy)
    : io_{ io }
    , shim_{ std::move(shim) }
    , default_retry_strategy_{ std::move(default_retry_strategy) }
  {
  }

  [[nodiscard]] auto default_retry_strategy() const -> std::shared_ptr<retry_strategy>
  {
    return default_retry_strategy_;
  }

  [[nodiscard]] auto session_manager() const
    -> std::pair<std::error_code, std::shared_ptr<io::http_session_manager>>
  {
    return shim_.cluster.http_session_manager();
  }

  auto do_http_request(const http_request& request, free_form_http_request_callback&& callback)
    -> tl::expected<std::shared_ptr<pending_operation>, std::error_code>
  {
    std::shared_ptr<io::http_session_manager> session_manager;
    {
      auto [ec, sm] = shim_.cluster.http_session_manager();
      if (ec) {
        return tl::unexpected(ec);
      }
      session_manager = std::move(sm);
    }
    const auto generation =
      request.internal.pool_generation.value_or(session_manager->current_generation());
    auto fallback_strategy =
      default_retry_strategy_ ? default_retry_strategy_ : session_manager->default_retry_strategy();
    auto op = std::make_shared<pending_http_operation>(io_,
                                                       request,
                                                       session_manager,
                                                       generation,
                                                       std::move(fallback_strategy),
                                                       session_manager->stats_collector());

    send_http_operation(op, session_manager, generation, std::move(callback));
    return op;
  }

  auto do_http_request_buffered(const http_request& request,
                                buffered_free_form_http_request_callback&& callback)
    -> tl::expected<std::shared_ptr<pending_operation>, std::error_code>
  {
    std::shared_ptr<io::http_session_manager> session_manager;
    {
      auto [ec, sm] = shim_.cluster.http_session_manager();
      if (ec) {
        return tl::unexpected(ec);
      }
      session_manager = std::move(sm);
    }
    const auto generation =
      request.internal.pool_generation.value_or(session_manager->current_generation());
    auto fallback_strategy =
      default_retry_strategy_ ? default_retry_strategy_ : session_manager->default_retry_strategy();
    auto op = std::make_shared<pending_buffered_http_operation>(io_,
                                                                request,
                                                                session_manager,
                                                                generation,
                                                                std::move(fallback_strategy),
                                                                session_manager->stats_collector());

    send_http_operation(op, session_manager, generation, std::move(callback));
    return op;
  }

private:
  void send_http_operation(const std::shared_ptr<pending_http_operation>& op,
                           const std::shared_ptr<io::http_session_manager>& session_manager,
                           std::uint64_t generation,
                           free_form_http_request_callback&& callback)
  {
    std::shared_ptr<io::http_session> session;
    {
      auto [check_out_ec, s] = check_out_for_generation(
        *session_manager, generation, op->request(), {}, /* is_retry */ false);
      if (check_out_ec) {
        return callback(http_response{ io::http_streaming_response{} }, check_out_ec);
      }
      session = std::move(s);
    }
    // Not an owner: a completed operation that never reaches the stream end must not keep the
    // manager alive.
    op->set_stream_end_callback(
      [manager = std::weak_ptr{ session_manager },
       service = op->request().service](std::shared_ptr<io::http_session> served) {
        if (const auto m = manager.lock(); m) {
          m->check_in(service, std::move(served));
        }
      });
    op->set_tracer(session_manager->tracer());
    op->start([callback = std::move(callback)](auto resp, auto ec) mutable {
      callback(std::move(resp), ec);
    });
    op->dispatch_session(std::move(session));
  }

  void send_http_operation(const std::shared_ptr<pending_buffered_http_operation>& op,
                           const std::shared_ptr<io::http_session_manager>& session_manager,
                           std::uint64_t generation,
                           buffered_free_form_http_request_callback&& callback)
  {
    std::shared_ptr<io::http_session> session;
    {
      auto [check_out_ec, s] = check_out_for_generation(
        *session_manager, generation, op->request(), {}, /* is_retry */ false);
      if (check_out_ec) {
        // op->start() has not run, so the operation holds no callback to complete.
        return callback(buffered_http_response{ io::http_response{} }, check_out_ec);
      }
      session = std::move(s);
    }
    // Checks in only the session send_to() stored. A completion before send_to() leaves the
    // checked-out session to send_to(), which stops it. Checked in here, it could be taken by
    // another request before that stop.
    op->start([callback = std::move(callback),
               session_manager,
               weak_op = std::weak_ptr<pending_buffered_http_operation>{ op },
               service = op->request().service](auto resp, auto ec) mutable {
      callback(std::move(resp), ec);
      if (auto self = weak_op.lock(); self) {
        session_manager->check_in(service, self->session());
      }
    });
    op->dispatch_session(std::move(session));
  }

  asio::io_context& io_;
  core_sdk_shim shim_;
  std::shared_ptr<retry_strategy> default_retry_strategy_;
};

http_component::http_component(asio::io_context& io,
                               core_sdk_shim shim,
                               std::shared_ptr<retry_strategy> default_retry_strategy)
  : impl_{
    std::make_shared<http_component_impl>(io, std::move(shim), std::move(default_retry_strategy))
  }
{
}

auto
http_component::default_retry_strategy() const -> std::shared_ptr<retry_strategy>
{
  return impl_->default_retry_strategy();
}

auto
http_component::session_manager() const
  -> std::pair<std::error_code, std::shared_ptr<io::http_session_manager>>
{
  return impl_->session_manager();
}

auto
http_component::do_http_request(const http_request& request,
                                free_form_http_request_callback&& callback)
  -> tl::expected<std::shared_ptr<pending_operation>, std::error_code>
{
  return impl_->do_http_request(request, std::move(callback));
}

auto
http_component::do_http_request_buffered(const couchbase::core::http_request& request,
                                         buffered_free_form_http_request_callback&& callback)
  -> tl::expected<std::shared_ptr<pending_operation>, std::error_code>
{
  return impl_->do_http_request_buffered(request, std::move(callback));
}

} // namespace couchbase::core
