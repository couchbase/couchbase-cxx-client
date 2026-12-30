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

#include <couchbase/build_config.hxx>

#include "core/app_telemetry_meter.hxx"
#include "core/impl/bootstrap_error.hxx"
#include "core/logger/redaction.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/service_type_fmt.hxx"
#include "core/stats/periodic_stats_collector.hxx"
#include "core/tracing/constants.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/movable_function.hxx"
#include "http_error.hxx"
#include "http_retry.hxx"
#include "http_retry_wait.hxx"
#include "http_session.hxx"
#include "http_traits.hxx"
#include "retry_context.hxx"

#include <couchbase/fmt/retry_reason.hxx>
#include <couchbase/retry_strategy.hxx>
#include <couchbase/tracing/request_tracer.hxx>

#include <spdlog/fmt/fmt.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

namespace couchbase::core::operations
{

// Weakly bound callbacks supplied by http_session_manager::execute() so http_command can release
// pooled sessions before backoff, wait on generation-tracked retry timers, and re-checkout on
// wakeup without owning a strong reference back to the manager.
struct http_dispatch_hooks {
  std::function<std::pair<std::error_code, std::shared_ptr<io::http_session>>(
    service_type type,
    const std::string& preferred_node,
    const std::string& undesired_node)>
    check_out{};
  std::function<void(service_type type, std::shared_ptr<io::http_session> session)> check_in{};
  std::function<void(std::shared_ptr<io::http_session> session,
                     utils::movable_function<void(std::error_code)> callback)>
    connect{};
  std::function<std::shared_ptr<io::http_retry_wait>(std::chrono::milliseconds delay,
                                                     std::chrono::steady_clock::time_point target,
                                                     io::http_retry_wait::callback_type callback,
                                                     utils::movable_function<void()> on_scheduled)>
    schedule_retry{};
  std::function<bool(const io::http_session& session)> is_retired{};
};

template<typename Request>
struct http_command : public std::enable_shared_from_this<http_command<Request>> {
  using encoded_request_type = typename Request::encoded_request_type;
  using encoded_response_type = typename Request::encoded_response_type;
  using error_context_type = typename Request::error_context_type;
  using response_type = typename Request::response_type;
  using handler_type = utils::movable_function<void(response_type&&)>;

  asio::steady_timer deadline;
  Request request;
  std::string encoded_method_{};
  std::string encoded_path_{};
  std::shared_ptr<tracing::tracer_wrapper> tracer_;
#ifdef COUCHBASE_CXX_CLIENT_CREATE_OPERATION_SPAN_IN_CORE
  std::shared_ptr<couchbase::tracing::request_span> span_{ nullptr };
#endif
  std::shared_ptr<metrics::meter_wrapper> meter_{};
  std::shared_ptr<core::app_telemetry_meter> app_telemetry_meter_{ nullptr };
  // Not an owner: null once nothing else holds the session.
  std::weak_ptr<io::http_session> session_{};
  handler_type handler_{};
  mutable std::mutex handler_mutex_{};
  // True while send(), invoke_handler(), connect failure handling, or retry check_out owns
  // request/encoded state. A concurrent cancel() records pending_cancel_ec_ and returns false so
  // neither path races on those fields, and a final non-retrying response takes precedence over a
  // simultaneous deadline.
  bool busy_{ false };
  std::error_code pending_cancel_ec_{};
  // Set by send_to() if the request had not completed, guarded by handler_mutex_. Until then
  // session_for_check_in() returns null, so a completion before send_to() never pools the session.
  bool sent_{ false };
  // Guarded by handler_mutex_. complete() reports these, so its report does not depend on the
  // session still being alive. The target fields belong to the session set_command_session()
  // last assigned. The dispatched fields stay empty until send() dispatches.
  std::string target_node_uuid_{};
  std::string dispatched_from_{};
  std::string dispatched_to_{};
  std::string target_hostname_{};
  std::uint16_t target_port_{};
  std::chrono::milliseconds timeout_{};
  std::string client_context_id_;
  std::shared_ptr<couchbase::tracing::request_span> parent_span_{ nullptr };
  io::retry_context_base retries_;
  std::shared_ptr<couchbase::retry_strategy> default_retry_strategy_{ nullptr };
  std::shared_ptr<stats::periodic_stats_collector> stats_collector_{ nullptr };
  http_dispatch_hooks dispatch_hooks_{};
  std::string preferred_node_{};
  std::chrono::steady_clock::time_point started_at_{};
  std::chrono::steady_clock::time_point deadline_expiry_{};
  std::atomic<bool> ever_dispatched_{ false };
  std::shared_ptr<io::http_retry_wait> active_retry_wait_{ nullptr };
  std::uint64_t retry_wait_generation_{ 0 };
  std::size_t connect_attempts_{ 0 };

  static auto extract_retry_strategy(const Request& req)
    -> std::shared_ptr<couchbase::retry_strategy>
  {
    if constexpr (io::http_traits::supports_retry_strategy_v<Request>) {
      return req.retry_strategy;
    } else {
      return nullptr;
    }
  }

  http_command(asio::io_context& ctx,
               Request req,
               std::shared_ptr<tracing::tracer_wrapper> tracer,
               std::shared_ptr<metrics::meter_wrapper> meter,
               std::shared_ptr<core::app_telemetry_meter> app_telemetry_meter,
               std::chrono::milliseconds default_timeout,
               std::shared_ptr<couchbase::retry_strategy> default_retry_strategy = nullptr,
               std::shared_ptr<stats::periodic_stats_collector> stats_collector = nullptr,
               http_dispatch_hooks dispatch_hooks = {},
               std::string preferred_node = {})
    : deadline(ctx)
    , request(req)
    , tracer_(std::move(tracer))
    , meter_(std::move(meter))
    , app_telemetry_meter_(std::move(app_telemetry_meter))
    , timeout_(request.timeout.value_or(default_timeout))
    , client_context_id_(request.client_context_id.value_or(uuid::to_string(uuid::random())))
    , parent_span_(request.parent_span)
    , retries_(extract_retry_strategy(request),
               client_context_id_,
               io::http_traits::is_idempotent(request))
    , default_retry_strategy_(std::move(default_retry_strategy))
    , stats_collector_(std::move(stats_collector))
    , dispatch_hooks_(std::move(dispatch_hooks))
    , preferred_node_(std::move(preferred_node))
    , started_at_(std::chrono::steady_clock::now())
    , deadline_expiry_(io::compute_http_deadline(started_at_, timeout_))
  {
  }

  [[nodiscard]] auto timeout_ec() const -> std::error_code
  {
    if (retries_.idempotent()) {
      return errc::common::unambiguous_timeout;
    }
    if (ever_dispatched_.load(std::memory_order_acquire)) {
      return errc::common::ambiguous_timeout;
    }
    std::shared_ptr<io::http_session> session{};
    {
      const std::scoped_lock lock(handler_mutex_);
      session = session_.lock();
    }
    if (session && session->current_request_written()) {
      return errc::common::ambiguous_timeout;
    }
    return errc::common::unambiguous_timeout;
  }

  void start(handler_type&& handler)
  {
#ifdef COUCHBASE_CXX_CLIENT_CREATE_OPERATION_SPAN_IN_CORE
    span_ = tracer_->create_span(tracing::span_name_for_http_service(request.type), parent_span_);
    if (span_->uses_tags()) {
      span_->add_tag(tracing::attributes::op::service,
                     tracing::service_name_for_http_service(request.type));
    }
#endif

    started_at_ = std::chrono::steady_clock::now();
    deadline_expiry_ = io::compute_http_deadline(started_at_, timeout_);
    handler_ = std::move(handler);
    deadline.expires_at(deadline_expiry_);
    deadline.async_wait([self = this->shared_from_this()](std::error_code ec) {
      if (ec == asio::error::operation_aborted) {
        return;
      }
      if (!self->cancel(self->timeout_ec())) {
        return;
      }
      CB_LOG_DEBUG(R"(HTTP request timed out: {}, client_context_id="{}")",
                   self->request.type,
                   self->client_context_id_);
    });
  }

  // Dispatches on a checked-out session, connecting first through dispatch_hooks_.connect when the
  // session is not yet connected.
  void dispatch_session(const std::shared_ptr<io::http_session>& session)
  {
    if (!session) {
      complete_if_pending(errc::common::request_canceled);
      return;
    }
    if (session->is_connected()) {
      send_to();
      return;
    }
    if (!dispatch_hooks_.connect) {
      complete_if_pending(errc::common::request_canceled);
      return;
    }
    {
      const std::scoped_lock lock(handler_mutex_);
      if (!handler_) {
        return;
      }
      if (connect_attempts_ > 0) {
        session->set_connect_attempts(connect_attempts_);
      }
    }
    dispatch_hooks_.connect(session,
                            [self = this->shared_from_this(), session](std::error_code connect_ec) {
                              if (!connect_ec) {
                                {
                                  const std::scoped_lock lock(self->handler_mutex_);
                                  self->connect_attempts_ = 0;
                                }
                                self->send_to();
                                return;
                              }
                              self->handle_connect_failure(session, connect_ec);
                            });
  }

  // Stops the session and cancels any active retry wait, then completes the request with `ec`: the
  // completion checks the session in, and check_in refuses a stopped one. Returns false, and stops
  // nothing, when the handler was already taken, as by a response handled before a deadline
  // completion already queued: deadline.cancel() does not retract it, and the session then belongs
  // to the pool. Defers cancellation while encoding, decoding, or checking out a retry session so
  // a non-retrying response takes precedence over a simultaneous deadline and a retry aborts with
  // `ec`.
  auto cancel(std::error_code ec) -> bool
  {
    handler_type handler{};
    std::shared_ptr<io::http_session> session;
    std::shared_ptr<io::http_retry_wait> retry_wait;
    {
      const std::scoped_lock lock(handler_mutex_);
      if (busy_) {
        if (!pending_cancel_ec_) {
          pending_cancel_ec_ = ec;
        }
        return false;
      }
      handler = std::move(handler_);
      session = session_.lock();
      std::swap(retry_wait, active_retry_wait_);
    }
    if (!handler) {
      return false;
    }
    if (retry_wait) {
      retry_wait->cancel();
    }
    if (session) {
      session->stop(ec.message());
    }
    complete(std::move(handler), ec, {});
    return true;
  }

  void invoke_handler(std::error_code ec,
                      io::http_response&& msg,
                      bool allow_transport_retry = true)
  {
    std::shared_ptr<io::http_session> session;
    {
      const std::scoped_lock lock(handler_mutex_);
      if (!handler_) {
        return;
      }
      if (busy_) {
        if (ec && !pending_cancel_ec_) {
          pending_cancel_ec_ = ec;
        }
        return;
      }
      busy_ = true;
      session = session_.lock();
    }
    busy_scope busy_guard{ this };

    encoded_response_type encoded_resp{ std::move(msg) };
    std::optional<response_type> resp{};
    bool protocol_continuation = false;
    try {
      resp.emplace(decode_response(ec, encoded_resp));
    } catch (const priv::retry_http_request&) {
      protocol_continuation = true;
    }

    if (protocol_continuation) {
      busy_guard.dismiss();
      if (finish_deferred_cancel()) {
        return;
      }
      throw priv::retry_http_request{};
    }

    if (dispatch_hooks_.schedule_retry && encoded_resp.body.number_of_rows() == 0) {
      io::http_retry_classification classification{};
      bool session_reusable = false;
      if (ec) {
        if (allow_transport_retry && session && !is_session_retired(*session) &&
            !session->has_protocol_error() && ec != errc::common::ambiguous_timeout &&
            ec != errc::common::unambiguous_timeout) {
          classification.reason = session->current_request_written()
                                    ? retry_reason::socket_closed_while_in_flight
                                    : retry_reason::socket_not_available;
          classification.avoid_current_node = true;
        }
      } else {
        classification = io::http_traits::classify_response_retry(request, ec, encoded_resp, *resp);
        session_reusable = session && !session->is_stopped() && !is_session_retired(*session);
      }

      if (classification.reason != retry_reason::do_not_retry) {
        const auto decision = io::decide_http_retry(
          retries_, default_retry_strategy_, classification.reason, deadline_expiry_);
        if (decision.should_retry()) {
          busy_guard.dismiss();
          const auto failed_address = format_session_address(session);
          release_session_for_retry(std::move(session), session_reusable);
          schedule_backoff(
            classification.reason, decision, classification.avoid_current_node, failed_address);
          return;
        }
        if (decision.deadline_expired()) {
          busy_guard.dismiss();
          if (finish_deferred_cancel()) {
            return;
          }
          handler_type handler{};
          {
            const std::scoped_lock lock(handler_mutex_);
            busy_ = false;
            handler = std::move(handler_);
          }
          complete(std::move(handler), timeout_ec(), {});
          return;
        }
      }
    }

    busy_guard.dismiss();
    handler_type handler{};
    {
      const std::scoped_lock lock(handler_mutex_);
      busy_ = false;
      handler = std::move(handler_);
    }
    finish_response(std::move(handler), ec, std::move(*resp));
  }

  auto decode_response(std::error_code ec, encoded_response_type& encoded_resp) -> response_type
  {
    auto make_context = [&]() {
      error_context_type ctx{};
      ctx.ec = ec;
      ctx.client_context_id = client_context_id_;
      ctx.http_status = encoded_resp.status_code;
      ctx.http_body = encoded_resp.body.data();
      ctx.retry_attempts = retries_.retry_attempts();
      ctx.retry_reasons = retries_.retry_reasons();
      {
        const std::scoped_lock lock(handler_mutex_);
        ctx.method = encoded_method_;
        ctx.path = encoded_path_;
        // A request completed before any dispatch leaves last_dispatched_from/to unset.
        if (!dispatched_to_.empty()) {
          // A resend after a refused client certificate writes the request on a new connection.
          if (const auto session = session_.lock(); session) {
            if (auto [from, to] = session->dispatched_endpoints(); !to.empty()) {
              dispatched_from_ = std::move(from);
              dispatched_to_ = std::move(to);
            }
          }
          ctx.last_dispatched_from = dispatched_from_;
          ctx.last_dispatched_to = dispatched_to_;
        }
        ctx.hostname = target_hostname_;
        ctx.port = target_port_;
      }
      return ctx;
    };

    // Can raise priv::retry_http_request for protocol continuations (non-enhanced PREPARE).
    return io::complete_http_response(request, make_context, encoded_resp);
  }

  void complete(handler_type handler, std::error_code ec, io::http_response&& msg)
  {
    if (!handler) {
      return;
    }
    encoded_response_type encoded_resp{ std::move(msg) };
    auto resp = decode_response(ec, encoded_resp);
    finish_response(std::move(handler), ec, std::move(resp));
  }

  void finish_response(handler_type handler, std::error_code ec, response_type&& resp)
  {
    if (!handler) {
      return;
    }
    // Single-owner cancellation: only the thread that claimed handler_ executes this call.
    deadline.cancel();

    std::string node_uuid;
    {
      const std::scoped_lock lock(handler_mutex_);
      node_uuid = target_node_uuid_;
    }
    const auto final_ec = resp.ctx.ec ? resp.ctx.ec : ec;
    auto telemetry_recorder = app_telemetry_meter_->value_recorder(node_uuid, {});
    telemetry_recorder->update_counter(total_counter_for_service_type(request.type));
    if (final_ec == errc::common::ambiguous_timeout ||
        final_ec == errc::common::unambiguous_timeout) {
      telemetry_recorder->update_counter(timedout_counter_for_service_type(request.type));
    } else if (final_ec == errc::common::request_canceled) {
      telemetry_recorder->update_counter(canceled_counter_for_service_type(request.type));
    }

#ifdef COUCHBASE_CXX_CLIENT_CREATE_OPERATION_SPAN_IN_CORE
    if (meter_) {
      metrics::metric_attributes attrs{
        tracing::service_name_for_http_service(request.type),
        request.observability_identifier,
        metrics::standardized_error_type(final_ec),
      };
      meter_->record_value(std::move(attrs), started_at_);
    }
    if (span_) {
      if (span_->uses_tags()) {
        span_->add_tag(tracing::attributes::op::retry_count, retries_.retry_attempts());
      }
      span_->end();
      span_ = nullptr;
    }
#endif

    handler(std::move(resp));
  }

  void send_to()
  {
    bool completed = false;
    {
      const std::scoped_lock lock(handler_mutex_);
      completed = !handler_;
      sent_ = !completed;
    }
    if (completed) {
      // The completion ran with sent_ false, so session_for_check_in() gave it no session. Stopped
      // here unless cancel() already stopped it; on_stop takes it off the busy list.
      if (const auto session = session_.lock(); session) {
        session->stop("request already completed");
      }
      return;
    }
    send();
  }

  void set_command_session(const std::shared_ptr<io::http_session>& session)
  {
    const std::scoped_lock lock(handler_mutex_);
    session_ = session;
    sent_ = false;
    target_node_uuid_ = session->node_uuid();
    target_hostname_ = session->http_context().hostname;
    target_port_ = session->http_context().port;
  }

  // The session the completion checks in: the one send_to() sent on, or null. A completion before
  // send_to() gets null, so a session send_to() is about to stop is never pooled first.
  [[nodiscard]] auto session_for_check_in() -> std::shared_ptr<io::http_session>
  {
    const std::scoped_lock lock(handler_mutex_);
    return sent_ ? session_.lock() : nullptr;
  }

  [[nodiscard]] auto deadline_expiry() const -> std::chrono::time_point<std::chrono::steady_clock>
  {
    return deadline_expiry_;
  }

private:
  struct busy_scope {
    http_command* cmd;
    ~busy_scope()
    {
      if (cmd != nullptr) {
        const std::scoped_lock lock(cmd->handler_mutex_);
        cmd->busy_ = false;
      }
    }
    void dismiss() noexcept
    {
      cmd = nullptr;
    }
  };

  [[nodiscard]] auto has_pending_cancel() -> bool
  {
    const std::scoped_lock lock(handler_mutex_);
    return static_cast<bool>(pending_cancel_ec_);
  }

  [[nodiscard]] auto is_session_retired(const io::http_session& session) const -> bool
  {
    return dispatch_hooks_.is_retired && dispatch_hooks_.is_retired(session);
  }

  [[nodiscard]] static auto format_session_address(const std::shared_ptr<io::http_session>& session)
    -> std::string
  {
    if (!session) {
      return {};
    }
    return fmt::format("{}:{}", session->hostname(), session->port());
  }

  void complete_if_pending(std::error_code ec)
  {
    handler_type handler{};
    {
      const std::scoped_lock lock(handler_mutex_);
      handler = std::move(handler_);
    }
    complete(std::move(handler), ec, {});
  }

  void release_session_for_retry(std::shared_ptr<io::http_session> session, bool reusable)
  {
    {
      const std::scoped_lock lock(handler_mutex_);
      session_.reset();
      sent_ = false;
    }
    if (!session) {
      return;
    }
    if (reusable && dispatch_hooks_.check_in) {
      dispatch_hooks_.check_in(request.type, std::move(session));
    } else if (!session->is_stopped()) {
      session->stop();
    }
  }

  void handle_connect_failure(const std::shared_ptr<io::http_session>& session,
                              std::error_code connect_ec)
  {
    {
      std::unique_lock lock(handler_mutex_);
      if (!handler_) {
        lock.unlock();
        if (session && !session->is_stopped()) {
          session->stop();
        }
        return;
      }
      if (busy_) {
        if (!pending_cancel_ec_) {
          pending_cancel_ec_ = connect_ec;
        }
        return;
      }
      busy_ = true;
      if (session) {
        connect_attempts_ = session->connect_attempts();
      }
    }
    busy_scope busy_guard{ this };

    const bool retired = !session || is_session_retired(*session);
    const auto failed_address = format_session_address(session);
    release_session_for_retry(session, /* reusable */ false);

    if (has_pending_cancel()) {
      busy_guard.dismiss();
      if (finish_deferred_cancel()) {
        return;
      }
    }
    if (retired || connect_ec == errc::common::request_canceled ||
        !dispatch_hooks_.schedule_retry) {
      busy_guard.dismiss();
      handler_type handler{};
      {
        const std::scoped_lock lock(handler_mutex_);
        busy_ = false;
        handler = std::move(handler_);
      }
      complete(std::move(handler), errc::common::request_canceled, {});
      return;
    }

    const auto decision = io::decide_http_retry(
      retries_, default_retry_strategy_, retry_reason::socket_not_available, deadline_expiry_);
    if (decision.should_retry()) {
      busy_guard.dismiss();
      schedule_backoff(retry_reason::socket_not_available,
                       decision,
                       /* avoid_current_node */ true,
                       failed_address);
      return;
    }

    busy_guard.dismiss();
    if (finish_deferred_cancel()) {
      return;
    }
    const auto final_ec = decision.deadline_expired() ? timeout_ec() : connect_ec;
    handler_type handler{};
    {
      const std::scoped_lock lock(handler_mutex_);
      busy_ = false;
      handler = std::move(handler_);
    }
    complete(std::move(handler), final_ec, {});
  }

  void schedule_backoff(retry_reason reason,
                        const io::http_retry_decision& decision,
                        bool avoid_current_node,
                        std::string failed_address)
  {
    std::error_code cancel_ec{};
    handler_type cancel_handler{};
    std::uint64_t wait_gen = 0;
    {
      const std::scoped_lock lock(handler_mutex_);
      busy_ = false;
      if (pending_cancel_ec_) {
        cancel_ec = std::exchange(pending_cancel_ec_, {});
        cancel_handler = std::move(handler_);
      } else if (!handler_) {
        return;
      } else {
        wait_gen = ++retry_wait_generation_;
      }
    }
    if (cancel_ec) {
      complete(std::move(cancel_handler), cancel_ec, {});
      return;
    }

    auto wait = dispatch_hooks_.schedule_retry(
      decision.delay,
      decision.target,
      [self = this->shared_from_this(),
       wait_gen,
       avoid_current_node,
       failed_address = std::move(failed_address)](bool closed) mutable {
        self->on_retry_timer(wait_gen, closed, avoid_current_node, failed_address);
      },
      [this, reason, delay = decision.delay]() {
        static_cast<void>(delay);
        retries_.record_retry_attempt(reason);
        if (stats_collector_) {
          stats_collector_->count_retry(reason);
        }
        CB_LOG_DEBUG(
          R"(Scheduling HTTP retry: {}, client_context_id="{}", attempt={}, reason={}, delay={}ms)",
          request.type,
          client_context_id_,
          retries_.retry_attempts(),
          reason,
          delay.count());
      });

    if (!wait) {
      complete_if_pending(errc::common::request_canceled);
      return;
    }

    std::shared_ptr<io::http_retry_wait> to_cancel{};
    {
      const std::scoped_lock lock(handler_mutex_);
      if (!handler_) {
        to_cancel = std::move(wait);
      } else if (retry_wait_generation_ == wait_gen) {
        active_retry_wait_ = std::move(wait);
      }
    }
    if (to_cancel) {
      to_cancel->cancel();
    }
  }

  void on_retry_timer(std::uint64_t wait_gen,
                      bool closed,
                      bool avoid_current_node,
                      const std::string& failed_address)
  {
    handler_type close_handler{};
    {
      const std::scoped_lock lock(handler_mutex_);
      if (!handler_) {
        return;
      }
      if (retry_wait_generation_ == wait_gen) {
        ++retry_wait_generation_;
        active_retry_wait_.reset();
      }
      if (closed) {
        close_handler = std::move(handler_);
      } else {
        busy_ = true;
      }
    }
    if (closed) {
      complete(std::move(close_handler), errc::common::request_canceled, {});
      return;
    }
    busy_scope busy_guard{ this };

    if (std::chrono::steady_clock::now() >= deadline_expiry_) {
      busy_guard.dismiss();
      if (finish_deferred_cancel()) {
        return;
      }
      handler_type handler{};
      {
        const std::scoped_lock lock(handler_mutex_);
        busy_ = false;
        handler = std::move(handler_);
      }
      complete(std::move(handler), timeout_ec(), {});
      return;
    }

    const std::string undesired =
      (avoid_current_node && preferred_node_.empty()) ? failed_address : std::string{};
    auto [ec, next_session] =
      dispatch_hooks_.check_out
        ? dispatch_hooks_.check_out(request.type, preferred_node_, undesired)
        : std::pair<std::error_code, std::shared_ptr<io::http_session>>{
            errc::common::request_canceled,
            nullptr,
          };

    if (ec == errc::common::service_not_available && !next_session && preferred_node_.empty() &&
        dispatch_hooks_.schedule_retry) {
      if (has_pending_cancel()) {
        busy_guard.dismiss();
        if (finish_deferred_cancel()) {
          return;
        }
      }
      const auto decision = io::decide_http_retry(
        retries_, default_retry_strategy_, retry_reason::service_not_available, deadline_expiry_);
      if (decision.should_retry()) {
        busy_guard.dismiss();
        schedule_backoff(
          retry_reason::service_not_available, decision, /* avoid_current_node */ false, {});
        return;
      }
      if (decision.deadline_expired()) {
        ec = timeout_ec();
      }
    }

    busy_guard.dismiss();
    std::error_code cancel_ec{};
    handler_type done_handler{};
    {
      const std::scoped_lock lock(handler_mutex_);
      busy_ = false;
      if (pending_cancel_ec_) {
        cancel_ec = std::exchange(pending_cancel_ec_, {});
        done_handler = std::move(handler_);
      } else if (ec || !next_session) {
        done_handler = std::move(handler_);
      } else {
        session_ = next_session;
        sent_ = false;
        target_node_uuid_ = next_session->node_uuid();
        target_hostname_ = next_session->http_context().hostname;
        target_port_ = next_session->http_context().port;
      }
    }

    if (cancel_ec) {
      if (next_session) {
        if (next_session->is_connected() && dispatch_hooks_.check_in) {
          dispatch_hooks_.check_in(request.type, std::move(next_session));
        } else {
          next_session->stop(cancel_ec.message());
        }
      }
      complete(std::move(done_handler), cancel_ec, {});
      return;
    }
    if (ec || !next_session) {
      complete(std::move(done_handler), ec ? ec : errc::common::request_canceled, {});
      return;
    }

    dispatch_session(next_session);
  }

  // Clears busy_ and completes any cancellation deferred while encoding, decoding, or checking out
  // a retry session. Returns true when a deferred cancellation completed the command.
  auto finish_deferred_cancel() -> bool
  {
    std::error_code cancel_ec{};
    handler_type handler{};
    std::shared_ptr<io::http_session> cancel_session;
    std::shared_ptr<io::http_retry_wait> retry_wait;
    {
      const std::scoped_lock lock(handler_mutex_);
      busy_ = false;
      if (pending_cancel_ec_) {
        cancel_ec = std::exchange(pending_cancel_ec_, {});
        handler = std::move(handler_);
        cancel_session = session_.lock();
        std::swap(retry_wait, active_retry_wait_);
      }
    }
    if (!cancel_ec) {
      return false;
    }
    if (retry_wait) {
      retry_wait->cancel();
    }
    if (cancel_session) {
      cancel_session->stop(cancel_ec.message());
    }
    complete(std::move(handler), cancel_ec, {});
    return true;
  }

  void send()
  {
    std::shared_ptr<io::http_session> session;
    {
      const std::scoped_lock lock(handler_mutex_);
      if (!handler_) {
        return;
      }
      busy_ = true;
      session = session_.lock();
    }

    if (!session) {
      if (finish_deferred_cancel()) {
        return;
      }
      return invoke_handler(errc::common::request_canceled, {}, /* allow_transport_retry */ false);
    }

    const auto now = std::chrono::steady_clock::now();
    if (retries_.retry_attempts() > 0 && now >= deadline_expiry_) {
      if (finish_deferred_cancel()) {
        return;
      }
      return invoke_handler(timeout_ec(), {}, /* allow_transport_retry */ false);
    }
    const auto attempt_timeout =
      std::clamp(std::chrono::ceil<std::chrono::milliseconds>(deadline_expiry_ - now),
                 std::chrono::milliseconds{ 1 },
                 std::max(timeout_, std::chrono::milliseconds{ 1 }));

    encoded_request_type attempt_request{};
    attempt_request.type = request.type;
    attempt_request.client_context_id = client_context_id_;
    attempt_request.timeout = attempt_timeout;
    std::error_code encode_ec{};
    try {
      encode_ec = request.encode_to(attempt_request, session->http_context());
    } catch (...) {
      const std::scoped_lock lock(handler_mutex_);
      busy_ = false;
      throw;
    }
    if (encode_ec) {
      if (finish_deferred_cancel()) {
        return;
      }
      return invoke_handler(encode_ec, {}, /* allow_transport_retry */ false);
    }
    attempt_request.headers["client-context-id"] = client_context_id_;

    CB_LOG_TRACE(
      R"({} HTTP request: {}, method={}, path="{}", client_context_id="{}", timeout={}ms)",
      session->log_prefix(),
      attempt_request.type,
      attempt_request.method,
      logger::user_data(attempt_request.path),
      client_context_id_,
      attempt_timeout.count());

    auto dispatch_span = create_dispatch_span(*session);

    {
      std::error_code cancel_ec{};
      handler_type handler{};
      std::shared_ptr<io::http_session> cancel_session;
      {
        const std::scoped_lock lock(handler_mutex_);
        busy_ = false;
        encoded_method_ = attempt_request.method;
        encoded_path_ = attempt_request.path;
        if (pending_cancel_ec_) {
          cancel_ec = std::exchange(pending_cancel_ec_, {});
          handler = std::move(handler_);
          cancel_session = session_.lock();
        } else {
          dispatched_from_ = session->local_address();
          dispatched_to_ = session->remote_address();
        }
      }
      if (cancel_ec) {
        dispatch_span->end();
        if (cancel_session) {
          cancel_session->stop(cancel_ec.message());
        }
        return complete(std::move(handler), cancel_ec, {});
      }
    }

    if (session->write_and_subscribe(
          attempt_request,
          [self = this->shared_from_this(),
           session,
           dispatch_span = std::move(dispatch_span),
           start = std::chrono::steady_clock::now()](std::error_code ec, io::http_response&& msg) {
            if (ec == asio::error::operation_aborted) {
              dispatch_span->end();
              return self->invoke_handler(
                self->timeout_ec(), std::move(msg), /* allow_transport_retry */ false);
            }

            dispatch_span->end();

            {
              auto latency = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - start);
              self->app_telemetry_meter_->value_recorder(session->node_uuid(), {})
                ->record_latency(latency_for_service_type(self->request.type), latency);
            }

            CB_LOG_TRACE(
              R"({} HTTP response: {}, client_context_id="{}", ec={}, status={}, body={})",
              session->log_prefix(),
              self->request.type,
              self->client_context_id_,
              ec.message(),
              msg.status_code,
              // Views, not strings: the arms have different types, so a plain ternary
              // built a std::string and copied the whole body in on every non-200.
              // Only the arm that carries a body is tagged. "[hidden]" is a constant the
              // SDK substituted, and hashing it would leave a reader unable to tell a body
              // the SDK withheld from one the redaction tool replaced.
              logger::user_data_if(msg.status_code != 200,
                                   msg.status_code == 200 ? std::string_view{ "[hidden]" }
                                                          : std::string_view{ msg.body.data() }));
            bool allow_transport_retry = true;
            if (auto parser_ec = msg.body.ec(); !ec && parser_ec) {
              ec = parser_ec;
              allow_transport_retry = false;
            }
            try {
              self->invoke_handler(ec, std::move(msg), allow_transport_retry);
            } catch (const priv::retry_http_request&) {
              self->send();
            }
          })) {
      ever_dispatched_.store(true, std::memory_order_release);
    }
  }

  [[nodiscard]] auto create_dispatch_span(io::http_session& session) const
    -> std::shared_ptr<couchbase::tracing::request_span>
  {
#ifdef COUCHBASE_CXX_CLIENT_CREATE_OPERATION_SPAN_IN_CORE
    std::shared_ptr<couchbase::tracing::request_span> dispatch_span =
      tracer_->create_span(tracing::operation::step_dispatch, span_);
#else
    std::shared_ptr<couchbase::tracing::request_span> dispatch_span =
      tracer_->create_span(tracing::operation::step_dispatch, parent_span_);
#endif
    if (dispatch_span->uses_tags()) {
      dispatch_span->add_tag(tracing::attributes::dispatch::network_transport, "tcp");
      dispatch_span->add_tag(tracing::attributes::dispatch::operation_id, client_context_id_);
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
};

} // namespace couchbase::core::operations
