/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2026. Couchbase, Inc.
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

#include "analytics_stream_component.hxx"

#include "free_form_http_request.hxx"
#include "http_component.hxx"
#include "impl/bootstrap_error.hxx"
#include "io/http_retry.hxx"
#include "io/http_session_manager.hxx"
#include "io/retry_context.hxx"
#include "logger/logger.hxx"
#include "operations/analytics_response_parsing.hxx"
#include "operations/document_analytics.hxx"
#include "pending_operation.hxx"
#include "pending_operation_connection_info.hxx"
#include "platform/uuid.h"
#include "service_type.hxx"
#include "stats/periodic_stats_collector.hxx"
#include "utils/json.hxx"

#include <couchbase/error_codes.hxx>
#include <couchbase/fmt/retry_reason.hxx>

#include <asio/error.hpp>
#include <asio/io_context.hpp>
#include <asio/steady_timer.hpp>
#include <spdlog/fmt/fmt.h>
#include <tao/json/value.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <system_error>
#include <utility>

namespace couchbase::core
{
namespace
{
auto
to_error_code(std::error_code err) -> std::error_code
{
  return err;
}

auto
build_streaming_analytics_body(const operations::analytics_request& request,
                               const std::string& client_context_id,
                               std::chrono::milliseconds timeout) -> std::string
{
  tao::json::value body{};

  // The remaining options are identical to the buffered analytics path; share one encoder so the
  // two stay byte-for-byte consistent. This runs first so the control fields set below always win
  // over any same-named `raw` entry a caller may have supplied.
  if (auto ec = operations::encode_analytics_options(body, request); ec) {
    throw std::system_error(ec);
  }

  body["client_context_id"] = client_context_id;
  body["statement"] = request.statement;
  // The server-side timeout is sent unmodified here — unlike the query path, which shaves 500ms so
  // it observes the engine's timeout before its own. This mirrors the buffered analytics path
  // (document_analytics), which likewise does not tighten the engine deadline; keep them
  // consistent.
  body["timeout"] = fmt::format("{}ms", timeout.count());

  return utils::json::generate(body);
}
} // namespace

class analytics_stream_component_impl
  : public std::enable_shared_from_this<analytics_stream_component_impl>
{
public:
  analytics_stream_component_impl(asio::io_context& io,
                                  http_component http,
                                  std::chrono::milliseconds default_timeout,
                                  row_streamer_options streaming_options)
    : io_{ io }
    , http_{ std::move(http) }
    , default_timeout_{ default_timeout }
    , streaming_options_{ streaming_options }
  {
  }

  void execute(operations::analytics_request request,
               analytics_stream_component::handler_type&& handler)
  {
    const std::string client_context_id =
      request.client_context_id.value_or(uuid::to_string(uuid::random()));
    const std::chrono::milliseconds timeout = request.timeout.value_or(default_timeout_);

    http_request http_req{ service_type::analytics, "POST" };
    http_req.path = "/query/service";

    auto base_ctx = std::make_shared<error_context::analytics>();
    base_ctx->client_context_id = client_context_id;
    base_ctx->statement = request.statement;
    base_ctx->method = http_req.method;
    base_ctx->path = http_req.path;

    try {
      http_req.body = build_streaming_analytics_body(request, client_context_id, timeout);
    } catch (const std::exception&) {
      // A caller-supplied raw/parameter value that is not valid JSON fails encoding; surface it as
      // invalid_argument rather than letting the exception escape the public API.
      base_ctx->ec = errc::common::invalid_argument;
      return handler({}, std::move(*base_ctx));
    }
    base_ctx->parameters = http_req.body;
    http_req.timeout = timeout;
    http_req.client_context_id = client_context_id;
    http_req.is_read_only = request.readonly;
    http_req.retry_strategy = request.retry_strategy;
    http_req.headers["connection"] = "keep-alive";
    http_req.headers["content-type"] = "application/json";
    if (request.priority) {
      http_req.headers["analytics-priority"] = "-1";
    }
    if (request.parent_span) {
      http_req.parent_span = request.parent_span;
    }

    auto state = std::make_shared<attempt_state>();
    state->owner = shared_from_this();
    state->request = std::move(request);
    state->client_context_id = client_context_id;
    state->original_timeout = timeout;
    state->deadline = io::compute_http_deadline(std::chrono::steady_clock::now(), timeout);
    state->retries = std::make_shared<io::retry_context_base>(
      http_req.retry_strategy, client_context_id, http_req.is_read_only || http_req.is_idempotent);
    state->default_strategy = http_.default_retry_strategy();
    if (auto [ec, manager] = http_.session_manager(); !ec && manager) {
      state->session_manager = manager;
      state->pool_generation = manager->current_generation();
      state->stats_collector = manager->stats_collector();
      if (!state->default_strategy) {
        state->default_strategy = manager->default_retry_strategy();
      }
    }
    state->base_req = std::move(http_req);
    state->base_ctx = std::move(base_ctx);
    state->callback_state = std::make_shared<callback_state_type>(std::move(handler));

    state->dispatch_attempt({}, /* is_retry */ false);
  }

private:
  struct callback_state_type {
    explicit callback_state_type(analytics_stream_component::handler_type h)
      : handler{ std::move(h) }
    {
    }

    analytics_stream_component::handler_type handler;
    std::mutex mutex{};
    bool invoked{ false };
  };

  struct dispatch_slot {
    std::mutex mutex{};
    bool returned{ false };
    std::weak_ptr<pending_operation> op{};
    std::optional<std::error_code> parked{};
  };

  struct attempt_state : public std::enable_shared_from_this<attempt_state> {
    std::shared_ptr<analytics_stream_component_impl> owner;
    operations::analytics_request request{};
    std::string client_context_id{};
    http_request base_req;
    std::shared_ptr<error_context::analytics> base_ctx;
    std::shared_ptr<callback_state_type> callback_state;
    std::shared_ptr<io::retry_context_base> retries;
    std::shared_ptr<retry_strategy> default_strategy;
    std::shared_ptr<stats::periodic_stats_collector> stats_collector;
    std::weak_ptr<io::http_session_manager> session_manager;
    std::optional<std::uint64_t> pool_generation{};
    std::chrono::milliseconds original_timeout{};
    std::chrono::steady_clock::time_point deadline{};
    bool ever_dispatched{ false };

    void finish(analytics_stream stream, std::error_code ec) const
    {
      base_ctx->ec = ec;
      base_ctx->retry_attempts = retries->retry_attempts();
      base_ctx->retry_reasons = retries->retry_reasons();
      owner->invoke(callback_state, std::move(stream), std::move(*base_ctx));
    }

    void fail_dispatch(const std::shared_ptr<pending_operation>& op, std::error_code ec) const
    {
      if (const auto info = std::dynamic_pointer_cast<pending_operation_connection_info>(op);
          info) {
        if (auto to = info->dispatched_to(); !to.empty()) {
          base_ctx->last_dispatched_to = std::move(to);
          base_ctx->last_dispatched_from = info->dispatched_from();
        }
      }
      finish({}, ec);
    }

    void dispatch_attempt(const std::string& undesired_endpoint, bool is_retry)
    {
      const auto now = std::chrono::steady_clock::now();
      if (now >= deadline) {
        const auto timeout_ec = (retries->idempotent() || !ever_dispatched)
                                  ? errc::common::unambiguous_timeout
                                  : errc::common::ambiguous_timeout;
        finish({}, timeout_ec);
        return;
      }

      const auto remaining =
        std::clamp(std::chrono::ceil<std::chrono::milliseconds>(deadline - now),
                   std::chrono::milliseconds{ 1 },
                   std::max(original_timeout, std::chrono::milliseconds{ 1 }));

      http_request req = base_req;
      req.timeout = remaining;
      req.internal.deadline = deadline;
      req.internal.retry_context = retries;
      req.internal.pool_generation = pool_generation;
      if (!undesired_endpoint.empty() && req.internal.target_node_uuid.empty() &&
          req.endpoint.empty()) {
        req.internal.undesired_endpoint = undesired_endpoint;
      }
      if (is_retry) {
        try {
          req.body = build_streaming_analytics_body(request, client_context_id, remaining);
        } catch (const std::exception&) {
          finish({}, errc::common::invalid_argument);
          return;
        }
        base_ctx->parameters = req.body;
      }

      const auto slot = std::make_shared<dispatch_slot>();
      auto self = shared_from_this();
      auto op = owner->http_.do_http_request(
        req, [self, slot](http_response resp, std::error_code err) mutable {
          if (auto ec = to_error_code(err)) {
            std::shared_ptr<pending_operation> dispatched{};
            {
              const std::scoped_lock lock{ slot->mutex };
              if (!slot->returned) {
                slot->parked = ec;
                return;
              }
              dispatched = slot->op.lock();
            }
            self->fail_dispatch(dispatched, ec);
            return;
          }

          self->ever_dispatched = true;
          const auto resp_status = resp.status_code();
          self->base_ctx->http_status = resp_status;
          const auto dispatch_info = resp.dispatch_info();
          self->base_ctx->hostname = dispatch_info.hostname;
          self->base_ctx->port = dispatch_info.port;
          if (!dispatch_info.remote_address.empty()) {
            self->base_ctx->last_dispatched_to = dispatch_info.remote_address;
          }
          if (!dispatch_info.local_address.empty()) {
            self->base_ctx->last_dispatched_from = dispatch_info.local_address;
          }
          const std::string failed_endpoint =
            dispatch_info.hostname.empty() || dispatch_info.port == 0
              ? std::string{}
              : fmt::format("{}:{}", dispatch_info.hostname, dispatch_info.port);

          if (std::chrono::steady_clock::now() >= self->deadline) {
            resp.close();
            const auto timeout_err = self->retries->idempotent() ? errc::common::unambiguous_timeout
                                                                 : errc::common::ambiguous_timeout;
            self->finish({}, timeout_err);
            return;
          }

          auto options = self->owner->streaming_options_;
          options.idle_timeout = self->original_timeout;
          options.is_read_only = self->retries->idempotent();
          auto stream =
            std::make_shared<analytics_stream>(self->owner->io_, resp.body(), options, resp_status);

          // Bound the preamble read to the operation deadline while keeping options.idle_timeout
          // intact for post-preamble row streaming. State: 0=active, 1=callback claimed, 2=expired.
          auto preamble_state = std::make_shared<std::atomic<int>>(0);
          auto preamble_timer = std::make_shared<asio::steady_timer>(self->owner->io_);
          preamble_timer->expires_at(self->deadline);
          preamble_timer->async_wait([weak_stream = std::weak_ptr<analytics_stream>{ stream },
                                      preamble_state](std::error_code timer_ec) {
            if (timer_ec == asio::error::operation_aborted) {
              return;
            }
            int expected = 0;
            if (preamble_state->compare_exchange_strong(expected, 2, std::memory_order_acq_rel)) {
              if (auto s = weak_stream.lock(); s) {
                s->cancel();
              }
            }
          });

          stream->start(
            [self, stream, preamble_timer, preamble_state, resp_status, failed_endpoint](
              std::error_code early_error) mutable {
              int expected = 0;
              const bool claimed =
                preamble_state->compare_exchange_strong(expected, 1, std::memory_order_acq_rel);
              preamble_timer->cancel();
              if (!claimed) {
                const auto timeout_err = self->retries->idempotent()
                                           ? errc::common::unambiguous_timeout
                                           : errc::common::ambiguous_timeout;
                self->finish({}, timeout_err);
                return;
              }
              if (!early_error) {
                self->finish(std::move(*stream), {});
                return;
              }

              const auto details = stream->error_details();
              // Tear the underlying body down before consulting retry_strategy or sleeping so the
              // connection is released during backoff.
              stream->cancel();

              const bool empty_body =
                early_error == errc::common::parsing_failure && details.raw.empty();
              if (resp_status == 503 && empty_body) {
                early_error = errc::common::service_not_available;
              }

              operations::analytics_response::analytics_meta_data meta{};
              bool parsed_meta = false;
              if (!details.raw.empty()) {
                try {
                  auto payload = utils::json::parse(details.raw);
                  if (payload.is_object()) {
                    meta = operations::parse_analytics_meta(payload);
                    parsed_meta = true;
                  }
                } catch (const std::exception&) {
                  parsed_meta = false;
                }
              }

              if (empty_body || parsed_meta) {
                const auto reason =
                  operations::classify_analytics_retry(meta, resp_status, empty_body);
                if (reason != retry_reason::do_not_retry) {
                  const auto decision = io::decide_http_retry(
                    *self->retries, self->default_strategy, reason, self->deadline);
                  if (decision.should_retry()) {
                    if (const auto manager = self->session_manager.lock(); manager) {
                      auto wait = manager->schedule_retry(
                        self->pool_generation.value_or(0),
                        decision.delay,
                        decision.target,
                        [self, failed_endpoint](bool closed) {
                          if (closed) {
                            self->finish({}, errc::common::request_canceled);
                            return;
                          }
                          self->base_ctx->first_error_code = 0;
                          self->base_ctx->first_error_message.clear();
                          self->base_ctx->http_status = 0;
                          self->base_ctx->http_body.clear();
                          self->base_ctx->hostname.clear();
                          self->base_ctx->port = 0;
                          self->base_ctx->last_dispatched_to.reset();
                          self->base_ctx->last_dispatched_from.reset();
                          self->dispatch_attempt(failed_endpoint, /* is_retry */ true);
                        },
                        [self, reason, delay = decision.delay]() {
                          static_cast<void>(delay);
                          self->retries->record_retry_attempt(reason);
                          if (self->stats_collector) {
                            self->stats_collector->count_retry(reason);
                          }
                          CB_LOG_DEBUG(
                            R"(Scheduling analytics preamble retry: client_context_id="{}", )"
                            R"(attempt={}, reason={}, delay={}ms)",
                            self->base_ctx->client_context_id,
                            self->retries->retry_attempts(),
                            reason,
                            delay.count());
                        });
                      if (!wait) {
                        self->finish({}, errc::common::request_canceled);
                      }
                      return;
                    }
                  }
                  if (decision.deadline_expired()) {
                    const auto timeout_err = self->retries->idempotent()
                                               ? errc::common::unambiguous_timeout
                                               : errc::common::ambiguous_timeout;
                    self->finish({}, timeout_err);
                    return;
                  }
                }
              }

              apply_error_details(*self->base_ctx, details);
              self->finish({}, early_error);
            });
        });

      if (!op.has_value()) {
        finish({}, to_error_code(op.error()));
        return;
      }
      std::optional<std::error_code> parked{};
      {
        const std::scoped_lock lock{ slot->mutex };
        slot->returned = true;
        slot->op = op.value();
        std::swap(parked, slot->parked);
      }
      if (parked) {
        fail_dispatch(op.value(), parked.value());
      }
    }
  };

  void invoke(const std::shared_ptr<callback_state_type>& state,
              analytics_stream stream,
              error_context::analytics ctx)
  {
    analytics_stream_component::handler_type handler;
    {
      const std::scoped_lock lock{ state->mutex };
      if (state->invoked) {
        return;
      }
      state->invoked = true;
      handler = std::move(state->handler);
    }
    if (handler) {
      handler(std::move(stream), std::move(ctx));
    }
  }

  asio::io_context& io_;
  http_component http_;
  std::chrono::milliseconds default_timeout_;
  row_streamer_options streaming_options_;
};

analytics_stream_component::analytics_stream_component(asio::io_context& io,
                                                       http_component http,
                                                       std::chrono::milliseconds default_timeout,
                                                       row_streamer_options streaming_options)
  : impl_{ std::make_shared<analytics_stream_component_impl>(io,
                                                             std::move(http),
                                                             default_timeout,
                                                             streaming_options) }
{
}

void
analytics_stream_component::execute(operations::analytics_request request,
                                    handler_type&& handler) const
{
  impl_->execute(std::move(request), std::move(handler));
}
} // namespace couchbase::core
