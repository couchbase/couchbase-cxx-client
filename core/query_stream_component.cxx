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

#include "query_stream_component.hxx"

#include "free_form_http_request.hxx"
#include "http_component.hxx"
#include "impl/bootstrap_error.hxx"
#include "io/http_retry.hxx"
#include "io/http_session_manager.hxx"
#include "io/retry_context.hxx"
#include "logger/logger.hxx"
#include "operations/document_query.hxx"
#include "operations/query_response_parsing.hxx"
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
default_query_preamble_classifier(const operations::query_response::query_meta_data& meta,
                                  std::uint32_t http_status,
                                  bool empty_body) -> io::http_retry_classification
{
  const auto reason = operations::classify_query_retry(meta, http_status, empty_body);
  const bool avoid_node = reason == retry_reason::service_not_available ||
                          reason == retry_reason::service_response_code_indicated ||
                          reason == retry_reason::query_index_not_found;
  return { reason, avoid_node };
}

auto
build_streaming_query_body(const operations::query_request& request,
                           const std::string& client_context_id,
                           std::chrono::milliseconds timeout) -> std::string
{
  tao::json::value body{};

  // The remaining options are identical to the buffered query path; share one encoder so the two
  // stay byte-for-byte consistent. The use_replica capability gate is enforced earlier in
  // cluster::query_stream. This runs first so the control fields set below always win over any
  // same-named `raw` entry a caller may have supplied.
  if (auto ec = operations::encode_query_options(body, request); ec) {
    throw std::system_error(ec);
  }

  auto timeout_for_service = timeout;
  if (timeout_for_service > std::chrono::milliseconds(5'000)) {
    // Tell the query engine its deadline is 500ms tighter than ours, so we always observe the
    // server-side timeout response before our own deadline fires.
    timeout_for_service -= std::chrono::milliseconds(500);
  }
  body["client_context_id"] = client_context_id;
  body["statement"] = request.statement;
  body["timeout"] = fmt::format("{}ms", timeout_for_service.count());

  return utils::json::generate(body);
}
} // namespace

class query_stream_component_impl : public std::enable_shared_from_this<query_stream_component_impl>
{
public:
  query_stream_component_impl(asio::io_context& io,
                              http_component http,
                              std::chrono::milliseconds default_timeout,
                              row_streamer_options streaming_options)
    : io_{ io }
    , http_{ std::move(http) }
    , default_timeout_{ default_timeout }
    , streaming_options_{ streaming_options }
  {
  }

  void execute(operations::query_request request, query_stream_component::handler_type&& handler)
  {
    const std::string client_context_id =
      request.client_context_id.value_or(uuid::to_string(uuid::random()));
    const std::chrono::milliseconds timeout = request.timeout.value_or(default_timeout_);

    http_request http_req{ service_type::query, "POST" };
    http_req.path = "/query/service";

    auto base_ctx = std::make_shared<error_context::query>();
    base_ctx->client_context_id = client_context_id;
    base_ctx->statement = request.statement;
    base_ctx->method = http_req.method;
    base_ctx->path = http_req.path;

    try {
      http_req.body = build_streaming_query_body(request, client_context_id, timeout);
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
    if (request.parent_span) {
      http_req.parent_span = request.parent_span;
    }

    query_stream_retry_policy retry_policy{};
    retry_policy.classify_preamble = default_query_preamble_classifier;
    retry_policy.encode_body =
      [req = std::move(request), client_context_id](
        std::chrono::milliseconds remaining) -> std::pair<std::error_code, std::string> {
      try {
        return { {}, build_streaming_query_body(req, client_context_id, remaining) };
      } catch (const std::exception&) {
        return { errc::common::invalid_argument, {} };
      }
    };

    dispatch(std::move(http_req),
             std::move(base_ctx),
             /* keep_raw_sections */ false,
             /* update_ctx_parameters */ true,
             std::move(retry_policy),
             std::move(handler));
  }

  void execute(http_request http_req,
               std::string parameters,
               query_stream_component::handler_type&& handler,
               query_stream_retry_policy retry_policy = {})
  {
    auto base_ctx = std::make_shared<error_context::query>();
    base_ctx->client_context_id = http_req.client_context_id;
    base_ctx->method = http_req.method;
    base_ctx->path = http_req.path;
    base_ctx->parameters = std::move(parameters);
    if (!retry_policy.classify_preamble) {
      retry_policy.classify_preamble = default_query_preamble_classifier;
    }
    dispatch(std::move(http_req),
             std::move(base_ctx),
             /* keep_raw_sections */ true,
             /* update_ctx_parameters */ false,
             std::move(retry_policy),
             std::move(handler));
  }

private:
  struct callback_state_type {
    explicit callback_state_type(query_stream_component::handler_type h)
      : handler{ std::move(h) }
    {
    }

    query_stream_component::handler_type handler;
    std::mutex mutex{};
    bool invoked{ false };
  };

  // The operation do_http_request() returned, for a failed dispatch to read its endpoints from. A
  // failure delivered before do_http_request() returns is parked here until it does.
  struct dispatch_slot {
    std::mutex mutex{};
    bool returned{ false };
    std::weak_ptr<pending_operation> op{};
    std::optional<std::error_code> parked{};
  };

  struct attempt_state : public std::enable_shared_from_this<attempt_state> {
    std::shared_ptr<query_stream_component_impl> owner;
    http_request base_req;
    std::shared_ptr<error_context::query> base_ctx;
    std::shared_ptr<callback_state_type> callback_state;
    std::shared_ptr<io::retry_context_base> retries;
    std::shared_ptr<retry_strategy> default_strategy;
    std::shared_ptr<stats::periodic_stats_collector> stats_collector;
    std::weak_ptr<io::http_session_manager> session_manager;
    std::optional<std::uint64_t> pool_generation{};
    std::chrono::milliseconds original_timeout{};
    std::chrono::steady_clock::time_point deadline{};
    bool keep_raw_sections{ false };
    bool update_ctx_parameters{ false };
    bool ever_dispatched{ false };
    query_stream_retry_policy retry_policy{};

    void finish(query_stream stream, std::error_code ec) const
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
      if (is_retry && retry_policy.encode_body) {
        auto [encode_ec, body] = retry_policy.encode_body(remaining);
        if (encode_ec) {
          finish({}, encode_ec);
          return;
        }
        req.body = std::move(body);
        if (update_ctx_parameters) {
          base_ctx->parameters = req.body;
        }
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
          const auto stream = std::make_shared<query_stream>(
            self->owner->io_, resp.body(), options, resp_status, self->keep_raw_sections);

          // Bound the preamble read to the operation deadline while keeping options.idle_timeout
          // intact for post-preamble row streaming. State: 0=active, 1=callback claimed, 2=expired.
          auto preamble_state = std::make_shared<std::atomic<int>>(0);
          auto preamble_timer = std::make_shared<asio::steady_timer>(self->owner->io_);
          preamble_timer->expires_at(self->deadline);
          preamble_timer->async_wait([weak_stream = std::weak_ptr<query_stream>{ stream },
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

              operations::query_response::query_meta_data meta{};
              bool parsed_meta = false;
              if (!details.raw.empty()) {
                try {
                  auto payload = utils::json::parse(details.raw);
                  if (payload.is_object()) {
                    meta = operations::parse_query_meta(payload);
                    parsed_meta = true;
                  }
                } catch (const std::exception&) {
                  parsed_meta = false;
                }
              }

              if ((empty_body || parsed_meta) && self->retry_policy.classify_preamble) {
                const auto classification =
                  self->retry_policy.classify_preamble(meta, resp_status, empty_body);
                if (classification.reason != retry_reason::do_not_retry) {
                  const auto decision = io::decide_http_retry(
                    *self->retries, self->default_strategy, classification.reason, self->deadline);
                  if (decision.should_retry()) {
                    if (const auto manager = self->session_manager.lock(); manager) {
                      const std::string next_undesired =
                        classification.avoid_current_node ? failed_endpoint : std::string{};
                      auto wait = manager->schedule_retry(
                        self->pool_generation.value_or(0),
                        decision.delay,
                        decision.target,
                        [self, next_undesired](bool closed) {
                          if (closed) {
                            self->finish({}, errc::common::request_canceled);
                            return;
                          }
                          // Clear attempt-specific response diagnostics before dispatching the
                          // retry.
                          self->base_ctx->first_error_code = 0;
                          self->base_ctx->first_error_message.clear();
                          self->base_ctx->first_error_reason_code.reset();
                          self->base_ctx->first_error_reason_message.clear();
                          self->base_ctx->http_status = 0;
                          self->base_ctx->http_body.clear();
                          self->base_ctx->hostname.clear();
                          self->base_ctx->port = 0;
                          self->base_ctx->last_dispatched_to.reset();
                          self->base_ctx->last_dispatched_from.reset();
                          self->dispatch_attempt(next_undesired, /* is_retry */ true);
                        },
                        [self, reason = classification.reason, delay = decision.delay]() {
                          static_cast<void>(delay);
                          self->retries->record_retry_attempt(reason);
                          if (self->stats_collector) {
                            self->stats_collector->count_retry(reason);
                          }
                          CB_LOG_DEBUG(
                            R"(Scheduling query preamble retry: client_context_id="{}", )"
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
              query_stream stream,
              error_context::query ctx)
  {
    query_stream_component::handler_type handler;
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

  void dispatch(http_request http_req,
                std::shared_ptr<error_context::query> base_ctx,
                bool keep_raw_sections,
                bool update_ctx_parameters,
                query_stream_retry_policy retry_policy,
                query_stream_component::handler_type&& handler)
  {
    auto state = std::make_shared<attempt_state>();
    state->owner = shared_from_this();
    state->original_timeout = http_req.timeout;
    state->deadline = io::compute_http_deadline(std::chrono::steady_clock::now(), http_req.timeout);
    state->retries =
      std::make_shared<io::retry_context_base>(http_req.retry_strategy,
                                               http_req.client_context_id,
                                               http_req.is_read_only || http_req.is_idempotent);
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
    state->keep_raw_sections = keep_raw_sections;
    state->update_ctx_parameters = update_ctx_parameters;
    state->retry_policy = std::move(retry_policy);

    state->dispatch_attempt({}, /* is_retry */ false);
  }

  asio::io_context& io_;
  http_component http_;
  std::chrono::milliseconds default_timeout_;
  row_streamer_options streaming_options_;
};

query_stream_component::query_stream_component(asio::io_context& io,
                                               http_component http,
                                               std::chrono::milliseconds default_timeout,
                                               row_streamer_options streaming_options)
  : impl_{ std::make_shared<query_stream_component_impl>(io,
                                                         std::move(http),
                                                         default_timeout,
                                                         streaming_options) }
{
}

void
query_stream_component::execute(operations::query_request request, handler_type&& handler) const
{
  impl_->execute(std::move(request), std::move(handler));
}

void
query_stream_component::execute(http_request request,
                                std::string parameters,
                                handler_type&& handler,
                                query_stream_retry_policy retry_policy) const
{
  impl_->execute(
    std::move(request), std::move(parameters), std::move(handler), std::move(retry_policy));
}
} // namespace couchbase::core
