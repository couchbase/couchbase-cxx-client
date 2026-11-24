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
#include "logger/logger.hxx"
#include "operations/document_query.hxx"
#include "pending_operation.hxx"
#include "pending_operation_connection_info.hxx"
#include "platform/uuid.h"
#include "service_type.hxx"
#include "utils/json.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/io_context.hpp>
#include <spdlog/fmt/bundled/core.h>
#include <tao/json/value.hpp>

#include <chrono>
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

    // Everything about the request that an error context reports, known before dispatch. The
    // response-side fields (HTTP status, the service's first error, the endpoint) are filled in as
    // they become available, so a failure at any stage carries as much detail as the buffered path.
    // Held behind a shared_ptr, not by value: it carries the encoded request body in
    // `parameters`, and both the dispatch callback and the synchronous dispatch-failure branch
    // below need it, so sharing avoids deep-copying that body on every streaming request.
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
    http_req.headers["connection"] = "keep-alive";
    http_req.headers["content-type"] = "application/json";
    if (request.parent_span) {
      http_req.parent_span = request.parent_span;
    }
    dispatch(std::move(http_req), std::move(base_ctx), false, std::move(handler));
  }

  void execute(http_request http_req,
               std::string parameters,
               query_stream_component::handler_type&& handler)
  {
    auto base_ctx = std::make_shared<error_context::query>();
    base_ctx->client_context_id = http_req.client_context_id;
    base_ctx->method = http_req.method;
    base_ctx->path = http_req.path;
    base_ctx->parameters = std::move(parameters);
    dispatch(std::move(http_req), std::move(base_ctx), true, std::move(handler));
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

  // The operation do_http_request() returned, for a failed dispatch to read its endpoints from. A
  // failure delivered before do_http_request() returns is parked here until it does.
  struct dispatch_slot {
    std::mutex mutex{};
    bool returned{ false };
    std::weak_ptr<pending_operation> op{};
    std::optional<std::error_code> parked{};
  };

  // An empty `dispatched_to()` means the request never reached a connection.
  void fail_dispatch(const std::shared_ptr<pending_operation>& op,
                     std::error_code ec,
                     const std::shared_ptr<callback_state_type>& callback_state,
                     const std::shared_ptr<error_context::query>& base_ctx)
  {
    if (const auto info = std::dynamic_pointer_cast<pending_operation_connection_info>(op); info) {
      if (auto to = info->dispatched_to(); !to.empty()) {
        base_ctx->last_dispatched_to = std::move(to);
        base_ctx->last_dispatched_from = info->dispatched_from();
      }
    }
    base_ctx->ec = ec;
    invoke(callback_state, {}, std::move(*base_ctx));
  }

  void dispatch(http_request http_req,
                std::shared_ptr<error_context::query> base_ctx,
                bool keep_raw_sections,
                query_stream_component::handler_type&& handler)
  {
    const auto timeout = http_req.timeout;
    const bool read_only = http_req.is_read_only;
    const auto callback_state = std::make_shared<callback_state_type>(std::move(handler));
    const auto slot = std::make_shared<dispatch_slot>();

    using dispatch_error = std::error_code;

    auto op = http_.do_http_request(
      http_req,
      [self = shared_from_this(),
       callback_state,
       timeout,
       read_only,
       keep_raw_sections,
       base_ctx,
       slot](http_response resp, dispatch_error err) mutable {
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
          self->fail_dispatch(dispatched, ec, callback_state, base_ctx);
          return;
        }
        // The response is in hand, so the context can now name the endpoint and HTTP status.
        base_ctx->http_status = resp.status_code();
        const auto dispatch_info = resp.dispatch_info();
        base_ctx->hostname = dispatch_info.hostname;
        base_ctx->port = dispatch_info.port;
        if (!dispatch_info.remote_address.empty()) {
          base_ctx->last_dispatched_to = dispatch_info.remote_address;
        }
        if (!dispatch_info.local_address.empty()) {
          base_ctx->last_dispatched_from = dispatch_info.local_address;
        }
        // Use the cluster's streaming tuning, but bound the server between reads with this
        // request's timeout: if it stalls mid-body the stream times out rather than hanging next()
        // forever (the request timeout is otherwise released once headers arrive).
        auto options = self->streaming_options_;
        options.idle_timeout = timeout;
        options.is_read_only = read_only;
        const auto stream = std::make_shared<query_stream>(
          self->io_, resp.body(), options, resp.status_code(), keep_raw_sections);
        stream->start(
          [self, callback_state, stream, base_ctx](std::error_code early_error) mutable {
            if (early_error) {
              // The preamble is what carried the failure, so stamp its diagnostics before tearing
              // the stream down.
              base_ctx->ec = early_error;
              apply_error_details(*base_ctx, stream->error_details());
              // No consumer will ever take ownership of this stream, so tear the underlying body
              // (socket + timers) down now rather than when the last handle drops.
              stream->cancel();
              self->invoke(callback_state, {}, std::move(*base_ctx));
              return;
            }
            // Hand the base context to the consumer alongside the stream: a terminal error reached
            // later is stamped onto it, so a mid-stream failure reports the same detail as this
            // one.
            self->invoke(callback_state, std::move(*stream), std::move(*base_ctx));
          });
      });

    if (!op.has_value()) {
      base_ctx->ec = to_error_code(op.error());
      invoke(callback_state, {}, std::move(*base_ctx));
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
      fail_dispatch(op.value(), parked.value(), callback_state, base_ctx);
    }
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
                                handler_type&& handler) const
{
  impl_->execute(std::move(request), std::move(parameters), std::move(handler));
}
} // namespace couchbase::core
