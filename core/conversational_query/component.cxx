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

#include "component.hxx"

#include "core/conversational_query/encoding.hxx"
#include "core/conversational_query/errors.hxx"
#include "core/conversational_query/routing.hxx"
#include "core/core_sdk_shim.hxx"
#include "core/free_form_http_request.hxx"
#include "core/http_component.hxx"
#include "core/io/http_session_manager.hxx"
#include "core/operations/query_response_parsing.hxx"
#include "core/platform/uuid.h"
#include "core/query_stream_component.hxx"
#include "core/service_type.hxx"
#include "core/utils/json.hxx"

#include <couchbase/error_codes.hxx>

#include <tao/json/value.hpp>

#include <memory>
#include <optional>
#include <string>
#include <utility>

namespace couchbase::core::conversational_query
{
namespace
{
using query_meta = operations::query_response::query_meta_data;

struct request_info {
  const char* name;
  std::optional<chat_operation> op;
  std::optional<chat_handle> handle;
};

// The operation of a lifecycle request. info() reads it from here, so each type names it once.
constexpr auto
lifecycle_operation(const begin_chat_request& /* request */) -> chat_operation
{
  return chat_operation::begin;
}

constexpr auto
lifecycle_operation(const pause_request& /* request */) -> chat_operation
{
  return chat_operation::pause;
}

constexpr auto
lifecycle_operation(const resume_request& /* request */) -> chat_operation
{
  return chat_operation::resume;
}

constexpr auto
lifecycle_operation(const end_request& /* request */) -> chat_operation
{
  return chat_operation::end;
}

auto
info(const one_shot_request& /* request */) -> request_info
{
  return { "query", {}, {} };
}

auto
info(const ask_request& request) -> request_info
{
  return { "ask", chat_operation::ask, request.handle };
}

auto
info(const begin_chat_request& request) -> request_info
{
  return { "begin_chat", lifecycle_operation(request), {} };
}

auto
info(const pause_request& request) -> request_info
{
  return { "pause", lifecycle_operation(request), request.handle };
}

auto
info(const resume_request& request) -> request_info
{
  return { "resume", lifecycle_operation(request), request.handle };
}

auto
info(const end_request& request) -> request_info
{
  return { "end", lifecycle_operation(request), request.handle };
}

auto
caller_context_id(const query_controls& controls) -> std::optional<std::string>
{
  return controls.client_context_id;
}

auto
caller_context_id(const lifecycle_controls& /* controls */) -> std::optional<std::string>
{
  return {};
}

auto
make_context(const request_info& request, std::error_code ec) -> error_context::conversational_query
{
  error_context::conversational_query ctx{};
  ctx.operation = request.name;
  if (request.handle) {
    ctx.chat_id = request.handle->chat_id;
    ctx.owner = request.handle->owner;
  }
  ctx.base.ec = ec;
  ctx.base.method = "POST";
  ctx.base.path = "/query/service";
  return ctx;
}

// The body without the credentials it may carry, and its statement.
auto
redact(const std::string& body) -> std::pair<std::string, std::string>
{
  auto value = utils::json::parse(body);
  value.get_object().erase("natural_cred");
  value.get_object().erase("natural_config");
  std::string statement{};
  if (const auto* s = value.find("statement"); s != nullptr && s->is_string()) {
    statement = s->get_string();
  }
  return { utils::json::generate(value), statement };
}

auto
parse_meta(const std::string& text) -> std::optional<query_meta>
{
  if (text.empty()) {
    return {};
  }
  try {
    return operations::parse_query_meta(utils::json::parse(text));
  } catch (const std::exception&) {
    return {};
  }
}

struct settings {
  asio::io_context& io;
  core::cluster cluster;
  std::chrono::milliseconds default_timeout;
  row_streamer_options streaming_options;
};

struct dispatch_result {
  // Empty unless the response preamble was parsed without an error.
  core::query_stream stream{};
  error_context::conversational_query ctx{};
  // Whether the request may have been written to a connection.
  bool written{ false };
  // A failed response, parsed.
  std::optional<query_meta> failed_meta{};
  std::string node_uuid{};
};

using dispatch_handler = utils::movable_function<void(dispatch_result)>;

template<typename Request>
void
dispatch(const settings& s, const Request& request, dispatch_handler&& done)
{
  const auto described = info(request);
  const auto fail = [&described, &done](std::error_code ec) {
    dispatch_result result{};
    result.ctx = make_context(described, ec);
    done(std::move(result));
  };

  const auto client_context_id =
    caller_context_id(request.controls).value_or(uuid::to_string(uuid::random()));
  const auto timeout = request.controls.timeout.value_or(s.default_timeout);
  auto [encode_ec, body] = encode(request, client_context_id, timeout);
  if (encode_ec) {
    return fail(encode_ec);
  }

  http_request http_req{ service_type::query, "POST" };
  http_req.path = "/query/service";
  http_req.timeout = timeout;
  http_req.client_context_id = client_context_id;
  http_req.is_read_only = !described.op.has_value();
  http_req.retry_strategy = request.controls.retry_strategy;
  http_req.headers["connection"] = "keep-alive";
  http_req.headers["content-type"] = "application/json";
  http_req.parent_span = request.controls.parent_span;

  if (described.op) {
    auto [manager_ec, manager] = s.cluster.http_session_manager();
    if (manager_ec) {
      return fail(manager_ec);
    }
    std::optional<std::string> owner{};
    if (described.handle) {
      owner = described.handle->owner;
    }
    const auto snapshot = manager->configuration();
    auto route = plan_chat_route(snapshot.config,
                                 snapshot.network,
                                 snapshot.enable_tls,
                                 described.op.value(),
                                 owner,
                                 io::http_session_manager::random_generator()());
    if (route.ec) {
      return fail(route.ec);
    }
    // No configuration yet. Sending unpinned would reach a node that does not hold the chat.
    if (route.node_uuid.empty()) {
      return fail(errc::common::service_not_available);
    }
    http_req.internal.target_node_uuid = std::move(route.node_uuid);
  }

  auto [parameters, statement] = redact(body);
  http_req.body = std::move(body);
  const auto node_uuid = http_req.internal.target_node_uuid;
  std::shared_ptr<retry_strategy> default_retry_strategy{};
  if (auto [origin_ec, origin] = s.cluster.origin(); !origin_ec) {
    default_retry_strategy = origin.options().default_retry_strategy_;
  }
  const query_stream_component component{
    s.io,
    http_component{ s.io, core_sdk_shim{ s.cluster }, std::move(default_retry_strategy) },
    s.default_timeout,
    s.streaming_options
  };
  query_stream_retry_policy retry_policy{};
  retry_policy.classify_preamble =
    [op = described.op](const query_meta& meta,
                        std::uint32_t http_status,
                        bool empty_body) -> io::http_retry_classification {
    const auto reason = classify_conversational_retry(meta, http_status, empty_body);
    // Unpinned one-shot queries avoid the failing node on retry; chat operations remain pinned to
    // their routed target_node_uuid.
    const bool avoid_node = !op.has_value() && reason != retry_reason::do_not_retry;
    return { reason, avoid_node };
  };
  retry_policy.encode_body = [request,
                              client_context_id](std::chrono::milliseconds remaining_timeout) {
    return encode(request, client_context_id, remaining_timeout);
  };
  component.execute(
    std::move(http_req),
    std::move(parameters),
    [described, node_uuid, statement = std::move(statement), done = std::move(done)](
      core::query_stream inner, error_context::query base) mutable {
      dispatch_result result{};
      result.node_uuid = node_uuid;
      result.ctx = make_context(described, {});
      result.ctx.base = std::move(base);
      result.ctx.base.statement = std::move(statement);
      auto& ec = result.ctx.base.ec;
      if (!ec) {
        result.written = true;
        result.stream = std::move(inner);
        return done(std::move(result));
      }
      result.written = result.ctx.base.last_dispatched_to.has_value();
      if (!result.written) {
        if (ec == errc::common::ambiguous_timeout) {
          ec = errc::common::unambiguous_timeout;
        }
        // The pinned node left the configuration before the request reached it. RFC 86 raises
        // conversational_chat_currently_unavailable for ask, pause and end only; begin and resume
        // keep service_not_available.
        if (!node_uuid.empty() &&
            (described.op == chat_operation::ask || described.op == chat_operation::pause ||
             described.op == chat_operation::end) &&
            ec == errc::common::service_not_available) {
          ec = errc::query::conversational_chat_currently_unavailable;
        }
      }
      if (result.ctx.base.http_status != 0) {
        result.failed_meta = parse_meta(result.ctx.base.http_body);
        if (result.failed_meta) {
          ec = map_conversational_error(
            result.failed_meta.value(), described.op, result.ctx.base.http_status);
        }
      }
      done(std::move(result));
    },
    std::move(retry_policy));
}

template<typename Request>
void
run_stream(const settings& s, const Request& request, stream_handler&& handler)
{
  const auto op = info(request).op;
  dispatch(s, request, [op, handler = std::move(handler)](dispatch_result result) mutable {
    if (result.ctx.base.ec) {
      return handler({}, std::move(result.ctx));
    }
    auto ctx = result.ctx;
    handler(stream{ std::move(result.stream), op, std::move(result.ctx) }, std::move(ctx));
  });
}

// The handle after a lifecycle operation. `meta` is set when a complete response was parsed.
auto
complete_lifecycle(chat_operation op,
                   const chat_handle& previous,
                   const std::string& node_uuid,
                   bool written,
                   std::optional<query_meta> meta,
                   response_fields fields,
                   error_context::conversational_query ctx) -> lifecycle_result
{
  lifecycle_result result{};
  result.next_handle = previous;
  result.fields = std::move(fields);
  result.ctx = std::move(ctx);
  if (meta) {
    result.meta = meta.value();
  }
  if (!written) {
    return result;
  }
  auto outcome = chat_outcome::unknown;
  std::uint64_t first_error_code = 0;
  if (!result.ctx.base.ec) {
    outcome = chat_outcome::success;
  } else if (meta) {
    outcome = chat_outcome::server_error;
    if (meta->errors && !meta->errors->empty()) {
      first_error_code = meta->errors->front().code;
    }
  }
  if (op == chat_operation::begin && outcome == chat_outcome::success) {
    if (!result.fields.chat_id) {
      result.ctx.base.ec = errc::common::parsing_failure;
      return result;
    }
    result.next_handle.chat_id = result.fields.chat_id.value();
    result.ctx.chat_id = result.fields.chat_id;
  }
  result.next_handle.owner = next_owner(op, previous.owner, node_uuid, outcome, first_error_code);
  return result;
}

template<typename Request>
void
run_lifecycle(const settings& s, const Request& request, lifecycle_handler&& handler)
{
  const auto described = info(request);
  const auto op = lifecycle_operation(request);
  const auto previous = described.handle.value_or(chat_handle{});
  dispatch(
    s, request, [op, previous, handler = std::move(handler)](dispatch_result result) mutable {
      if (result.ctx.base.ec) {
        response_fields fields{};
        if (result.failed_meta) {
          merge_response_fields(result.ctx.base.http_body, fields);
        }
        return handler(complete_lifecycle(op,
                                          previous,
                                          result.node_uuid,
                                          result.written,
                                          std::move(result.failed_meta),
                                          std::move(fields),
                                          std::move(result.ctx)));
      }
      stream body{ std::move(result.stream), op, std::move(result.ctx) };
      const auto source = body;
      drain(std::move(body),
            [op,
             previous,
             node_uuid = std::move(result.node_uuid),
             source,
             handler = std::move(handler)](buffered_result drained) mutable {
              std::optional<query_meta> meta{};
              if (source.meta_data()) {
                meta = std::move(drained.meta);
              }
              handler(complete_lifecycle(op,
                                         previous,
                                         node_uuid,
                                         /* written */ true,
                                         std::move(meta),
                                         std::move(drained.fields),
                                         std::move(drained.ctx)));
            });
    });
}

template<typename Request>
void
reject_lifecycle(const Request& request, std::error_code ec, lifecycle_handler&& handler)
{
  const auto described = info(request);
  lifecycle_result result{};
  result.next_handle = described.handle.value_or(chat_handle{});
  result.ctx = make_context(described, ec);
  handler(std::move(result));
}
} // namespace

component::component(asio::io_context& io,
                     core::cluster cluster,
                     std::chrono::milliseconds default_timeout,
                     row_streamer_options streaming_options)
  : io_{ io }
  , cluster_{ std::move(cluster) }
  , default_timeout_{ default_timeout }
  , streaming_options_{ streaming_options }
{
}

void
component::execute(one_shot_request request, stream_handler&& handler) const
{
  run_stream({ io_, cluster_, default_timeout_, streaming_options_ }, request, std::move(handler));
}

void
component::execute(ask_request request, stream_handler&& handler) const
{
  run_stream({ io_, cluster_, default_timeout_, streaming_options_ }, request, std::move(handler));
}

void
component::execute(begin_chat_request request, lifecycle_handler&& handler) const
{
  run_lifecycle(
    { io_, cluster_, default_timeout_, streaming_options_ }, request, std::move(handler));
}

void
component::execute(pause_request request, lifecycle_handler&& handler) const
{
  run_lifecycle(
    { io_, cluster_, default_timeout_, streaming_options_ }, request, std::move(handler));
}

void
component::execute(resume_request request, lifecycle_handler&& handler) const
{
  run_lifecycle(
    { io_, cluster_, default_timeout_, streaming_options_ }, request, std::move(handler));
}

void
component::execute(end_request request, lifecycle_handler&& handler) const
{
  run_lifecycle(
    { io_, cluster_, default_timeout_, streaming_options_ }, request, std::move(handler));
}

void
component::reject(const one_shot_request& request, std::error_code ec, stream_handler&& handler)
{
  handler({}, make_context(info(request), ec));
}

void
component::reject(const ask_request& request, std::error_code ec, stream_handler&& handler)
{
  handler({}, make_context(info(request), ec));
}

void
component::reject(const begin_chat_request& request,
                  std::error_code ec,
                  lifecycle_handler&& handler)
{
  reject_lifecycle(request, ec, std::move(handler));
}

void
component::reject(const pause_request& request, std::error_code ec, lifecycle_handler&& handler)
{
  reject_lifecycle(request, ec, std::move(handler));
}

void
component::reject(const resume_request& request, std::error_code ec, lifecycle_handler&& handler)
{
  reject_lifecycle(request, ec, std::move(handler));
}

void
component::reject(const end_request& request, std::error_code ec, lifecycle_handler&& handler)
{
  reject_lifecycle(request, ec, std::move(handler));
}
} // namespace couchbase::core::conversational_query
