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

#include "core/protostellar/component.hxx"

#include "core/error_context/analytics.hxx"
#include "core/error_context/http.hxx"
#include "core/error_context/key_value.hxx"
#include "core/error_context/query.hxx"
#include "core/error_context/search.hxx"
#include "core/error_context/view.hxx"
#include "core/operations/analytics_response_parsing.hxx"
#include "core/operations/query_response_parsing.hxx"
#include "core/protostellar/analytics_converter.hxx"
#include "core/protostellar/bucket_admin_converter.hxx"
#include "core/protostellar/collection_admin_converter.hxx"
#include "core/protostellar/credentials.hxx"
#include "core/protostellar/error_utils.hxx"
#include "core/protostellar/kv_converter.hxx"
#include "core/protostellar/query_converter.hxx"
#include "core/protostellar/query_index_admin_converter.hxx"
#include "core/protostellar/search_converter.hxx"
#include "core/protostellar/search_index_admin_converter.hxx"
#include "core/protostellar/view_converter.hxx"
#include "core/tracing/constants.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/json_stream_control.hxx"

#include <couchbase/error_codes.hxx>
#include <couchbase/tracing/request_span.hxx>

#include "core/protostellar/query_proto.hxx"
#include <couchbase/analytics/v1/analytics.grpc.pb.h>

#include <couchbase/admin/bucket/v1/bucket.grpc.pb.h>
#include <couchbase/admin/collection/v1/collection.grpc.pb.h>
#include <couchbase/admin/query/v1/query.grpc.pb.h>
#include <couchbase/admin/search/v1/search.grpc.pb.h>
#include <couchbase/kv/v1/kv.grpc.pb.h>
#include <couchbase/search/v1/search.grpc.pb.h>
#include <couchbase/view/v1/view.grpc.pb.h>
#include <grpc/health/v1/health.grpc.pb.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace couchbase::core::protostellar
{
namespace v1 = ::couchbase::kv::v1;
namespace query_v1 = ::couchbase::query::v1;
namespace analytics_v1 = ::couchbase::analytics::v1;
namespace search_v1 = ::couchbase::search::v1;
namespace view_v1 = ::couchbase::view::v1;
namespace bucket_admin_v1 = ::couchbase::admin::bucket::v1;
namespace collection_admin_v1 = ::couchbase::admin::collection::v1;
namespace query_admin_v1 = ::couchbase::admin::query::v1;
namespace search_admin_v1 = ::couchbase::admin::search::v1;
namespace health_v1 = ::grpc::health::v1;

// Defined here rather than in the header so the generated gRPC types stay out of every consumer of
// component.hxx.
struct component::stubs {
  std::unique_ptr<v1::KvService::Stub> kv;
  std::unique_ptr<query_v1::QueryService::Stub> query;
  std::unique_ptr<analytics_v1::AnalyticsService::Stub> analytics;
  std::unique_ptr<search_v1::SearchService::Stub> search;
  std::unique_ptr<view_v1::ViewService::Stub> view;
  std::unique_ptr<bucket_admin_v1::BucketAdminService::Stub> bucket_admin;
  std::unique_ptr<collection_admin_v1::CollectionAdminService::Stub> collection_admin;
  std::unique_ptr<query_admin_v1::QueryAdminService::Stub> query_admin;
  std::unique_ptr<search_admin_v1::SearchAdminService::Stub> search_admin;
  std::unique_ptr<health_v1::Health::Stub> health;
};

namespace
{
// A request whose time budget is already spent must not be dispatched. dispatcher::unary only sets
// a deadline when the timeout is positive, so handing it a non-positive one produces a call with no
// deadline at all -- an RPC that runs until the channel breaks, and that cluster::close() then
// blocks on. Turning "no time left" into "no limit" is the wrong direction for the mistake to go.
//
// This attempt sends nothing, but that does not make the operation unsent: the retry loop reaches
// here to end an operation whose earlier attempts were dispatched. The ambiguity ambiguous_timeout
// warns about is whether the server applied a write, so it is decided by whether anything was ever
// sent, not by whether this attempt was -- the same rule the MCBP path applies in
// mcbp_command::cancel(). An idempotent operation is safe to replay either way, and a first attempt
// (no retries recorded) provably reached nobody.
template<typename Request, typename Handler>
auto
fail_expired(dispatcher& disp,
             const Request& request,
             Handler& handler,
             operation_kind kind = operation_kind::mutating) -> pending_call
{
  const auto ec =
    (kind == operation_kind::read_only || request.retries.idempotent() ||
     request.retries.retry_attempts() == 0)
      ? errc::common::unambiguous_timeout // safe to retry, or never sent to the server
      : errc::common::ambiguous_timeout;  // non-idempotent and dispatched at least once
  auto response = request.make_response(
    make_key_value_error_context(
      ec, request.id, request.retries.retry_attempts(), request.retries.retry_reasons()),
    typename Request::encoded_response_type{});
  // Delivered through the io_context while open so completions arrive on the SDK's execution
  // context and never re-enter the caller before it has its pending_call; falls back inline once
  // the dispatcher is closed.
  disp.post_or_invoke([handler = std::move(handler), response = std::move(response)]() mutable {
    handler(std::move(response));
  });
  return {};
}

// Shared state for a streaming query/analytics/search/view response consumed row by row
// (CXXCBC-910). `callback` is empty for the buffered path. `received_any` drives the CXXCBC-909
// rule: once the gateway has sent anything the statement has begun executing, so a later error must
// fail as request_canceled and never retry. It latches on arrival rather than on delivery to a
// consumer, because a buffered request (no row_callback) is just as unsafe to replay -- a
// `DELETE FROM ... WHERE ...` whose connection drops after the first result message would otherwise
// map to a retryable error and apply the mutation twice. `stopped` latches when the consumer
// returns stream_control::stop -- we keep reading to capture the terminal metadata (matching the
// HTTP row_callback contract) but stop invoking it.
struct row_stream_state {
  std::function<utils::json::stream_control(std::string)> callback{};
  bool stopped{ false };
  bool received_any{ false };

  // Feeds one row to the consumer. Returns true when the caller should buffer the row instead
  // (no row_callback wired); in that case `row` is left untouched.
  auto consume(std::string&& row) -> bool
  {
    received_any = true;
    if (!callback) {
      return true;
    }
    if (!stopped) {
      if (callback(std::move(row)) == utils::json::stream_control::stop) {
        stopped = true;
      }
    }
    return false;
  }
};

// Deliver a prepared response carrying ec without sending anything. Posted rather than invoked:
// completions arrive on the io context, never inline out of execute(), which would re-enter the
// caller before it holds its pending_call.
template<typename Response, typename Handler>
auto
fail_ctx(dispatcher& disp, Handler& handler, Response response, std::error_code ec) -> pending_call
{
  response.ctx.ec = ec;
  disp.post_or_invoke([handler = std::move(handler), response = std::move(response)]() mutable {
    handler(std::move(response));
  });
  return {};
}

// Rejects a non-KV request with a non-positive timeout before dispatch, delivering a stamped
// response with unambiguous_timeout on the io_context. cluster_impl::execute_protostellar_http
// promotes this to ambiguous_timeout for mutating operations that already dispatched a prior
// attempt.
template<typename Response, typename Handler>
auto
fail_expired_ctx(dispatcher& disp, Handler& handler, Response response) -> pending_call
{
  return fail_ctx(disp, handler, std::move(response), errc::common::unambiguous_timeout);
}

// A management response carrying the caller's client_context_id, which is what correlates it with
// the request that produced it when several are in flight. The http error context has the field and
// the classic path fills it, so leaving it empty here would lose the identifier on the couchbase2
// path alone -- most visibly on the paths that send nothing, where there is no server response to
// correlate by either.
//
// Only what the caller supplied is echoed. The classic path substitutes a generated uuid for an
// absent one because it travels with the HTTP request and comes back in the server's own logs;
// couchbase2 sends no such field, so an id the caller never chose would identify nothing.
template<typename Request>
[[nodiscard]] auto
stamped_management(const Request& request) -> typename Request::response_type
{
  typename Request::response_type response;
  response.ctx.client_context_id = request.client_context_id.value_or(std::string{});
  return response;
}

// FTS answers each of the search index management endpoints with {"status":"ok"} on success, and
// the classic path copies that string into the response, where core-API consumers read it.
// admin.search.v1 replies with empty messages, so a successful RPC is the same signal and carries
// the same meaning. A failed one leaves the field empty rather than inventing a status the server
// never reported; the error code is what describes it.
template<typename Response>
void
set_ok_status(Response& response)
{
  if (!response.ctx.ec) {
    response.status = "ok";
  }
}

// Maps a management gRPC status onto error_context::http and records the gateway error text in
// http_body so public error contexts expose the server reason on couchbase2://.
void
set_management_status(error_context::http& ctx, const grpc::Status& status, operation_kind kind)
{
  ctx.ec = map_status(status, kind);
  if (ctx.ec) {
    ctx.http_body = error_message(status);
  }
}

// Matches N1QL error 3000 double-backtick syntax errors returned by auto-quoting gateways (such as
// CNG 1.2.1 builds prior to ING-1551) when CreateIndexRequest.fields already carries backticks.
[[nodiscard]] auto
is_double_backtick_syntax_error(const grpc::Status& status) -> bool
{
  const auto code = status.error_code();
  if (code != grpc::StatusCode::UNKNOWN && code != grpc::StatusCode::INTERNAL &&
      code != grpc::StatusCode::INVALID_ARGUMENT) {
    return false;
  }
  const auto message = error_message(status);
  return message.find("3000") != std::string::npos &&
         message.find("syntax error") != std::string::npos &&
         message.find("``") != std::string::npos;
}

void
apply_call_metadata(grpc::ClientContext& ctx,
                    const std::string& auth,
                    const couchbase::tracing::request_span* rpc_span)
{
  if (!auth.empty()) {
    ctx.AddMetadata("authorization", auth);
  }
  if (const auto* w3c = dynamic_cast<const couchbase::tracing::w3c_trace_context_span*>(rpc_span);
      w3c != nullptr) {
    if (const auto traceparent = w3c->traceparent(); !traceparent.empty()) {
      ctx.AddMetadata("traceparent", traceparent);
      if (const auto tracestate = w3c->tracestate(); !tracestate.empty()) {
        ctx.AddMetadata("tracestate", tracestate);
      }
    }
  }
}

// Owns an active gRPC client span across an async dispatch so it finishes with the gRPC status
// before the completion handler ends the parent operation span, and still ends on abnormal
// teardown or early destruction.
struct rpc_span_guard {
  std::shared_ptr<couchbase::tracing::request_span> span{};

  rpc_span_guard() = default;
  rpc_span_guard(const rpc_span_guard&) = delete;
  rpc_span_guard(rpc_span_guard&&) = delete;
  auto operator=(const rpc_span_guard&) -> rpc_span_guard& = delete;
  auto operator=(rpc_span_guard&&) -> rpc_span_guard& = delete;

  void finish(const grpc::Status& status)
  {
    auto active = std::move(span);
    if (!active) {
      return;
    }
    if (active->uses_tags()) {
      active->add_tag(tracing::attributes::rpc::grpc_status_code,
                      static_cast<std::uint64_t>(status.error_code()));
    }
    active->end();
  }

  ~rpc_span_guard() noexcept
  {
    if (auto active = std::move(span)) {
      try {
        active->end();
      } catch (...) { // NOLINT(bugprone-empty-catch)
      }
    }
  }
};

template<typename Response, typename AuthProvider, typename Invoker, typename Handler>
auto
dispatch_unary_on(asio::io_context& io,
                  std::shared_ptr<call_tracker> tracker,
                  const std::shared_ptr<tracing::tracer_wrapper>& tracer,
                  std::string_view full_method,
                  const std::shared_ptr<couchbase::tracing::request_span>& parent_span,
                  std::chrono::milliseconds timeout,
                  AuthProvider&& auth_provider,
                  Invoker&& invoker,
                  Handler&& handler) -> pending_call
{
  if (!tracer || !parent_span || !tracer->emits_rpc_spans()) {
    return dispatcher::unary_on<Response>(
      io,
      std::move(tracker),
      timeout,
      [&auth_provider,
       &invoker](grpc::ClientContext& ctx, Response& resp, std::function<void(grpc::Status)> cb) {
        apply_call_metadata(ctx, auth_provider(), nullptr);
        invoker(ctx, resp, std::move(cb));
      },
      std::forward<Handler>(handler));
  }
  auto guard = std::make_unique<rpc_span_guard>();
  auto* guard_raw = guard.get();
  return dispatcher::unary_on<Response>(
    io,
    std::move(tracker),
    timeout,
    [&tracer, full_method, &parent_span, guard_raw, &auth_provider, &invoker](
      grpc::ClientContext& ctx, Response& resp, std::function<void(grpc::Status)> cb) {
      guard_raw->span = tracer->create_rpc_span(full_method, parent_span);
      apply_call_metadata(ctx, auth_provider(), guard_raw->span.get());
      invoker(ctx, resp, std::move(cb));
    },
    [guard = std::move(guard), handler = std::forward<Handler>(handler)](grpc::Status status,
                                                                         Response resp) mutable {
      guard->finish(status);
      handler(std::move(status), std::move(resp));
    });
}
} // namespace

component::component(asio::io_context& io, component_config config)
  : stubs_{ std::make_shared<stubs>(
      stubs{ v1::KvService::NewStub(config.channel),
             query_v1::QueryService::NewStub(config.channel),
             analytics_v1::AnalyticsService::NewStub(config.channel),
             search_v1::SearchService::NewStub(config.channel),
             view_v1::ViewService::NewStub(config.channel),
             bucket_admin_v1::BucketAdminService::NewStub(config.channel),
             collection_admin_v1::CollectionAdminService::NewStub(config.channel),
             query_admin_v1::QueryAdminService::NewStub(config.channel),
             search_admin_v1::SearchAdminService::NewStub(config.channel),
             health_v1::Health::NewStub(config.channel) }) }
  , authorization_{ authorization_header(config.credentials) }
  , timeouts_{ config.timeouts }
  , compression_{ config.compression }
  , tracer_{ std::move(config.tracer) }
  // Initialised last (see the declaration order in the header), so the channel can be moved in.
  , dispatcher_{ io, std::move(config.channel) }
{
}

component::~component() = default;

void
component::close()
{
  dispatcher_.close();
}

auto
component::channel() const -> const std::shared_ptr<grpc::Channel>&
{
  return dispatcher_.channel();
}

void
component::update_credentials(const cluster_credentials& credentials)
{
  auto next = authorization_header(credentials);
  const std::scoped_lock lock(authorization_mutex_);
  authorization_ = std::move(next);
}

auto
component::current_authorization() const -> std::string
{
  const std::scoped_lock lock(authorization_mutex_);
  return authorization_;
}

template<typename Response, typename Invoker, typename Handler>
auto
component::dispatch_unary(std::string_view full_method,
                          const std::shared_ptr<couchbase::tracing::request_span>& parent_span,
                          std::chrono::milliseconds timeout,
                          Invoker&& invoker,
                          Handler&& handler) -> pending_call
{
  return dispatch_unary_on<Response>(
    dispatcher_.io_context(),
    dispatcher_.tracker(),
    tracer_,
    full_method,
    parent_span,
    timeout,
    [this]() {
      return current_authorization();
    },
    std::forward<Invoker>(invoker),
    std::forward<Handler>(handler));
}

template<typename Response, typename Invoker, typename OnMessage, typename OnDone>
auto
component::dispatch_server_stream(
  std::string_view full_method,
  const std::shared_ptr<couchbase::tracing::request_span>& parent_span,
  std::chrono::milliseconds timeout,
  Invoker&& invoker,
  OnMessage&& on_message,
  OnDone&& on_done) -> pending_call
{
  if (!tracer_ || !parent_span || !tracer_->emits_rpc_spans()) {
    return dispatcher_.server_stream<Response>(
      timeout,
      [this, &invoker](grpc::ClientContext& ctx, grpc::ClientReadReactor<Response>* reactor) {
        apply_call_metadata(ctx, current_authorization(), nullptr);
        invoker(ctx, reactor);
      },
      std::forward<OnMessage>(on_message),
      std::forward<OnDone>(on_done));
  }
  auto guard = std::make_unique<rpc_span_guard>();
  auto* guard_raw = guard.get();
  return dispatcher_.server_stream<Response>(
    timeout,
    [this, full_method, &parent_span, guard_raw, &invoker](
      grpc::ClientContext& ctx, grpc::ClientReadReactor<Response>* reactor) {
      guard_raw->span = tracer_->create_rpc_span(full_method, parent_span);
      apply_call_metadata(ctx, current_authorization(), guard_raw->span.get());
      invoker(ctx, reactor);
    },
    std::forward<OnMessage>(on_message),
    [guard = std::move(guard),
     on_done = std::forward<OnDone>(on_done)](grpc::Status status) mutable {
      guard->finish(status);
      on_done(std::move(status));
    });
}

auto
component::health_check(std::chrono::milliseconds timeout,
                        utils::movable_function<void(health_check_result)>&& handler)
  -> pending_call
{
  if (timeout <= std::chrono::milliseconds::zero()) {
    dispatcher_.post_or_invoke([handler = std::move(handler)]() mutable {
      handler(health_check_result{ errc::common::unambiguous_timeout });
    });
    return {};
  }
  auto proto = std::make_shared<health_v1::HealthCheckRequest>();
  auto* stub = stubs_->health.get();
  return dispatcher_.unary<health_v1::HealthCheckResponse>(
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  health_v1::HealthCheckResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      // SDK-RFC 77 requires Health/Check to be sent without authorization metadata.
      stub->async()->Check(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto](grpc::Status status,
                                          health_v1::HealthCheckResponse resp) mutable {
      (void)proto;
      health_check_result result{};
      if (status.ok()) {
        switch (resp.status()) {
          case health_v1::HealthCheckResponse::SERVING:
            result.status = health_status::serving;
            break;
          case health_v1::HealthCheckResponse::NOT_SERVING:
            result.status = health_status::not_serving;
            break;
          case health_v1::HealthCheckResponse::SERVICE_UNKNOWN:
            result.status = health_status::service_unknown;
            break;
          case health_v1::HealthCheckResponse::UNKNOWN:
          default:
            result.status = health_status::unknown;
            break;
        }
      } else {
        result.ec = map_status(status, operation_kind::read_only);
        result.retryable = status.error_code() == grpc::StatusCode::UNAVAILABLE;
        result.error_message = error_message(status);
      }
      handler(std::move(result));
    });
}

auto
component::execute(const operations::get_request& request,
                   utils::movable_function<void(operations::get_response)>&& handler)
  -> pending_call
{
  const auto timeout = request.timeout.value_or(timeouts_.key_value);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler);
  }
  auto proto = std::make_shared<v1::GetRequest>(kv::encode(request, compression_));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::GetResponse>(
    "couchbase.kv.v1.KvService/Get",
    request.parent_span,
    timeout,
    [stub,
     proto](grpc::ClientContext& ctx, v1::GetResponse& resp, std::function<void(grpc::Status)> cb) {
      stub->async()->Get(&ctx, proto.get(), &resp, std::move(cb));
    },
    // `proto` is captured here too so the request outlives the in-flight call.
    [handler = std::move(handler), id, proto, retry_attempts, retry_reasons](
      grpc::Status status, v1::GetResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      // A get reads and nothing more, so a deadline here is unambiguous: the document cannot have
      // changed. kv::decode owns the compressed-content rule (it reports the decode failure rather
      // than handing back an empty value with a success status).
      auto ctx =
        make_error_context(status, id, operation_kind::read_only, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx)));
    });
}

auto
component::execute(const operations::get_projected_request& request,
                   utils::movable_function<void(operations::get_projected_response)>&& handler)
  -> pending_call
{
  auto proto = std::make_shared<v1::GetRequest>(kv::encode(request, compression_));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  const auto timeout = request.timeout.value_or(timeouts_.key_value);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler);
  }
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::GetResponse>(
    "couchbase.kv.v1.KvService/Get",
    request.parent_span,
    timeout,
    [stub,
     proto](grpc::ClientContext& ctx, v1::GetResponse& resp, std::function<void(grpc::Status)> cb) {
      stub->async()->Get(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), id, proto, request, retry_attempts, retry_reasons](
      grpc::Status status, v1::GetResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto ctx =
        make_error_context(status, id, operation_kind::read_only, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx), request));
    });
}

auto
component::execute(const operations::upsert_request& request,
                   utils::movable_function<void(operations::upsert_response)>&& handler)
  -> pending_call
{
  const auto timeout = resolve_kv_timeout(request.timeout, request.durability_level, timeouts_);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler);
  }
  auto proto = std::make_shared<v1::UpsertRequest>(kv::encode(request, compression_));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::UpsertResponse>(
    "couchbase.kv.v1.KvService/Upsert",
    request.parent_span,
    timeout,
    [stub, proto](
      grpc::ClientContext& ctx, v1::UpsertResponse& resp, std::function<void(grpc::Status)> cb) {
      stub->async()->Upsert(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), id, proto, retry_attempts, retry_reasons](
      grpc::Status status, v1::UpsertResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto ctx =
        make_error_context(status, id, operation_kind::mutating, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx)));
    });
}

auto
component::execute(const operations::insert_request& request,
                   utils::movable_function<void(operations::insert_response)>&& handler)
  -> pending_call
{
  const auto timeout = resolve_kv_timeout(request.timeout, request.durability_level, timeouts_);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler);
  }
  auto proto = std::make_shared<v1::InsertRequest>(kv::encode(request, compression_));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::InsertResponse>(
    "couchbase.kv.v1.KvService/Insert",
    request.parent_span,
    timeout,
    [stub, proto](
      grpc::ClientContext& ctx, v1::InsertResponse& resp, std::function<void(grpc::Status)> cb) {
      stub->async()->Insert(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), id, proto, retry_attempts, retry_reasons](
      grpc::Status status, v1::InsertResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto ctx =
        make_error_context(status, id, operation_kind::mutating, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx)));
    });
}

auto
component::execute(const operations::replace_request& request,
                   utils::movable_function<void(operations::replace_response)>&& handler)
  -> pending_call
{
  const auto timeout = resolve_kv_timeout(request.timeout, request.durability_level, timeouts_);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler);
  }
  auto proto = std::make_shared<v1::ReplaceRequest>(kv::encode(request, compression_));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::ReplaceResponse>(
    "couchbase.kv.v1.KvService/Replace",
    request.parent_span,
    timeout,
    [stub, proto](
      grpc::ClientContext& ctx, v1::ReplaceResponse& resp, std::function<void(grpc::Status)> cb) {
      stub->async()->Replace(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), id, proto, retry_attempts, retry_reasons](
      grpc::Status status, v1::ReplaceResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto ctx =
        make_error_context(status, id, operation_kind::mutating, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx)));
    });
}

auto
component::execute(const operations::remove_request& request,
                   utils::movable_function<void(operations::remove_response)>&& handler)
  -> pending_call
{
  const auto timeout = resolve_kv_timeout(request.timeout, request.durability_level, timeouts_);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler);
  }
  auto proto = std::make_shared<v1::RemoveRequest>(kv::encode(request));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::RemoveResponse>(
    "couchbase.kv.v1.KvService/Remove",
    request.parent_span,
    timeout,
    [stub, proto](
      grpc::ClientContext& ctx, v1::RemoveResponse& resp, std::function<void(grpc::Status)> cb) {
      stub->async()->Remove(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), id, proto, retry_attempts, retry_reasons](
      grpc::Status status, v1::RemoveResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto ctx =
        make_error_context(status, id, operation_kind::mutating, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx)));
    });
}

auto
component::execute(const operations::touch_request& request,
                   utils::movable_function<void(operations::touch_response)>&& handler)
  -> pending_call
{
  auto proto = std::make_shared<v1::TouchRequest>(kv::encode(request));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  const auto timeout = request.timeout.value_or(timeouts_.key_value);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler);
  }
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::TouchResponse>(
    "couchbase.kv.v1.KvService/Touch",
    request.parent_span,
    timeout,
    [stub, proto](
      grpc::ClientContext& ctx, v1::TouchResponse& resp, std::function<void(grpc::Status)> cb) {
      stub->async()->Touch(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), id, proto, retry_attempts, retry_reasons](
      grpc::Status status, v1::TouchResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto ctx =
        make_error_context(status, id, operation_kind::mutating, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx)));
    });
}

auto
component::execute(const operations::exists_request& request,
                   utils::movable_function<void(operations::exists_response)>&& handler)
  -> pending_call
{
  auto proto = std::make_shared<v1::ExistsRequest>(kv::encode(request));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  const auto timeout = request.timeout.value_or(timeouts_.key_value);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler, operation_kind::read_only);
  }
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::ExistsResponse>(
    "couchbase.kv.v1.KvService/Exists",
    request.parent_span,
    timeout,
    [stub, proto](
      grpc::ClientContext& ctx, v1::ExistsResponse& resp, std::function<void(grpc::Status)> cb) {
      stub->async()->Exists(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), id, proto, retry_attempts, retry_reasons](
      grpc::Status status, v1::ExistsResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto ctx =
        make_error_context(status, id, operation_kind::read_only, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx)));
    });
}

auto
component::execute(const operations::get_and_lock_request& request,
                   utils::movable_function<void(operations::get_and_lock_response)>&& handler)
  -> pending_call
{
  auto proto = std::make_shared<v1::GetAndLockRequest>(kv::encode(request, compression_));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  const auto timeout = request.timeout.value_or(timeouts_.key_value);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler);
  }
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::GetAndLockResponse>(
    "couchbase.kv.v1.KvService/GetAndLock",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  v1::GetAndLockResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->GetAndLock(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), id, proto, retry_attempts, retry_reasons](
      grpc::Status status, v1::GetAndLockResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto ctx =
        make_error_context(status, id, operation_kind::mutating, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx)));
    });
}

auto
component::execute(const operations::unlock_request& request,
                   utils::movable_function<void(operations::unlock_response)>&& handler)
  -> pending_call
{
  auto proto = std::make_shared<v1::UnlockRequest>(kv::encode(request));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  const auto timeout = request.timeout.value_or(timeouts_.key_value);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler);
  }
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::UnlockResponse>(
    "couchbase.kv.v1.KvService/Unlock",
    request.parent_span,
    timeout,
    [stub, proto](
      grpc::ClientContext& ctx, v1::UnlockResponse& resp, std::function<void(grpc::Status)> cb) {
      stub->async()->Unlock(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), id, proto, retry_attempts, retry_reasons](
      grpc::Status status, v1::UnlockResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto ctx =
        make_error_context(status, id, operation_kind::mutating, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx)));
    });
}

auto
component::execute(const operations::get_and_touch_request& request,
                   utils::movable_function<void(operations::get_and_touch_response)>&& handler)
  -> pending_call
{
  auto proto = std::make_shared<v1::GetAndTouchRequest>(kv::encode(request, compression_));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  const auto timeout = request.timeout.value_or(timeouts_.key_value);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler);
  }
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::GetAndTouchResponse>(
    "couchbase.kv.v1.KvService/GetAndTouch",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  v1::GetAndTouchResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->GetAndTouch(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), id, proto, retry_attempts, retry_reasons](
      grpc::Status status, v1::GetAndTouchResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto ctx =
        make_error_context(status, id, operation_kind::mutating, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx)));
    });
}

namespace
{
// initial_value is uint64 while the proto's `initial` field is int64, so anything above INT64_MAX
// would reach the gateway as a negative seed for the counter. Refused here rather than in the
// converter: kv::encode() returns the request message by value and has no error channel, so the
// narrowing has to be caught before anything is encoded or sent. The classic path carries the same
// representation mismatch, so this is not a couchbase2 regression -- this boundary is simply the
// first place that can reject it instead of silently wrapping.
template<typename Request>
[[nodiscard]] auto
counter_initial_value_out_of_range(const Request& request) -> bool
{
  return request.initial_value.has_value() &&
         request.initial_value.value() >
           static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
}

// Same delivery contract as fail_expired: nothing is sent, and the completion still arrives on the
// io_context rather than inline on the caller's thread.
template<typename Request, typename Handler>
auto
fail_invalid_argument(dispatcher& disp, const Request& request, Handler& handler) -> pending_call
{
  auto response =
    request.make_response(make_key_value_error_context(errc::common::invalid_argument, request.id),
                          typename Request::encoded_response_type{});
  disp.post_or_invoke([handler = std::move(handler), response = std::move(response)]() mutable {
    handler(std::move(response));
  });
  return {};
}

template<typename Request, typename Handler>
auto
fail_feature_not_available(dispatcher& disp, const Request& request, Handler& handler)
  -> pending_call
{
  auto response = request.make_response(
    make_key_value_error_context(errc::common::feature_not_available, request.id),
    typename Request::encoded_response_type{});
  disp.post_or_invoke([handler = std::move(handler), response = std::move(response)]() mutable {
    handler(std::move(response));
  });
  return {};
}
} // namespace

auto
component::execute(const operations::increment_request& request,
                   utils::movable_function<void(operations::increment_response)>&& handler)
  -> pending_call
{
  if (counter_initial_value_out_of_range(request)) {
    return fail_invalid_argument(dispatcher_, request, handler);
  }
  auto proto = std::make_shared<v1::IncrementRequest>(kv::encode(request));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  const auto timeout = resolve_kv_timeout(request.timeout, request.durability_level, timeouts_);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler);
  }
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::IncrementResponse>(
    "couchbase.kv.v1.KvService/Increment",
    request.parent_span,
    timeout,
    [stub, proto](
      grpc::ClientContext& ctx, v1::IncrementResponse& resp, std::function<void(grpc::Status)> cb) {
      stub->async()->Increment(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), id, proto, retry_attempts, retry_reasons](
      grpc::Status status, v1::IncrementResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto ctx =
        make_error_context(status, id, operation_kind::mutating, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx)));
    });
}

auto
component::execute(const operations::decrement_request& request,
                   utils::movable_function<void(operations::decrement_response)>&& handler)
  -> pending_call
{
  if (counter_initial_value_out_of_range(request)) {
    return fail_invalid_argument(dispatcher_, request, handler);
  }
  auto proto = std::make_shared<v1::DecrementRequest>(kv::encode(request));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  const auto timeout = resolve_kv_timeout(request.timeout, request.durability_level, timeouts_);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler);
  }
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::DecrementResponse>(
    "couchbase.kv.v1.KvService/Decrement",
    request.parent_span,
    timeout,
    [stub, proto](
      grpc::ClientContext& ctx, v1::DecrementResponse& resp, std::function<void(grpc::Status)> cb) {
      stub->async()->Decrement(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), id, proto, retry_attempts, retry_reasons](
      grpc::Status status, v1::DecrementResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto ctx =
        make_error_context(status, id, operation_kind::mutating, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx)));
    });
}

auto
component::execute(const operations::append_request& request,
                   utils::movable_function<void(operations::append_response)>&& handler)
  -> pending_call
{
  auto proto = std::make_shared<v1::AppendRequest>(kv::encode(request));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  const auto timeout = resolve_kv_timeout(request.timeout, request.durability_level, timeouts_);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler);
  }
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::AppendResponse>(
    "couchbase.kv.v1.KvService/Append",
    request.parent_span,
    timeout,
    [stub, proto](
      grpc::ClientContext& ctx, v1::AppendResponse& resp, std::function<void(grpc::Status)> cb) {
      stub->async()->Append(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), id, proto, retry_attempts, retry_reasons](
      grpc::Status status, v1::AppendResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto ctx =
        make_error_context(status, id, operation_kind::mutating, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx)));
    });
}

namespace
{
[[nodiscard]] auto
is_valid_lookup_in_opcode(impl::subdoc::opcode opcode) -> bool
{
  switch (opcode) {
    case impl::subdoc::opcode::get_doc:
    case impl::subdoc::opcode::get:
    case impl::subdoc::opcode::exists:
    case impl::subdoc::opcode::get_count:
      return true;
    default:
      return false;
  }
}

[[nodiscard]] auto
has_only_valid_lookup_in_specs(const operations::lookup_in_request& request) -> bool
{
  return std::all_of(
    request.specs.begin(), request.specs.end(), [](const impl::subdoc::command& spec) {
      return is_valid_lookup_in_opcode(spec.opcode_) && spec.value_.empty();
    });
}

[[nodiscard]] auto
has_unsupported_lookup_in_feature(const operations::lookup_in_request& request) -> bool
{
  // LookupInResponse carries no tombstone indicator: stellar-gateway drops memdx IsDeleted.
  // LookupInRequest::Spec::Flags only encodes xattr; other path flags have no wire representation.
  if (request.access_deleted) {
    return true;
  }
  return std::any_of(
    request.specs.begin(), request.specs.end(), [](const impl::subdoc::command& spec) {
      return (spec.flags_ & ~impl::subdoc::path_flag_xattr) != std::byte{ 0 };
    });
}

[[nodiscard]] auto
has_unsupported_mutate_in_feature(const operations::mutate_in_request& request) -> bool
{
  // MutateInResponse carries no tombstone indicator. MutateInRequest has no fields for
  // create_as_deleted, revive_document, store_semantics::revive, document flags,
  // replace_body_with_xattr, or path flags beyond xattr and create_parents.
  if (request.access_deleted || request.create_as_deleted || request.revive_document ||
      request.store_semantics == couchbase::store_semantics::revive || request.flags.has_value()) {
    return true;
  }
  return std::any_of(
    request.specs.begin(), request.specs.end(), [](const impl::subdoc::command& spec) {
      constexpr auto supported_flags =
        impl::subdoc::path_flag_xattr | impl::subdoc::path_flag_create_parents;
      return spec.opcode_ == impl::subdoc::opcode::replace_body_with_xattr ||
             (spec.flags_ & ~supported_flags) != std::byte{ 0 };
    });
}

[[nodiscard]] auto
is_valid_mutate_in_spec(const impl::subdoc::command& spec) -> bool
{
  switch (spec.opcode_) {
    case impl::subdoc::opcode::remove:
    case impl::subdoc::opcode::remove_doc:
      return spec.value_.empty();
    case impl::subdoc::opcode::dict_add:
    case impl::subdoc::opcode::dict_upsert:
    case impl::subdoc::opcode::replace:
    case impl::subdoc::opcode::set_doc:
    case impl::subdoc::opcode::array_push_last:
    case impl::subdoc::opcode::array_push_first:
    case impl::subdoc::opcode::array_insert:
    case impl::subdoc::opcode::array_add_unique:
    case impl::subdoc::opcode::counter:
      return !spec.value_.empty();
    default:
      return false;
  }
}

[[nodiscard]] auto
has_only_valid_mutate_in_specs(const operations::mutate_in_request& request) -> bool
{
  return std::all_of(request.specs.begin(), request.specs.end(), is_valid_mutate_in_spec);
}

// Copy only the spec metadata consumed by kv::decode() (opcode, path, flags, original_index).
// kv::encode() has already copied the payload buffers into MutateInRequest.
[[nodiscard]] auto
without_spec_values(const operations::mutate_in_request& request) -> operations::mutate_in_request
{
  operations::mutate_in_request stripped{};
  stripped.specs.reserve(request.specs.size());
  for (const auto& spec : request.specs) {
    stripped.specs.push_back(impl::subdoc::command{
      spec.opcode_,
      spec.path_,
      {},
      spec.flags_,
      spec.original_index_,
    });
  }
  return stripped;
}
} // namespace

auto
component::execute(const operations::prepend_request& request,
                   utils::movable_function<void(operations::prepend_response)>&& handler)
  -> pending_call
{
  auto proto = std::make_shared<v1::PrependRequest>(kv::encode(request));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  const auto timeout = resolve_kv_timeout(request.timeout, request.durability_level, timeouts_);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler);
  }
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::PrependResponse>(
    "couchbase.kv.v1.KvService/Prepend",
    request.parent_span,
    timeout,
    [stub, proto](
      grpc::ClientContext& ctx, v1::PrependResponse& resp, std::function<void(grpc::Status)> cb) {
      stub->async()->Prepend(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), id, proto, retry_attempts, retry_reasons](
      grpc::Status status, v1::PrependResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto ctx =
        make_error_context(status, id, operation_kind::mutating, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx)));
    });
}

auto
component::execute(const operations::lookup_in_request& request,
                   utils::movable_function<void(operations::lookup_in_response)>&& handler)
  -> pending_call
{
  if (has_unsupported_lookup_in_feature(request)) {
    return fail_feature_not_available(dispatcher_, request, handler);
  }
  if (request.specs.empty() || !has_only_valid_lookup_in_specs(request)) {
    return fail_invalid_argument(dispatcher_, request, handler);
  }
  const auto timeout = request.timeout.value_or(timeouts_.key_value);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler, operation_kind::read_only);
  }
  auto proto = std::make_shared<v1::LookupInRequest>(kv::encode(request));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::LookupInResponse>(
    "couchbase.kv.v1.KvService/LookupIn",
    request.parent_span,
    timeout,
    [stub, proto](
      grpc::ClientContext& ctx, v1::LookupInResponse& resp, std::function<void(grpc::Status)> cb) {
      stub->async()->LookupIn(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), id, proto, request, retry_attempts, retry_reasons](
      grpc::Status status, v1::LookupInResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto ctx =
        make_error_context(status, id, operation_kind::read_only, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx), request));
    });
}

auto
component::execute(const operations::mutate_in_request& request,
                   utils::movable_function<void(operations::mutate_in_response)>&& handler)
  -> pending_call
{
  if (has_unsupported_mutate_in_feature(request)) {
    return fail_feature_not_available(dispatcher_, request, handler);
  }
  if (request.specs.empty() || !has_only_valid_mutate_in_specs(request) ||
      (request.store_semantics != couchbase::store_semantics::replace && !request.cas.empty()) ||
      (request.store_semantics == couchbase::store_semantics::insert && request.preserve_expiry)) {
    return fail_invalid_argument(dispatcher_, request, handler);
  }
  const auto timeout = resolve_kv_timeout(request.timeout, request.durability_level, timeouts_);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired(dispatcher_, request, handler);
  }
  auto proto = std::make_shared<v1::MutateInRequest>(kv::encode(request));
  const auto id = request.id;
  const auto retry_attempts = request.retries.retry_attempts();
  const auto retry_reasons = request.retries.retry_reasons();
  auto* stub = stubs_->kv.get();
  return dispatch_unary<v1::MutateInResponse>(
    "couchbase.kv.v1.KvService/MutateIn",
    request.parent_span,
    timeout,
    [stub, proto](
      grpc::ClientContext& ctx, v1::MutateInResponse& resp, std::function<void(grpc::Status)> cb) {
      stub->async()->MutateIn(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler),
     id,
     proto,
     decode_request = without_spec_values(request),
     retry_attempts,
     retry_reasons](grpc::Status status, v1::MutateInResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      auto error_path = subdoc_error_path(status, id);
      auto ctx =
        make_error_context(status, id, operation_kind::mutating, retry_attempts, retry_reasons);
      handler(kv::decode(resp, std::move(ctx), decode_request, std::move(error_path)));
    });
}

auto
component::execute(const operations::query_request& request,
                   utils::movable_function<void(operations::query_response)>&& handler)
  -> pending_call
{
  auto statement = request.statement;
  auto client_context_id = request.client_context_id.value_or(std::string{});
  // Stamped even on the paths that send nothing: the error context identifies which query failed,
  // and a caller correlating by statement or client_context_id has no other handle on it.
  const auto stamped = [&statement, &client_context_id]() {
    operations::query_response response;
    response.ctx.statement = statement;
    response.ctx.client_context_id = client_context_id;
    return response;
  };

  const auto timeout = request.timeout.value_or(timeouts_.query);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped());
  }

  // Features with no couchbase2 equivalent (raw passthrough, use_replica, node targeting,
  // out-of-range tuning values): fail cleanly rather than silently dropping the caller's intent.
  // The streaming row_callback is wired below and is deliberately not among them.
  if (!query::can_encode(request)) {
    auto response = stamped();
    response.ctx.ec = errc::common::feature_not_available;
    // Posted rather than invoked here, for the reason fail_expired above gives: completions arrive
    // on the SDK's execution context, and calling back inline would re-enter the caller before it
    // has its pending_call.
    dispatcher_.post_or_invoke(
      [handler = std::move(handler), response = std::move(response)]() mutable {
        handler(std::move(response));
      });
    return {};
  }

  auto proto = std::make_shared<query_v1::QueryRequest>(query::encode(request));
  // N1QL is the one service where read-only-ness is a property of the statement rather than of
  // the operation, and the request already carries the flag, so a timed-out read-only query is
  // reported as unambiguous exactly like a KV read.
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->query.get();

  // Accumulated across streamed messages; shared between the row and completion callbacks. With a
  // row_callback wired, rows are delivered to the consumer as they arrive and `rows` stays empty.
  auto rows = std::make_shared<std::vector<std::string>>();
  auto meta = std::make_shared<operations::query_response::query_meta_data>();
  // Whether a MetaData message arrived at all, which is not the same as what it said. The gateway
  // leaves MetaData nil when its own result.MetaData() fails and still ends the stream OK, and an
  // absent status must not be classified as a failed one.
  auto meta_received = std::make_shared<bool>(false);
  auto stream = std::make_shared<row_stream_state>();
  if (request.row_callback) {
    stream->callback = std::move(*request.row_callback);
  }

  return dispatch_server_stream<query_v1::QueryResponse>(
    "couchbase.query.v1.QueryService/Query",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  grpc::ClientReadReactor<query_v1::QueryResponse>* reactor) {
      stub->async()->Query(&ctx, proto.get(), reactor);
    },
    [rows, meta, meta_received, stream](query_v1::QueryResponse message) {
      stream->received_any = true;
      for (auto& row : *message.mutable_rows()) {
        if (stream->consume(std::move(row))) {
          rows->push_back(std::move(row));
        }
      }
      if (message.has_meta_data()) {
        *meta_received = true;
        query::decode_meta_data(message.meta_data(), *meta);
      }
    },
    // `proto` is captured so the request outlives the in-flight stream.
    [handler = std::move(handler),
     rows,
     meta,
     meta_received,
     stream,
     proto,
     statement,
     client_context_id,
     kind](grpc::Status status) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::query_response response;
      response.ctx.ec = map_status(status, kind);
      // CXXCBC-909: a mid-stream error after the gateway sent anything cannot be retried.
      if (stream->received_any && retry_reason_for(response.ctx.ec).has_value()) {
        response.ctx.ec = errc::common::request_canceled;
      }
      response.ctx.statement = std::move(statement);
      response.ctx.client_context_id =
        meta->client_context_id.empty() ? std::move(client_context_id) : meta->client_context_id;
      if (!status.ok()) {
        response.ctx.first_error_message = error_message(status);
      }
      response.meta = std::move(*meta);
      response.rows = std::move(*rows);
      // A terminal status other than "success" arriving with an OK trailer would otherwise be
      // reported as a successful query whose own metadata says it failed. map_query_error is the
      // classifier the classic path uses, so the two transports agree on the mapping; the proto
      // carries no errors list, and for that case it yields internal_server_failure -- the same
      // fallback document_query.cxx applies when the payload has no error code to classify.
      //
      // A transport-level error already in ctx.ec is more specific, so it wins.
      if (!response.ctx.ec && *meta_received) {
        response.ctx.ec = operations::map_query_error(response.meta);
      }
      handler(std::move(response));
    });
}

auto
component::execute(const operations::analytics_request& request,
                   utils::movable_function<void(operations::analytics_response)>&& handler)
  -> pending_call
{
  auto statement = request.statement;
  auto client_context_id = request.client_context_id.value_or(std::string{});
  // Stamped even on the paths that send nothing: the error context identifies which statement
  // failed, and a caller correlating by statement or client_context_id has no other handle on it.
  const auto stamped = [&statement, &client_context_id]() {
    operations::analytics_response response;
    response.ctx.statement = statement;
    response.ctx.client_context_id = client_context_id;
    return response;
  };

  const auto timeout = request.timeout.value_or(timeouts_.analytics);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped());
  }

  // Scoped analytics and raw passthrough have no couchbase2 mapping: fail cleanly rather than
  // dropping the caller's intent. The streaming row_callback is wired below and is not among them.
  if (!analytics::can_encode(request)) {
    auto response = stamped();
    response.ctx.ec = errc::common::feature_not_available;
    // Posted rather than invoked here, for the reason fail_expired above gives: completions arrive
    // on the SDK's execution context, and calling back inline would re-enter the caller before it
    // has its pending_call.
    dispatcher_.post_or_invoke(
      [handler = std::move(handler), response = std::move(response)]() mutable {
        handler(std::move(response));
      });
    return {};
  }

  auto proto = std::make_shared<analytics_v1::AnalyticsQueryRequest>(analytics::encode(request));
  // Analytics carries the same readonly flag as N1QL, so the same RFC 77 rule applies.
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->analytics.get();

  auto rows = std::make_shared<std::vector<std::string>>();
  auto meta = std::make_shared<operations::analytics_response::analytics_meta_data>();
  // Whether a MetaData message arrived, which the status alone cannot tell us: analytics_status's
  // first enumerator is `running`, so a default-constructed meta is indistinguishable from one the
  // gateway reported as running. Classifying without this would turn a stream that ended OK with no
  // metadata into an error.
  auto meta_received = std::make_shared<bool>(false);
  auto stream = std::make_shared<row_stream_state>();
  if (request.row_callback) {
    stream->callback = std::move(*request.row_callback);
  }

  return dispatch_server_stream<analytics_v1::AnalyticsQueryResponse>(
    "couchbase.analytics.v1.AnalyticsService/AnalyticsQuery",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  grpc::ClientReadReactor<analytics_v1::AnalyticsQueryResponse>* reactor) {
      stub->async()->AnalyticsQuery(&ctx, proto.get(), reactor);
    },
    [rows, meta, meta_received, stream](analytics_v1::AnalyticsQueryResponse message) {
      stream->received_any = true;
      for (auto& row : *message.mutable_rows()) {
        if (stream->consume(std::move(row))) {
          rows->push_back(std::move(row));
        }
      }
      if (message.has_meta_data()) {
        *meta_received = true;
        analytics::decode_meta_data(message.meta_data(), *meta);
      }
    },
    // `proto` is captured so the request outlives the in-flight stream.
    [handler = std::move(handler),
     rows,
     meta,
     meta_received,
     stream,
     proto,
     statement,
     client_context_id,
     kind](grpc::Status status) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::analytics_response response;
      response.ctx.ec = map_status(status, kind);
      // CXXCBC-909: a mid-stream error after the gateway sent anything cannot be retried.
      if (stream->received_any && retry_reason_for(response.ctx.ec).has_value()) {
        response.ctx.ec = errc::common::request_canceled;
      }
      response.ctx.statement = std::move(statement);
      response.ctx.client_context_id =
        meta->client_context_id.empty() ? std::move(client_context_id) : meta->client_context_id;
      if (!status.ok()) {
        response.ctx.first_error_message = error_message(status);
      }
      response.meta = std::move(*meta);
      response.rows = std::move(*rows);
      // A terminal status other than success arriving with an OK trailer would otherwise be
      // reported as a successful query whose own metadata says it failed. map_analytics_error is
      // the classifier the classic path uses, so both transports agree; the proto carries no errors
      // list, and for that case it yields internal_server_failure -- the fallback its own comment
      // documents for exactly this caller.
      //
      // A transport-level error already in ctx.ec is more specific, so it wins.
      if (!response.ctx.ec && *meta_received) {
        response.ctx.ec = operations::map_analytics_error(response.meta);
      }
      handler(std::move(response));
    });
}

auto
component::execute(const operations::search_request& request,
                   utils::movable_function<void(operations::search_response)>&& handler)
  -> pending_call
{
  auto index_name = request.index_name;
  auto query_str = request.query.str();
  auto client_context_id = request.client_context_id.value_or(std::string{});
  // Stamped even on the paths that send nothing, as the query overload does: the error context
  // identifies which search failed, and a caller correlating by index or client_context_id has no
  // other handle on it.
  const auto stamped = [&index_name, &query_str, &client_context_id]() {
    operations::search_response response;
    response.ctx.index_name = index_name;
    response.ctx.query = query_str;
    response.ctx.client_context_id = client_context_id;
    return response;
  };

  const auto timeout = request.timeout.value_or(timeouts_.search);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped());
  }

  // Unmappable query shape or gated feature (facets, sort specs, vector search, mutation tokens,
  // raw): fail cleanly rather than dropping the caller's intent. A query that is not JSON at all is
  // the caller's own error and is reported as invalid_argument, so a malformed query is not
  // mistaken for a gap in couchbase2 search support.
  auto encoded = search::encode(request);
  if (!encoded.has_value()) {
    auto response = stamped();
    response.ctx.ec = search::query_is_malformed(request) ? errc::common::invalid_argument
                                                          : errc::common::feature_not_available;
    // Posted rather than invoked here, for the reason fail_expired above gives: completions arrive
    // on the io context, never inline out of execute().
    dispatcher_.post_or_invoke(
      [handler = std::move(handler), response = std::move(response)]() mutable {
        handler(std::move(response));
      });
    return {};
  }

  auto proto = std::make_shared<search_v1::SearchQueryRequest>(std::move(*encoded));
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->search.get();
  auto response = std::make_shared<operations::search_response>();

  return dispatch_server_stream<search_v1::SearchQueryResponse>(
    "couchbase.search.v1.SearchService/SearchQuery",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  grpc::ClientReadReactor<search_v1::SearchQueryResponse>* reactor) {
      stub->async()->SearchQuery(&ctx, proto.get(), reactor);
    },
    [response](search_v1::SearchQueryResponse message) {
      search::decode(message, *response);
    },
    [handler = std::move(handler), response, proto, index_name, query_str, client_context_id, kind](
      grpc::Status status) mutable {
      (void)proto; // kept only to keep the request alive for the call
      response->ctx.ec = map_status(status, kind);
      response->ctx.first_error_message = error_message(status);
      response->ctx.index_name = std::move(index_name);
      response->ctx.query = std::move(query_str);
      response->ctx.client_context_id = std::move(client_context_id);
      handler(std::move(*response));
    });
}

auto
component::execute(const operations::document_view_request& request,
                   utils::movable_function<void(operations::document_view_response)>&& handler)
  -> pending_call
{
  auto design_document = request.document_name;
  auto view_name = request.view_name;
  auto client_context_id = request.client_context_id.value_or(std::string{});
  // Stamped on every path for the reason the query and search overloads give: a response naming no
  // view leaves the caller nothing to correlate the failure with.
  const auto stamped = [&design_document, &view_name, &client_context_id]() {
    operations::document_view_response response;
    response.ctx.design_document_name = design_document;
    response.ctx.view_name = view_name;
    response.ctx.client_context_id = client_context_id;
    return response;
  };

  const auto timeout = request.timeout.value_or(timeouts_.view);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped());
  }

  // raw / query_string / full_set have no couchbase2 mapping: fail cleanly.
  if (!view::can_encode(request)) {
    auto response = stamped();
    response.ctx.ec = errc::common::feature_not_available;
    // Posted rather than invoked here, for the reason fail_expired above gives: completions arrive
    // on the io context, never inline out of execute().
    dispatcher_.post_or_invoke(
      [handler = std::move(handler), response = std::move(response)]() mutable {
        handler(std::move(response));
      });
    return {};
  }

  auto proto = std::make_shared<view_v1::ViewQueryRequest>(view::encode(request));
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->view.get();
  auto response = std::make_shared<operations::document_view_response>();

  return dispatch_server_stream<view_v1::ViewQueryResponse>(
    "couchbase.view.v1.ViewService/ViewQuery",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  grpc::ClientReadReactor<view_v1::ViewQueryResponse>* reactor) {
      stub->async()->ViewQuery(&ctx, proto.get(), reactor);
    },
    [response](view_v1::ViewQueryResponse message) {
      view::decode_rows(message, *response);
    },
    [handler = std::move(handler),
     response,
     proto,
     design_document,
     view_name,
     client_context_id,
     kind](grpc::Status status) mutable {
      (void)proto; // kept only to keep the request alive for the call
      response->ctx.ec = map_status(status, kind);
      response->ctx.first_error_message = error_message(status);
      response->ctx.design_document_name = std::move(design_document);
      response->ctx.view_name = std::move(view_name);
      response->ctx.client_context_id = std::move(client_context_id);
      handler(std::move(*response));
    });
}

auto
component::execute(
  const operations::management::bucket_get_all_request& request,
  utils::movable_function<void(operations::management::bucket_get_all_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  auto proto = std::make_shared<bucket_admin_v1::ListBucketsRequest>();
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->bucket_admin.get();
  return dispatch_unary<bucket_admin_v1::ListBucketsResponse>(
    "couchbase.admin.bucket.v1.BucketAdminService/ListBuckets",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  bucket_admin_v1::ListBucketsResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->ListBuckets(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, bucket_admin_v1::ListBucketsResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::bucket_get_all_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      for (const auto& bucket : resp.buckets()) {
        response.buckets.push_back(bucket_admin::decode_bucket(bucket));
      }
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::bucket_get_request& request,
  utils::movable_function<void(operations::management::bucket_get_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  // admin.bucket.v1 has no GetBucket RPC; filter the bucket list by name.
  auto proto = std::make_shared<bucket_admin_v1::ListBucketsRequest>();
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  const auto name = request.name;
  auto* stub = stubs_->bucket_admin.get();
  return dispatch_unary<bucket_admin_v1::ListBucketsResponse>(
    "couchbase.admin.bucket.v1.BucketAdminService/ListBuckets",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  bucket_admin_v1::ListBucketsResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->ListBuckets(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, name, kind](
      grpc::Status status, bucket_admin_v1::ListBucketsResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::bucket_get_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      if (!response.ctx.ec) {
        bool found = false;
        for (const auto& bucket : resp.buckets()) {
          if (bucket.bucket_name() == name) {
            response.bucket = bucket_admin::decode_bucket(bucket);
            found = true;
            break;
          }
        }
        if (!found) {
          response.ctx.ec = errc::common::bucket_not_found;
        }
      }
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::bucket_create_request& request,
  utils::movable_function<void(operations::management::bucket_create_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  auto proto = std::make_shared<bucket_admin_v1::CreateBucketRequest>();
  bucket_admin::apply_settings(request.bucket, *proto);
  if (!bucket_admin::apply_create_only_settings(request.bucket, *proto)) {
    operations::management::bucket_create_response response;
    response.ctx.client_context_id = client_context_id;
    response.ctx.ec = errc::common::feature_not_available;
    // Posted rather than invoked here, for the reason fail_expired gives: completions arrive on the
    // io context, never inline out of execute().
    dispatcher_.post_or_invoke(
      [handler = std::move(handler), response = std::move(response)]() mutable {
        handler(std::move(response));
      });
    return {};
  }
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->bucket_admin.get();
  return dispatch_unary<bucket_admin_v1::CreateBucketResponse>(
    "couchbase.admin.bucket.v1.BucketAdminService/CreateBucket",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  bucket_admin_v1::CreateBucketResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->CreateBucket(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, bucket_admin_v1::CreateBucketResponse /* resp */) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::bucket_create_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      if (response.ctx.ec) {
        response.error_message = response.ctx.http_body;
      }
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::bucket_update_request& request,
  utils::movable_function<void(operations::management::bucket_update_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  auto proto = std::make_shared<bucket_admin_v1::UpdateBucketRequest>();
  bucket_admin::apply_settings(request.bucket, *proto);
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->bucket_admin.get();
  return dispatch_unary<bucket_admin_v1::UpdateBucketResponse>(
    "couchbase.admin.bucket.v1.BucketAdminService/UpdateBucket",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  bucket_admin_v1::UpdateBucketResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->UpdateBucket(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, bucket_admin_v1::UpdateBucketResponse /* resp */) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::bucket_update_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      if (response.ctx.ec) {
        response.error_message = response.ctx.http_body;
      }
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::bucket_drop_request& request,
  utils::movable_function<void(operations::management::bucket_drop_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  auto proto = std::make_shared<bucket_admin_v1::DeleteBucketRequest>();
  proto->set_bucket_name(request.name);
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->bucket_admin.get();
  return dispatch_unary<bucket_admin_v1::DeleteBucketResponse>(
    "couchbase.admin.bucket.v1.BucketAdminService/DeleteBucket",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  bucket_admin_v1::DeleteBucketResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->DeleteBucket(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, bucket_admin_v1::DeleteBucketResponse /* resp */) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::bucket_drop_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::bucket_flush_request& request,
  utils::movable_function<void(operations::management::bucket_flush_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  auto proto = std::make_shared<bucket_admin_v1::FlushBucketRequest>();
  proto->set_bucket_name(request.name);
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->bucket_admin.get();
  return dispatch_unary<bucket_admin_v1::FlushBucketResponse>(
    "couchbase.admin.bucket.v1.BucketAdminService/FlushBucket",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  bucket_admin_v1::FlushBucketResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->FlushBucket(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, bucket_admin_v1::FlushBucketResponse /* resp */) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::bucket_flush_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::scope_get_all_request& request,
  utils::movable_function<void(operations::management::scope_get_all_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  auto proto = std::make_shared<collection_admin_v1::ListCollectionsRequest>();
  proto->set_bucket_name(request.bucket_name);
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->collection_admin.get();
  return dispatch_unary<collection_admin_v1::ListCollectionsResponse>(
    "couchbase.admin.collection.v1.CollectionAdminService/ListCollections",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  collection_admin_v1::ListCollectionsResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->ListCollections(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, collection_admin_v1::ListCollectionsResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::scope_get_all_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      if (!response.ctx.ec) {
        response.manifest = collection_admin::decode_manifest(resp);
      }
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::scope_create_request& request,
  utils::movable_function<void(operations::management::scope_create_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  auto proto = std::make_shared<collection_admin_v1::CreateScopeRequest>();
  proto->set_bucket_name(request.bucket_name);
  proto->set_scope_name(request.scope_name);
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->collection_admin.get();
  return dispatch_unary<collection_admin_v1::CreateScopeResponse>(
    "couchbase.admin.collection.v1.CollectionAdminService/CreateScope",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  collection_admin_v1::CreateScopeResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->CreateScope(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, collection_admin_v1::CreateScopeResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::scope_create_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      response.uid = resp.manifest_uid();
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::scope_drop_request& request,
  utils::movable_function<void(operations::management::scope_drop_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  auto proto = std::make_shared<collection_admin_v1::DeleteScopeRequest>();
  proto->set_bucket_name(request.bucket_name);
  proto->set_scope_name(request.scope_name);
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->collection_admin.get();
  return dispatch_unary<collection_admin_v1::DeleteScopeResponse>(
    "couchbase.admin.collection.v1.CollectionAdminService/DeleteScope",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  collection_admin_v1::DeleteScopeResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->DeleteScope(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, collection_admin_v1::DeleteScopeResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::scope_drop_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      response.uid = resp.manifest_uid();
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::collection_create_request& request,
  utils::movable_function<void(operations::management::collection_create_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  // -1 is the lowest value the sign carries a meaning for, and the classic path refuses anything
  // below it before encoding (collection_create.cxx:39-44). encode_max_expiry maps every negative
  // onto the no-expiry wire form, so without this the same request would be invalid over
  // couchbase:// and create a never-expiring collection over couchbase2://.
  if (request.max_expiry.value_or(0) < -1) {
    auto response = stamped_management(request);
    response.ctx.ec = errc::common::invalid_argument;
    dispatcher_.post_or_invoke(
      [handler = std::move(handler), response = std::move(response)]() mutable {
        handler(std::move(response));
      });
    return {};
  }

  auto proto = std::make_shared<collection_admin_v1::CreateCollectionRequest>();
  proto->set_bucket_name(request.bucket_name);
  proto->set_scope_name(request.scope_name);
  proto->set_collection_name(request.collection_name);
  // A created collection inherits the bucket default from an unset max_expiry_secs, which is what
  // a core max_expiry of 0 asks for, so encode_max_expiry declining to produce a value is already
  // the right wire form here.
  if (request.max_expiry.has_value()) {
    if (const auto secs = collection_admin::encode_max_expiry(*request.max_expiry);
        secs.has_value()) {
      proto->set_max_expiry_secs(secs.value());
    }
  }
  if (request.history.has_value()) {
    proto->set_history_retention_enabled(*request.history);
  }
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->collection_admin.get();
  return dispatch_unary<collection_admin_v1::CreateCollectionResponse>(
    "couchbase.admin.collection.v1.CollectionAdminService/CreateCollection",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  collection_admin_v1::CreateCollectionResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->CreateCollection(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, collection_admin_v1::CreateCollectionResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::collection_create_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      response.uid = resp.manifest_uid();
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::collection_update_request& request,
  utils::movable_function<void(operations::management::collection_update_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  // The sentinel translation create does, minus the one value update cannot express, and with the
  // same lower bound. Below -1 the classic path refuses the request (collection_update.cxx:39-45).
  // An explicit 0 is the reset to the bucket's own expiry that the classic path sends as maxTTL=0,
  // and there is no wire form left for it: an explicit 0 already means "no expiry", and an unset
  // field means "leave the collection as it is" rather than "inherit the bucket default". Refuse
  // it, because reporting success for a setting the gateway was never asked to apply would leave
  // the caller's documents expiring on the old policy.
  if (request.max_expiry.has_value()) {
    std::error_code refusal{};
    if (*request.max_expiry < -1) {
      refusal = errc::common::invalid_argument;
    } else if (*request.max_expiry == 0) {
      refusal = errc::common::feature_not_available;
    }
    if (refusal) {
      auto response = stamped_management(request);
      response.ctx.ec = refusal;
      // Posted rather than invoked inline, so the completion arrives on the SDK's execution context
      // after the caller holds its pending_call.
      dispatcher_.post_or_invoke(
        [handler = std::move(handler), response = std::move(response)]() mutable {
          handler(std::move(response));
        });
      return {};
    }
  }

  auto proto = std::make_shared<collection_admin_v1::UpdateCollectionRequest>();
  proto->set_bucket_name(request.bucket_name);
  proto->set_scope_name(request.scope_name);
  proto->set_collection_name(request.collection_name);
  // Zero is refused above, so what reaches here is a no-expiry sentinel or a positive TTL, and
  // both of those encode to a value.
  if (request.max_expiry.has_value()) {
    if (const auto secs = collection_admin::encode_max_expiry(*request.max_expiry);
        secs.has_value()) {
      proto->set_max_expiry_secs(secs.value());
    }
  }
  if (request.history.has_value()) {
    proto->set_history_retention_enabled(*request.history);
  }
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->collection_admin.get();
  return dispatch_unary<collection_admin_v1::UpdateCollectionResponse>(
    "couchbase.admin.collection.v1.CollectionAdminService/UpdateCollection",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  collection_admin_v1::UpdateCollectionResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->UpdateCollection(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, collection_admin_v1::UpdateCollectionResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::collection_update_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      response.uid = resp.manifest_uid();
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::collection_drop_request& request,
  utils::movable_function<void(operations::management::collection_drop_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  auto proto = std::make_shared<collection_admin_v1::DeleteCollectionRequest>();
  proto->set_bucket_name(request.bucket_name);
  proto->set_scope_name(request.scope_name);
  proto->set_collection_name(request.collection_name);
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->collection_admin.get();
  return dispatch_unary<collection_admin_v1::DeleteCollectionResponse>(
    "couchbase.admin.collection.v1.CollectionAdminService/DeleteCollection",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  collection_admin_v1::DeleteCollectionResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->DeleteCollection(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, collection_admin_v1::DeleteCollectionResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::collection_drop_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      response.uid = resp.manifest_uid();
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::query_index_get_all_request& request,
  utils::movable_function<void(operations::management::query_index_get_all_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  auto proto = std::make_shared<query_admin_v1::GetAllIndexesRequest>(
    query_index_admin::encode_get_all(request));
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->query_admin.get();
  return dispatch_unary<query_admin_v1::GetAllIndexesResponse>(
    "couchbase.admin.query.v1.QueryAdminService/GetAllIndexes",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  query_admin_v1::GetAllIndexesResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->GetAllIndexes(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, query_admin_v1::GetAllIndexesResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::query_index_get_all_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      for (const auto& index : resp.indexes()) {
        response.indexes.push_back(query_index_admin::decode_index(index));
      }
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::query_index_create_request& request,
  utils::movable_function<void(operations::management::query_index_create_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  if (!query_index_admin::can_encode(request)) {
    auto response = stamped_management(request);
    response.ctx.ec = errc::common::feature_not_available;
    // Posted rather than invoked here, for the reason fail_expired above gives: completions arrive
    // on the io context, never inline out of execute().
    dispatcher_.post_or_invoke(
      [handler = std::move(handler), response = std::move(response)]() mutable {
        handler(std::move(response));
      });
    return {};
  }
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->query_admin.get();

  if (request.is_primary) {
    auto proto = std::make_shared<query_admin_v1::CreatePrimaryIndexRequest>(
      query_index_admin::encode_create_primary(request));
    return dispatch_unary<query_admin_v1::CreatePrimaryIndexResponse>(
      "couchbase.admin.query.v1.QueryAdminService/CreatePrimaryIndex",
      request.parent_span,
      timeout,
      [stub, proto](grpc::ClientContext& ctx,
                    query_admin_v1::CreatePrimaryIndexResponse& resp,
                    std::function<void(grpc::Status)> cb) {
        stub->async()->CreatePrimaryIndex(&ctx, proto.get(), &resp, std::move(cb));
      },
      [handler = std::move(handler), proto, client_context_id, kind](
        grpc::Status status, query_admin_v1::CreatePrimaryIndexResponse /* resp */) mutable {
        (void)proto; // kept only to keep the request alive for the call
        operations::management::query_index_create_response response;
        response.ctx.client_context_id = client_context_id;
        set_management_status(response.ctx, status, kind);
        handler(std::move(response));
      });
  }

  auto proto =
    std::make_shared<query_admin_v1::CreateIndexRequest>(query_index_admin::encode_create(request));
  if (!query_index_admin::can_retry_unquoted_keys(request)) {
    return dispatch_unary<query_admin_v1::CreateIndexResponse>(
      "couchbase.admin.query.v1.QueryAdminService/CreateIndex",
      request.parent_span,
      timeout,
      [stub, proto](grpc::ClientContext& ctx,
                    query_admin_v1::CreateIndexResponse& resp,
                    std::function<void(grpc::Status)> cb) {
        stub->async()->CreateIndex(&ctx, proto.get(), &resp, std::move(cb));
      },
      [handler = std::move(handler), proto, client_context_id, kind](
        grpc::Status status, query_admin_v1::CreateIndexResponse /* resp */) mutable {
        (void)proto; // kept only to keep the request alive for the call
        operations::management::query_index_create_response response;
        response.ctx.client_context_id = client_context_id;
        set_management_status(response.ctx, status, kind);
        handler(std::move(response));
      });
  }

  // Plain ASCII identifier keys retry once unquoted if an auto-quoting gateway rejects the quoted
  // form with a N1QL 3000 double-backtick syntax error. Verbatim gateways succeed on attempt 1.
  struct fallback_call_state {
    std::mutex mutex{};
    bool cancelled{ false };
    std::uint8_t active_attempt{ 0 };
    pending_call active{};

    // Monotonic attempt ordering keeps a later attempt handle authoritative when attempt 1
    // finishes and publishes attempt 2 on an io_context thread before execute() publishes
    // attempt 1.
    auto publish(std::uint8_t attempt, pending_call call) -> bool
    {
      const std::scoped_lock lock{ mutex };
      if (attempt > active_attempt) {
        active_attempt = attempt;
        active = std::move(call);
      }
      return cancelled;
    }
  };
  auto call_state = std::make_shared<fallback_call_state>();
  auto unquoted_proto = std::make_shared<query_admin_v1::CreateIndexRequest>(
    query_index_admin::encode_create_unquoted(request));
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  const auto auth = current_authorization();
  auto stubs_ref = stubs_;
  auto tracer_ref = tracer_;
  auto parent_span = request.parent_span;
  auto* io = &dispatcher_.io_context();
  auto tracker = dispatcher_.tracker();

  auto first_call = dispatch_unary<query_admin_v1::CreateIndexResponse>(
    "couchbase.admin.query.v1.QueryAdminService/CreateIndex",
    parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  query_admin_v1::CreateIndexResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->CreateIndex(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler),
     proto,
     unquoted_proto,
     stubs_ref,
     tracer_ref,
     parent_span,
     io,
     tracker,
     auth,
     client_context_id,
     kind,
     deadline,
     call_state](grpc::Status status, query_admin_v1::CreateIndexResponse /* resp */) mutable {
      (void)proto; // kept only to keep the request alive for the call
      if (is_double_backtick_syntax_error(status)) {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
          deadline - std::chrono::steady_clock::now());
        bool allow_retry = false;
        {
          const std::scoped_lock lock{ call_state->mutex };
          allow_retry = !call_state->cancelled && remaining > std::chrono::milliseconds::zero();
        }
        if (allow_retry) {
          auto* retry_stub = stubs_ref->query_admin.get();
          auto second_call = dispatch_unary_on<query_admin_v1::CreateIndexResponse>(
            *io,
            std::move(tracker),
            tracer_ref,
            "couchbase.admin.query.v1.QueryAdminService/CreateIndex",
            parent_span,
            remaining,
            [&auth]() -> const std::string& {
              return auth;
            },
            [retry_stub, unquoted_proto](grpc::ClientContext& ctx,
                                         query_admin_v1::CreateIndexResponse& resp,
                                         std::function<void(grpc::Status)> cb) {
              retry_stub->async()->CreateIndex(&ctx, unquoted_proto.get(), &resp, std::move(cb));
            },
            [handler = std::move(handler), unquoted_proto, stubs_ref, client_context_id, kind](
              grpc::Status retry_status,
              query_admin_v1::CreateIndexResponse /* retry_resp */) mutable {
              (void)unquoted_proto;
              (void)stubs_ref;
              operations::management::query_index_create_response response;
              response.ctx.client_context_id = client_context_id;
              set_management_status(response.ctx, retry_status, kind);
              handler(std::move(response));
            });
          if (call_state->publish(2, second_call)) {
            second_call.cancel();
          }
          return;
        }
      }
      operations::management::query_index_create_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      handler(std::move(response));
    });

  static_cast<void>(call_state->publish(1, std::move(first_call)));
  return pending_call{ [call_state]() {
    pending_call to_cancel{};
    {
      const std::scoped_lock lock{ call_state->mutex };
      call_state->cancelled = true;
      to_cancel = call_state->active;
    }
    to_cancel.cancel();
  } };
}

auto
component::execute(
  const operations::management::query_index_drop_request& request,
  utils::movable_function<void(operations::management::query_index_drop_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->query_admin.get();

  if (request.is_primary) {
    auto proto = std::make_shared<query_admin_v1::DropPrimaryIndexRequest>(
      query_index_admin::encode_drop_primary(request));
    return dispatch_unary<query_admin_v1::DropPrimaryIndexResponse>(
      "couchbase.admin.query.v1.QueryAdminService/DropPrimaryIndex",
      request.parent_span,
      timeout,
      [stub, proto](grpc::ClientContext& ctx,
                    query_admin_v1::DropPrimaryIndexResponse& resp,
                    std::function<void(grpc::Status)> cb) {
        stub->async()->DropPrimaryIndex(&ctx, proto.get(), &resp, std::move(cb));
      },
      [handler = std::move(handler), proto, client_context_id, kind](
        grpc::Status status, query_admin_v1::DropPrimaryIndexResponse /* resp */) mutable {
        (void)proto; // kept only to keep the request alive for the call
        operations::management::query_index_drop_response response;
        response.ctx.client_context_id = client_context_id;
        set_management_status(response.ctx, status, kind);
        handler(std::move(response));
      });
  }

  auto proto =
    std::make_shared<query_admin_v1::DropIndexRequest>(query_index_admin::encode_drop(request));
  return dispatch_unary<query_admin_v1::DropIndexResponse>(
    "couchbase.admin.query.v1.QueryAdminService/DropIndex",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  query_admin_v1::DropIndexResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->DropIndex(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, query_admin_v1::DropIndexResponse /* resp */) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::query_index_drop_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::query_index_build_deferred_request& request,
  utils::movable_function<void(operations::management::query_index_build_deferred_response)>&&
    handler) -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  auto proto = std::make_shared<query_admin_v1::BuildDeferredIndexesRequest>(
    query_index_admin::encode_build_deferred(request));
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->query_admin.get();
  return dispatch_unary<query_admin_v1::BuildDeferredIndexesResponse>(
    "couchbase.admin.query.v1.QueryAdminService/BuildDeferredIndexes",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  query_admin_v1::BuildDeferredIndexesResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->BuildDeferredIndexes(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, query_admin_v1::BuildDeferredIndexesResponse /* resp */) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::query_index_build_deferred_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::query_index_wait_for_online_request& request,
  utils::movable_function<void(operations::management::query_index_wait_for_online_response)>&&
    handler) -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  auto proto = std::make_shared<query_admin_v1::WaitForIndexOnlineRequest>(
    query_index_admin::encode_wait_for_index_online(request));
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->query_admin.get();
  return dispatch_unary<query_admin_v1::WaitForIndexOnlineResponse>(
    "couchbase.admin.query.v1.QueryAdminService/WaitForIndexOnline",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  query_admin_v1::WaitForIndexOnlineResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->WaitForIndexOnline(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, query_admin_v1::WaitForIndexOnlineResponse /* resp */) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::query_index_wait_for_online_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::search_index_upsert_request& request,
  utils::movable_function<void(operations::management::search_index_upsert_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  if (request.index.name.empty()) {
    return fail_ctx(
      dispatcher_, handler, stamped_management(request), errc::common::invalid_argument);
  }
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  const auto name = request.index.name;
  auto* stub = stubs_->search_admin.get();

  // A uuid identifies a definition that already exists, so an upsert carrying one is an update and
  // an upsert without one is a create. That is the same rule the classic path applies -- it sends
  // the uuid as the body's "uuid" member, which FTS reads as prevIndexUUID -- and the two RPCs
  // divide along the same line: UpdateIndex refuses a request with no uuid, and CreateIndex refuses
  // a name that already exists.
  //
  // The proto is built before the handler is moved into the completion, so a definition the
  // converter refuses is still reported through the handler the caller passed.
  std::shared_ptr<search_admin_v1::UpdateIndexRequest> update_proto;
  std::shared_ptr<search_admin_v1::CreateIndexRequest> create_proto;
  if (!request.index.uuid.empty()) {
    update_proto = std::make_shared<search_admin_v1::UpdateIndexRequest>();
    if (!search_index_admin::apply_index(request.index, *update_proto->mutable_index())) {
      return fail_ctx(
        dispatcher_, handler, stamped_management(request), errc::common::invalid_argument);
    }
    if (request.bucket_name.has_value()) {
      update_proto->set_bucket_name(*request.bucket_name);
    }
    if (request.scope_name.has_value()) {
      update_proto->set_scope_name(*request.scope_name);
    }
  } else {
    create_proto = std::make_shared<search_admin_v1::CreateIndexRequest>();
    if (!search_index_admin::apply_index(request.index, *create_proto)) {
      return fail_ctx(
        dispatcher_, handler, stamped_management(request), errc::common::invalid_argument);
    }
    if (request.bucket_name.has_value()) {
      create_proto->set_bucket_name(*request.bucket_name);
    }
    if (request.scope_name.has_value()) {
      create_proto->set_scope_name(*request.scope_name);
    }
  }

  auto invoke =
    [handler = std::move(handler), client_context_id, name, kind](grpc::Status status) mutable {
      operations::management::search_index_upsert_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      response.name = name;
      set_ok_status(response);
      handler(std::move(response));
    };

  if (update_proto) {
    return dispatch_unary<search_admin_v1::UpdateIndexResponse>(
      "couchbase.admin.search.v1.SearchAdminService/UpdateIndex",
      request.parent_span,
      timeout,
      [stub, proto = update_proto](grpc::ClientContext& ctx,
                                   search_admin_v1::UpdateIndexResponse& resp,
                                   std::function<void(grpc::Status)> cb) {
        stub->async()->UpdateIndex(&ctx, proto.get(), &resp, std::move(cb));
      },
      [invoke = std::move(invoke), proto = update_proto](
        grpc::Status status, search_admin_v1::UpdateIndexResponse /* r */) mutable {
        invoke(std::move(status));
      });
  }
  return dispatch_unary<search_admin_v1::CreateIndexResponse>(
    "couchbase.admin.search.v1.SearchAdminService/CreateIndex",
    request.parent_span,
    timeout,
    [stub, proto = create_proto](grpc::ClientContext& ctx,
                                 search_admin_v1::CreateIndexResponse& resp,
                                 std::function<void(grpc::Status)> cb) {
      stub->async()->CreateIndex(&ctx, proto.get(), &resp, std::move(cb));
    },
    [invoke = std::move(invoke), proto = create_proto](
      grpc::Status status, search_admin_v1::CreateIndexResponse /* r */) mutable {
      invoke(std::move(status));
    });
}

auto
component::execute(
  const operations::management::search_index_get_request& request,
  utils::movable_function<void(operations::management::search_index_get_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  if (request.index_name.empty()) {
    return fail_ctx(
      dispatcher_, handler, stamped_management(request), errc::common::invalid_argument);
  }
  auto proto = std::make_shared<search_admin_v1::GetIndexRequest>();
  proto->set_name(request.index_name);
  if (request.bucket_name.has_value()) {
    proto->set_bucket_name(*request.bucket_name);
  }
  if (request.scope_name.has_value()) {
    proto->set_scope_name(*request.scope_name);
  }
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->search_admin.get();
  return dispatch_unary<search_admin_v1::GetIndexResponse>(
    "couchbase.admin.search.v1.SearchAdminService/GetIndex",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  search_admin_v1::GetIndexResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->GetIndex(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, search_admin_v1::GetIndexResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::search_index_get_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      if (!response.ctx.ec) {
        // A success carrying no index describes no index. Reporting it as one -- the response
        // would hold a default-constructed definition with an empty name -- is worse than saying
        // the index is not there.
        if (!resp.has_index()) {
          response.ctx.ec = errc::common::index_not_found;
        } else if (auto index = search_index_admin::decode_index(resp.index()); index.has_value()) {
          response.index = std::move(*index);
        } else {
          response.ctx.ec = errc::common::parsing_failure;
        }
      }
      set_ok_status(response);
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::search_index_get_all_request& request,
  utils::movable_function<void(operations::management::search_index_get_all_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  auto proto = std::make_shared<search_admin_v1::ListIndexesRequest>();
  if (request.bucket_name.has_value()) {
    proto->set_bucket_name(*request.bucket_name);
  }
  if (request.scope_name.has_value()) {
    proto->set_scope_name(*request.scope_name);
  }
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->search_admin.get();
  return dispatch_unary<search_admin_v1::ListIndexesResponse>(
    "couchbase.admin.search.v1.SearchAdminService/ListIndexes",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  search_admin_v1::ListIndexesResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->ListIndexes(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, search_admin_v1::ListIndexesResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::search_index_get_all_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      for (const auto& index : resp.indexes()) {
        auto decoded = search_index_admin::decode_index(index);
        if (!decoded.has_value()) {
          // One definition that cannot be represented fails the listing. Skipping it would return
          // a list shorter than the server's, which reads as "that index does not exist".
          response.ctx.ec = errc::common::parsing_failure;
          response.indexes.clear();
          break;
        }
        response.indexes.push_back(std::move(*decoded));
      }
      set_ok_status(response);
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::search_index_drop_request& request,
  utils::movable_function<void(operations::management::search_index_drop_response)>&& handler)
  -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  if (request.index_name.empty()) {
    return fail_ctx(
      dispatcher_, handler, stamped_management(request), errc::common::invalid_argument);
  }
  auto proto = std::make_shared<search_admin_v1::DeleteIndexRequest>();
  proto->set_name(request.index_name);
  if (request.bucket_name.has_value()) {
    proto->set_bucket_name(*request.bucket_name);
  }
  if (request.scope_name.has_value()) {
    proto->set_scope_name(*request.scope_name);
  }
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->search_admin.get();
  return dispatch_unary<search_admin_v1::DeleteIndexResponse>(
    "couchbase.admin.search.v1.SearchAdminService/DeleteIndex",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  search_admin_v1::DeleteIndexResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->DeleteIndex(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, search_admin_v1::DeleteIndexResponse /* r */) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::search_index_drop_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      set_ok_status(response);
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::search_index_analyze_document_request& request,
  utils::movable_function<void(operations::management::search_index_analyze_document_response)>&&
    handler) -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  if (request.index_name.empty()) {
    return fail_ctx(
      dispatcher_, handler, stamped_management(request), errc::common::invalid_argument);
  }
  auto proto = std::make_shared<search_admin_v1::AnalyzeDocumentRequest>();
  proto->set_name(request.index_name);
  proto->set_doc(request.encoded_document);
  if (request.bucket_name.has_value()) {
    proto->set_bucket_name(*request.bucket_name);
  }
  if (request.scope_name.has_value()) {
    proto->set_scope_name(*request.scope_name);
  }
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->search_admin.get();
  return dispatch_unary<search_admin_v1::AnalyzeDocumentResponse>(
    "couchbase.admin.search.v1.SearchAdminService/AnalyzeDocument",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  search_admin_v1::AnalyzeDocumentResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->AnalyzeDocument(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, search_admin_v1::AnalyzeDocumentResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::search_index_analyze_document_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      response.analysis = resp.analyzed();
      // The only response in this service that relays FTS's own status string; the rest infer it
      // from the RPC. Prefer what the server said, and fall back only when it said nothing.
      if (!response.ctx.ec && !resp.status().empty()) {
        response.status = resp.status();
      } else {
        set_ok_status(response);
      }
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::search_index_get_documents_count_request& request,
  utils::movable_function<void(operations::management::search_index_get_documents_count_response)>&&
    handler) -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  auto proto = std::make_shared<search_admin_v1::GetIndexedDocumentsCountRequest>();
  proto->set_name(request.index_name);
  if (request.bucket_name.has_value()) {
    proto->set_bucket_name(*request.bucket_name);
  }
  if (request.scope_name.has_value()) {
    proto->set_scope_name(*request.scope_name);
  }
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  auto* stub = stubs_->search_admin.get();
  return dispatch_unary<search_admin_v1::GetIndexedDocumentsCountResponse>(
    "couchbase.admin.search.v1.SearchAdminService/GetIndexedDocumentsCount",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  search_admin_v1::GetIndexedDocumentsCountResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->GetIndexedDocumentsCount(&ctx, proto.get(), &resp, std::move(cb));
    },
    [handler = std::move(handler), proto, client_context_id, kind](
      grpc::Status status, search_admin_v1::GetIndexedDocumentsCountResponse resp) mutable {
      (void)proto; // kept only to keep the request alive for the call
      operations::management::search_index_get_documents_count_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      response.count = resp.count();
      set_ok_status(response);
      handler(std::move(response));
    });
}

auto
component::execute(
  const operations::management::search_index_control_ingest_request& request,
  utils::movable_function<void(operations::management::search_index_control_ingest_response)>&&
    handler) -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  if (request.index_name.empty()) {
    return fail_ctx(
      dispatcher_, handler, stamped_management(request), errc::common::invalid_argument);
  }
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  const auto name = request.index_name;
  const auto bucket = request.bucket_name;
  const auto scope = request.scope_name;
  auto* stub = stubs_->search_admin.get();
  auto invoke =
    [handler = std::move(handler), client_context_id, kind](grpc::Status status) mutable {
      operations::management::search_index_control_ingest_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      set_ok_status(response);
      handler(std::move(response));
    };
  if (request.pause) {
    auto proto = std::make_shared<search_admin_v1::PauseIndexIngestRequest>();
    proto->set_name(name);
    if (bucket.has_value()) {
      proto->set_bucket_name(*bucket);
    }
    if (scope.has_value()) {
      proto->set_scope_name(*scope);
    }
    return dispatch_unary<search_admin_v1::PauseIndexIngestResponse>(
      "couchbase.admin.search.v1.SearchAdminService/PauseIndexIngest",
      request.parent_span,
      timeout,
      [stub, proto](grpc::ClientContext& ctx,
                    search_admin_v1::PauseIndexIngestResponse& resp,
                    std::function<void(grpc::Status)> cb) {
        stub->async()->PauseIndexIngest(&ctx, proto.get(), &resp, std::move(cb));
      },
      [invoke = std::move(invoke),
       proto](grpc::Status status, search_admin_v1::PauseIndexIngestResponse /* r */) mutable {
        invoke(std::move(status));
      });
  }
  auto proto = std::make_shared<search_admin_v1::ResumeIndexIngestRequest>();
  proto->set_name(name);
  if (bucket.has_value()) {
    proto->set_bucket_name(*bucket);
  }
  if (scope.has_value()) {
    proto->set_scope_name(*scope);
  }
  return dispatch_unary<search_admin_v1::ResumeIndexIngestResponse>(
    "couchbase.admin.search.v1.SearchAdminService/ResumeIndexIngest",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  search_admin_v1::ResumeIndexIngestResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->ResumeIndexIngest(&ctx, proto.get(), &resp, std::move(cb));
    },
    [invoke = std::move(invoke),
     proto](grpc::Status status, search_admin_v1::ResumeIndexIngestResponse /* r */) mutable {
      invoke(std::move(status));
    });
}

auto
component::execute(
  const operations::management::search_index_control_query_request& request,
  utils::movable_function<void(operations::management::search_index_control_query_response)>&&
    handler) -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  if (request.index_name.empty()) {
    return fail_ctx(
      dispatcher_, handler, stamped_management(request), errc::common::invalid_argument);
  }
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  const auto name = request.index_name;
  const auto bucket = request.bucket_name;
  const auto scope = request.scope_name;
  auto* stub = stubs_->search_admin.get();
  auto invoke =
    [handler = std::move(handler), client_context_id, kind](grpc::Status status) mutable {
      operations::management::search_index_control_query_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      set_ok_status(response);
      handler(std::move(response));
    };
  if (request.allow) {
    auto proto = std::make_shared<search_admin_v1::AllowIndexQueryingRequest>();
    proto->set_name(name);
    if (bucket.has_value()) {
      proto->set_bucket_name(*bucket);
    }
    if (scope.has_value()) {
      proto->set_scope_name(*scope);
    }
    return dispatch_unary<search_admin_v1::AllowIndexQueryingResponse>(
      "couchbase.admin.search.v1.SearchAdminService/AllowIndexQuerying",
      request.parent_span,
      timeout,
      [stub, proto](grpc::ClientContext& ctx,
                    search_admin_v1::AllowIndexQueryingResponse& resp,
                    std::function<void(grpc::Status)> cb) {
        stub->async()->AllowIndexQuerying(&ctx, proto.get(), &resp, std::move(cb));
      },
      [invoke = std::move(invoke),
       proto](grpc::Status status, search_admin_v1::AllowIndexQueryingResponse /* r */) mutable {
        invoke(std::move(status));
      });
  }
  auto proto = std::make_shared<search_admin_v1::DisallowIndexQueryingRequest>();
  proto->set_name(name);
  if (bucket.has_value()) {
    proto->set_bucket_name(*bucket);
  }
  if (scope.has_value()) {
    proto->set_scope_name(*scope);
  }
  return dispatch_unary<search_admin_v1::DisallowIndexQueryingResponse>(
    "couchbase.admin.search.v1.SearchAdminService/DisallowIndexQuerying",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  search_admin_v1::DisallowIndexQueryingResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->DisallowIndexQuerying(&ctx, proto.get(), &resp, std::move(cb));
    },
    [invoke = std::move(invoke),
     proto](grpc::Status status, search_admin_v1::DisallowIndexQueryingResponse /* r */) mutable {
      invoke(std::move(status));
    });
}

auto
component::execute(
  const operations::management::search_index_control_plan_freeze_request& request,
  utils::movable_function<void(operations::management::search_index_control_plan_freeze_response)>&&
    handler) -> pending_call
{
  const auto client_context_id = request.client_context_id.value_or(std::string{});
  if (request.index_name.empty()) {
    return fail_ctx(
      dispatcher_, handler, stamped_management(request), errc::common::invalid_argument);
  }
  const auto timeout = request.timeout.value_or(timeouts_.management);
  if (timeout <= std::chrono::milliseconds::zero()) {
    return fail_expired_ctx(dispatcher_, handler, stamped_management(request));
  }
  const auto kind = operation_kind_for(request);
  const auto name = request.index_name;
  const auto bucket = request.bucket_name;
  const auto scope = request.scope_name;
  auto* stub = stubs_->search_admin.get();
  auto invoke =
    [handler = std::move(handler), client_context_id, kind](grpc::Status status) mutable {
      operations::management::search_index_control_plan_freeze_response response;
      response.ctx.client_context_id = client_context_id;
      set_management_status(response.ctx, status, kind);
      set_ok_status(response);
      handler(std::move(response));
    };
  if (request.freeze) {
    auto proto = std::make_shared<search_admin_v1::FreezeIndexPlanRequest>();
    proto->set_name(name);
    if (bucket.has_value()) {
      proto->set_bucket_name(*bucket);
    }
    if (scope.has_value()) {
      proto->set_scope_name(*scope);
    }
    return dispatch_unary<search_admin_v1::FreezeIndexPlanResponse>(
      "couchbase.admin.search.v1.SearchAdminService/FreezeIndexPlan",
      request.parent_span,
      timeout,
      [stub, proto](grpc::ClientContext& ctx,
                    search_admin_v1::FreezeIndexPlanResponse& resp,
                    std::function<void(grpc::Status)> cb) {
        stub->async()->FreezeIndexPlan(&ctx, proto.get(), &resp, std::move(cb));
      },
      [invoke = std::move(invoke),
       proto](grpc::Status status, search_admin_v1::FreezeIndexPlanResponse /* r */) mutable {
        invoke(std::move(status));
      });
  }
  auto proto = std::make_shared<search_admin_v1::UnfreezeIndexPlanRequest>();
  proto->set_name(name);
  if (bucket.has_value()) {
    proto->set_bucket_name(*bucket);
  }
  if (scope.has_value()) {
    proto->set_scope_name(*scope);
  }
  return dispatch_unary<search_admin_v1::UnfreezeIndexPlanResponse>(
    "couchbase.admin.search.v1.SearchAdminService/UnfreezeIndexPlan",
    request.parent_span,
    timeout,
    [stub, proto](grpc::ClientContext& ctx,
                  search_admin_v1::UnfreezeIndexPlanResponse& resp,
                  std::function<void(grpc::Status)> cb) {
      stub->async()->UnfreezeIndexPlan(&ctx, proto.get(), &resp, std::move(cb));
    },
    [invoke = std::move(invoke),
     proto](grpc::Status status, search_admin_v1::UnfreezeIndexPlanResponse /* r */) mutable {
      invoke(std::move(status));
    });
}

} // namespace couchbase::core::protostellar
