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

// In-process gRPC client tracing conformance tests for couchbase2:// (CXXCBC-1251).
// Proves that:
//   - unary and streaming RPCs emit a gRPC client span (<package>.<Service>/<Method>) parented to
//     the operation span with OpenTelemetry RPC attributes and rpc.grpc.status_code;
//   - outbound gRPC calls propagate the gRPC child span's W3C traceparent/tracestate headers;
//   - retries emit a distinct gRPC client span and traceparent per attempt;
//   - pre-dispatch refusals, threshold_logging_tracer, and noop_tracer emit no gRPC client spans.

#include "framework/test_registry.hxx"

#include "callback_queue_keepalive.hxx"
#include "ephemeral_tls.hxx"

#include "core/cluster_credentials.hxx"
#include "core/document_id.hxx"
#include "core/operations/document_get.hxx"
#include "core/operations/document_query.hxx"
#include "core/operations/management/query_index_create.hxx"
#include "core/protostellar/component.hxx"
#include "core/protostellar/query_proto.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/threshold_logging_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"

#include <couchbase/build_config.hxx>
#include <couchbase/cluster.hxx>
#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/metrics/meter.hxx>
#include <couchbase/tracing/request_span.hxx>
#include <couchbase/tracing/request_tracer.hxx>

#ifdef COUCHBASE_CXX_CLIENT_BUILD_OPENTELEMETRY
#include "framework/otel_stub_span.hxx"

#include <couchbase/tracing/otel_tracer.hxx>
#include <opentelemetry/trace/span_context.h>
#include <opentelemetry/trace/trace_state.h>
#include <opentelemetry/trace/tracer.h>
#endif

#include <couchbase/admin/query/v1/query.grpc.pb.h>
#include <couchbase/kv/v1/kv.grpc.pb.h>
#include <google/rpc/error_details.pb.h>
#include <google/rpc/status.pb.h>

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server_builder.h>
#include <spdlog/fmt/fmt.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
namespace kv_v1 = ::couchbase::kv::v1;
namespace query_v1 = ::couchbase::query::v1;
namespace query_admin_v1 = ::couchbase::admin::query::v1;
namespace ops = ::couchbase::core::operations;
namespace om = ::couchbase::core::operations::management;
using ::couchbase::core::cluster_credentials;
using ::couchbase::core::document_id;
using ::couchbase::core::protostellar::component;
using ::couchbase::core::protostellar::component_config;
using namespace std::chrono_literals;

struct recorded_span {
  std::uint64_t id{ 0 };
  std::uint64_t parent_id{ 0 };
  std::string name{};
  std::string traceparent{};
  std::string tracestate{};
  std::map<std::string, std::string> string_tags{};
  std::map<std::string, std::uint64_t> uint_tags{};
  std::uint64_t end_seq{ 0 };
};

struct span_sink {
  mutable std::mutex mutex{};
  std::atomic<std::uint64_t> next_id{ 1 };
  std::atomic<std::uint64_t> next_end_seq{ 1 };
  std::vector<recorded_span> spans{};
  std::vector<std::string> metric_names{};

  auto allocate(const std::string& name, std::uint64_t parent_id)
    -> std::pair<std::uint64_t, std::string>
  {
    const auto id = next_id.fetch_add(1);
    auto tp = fmt::format("00-0123456789abcdef0123456789abcdef-{:016x}-01", id);
    const std::scoped_lock lock{ mutex };
    spans.push_back(recorded_span{ id, parent_id, name, tp, "vendor=k1", {}, {}, 0 });
    return { id, std::move(tp) };
  }

  void add_string_tag(std::uint64_t id, const std::string& key, const std::string& val)
  {
    const std::scoped_lock lock{ mutex };
    for (auto& s : spans) {
      if (s.id == id) {
        s.string_tags[key] = val;
        return;
      }
    }
  }

  void add_uint_tag(std::uint64_t id, const std::string& key, std::uint64_t val)
  {
    const std::scoped_lock lock{ mutex };
    for (auto& s : spans) {
      if (s.id == id) {
        s.uint_tags[key] = val;
        return;
      }
    }
  }

  void end(std::uint64_t id)
  {
    const auto seq = next_end_seq.fetch_add(1);
    const std::scoped_lock lock{ mutex };
    for (auto& s : spans) {
      if (s.id == id) {
        s.end_seq = seq;
        return;
      }
    }
  }

  void note_metric(const std::string& name)
  {
    const std::scoped_lock lock{ mutex };
    metric_names.push_back(name);
  }

  void clear()
  {
    const std::scoped_lock lock{ mutex };
    spans.clear();
    metric_names.clear();
  }

  [[nodiscard]] auto snapshot() const -> std::vector<recorded_span>
  {
    const std::scoped_lock lock{ mutex };
    return spans;
  }

  [[nodiscard]] auto metrics_snapshot() const -> std::vector<std::string>
  {
    const std::scoped_lock lock{ mutex };
    return metric_names;
  }
};

class recording_w3c_span final
  : public couchbase::tracing::request_span
  , public couchbase::tracing::w3c_trace_context_span
{
public:
  recording_w3c_span(std::string name,
                     std::shared_ptr<couchbase::tracing::request_span> parent,
                     std::shared_ptr<span_sink> sink)
    : request_span(std::move(name), std::move(parent))
    , sink_{ std::move(sink) }
  {
    std::uint64_t parent_id = 0;
    if (const auto* parent_rec = dynamic_cast<const recording_w3c_span*>(this->parent().get());
        parent_rec != nullptr) {
      parent_id = parent_rec->id_;
    }
    auto [id, tp] = sink_->allocate(this->name(), parent_id);
    id_ = id;
    traceparent_ = std::move(tp);
  }

  void add_tag(const std::string& key, std::uint64_t value) override
  {
    sink_->add_uint_tag(id_, key, value);
  }

  void add_tag(const std::string& key, const std::string& value) override
  {
    sink_->add_string_tag(id_, key, value);
  }

  void end() override
  {
    sink_->end(id_);
  }

  [[nodiscard]] auto traceparent() const -> std::string override
  {
    return traceparent_;
  }

  [[nodiscard]] auto tracestate() const -> std::string override
  {
    return "vendor=k1";
  }

private:
  std::shared_ptr<span_sink> sink_;
  std::uint64_t id_{ 0 };
  std::string traceparent_{};
};

class recording_w3c_tracer final : public couchbase::tracing::request_tracer
{
public:
  explicit recording_w3c_tracer(std::shared_ptr<span_sink> sink)
    : sink_{ std::move(sink) }
  {
  }

  auto start_span(std::string name, std::shared_ptr<couchbase::tracing::request_span> parent = {})
    -> std::shared_ptr<couchbase::tracing::request_span> override
  {
    return std::make_shared<recording_w3c_span>(std::move(name), std::move(parent), sink_);
  }

private:
  std::shared_ptr<span_sink> sink_;
};

class counting_recorder final : public couchbase::metrics::value_recorder
{
public:
  counting_recorder(std::string name, std::shared_ptr<span_sink> sink)
    : name_{ std::move(name) }
    , sink_{ std::move(sink) }
  {
  }
  void record_value(std::int64_t /* value */) override
  {
    sink_->note_metric(name_);
  }

private:
  std::string name_;
  std::shared_ptr<span_sink> sink_;
};

class counting_meter final : public couchbase::metrics::meter
{
public:
  explicit counting_meter(std::shared_ptr<span_sink> sink)
    : sink_{ std::move(sink) }
  {
  }
  auto get_value_recorder(const std::string& name,
                          const std::map<std::string, std::string>& /* tags */)
    -> std::shared_ptr<couchbase::metrics::value_recorder> override
  {
    return std::make_shared<counting_recorder>(name, sink_);
  }

private:
  std::shared_ptr<span_sink> sink_;
};

struct received_call {
  std::string method{};
  std::string detail{};
  std::string traceparent{};
  std::string tracestate{};
  std::string authorization{};
};

struct call_log {
  mutable std::mutex mutex{};
  std::vector<received_call> calls{};

  void record(grpc::ServerContext* context, std::string method, std::string detail = {})
  {
    received_call entry{ std::move(method), std::move(detail), {}, {}, {} };
    const auto& md = context->client_metadata();
    if (const auto it = md.find("traceparent"); it != md.end()) {
      entry.traceparent.assign(it->second.data(), it->second.size());
    }
    if (const auto it = md.find("tracestate"); it != md.end()) {
      entry.tracestate.assign(it->second.data(), it->second.size());
    }
    if (const auto it = md.find("authorization"); it != md.end()) {
      entry.authorization.assign(it->second.data(), it->second.size());
    }
    const std::scoped_lock lock{ mutex };
    calls.push_back(std::move(entry));
  }

  void clear()
  {
    const std::scoped_lock lock{ mutex };
    calls.clear();
  }

  [[nodiscard]] auto snapshot() const -> std::vector<received_call>
  {
    const std::scoped_lock lock{ mutex };
    return calls;
  }
};

class tracing_kv_service final : public kv_v1::KvService::Service
{
public:
  explicit tracing_kv_service(std::shared_ptr<call_log> log)
    : log_{ std::move(log) }
  {
  }

  auto Get(grpc::ServerContext* context, const kv_v1::GetRequest* request, kv_v1::GetResponse* resp)
    -> grpc::Status override
  {
    log_->record(context, "Get", request->key());
    if (request->key() == "missing") {
      return { grpc::StatusCode::NOT_FOUND, "not found" };
    }
    if (request->key() == "retry_once") {
      if (retry_once_attempts.fetch_add(1) == 0) {
        return { grpc::StatusCode::UNAVAILABLE, "transient unavailable" };
      }
    }
    resp->set_content_uncompressed(R"({"ok":true})");
    resp->set_cas(0x1111ULL);
    resp->set_content_flags(0x02000006U);
    return grpc::Status::OK;
  }

  auto Upsert(grpc::ServerContext* context,
              const kv_v1::UpsertRequest* request,
              kv_v1::UpsertResponse* resp) -> grpc::Status override
  {
    log_->record(context, "Upsert", request->key());
    resp->set_cas(0x2222ULL);
    return grpc::Status::OK;
  }

  auto Replace(grpc::ServerContext* context,
               const kv_v1::ReplaceRequest* request,
               kv_v1::ReplaceResponse* resp) -> grpc::Status override
  {
    log_->record(context, "Replace", request->key());
    resp->set_cas(0x3333ULL);
    return grpc::Status::OK;
  }

  std::atomic<int> retry_once_attempts{ 0 };

private:
  std::shared_ptr<call_log> log_;
};

class tracing_query_service final : public query_v1::QueryService::Service
{
public:
  explicit tracing_query_service(std::shared_ptr<call_log> log)
    : log_{ std::move(log) }
  {
  }

  auto Query(grpc::ServerContext* context,
             const query_v1::QueryRequest* request,
             grpc::ServerWriter<query_v1::QueryResponse>* writer) -> grpc::Status override
  {
    log_->record(context, "Query", request->statement());
    if (request->statement() == "SELECT FAIL") {
      return { grpc::StatusCode::INTERNAL, "query failed" };
    }
    query_v1::QueryResponse msg;
    msg.add_rows(R"({"$1":1})");
    auto* meta = msg.mutable_meta_data();
    meta->set_request_id("req-1");
    meta->set_client_context_id("ctx-1");
    meta->set_status(query_v1::QueryResponse_MetaData_Status_STATUS_SUCCESS);
    writer->Write(msg);
    return grpc::Status::OK;
  }

private:
  std::shared_ptr<call_log> log_;
};

class tracing_query_admin_service final : public query_admin_v1::QueryAdminService::Service
{
public:
  explicit tracing_query_admin_service(std::shared_ptr<call_log> log)
    : log_{ std::move(log) }
  {
  }

  auto CreateIndex(grpc::ServerContext* context,
                   const query_admin_v1::CreateIndexRequest* request,
                   query_admin_v1::CreateIndexResponse* /* resp */) -> grpc::Status override
  {
    const std::string field = request->fields_size() > 0 ? request->fields(0) : std::string{};
    log_->record(context, "CreateIndex", field);
    if (!field.empty() && field.front() == '`') {
      return { grpc::StatusCode::UNKNOWN,
               "query error: [3000] syntax error - line 1: near ``" + field + "``" };
    }
    return grpc::Status::OK;
  }

  auto GetAllIndexes(grpc::ServerContext* context,
                     const query_admin_v1::GetAllIndexesRequest* /* request */,
                     query_admin_v1::GetAllIndexesResponse* /* resp */) -> grpc::Status override
  {
    log_->record(context, "GetAllIndexes");
    return grpc::Status::OK;
  }

  auto WaitForIndexOnline(grpc::ServerContext* context,
                          const query_admin_v1::WaitForIndexOnlineRequest* request,
                          query_admin_v1::WaitForIndexOnlineResponse* /* resp */)
    -> grpc::Status override
  {
    const auto detail =
      request->scope_name().empty() && request->collection_name().empty()
        ? request->name()
        : (request->scope_name() + "." + request->collection_name() + ":" + request->name());
    log_->record(context, "WaitForIndexOnline", detail);
    if (request->name() == "retry_once" && retry_once_attempts.fetch_add(1) == 0) {
      return { grpc::StatusCode::UNAVAILABLE, "transient unavailable" };
    }
    if (request->name() == "missing") {
      google::rpc::Status details;
      details.set_code(static_cast<int>(grpc::StatusCode::NOT_FOUND));
      details.set_message("index not found");
      google::rpc::ResourceInfo info;
      info.set_resource_type("queryindex");
      info.set_resource_name("missing");
      assert_true(details.add_details()->PackFrom(info), "ResourceInfo packed");
      return { grpc::StatusCode::NOT_FOUND, "index not found", details.SerializeAsString() };
    }
    if (request->name() == "timeout") {
      return { grpc::StatusCode::DEADLINE_EXCEEDED, "deadline exceeded" };
    }
    return grpc::Status::OK;
  }

  std::atomic<int> retry_once_attempts{ 0 };

private:
  std::shared_ptr<call_log> log_;
};

struct tls_test_gateway {
  std::shared_ptr<call_log> log{ std::make_shared<call_log>() };
  tracing_kv_service kv{ log };
  tracing_query_service query{ log };
  tracing_query_admin_service query_admin{ log };
  int port{ 0 };
  std::unique_ptr<grpc::Server> server{};

  tls_test_gateway()
  {
    pin_callback_queue();
    const auto tls = make_ephemeral_self_signed_tls();
    grpc::SslServerCredentialsOptions ssl_opts;
    ssl_opts.pem_key_cert_pairs.push_back({ tls.private_key_pem, tls.certificate_pem });
    grpc::ServerBuilder builder;
    builder.RegisterService(&kv);
    builder.RegisterService(&query);
    builder.RegisterService(&query_admin);
    builder.AddListeningPort("127.0.0.1:0", grpc::SslServerCredentials(ssl_opts), &port);
    server = builder.BuildAndStart();
    assert_true(server != nullptr && port > 0, "in-process TLS gRPC gateway started");
  }

  tls_test_gateway(const tls_test_gateway&) = delete;
  tls_test_gateway(tls_test_gateway&&) = delete;
  auto operator=(const tls_test_gateway&) -> tls_test_gateway& = delete;
  auto operator=(tls_test_gateway&&) -> tls_test_gateway& = delete;

  ~tls_test_gateway()
  {
    if (server) {
      server->Shutdown(std::chrono::system_clock::now());
      server->Wait();
    }
  }

  [[nodiscard]] auto connection_string() const -> std::string
  {
    return "couchbase2://127.0.0.1:" + std::to_string(port);
  }
};

struct in_process_kv_fixture {
  std::shared_ptr<call_log> log{ std::make_shared<call_log>() };
  tracing_kv_service kv{ log };
  std::unique_ptr<grpc::Server> server{};
  asio::io_context io{};
  std::unique_ptr<component> comp{};

  explicit in_process_kv_fixture(std::shared_ptr<couchbase::core::tracing::tracer_wrapper> tracer)
  {
    pin_callback_queue();
    grpc::ServerBuilder builder;
    builder.RegisterService(&kv);
    server = builder.BuildAndStart();
    assert_true(server != nullptr, "in-process gRPC server started");
    comp = std::make_unique<component>(io,
                                       component_config{
                                         server->InProcessChannel(grpc::ChannelArguments{}),
                                         cluster_credentials{},
                                         { 5000ms },
                                         {},
                                         std::move(tracer),
                                       });
  }

  in_process_kv_fixture(const in_process_kv_fixture&) = delete;
  in_process_kv_fixture(in_process_kv_fixture&&) = delete;
  auto operator=(const in_process_kv_fixture&) -> in_process_kv_fixture& = delete;
  auto operator=(in_process_kv_fixture&&) -> in_process_kv_fixture& = delete;

  ~in_process_kv_fixture()
  {
    if (comp) {
      comp->close();
      comp.reset();
    }
    if (server) {
      server->Shutdown(std::chrono::system_clock::now());
      server->Wait();
    }
  }
};

template<typename Fn>
void
run_sync(asio::io_context& io, Fn&& fn)
{
  io.restart();
  auto work = asio::make_work_guard(io);
  std::forward<Fn>(fn)([&work]() {
    work.reset();
  });
  io.run();
}

auto
connect_to_gateway(const tls_test_gateway& gw,
                   std::shared_ptr<couchbase::tracing::request_tracer> tracer,
                   std::shared_ptr<couchbase::metrics::meter> meter = {}) -> couchbase::cluster
{
  couchbase::cluster_options options{ "Administrator", "password" };
  options.security().tls_verify(couchbase::tls_verify_mode::none);
  options.tracing().tracer(std::move(tracer));
  if (meter) {
    options.metrics().meter(std::move(meter));
  }
  auto [connect_err, cluster] = couchbase::cluster::connect(gw.connection_string(), options).get();
  assert_false(static_cast<bool>(connect_err.ec()), "connect succeeded");
  return std::move(cluster);
}

auto
find_spans(const std::vector<recorded_span>& spans, const std::string& name)
  -> std::vector<recorded_span>
{
  std::vector<recorded_span> out;
  for (const auto& s : spans) {
    if (s.name == name) {
      out.push_back(s);
    }
  }
  return out;
}

void
kv_unary_emits_grpc_client_span_and_propagates_child_traceparent([[maybe_unused]] context& ctx)
{
  tls_test_gateway gw;
  auto sink = std::make_shared<span_sink>();
  auto cluster = connect_to_gateway(
    gw, std::make_shared<recording_w3c_tracer>(sink), std::make_shared<counting_meter>(sink));
  auto collection = cluster.bucket("travel").scope("_default").collection("_default");

  // Upsert OK
  {
    sink->clear();
    gw.log->clear();
    auto [err, res] = collection.upsert("k1", true, {}).get();
    static_cast<void>(res);
    assert_false(static_cast<bool>(err.ec()), "upsert succeeded");

    const auto spans = sink->snapshot();
    const auto op_spans = find_spans(spans, "upsert");
    const auto rpc_spans = find_spans(spans, "couchbase.kv.v1.KvService/Upsert");
    assert_eq(op_spans.size(), std::size_t{ 1 }, "one upsert operation span");
    assert_eq(rpc_spans.size(), std::size_t{ 1 }, "one Upsert gRPC client span");
    assert_true(find_spans(spans, "dispatch_to_server").empty(), "no dispatch_to_server span");
    assert_eq(rpc_spans[0].parent_id, op_spans[0].id, "gRPC span parented to upsert span");
    assert_true(rpc_spans[0].end_seq > 0 && rpc_spans[0].end_seq < op_spans[0].end_seq,
                "gRPC span ended before parent operation span");
    assert_eq(rpc_spans[0].string_tags.at("rpc.system"), std::string{ "grpc" }, "rpc.system");
    assert_eq(rpc_spans[0].string_tags.at("rpc.service"),
              std::string{ "couchbase.kv.v1.KvService" },
              "rpc.service");
    assert_eq(rpc_spans[0].string_tags.at("rpc.method"), std::string{ "Upsert" }, "rpc.method");
    assert_eq(rpc_spans[0].uint_tags.at("rpc.grpc.status_code"),
              std::uint64_t{ 0 },
              "rpc.grpc.status_code=OK");

    const auto calls = gw.log->snapshot();
    assert_eq(calls.size(), std::size_t{ 1 }, "one gRPC Upsert call received");
    assert_eq(calls[0].traceparent,
              rpc_spans[0].traceparent,
              "server received gRPC child span traceparent");
    assert_ne(calls[0].traceparent,
              op_spans[0].traceparent,
              "traceparent is the gRPC child span, not the parent operation span");
    assert_eq(calls[0].tracestate, std::string{ "vendor=k1" }, "server received tracestate");
    assert_false(calls[0].authorization.empty(), "server received authorization");
  }

  // Replace OK
  {
    sink->clear();
    gw.log->clear();
    auto [err, res] = collection.replace("k1", true, {}).get();
    static_cast<void>(res);
    assert_false(static_cast<bool>(err.ec()), "replace succeeded");

    const auto spans = sink->snapshot();
    const auto op_spans = find_spans(spans, "replace");
    const auto rpc_spans = find_spans(spans, "couchbase.kv.v1.KvService/Replace");
    assert_eq(op_spans.size(), std::size_t{ 1 }, "one replace span");
    assert_eq(rpc_spans.size(), std::size_t{ 1 }, "one Replace gRPC client span");
    assert_eq(rpc_spans[0].parent_id, op_spans[0].id, "gRPC span parented to replace span");
    assert_eq(gw.log->snapshot().at(0).traceparent,
              rpc_spans[0].traceparent,
              "Replace propagated gRPC child traceparent");
  }

  // Get NOT_FOUND -> status code 5
  {
    sink->clear();
    gw.log->clear();
    auto [err, res] = collection.get("missing", {}).get();
    static_cast<void>(res);
    assert_true(err.ec() == errc::key_value::document_not_found, "missing get returns not_found");

    const auto spans = sink->snapshot();
    const auto rpc_spans = find_spans(spans, "couchbase.kv.v1.KvService/Get");
    assert_eq(rpc_spans.size(), std::size_t{ 1 }, "one Get gRPC client span");
    assert_eq(rpc_spans[0].uint_tags.at("rpc.grpc.status_code"),
              static_cast<std::uint64_t>(grpc::StatusCode::NOT_FOUND),
              "gRPC error status recorded on child span");
  }

  cluster.close().get();
}

void
query_stream_emits_grpc_client_span_and_propagates_traceparent([[maybe_unused]] context& ctx)
{
  tls_test_gateway gw;
  auto sink = std::make_shared<span_sink>();
  auto cluster = connect_to_gateway(gw, std::make_shared<recording_w3c_tracer>(sink));

  {
    sink->clear();
    gw.log->clear();
    auto [err, res] = cluster.query("SELECT 1", {}).get();
    static_cast<void>(res);
    assert_false(static_cast<bool>(err.ec()), "query succeeded");

    const auto spans = sink->snapshot();
    const auto op_spans = find_spans(spans, "query");
    const auto rpc_spans = find_spans(spans, "couchbase.query.v1.QueryService/Query");
    assert_eq(op_spans.size(), std::size_t{ 1 }, "one query operation span");
    assert_eq(rpc_spans.size(), std::size_t{ 1 }, "one Query gRPC client span");
    assert_eq(rpc_spans[0].parent_id, op_spans[0].id, "gRPC span parented to query span");
    assert_true(rpc_spans[0].end_seq > 0 && rpc_spans[0].end_seq < op_spans[0].end_seq,
                "streaming gRPC span ended before query operation span");
    assert_eq(rpc_spans[0].string_tags.at("rpc.service"),
              std::string{ "couchbase.query.v1.QueryService" },
              "query rpc.service");
    assert_eq(
      rpc_spans[0].string_tags.at("rpc.method"), std::string{ "Query" }, "query rpc.method");
    assert_eq(rpc_spans[0].uint_tags.at("rpc.grpc.status_code"),
              std::uint64_t{ 0 },
              "query rpc.grpc.status_code=OK");
    assert_eq(gw.log->snapshot().at(0).traceparent,
              rpc_spans[0].traceparent,
              "query propagated gRPC child traceparent");
  }

  {
    sink->clear();
    gw.log->clear();
    auto [err, res] = cluster.query("SELECT FAIL", {}).get();
    static_cast<void>(res);
    assert_true(static_cast<bool>(err.ec()), "failing query returns error");
    const auto rpc_spans = find_spans(sink->snapshot(), "couchbase.query.v1.QueryService/Query");
    assert_eq(rpc_spans.size(), std::size_t{ 1 }, "failed query emitted one gRPC client span");
    assert_eq(rpc_spans[0].uint_tags.at("rpc.grpc.status_code"),
              static_cast<std::uint64_t>(grpc::StatusCode::INTERNAL),
              "failed query recorded INTERNAL status code");
  }

  cluster.close().get();
}

void
retried_operation_emits_distinct_grpc_span_per_attempt([[maybe_unused]] context& ctx)
{
  tls_test_gateway gw;
  auto sink = std::make_shared<span_sink>();
  auto cluster = connect_to_gateway(gw, std::make_shared<recording_w3c_tracer>(sink));
  auto collection = cluster.bucket("travel").scope("_default").collection("_default");

  auto [err, res] = collection.get("retry_once", {}).get();
  static_cast<void>(res);
  assert_false(static_cast<bool>(err.ec()), "retried get succeeded on second attempt");

  const auto spans = sink->snapshot();
  const auto op_spans = find_spans(spans, "get");
  const auto rpc_spans = find_spans(spans, "couchbase.kv.v1.KvService/Get");
  const auto calls = gw.log->snapshot();
  assert_eq(op_spans.size(), std::size_t{ 1 }, "one get operation span");
  assert_eq(op_spans[0].uint_tags.at("couchbase.retries"),
            std::uint64_t{ 1 },
            "retry count recorded on get span");
  assert_eq(rpc_spans.size(), std::size_t{ 2 }, "two gRPC client spans for two attempts");
  assert_eq(calls.size(), std::size_t{ 2 }, "two gRPC Get calls received");
  assert_eq(rpc_spans[0].uint_tags.at("rpc.grpc.status_code"),
            static_cast<std::uint64_t>(grpc::StatusCode::UNAVAILABLE),
            "first attempt recorded UNAVAILABLE");
  assert_eq(rpc_spans[1].uint_tags.at("rpc.grpc.status_code"),
            std::uint64_t{ 0 },
            "second attempt recorded OK");
  assert_ne(rpc_spans[0].traceparent,
            rpc_spans[1].traceparent,
            "each retry attempt produces a distinct traceparent");
  assert_eq(calls[0].traceparent, rpc_spans[0].traceparent, "attempt 1 traceparent matched");
  assert_eq(calls[1].traceparent, rpc_spans[1].traceparent, "attempt 2 traceparent matched");

  cluster.close().get();
}

void
create_index_unquoted_fallback_emits_grpc_span_per_attempt([[maybe_unused]] context& ctx)
{
  tls_test_gateway gw;
  auto sink = std::make_shared<span_sink>();
  auto cluster = connect_to_gateway(gw, std::make_shared<recording_w3c_tracer>(sink));

  sink->clear();
  gw.log->clear();
  auto err = cluster.query_indexes().create_index("travel", "idx_plain", { "country" }, {}).get();
  assert_false(static_cast<bool>(err.ec()), "create_index succeeded via unquoted fallback");

  const auto spans = sink->snapshot();
  const auto op_spans = find_spans(spans, "manager_query_create_index");
  const auto rpc_spans =
    find_spans(spans, "couchbase.admin.query.v1.QueryAdminService/CreateIndex");
  const auto calls = gw.log->snapshot();
  assert_eq(op_spans.size(), std::size_t{ 1 }, "one manager_query_create_index span");
  assert_eq(rpc_spans.size(), std::size_t{ 2 }, "two CreateIndex gRPC spans for fallback");
  assert_eq(calls.size(), std::size_t{ 2 }, "two CreateIndex RPCs received");
  assert_eq(rpc_spans[0].parent_id, op_spans[0].id, "attempt 1 parented to op span");
  assert_eq(rpc_spans[1].parent_id, op_spans[0].id, "attempt 2 parented to op span");
  assert_eq(rpc_spans[0].uint_tags.at("rpc.grpc.status_code"),
            static_cast<std::uint64_t>(grpc::StatusCode::UNKNOWN),
            "attempt 1 recorded UNKNOWN");
  assert_eq(
    rpc_spans[1].uint_tags.at("rpc.grpc.status_code"), std::uint64_t{ 0 }, "attempt 2 recorded OK");
  assert_ne(rpc_spans[0].traceparent,
            rpc_spans[1].traceparent,
            "fallback attempt carries a distinct traceparent");
  assert_eq(calls[0].traceparent, rpc_spans[0].traceparent, "attempt 1 traceparent matched");
  assert_eq(calls[1].traceparent, rpc_spans[1].traceparent, "attempt 2 traceparent matched");

  cluster.close().get();
}

void
pre_dispatch_refusals_emit_no_grpc_client_span([[maybe_unused]] context& ctx)
{
  auto sink = std::make_shared<span_sink>();
  auto tracer_wrap = couchbase::core::tracing::tracer_wrapper::create(
    std::make_shared<recording_w3c_tracer>(sink), nullptr);
  in_process_kv_fixture fx{ tracer_wrap };

  auto parent = tracer_wrap->create_span("outer", nullptr);
  sink->clear();

  // 1. Expired timeout on KV get
  run_sync(fx.io, [&](auto done) {
    ops::get_request req{};
    req.id = document_id{ "b", "_default", "_default", "k" };
    req.timeout = 0ms;
    req.parent_span = parent;
    fx.comp->execute(req, [done = std::move(done)](ops::get_response resp) {
      assert_true(resp.ctx.ec() == errc::common::unambiguous_timeout, "expired get timed out");
      done();
    });
  });

  // 2. Unencodable query (raw option)
  run_sync(fx.io, [&](auto done) {
    ops::query_request req{};
    req.statement = "SELECT 1";
    req.raw["custom"] = couchbase::core::json_string{ "1" };
    req.parent_span = parent;
    fx.comp->execute(req, [done = std::move(done)](ops::query_response resp) {
      assert_true(resp.ctx.ec == errc::common::feature_not_available, "raw query refused");
      done();
    });
  });

  // 3. Unencodable conditional secondary index
  run_sync(fx.io, [&](auto done) {
    om::query_index_create_request req{};
    req.bucket_name = "travel";
    req.index_name = "ix";
    req.keys = { "country" };
    req.condition = R"(country = "US")";
    req.parent_span = parent;
    fx.comp->execute(req, [done = std::move(done)](om::query_index_create_response resp) {
      assert_true(resp.ctx.ec == errc::common::feature_not_available, "conditional index refused");
      done();
    });
  });

  // 4. Closed component
  fx.comp->close();
  {
    ops::get_request req{};
    req.id = document_id{ "b", "_default", "_default", "k" };
    req.parent_span = parent;
    bool completed = false;
    fx.comp->execute(req, [&completed](ops::get_response resp) {
      assert_true(static_cast<bool>(resp.ctx.ec()), "closed component failed request");
      completed = true;
    });
    assert_true(completed, "closed component completed synchronously");
  }

  assert_true(sink->snapshot().empty(), "pre-dispatch refusals emit zero gRPC client spans");
  assert_true(fx.log->snapshot().empty(), "pre-dispatch refusals send zero RPCs");
}

void
threshold_and_noop_tracers_emit_no_grpc_client_span([[maybe_unused]] context& ctx)
{
  auto check_tracer = [](std::shared_ptr<couchbase::tracing::request_tracer> raw_tracer,
                         const char* label) {
    auto tracer_wrap =
      couchbase::core::tracing::tracer_wrapper::create(std::move(raw_tracer), nullptr);
    assert_false(tracer_wrap->emits_rpc_spans(),
                 std::string{ label } + " reports emits_rpc_spans() == false");

    in_process_kv_fixture fx{ tracer_wrap };
    auto parent = tracer_wrap->create_span("get", nullptr);
    assert_true(tracer_wrap->create_rpc_span("couchbase.kv.v1.KvService/Get", parent) == nullptr,
                std::string{ label } + " skips gRPC client span creation");

    run_sync(fx.io, [&](auto done) {
      ops::get_request req{};
      req.id = document_id{ "b", "_default", "_default", "k1" };
      req.parent_span = parent;
      fx.comp->execute(req, [done = std::move(done), label](ops::get_response resp) {
        assert_false(static_cast<bool>(resp.ctx.ec()),
                     std::string{ "get succeeded under " } + label);
        done();
      });
    });
    parent->end();

    const auto calls = fx.log->snapshot();
    assert_eq(calls.size(), std::size_t{ 1 }, "one Get call received");
    assert_true(calls[0].traceparent.empty(),
                std::string{ label } + " sends no traceparent header");
  };

  asio::io_context threshold_io;
  check_tracer(std::make_shared<couchbase::core::tracing::threshold_logging_tracer>(
                 threshold_io, couchbase::core::tracing::threshold_logging_options{}),
               "threshold_logging_tracer");
  check_tracer(std::make_shared<couchbase::core::tracing::noop_tracer>(), "noop_tracer");
}

#ifdef COUCHBASE_CXX_CLIENT_BUILD_OPENTELEMETRY
class test_otel_span final : public stub_otel_span
{
public:
  test_otel_span(std::string name, opentelemetry::trace::SpanContext context)
    : name_{ std::move(name) }
    , context_{ std::move(context) }
  {
  }

  void End(const opentelemetry::trace::EndSpanOptions& /* options */) noexcept override
  {
    ended_.store(true);
  }
  [[nodiscard]] auto GetContext() const noexcept -> opentelemetry::trace::SpanContext override
  {
    return context_;
  }
  [[nodiscard]] auto span_name() const -> const std::string&
  {
    return name_;
  }
  [[nodiscard]] auto ended() const -> bool
  {
    return ended_.load();
  }

private:
  std::string name_;
  opentelemetry::trace::SpanContext context_;
  std::atomic<bool> ended_{ false };
};

class test_otel_tracer final : public opentelemetry::trace::Tracer
{
public:
  mutable std::mutex mutex{};
  std::vector<std::shared_ptr<test_otel_span>> started{};
  std::atomic<std::uint8_t> next_span_byte{ 1 };

  auto StartSpan(opentelemetry::nostd::string_view name,
                 const opentelemetry::common::KeyValueIterable& /* attributes */,
                 const opentelemetry::trace::SpanContextKeyValueIterable& /* links */,
                 const opentelemetry::trace::StartSpanOptions& options) noexcept
    -> opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span> override
  {
    std::array<std::uint8_t, opentelemetry::trace::TraceId::kSize> trace_bytes{
      0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80,
      0x90, 0xa0, 0xb0, 0xc0, 0xd0, 0xe0, 0xf0, 0x01,
    };
    opentelemetry::trace::TraceId trace_id{
      opentelemetry::nostd::span<const std::uint8_t, opentelemetry::trace::TraceId::kSize>{
        trace_bytes.data(), trace_bytes.size() }
    };
    if (opentelemetry::nostd::holds_alternative<opentelemetry::trace::SpanContext>(
          options.parent)) {
      const auto& parent_ctx =
        opentelemetry::nostd::get<opentelemetry::trace::SpanContext>(options.parent);
      if (parent_ctx.IsValid()) {
        trace_id = parent_ctx.trace_id();
      }
    }
    const auto b = next_span_byte.fetch_add(1);
    const std::array<std::uint8_t, opentelemetry::trace::SpanId::kSize> span_bytes{
      0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, b,
    };
    const opentelemetry::trace::SpanContext ctx{
      trace_id,
      opentelemetry::trace::SpanId{
        opentelemetry::nostd::span<const std::uint8_t, opentelemetry::trace::SpanId::kSize>{
          span_bytes.data(), span_bytes.size() } },
      opentelemetry::trace::TraceFlags{ opentelemetry::trace::TraceFlags::kIsSampled },
      false,
      opentelemetry::trace::TraceState::FromHeader("cb=1"),
    };
    auto span = std::make_shared<test_otel_span>(std::string{ name.data(), name.size() }, ctx);
    {
      const std::scoped_lock lock{ mutex };
      started.push_back(span);
    }
    return opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span>{ span };
  }

#if OPENTELEMETRY_ABI_VERSION_NO == 1
  void ForceFlushWithMicroseconds(std::uint64_t /* timeout */) noexcept override
  {
  }
  void CloseWithMicroseconds(std::uint64_t /* timeout */) noexcept override
  {
  }
#endif
};

void
otel_request_tracer_propagates_w3c_traceparent_over_grpc([[maybe_unused]] context& ctx)
{
  tls_test_gateway gw;
  auto otel_impl = std::make_shared<test_otel_tracer>();
  auto otel_tracer = std::make_shared<couchbase::tracing::otel_request_tracer>(
    opentelemetry::nostd::shared_ptr<opentelemetry::trace::Tracer>{ otel_impl });
  auto cluster = connect_to_gateway(gw, otel_tracer);
  auto collection = cluster.bucket("travel").scope("_default").collection("_default");

  auto [err, res] = collection.get("k1", {}).get();
  static_cast<void>(res);
  assert_false(static_cast<bool>(err.ec()), "get succeeded");

  cluster.close().get();

  std::shared_ptr<test_otel_span> op_span;
  std::shared_ptr<test_otel_span> rpc_span;
  {
    const std::scoped_lock lock{ otel_impl->mutex };
    for (const auto& s : otel_impl->started) {
      if (s->span_name() == "get") {
        op_span = s;
      } else if (s->span_name() == "couchbase.kv.v1.KvService/Get") {
        rpc_span = s;
      }
    }
  }
  assert_true(op_span != nullptr, "OTel get operation span started");
  assert_true(rpc_span != nullptr, "OTel gRPC client span started");
  assert_true(op_span->ended(), "OTel get span ended");
  assert_true(rpc_span->ended(), "OTel gRPC span ended");
  assert_true(op_span->GetContext().trace_id() == rpc_span->GetContext().trace_id(),
              "gRPC span inherits trace_id from operation span");
  assert_false(op_span->GetContext().span_id() == rpc_span->GetContext().span_id(),
               "gRPC span has its own span_id");

  const couchbase::tracing::otel_request_span wrapped_rpc{
    opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span>{ rpc_span }
  };
  const auto calls = gw.log->snapshot();
  assert_eq(calls.size(), std::size_t{ 1 }, "one gRPC Get call received");
  assert_eq(calls[0].traceparent,
            wrapped_rpc.traceparent(),
            "gRPC server received W3C traceparent matching the OTel gRPC child span");
  assert_eq(calls[0].tracestate,
            std::string{ "cb=1" },
            "gRPC server received W3C tracestate from the OTel gRPC child span");
}
#endif

class empty_traceparent_span final
  : public couchbase::tracing::request_span
  , public couchbase::tracing::w3c_trace_context_span
{
public:
  using couchbase::tracing::request_span::request_span;

  void add_tag(const std::string& /* name */, std::uint64_t /* value */) override
  {
  }
  void add_tag(const std::string& /* name */, const std::string& /* value */) override
  {
  }
  void end() override
  {
  }
  [[nodiscard]] auto traceparent() const -> std::string override
  {
    return {};
  }
  [[nodiscard]] auto tracestate() const -> std::string override
  {
    return "orphan=1";
  }
};

class empty_traceparent_tracer final : public couchbase::tracing::request_tracer
{
public:
  auto start_span(std::string name, std::shared_ptr<couchbase::tracing::request_span> parent = {})
    -> std::shared_ptr<couchbase::tracing::request_span> override
  {
    return std::make_shared<empty_traceparent_span>(std::move(name), std::move(parent));
  }
};

void
empty_traceparent_suppresses_tracestate_metadata([[maybe_unused]] context& ctx)
{
  auto tracer_wrap = couchbase::core::tracing::tracer_wrapper::create(
    std::make_shared<empty_traceparent_tracer>(), nullptr);
  in_process_kv_fixture fx{ tracer_wrap };

  auto parent = tracer_wrap->create_span("get", nullptr);
  run_sync(fx.io, [&](auto done) {
    ops::get_request req{};
    req.id = document_id{ "b", "_default", "_default", "k1" };
    req.parent_span = parent;
    fx.comp->execute(req, [done = std::move(done)](ops::get_response resp) {
      assert_false(static_cast<bool>(resp.ctx.ec()), "get succeeded");
      done();
    });
  });
  parent->end();

  const auto calls = fx.log->snapshot();
  assert_eq(calls.size(), std::size_t{ 1 }, "one Get call received");
  assert_true(calls[0].traceparent.empty(), "empty traceparent omitted");
  assert_true(calls[0].tracestate.empty(), "tracestate omitted when traceparent is empty");
}

void
watch_indexes_uses_wait_for_index_online_and_emits_nested_spans([[maybe_unused]] context& ctx)
{
  tls_test_gateway gw;
  auto sink = std::make_shared<span_sink>();
  auto cluster = connect_to_gateway(
    gw, std::make_shared<recording_w3c_tracer>(sink), std::make_shared<counting_meter>(sink));

  // Multi-index watch with watch_primary=true
  {
    sink->clear();
    gw.log->clear();
    couchbase::watch_query_indexes_options watch_opts{};
    watch_opts.watch_primary(true);
    watch_opts.timeout(5000ms);
    auto err =
      cluster.query_indexes().watch_indexes("travel", { "idx_a", "idx_b" }, watch_opts).get();
    assert_false(static_cast<bool>(err.ec()), "watch_indexes succeeded");

    const auto calls = gw.log->snapshot();
    assert_eq(calls.size(), std::size_t{ 3 }, "three WaitForIndexOnline RPCs dispatched");
    assert_eq(calls[0].method, std::string{ "WaitForIndexOnline" }, "call 0 method");
    assert_eq(calls[0].detail, std::string{ "idx_a" }, "call 0 index");
    assert_eq(calls[1].detail, std::string{ "idx_b" }, "call 1 index");
    assert_eq(calls[2].detail, std::string{ "#primary" }, "call 2 primary index");

    const auto spans = sink->snapshot();
    const auto top_spans = find_spans(spans, "manager_query_watch_indexes");
    const auto wait_spans = find_spans(spans, "manager_query_wait_for_index_online");
    const auto rpc_spans =
      find_spans(spans, "couchbase.admin.query.v1.QueryAdminService/WaitForIndexOnline");
    assert_eq(top_spans.size(), std::size_t{ 1 }, "one manager_query_watch_indexes span");
    assert_eq(
      wait_spans.size(), std::size_t{ 3 }, "three manager_query_wait_for_index_online spans");
    assert_eq(rpc_spans.size(), std::size_t{ 3 }, "three WaitForIndexOnline gRPC client spans");
    assert_true(find_spans(spans, "manager_query_get_all_indexes").empty(),
                "couchbase2 watch_indexes does not poll GetAllIndexes");
    assert_eq(top_spans[0].string_tags.at("couchbase.service"),
              std::string{ "query" },
              "watch_indexes service attribute");
    assert_eq(top_spans[0].uint_tags.at("couchbase.retries"),
              std::uint64_t{ 0 },
              "watch_indexes records couchbase.retries");

    for (std::size_t i = 0; i < 3; ++i) {
      assert_eq(wait_spans[i].parent_id,
                top_spans[0].id,
                "wait_for_index_online parented to manager_query_watch_indexes");
      assert_eq(wait_spans[i].string_tags.at("db.operation.name"),
                std::string{ "manager_query_wait_for_index_online" },
                "wait_for_index_online db.operation.name");
      assert_eq(rpc_spans[i].parent_id,
                wait_spans[i].id,
                "gRPC span parented to manager_query_wait_for_index_online");
      assert_eq(calls[i].traceparent,
                rpc_spans[i].traceparent,
                "WaitForIndexOnline RPC carried its own gRPC child traceparent");
      assert_true(rpc_spans[i].end_seq > 0 && rpc_spans[i].end_seq < wait_spans[i].end_seq &&
                    wait_spans[i].end_seq < top_spans[0].end_seq,
                  "nested spans end strictly inside their parents");
    }

    assert_eq(sink->metrics_snapshot().size(),
              std::size_t{ 1 },
              "watch_indexes records one top-level duration metric");
  }

  // Missing index propagates index_not_found
  {
    sink->clear();
    gw.log->clear();
    couchbase::watch_query_indexes_options watch_opts{};
    watch_opts.timeout(5000ms);
    auto err = cluster.query_indexes().watch_indexes("travel", { "missing" }, watch_opts).get();
    assert_true(err.ec() == errc::common::index_not_found, "missing index returns index_not_found");
    const auto rpc_spans =
      find_spans(sink->snapshot(), "couchbase.admin.query.v1.QueryAdminService/WaitForIndexOnline");
    assert_eq(rpc_spans.size(), std::size_t{ 1 }, "one failed WaitForIndexOnline gRPC span");
    assert_eq(rpc_spans[0].uint_tags.at("rpc.grpc.status_code"),
              static_cast<std::uint64_t>(grpc::StatusCode::NOT_FOUND),
              "NOT_FOUND status recorded");
  }

  // Timeout maps DEADLINE_EXCEEDED to unambiguous_timeout
  {
    sink->clear();
    gw.log->clear();
    couchbase::watch_query_indexes_options watch_opts{};
    watch_opts.timeout(5000ms);
    auto err = cluster.query_indexes().watch_indexes("travel", { "timeout" }, watch_opts).get();
    assert_true(err.ec() == errc::common::unambiguous_timeout,
                "DEADLINE_EXCEEDED on WaitForIndexOnline maps to unambiguous_timeout");
    const auto rpc_spans =
      find_spans(sink->snapshot(), "couchbase.admin.query.v1.QueryAdminService/WaitForIndexOnline");
    assert_eq(rpc_spans.size(), std::size_t{ 1 }, "one timed-out WaitForIndexOnline gRPC span");
    assert_eq(rpc_spans[0].uint_tags.at("rpc.grpc.status_code"),
              static_cast<std::uint64_t>(grpc::StatusCode::DEADLINE_EXCEEDED),
              "DEADLINE_EXCEEDED status recorded");
  }

  // Empty index list with watch_primary=false completes cleanly without RPCs
  {
    sink->clear();
    gw.log->clear();
    couchbase::watch_query_indexes_options watch_opts{};
    watch_opts.timeout(5000ms);
    auto err = cluster.query_indexes().watch_indexes("travel", {}, watch_opts).get();
    assert_false(static_cast<bool>(err.ec()), "empty watch_indexes succeeds");
    assert_true(gw.log->snapshot().empty(), "empty watch_indexes issues no RPCs");
    const auto top_spans = find_spans(sink->snapshot(), "manager_query_watch_indexes");
    assert_eq(top_spans.size(), std::size_t{ 1 }, "top-level span still recorded");
    assert_eq(top_spans[0].uint_tags.at("couchbase.retries"),
              std::uint64_t{ 0 },
              "empty watch_indexes records couchbase.retries=0");
  }

  // Collection-level watch_indexes sends scope/collection and deduplicates index names + #primary
  {
    sink->clear();
    gw.log->clear();
    auto col = cluster.bucket("travel").scope("inventory").collection("airport");
    couchbase::watch_query_indexes_options watch_opts{};
    watch_opts.watch_primary(true);
    watch_opts.timeout(5000ms);
    auto err =
      col.query_indexes().watch_indexes({ "idx_a", "idx_a", "#primary" }, watch_opts).get();
    assert_false(static_cast<bool>(err.ec()), "collection watch_indexes succeeded");

    const auto calls = gw.log->snapshot();
    assert_eq(calls.size(), std::size_t{ 2 }, "duplicate names and #primary deduplicated");
    assert_eq(calls[0].detail, std::string{ "inventory.airport:idx_a" }, "scoped idx_a sent");
    assert_eq(calls[1].detail, std::string{ "inventory.airport:#primary" }, "scoped #primary sent");

    const auto spans = sink->snapshot();
    const auto top_spans = find_spans(spans, "manager_query_watch_indexes");
    const auto wait_spans = find_spans(spans, "manager_query_wait_for_index_online");
    assert_eq(top_spans.size(), std::size_t{ 1 }, "one collection watch_indexes span");
    assert_eq(top_spans[0].string_tags.at("couchbase.scope.name"),
              std::string{ "inventory" },
              "top span carries scope");
    assert_eq(top_spans[0].string_tags.at("couchbase.collection.name"),
              std::string{ "airport" },
              "top span carries collection");
    assert_eq(wait_spans.size(), std::size_t{ 2 }, "two deduplicated wait_for_index_online spans");
    assert_eq(wait_spans[0].string_tags.at("couchbase.scope.name"),
              std::string{ "inventory" },
              "wait span carries scope");
    assert_eq(wait_spans[0].string_tags.at("couchbase.collection.name"),
              std::string{ "airport" },
              "wait span carries collection");
  }

  // Retried index 0 followed by failing index 1 propagates accumulated retries to span and error
  {
    sink->clear();
    gw.log->clear();
    gw.query_admin.retry_once_attempts.store(0);
    couchbase::watch_query_indexes_options watch_opts{};
    watch_opts.timeout(5000ms);
    auto err = cluster.query_indexes()
                 .watch_indexes("travel", { "retry_once", "missing" }, watch_opts)
                 .get();
    assert_true(err.ec() == errc::common::index_not_found, "second index failure surfaced");
    const auto spans = sink->snapshot();
    const auto top_spans = find_spans(spans, "manager_query_watch_indexes");
    assert_eq(top_spans.size(), std::size_t{ 1 }, "one watch_indexes span");
    assert_eq(top_spans[0].uint_tags.at("couchbase.retries"),
              std::uint64_t{ 1 },
              "accumulated retries recorded on watch_indexes span");
    assert_contains(err.ctx().to_json(),
                    R"("retry_attempts":1)",
                    "accumulated retries propagated into returned error context");
  }

  // Pre-expired timeout completes with unambiguous_timeout without issuing RPCs
  {
    sink->clear();
    gw.log->clear();
    couchbase::watch_query_indexes_options watch_opts{};
    watch_opts.timeout(0ms);
    auto err = cluster.query_indexes().watch_indexes("travel", { "idx_a" }, watch_opts).get();
    assert_true(err.ec() == errc::common::unambiguous_timeout,
                "pre-expired watch_indexes returns unambiguous_timeout");
    assert_true(gw.log->snapshot().empty(), "pre-expired watch_indexes issues zero RPCs");
  }

  cluster.close().get();
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(kv_unary_emits_grpc_client_span_and_propagates_child_traceparent) },
      { CASE(query_stream_emits_grpc_client_span_and_propagates_traceparent) },
      { CASE(retried_operation_emits_distinct_grpc_span_per_attempt) },
      { CASE(create_index_unquoted_fallback_emits_grpc_span_per_attempt) },
      { CASE(pre_dispatch_refusals_emit_no_grpc_client_span) },
      { CASE(threshold_and_noop_tracers_emit_no_grpc_client_span) },
      { CASE(empty_traceparent_suppresses_tracestate_metadata) },
      { CASE(watch_indexes_uses_wait_for_index_online_and_emits_nested_spans) },
#ifdef COUCHBASE_CXX_CLIENT_BUILD_OPENTELEMETRY
      { CASE(otel_request_tracer_propagates_w3c_traceparent_over_grpc) },
#endif
    },
  };
}
} // namespace couchbase::test
