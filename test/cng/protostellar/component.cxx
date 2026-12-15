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

// Tests for the Protostellar KV component (CXXCBC-891): a real KV op is encoded, dispatched
// over gRPC to an in-process server, and decoded into a core response delivered on the
// io_context, with the error context reflecting the gRPC status. Env-agnostic (in-process
// server, no external cluster). The connect-time wiring into cluster_impl is a separate change.

#include "framework/test_registry.hxx"

#include "callback_queue_keepalive.hxx"
#include "cng/fixtures/live_fixture.hxx"

#include "core/cluster.hxx"
#include "core/cluster_credentials.hxx"
#include "core/document_id.hxx"
#include "core/error_context/key_value.hxx"
#include "core/impl/error.hxx"
#include "core/origin.hxx"
#include "core/protostellar/component.hxx"
#include "core/protostellar/credentials.hxx"
#include "core/protostellar/kv_converter.hxx"
#include "core/utils/binary.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/error_codes.hxx>

#include <couchbase/admin/bucket/v1/bucket.grpc.pb.h>
#include <couchbase/kv/v1/kv.grpc.pb.h>

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>

#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server_builder.h>

// BoringSSL's vendored headers are passed via -I so they take precedence over system OpenSSL;
// suppress C-style cast and GNU extension warnings emitted by BoringSSL's own headers under
// -Werror.
#if defined(__clang__) || defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wold-style-cast"
#pragma GCC diagnostic ignored "-Wpedantic"
#endif
#if defined(__clang__)
#pragma clang diagnostic ignored "-Wgnu-anonymous-struct"
#pragma clang diagnostic ignored "-Wnested-anon-types"
#endif
#include <openssl/bio.h>
#include <openssl/ec.h>
#include <openssl/evp.h>
#include <openssl/obj_mac.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#if defined(__clang__) || defined(__GNUC__)
#pragma GCC diagnostic pop
#endif

#include <snappy.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>

namespace couchbase::test
{
namespace
{
namespace v1 = ::couchbase::kv::v1;
namespace ops = ::couchbase::core::operations;
namespace pk = ::couchbase::core::protostellar::kv;
namespace cu = ::couchbase::core::utils;
using ::couchbase::core::cluster_credentials;
using ::couchbase::core::document_id;
using ::couchbase::core::protostellar::component;
using ::couchbase::core::protostellar::component_config;
using namespace std::chrono_literals;

class test_kv_service final : public v1::KvService::Service
{
public:
  auto Get(grpc::ServerContext* context, const v1::GetRequest* request, v1::GetResponse* response)
    -> grpc::Status override
  {
    record_auth(context);
    last_project.clear();
    for (int i = 0; i < request->project_size(); ++i) {
      last_project.push_back(request->project(i));
    }
    last_get_compression.reset();
    if (request->has_compression()) {
      last_get_compression = request->compression();
    }
    if (request->key() == "missing") {
      return { grpc::StatusCode::NOT_FOUND, "no such document" };
    }
    if (request->key() == "compressed") {
      std::string compressed;
      static const std::string src{ "hello_snappy_decompressed_value" };
      snappy::Compress(src.data(), src.size(), &compressed);
      response->set_content_compressed(compressed);
      response->set_cas(0x2222ULL);
      return grpc::Status::OK;
    }
    response->set_content_uncompressed("value:" + request->key());
    response->set_cas(0x2222ULL);
    response->set_content_flags(0x06U);
    return grpc::Status::OK;
  }

  auto Upsert(grpc::ServerContext* context,
              const v1::UpsertRequest* request,
              v1::UpsertResponse* response) -> grpc::Status override
  {
    record_auth(context);
    if (request->key() == "fail") {
      return { grpc::StatusCode::UNAVAILABLE, "node unavailable" };
    }
    last_upsert_content_case = request->content_case();
    if (request->has_content_compressed()) {
      last_upsert_compressed_payload = request->content_compressed();
    } else if (request->has_content_uncompressed()) {
      last_upsert_uncompressed_payload = request->content_uncompressed();
    }
    response->set_cas(0x3333ULL);
    auto* token = response->mutable_mutation_token();
    token->set_bucket_name(request->bucket_name());
    token->set_vbucket_id(7U);
    token->set_vbucket_uuid(0x1111ULL);
    token->set_seq_no(99ULL);
    return grpc::Status::OK;
  }

  auto Insert(grpc::ServerContext* context,
              const v1::InsertRequest* request,
              v1::InsertResponse* response) -> grpc::Status override
  {
    record_auth(context);
    if (request->key() == "exists") {
      return { grpc::StatusCode::ALREADY_EXISTS, "document exists" };
    }
    response->set_cas(0x4444ULL);
    auto* token = response->mutable_mutation_token();
    token->set_bucket_name(request->bucket_name());
    token->set_vbucket_id(1U);
    token->set_vbucket_uuid(0x5555ULL);
    token->set_seq_no(101ULL);
    return grpc::Status::OK;
  }

  auto Replace(grpc::ServerContext* context,
               const v1::ReplaceRequest* request,
               v1::ReplaceResponse* response) -> grpc::Status override
  {
    record_auth(context);
    if (request->key() == "missing") {
      return { grpc::StatusCode::NOT_FOUND, "no such document" };
    }
    response->set_cas(0x5555ULL);
    auto* token = response->mutable_mutation_token();
    token->set_bucket_name(request->bucket_name());
    token->set_vbucket_id(2U);
    token->set_vbucket_uuid(0x6666ULL);
    token->set_seq_no(102ULL);
    return grpc::Status::OK;
  }

  auto Remove(grpc::ServerContext* context,
              const v1::RemoveRequest* request,
              v1::RemoveResponse* response) -> grpc::Status override
  {
    record_auth(context);
    if (request->key() == "missing") {
      return { grpc::StatusCode::NOT_FOUND, "no such document" };
    }
    response->set_cas(0x6666ULL);
    auto* token = response->mutable_mutation_token();
    token->set_bucket_name(request->bucket_name());
    token->set_vbucket_id(3U);
    token->set_vbucket_uuid(0x7777ULL);
    token->set_seq_no(103ULL);
    return grpc::Status::OK;
  }

  std::vector<std::string> last_project{};
  std::optional<v1::CompressionEnabled> last_get_compression{};
  v1::UpsertRequest::ContentCase last_upsert_content_case{ v1::UpsertRequest::CONTENT_NOT_SET };
  std::string last_upsert_compressed_payload{};
  std::string last_upsert_uncompressed_payload{};

  [[nodiscard]] auto last_auth_header() const -> std::string
  {
    const std::scoped_lock lock(auth_mutex_);
    return last_auth_header_;
  }

  // Test knobs. `reply_delay` makes every handler sleep before answering, so a client-side deadline
  // can fire while the call is genuinely in flight. `calls_received` counts the requests that
  // actually reached the server, which is how a case distinguishes "rejected before dispatch" from
  // "dispatched and then failed" -- the two are indistinguishable from the response alone.
  std::atomic<std::chrono::milliseconds> reply_delay{ std::chrono::milliseconds::zero() };
  std::atomic<int> calls_received{ 0 };

private:
  mutable std::mutex auth_mutex_{};
  std::string last_auth_header_{};

  void record_auth(grpc::ServerContext* context)
  {
    calls_received.fetch_add(1);
    const auto& meta = context->client_metadata();
    auto it = meta.find("authorization");
    {
      const std::scoped_lock lock(auth_mutex_);
      if (it != meta.end()) {
        last_auth_header_ = std::string(it->second.data(), it->second.length());
      } else {
        last_auth_header_.clear();
      }
    }
    if (const auto delay = reply_delay.load(); delay > std::chrono::milliseconds::zero()) {
      std::this_thread::sleep_for(delay);
    }
  }
};

class in_process_server : private pins_callback_queue
{
public:
  in_process_server()
  {
    grpc::ServerBuilder builder;
    builder.RegisterService(&service_);
    server_ = builder.BuildAndStart();
  }
  in_process_server(const in_process_server&) = delete;
  in_process_server(in_process_server&&) = delete;
  auto operator=(const in_process_server&) -> in_process_server& = delete;
  auto operator=(in_process_server&&) -> in_process_server& = delete;
  ~in_process_server()
  {
    server_->Shutdown(std::chrono::system_clock::now());
  }
  [[nodiscard]] auto channel() -> std::shared_ptr<grpc::Channel>
  {
    return server_->InProcessChannel(grpc::ChannelArguments{});
  }
  [[nodiscard]] auto service() -> test_kv_service&
  {
    return service_;
  }

private:
  test_kv_service service_;
  std::unique_ptr<grpc::Server> server_;
};

auto
make_id(std::string key) -> document_id
{
  return document_id{ "b", "s", "c", std::move(key) };
}

void
get_round_trips_on_the_io_thread([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms }, {} } };

  ops::get_request request;
  request.id = make_id("k1");

  ops::get_response outcome;
  std::thread::id handler_thread;
  comp.execute(std::move(request), [&](ops::get_response response) {
    outcome = std::move(response);
    handler_thread = std::this_thread::get_id();
    work.reset();
  });
  io.run();

  assert_false(static_cast<bool>(outcome.ctx.ec()), "get succeeded");
  assert_eq(cu::to_string(outcome.value), std::string{ "value:k1" }, "value round-trips");
  assert_eq(outcome.cas.value(), 0x2222ULL, "cas round-trips");
  assert_true(handler_thread == std::this_thread::get_id(), "handler ran on io thread");
}

void
get_maps_not_found_into_the_error_context([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms }, {} } };

  ops::get_request request;
  request.id = make_id("missing");

  ops::get_response outcome;
  comp.execute(std::move(request), [&](ops::get_response response) {
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_true(outcome.ctx.ec() == couchbase::errc::key_value::document_not_found,
              "NOT_FOUND surfaces as document_not_found");
}

void
upsert_returns_cas_and_mutation_token([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms }, {} } };

  ops::upsert_request request;
  request.id = make_id("k1");
  request.value = cu::to_binary("body");

  ops::upsert_response outcome;
  comp.execute(std::move(request), [&](ops::upsert_response response) {
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_false(static_cast<bool>(outcome.ctx.ec()), "upsert succeeded");
  assert_eq(outcome.cas.value(), 0x3333ULL, "cas round-trips");
  assert_eq(outcome.token.partition_id(), static_cast<std::uint16_t>(7), "token vbucket id");
  assert_eq(outcome.token.sequence_number(), static_cast<std::uint64_t>(99), "token seqno");
}

void
get_decompresses_compressed_content([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms } } };

  ops::get_request request;
  request.id = make_id("compressed");

  ops::get_response outcome;
  comp.execute(std::move(request), [&](ops::get_response response) {
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_false(static_cast<bool>(outcome.ctx.ec()), "get compressed succeeded");
  assert_eq(cu::to_string(outcome.value),
            std::string{ "hello_snappy_decompressed_value" },
            "value decompressed via snappy");
}

void
upsert_compresses_large_payload_when_enabled([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{
    io, component_config{ server.channel(), cluster_credentials{}, { 5000ms }, { true } }
  };

  const std::string large_body(1024, 'z');
  ops::upsert_request request;
  request.id = make_id("k1");
  request.value = cu::to_binary(large_body);

  ops::upsert_response outcome;
  comp.execute(std::move(request), [&](ops::upsert_response response) {
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_false(static_cast<bool>(outcome.ctx.ec()), "upsert large body succeeded");
  assert_true(server.service().last_upsert_content_case == v1::UpsertRequest::kContentCompressed,
              "large payload sent as content_compressed over gRPC");

  std::string decompressed;
  const bool ok = snappy::Uncompress(server.service().last_upsert_compressed_payload.data(),
                                     server.service().last_upsert_compressed_payload.size(),
                                     &decompressed);
  assert_true(ok, "server received valid snappy compressed payload");
  assert_eq(decompressed, large_body, "decompressed payload matches original 1024-byte input");
}

void
insert_returns_cas_and_mutation_token([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms } } };

  ops::insert_request request;
  request.id = make_id("k1");
  request.value = cu::to_binary("body");

  ops::insert_response outcome;
  comp.execute(std::move(request), [&](ops::insert_response response) {
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_false(static_cast<bool>(outcome.ctx.ec()), "insert succeeded");
  assert_eq(outcome.cas.value(), 0x4444ULL, "cas round-trips");
  assert_eq(outcome.token.partition_id(), static_cast<std::uint16_t>(1), "token vbucket id");
  assert_eq(outcome.token.sequence_number(), static_cast<std::uint64_t>(101), "token seqno");
}

void
insert_maps_already_exists_into_error_context([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms } } };

  ops::insert_request request;
  request.id = make_id("exists");
  request.value = cu::to_binary("body");

  ops::insert_response outcome;
  comp.execute(std::move(request), [&](ops::insert_response response) {
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_true(outcome.ctx.ec() == couchbase::errc::key_value::document_exists,
              "ALREADY_EXISTS surfaces as document_exists");
}

void
replace_returns_cas_and_mutation_token([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms } } };

  ops::replace_request request;
  request.id = make_id("k1");
  request.value = cu::to_binary("body");

  ops::replace_response outcome;
  comp.execute(std::move(request), [&](ops::replace_response response) {
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_false(static_cast<bool>(outcome.ctx.ec()), "replace succeeded");
  assert_eq(outcome.cas.value(), 0x5555ULL, "cas round-trips");
  assert_eq(outcome.token.partition_id(), static_cast<std::uint16_t>(2), "token vbucket id");
  assert_eq(outcome.token.sequence_number(), static_cast<std::uint64_t>(102), "token seqno");
}

void
replace_maps_not_found_into_error_context([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms } } };

  ops::replace_request request;
  request.id = make_id("missing");
  request.value = cu::to_binary("body");

  ops::replace_response outcome;
  comp.execute(std::move(request), [&](ops::replace_response response) {
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_true(outcome.ctx.ec() == couchbase::errc::key_value::document_not_found,
              "NOT_FOUND surfaces as document_not_found");
}

void
remove_returns_cas_and_mutation_token([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms } } };

  ops::remove_request request;
  request.id = make_id("k1");

  ops::remove_response outcome;
  comp.execute(std::move(request), [&](ops::remove_response response) {
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_false(static_cast<bool>(outcome.ctx.ec()), "remove succeeded");
  assert_eq(outcome.cas.value(), 0x6666ULL, "cas round-trips");
  assert_eq(outcome.token.partition_id(), static_cast<std::uint16_t>(3), "token vbucket id");
  assert_eq(outcome.token.sequence_number(), static_cast<std::uint64_t>(103), "token seqno");
}

void
remove_maps_not_found_into_error_context([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms } } };

  ops::remove_request request;
  request.id = make_id("missing");

  ops::remove_response outcome;
  comp.execute(std::move(request), [&](ops::remove_response response) {
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_true(outcome.ctx.ec() == couchbase::errc::key_value::document_not_found,
              "NOT_FOUND surfaces as document_not_found");
}

void
authorization_header_passed_to_grpc_context([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  cluster_credentials creds;
  creds.username = "Administrator";
  creds.password = "password";

  component comp{ io, component_config{ server.channel(), creds, { 5000ms } } };

  ops::get_request request;
  request.id = make_id("k1");

  ops::get_response outcome;
  comp.execute(std::move(request), [&](ops::get_response response) {
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_false(static_cast<bool>(outcome.ctx.ec()), "get succeeded");
  assert_false(server.service().last_auth_header().empty(), "authorization header received");
  assert_eq(server.service().last_auth_header(),
            "Basic QWRtaW5pc3RyYXRvcjpwYXNzd29yZA==",
            "auth header matches expected basic auth");
}

void
update_credentials_changes_authorization_header([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  cluster_credentials initial;
  initial.username = "wrong";
  initial.password = "wrong";

  component comp{ io, component_config{ server.channel(), initial, { 5000ms } } };

  auto run_get = [&]() {
    io.restart();
    auto work = asio::make_work_guard(io);
    ops::get_request request;
    request.id = make_id("k1");
    ops::get_response outcome;
    comp.execute(std::move(request), [&](ops::get_response response) {
      outcome = std::move(response);
      work.reset();
    });
    io.run();
    assert_false(static_cast<bool>(outcome.ctx.ec()), "get succeeded");
  };

  run_get();
  assert_eq(server.service().last_auth_header(),
            ::couchbase::core::protostellar::basic_auth_value("wrong", "wrong"),
            "initial basic auth header sent");

  cluster_credentials rotated;
  rotated.username = "Administrator";
  rotated.password = "password";
  comp.update_credentials(rotated);
  run_get();
  assert_eq(server.service().last_auth_header(),
            ::couchbase::core::protostellar::basic_auth_value("Administrator", "password"),
            "updated basic auth header sent");

  cluster_credentials jwt;
  jwt.jwt_token = "rotated-jwt";
  comp.update_credentials(jwt);
  run_get();
  assert_eq(server.service().last_auth_header(),
            std::string{ "Bearer rotated-jwt" },
            "updated bearer header sent");

  comp.update_credentials(cluster_credentials{});
  run_get();
  assert_true(server.service().last_auth_header().empty(), "empty credentials omit auth header");
}

struct ephemeral_tls_pair {
  std::string private_key_pem{};
  std::string certificate_pem{};
};

auto
make_ephemeral_self_signed_tls() -> ephemeral_tls_pair
{
  std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> key_ctx{
    EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr), &EVP_PKEY_CTX_free
  };
  assert_true(key_ctx != nullptr && EVP_PKEY_keygen_init(key_ctx.get()) == 1 &&
                EVP_PKEY_CTX_set_ec_paramgen_curve_nid(key_ctx.get(), NID_X9_62_prime256v1) == 1,
              "EC keygen context initialized");
  EVP_PKEY* raw_key = nullptr;
  assert_true(EVP_PKEY_keygen(key_ctx.get(), &raw_key) == 1 && raw_key != nullptr,
              "ephemeral EC key generated");
  std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key{ raw_key, &EVP_PKEY_free };

  std::unique_ptr<X509, decltype(&X509_free)> cert{ X509_new(), &X509_free };
  assert_true(cert != nullptr, "X509 allocated");
  ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), 1);
  X509_gmtime_adj(X509_getm_notBefore(cert.get()), 0);
  X509_gmtime_adj(X509_getm_notAfter(cert.get()), 3600);
  X509_set_pubkey(cert.get(), key.get());
  auto* name = X509_get_subject_name(cert.get());
  X509_NAME_add_entry_by_txt(
    name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>("127.0.0.1"), -1, -1, 0);
  X509_set_issuer_name(cert.get(), name);
  assert_true(X509_sign(cert.get(), key.get(), EVP_sha256()) > 0, "certificate signed");

  auto bio_to_string = [](BIO* bio) -> std::string {
    char* data = nullptr;
    const auto len = BIO_ctrl(bio, BIO_CTRL_INFO, 0, &data);
    assert_true(len > 0 && data != nullptr, "PEM serialized to memory BIO");
    return std::string(data, static_cast<std::size_t>(len));
  };

  std::unique_ptr<BIO, decltype(&BIO_free)> key_bio{ BIO_new(BIO_s_mem()), &BIO_free };
  assert_true(
    key_bio != nullptr &&
      PEM_write_bio_PrivateKey(key_bio.get(), key.get(), nullptr, nullptr, 0, nullptr, nullptr) > 0,
    "private key serialized");
  std::unique_ptr<BIO, decltype(&BIO_free)> cert_bio{ BIO_new(BIO_s_mem()), &BIO_free };
  assert_true(cert_bio != nullptr && PEM_write_bio_X509(cert_bio.get(), cert.get()) > 0,
              "certificate serialized");

  return { bio_to_string(key_bio.get()), bio_to_string(cert_bio.get()) };
}

void
cluster_update_credentials_propagates_to_couchbase2_calls([[maybe_unused]] context& ctx)
{
  pin_callback_queue();
  const auto tls = make_ephemeral_self_signed_tls();
  grpc::SslServerCredentialsOptions ssl_opts;
  ssl_opts.pem_key_cert_pairs.push_back({ tls.private_key_pem, tls.certificate_pem });

  test_kv_service service;
  int port = 0;
  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  builder.AddListeningPort("127.0.0.1:0", grpc::SslServerCredentials(ssl_opts), &port);
  auto server = builder.BuildAndStart();
  assert_true(server != nullptr && port > 0, "local TLS gRPC server started");

  const auto run_cluster_case = [&](const cluster_credentials& initial,
                                    const cluster_credentials& updated,
                                    const std::string& expected_initial,
                                    const std::string& expected_updated,
                                    const cluster_credentials& mismatched) {
    asio::io_context io;
    io_thread_guard runner{ io };
    ::couchbase::core::cluster core{ io };

    auto parsed = ::couchbase::core::utils::parse_connection_string(
      "couchbase2://127.0.0.1:" + std::to_string(port) + "?tls_verify=none");
    ::couchbase::core::origin origin{ initial, parsed };

    std::promise<std::error_code> opened;
    core.open(origin, [&opened](std::error_code ec) {
      opened.set_value(ec);
    });
    assert_false(static_cast<bool>(opened.get_future().get()), "couchbase2 cluster opened");

    auto run_get = [&]() {
      std::promise<ops::get_response> done;
      ops::get_request req;
      req.id = make_id("k1");
      core.execute(std::move(req), [&done](ops::get_response resp) {
        done.set_value(std::move(resp));
      });
      auto resp = done.get_future().get();
      assert_false(static_cast<bool>(resp.ctx.ec()), "get succeeded");
    };

    run_get();
    assert_eq(service.last_auth_header(), expected_initial, "initial cluster auth header observed");

    const auto mismatch_err = core.update_credentials(mismatched);
    assert_true(mismatch_err.ec == couchbase::errc::common::invalid_argument,
                "changing authenticator type is rejected");

    run_get();
    assert_eq(service.last_auth_header(),
              expected_initial,
              "rejected update leaves previous credentials active");

    const auto update_err = core.update_credentials(updated);
    assert_false(static_cast<bool>(update_err.ec), "update_credentials succeeded");

    run_get();
    assert_eq(service.last_auth_header(), expected_updated, "updated cluster auth header observed");

    std::promise<void> closed;
    core.close([&closed]() {
      closed.set_value();
    });
    closed.get_future().get();
  };

  cluster_credentials initial_pw;
  initial_pw.username = "wrong";
  initial_pw.password = "wrong";
  cluster_credentials updated_pw;
  updated_pw.username = "Administrator";
  updated_pw.password = "password";
  cluster_credentials initial_jwt;
  initial_jwt.jwt_token = "token-one";
  cluster_credentials updated_jwt;
  updated_jwt.jwt_token = "token-two";

  run_cluster_case(initial_pw,
                   updated_pw,
                   ::couchbase::core::protostellar::basic_auth_value("wrong", "wrong"),
                   ::couchbase::core::protostellar::basic_auth_value("Administrator", "password"),
                   initial_jwt);
  run_cluster_case(initial_jwt,
                   updated_jwt,
                   std::string{ "Bearer token-one" },
                   std::string{ "Bearer token-two" },
                   initial_pw);

  {
    const auto tmp_dir =
      std::filesystem::temp_directory_path() /
      ("cng_cert_update_" +
       std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    std::filesystem::create_directories(tmp_dir);
    struct dir_guard {
      std::filesystem::path dir;
      ~dir_guard()
      {
        std::error_code ignored;
        std::filesystem::remove_all(dir, ignored);
      }
    } cleanup{ tmp_dir };

    const auto key_path = tmp_dir / "client.key";
    const auto cert_path = tmp_dir / "client.crt";
    {
      std::ofstream(key_path, std::ios::binary) << tls.private_key_pem;
      std::ofstream(cert_path, std::ios::binary) << tls.certificate_pem;
    }

    cluster_credentials cert_creds;
    cert_creds.certificate_path = cert_path.string();
    cert_creds.key_path = key_path.string();

    asio::io_context io;
    io_thread_guard runner{ io };
    ::couchbase::core::cluster core{ io };

    auto parsed = ::couchbase::core::utils::parse_connection_string(
      "couchbase2://127.0.0.1:" + std::to_string(port) + "?tls_verify=none");
    ::couchbase::core::origin origin{ cert_creds, parsed };

    std::promise<std::error_code> opened;
    core.open(origin, [&opened](std::error_code ec) {
      opened.set_value(ec);
    });
    assert_false(static_cast<bool>(opened.get_future().get()), "cert couchbase2 cluster opened");

    const auto cert_update_err = core.update_credentials(cert_creds);
    assert_true(cert_update_err.ec == couchbase::errc::common::feature_not_available,
                "updating certificate credentials on couchbase2 returns feature_not_available");

    std::promise<void> closed;
    core.close([&closed]() {
      closed.set_value();
    });
    closed.get_future().get();
  }

  server->Shutdown(std::chrono::system_clock::now());
}

// The deadline actually fires. Nothing else in this file exercises the timeout the component
// resolves: every other case leaves request.timeout unset against a server that answers at once, so
// an execute() that ignored the value entirely would still pass them all.
//
// Two properties are asserted together because they are only observable on this path: that
// request.timeout wins over the component default (50ms against a 5000ms default and a server that
// takes 400ms -- if the default were used the call would succeed instead), and that a timed-out
// read reports unambiguous_timeout, since a get cannot have changed the document.
void
get_honours_the_request_timeout([[maybe_unused]] context& ctx)
{
  in_process_server server;
  server.service().reply_delay.store(400ms);
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms } } };

  ops::get_request request;
  request.id = make_id("k1");
  request.timeout = 50ms;

  std::optional<ops::get_response> outcome;
  int completions = 0;
  comp.execute(std::move(request), [&](ops::get_response response) {
    ++completions;
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_true(outcome.has_value(), "the handler runs");
  assert_eq(completions, 1, "the handler runs exactly once");
  assert_true(outcome->ctx.ec() == couchbase::errc::common::unambiguous_timeout,
              "a timed-out read is unambiguous: a get cannot have mutated the document");
}

// The mutating arm of the same mapping. Kept as a separate case because a single shared
// classification would satisfy the read-only assertion above by accident.
void
mutation_timeout_is_reported_as_ambiguous([[maybe_unused]] context& ctx)
{
  in_process_server server;
  server.service().reply_delay.store(400ms);
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms } } };

  ops::upsert_request request;
  request.id = make_id("k1");
  request.value = cu::to_binary("v");
  request.timeout = 50ms;

  std::optional<ops::upsert_response> outcome;
  comp.execute(std::move(request), [&](ops::upsert_response response) {
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_true(outcome.has_value(), "the handler runs");
  assert_true(outcome->ctx.ec() == couchbase::errc::common::ambiguous_timeout,
              "a timed-out mutation is ambiguous: the write may already have been applied");
}

// An already-exhausted budget must not be dispatched. dispatcher::unary only sets a deadline when
// the timeout is positive, so forwarding a non-positive one would produce a call with no deadline
// at all -- the opposite of what "no time left" should mean.
//
// calls_received is what makes this a real assertion rather than a restatement of the error code:
// it proves the request was rejected before reaching the wire, not dispatched and then failed.
void
an_exhausted_budget_is_rejected_before_dispatch([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms } } };

  ops::get_request request;
  request.id = make_id("k1");
  request.timeout = 0ms;

  std::optional<ops::get_response> outcome;
  std::thread::id handler_thread;
  int completions = 0;
  comp.execute(std::move(request), [&](ops::get_response response) {
    ++completions;
    outcome = std::move(response);
    handler_thread = std::this_thread::get_id();
    work.reset();
  });
  io.run();

  assert_true(outcome.has_value(), "the handler runs");
  assert_eq(completions, 1, "the handler runs exactly once");
  assert_true(outcome->ctx.ec() == couchbase::errc::common::unambiguous_timeout,
              "an operation that was never sent definitively did not happen");
  assert_eq(server.service().calls_received.load(), 0, "nothing reached the server");
  assert_true(handler_thread == std::this_thread::get_id(),
              "the rejection is delivered on the io thread like every other completion");
}

// A non-positive default is rejected on the same path, which is the case that does not depend on
// the caller: request.timeout is unset here, so the component's own default is what resolves to
// zero.
void
an_exhausted_default_timeout_is_also_rejected([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 0ms } } };

  ops::remove_request request;
  request.id = make_id("k1");

  std::optional<ops::remove_response> outcome;
  comp.execute(std::move(request), [&](ops::remove_response response) {
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_true(outcome.has_value(), "the handler runs");
  assert_true(outcome->ctx.ec() == couchbase::errc::common::unambiguous_timeout,
              "a non-positive default is rejected exactly like a non-positive request timeout");
  assert_eq(server.service().calls_received.load(), 0, "nothing reached the server");
}

// increment_request::initial_value is uint64 while the proto's `initial` field is int64, so a seed
// above INT64_MAX has no representation on the wire and would arrive as a negative number -- the
// gateway would be asked to seed a counter with it. It is refused before anything is encoded.
//
// calls_received is the assertion that distinguishes the two stories: "refused locally" and "sent
// and then rejected by the gateway" would both surface as invalid_argument, and only the counter
// separates them.
void
a_counter_seed_above_int64_max_is_rejected_before_dispatch([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms } } };

  ops::increment_request request;
  request.id = make_id("k1");
  request.initial_value =
    static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()) + 1ULL;

  std::optional<ops::increment_response> outcome;
  int completions = 0;
  comp.execute(std::move(request), [&](ops::increment_response response) {
    ++completions;
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_true(outcome.has_value(), "the handler runs");
  assert_eq(completions, 1, "the handler runs exactly once");
  assert_true(
    outcome->ctx.ec() == couchbase::errc::common::invalid_argument,
    "a counter seed that cannot be represented is an invalid argument, not a wrapped one");
  assert_eq(server.service().calls_received.load(), 0, "nothing reached the server");
}

// Cancelling an in-flight call still completes the handler, exactly once. A cancellation that
// dropped the completion would hang whatever is waiting on it, which is worse than the error.
void
cancellation_completes_the_handler_once([[maybe_unused]] context& ctx)
{
  in_process_server server;
  server.service().reply_delay.store(400ms);
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms } } };

  ops::get_request request;
  request.id = make_id("k1");

  std::optional<ops::get_response> outcome;
  int completions = 0;
  auto call = comp.execute(std::move(request), [&](ops::get_response response) {
    ++completions;
    outcome = std::move(response);
    work.reset();
  });
  call.cancel();
  io.run();

  assert_true(outcome.has_value(), "a cancelled call still completes its handler");
  assert_eq(completions, 1, "the handler runs exactly once");
  assert_true(outcome->ctx.ec() == couchbase::errc::common::request_canceled,
              "cancellation surfaces as request_canceled");
}

void
get_projected_encodes_projections_and_decodes_response([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{ io, component_config{ server.channel(), cluster_credentials{}, { 5000ms } } };

  ops::get_projected_request request;
  request.id = make_id("k1");
  request.projections = { "foo", "bar.baz" };

  ops::get_projected_response outcome;
  comp.execute(std::move(request), [&](ops::get_projected_response response) {
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_false(static_cast<bool>(outcome.ctx.ec()), "get_projected succeeded");
  assert_eq(cu::to_string(outcome.value), std::string{ "value:k1" }, "value round-trips");
  assert_eq(outcome.cas.value(), 0x2222ULL, "cas round-trips");
  assert_eq(server.service().last_project.size(), 2U, "projection size matches");
  assert_eq(server.service().last_project[0], "foo", "first projection path matches");
  assert_eq(server.service().last_project[1], "bar.baz", "second projection path matches");
}

// A projected read reaches the gateway's ordinary Get handler, which decides on compression from
// the request's own field. Both halves are asserted on one call: what left the client, and what it
// made of the compressed answer that opting in invites.
void
get_projected_negotiates_and_decodes_compression([[maybe_unused]] context& ctx)
{
  in_process_server server;
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{
    io, component_config{ server.channel(), cluster_credentials{}, { 5000ms }, { true } }
  };

  ops::get_projected_request request;
  request.id = make_id("compressed");
  request.projections = { "foo" };

  ops::get_projected_response outcome;
  comp.execute(std::move(request), [&](ops::get_projected_response response) {
    outcome = std::move(response);
    work.reset();
  });
  io.run();

  assert_true(server.service().last_get_compression.has_value(),
              "a projected read opts in to compression");
  assert_true(server.service().last_get_compression.value() == v1::COMPRESSION_ENABLED_OPTIONAL,
              "it opts in as OPTIONAL, never ALWAYS");
  assert_false(static_cast<bool>(outcome.ctx.ec()), "get_projected compressed succeeded");
  assert_eq(cu::to_string(outcome.value),
            std::string{ "hello_snappy_decompressed_value" },
            "projected value decompressed via snappy");
}

class test_bucket_admin_service final
  : public ::couchbase::admin::bucket::v1::BucketAdminService::Service
{
public:
  auto CreateBucket(grpc::ServerContext* /* context */,
                    const ::couchbase::admin::bucket::v1::CreateBucketRequest* request,
                    ::couchbase::admin::bucket::v1::CreateBucketResponse* /* response */)
    -> grpc::Status override
  {
    if (request->bucket_name() == "invalid-replicas") {
      return { grpc::StatusCode::INVALID_ARGUMENT,
               "ReplicaNumber must be an integer between 0 and 3" };
    }
    return grpc::Status::OK;
  }

  auto DeleteBucket(grpc::ServerContext* /* context */,
                    const ::couchbase::admin::bucket::v1::DeleteBucketRequest* request,
                    ::couchbase::admin::bucket::v1::DeleteBucketResponse* /* response */)
    -> grpc::Status override
  {
    if (request->bucket_name() == "missing") {
      return { grpc::StatusCode::NOT_FOUND, "bucket not found on gateway" };
    }
    return grpc::Status::OK;
  }
};

void
management_errors_populate_http_body_and_public_error_context([[maybe_unused]] context& ctx)
{
  pin_callback_queue();
  test_bucket_admin_service admin_service;
  grpc::ServerBuilder builder;
  builder.RegisterService(&admin_service);
  auto server = builder.BuildAndStart();

  asio::io_context io;
  component comp{ io,
                  component_config{ server->InProcessChannel(grpc::ChannelArguments{}),
                                    cluster_credentials{},
                                    { 5000ms } } };

  {
    io.restart();
    auto work = asio::make_work_guard(io);
    ops::management::bucket_create_request request;
    request.bucket.name = "invalid-replicas";
    request.bucket.ram_quota_mb = 128;

    ops::management::bucket_create_response outcome;
    comp.execute(request, [&](ops::management::bucket_create_response response) {
      outcome = std::move(response);
      work.reset();
    });
    io.run();

    assert_true(outcome.ctx.ec == couchbase::errc::common::invalid_argument,
                "INVALID_ARGUMENT maps to invalid_argument");
    assert_eq(outcome.ctx.http_body,
              std::string{ "ReplicaNumber must be an integer between 0 and 3" },
              "gateway message populates error_context::http::http_body");
    assert_eq(outcome.error_message,
              outcome.ctx.http_body,
              "bucket_create_response::error_message matches http_body");
    const auto public_err = ::couchbase::core::impl::make_error(outcome.ctx);
    assert_true(public_err.ctx().to_json().find("ReplicaNumber") != std::string::npos,
                "public error context JSON includes gateway message");
  }

  {
    io.restart();
    auto work = asio::make_work_guard(io);
    ops::management::bucket_create_request request;
    request.bucket.name = "valid-bucket";
    request.bucket.ram_quota_mb = 128;

    ops::management::bucket_create_response outcome;
    comp.execute(request, [&](ops::management::bucket_create_response response) {
      outcome = std::move(response);
      work.reset();
    });
    io.run();

    assert_false(static_cast<bool>(outcome.ctx.ec), "valid create_bucket succeeded");
    assert_true(outcome.ctx.http_body.empty(), "successful RPC leaves http_body empty");
  }

  {
    io.restart();
    auto work = asio::make_work_guard(io);
    ops::management::bucket_drop_request request;
    request.name = "missing";

    ops::management::bucket_drop_response outcome;
    comp.execute(request, [&](ops::management::bucket_drop_response response) {
      outcome = std::move(response);
      work.reset();
    });
    io.run();

    assert_true(static_cast<bool>(outcome.ctx.ec), "drop missing bucket fails");
    assert_eq(outcome.ctx.http_body,
              std::string{ "bucket not found on gateway" },
              "non-create management RPC populates http_body on failure");
  }

  server->Shutdown(std::chrono::system_clock::now());
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(get_round_trips_on_the_io_thread), {}, timeout::network },
      { CASE(get_projected_negotiates_and_decodes_compression), {}, timeout::network },
      { CASE(get_projected_encodes_projections_and_decodes_response), {}, timeout::network },
      { CASE(get_maps_not_found_into_the_error_context), {}, timeout::network },
      { CASE(get_decompresses_compressed_content), {}, timeout::network },
      { CASE(upsert_compresses_large_payload_when_enabled), {}, timeout::network },
      { CASE(upsert_returns_cas_and_mutation_token), {}, timeout::network },
      { CASE(insert_returns_cas_and_mutation_token), {}, timeout::network },
      { CASE(insert_maps_already_exists_into_error_context), {}, timeout::network },
      { CASE(replace_returns_cas_and_mutation_token), {}, timeout::network },
      { CASE(replace_maps_not_found_into_error_context), {}, timeout::network },
      { CASE(remove_returns_cas_and_mutation_token), {}, timeout::network },
      { CASE(remove_maps_not_found_into_error_context), {}, timeout::network },
      { CASE(get_honours_the_request_timeout), {}, timeout::network },
      { CASE(mutation_timeout_is_reported_as_ambiguous), {}, timeout::network },
      { CASE(a_counter_seed_above_int64_max_is_rejected_before_dispatch), {}, timeout::network },
      { CASE(an_exhausted_budget_is_rejected_before_dispatch), {}, timeout::network },
      { CASE(an_exhausted_default_timeout_is_also_rejected), {}, timeout::network },
      { CASE(cancellation_completes_the_handler_once), {}, timeout::network },
      { CASE(authorization_header_passed_to_grpc_context), {}, timeout::network },
      { CASE(update_credentials_changes_authorization_header), {}, timeout::network },
      { CASE(cluster_update_credentials_propagates_to_couchbase2_calls), {}, timeout::network },
      { CASE(management_errors_populate_http_body_and_public_error_context), {}, timeout::network },
    },
  };
}

} // namespace couchbase::test
