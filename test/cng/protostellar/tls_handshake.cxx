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

// TLS handshakes of couchbase2 channels against a server that offers a single TLS version
// (CXXCBC-1389). The server is a TLS relay in front of a plaintext gRPC server: the options that
// limit the version of a gRPC server do not exist in every supported gRPC.

#include "callback_queue_keepalive.hxx"
#include "ephemeral_tls.hxx"
#include "framework/test_registry.hxx"
#include "utils/tls_relay.hxx"

#include "core/cluster_credentials.hxx"
#include "core/cluster_options.hxx"
#include "core/protostellar/credentials.hxx"
#include "core/protostellar/tls_version.hxx"
#include "core/tls_verify_mode.hxx"

#include <couchbase/kv/v1/kv.grpc.pb.h>

#include "include_ssl/ssl.h"

#include <asio/buffer.hpp>
#include <asio/ssl/context.hpp>
#include <grpcpp/channel.h>
#include <grpcpp/client_context.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server_builder.h>
#if __has_include(<grpcpp/version_info.h>)
#include <grpcpp/version_info.h>
#endif

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <random>
#include <string>
#include <system_error>
#include <utility>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;
using ::couchbase::core::cluster_credentials;
using ::couchbase::core::cluster_options;
using ::couchbase::core::tls_verify_mode;
using utils::tls_relay;

// TlsCredentialsOptions::set_min_tls_version() exists in gRPC 1.61.0 and later.
#if defined(GRPC_CPP_VERSION_MAJOR) &&                                                             \
  (GRPC_CPP_VERSION_MAJOR > 1 || (GRPC_CPP_VERSION_MAJOR == 1 && GRPC_CPP_VERSION_MINOR >= 61))
constexpr bool grpc_can_refuse_tls_v1_2 = true;
#else
constexpr bool grpc_can_refuse_tls_v1_2 = false;
#endif

auto
select_http2(SSL* /* ssl */,
             const unsigned char** out,
             unsigned char* out_length,
             const unsigned char* offered,
             unsigned int offered_length,
             void* /* arg */) -> int
{
  static constexpr unsigned char http2[] = { 2, 'h', '2' };
  unsigned char* selected = nullptr;
  if (SSL_select_next_proto(&selected, out_length, http2, sizeof(http2), offered, offered_length) !=
      OPENSSL_NPN_NEGOTIATED) {
    return SSL_TLSEXT_ERR_ALERT_FATAL;
  }
  *out = selected;
  return SSL_TLSEXT_ERR_OK;
}

// A gRPC server behind a relay that offers a single TLS version, such as TLS1_2_VERSION.
class tls_server : private pins_callback_queue
{
public:
  explicit tls_server(std::uint16_t version,
                      const std::function<void(asio::ssl::context&)>& configure = {})
  {
    int port{ 0 };
    grpc::ServerBuilder builder;
    builder.RegisterService(&service_);
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    server_ = builder.BuildAndStart();
    assert_true(server_ != nullptr && port > 0, "the gRPC server started");
    relay_ = std::make_unique<tls_relay>(
      static_cast<std::uint16_t>(port), [version, &configure](asio::ssl::context& ssl) {
        assert_true(SSL_CTX_set_min_proto_version(ssl.native_handle(), version) == 1 &&
                      SSL_CTX_set_max_proto_version(ssl.native_handle(), version) == 1,
                    "the server offers a single TLS version");
        // gRPC refuses a peer that does not negotiate HTTP/2.
        SSL_CTX_set_alpn_select_cb(ssl.native_handle(), select_http2, nullptr);
        if (configure) {
          configure(ssl);
        }
      });
  }

  tls_server(const tls_server&) = delete;
  tls_server(tls_server&&) = delete;
  auto operator=(const tls_server&) -> tls_server& = delete;
  auto operator=(tls_server&&) -> tls_server& = delete;

  ~tls_server()
  {
    relay_.reset();
    server_->Shutdown(std::chrono::system_clock::now());
    server_->Wait();
  }

  // Whether the first connection attempt of a couchbase2 channel succeeds. A channel that connects
  // also has to complete a call: with verification on, gRPC checks the hostname for every call.
  [[nodiscard]] auto accepts(const cluster_options& options,
                             const cluster_credentials& credentials = {}) const -> bool
  {
    const auto channel = ::couchbase::core::protostellar::make_channel(
      "127.0.0.1:" + std::to_string(relay_->port()), options, credentials);
    const auto deadline = std::chrono::system_clock::now() + scaled_budget(5s);
    auto state = channel->GetState(true);
    while (state != GRPC_CHANNEL_READY && state != GRPC_CHANNEL_TRANSIENT_FAILURE) {
      assert_true(state != GRPC_CHANNEL_SHUTDOWN, "the channel can connect");
      assert_true(channel->WaitForStateChange(state, deadline), "the connection attempt ends");
      state = channel->GetState(false);
    }
    if (state != GRPC_CHANNEL_READY) {
      return false;
    }
    grpc::ClientContext call;
    call.set_deadline(deadline);
    ::couchbase::kv::v1::GetResponse response;
    const auto status = ::couchbase::kv::v1::KvService::NewStub(channel)->Get(&call, {}, &response);
    assert_true(status.ok(), "a call completes on the connection: " + status.error_message());
    return true;
  }

private:
  keepalive_service service_{};
  std::unique_ptr<grpc::Server> server_{};
  std::unique_ptr<tls_relay> relay_{};
};

auto
trusting_options(bool tls_disable_v1_2) -> cluster_options
{
  cluster_options options;
  options.enable_tls = true;
  options.tls_disable_v1_2 = tls_disable_v1_2;
  options.trust_certificate_value = std::string{ tls_relay::certificate };
  return options;
}

void
a_server_with_tls_v1_2_only_is_refused_when_the_version_is_disabled([[maybe_unused]] context& ctx)
{
  const tls_server server{ TLS1_2_VERSION };
  assert_true(server.accepts(trusting_options(false)), "TLS 1.2 is offered by default");
  assert_eq(server.accepts(trusting_options(true)),
            !grpc_can_refuse_tls_v1_2,
            "TLS 1.2 is refused where gRPC can refuse it");
  assert_eq(::couchbase::core::protostellar::can_disable_tls_v1_2(),
            grpc_can_refuse_tls_v1_2,
            "can_disable_tls_v1_2() matches the gRPC version");
}

void
an_unverified_connection_refuses_tls_v1_2_when_the_version_is_disabled(
  [[maybe_unused]] context& ctx)
{
  const tls_server server{ TLS1_2_VERSION };
  auto options = trusting_options(false);
  options.tls_verify = tls_verify_mode::none;
  assert_true(server.accepts(options), "TLS 1.2 is offered by default");
  options.tls_disable_v1_2 = true;
  assert_eq(server.accepts(options),
            !grpc_can_refuse_tls_v1_2,
            "TLS 1.2 is refused where gRPC can refuse it");
}

void
a_server_with_tls_v1_3_is_accepted_when_tls_v1_2_is_disabled([[maybe_unused]] context& ctx)
{
  const tls_server server{ TLS1_3_VERSION };
  auto options = trusting_options(true);
  assert_true(server.accepts(options), "the configured certificate is trusted");
  options.tls_verify = tls_verify_mode::none;
  assert_true(server.accepts(options), "TLS 1.3 connects without verification");
}

void
disabling_tls_v1_2_keeps_peer_verification([[maybe_unused]] context& ctx)
{
  const tls_server server{ TLS1_3_VERSION };
  const auto trusting = trusting_options(true);
  assert_true(server.accepts(trusting), "the server accepts a client that trusts it");

  auto untrusting = trusting;
  untrusting.trust_certificate_value.clear();
  assert_false(server.accepts(untrusting), "a certificate of an unknown CA is refused");

  const auto other = make_ephemeral_self_signed_tls("other.invalid");
  const tls_server other_host{ TLS1_3_VERSION, [&other](asio::ssl::context& ssl) {
                                ssl.use_certificate(asio::buffer(other.certificate_pem),
                                                    asio::ssl::context::pem);
                                ssl.use_private_key(asio::buffer(other.private_key_pem),
                                                    asio::ssl::context::pem);
                              } };
  auto options = trusting;
  options.trust_certificate_value = other.certificate_pem;
  assert_false(other_host.accepts(options), "a certificate for another host is refused");
  options.tls_verify = tls_verify_mode::none;
  assert_true(other_host.accepts(options), "the server accepts a client that does not verify it");
}

// Removes the directory on destruction, also when an assertion has failed.
struct temporary_directory {
  explicit temporary_directory(std::filesystem::path p)
    : path{ std::move(p) }
  {
    assert_true(std::filesystem::create_directory(path), "the directory is new");
  }
  temporary_directory(const temporary_directory&) = delete;
  temporary_directory(temporary_directory&&) = delete;
  auto operator=(const temporary_directory&) -> temporary_directory& = delete;
  auto operator=(temporary_directory&&) -> temporary_directory& = delete;
  ~temporary_directory()
  {
    std::error_code ignored;
    std::filesystem::remove_all(path, ignored);
  }

  [[nodiscard]] auto write(const std::string& name, const std::string& content) const -> std::string
  {
    const auto file = path / name;
    std::ofstream out{ file };
    out << content << std::flush;
    assert_true(out.good(), "the file is written");
    return file.string();
  }

  std::filesystem::path path;
};

void
disabling_tls_v1_2_keeps_the_client_certificate([[maybe_unused]] context& ctx)
{
  const auto identity = make_ephemeral_self_signed_tls();
  std::random_device entropy;
  const temporary_directory dir{ std::filesystem::temp_directory_path() /
                                 ("cng_tls_handshake-" + std::to_string(entropy())) };
  cluster_credentials credentials;
  credentials.certificate_path = dir.write("cert.pem", identity.certificate_pem);
  credentials.key_path = dir.write("key.pem", identity.private_key_pem);

  const tls_server server{ TLS1_3_VERSION, [&identity](asio::ssl::context& ssl) {
                            ssl.add_certificate_authority(asio::buffer(identity.certificate_pem));
                            ssl.set_verify_mode(asio::ssl::verify_peer |
                                                asio::ssl::verify_fail_if_no_peer_cert);
                          } };
  const auto options = trusting_options(true);
  assert_true(server.accepts(options, credentials), "the client certificate is presented");
  assert_false(server.accepts(options), "the server requires a client certificate");
}

void
invalid_certificates_are_refused_when_tls_v1_2_is_disabled([[maybe_unused]] context& ctx)
{
  if (!::couchbase::core::protostellar::can_disable_tls_v1_2()) {
    skip("this gRPC cannot require TLS 1.3, so the channel keeps SslCredentials");
  }
  const tls_server server{ TLS1_3_VERSION };
  const auto trusting = trusting_options(true);
  assert_true(server.accepts(trusting), "the server accepts valid certificates");

  auto malformed = trusting;
  malformed.trust_certificate_value = "not a certificate";
  assert_false(server.accepts(malformed), "malformed roots are refused");

  std::random_device entropy;
  const temporary_directory dir{ std::filesystem::temp_directory_path() /
                                 ("cng_tls_handshake-" + std::to_string(entropy())) };
  cluster_credentials mismatched;
  mismatched.certificate_path =
    dir.write("cert.pem", make_ephemeral_self_signed_tls().certificate_pem);
  mismatched.key_path = dir.write("key.pem", make_ephemeral_self_signed_tls().private_key_pem);
  assert_false(server.accepts(trusting, mismatched), "a key of another certificate is refused");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_server_with_tls_v1_2_only_is_refused_when_the_version_is_disabled),
        {},
        timeout::integration },
      { CASE(an_unverified_connection_refuses_tls_v1_2_when_the_version_is_disabled),
        {},
        timeout::integration },
      { CASE(a_server_with_tls_v1_3_is_accepted_when_tls_v1_2_is_disabled),
        {},
        timeout::integration },
      { CASE(disabling_tls_v1_2_keeps_peer_verification), {}, timeout::integration },
      { CASE(disabling_tls_v1_2_keeps_the_client_certificate), {}, timeout::integration },
      { CASE(invalid_certificates_are_refused_when_tls_v1_2_is_disabled),
        {},
        timeout::integration },
    },
  };
}

} // namespace couchbase::test
