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

// Regression tests for query_index_manager::watch_indexes() across cluster::close() over
// couchbase2:// (CXXCBC-1343, updated for WaitForIndexOnline under CXXCBC-1251).

#include "callback_queue_keepalive.hxx"
#include "ephemeral_tls.hxx"
#include "framework/test_registry.hxx"
#include "utils/watch_close_test_helpers.hxx"

#include "core/cluster.hxx"
#include "core/impl/watch_query_indexes.hxx"
#include "core/origin.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/admin/query/v1/query.grpc.pb.h>
#include <couchbase/cluster.hxx>
#include <couchbase/cluster_options.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/retry_strategy.hxx>

#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;
namespace query_admin_v1 = ::couchbase::admin::query::v1;
using utils::assert_post_close_watches_fail_closed;
using utils::drainable_core_cluster;
using utils::one_shot_signal;
using utils::run_posted_handlers;
using utils::watch_probe;
using utils::watch_spec;
using utils::watch_spy_tracer;

class fake_query_admin_service final : public query_admin_v1::QueryAdminService::Service
{
public:
  using wait_handler = std::function<grpc::Status(grpc::ServerContext*,
                                                  const query_admin_v1::WaitForIndexOnlineRequest*,
                                                  query_admin_v1::WaitForIndexOnlineResponse*)>;

  explicit fake_query_admin_service(wait_handler handler)
    : handler_{ std::move(handler) }
  {
  }

  auto WaitForIndexOnline(grpc::ServerContext* context,
                          const query_admin_v1::WaitForIndexOnlineRequest* request,
                          query_admin_v1::WaitForIndexOnlineResponse* response)
    -> grpc::Status override
  {
    ++calls;
    return handler_(context, request, response);
  }

  std::atomic<int> calls{ 0 };

private:
  wait_handler handler_;
};

// Owns an in-process gRPC QueryAdminService server (plaintext or ephemeral TLS).
class local_query_admin_server : private pins_callback_queue
{
public:
  local_query_admin_server(fake_query_admin_service::wait_handler handler, bool use_tls)
    : service_{ std::move(handler) }
  {
    grpc::ServerBuilder builder;
    builder.RegisterService(&service_);
    if (use_tls) {
      const auto tls = make_ephemeral_self_signed_tls();
      grpc::SslServerCredentialsOptions ssl_opts;
      ssl_opts.pem_key_cert_pairs.push_back({ tls.private_key_pem, tls.certificate_pem });
      builder.AddListeningPort("127.0.0.1:0", grpc::SslServerCredentials(ssl_opts), &port_);
    } else {
      builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port_);
    }
    server_ = builder.BuildAndStart();
    assert_true(server_ != nullptr && port_ > 0, "local query admin gRPC server started");
  }

  local_query_admin_server(const local_query_admin_server&) = delete;
  local_query_admin_server(local_query_admin_server&&) = delete;
  auto operator=(const local_query_admin_server&) -> local_query_admin_server& = delete;
  auto operator=(local_query_admin_server&&) -> local_query_admin_server& = delete;

  ~local_query_admin_server()
  {
    shutdown();
  }

  [[nodiscard]] auto port() const -> int
  {
    return port_;
  }

  [[nodiscard]] auto calls() const -> int
  {
    return service_.calls.load();
  }

  void shutdown()
  {
    if (server_ != nullptr) {
      server_->Shutdown(std::chrono::system_clock::now());
      server_->Wait();
      server_.reset();
    }
  }

private:
  fake_query_admin_service service_;
  int port_{ 0 };
  std::unique_ptr<grpc::Server> server_{};
};

class signaling_retry_strategy final : public couchbase::retry_strategy
{
public:
  signaling_retry_strategy(std::shared_ptr<one_shot_signal> retry_scheduled,
                           std::chrono::milliseconds delay)
    : retry_scheduled_{ std::move(retry_scheduled) }
    , delay_{ delay }
  {
  }

  auto retry_after(const couchbase::retry_request& /* request */,
                   couchbase::retry_reason /* reason */) -> couchbase::retry_action override
  {
    retry_scheduled_->signal();
    return couchbase::retry_action{ delay_ };
  }

  [[nodiscard]] auto to_string() const -> std::string override
  {
    return "signaling_retry_strategy";
  }

private:
  std::shared_ptr<one_shot_signal> retry_scheduled_;
  std::chrono::milliseconds delay_;
};

auto
connect_public_tls_cluster(int port,
                           std::shared_ptr<watch_spy_tracer> tracer = nullptr,
                           std::shared_ptr<couchbase::retry_strategy> retry_strategy = nullptr)
  -> couchbase::cluster
{
  couchbase::cluster_options options{ "Administrator", "password" };
  options.security().tls_verify(couchbase::tls_verify_mode::none);
  options.transactions().cleanup_config().cleanup_lost_attempts(false);
  options.transactions().cleanup_config().cleanup_client_attempts(false);
  if (tracer != nullptr) {
    options.tracing().tracer(std::move(tracer));
  }
  if (retry_strategy != nullptr) {
    options.default_retry_strategy(std::move(retry_strategy));
  }
  auto [err, cluster] =
    couchbase::cluster::connect("couchbase2://127.0.0.1:" + std::to_string(port), options).get();
  assert_false(static_cast<bool>(err.ec()),
               "connect(couchbase2://) succeeds: " + err.ec().message());
  return cluster;
}

auto
make_core_origin(int port,
                 std::shared_ptr<watch_spy_tracer> tracer,
                 std::shared_ptr<couchbase::retry_strategy> retry_strategy = nullptr)
  -> couchbase::core::origin
{
  auto parsed = ::couchbase::core::utils::parse_connection_string("couchbase2://127.0.0.1:" +
                                                                  std::to_string(port));
  ::couchbase::core::origin origin{ ::couchbase::core::cluster_credentials{}, parsed };
  origin.options().enable_tls = false;
  origin.options().enable_metrics = false;
  origin.options().enable_orphan_reporting = false;
  origin.options().enable_app_telemetry = false;
  origin.options().tracer = std::move(tracer);
  if (retry_strategy != nullptr) {
    origin.options().default_retry_strategy_ = std::move(retry_strategy);
  }
  return origin;
}

void
verify_core_in_flight_close(const watch_spec& spec)
{
  one_shot_signal rpc_entered;
  local_query_admin_server server(
    [&rpc_entered](grpc::ServerContext* srv_ctx,
                   const query_admin_v1::WaitForIndexOnlineRequest*,
                   query_admin_v1::WaitForIndexOnlineResponse*) {
      rpc_entered.signal();
      const auto give_up = std::chrono::steady_clock::now() + scaled_budget(5s);
      while (!srv_ctx->IsCancelled() && std::chrono::steady_clock::now() < give_up) {
        std::this_thread::sleep_for(5ms);
      }
      return grpc::Status::CANCELLED;
    },
    false);

  auto tracer = std::make_shared<watch_spy_tracer>();
  drainable_core_cluster session;
  session.open(make_core_origin(server.port(), tracer), spec.label);

  watch_probe probe;
  couchbase::core::impl::watch_query_indexes(session.core(),
                                             "default",
                                             {},
                                             {},
                                             spec.index_names,
                                             couchbase::watch_query_indexes_options{}
                                               .watch_primary(spec.watch_primary)
                                               .timeout(scaled_budget(60s))
                                               .build(),
                                             probe.make_handler());

  assert_true(rpc_entered.wait_for(scaled_budget(5s)),
              spec.label + ": WaitForIndexOnline RPC reached gRPC server");

  const bool drained = session.close_and_drain(scaled_budget(5s), spec.label);
  server.shutdown();

  assert_true(drained, spec.label + ": io.run() drains promptly");
  probe.assert_closed(spec.label, *tracer);
  assert_eq(server.calls(), 1, spec.label + ": only one RPC issued");
}

void
named_watch_in_flight_at_close_is_cluster_closed([[maybe_unused]] context& ctx)
{
  verify_core_in_flight_close(watch_spec{ { "idx_a" }, false, "named in-flight" });
}

void
primary_only_watch_in_flight_at_close_drains_without_rearming([[maybe_unused]] context& ctx)
{
  verify_core_in_flight_close(watch_spec{ {}, true, "watch_primary in-flight" });
}

// Parks WaitForIndexOnline in execute_protostellar_http's retry-backoff timer (longer than the
// drain budget) via signaling_retry_strategy and verifies public cluster::close() cancels it.
void
watch_in_backoff_completes_on_public_cluster_close([[maybe_unused]] context& ctx)
{
  local_query_admin_server server(
    [](grpc::ServerContext*,
       const query_admin_v1::WaitForIndexOnlineRequest*,
       query_admin_v1::WaitForIndexOnlineResponse*) {
      return grpc::Status{ grpc::StatusCode::UNAVAILABLE, "transient unavailable" };
    },
    true);

  auto tracer = std::make_shared<watch_spy_tracer>();
  auto retry_scheduled = std::make_shared<one_shot_signal>();
  auto strategy = std::make_shared<signaling_retry_strategy>(retry_scheduled, scaled_budget(30s));
  auto cluster = connect_public_tls_cluster(server.port(), tracer, std::move(strategy));

  watch_probe probe;
  cluster.query_indexes().watch_indexes(
    "default",
    { "idx_a" },
    couchbase::watch_query_indexes_options{}.timeout(scaled_budget(60s)),
    probe.make_handler());

  assert_true(retry_scheduled->wait_for(scaled_budget(5s)),
              "WaitForIndexOnline processed UNAVAILABLE and requested retry backoff");
  run_posted_handlers(couchbase::extract_core_cluster(cluster).io_context());
  assert_true(probe.is_pending(), "watch is parked in retry backoff before close");

  cluster.close().get();

  probe.assert_closed("named retry backoff", *tracer);
  assert_eq(server.calls(), 1, "no second RPC after public cluster close");
}

void
watch_in_backoff_drains_core_io_context([[maybe_unused]] context& ctx)
{
  local_query_admin_server server(
    [](grpc::ServerContext*,
       const query_admin_v1::WaitForIndexOnlineRequest*,
       query_admin_v1::WaitForIndexOnlineResponse*) {
      return grpc::Status{ grpc::StatusCode::UNAVAILABLE, "transient unavailable" };
    },
    false);

  auto tracer = std::make_shared<watch_spy_tracer>();
  auto retry_scheduled = std::make_shared<one_shot_signal>();
  auto strategy = std::make_shared<signaling_retry_strategy>(retry_scheduled, scaled_budget(30s));
  drainable_core_cluster session;
  session.open(make_core_origin(server.port(), tracer, std::move(strategy)), "backoff drain");

  watch_probe probe;
  couchbase::core::impl::watch_query_indexes(session.core(),
                                             "default",
                                             {},
                                             {},
                                             {},
                                             couchbase::watch_query_indexes_options{}
                                               .watch_primary(true)
                                               .timeout(scaled_budget(60s))
                                               .build(),
                                             probe.make_handler());

  assert_true(retry_scheduled->wait_for(scaled_budget(5s)),
              "watch_primary WaitForIndexOnline processed UNAVAILABLE and requested retry backoff");
  run_posted_handlers(session.io());
  assert_true(probe.is_pending(), "watch_primary is parked in retry backoff before close");

  const bool drained = session.close_and_drain(scaled_budget(5s), "watch_primary backoff");

  assert_true(drained, "io.run() drains promptly without waiting for 30s retry backoff timer");
  probe.assert_closed("watch_primary backoff", *tracer);
  assert_eq(server.calls(), 1, "no second RPC after core close");
}

void
watch_after_close_completes_with_cluster_closed([[maybe_unused]] context& ctx)
{
  local_query_admin_server server(
    [](grpc::ServerContext*,
       const query_admin_v1::WaitForIndexOnlineRequest*,
       query_admin_v1::WaitForIndexOnlineResponse*) {
      return grpc::Status::OK;
    },
    true);
  auto cluster = connect_public_tls_cluster(server.port());
  cluster.close().get();

  assert_post_close_watches_fail_closed(cluster);
  assert_eq(server.calls(), 0, "no RPCs issued after close");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(named_watch_in_flight_at_close_is_cluster_closed), {}, timeout::slow },
      { CASE(primary_only_watch_in_flight_at_close_drains_without_rearming), {}, timeout::slow },
      { CASE(watch_in_backoff_completes_on_public_cluster_close), {}, timeout::slow },
      { CASE(watch_in_backoff_drains_core_io_context), {}, timeout::slow },
      { CASE(watch_after_close_completes_with_cluster_closed), {}, timeout::slow },
    },
  };
}
} // namespace couchbase::test
