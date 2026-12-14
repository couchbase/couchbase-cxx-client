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

// wait_until_ready() over couchbase2 (CXXCBC-1089, CXXCBC-1244). Readiness is assessed with
// unauthenticated grpc.health.v1.Health/Check unary RPCs per SDK-RFC 77.

#include "callback_queue_keepalive.hxx"
#include "cng/fixtures/live_fixture.hxx"
#include "core/cluster.hxx"
#include "core/impl/wait_until_ready.hxx"
#include "core/protostellar/component.hxx"
#include "framework/test_registry.hxx"

#include <couchbase/cluster.hxx>

#include <grpc/health/v1/health.grpc.pb.h>

#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server_builder.h>
#include <tao/json/from_string.hpp>

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

namespace couchbase
{
auto
extract_core_cluster(const couchbase::cluster& cluster) -> const core::cluster&;
} // namespace couchbase

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

class fake_health_service final : public ::grpc::health::v1::Health::Service
{
public:
  using check_handler = std::function<grpc::Status(grpc::ServerContext*,
                                                   const ::grpc::health::v1::HealthCheckRequest*,
                                                   ::grpc::health::v1::HealthCheckResponse*)>;

  explicit fake_health_service(check_handler handler)
    : handler_{ std::move(handler) }
  {
  }

  auto Check(grpc::ServerContext* context,
             const ::grpc::health::v1::HealthCheckRequest* request,
             ::grpc::health::v1::HealthCheckResponse* response) -> grpc::Status override
  {
    ++calls;
    {
      const std::scoped_lock lock(mutex_);
      received_services.push_back(request->service());
      const auto& md = context->client_metadata();
      saw_authorization = saw_authorization || (md.find("authorization") != md.end());
    }
    return handler_(context, request, response);
  }

  std::atomic<int> calls{ 0 };
  std::mutex mutex_{};
  std::vector<std::string> received_services{};
  bool saw_authorization{ false };

private:
  check_handler handler_;
};

struct local_health_env {
  fake_health_service service;
  int port{ 0 };
  std::unique_ptr<grpc::Server> server{};
  asio::io_context io{};
  io_thread_guard runner{ io };
  ::couchbase::core::cluster core{ io };

  explicit local_health_env(fake_health_service::check_handler handler)
    : service{ std::move(handler) }
  {
    pin_callback_queue();
    grpc::ServerBuilder builder;
    builder.RegisterService(&service);
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    server = builder.BuildAndStart();

    auto parsed = ::couchbase::core::utils::parse_connection_string("couchbase2://127.0.0.1:" +
                                                                    std::to_string(port));
    ::couchbase::core::origin cluster_origin{ ::couchbase::core::cluster_credentials{}, parsed };
    cluster_origin.options().enable_tls = false;

    std::promise<std::error_code> opened;
    core.open(cluster_origin, [&opened](std::error_code ec) {
      opened.set_value(ec);
    });
    assert_false(static_cast<bool>(opened.get_future().get()), "open(couchbase2://) succeeds");
  }

  auto wait(std::optional<std::string> bucket_name,
            std::chrono::milliseconds timeout,
            couchbase::cluster_state desired_state = couchbase::cluster_state::online,
            std::set<::couchbase::core::service_type> services = {}) -> couchbase::error
  {
    auto done = std::make_shared<std::promise<couchbase::error>>();
    auto future = done->get_future();
    ::couchbase::core::impl::wait_until_ready(core,
                                              std::move(bucket_name),
                                              timeout,
                                              desired_state,
                                              std::move(services),
                                              [done](couchbase::error err) {
                                                done->set_value(std::move(err));
                                              });
    return future.get();
  }

  void close()
  {
    if (closed_) {
      return;
    }
    closed_ = true;
    std::promise<void> closed;
    core.close([&closed]() {
      closed.set_value();
    });
    closed.get_future().get();
    if (server) {
      server->Shutdown(std::chrono::system_clock::now());
    }
  }

  ~local_health_env()
  {
    close();
  }

private:
  bool closed_{ false };
};

auto
json_contains_reason(const tao::json::value& ctx_json, std::string_view expected) -> bool
{
  const auto* reasons = ctx_json.find("retry_reasons");
  if (reasons == nullptr || !reasons->is_array()) {
    return false;
  }
  for (const auto& entry : reasons->get_array()) {
    if (entry.is_string() && entry.get_string() == expected) {
      return true;
    }
  }
  return false;
}

auto
env_or(const char* name, const char* fallback) -> std::string
{
  return safe_getenv(name).value_or(fallback);
}

auto
connect_unreachable() -> couchbase::cluster
{
  couchbase::cluster_options options{ "Administrator", "password" };
  options.security().tls_verify(couchbase::tls_verify_mode::none);
  // Port 1 has no listener, and the couchbase2 open is lazy, so no gateway is needed.
  auto [connect_err, cluster] =
    couchbase::cluster::connect("couchbase2://127.0.0.1:1", options).get();
  assert_false(connect_err.ec().operator bool(), "connect(couchbase2://) succeeds (lazy)");
  return cluster;
}

// Regression: open_bucket over couchbase2 dialled the gateway with MCBP and failed only at
// bootstrap_timeout.
void
open_bucket_is_feature_not_available_over_couchbase2([[maybe_unused]] context& ctx)
{
  ::couchbase::core::cluster_credentials credentials;
  credentials.username = "Administrator";
  credentials.password = "password";
  ::couchbase::core::origin cluster_origin{
    credentials, ::couchbase::core::utils::parse_connection_string("couchbase2://127.0.0.1:1")
  };
  cluster_origin.options().tls_verify = ::couchbase::core::tls_verify_mode::none;

  asio::io_context io;
  io_thread_guard runner{ io };
  ::couchbase::core::cluster cluster{ io };

  std::promise<std::error_code> opened;
  cluster.open(cluster_origin, [&opened](std::error_code ec) {
    opened.set_value(ec);
  });
  assert_false(static_cast<bool>(opened.get_future().get()), "couchbase2 open succeeds (lazy)");

  // Shared: on a timeout the callback still fires after this frame has unwound.
  auto bucket_opened = std::make_shared<std::promise<std::error_code>>();
  cluster.open_bucket("default", [bucket_opened](std::error_code ec) {
    bucket_opened->set_value(ec);
  });
  auto bucket_future = bucket_opened->get_future();
  const bool completed = bucket_future.wait_for(5s) == std::future_status::ready;
  const auto bucket_ec = completed ? bucket_future.get() : std::error_code{};

  // Closed before asserting, so that a failed assertion does not destroy the cluster while a
  // bucket bootstrap is still running.
  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();

  assert_true(completed, "open_bucket over couchbase2 completes without a bootstrap");
  assert_true(bucket_ec == couchbase::errc::common::feature_not_available,
              "open_bucket over couchbase2 is feature_not_available: " + bucket_ec.message());
}

// A channel poll that blocked, or that reported TRANSIENT_FAILURE as an error, would overrun the
// deadline or return a different code.
void
wait_until_ready_times_out_on_unreachable_gateway([[maybe_unused]] context& ctx)
{
  auto cluster = connect_unreachable();

  auto started = std::chrono::steady_clock::now();
  auto cluster_err = cluster.wait_until_ready(1s).get();
  const auto cluster_elapsed = std::chrono::steady_clock::now() - started;

  started = std::chrono::steady_clock::now();
  auto bucket_err = cluster.bucket("default").wait_until_ready(1s).get();
  const auto bucket_elapsed = std::chrono::steady_clock::now() - started;

  cluster.close().get();

  assert_true(cluster_err.ec() == couchbase::errc::common::unambiguous_timeout,
              "cluster.wait_until_ready() on an unreachable gateway is unambiguous_timeout: " +
                cluster_err.ec().message());
  assert_true(cluster_elapsed < 5s, "the cluster wait honours the caller's deadline");
  const auto cluster_ctx = tao::json::from_string(cluster_err.ctx().to_json());
  assert_true(json_contains_reason(cluster_ctx, "service_not_available"),
              "cluster timeout records service_not_available retry reason: " +
                cluster_err.ctx().to_json());
  assert_true(bucket_err.ec() == couchbase::errc::common::unambiguous_timeout,
              "bucket.wait_until_ready() on an unreachable gateway is unambiguous_timeout: " +
                bucket_err.ec().message());
  assert_true(bucket_elapsed < 5s, "the bucket wait honours the caller's deadline");
  const auto bucket_ctx = tao::json::from_string(bucket_err.ctx().to_json());
  assert_true(json_contains_reason(bucket_ctx, "service_not_available"),
              "bucket timeout records service_not_available retry reason: " +
                bucket_err.ctx().to_json());
}

// A wait on a closed cluster completes with cluster_closed instead of pending on the stopped
// io_context.
void
wait_until_ready_after_close_is_cluster_closed([[maybe_unused]] context& ctx)
{
  auto cluster = connect_unreachable();
  cluster.close().get();

  auto cluster_wait = cluster.wait_until_ready(1s);
  auto bucket_wait = cluster.bucket("default").wait_until_ready(1s);
  const bool cluster_done = cluster_wait.wait_for(5s) == std::future_status::ready;
  const bool bucket_done = bucket_wait.wait_for(5s) == std::future_status::ready;

  assert_true(cluster_done, "cluster.wait_until_ready() on a closed cluster completes");
  assert_true(bucket_done, "bucket.wait_until_ready() on a closed cluster completes");
  const auto cluster_ec = cluster_wait.get().ec();
  const auto bucket_ec = bucket_wait.get().ec();
  assert_true(cluster_ec == couchbase::errc::network::cluster_closed,
              "cluster.wait_until_ready() on a closed cluster is cluster_closed: " +
                cluster_ec.message());
  assert_true(bucket_ec == couchbase::errc::network::cluster_closed,
              "bucket.wait_until_ready() on a closed cluster is cluster_closed: " +
                bucket_ec.message());
}

// Regression: close() stopped the io_context with a timer or posted continuation of the wait
// queued, so the wait did not complete.
void
wait_until_ready_pending_at_close_is_cluster_closed([[maybe_unused]] context& ctx)
{
  auto cluster = connect_unreachable();
  auto cluster_wait = cluster.wait_until_ready(30s);
  auto bucket_wait = cluster.bucket("default").wait_until_ready(30s);
  // run() posts the first poll; once a handler posted after it has run, both waits have polled
  // the channel and armed their retry timers.
  auto ran = std::make_shared<std::promise<void>>();
  asio::post(couchbase::extract_core_cluster(cluster).io_context(), [ran]() {
    ran->set_value();
  });
  assert_true(ran->get_future().wait_for(5s) == std::future_status::ready,
              "the io thread runs posted handlers");
  assert_true(cluster_wait.wait_for(0s) == std::future_status::timeout,
              "cluster.wait_until_ready() is pending before close");
  assert_true(bucket_wait.wait_for(0s) == std::future_status::timeout,
              "bucket.wait_until_ready() is pending before close");
  // gRPC applies the channel destruction in close() only after work already queued on the channel.
  // A resolver result already queued then builds the TLS subchannel while the process may be
  // exiting, after OpenSSL's atexit cleanup. For this literal address, TRANSIENT_FAILURE is reached
  // only after that result is processed, and the next resolution is at least 30s away.
  const auto& core = couchbase::extract_core_cluster(cluster);
  const auto settle_deadline = std::chrono::steady_clock::now() + 5s;
  while (!core.protostellar_channel_failed() &&
         std::chrono::steady_clock::now() < settle_deadline) {
    std::this_thread::sleep_for(10ms);
  }
  assert_true(core.protostellar_channel_failed(),
              "the channel to the unreachable gateway reaches TRANSIENT_FAILURE before close");
  assert_true(cluster_wait.wait_for(0s) == std::future_status::timeout &&
                bucket_wait.wait_for(0s) == std::future_status::timeout,
              "both waits are still pending at close");
  cluster.close().get();

  // Both are read before asserting, so that a failure reports each wait.
  const bool cluster_done = cluster_wait.wait_for(5s) == std::future_status::ready;
  const bool bucket_done = bucket_wait.wait_for(5s) == std::future_status::ready;
  assert_true(cluster_done && bucket_done,
              "both waits pending at close complete: cluster " + std::to_string(cluster_done) +
                ", bucket " + std::to_string(bucket_done));
  const auto cluster_ec = cluster_wait.get().ec();
  const auto bucket_ec = bucket_wait.get().ec();
  assert_true(cluster_ec == couchbase::errc::network::cluster_closed,
              "cluster.wait_until_ready() pending at close is cluster_closed: " +
                cluster_ec.message());
  assert_true(bucket_ec == couchbase::errc::network::cluster_closed,
              "bucket.wait_until_ready() pending at close is cluster_closed: " +
                bucket_ec.message());
}

void
wait_until_ready_succeeds_against_gateway([[maybe_unused]] context& ctx)
{
  const auto connstr = safe_getenv("TEST_CONNECTION_STRING"); // NOLINT(concurrency-mt-unsafe)
  if (!connstr) {
    skip("TEST_CONNECTION_STRING is not set");
  }
  if (!::couchbase::core::utils::parse_connection_string(connstr.value()).uses_protostellar()) {
    skip("TEST_CONNECTION_STRING is not a couchbase2:// endpoint");
  }

  couchbase::cluster_options options{ env_or("TEST_CB2_USERNAME", "Administrator"),
                                      env_or("TEST_CB2_PASSWORD", "password") };
  // Dev gateway certificate is not chainable; skip verification for the test.
  options.security().tls_verify(couchbase::tls_verify_mode::none);
  auto [connect_err, cluster] = couchbase::cluster::connect(connstr.value(), options).get();
  assert_false(connect_err.ec().operator bool(), "connect(couchbase2://) succeeds");

  auto cluster_err = cluster.wait_until_ready(10s).get();
  auto bucket_err =
    cluster.bucket(env_or("TEST_CB2_BUCKET", "default")).wait_until_ready(10s).get();
  cluster.close().get();

  assert_false(cluster_err.ec().operator bool(),
               "cluster.wait_until_ready() succeeds: " + cluster_err.ec().message());
  assert_false(bucket_err.ec().operator bool(),
               "bucket.wait_until_ready() succeeds: " + bucket_err.ec().message());
}

void
wait_until_ready_succeeds_immediately_when_serving([[maybe_unused]] context& ctx)
{
  local_health_env env([](grpc::ServerContext*,
                          const ::grpc::health::v1::HealthCheckRequest*,
                          ::grpc::health::v1::HealthCheckResponse* resp) {
    resp->set_status(::grpc::health::v1::HealthCheckResponse::SERVING);
    return grpc::Status::OK;
  });

  // desired_state (including offline) and service_types are ignored on couchbase2 (SDK-RFC 77).
  const auto cluster_err = env.wait(
    std::nullopt,
    5s,
    couchbase::cluster_state::offline,
    { ::couchbase::core::service_type::key_value, ::couchbase::core::service_type::query });
  const auto bucket_err = env.wait("default", 5s);
  env.close();

  assert_false(cluster_err.ec().operator bool(),
               "cluster wait succeeds on SERVING: " + cluster_err.ec().message());
  assert_false(bucket_err.ec().operator bool(),
               "bucket wait succeeds on SERVING: " + bucket_err.ec().message());
  assert_true(env.service.calls.load() == 2,
              "one Health/Check RPC per wait: " + std::to_string(env.service.calls.load()));
  for (const auto& svc : env.service.received_services) {
    assert_true(svc.empty(), "HealthCheckRequest.service is empty");
  }
}

void
wait_until_ready_retries_not_serving_until_serving([[maybe_unused]] context& ctx)
{
  std::atomic<int> seen{ 0 };
  local_health_env env([&seen](grpc::ServerContext*,
                               const ::grpc::health::v1::HealthCheckRequest*,
                               ::grpc::health::v1::HealthCheckResponse* resp) {
    if (++seen <= 2) {
      resp->set_status(::grpc::health::v1::HealthCheckResponse::NOT_SERVING);
    } else {
      resp->set_status(::grpc::health::v1::HealthCheckResponse::SERVING);
    }
    return grpc::Status::OK;
  });

  const auto err = env.wait(std::nullopt, 5s);
  env.close();

  assert_false(err.ec().operator bool(),
               "wait succeeds after NOT_SERVING transitions to SERVING: " + err.ec().message());
  assert_true(seen.load() == 3,
              "expected 3 Health/Check calls, got " + std::to_string(seen.load()));
}

void
wait_until_ready_retries_unavailable_until_serving([[maybe_unused]] context& ctx)
{
  std::atomic<int> seen{ 0 };
  local_health_env env([&seen](grpc::ServerContext*,
                               const ::grpc::health::v1::HealthCheckRequest*,
                               ::grpc::health::v1::HealthCheckResponse* resp) {
    if (++seen <= 2) {
      return grpc::Status{ grpc::StatusCode::UNAVAILABLE, "gateway warming up" };
    }
    resp->set_status(::grpc::health::v1::HealthCheckResponse::SERVING);
    return grpc::Status::OK;
  });

  const auto err = env.wait("default", 5s);
  env.close();

  assert_false(err.ec().operator bool(),
               "wait succeeds after UNAVAILABLE transitions to SERVING: " + err.ec().message());
  assert_true(seen.load() == 3,
              "expected 3 Health/Check calls, got " + std::to_string(seen.load()));
}

void
wait_until_ready_times_out_while_not_serving([[maybe_unused]] context& ctx)
{
  local_health_env env([](grpc::ServerContext*,
                          const ::grpc::health::v1::HealthCheckRequest*,
                          ::grpc::health::v1::HealthCheckResponse* resp) {
    resp->set_status(::grpc::health::v1::HealthCheckResponse::NOT_SERVING);
    return grpc::Status::OK;
  });

  const auto err = env.wait(std::nullopt, 250ms);
  env.close();

  assert_true(err.ec() == couchbase::errc::common::unambiguous_timeout,
              "timeout while NOT_SERVING is unambiguous_timeout: " + err.ec().message());
  const auto json_str = err.ctx().to_json();
  const auto ctx_json = tao::json::from_string(json_str);
  assert_true(json_contains_reason(ctx_json, "service_not_available"),
              "retry_reasons contains service_not_available: " + json_str);
  assert_true(ctx_json.at("retry_attempts").get_unsigned() >= 1,
              "retry_attempts >= 1: " + json_str);
  const auto last_error = ctx_json.at("last_error").get_string();
  assert_true(last_error.find("NOT_SERVING") != std::string::npos,
              "last_error mentions NOT_SERVING: " + last_error);
}

void
wait_until_ready_times_out_while_unavailable([[maybe_unused]] context& ctx)
{
  local_health_env env([](grpc::ServerContext*,
                          const ::grpc::health::v1::HealthCheckRequest*,
                          ::grpc::health::v1::HealthCheckResponse*) {
    return grpc::Status{ grpc::StatusCode::UNAVAILABLE, "gateway unavailable" };
  });

  const auto err = env.wait(std::nullopt, 250ms);
  env.close();

  assert_true(err.ec() == couchbase::errc::common::unambiguous_timeout,
              "timeout while UNAVAILABLE is unambiguous_timeout: " + err.ec().message());
  const auto json_str = err.ctx().to_json();
  const auto ctx_json = tao::json::from_string(json_str);
  assert_true(json_contains_reason(ctx_json, "service_not_available"),
              "retry_reasons contains service_not_available: " + json_str);
  assert_true(ctx_json.at("retry_attempts").get_unsigned() >= 1,
              "retry_attempts >= 1: " + json_str);
  const auto last_error = ctx_json.at("last_error").get_string();
  assert_true(last_error.find("gateway unavailable") != std::string::npos,
              "last_error preserves UNAVAILABLE message: " + last_error);
}

void
wait_until_ready_preserves_last_error_across_deadline_exceeded([[maybe_unused]] context& ctx)
{
  std::atomic<int> seen{ 0 };
  local_health_env env([&seen](grpc::ServerContext* srv_ctx,
                               const ::grpc::health::v1::HealthCheckRequest*,
                               ::grpc::health::v1::HealthCheckResponse*) {
    if (++seen == 1) {
      return grpc::Status{ grpc::StatusCode::UNAVAILABLE, "backend starting" };
    }
    const auto give_up = std::chrono::steady_clock::now() + 5s;
    while (!srv_ctx->IsCancelled() && std::chrono::steady_clock::now() < give_up) {
      std::this_thread::sleep_for(5ms);
    }
    return grpc::Status{ grpc::StatusCode::DEADLINE_EXCEEDED, "Deadline Exceeded" };
  });

  const auto err = env.wait(std::nullopt, 250ms);
  env.close();

  assert_true(err.ec() == couchbase::errc::common::unambiguous_timeout,
              "stalled retry completes with unambiguous_timeout: " + err.ec().message());
  const auto json_str = err.ctx().to_json();
  const auto ctx_json = tao::json::from_string(json_str);
  assert_true(json_contains_reason(ctx_json, "service_not_available"),
              "retry_reasons contains service_not_available: " + json_str);
  const auto last_error = ctx_json.at("last_error").get_string();
  assert_true(last_error.find("backend starting") != std::string::npos,
              "last_error preserves prior UNAVAILABLE message across DEADLINE_EXCEEDED: " +
                last_error);
}

void
wait_until_ready_fast_fails_on_non_retryable_error([[maybe_unused]] context& ctx)
{
  local_health_env env([](grpc::ServerContext*,
                          const ::grpc::health::v1::HealthCheckRequest*,
                          ::grpc::health::v1::HealthCheckResponse*) {
    return grpc::Status{ grpc::StatusCode::UNIMPLEMENTED, "health service missing" };
  });

  const auto err = env.wait(std::nullopt, 5s);
  env.close();

  assert_true(err.ec() == couchbase::errc::common::feature_not_available,
              "UNIMPLEMENTED maps to feature_not_available: " + err.ec().message());
  assert_true(env.service.calls.load() == 1,
              "non-retryable error fails fast on first attempt: " +
                std::to_string(env.service.calls.load()));
}

void
wait_until_ready_omits_authorization_header([[maybe_unused]] context& ctx)
{
  pin_callback_queue();
  fake_health_service service([](grpc::ServerContext*,
                                 const ::grpc::health::v1::HealthCheckRequest*,
                                 ::grpc::health::v1::HealthCheckResponse* resp) {
    resp->set_status(::grpc::health::v1::HealthCheckResponse::SERVING);
    return grpc::Status::OK;
  });

  int port = 0;
  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  asio::io_context io;
  io_thread_guard runner{ io };
  ::couchbase::core::protostellar::component_config cfg{};
  cfg.channel =
    grpc::CreateChannel("127.0.0.1:" + std::to_string(port), grpc::InsecureChannelCredentials());
  cfg.credentials.username = "Administrator";
  cfg.credentials.password = "password";

  auto comp = std::make_unique<::couchbase::core::protostellar::component>(io, std::move(cfg));
  std::promise<::couchbase::core::protostellar::health_check_result> done;
  comp->health_check(5s, [&done](::couchbase::core::protostellar::health_check_result res) {
    done.set_value(std::move(res));
  });
  const auto res = done.get_future().get();

  comp.reset();
  server->Shutdown(std::chrono::system_clock::now());

  assert_false(static_cast<bool>(res.ec), "health_check succeeds: " + res.ec.message());
  assert_true(res.status == ::couchbase::core::protostellar::health_status::serving,
              "health_check returns serving");
  assert_false(service.saw_authorization,
               "Health/Check omits authorization metadata even when credentials are configured");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(open_bucket_is_feature_not_available_over_couchbase2), {}, timeout::integration },
      { CASE(wait_until_ready_times_out_on_unreachable_gateway), {}, timeout::integration },
      { CASE(wait_until_ready_after_close_is_cluster_closed), {}, timeout::integration },
      { CASE(wait_until_ready_pending_at_close_is_cluster_closed), {}, timeout::slow },
      { CASE(wait_until_ready_succeeds_immediately_when_serving), {}, timeout::integration },
      { CASE(wait_until_ready_retries_not_serving_until_serving), {}, timeout::integration },
      { CASE(wait_until_ready_retries_unavailable_until_serving), {}, timeout::integration },
      { CASE(wait_until_ready_times_out_while_not_serving), {}, timeout::integration },
      { CASE(wait_until_ready_times_out_while_unavailable), {}, timeout::integration },
      { CASE(wait_until_ready_preserves_last_error_across_deadline_exceeded),
        {},
        timeout::integration },
      { CASE(wait_until_ready_fast_fails_on_non_retryable_error), {}, timeout::integration },
      { CASE(wait_until_ready_omits_authorization_header), {}, timeout::integration },
      { CASE(wait_until_ready_succeeds_against_gateway),
        { needs::real_cluster() },
        timeout::integration },
    },
  };
}

} // namespace couchbase::test
