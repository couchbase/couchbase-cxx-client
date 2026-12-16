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

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "core/app_telemetry_meter.hxx"
#include "core/bucket.hxx"
#include "core/bucket_unit_test_api.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_options.hxx"
#include "core/config_listener.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/tracer_wrapper.hxx"

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/read.hpp>
#include <asio/steady_timer.hpp>
#include <asio/write.hpp>
#include <spdlog/fmt/bundled/core.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;
using couchbase::core::topology::configuration;

auto
make_bucket_config_json(std::int64_t rev,
                        const std::vector<std::uint16_t>& ports,
                        std::size_t this_index) -> std::string
{
  std::string nodes_json;
  for (std::size_t i = 0; i < ports.size(); ++i) {
    if (i > 0) {
      nodes_json += ",";
    }
    nodes_json += fmt::format(R"({{"hostname":"127.0.0.1","services":{{"kv":{}}}{}}})",
                              ports[i],
                              i == this_index ? R"(,"thisNode":true)" : "");
  }
  return fmt::format(
    R"({{"revEpoch":1,"rev":{},"name":"default","nodeLocator":"vbucket","nodesExt":[{}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}}})",
    rev,
    nodes_json);
}

enum class poll_behavior : std::uint8_t {
  respond_ok,
  respond_error,
  hang,
};

// Minimal loopback MCBP server that handles bootstrap (HELLO, SASL, SELECT_BUCKET, initial
// GET_CLUSTER_CONFIG) and drives configurable behavior for subsequent polled GET_CLUSTER_CONFIG
// requests.
class loopback_kv_node
{
public:
  loopback_kv_node()
    : acceptor_{ io_, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 } }
    , port_{ acceptor_.local_endpoint().port() }
  {
  }

  ~loopback_kv_node()
  {
    stop();
  }

  loopback_kv_node(const loopback_kv_node&) = delete;
  loopback_kv_node(loopback_kv_node&&) = delete;
  auto operator=(const loopback_kv_node&) -> loopback_kv_node& = delete;
  auto operator=(loopback_kv_node&&) -> loopback_kv_node& = delete;

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  void set_bootstrap_config(std::string json)
  {
    const std::scoped_lock lock(mutex_);
    bootstrap_config_json_ = std::move(json);
  }

  void set_poll_response(poll_behavior behavior, std::string json = {})
  {
    const std::scoped_lock lock(mutex_);
    poll_behavior_ = behavior;
    poll_config_json_ = std::move(json);
  }

  void set_on_poll_received(std::function<void()> cb)
  {
    const std::scoped_lock lock(mutex_);
    on_poll_received_ = std::move(cb);
  }

  [[nodiscard]] auto poll_count() const -> std::size_t
  {
    return poll_count_.load(std::memory_order_acquire);
  }

  void start()
  {
    accept_next();
    thread_ = std::thread([this]() {
      io_.run();
    });
  }

  void stop()
  {
    if (stopped_.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    asio::post(io_, [this]() {
      std::error_code ec;
      acceptor_.close(ec);
      if (socket_ != nullptr) {
        socket_->close(ec);
      }
    });
    io_.stop();
    if (thread_.joinable()) {
      thread_.join();
    }
  }

private:
  struct conn_state {
    std::shared_ptr<asio::ip::tcp::socket> sock;
    std::array<std::uint8_t, 24> hdr{};
    std::vector<std::uint8_t> body{};
    bool bootstrap_config_sent{ false };
  };

  static void send_resp(asio::ip::tcp::socket& sock,
                        std::uint8_t opcode,
                        std::uint16_t status,
                        std::uint32_t opaque,
                        std::string_view value = {},
                        std::uint8_t datatype = 0)
  {
    std::vector<std::uint8_t> pkt(24 + value.size(), 0);
    pkt[0] = 0x81;
    pkt[1] = opcode;
    pkt[5] = datatype;
    pkt[6] = static_cast<std::uint8_t>((status >> 8U) & 0xffU);
    pkt[7] = static_cast<std::uint8_t>(status & 0xffU);
    const auto blen = static_cast<std::uint32_t>(value.size());
    pkt[8] = static_cast<std::uint8_t>((blen >> 24U) & 0xffU);
    pkt[9] = static_cast<std::uint8_t>((blen >> 16U) & 0xffU);
    pkt[10] = static_cast<std::uint8_t>((blen >> 8U) & 0xffU);
    pkt[11] = static_cast<std::uint8_t>(blen & 0xffU);
    pkt[12] = static_cast<std::uint8_t>((opaque >> 24U) & 0xffU);
    pkt[13] = static_cast<std::uint8_t>((opaque >> 16U) & 0xffU);
    pkt[14] = static_cast<std::uint8_t>((opaque >> 8U) & 0xffU);
    pkt[15] = static_cast<std::uint8_t>(opaque & 0xffU);
    for (std::size_t i = 0; i < value.size(); ++i) {
      pkt[24 + i] = static_cast<std::uint8_t>(value[i]);
    }
    std::error_code write_ec;
    asio::write(sock, asio::buffer(pkt), write_ec);
  }

  void accept_next()
  {
    auto sock = std::make_shared<asio::ip::tcp::socket>(io_);
    acceptor_.async_accept(*sock, [this, sock](std::error_code ec) {
      if (ec || stopped_.load(std::memory_order_acquire)) {
        return;
      }
      socket_ = sock;
      auto state = std::make_shared<conn_state>();
      state->sock = sock;
      read_header(std::move(state));
    });
  }

  void read_header(std::shared_ptr<conn_state> state)
  {
    if (stopped_.load(std::memory_order_acquire)) {
      return;
    }
    auto* sock = state->sock.get();
    auto* hdr = &state->hdr;
    asio::async_read(
      *sock,
      asio::buffer(*hdr),
      [this, state = std::move(state)](std::error_code ec, std::size_t) mutable {
        if (ec || stopped_.load(std::memory_order_acquire)) {
          return;
        }
        const std::uint8_t opcode = state->hdr[1];
        const std::uint32_t bodylen = (static_cast<std::uint32_t>(state->hdr[8]) << 24U) |
                                      (static_cast<std::uint32_t>(state->hdr[9]) << 16U) |
                                      (static_cast<std::uint32_t>(state->hdr[10]) << 8U) |
                                      static_cast<std::uint32_t>(state->hdr[11]);
        const std::uint32_t opaque = (static_cast<std::uint32_t>(state->hdr[12]) << 24U) |
                                     (static_cast<std::uint32_t>(state->hdr[13]) << 16U) |
                                     (static_cast<std::uint32_t>(state->hdr[14]) << 8U) |
                                     static_cast<std::uint32_t>(state->hdr[15]);
        if (bodylen > 0) {
          state->body.resize(bodylen);
          auto* s = state->sock.get();
          auto* buf = &state->body;
          asio::async_read(*s,
                           asio::buffer(*buf),
                           [this, state = std::move(state), opcode, opaque](std::error_code bec,
                                                                            std::size_t) mutable {
                             if (bec || stopped_.load(std::memory_order_acquire)) {
                               return;
                             }
                             handle_packet(std::move(state), opcode, opaque);
                           });
        } else {
          handle_packet(std::move(state), opcode, opaque);
        }
      });
  }

  void handle_packet(std::shared_ptr<conn_state> state, std::uint8_t opcode, std::uint32_t opaque)
  {
    auto& sock = *state->sock;
    if (opcode == 0x1f) { // hello
      send_resp(sock, opcode, 0, opaque);
    } else if (opcode == 0x20) { // sasl_list_mechs
      send_resp(sock, opcode, 0, opaque, "PLAIN");
    } else if (opcode == 0x21) { // sasl_auth
      send_resp(sock, opcode, 0, opaque);
    } else if (opcode == 0x89) { // select_bucket
      send_resp(sock, opcode, 0, opaque);
    } else if (opcode == 0xb5) { // get_cluster_config
      if (!state->bootstrap_config_sent) {
        state->bootstrap_config_sent = true;
        std::string json;
        {
          const std::scoped_lock lock(mutex_);
          json = bootstrap_config_json_;
        }
        send_resp(sock, opcode, 0, opaque, json, 0x01);
      } else {
        poll_count_.fetch_add(1, std::memory_order_acq_rel);
        poll_behavior behavior{};
        std::string json;
        std::function<void()> cb;
        {
          const std::scoped_lock lock(mutex_);
          behavior = poll_behavior_;
          json = poll_config_json_;
          cb = on_poll_received_;
        }
        if (cb) {
          cb();
        }
        if (behavior == poll_behavior::respond_ok) {
          send_resp(sock, opcode, 0, opaque, json, 0x01);
        } else if (behavior == poll_behavior::respond_error) {
          send_resp(sock, opcode, 0x0081, opaque); // unknown_command
        }
        // poll_behavior::hang sends no reply.
      }
    }
    read_header(std::move(state));
  }

  asio::io_context io_{};
  asio::ip::tcp::acceptor acceptor_;
  std::uint16_t port_;
  std::atomic_bool stopped_{ false };
  std::atomic<std::size_t> poll_count_{ 0 };
  mutable std::mutex mutex_{};
  std::string bootstrap_config_json_{};
  poll_behavior poll_behavior_{ poll_behavior::respond_ok };
  std::string poll_config_json_{};
  std::function<void()> on_poll_received_{};
  std::shared_ptr<asio::ip::tcp::socket> socket_{};
  std::thread thread_{};
};

class recording_config_listener : public couchbase::core::config_listener
{
public:
  explicit recording_config_listener(std::function<void(const configuration&)> cb)
    : cb_{ std::move(cb) }
  {
  }

  void update_config(configuration config) override
  {
    if (cb_) {
      cb_(config);
    }
  }

private:
  std::function<void(const configuration&)> cb_;
};

auto
make_credentials() -> couchbase::core::cluster_credentials
{
  couchbase::core::cluster_credentials auth{};
  auth.username = "user";
  auth.password = "pass";
  auth.allowed_sasl_mechanisms = { "PLAIN" };
  return auth;
}

auto
make_bucket(asio::io_context& io,
            couchbase::core::tls_context_provider& tls,
            std::uint16_t seed_port,
            couchbase::core::cluster_options options) -> std::shared_ptr<couchbase::core::bucket>
{
  return std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ make_credentials(), "127.0.0.1", seed_port, options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    nullptr);
}

auto
bootstrap_session(asio::io_context& io,
                  const couchbase::core::cluster_options& options,
                  std::uint16_t port,
                  const std::shared_ptr<couchbase::core::bucket>& bucket)
  -> couchbase::core::io::mcbp_session
{
  couchbase::core::io::mcbp_session session{
    "client-id", "node-uuid",
    io,          couchbase::core::origin{ make_credentials(), "127.0.0.1", port, options },
    nullptr,     "default",
    {},
  };
  session.on_configuration_update(bucket);

  std::atomic_bool done{ false };
  std::error_code boot_ec{};
  session.bootstrap([&](std::error_code ec, const configuration&) {
    boot_ec = ec;
    done = true;
    io.stop();
  });

  asio::steady_timer guard{ io };
  guard.expires_after(10s);
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();
  io.restart();

  assert_true(done.load(), "loopback session completes bootstrap");
  assert_success(boot_ec, "loopback session bootstrap succeeds");
  return session;
}

void
poll_fails_over_on_error_response_in_same_pass([[maybe_unused]] context& ctx)
{
  loopback_kv_node node0{};
  loopback_kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_bootstrap_config(make_bucket_config_json(1, ports, 0));
  node1.set_bootstrap_config(make_bucket_config_json(1, ports, 1));
  node0.set_poll_response(poll_behavior::respond_error);
  node1.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(2, ports, 1));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = true;
  options.config_poll_interval = 5s;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 5s;

  auto bucket = make_bucket(io, tls, node0.port(), options);
  std::atomic<std::int64_t> latest_rev{ 0 };
  bucket->on_configuration_update(
    std::make_shared<recording_config_listener>([&](const configuration& cfg) {
      if (cfg.rev.has_value()) {
        latest_rev.store(cfg.rev.value(), std::memory_order_release);
        if (cfg.rev.value() >= 2) {
          io.stop();
        }
      }
    }));

  auto s0 = bootstrap_session(io, options, node0.port(), bucket);
  auto s1 = bootstrap_session(io, options, node1.port(), bucket);
  bucket->unit_test_api().add_session(0, s0);
  bucket->unit_test_api().add_session(1, s1);

  bucket->fetch_config();

  asio::steady_timer guard{ io };
  guard.expires_after(10s);
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();

  bucket->close();
  io.restart();
  io.run();
  node0.stop();
  node1.stop();

  assert_eq(node0.poll_count(), std::size_t{ 1 }, "first node was polled and returned error");
  assert_eq(node1.poll_count(), std::size_t{ 1 }, "poll failed over to second node in same pass");
  assert_eq(latest_rev.load(std::memory_order_acquire),
            std::int64_t{ 2 },
            "failover delivered rev 2 config");
}

void
poll_fails_over_on_hung_node_timeout_in_same_pass([[maybe_unused]] context& ctx)
{
  loopback_kv_node node0{};
  loopback_kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_bootstrap_config(make_bucket_config_json(1, ports, 0));
  node1.set_bootstrap_config(make_bucket_config_json(1, ports, 1));
  node0.set_poll_response(poll_behavior::hang);
  node1.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(2, ports, 1));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = true;
  options.config_poll_interval = 250ms;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 250ms;

  auto boot_options = options;
  boot_options.key_value_timeout = 5s;

  auto bucket = make_bucket(io, tls, node0.port(), options);
  std::atomic<std::int64_t> latest_rev{ 0 };
  bucket->on_configuration_update(
    std::make_shared<recording_config_listener>([&](const configuration& cfg) {
      if (cfg.rev.has_value()) {
        latest_rev.store(cfg.rev.value(), std::memory_order_release);
        if (cfg.rev.value() >= 2) {
          io.stop();
        }
      }
    }));

  auto s0 = bootstrap_session(io, boot_options, node0.port(), bucket);
  auto s1 = bootstrap_session(io, boot_options, node1.port(), bucket);
  bucket->unit_test_api().add_session(0, s0);
  bucket->unit_test_api().add_session(1, s1);

  bucket->fetch_config();

  asio::steady_timer guard{ io };
  guard.expires_after(10s);
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();

  bucket->close();
  io.restart();
  io.run();
  node0.stop();
  node1.stop();

  assert_eq(node0.poll_count(), std::size_t{ 1 }, "first node received poll and hung");
  assert_eq(node1.poll_count(),
            std::size_t{ 1 },
            "poll timed out on first node and failed over to second node");
  assert_eq(latest_rev.load(std::memory_order_acquire),
            std::int64_t{ 2 },
            "failover after timeout delivered rev 2 config");
}

void
consecutive_polls_visit_distinct_sessions_round_robin([[maybe_unused]] context& ctx)
{
  loopback_kv_node node0{};
  loopback_kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_bootstrap_config(make_bucket_config_json(1, ports, 0));
  node1.set_bootstrap_config(make_bucket_config_json(1, ports, 1));
  node0.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(2, ports, 0));
  node1.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(3, ports, 1));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = true;
  options.config_poll_interval = 5s;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 5s;

  auto bucket = make_bucket(io, tls, node0.port(), options);
  std::atomic<std::int64_t> target_rev{ 2 };
  bucket->on_configuration_update(
    std::make_shared<recording_config_listener>([&](const configuration& cfg) {
      if (cfg.rev.has_value() && cfg.rev.value() >= target_rev.load(std::memory_order_acquire)) {
        io.stop();
      }
    }));

  auto s0 = bootstrap_session(io, options, node0.port(), bucket);
  auto s1 = bootstrap_session(io, options, node1.port(), bucket);
  bucket->unit_test_api().add_session(0, s0);
  bucket->unit_test_api().add_session(1, s1);

  auto run_poll_until = [&](std::int64_t rev) {
    target_rev.store(rev, std::memory_order_release);
    bucket->fetch_config();
    asio::steady_timer guard{ io };
    guard.expires_after(10s);
    guard.async_wait([&](std::error_code ec) {
      if (!ec) {
        io.stop();
      }
    });
    io.run();
    guard.cancel();
    io.restart();
  };

  run_poll_until(2);
  const auto poll1_n0 = node0.poll_count();
  const auto poll1_n1 = node1.poll_count();

  run_poll_until(3);

  bucket->close();
  io.run();
  node0.stop();
  node1.stop();

  assert_eq(poll1_n0, std::size_t{ 1 }, "first poll visits slot 0");
  assert_eq(poll1_n1, std::size_t{ 0 }, "first poll stops after first healthy session");
  assert_eq(node0.poll_count(), std::size_t{ 1 }, "second poll advances past slot 0");
  assert_eq(node1.poll_count(), std::size_t{ 1 }, "second poll visits slot 1");
}

void
stopped_and_non_bootstrapped_sessions_are_skipped_immediately([[maybe_unused]] context& ctx)
{
  loopback_kv_node healthy_node{};
  const std::vector<std::uint16_t> ports{ 19991, 19992, healthy_node.port() };
  healthy_node.set_bootstrap_config(make_bucket_config_json(1, ports, 2));
  healthy_node.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(2, ports, 2));
  healthy_node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = true;
  options.config_poll_interval = 5s;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 5s;

  auto bucket = make_bucket(io, tls, healthy_node.port(), options);
  std::atomic<std::int64_t> latest_rev{ 0 };
  bucket->on_configuration_update(
    std::make_shared<recording_config_listener>([&](const configuration& cfg) {
      if (cfg.rev.has_value()) {
        latest_rev.store(cfg.rev.value(), std::memory_order_release);
        if (cfg.rev.value() >= 2) {
          io.stop();
        }
      }
    }));

  // Slot 0: non-bootstrapped session.
  couchbase::core::io::mcbp_session unbootstrapped{
    "client-id", "unbootstrapped",
    io,          couchbase::core::origin{ make_credentials(), "127.0.0.1", 19991, options },
    nullptr,     "default",
    {},
  };
  // Slot 1: bootstrapped session that was later stopped (is_bootstrapped() && is_stopped()).
  loopback_kv_node stopped_node{};
  stopped_node.set_bootstrap_config(make_bucket_config_json(1, { stopped_node.port() }, 0));
  stopped_node.set_poll_response(poll_behavior::hang);
  stopped_node.start();
  auto stopped_session = bootstrap_session(io, options, stopped_node.port(), bucket);
  stopped_session.stop(couchbase::retry_reason::do_not_retry);
  assert_true(stopped_session.is_bootstrapped() && stopped_session.is_stopped(),
              "stopped session remains bootstrapped while marked stopped");

  // Slot 2: healthy bootstrapped session.
  auto healthy = bootstrap_session(io, options, healthy_node.port(), bucket);

  bucket->unit_test_api().add_session(0, unbootstrapped);
  bucket->unit_test_api().add_session(1, stopped_session);
  bucket->unit_test_api().add_session(2, healthy);

  const auto start = std::chrono::steady_clock::now();
  bucket->fetch_config();

  asio::steady_timer guard{ io };
  guard.expires_after(10s);
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();
  const auto elapsed = std::chrono::steady_clock::now() - start;

  bucket->close();
  io.restart();
  io.run();
  healthy_node.stop();
  stopped_node.stop();

  assert_eq(healthy_node.poll_count(), std::size_t{ 1 }, "healthy session received poll");
  assert_eq(stopped_node.poll_count(), std::size_t{ 0 }, "stopped session was skipped");
  assert_eq(latest_rev.load(std::memory_order_acquire), std::int64_t{ 2 }, "rev 2 applied");
  assert_true(elapsed < 3s, "unhealthy sessions skipped without waiting for 5s timeout");
}

void
empty_vbmap_triggers_followup_poll_while_heartbeat_is_armed([[maybe_unused]] context& ctx)
{
  loopback_kv_node node{};
  const std::vector<std::uint16_t> ports{ node.port() };
  const auto rev1_json = make_bucket_config_json(1, ports, 0);
  const auto empty_vbmap_json = fmt::format(
    R"({{"revEpoch":1,"rev":2,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"thisNode":true,"hostname":"127.0.0.1","services":{{"kv":{}}}}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[]}}}})",
    node.port());
  const auto rev2_json = make_bucket_config_json(2, ports, 0);
  node.set_bootstrap_config(rev1_json);
  // Poll #1 returns a wire empty-vbmap config; Poll #2 (floor-delayed retry) returns valid rev 2.
  node.set_poll_response(poll_behavior::respond_ok, empty_vbmap_json);

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.config_poll_interval = 30s;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 2s;

  auto bucket = make_bucket(io, tls, node.port(), options);
  std::atomic<std::int64_t> latest_rev{ 0 };
  std::atomic_bool bootstrapped{ false };
  std::atomic<std::size_t> polls_before_empty_map{ 99 };

  node.set_on_poll_received([&]() {
    if (node.poll_count() == 1) {
      node.set_poll_response(poll_behavior::respond_ok, rev2_json);
    }
  });
  node.start();

  bucket->on_configuration_update(
    std::make_shared<recording_config_listener>([&](const configuration& cfg) {
      if (cfg.rev.has_value()) {
        latest_rev.store(cfg.rev.value(), std::memory_order_release);
        if (cfg.rev.value() >= 2) {
          io.stop();
        }
      }
    }));

  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "bucket bootstrap succeeds");
    bootstrapped = true;
    polls_before_empty_map.store(node.poll_count(), std::memory_order_release);
    // heartbeat_timer_ is armed 30s out; trigger poll #1 which receives an empty vBucket map on
    // the wire and must schedule poll #2 after config_poll_floor (50ms).
    bucket->fetch_config();
  });

  asio::steady_timer guard{ io };
  guard.expires_after(10s);
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();

  bucket->close();
  io.restart();
  io.run();
  node.stop();

  assert_true(bootstrapped.load(), "bucket completed initial bootstrap");
  assert_eq(polls_before_empty_map.load(std::memory_order_acquire),
            std::size_t{ 0 },
            "no poll had run before the empty-vbmap poll");
  assert_true(node.poll_count() >= 2,
              "empty-vbmap wire response scheduled a floor-delayed retry despite 30s heartbeat");
  assert_eq(latest_rev.load(std::memory_order_acquire),
            std::int64_t{ 2 },
            "floor-delayed follow-up poll delivered valid rev 2 config");
}

void
close_cancels_in_flight_poll_without_leaking_bucket([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = true;
  options.config_poll_interval = 10s;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 10s;

  loopback_kv_node hung_node{};
  const std::vector<std::uint16_t> ports{ hung_node.port() };
  hung_node.set_bootstrap_config(make_bucket_config_json(1, ports, 0));
  hung_node.set_poll_response(poll_behavior::hang);

  auto bucket = make_bucket(io, tls, hung_node.port(), options);
  std::weak_ptr<couchbase::core::bucket> bucket_probe{ bucket };

  hung_node.set_on_poll_received([&]() {
    asio::post(io, [&]() {
      bucket->close();
    });
  });
  hung_node.start();

  auto s0 = bootstrap_session(io, options, hung_node.port(), bucket);
  bucket->unit_test_api().add_session(0, s0);

  const auto start = std::chrono::steady_clock::now();
  bucket->fetch_config();
  io.run();
  const auto elapsed = std::chrono::steady_clock::now() - start;

  hung_node.stop();

  assert_eq(hung_node.poll_count(), std::size_t{ 1 }, "hung node received the in-flight poll");
  assert_true(elapsed < 2s, "close() canceled the 10s in-flight poll timer promptly");

  bucket.reset();
  assert_true(bucket_probe.expired(), "bucket releases cleanly after canceling in-flight poll");
}

void
on_demand_fetch_config_during_active_poll_schedules_floor_followup([[maybe_unused]] context& ctx)
{
  loopback_kv_node node{};
  const std::vector<std::uint16_t> ports{ node.port() };
  const auto rev1_json = make_bucket_config_json(1, ports, 0);
  const auto rev2_json = make_bucket_config_json(2, ports, 0);
  node.set_bootstrap_config(rev1_json);
  // Poll #1 returns rev 1 while an on-demand fetch_config() arrives before the reply is sent.
  node.set_poll_response(poll_behavior::respond_ok, rev1_json);

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.config_poll_interval = 30s;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 2s;

  auto bucket = make_bucket(io, tls, node.port(), options);
  std::atomic<std::int64_t> latest_rev{ 0 };

  node.set_on_poll_received([&]() {
    if (node.poll_count() == 1) {
      node.set_poll_response(poll_behavior::respond_ok, rev2_json);
      // Fires before poll #1's reply is written, so active_poll_ is still in flight.
      bucket->fetch_config();
    }
  });
  node.start();

  bucket->on_configuration_update(
    std::make_shared<recording_config_listener>([&](const configuration& cfg) {
      if (cfg.rev.has_value()) {
        latest_rev.store(cfg.rev.value(), std::memory_order_release);
        if (cfg.rev.value() >= 2) {
          io.stop();
        }
      }
    }));

  const auto start = std::chrono::steady_clock::now();
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "bucket bootstrap succeeds");
    bucket->fetch_config();
  });

  asio::steady_timer guard{ io };
  guard.expires_after(10s);
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();
  const auto elapsed = std::chrono::steady_clock::now() - start;

  bucket->close();
  io.restart();
  io.run();
  node.stop();

  assert_true(node.poll_count() >= 2,
              "on-demand fetch_config during active poll scheduled a floor-delayed follow-up");
  assert_eq(latest_rev.load(std::memory_order_acquire),
            std::int64_t{ 2 },
            "follow-up poll delivered rev 2 config");
  assert_true(elapsed < 5s, "follow-up poll ran after config_poll_floor instead of 30s heartbeat");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(poll_fails_over_on_error_response_in_same_pass), {}, timeout::network },
      { CASE(poll_fails_over_on_hung_node_timeout_in_same_pass), {}, timeout::network },
      { CASE(consecutive_polls_visit_distinct_sessions_round_robin), {}, timeout::network },
      { CASE(stopped_and_non_bootstrapped_sessions_are_skipped_immediately), {}, timeout::network },
      { CASE(empty_vbmap_triggers_followup_poll_while_heartbeat_is_armed), {}, timeout::network },
      { CASE(close_cancels_in_flight_poll_without_leaking_bucket), {}, timeout::network },
      { CASE(on_demand_fetch_config_during_active_poll_schedules_floor_followup),
        {},
        timeout::network },
    },
  };
}

} // namespace couchbase::test
