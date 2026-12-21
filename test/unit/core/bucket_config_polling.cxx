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

#include "framework/context.hxx"
#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "core/app_telemetry_meter.hxx"
#include "core/bucket.hxx"
#include "core/bucket_unit_test_api.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_options.hxx"
#include "core/config_listener.hxx"
#include "core/document_id.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/operations/document_get.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
#include "core/ping_collector.hxx"
#include "core/ping_reporter.hxx"
#include "core/protocol/cmd_get_cluster_config.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/crc32.hxx"

#include <couchbase/error_codes.hxx>
#include <couchbase/logger.hxx>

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

  [[nodiscard]] auto connection_count() const -> std::size_t
  {
    return connection_count_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto get_count() const -> std::size_t
  {
    return get_count_.load(std::memory_order_acquire);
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
      for (const auto& s : sockets_) {
        if (s != nullptr) {
          s->close(ec);
        }
      }
      sockets_.clear();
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
                        std::uint8_t datatype = 0,
                        std::uint8_t extlen = 0)
  {
    std::vector<std::uint8_t> pkt(24 + value.size(), 0);
    pkt[0] = 0x81;
    pkt[1] = opcode;
    pkt[4] = extlen;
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
      connection_count_.fetch_add(1, std::memory_order_acq_rel);
      sockets_.push_back(sock);
      auto state = std::make_shared<conn_state>();
      state->sock = sock;
      read_header(std::move(state));
      accept_next();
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
    } else if (opcode == 0x00) { // get
      get_count_.fetch_add(1, std::memory_order_acq_rel);
      const std::string payload = std::string("\x00\x00\x00\x00", 4) + R"("ok")";
      send_resp(sock, opcode, 0, opaque, payload, 0x01, 4);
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
  std::atomic<std::size_t> connection_count_{ 0 };
  std::atomic<std::size_t> get_count_{ 0 };
  mutable std::mutex mutex_{};
  std::string bootstrap_config_json_{};
  poll_behavior poll_behavior_{ poll_behavior::respond_ok };
  std::string poll_config_json_{};
  std::function<void()> on_poll_received_{};
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> sockets_{};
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
    couchbase::core::tracing::tracer_wrapper::create(
      std::make_shared<couchbase::core::tracing::noop_tracer>(), nullptr),
    couchbase::core::metrics::meter_wrapper::create(
      std::make_shared<couchbase::core::metrics::noop_meter>(), nullptr),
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
auto
key_for_vbucket(std::uint16_t target_vbucket, std::size_t num_vbuckets) -> std::string
{
  for (int i = 0; i < 10000; ++i) {
    auto key = fmt::format("k{}", i);
    const auto crc = couchbase::core::utils::hash_crc32(key.data(), key.size());
    if (static_cast<std::uint16_t>(crc % num_vbuckets) == target_vbucket) {
      return key;
    }
  }
  return "k0";
}

void
external_network_leaves_unreachable_node_unconnected_preserves_vbucket_indexes_and_recovers(
  [[maybe_unused]] context& ctx)
{
  loopback_kv_node ext_node_0{};
  loopback_kv_node internal_node_1{};
  loopback_kv_node ext_node_1{};
  loopback_kv_node ext_node_2{};

  auto make_three_node_ext_config = [&](std::int64_t rev,
                                        std::size_t this_index,
                                        bool include_ext_1,
                                        bool include_any_ext) -> std::string {
    auto node_json = [&](std::size_t idx,
                         std::uint16_t default_port,
                         std::optional<std::uint16_t> ext_port) -> std::string {
      std::string alt_json;
      if (ext_port.has_value()) {
        alt_json = fmt::format(
          R"(,"alternateAddresses":{{"external":{{"hostname":"127.0.0.1","ports":{{"kv":{}}}}}}})",
          *ext_port);
      }
      return fmt::format(R"({{"hostname":"127.0.0.1","services":{{"kv":{}}}{}{}}})",
                         default_port,
                         idx == this_index ? R"(,"thisNode":true)" : "",
                         alt_json);
    };
    const std::string nodes = fmt::format(
      "{},{},{}",
      node_json(0, 11210, include_any_ext ? std::optional{ ext_node_0.port() } : std::nullopt),
      node_json(1,
                internal_node_1.port(),
                (include_any_ext && include_ext_1) ? std::optional{ ext_node_1.port() }
                                                   : std::nullopt),
      node_json(2, 11210, include_any_ext ? std::optional{ ext_node_2.port() } : std::nullopt));
    return fmt::format(
      R"({{"revEpoch":1,"rev":{},"name":"default","nodeLocator":"vbucket","nodesExt":[{}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0],[1],[2]]}}}})",
      rev,
      nodes);
  };

  const auto rev1_n0 = make_three_node_ext_config(1, 0, false, true);
  const auto rev1_n2 = make_three_node_ext_config(1, 2, false, true);
  const auto rev2_n0 = make_three_node_ext_config(2, 0, true, true);
  const auto rev2_n1 = make_three_node_ext_config(2, 1, true, true);
  const auto rev2_n2 = make_three_node_ext_config(2, 2, true, true);
  const auto rev3_no_ext = make_three_node_ext_config(3, 0, false, false);
  const auto rev3_mgmt_only_ext = fmt::format(
    R"({{"revEpoch":1,"rev":3,"name":"default","nodeLocator":"vbucket","nodesExt":[)"
    R"({{"hostname":"127.0.0.1","thisNode":true,"services":{{"kv":11210,"mgmt":8091}},)"
    R"("alternateAddresses":{{"external":{{"hostname":"127.0.0.1","ports":{{"mgmt":38091}}}}}}}})"
    R"(],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0],[0],[0]]}}}})");
  const auto rev4_n0 = make_three_node_ext_config(4, 0, true, true);
  const auto rev4_n1 = make_three_node_ext_config(4, 1, true, true);
  const auto rev4_n2 = make_three_node_ext_config(4, 2, true, true);

  ext_node_0.set_bootstrap_config(rev1_n0);
  ext_node_0.set_poll_response(poll_behavior::respond_ok, rev1_n0);
  internal_node_1.set_bootstrap_config(rev1_n0);
  ext_node_1.set_bootstrap_config(rev2_n1);
  ext_node_1.set_poll_response(poll_behavior::respond_ok, rev2_n1);
  ext_node_2.set_bootstrap_config(rev1_n2);
  ext_node_2.set_poll_response(poll_behavior::respond_ok, rev1_n2);

  ext_node_0.start();
  internal_node_1.start();
  ext_node_1.start();
  ext_node_2.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.network = "external";
  options.enable_tls = false;
  options.config_poll_interval = 30s;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = scaled_budget(2s);

  auto bucket = make_bucket(io, tls, ext_node_0.port(), options);

  std::atomic_bool bootstrapped{ false };
  std::atomic_bool op_vb2_done{ false };
  std::error_code op_vb2_ec{};
  std::atomic_bool op_vb1_timeout_done{ false };
  std::error_code op_vb1_timeout_ec{};
  std::size_t op_vb1_timeout_retries{ 0 };
  std::atomic_bool op_vb1_recovered_done{ false };
  std::error_code op_vb1_recovered_ec{};
  std::atomic_bool slot1_absent_under_rev1{ false };
  std::atomic_bool slot2_present_under_rev1{ false };
  std::atomic_bool connect_slot1_returned_false{ false };

  const auto key_vb1 = key_for_vbucket(1, 3);
  const auto key_vb2 = key_for_vbucket(2, 3);

  asio::steady_timer guard{ io };
  guard.expires_after(scaled_budget(4s));
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });

  auto maybe_stop = [&]() {
    if (op_vb2_done.load(std::memory_order_acquire) &&
        op_vb1_timeout_done.load(std::memory_order_acquire) &&
        op_vb1_recovered_done.load(std::memory_order_acquire)) {
      io.stop();
    }
  };

  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "external bucket bootstrap succeeds");
    bootstrapped.store(true, std::memory_order_release);

    slot1_absent_under_rev1.store(!bucket->unit_test_api().find_session_by_index(1).has_value(),
                                  std::memory_order_release);
    slot2_present_under_rev1.store(bucket->unit_test_api().find_session_by_index(2).has_value(),
                                   std::memory_order_release);
    connect_slot1_returned_false.store(!bucket->connect_session(1), std::memory_order_release);

    // Operation mapped to node 2 (after the unreachable node 1) routes to ext_node_2.
    couchbase::core::operations::get_request req_vb2{};
    req_vb2.id = couchbase::core::document_id{ "default", "_default", "_default", key_vb2 };
    req_vb2.timeout = scaled_budget(2s);
    bucket->execute(req_vb2, [&](couchbase::core::operations::get_response&& resp) {
      op_vb2_ec = resp.ctx.ec();
      op_vb2_done.store(true, std::memory_order_release);
      maybe_stop();
    });

    couchbase::core::operations::get_request req_vb1_timeout{};
    req_vb1_timeout.id = couchbase::core::document_id{ "default", "_default", "_default", key_vb1 };
    req_vb1_timeout.timeout = scaled_budget(120ms);
    bucket->execute(req_vb1_timeout, [&](couchbase::core::operations::get_response&& resp) {
      op_vb1_timeout_ec = resp.ctx.ec();
      op_vb1_timeout_retries = resp.ctx.retry_attempts();
      op_vb1_timeout_done.store(true, std::memory_order_release);

      ext_node_0.set_poll_response(poll_behavior::respond_ok, rev2_n0);
      ext_node_2.set_poll_response(poll_behavior::respond_ok, rev2_n2);
      auto cfg2 = couchbase::core::protocol::parse_config(rev2_n0, "127.0.0.1", ext_node_0.port());
      bucket->update_config(std::move(cfg2));
      maybe_stop();
    });

    // Longer-timeout op mapped to unreachable node 1 retries and succeeds once rev 2 supplies
    // node 1's external address.
    couchbase::core::operations::get_request req_vb1_recover{};
    req_vb1_recover.id = couchbase::core::document_id{ "default", "_default", "_default", key_vb1 };
    req_vb1_recover.timeout = scaled_budget(3s);
    bucket->execute(req_vb1_recover, [&](couchbase::core::operations::get_response&& resp) {
      op_vb1_recovered_ec = resp.ctx.ec();
      op_vb1_recovered_done.store(true, std::memory_order_release);
      maybe_stop();
    });
  });

  io.run();
  guard.cancel();

  // Later config where zero nodes expose the chosen non-default network must be rejected.
  auto read_bucket_rev = [&bucket]() -> std::string {
    std::string rev{};
    bucket->with_configuration([&rev](std::error_code cfg_ec, std::shared_ptr<configuration> cfg) {
      if (!cfg_ec && cfg) {
        rev = cfg->rev_str();
      }
    });
    return rev;
  };
  const auto rev_before_bad_update = read_bucket_rev();
  auto cfg3_no_ext =
    couchbase::core::protocol::parse_config(rev3_no_ext, "127.0.0.1", ext_node_0.port());
  bucket->update_config(std::move(cfg3_no_ext));
  const auto rev_after_no_ext = read_bucket_rev();

  // A config with external hostname and only non-KV ports leaves zero external KV endpoints and
  // must also be rejected so active KV sessions stay connected and polling recovers on rev 4.
  ext_node_0.set_poll_response(poll_behavior::respond_ok, rev3_mgmt_only_ext);
  ext_node_1.set_poll_response(poll_behavior::respond_ok, rev3_mgmt_only_ext);
  ext_node_2.set_poll_response(poll_behavior::respond_ok, rev3_mgmt_only_ext);
  auto cfg3_mgmt_only =
    couchbase::core::protocol::parse_config(rev3_mgmt_only_ext, "127.0.0.1", ext_node_0.port());
  bucket->update_config(std::move(cfg3_mgmt_only));
  const auto rev_after_mgmt_only = read_bucket_rev();
  const bool slot0_kept = bucket->unit_test_api().find_session_by_index(0).has_value();
  const bool slot1_kept = bucket->unit_test_api().find_session_by_index(1).has_value();
  const bool slot2_kept = bucket->unit_test_api().find_session_by_index(2).has_value();

  // Polling rev 3 (mgmt-only) through the live session leaves sessions alive; rev 4 then advances
  // and a GET still succeeds.
  auto total_polls = [&]() {
    return ext_node_0.poll_count() + ext_node_1.poll_count() + ext_node_2.poll_count();
  };
  auto wait_on_io = [&](auto&& predicate, std::chrono::milliseconds budget) -> bool {
    const auto deadline = std::chrono::steady_clock::now() + scaled_budget(budget);
    io.restart();
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
      io.run_for(10ms);
      if (io.stopped()) {
        io.restart();
      }
    }
    return predicate();
  };

  const auto polls_before = total_polls();
  bucket->fetch_config();
  assert_true(wait_on_io(
                [&]() {
                  return total_polls() >= polls_before + 1;
                },
                2s),
              "first rev 3 mgmt-only poll reached server");
  // Triggering a second poll guarantees the first poll's reply was processed and active_poll_
  // cleared before checking rev.
  bucket->fetch_config();
  assert_true(wait_on_io(
                [&]() {
                  return total_polls() >= polls_before + 2;
                },
                2s),
              "second rev 3 mgmt-only poll confirms first reply completed");
  const auto polls_after_rev3 = total_polls();
  const auto rev_after_polled_mgmt_only = read_bucket_rev();

  ext_node_0.set_poll_response(poll_behavior::respond_ok, rev4_n0);
  ext_node_1.set_poll_response(poll_behavior::respond_ok, rev4_n1);
  ext_node_2.set_poll_response(poll_behavior::respond_ok, rev4_n2);
  bucket->fetch_config();
  assert_true(wait_on_io(
                [&]() {
                  return read_bucket_rev() == "1:4";
                },
                2s),
              "bucket advanced to rev 4 after polling");
  const auto rev_after_rev4 = read_bucket_rev();

  std::atomic_bool op_after_rev4_done{ false };
  std::error_code op_after_rev4_ec{};
  couchbase::core::operations::get_request req_after_rev4{};
  req_after_rev4.id = couchbase::core::document_id{ "default", "_default", "_default", key_vb2 };
  req_after_rev4.timeout = scaled_budget(2s);
  bucket->execute(req_after_rev4, [&](couchbase::core::operations::get_response&& resp) {
    op_after_rev4_ec = resp.ctx.ec();
    op_after_rev4_done.store(true, std::memory_order_release);
  });
  assert_true(wait_on_io(
                [&]() {
                  return op_after_rev4_done.load(std::memory_order_acquire);
                },
                2s),
              "GET completed after rev 4");

  bucket->close();
  io.restart();
  io.run();
  ext_node_0.stop();
  internal_node_1.stop();
  ext_node_1.stop();
  ext_node_2.stop();

  assert_true(bootstrapped.load(std::memory_order_acquire), "bucket completed bootstrap");
  assert_eq(internal_node_1.connection_count(),
            std::size_t{ 0 },
            "unreachable node was never dialed on its default internal address");
  assert_true(slot1_absent_under_rev1.load(std::memory_order_acquire),
              "no session created at slot 1 while node 1 lacks external address");
  assert_true(slot2_present_under_rev1.load(std::memory_order_acquire),
              "node 2 stays at vbucket slot 2 despite slot 1 being unconnected");
  assert_true(connect_slot1_returned_false.load(std::memory_order_acquire),
              "connect_session returns false for unreachable slot so ops retry instead of defer");
  assert_true(op_vb2_done.load(std::memory_order_acquire), "vbucket 2 operation completed");
  assert_success(op_vb2_ec, "vbucket 2 operation succeeded on ext_node_2");
  assert_true(ext_node_2.get_count() >= 1, "ext_node_2 served vbucket 2 operation");
  assert_true(op_vb1_timeout_done.load(std::memory_order_acquire),
              "short-timeout op on unreachable node 1 completed");
  assert_error(op_vb1_timeout_ec, couchbase::errc::common::unambiguous_timeout);
  assert_true(op_vb1_timeout_retries > 0,
              "short-timeout op retried instead of stranding in deferred queue");
  assert_true(op_vb1_recovered_done.load(std::memory_order_acquire),
              "retried op on node 1 completed after rev 2 added external address");
  assert_success(op_vb1_recovered_ec, "retried op succeeded on ext_node_1 after rev 2");
  assert_true(ext_node_1.get_count() >= 1, "ext_node_1 served recovered vbucket 1 operation");
  assert_eq(rev_before_bad_update, std::string{ "1:2" }, "rev 2 was active before rejected update");
  assert_eq(rev_after_no_ext,
            std::string{ "1:2" },
            "rev 3 with zero external nodes was rejected keeping rev 2 intact");
  assert_eq(rev_after_mgmt_only,
            std::string{ "1:2" },
            "rev 3 with mgmt-only external ports was rejected keeping rev 2 intact");
  assert_true(slot0_kept && slot1_kept && slot2_kept,
              "all active sessions remained intact after rejecting unusable external configs");
  assert_true(polls_after_rev3 > polls_before, "bucket polled rev 3 mgmt-only config");
  assert_eq(rev_after_polled_mgmt_only,
            std::string{ "1:2" },
            "polled rev 3 mgmt-only config was rejected keeping rev 2 intact");
  assert_eq(rev_after_rev4, std::string{ "1:4" }, "bucket recovered to valid rev 4 via polling");
  assert_true(op_after_rev4_done.load(std::memory_order_acquire),
              "GET completed after rejecting mgmt-only rev 3 and polling rev 4");
  assert_success(op_after_rev4_ec, "GET succeeded after rev 4");
}

auto
external_config_json(std::int64_t rev,
                     std::size_t this_index,
                     const std::vector<std::optional<std::uint16_t>>& external_ports) -> std::string
{
  std::string nodes;
  for (std::size_t i = 0; i < external_ports.size(); ++i) {
    nodes += fmt::format(R"({}{{"hostname":"internal-{}.invalid","services":{{"kv":11210}}{}{}}})",
                         i == 0 ? "" : ",",
                         i,
                         i == this_index ? R"(,"thisNode":true)" : "",
                         external_ports[i]
                           ? fmt::format(R"(,"alternateAddresses":{{"external":)"
                                         R"({{"hostname":"127.0.0.1","ports":{{"kv":{}}}}}}})",
                                         *external_ports[i])
                           : "");
  }
  return fmt::format(
    R"({{"revEpoch":1,"rev":{},"name":"default","nodeLocator":"vbucket","nodesExt":[{}],)"
    R"("vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0],[1],[2]]}}}})",
    rev,
    nodes);
}

void
restarted_session_keeps_its_slot_behind_an_unreachable_node([[maybe_unused]] context& ctx)
{
  loopback_kv_node node_0{};
  loopback_kv_node node_2{};
  const std::vector<std::optional<std::uint16_t>> ports{ node_0.port(),
                                                         std::nullopt,
                                                         node_2.port() };
  node_0.set_bootstrap_config(external_config_json(1, 0, ports));
  node_2.set_bootstrap_config(external_config_json(1, 2, ports));
  node_0.start();
  node_2.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.network = "external";
  options.enable_tls = false;
  options.config_poll_interval = 30s;
  auto bucket = make_bucket(io, tls, node_0.port(), options);

  auto run_until = [&io](auto&& predicate) -> bool {
    const auto deadline = std::chrono::steady_clock::now() + scaled_budget(3s);
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_for(10ms);
    }
    return predicate();
  };
  auto connected_at = [&bucket](std::size_t slot, std::uint16_t port) -> bool {
    const auto session = bucket->unit_test_api().find_session_by_index(slot);
    return session && session->is_bootstrapped() && !session->is_stopped() &&
           session->bootstrap_port_number() == port;
  };

  bucket->bootstrap([](std::error_code, const configuration&) {
  });
  const bool connected = run_until([&]() {
    return connected_at(0, node_0.port()) && connected_at(2, node_2.port());
  });

  if (auto session = bucket->unit_test_api().find_session_by_index(2); session) {
    session->stop(couchbase::retry_reason::do_not_retry);
  }
  const bool reconnected = run_until([&]() {
    return node_2.connection_count() == 2 && connected_at(2, node_2.port());
  });
  const bool slot_1_empty = !bucket->unit_test_api().find_session_by_index(1).has_value();

  bucket->close();
  io.restart();
  io.run();
  node_0.stop();
  node_2.stop();

  assert_true(connected, "slots 0 and 2 connected, slot 1 has no external address");
  assert_true(reconnected, "the restarted session is back at slot 2");
  assert_true(slot_1_empty, "slot 1 stays unconnected");
}

struct recording_ping_collector : couchbase::core::diag::ping_collector {
  struct reporter : couchbase::core::diag::ping_reporter {
    explicit reporter(recording_ping_collector& owner)
      : owner_{ owner }
    {
    }
    void report(couchbase::core::diag::endpoint_ping_info&& info) override
    {
      owner_.reports.push_back(std::move(info));
    }
    recording_ping_collector& owner_;
  };

  auto build_reporter() -> std::shared_ptr<couchbase::core::diag::ping_reporter> override
  {
    return std::make_shared<reporter>(*this);
  }

  std::vector<couchbase::core::diag::endpoint_ping_info> reports{};
};

void
ping_connects_the_slot_behind_an_unreachable_node([[maybe_unused]] context& ctx)
{
  loopback_kv_node node_0{};
  loopback_kv_node node_2{};
  const std::vector<std::optional<std::uint16_t>> ports{ node_0.port(),
                                                         std::nullopt,
                                                         node_2.port() };
  node_0.set_bootstrap_config(external_config_json(1, 0, ports));
  node_2.set_bootstrap_config(external_config_json(1, 2, ports));
  node_0.start();
  node_2.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.network = "external";
  options.enable_tls = false;
  options.enable_lazy_connections = true;
  options.config_poll_interval = 30s;
  auto bucket = make_bucket(io, tls, node_0.port(), options);

  auto collector = std::make_shared<recording_ping_collector>();
  bool slot_2_absent_before_ping{ false };
  bucket->bootstrap([&](std::error_code, const configuration&) {
    slot_2_absent_before_ping = !bucket->unit_test_api().find_session_by_index(2).has_value();
    bucket->ping(collector, scaled_budget(1s));
  });
  const auto deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  auto slot_2 = [&bucket]() {
    return bucket->unit_test_api().find_session_by_index(2);
  };
  while (!slot_2().has_value() && std::chrono::steady_clock::now() < deadline) {
    io.restart();
    io.run_for(10ms);
  }
  const auto session = slot_2();
  const auto port = session ? session->bootstrap_port_number() : std::uint16_t{ 0 };
  const auto expected_remote = fmt::format("127.0.0.1:{}", node_2.port());
  const bool reported = std::any_of(
    collector->reports.begin(), collector->reports.end(), [&expected_remote](const auto& info) {
      return info.remote == expected_remote &&
             info.state == couchbase::core::diag::ping_state::error;
    });

  bucket->close();
  io.restart();
  io.run();
  node_0.stop();
  node_2.stop();

  assert_true(slot_2_absent_before_ping, "a lazy bucket opens no session before the ping");
  assert_true(reported, "ping reports the reachable node that has no session yet");
  assert_eq(port, node_2.port(), "ping connected node 2 at slot 2");
}

void
lazy_bucket_behind_a_load_balancer_learns_the_missing_external_address(
  [[maybe_unused]] context& ctx)
{
  loopback_kv_node load_balancer{};
  loopback_kv_node node_0{};
  loopback_kv_node node_1{};
  loopback_kv_node node_2{};
  const std::vector<std::optional<std::uint16_t>> before{ node_0.port(),
                                                          std::nullopt,
                                                          node_2.port() };
  const std::vector<std::optional<std::uint16_t>> after{ node_0.port(),
                                                         node_1.port(),
                                                         node_2.port() };
  // The load balancer forwards to node 0. Every later connection or poll sees rev 2.
  load_balancer.set_bootstrap_config(external_config_json(1, 0, before));
  load_balancer.set_poll_response(poll_behavior::respond_ok, external_config_json(2, 0, after));
  std::size_t index{ 0 };
  for (auto* node : { &node_0, &node_1, &node_2 }) {
    node->set_bootstrap_config(external_config_json(2, index, after));
    node->set_poll_response(poll_behavior::respond_ok, external_config_json(2, index, after));
    ++index;
  }
  for (auto* node : { &load_balancer, &node_0, &node_1, &node_2 }) {
    node->start();
  }

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.network = "external";
  options.enable_tls = false;
  options.enable_lazy_connections = true;
  options.bootstrap_timeout = scaled_budget(500ms);
  options.config_poll_interval = 100ms;
  options.config_poll_floor = 50ms;
  auto bucket = make_bucket(io, tls, load_balancer.port(), options);

  bool done{ false };
  std::error_code bootstrap_ec{};
  std::error_code op_ec{};
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    bootstrap_ec = ec;
    couchbase::core::operations::get_request req{};
    req.id =
      couchbase::core::document_id{ "default", "_default", "_default", key_for_vbucket(1, 3) };
    req.timeout = scaled_budget(3s);
    bucket->execute(req, [&](couchbase::core::operations::get_response&& resp) {
      op_ec = resp.ctx.ec();
      done = true;
    });
  });
  const auto deadline = std::chrono::steady_clock::now() + scaled_budget(3500ms);
  while (!done && std::chrono::steady_clock::now() < deadline) {
    io.restart();
    io.run_for(10ms);
  }
  bucket->close();
  io.restart();
  io.run();
  for (auto* node : { &load_balancer, &node_0, &node_1, &node_2 }) {
    node->stop();
  }

  assert_success(bootstrap_ec, "initial bootstrap via load balancer succeeded");
  assert_true(done, "the operation completed");
  assert_success(op_ec, "the operation succeeds once rev 2 publishes the address of node 1");
}

void
poll_tries_the_next_session_after_a_map_without_the_active_network([[maybe_unused]] context& ctx)
{
  loopback_kv_node node_0{};
  loopback_kv_node node_2{};
  const std::vector<std::optional<std::uint16_t>> ports{ node_0.port(),
                                                         std::nullopt,
                                                         node_2.port() };
  const std::vector<std::optional<std::uint16_t>> none(3, std::nullopt);
  node_0.set_bootstrap_config(external_config_json(1, 0, ports));
  node_0.set_poll_response(poll_behavior::respond_ok, external_config_json(1, 0, ports));
  node_2.set_bootstrap_config(external_config_json(1, 2, ports));
  node_2.set_poll_response(poll_behavior::respond_ok, external_config_json(1, 2, ports));
  node_0.start();
  node_2.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.network = "external";
  options.enable_tls = false;
  options.config_poll_interval = 30s;
  options.config_poll_floor = 30s;
  auto bucket = make_bucket(io, tls, node_0.port(), options);
  auto run_until = [&io](auto&& predicate, std::chrono::milliseconds budget) -> bool {
    const auto deadline = std::chrono::steady_clock::now() + scaled_budget(budget);
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_for(10ms);
    }
    return predicate();
  };
  bucket->bootstrap([](std::error_code, const configuration&) {
  });
  const bool connected = run_until(
    [&]() {
      const auto session = bucket->unit_test_api().find_session_by_index(2);
      return session && session->is_bootstrapped();
    },
    2s);
  run_until(
    []() {
      return false;
    },
    100ms);

  node_0.set_poll_response(poll_behavior::respond_ok, external_config_json(2, 0, none));
  node_2.set_poll_response(poll_behavior::respond_ok, external_config_json(2, 2, none));
  const auto polls_0 = node_0.poll_count();
  const auto polls_2 = node_2.poll_count();
  bucket->fetch_config();
  const bool both_polled = run_until(
    [&]() {
      return node_0.poll_count() > polls_0 && node_2.poll_count() > polls_2;
    },
    1s);
  bucket->close();
  io.restart();
  io.run();
  node_0.stop();
  node_2.stop();

  assert_true(connected, "both external nodes connected");
  assert_true(both_polled, "a map without the active network moves the poll to the next session");
}

void
repeated_unusable_network_polls_log_error_once_per_revision([[maybe_unused]] context& ctx)
{
  struct scoped_error_capture {
    struct state {
      std::mutex mutex{};
      std::vector<std::string> errors{};
    };
    std::shared_ptr<state> state_{ std::make_shared<state>() };

    scoped_error_capture()
    {
      couchbase::logger::register_log_callback([s = state_](std::string_view msg,
                                                            couchbase::logger::log_level level,
                                                            couchbase::logger::log_location) {
        if (level == couchbase::logger::log_level::error) {
          const std::scoped_lock lock(s->mutex);
          s->errors.emplace_back(msg);
        }
      });
      couchbase::logger::set_level(couchbase::logger::log_level::trace);
    }

    ~scoped_error_capture()
    {
      couchbase::logger::unregister_log_callback();
      couchbase::logger::set_level(couchbase::logger::log_level::info);
    }

    [[nodiscard]] auto count_containing(std::string_view needle) const -> std::size_t
    {
      const std::scoped_lock lock(state_->mutex);
      std::size_t n{ 0 };
      for (const auto& line : state_->errors) {
        if (line.find(needle) != std::string::npos) {
          ++n;
        }
      }
      return n;
    }

    void clear()
    {
      const std::scoped_lock lock(state_->mutex);
      state_->errors.clear();
    }
  };

  loopback_kv_node node_0{};
  const std::vector<std::optional<std::uint16_t>> ports{ node_0.port(),
                                                         std::nullopt,
                                                         std::nullopt };
  const std::vector<std::optional<std::uint16_t>> none(3, std::nullopt);
  node_0.set_bootstrap_config(external_config_json(2, 0, ports));
  node_0.set_poll_response(poll_behavior::respond_ok, external_config_json(1, 0, none));
  node_0.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.network = "external";
  options.enable_tls = false;
  options.config_poll_interval = 30s;
  options.config_poll_floor = 50ms;
  auto bucket = make_bucket(io, tls, node_0.port(), options);

  auto run_until = [&io](auto&& predicate, std::chrono::milliseconds budget) -> bool {
    const auto deadline = std::chrono::steady_clock::now() + scaled_budget(budget);
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_for(10ms);
    }
    return predicate();
  };

  bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "bootstrap succeeds at rev 2");
    bootstrapped = true;
  });
  assert_true(run_until(
                [&]() {
                  return bootstrapped;
                },
                2s),
              "bucket bootstrapped");

  scoped_error_capture log{};
  // Older revision (1:1 < 1:2) without external addresses logs zero errors.
  auto poll_times = [&](std::size_t times) {
    for (std::size_t i = 0; i < times; ++i) {
      const auto before = node_0.poll_count();
      bucket->fetch_config();
      assert_true(run_until(
                    [&]() {
                      return node_0.poll_count() > before;
                    },
                    2s),
                  "poll reached server");
      // Drain poll completion before next fetch_config().
      run_until(
        []() {
          return false;
        },
        30ms);
    }
  };

  poll_times(3);
  const auto older_errors = log.count_containing("ignoring configuration rev=1:1");

  // Newer revision (1:3) without external addresses logs ERROR once across repeated polls.
  log.clear();
  node_0.set_poll_response(poll_behavior::respond_ok, external_config_json(3, 0, none));
  poll_times(4);
  const auto newer_rev3_errors = log.count_containing("ignoring configuration rev=1:3");

  // Distinct newer revision (1:4) logs one new ERROR.
  node_0.set_poll_response(poll_behavior::respond_ok, external_config_json(4, 0, none));
  poll_times(2);
  const auto newer_rev4_errors = log.count_containing("ignoring configuration rev=1:4");

  bucket->close();
  io.restart();
  io.run();
  node_0.stop();

  assert_eq(older_errors, std::size_t{ 0 }, "older unusable revision emits zero ERROR logs");
  assert_eq(newer_rev3_errors, std::size_t{ 1 }, "repeated rev 1:3 unusable polls log ERROR once");
  assert_eq(newer_rev4_errors, std::size_t{ 1 }, "distinct rev 1:4 logs one additional ERROR");
}

void
poll_rate_while_no_node_publishes_the_active_network([[maybe_unused]] context& ctx)
{
  loopback_kv_node node_0{};
  loopback_kv_node node_2{};
  const std::vector<std::optional<std::uint16_t>> ports{ node_0.port(),
                                                         std::nullopt,
                                                         node_2.port() };
  const std::vector<std::optional<std::uint16_t>> none(3, std::nullopt);
  node_0.set_bootstrap_config(external_config_json(1, 0, ports));
  node_0.set_poll_response(poll_behavior::respond_ok, external_config_json(1, 0, ports));
  node_2.set_bootstrap_config(external_config_json(1, 2, ports));
  node_2.set_poll_response(poll_behavior::respond_ok, external_config_json(1, 2, ports));
  node_0.start();
  node_2.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.network = "external";
  options.enable_tls = false;
  auto bucket = make_bucket(io, tls, node_0.port(), options);
  auto run_until = [&io](auto&& predicate, std::chrono::milliseconds budget) -> bool {
    const auto deadline = std::chrono::steady_clock::now() + budget;
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_for(10ms);
    }
    return predicate();
  };
  bucket->bootstrap([](std::error_code, const configuration&) {
  });
  const bool connected = run_until(
    [&]() {
      const auto session = bucket->unit_test_api().find_session_by_index(2);
      return session && session->is_bootstrapped();
    },
    scaled_budget(2s));

  node_0.set_poll_response(poll_behavior::respond_ok, external_config_json(2, 0, none));
  node_2.set_poll_response(poll_behavior::respond_ok, external_config_json(2, 2, none));
  const auto before = node_0.poll_count() + node_2.poll_count();
  bucket->fetch_config();
  run_until(
    []() {
      return false;
    },
    2s);
  const auto polls = node_0.poll_count() + node_2.poll_count() - before;
  bucket->close();
  io.restart();
  io.run();
  node_0.stop();
  node_2.stop();

  assert_true(connected, "both external nodes connected");
  assert_true(polls >= 2 && polls <= 4,
              fmt::format("one or two rounds over both sessions in 2s, polls={}", polls));
}

void
lazy_bucket_behind_a_load_balancer_skips_an_unreachable_first_slot([[maybe_unused]] context& ctx)
{
  loopback_kv_node load_balancer{};
  loopback_kv_node node_0{};
  loopback_kv_node node_1{};
  const std::vector<std::optional<std::uint16_t>> before{ std::nullopt,
                                                          node_1.port(),
                                                          std::nullopt };
  const std::vector<std::optional<std::uint16_t>> after{ node_0.port(),
                                                         node_1.port(),
                                                         std::nullopt };
  // The load balancer forwards to node 1. Node 1 publishes rev 2 once it is asked directly.
  load_balancer.set_bootstrap_config(external_config_json(1, 1, before));
  node_0.set_bootstrap_config(external_config_json(2, 0, after));
  node_0.set_poll_response(poll_behavior::respond_ok, external_config_json(2, 0, after));
  node_1.set_bootstrap_config(external_config_json(2, 1, after));
  node_1.set_poll_response(poll_behavior::respond_ok, external_config_json(2, 1, after));
  for (auto* node : { &load_balancer, &node_0, &node_1 }) {
    node->start();
  }

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.network = "external";
  options.enable_tls = false;
  options.enable_lazy_connections = true;
  options.bootstrap_timeout = scaled_budget(500ms);
  options.config_poll_interval = 100ms;
  options.config_poll_floor = 50ms;
  auto bucket = make_bucket(io, tls, load_balancer.port(), options);

  bool done{ false };
  std::error_code bootstrap_ec{};
  std::error_code op_ec{};
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    bootstrap_ec = ec;
    couchbase::core::operations::get_request req{};
    req.id =
      couchbase::core::document_id{ "default", "_default", "_default", key_for_vbucket(0, 3) };
    req.timeout = scaled_budget(3s);
    bucket->execute(req, [&](couchbase::core::operations::get_response&& resp) {
      op_ec = resp.ctx.ec();
      done = true;
    });
  });
  const auto deadline = std::chrono::steady_clock::now() + scaled_budget(3500ms);
  while (!done && std::chrono::steady_clock::now() < deadline) {
    io.restart();
    io.run_for(10ms);
  }
  bucket->close();
  io.restart();
  io.run();
  for (auto* node : { &load_balancer, &node_0, &node_1 }) {
    node->stop();
  }

  assert_success(bootstrap_ec, "initial bootstrap via load balancer succeeded");
  assert_true(done, "the operation completed");
  assert_success(op_ec, "the poll connects slot 1, which publishes the address of node 0");
}

void
bootstrap_error_lists_the_available_networks([[maybe_unused]] context& ctx)
{
  struct scoped_log_check {
    std::shared_ptr<std::atomic_bool> listed{ std::make_shared<std::atomic_bool>(false) };

    scoped_log_check()
    {
      couchbase::logger::register_log_callback([flag = listed](std::string_view msg,
                                                               couchbase::logger::log_level,
                                                               couchbase::logger::log_location) {
        if (msg.find("available networks: [default, external]") != std::string_view::npos) {
          flag->store(true);
        }
      });
      couchbase::logger::set_level(couchbase::logger::log_level::error);
    }

    ~scoped_log_check()
    {
      couchbase::logger::unregister_log_callback();
      couchbase::logger::set_level(couchbase::logger::log_level::info);
    }
  };

  loopback_kv_node node_0{};
  node_0.set_bootstrap_config(
    external_config_json(1, 0, { node_0.port(), std::nullopt, std::nullopt }));
  node_0.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.network = "externl";
  options.enable_tls = false;
  options.bootstrap_timeout = scaled_budget(500ms);
  auto bucket = make_bucket(io, tls, node_0.port(), options);

  std::error_code bootstrap_ec{};
  bool networks_listed{ false };
  {
    scoped_log_check log_check{};
    bucket->bootstrap([&](std::error_code ec, const configuration&) {
      bootstrap_ec = ec;
      io.stop();
    });
    io.run_for(scaled_budget(3s));
    networks_listed = log_check.listed->load();
  }
  bucket->close();
  io.restart();
  io.run();
  node_0.stop();

  assert_true(bool(bootstrap_ec), "a misspelled network does not bootstrap");
  assert_true(networks_listed, "the error lists the networks the cluster publishes");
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
      { CASE(
          external_network_leaves_unreachable_node_unconnected_preserves_vbucket_indexes_and_recovers),
        {},
        timeout::network },
      { CASE(restarted_session_keeps_its_slot_behind_an_unreachable_node), {}, timeout::network },
      { CASE(ping_connects_the_slot_behind_an_unreachable_node), {}, timeout::network },
      { CASE(lazy_bucket_behind_a_load_balancer_learns_the_missing_external_address),
        {},
        timeout::network },
      { CASE(poll_tries_the_next_session_after_a_map_without_the_active_network),
        {},
        timeout::network },
      { CASE(repeated_unusable_network_polls_log_error_once_per_revision), {}, timeout::network },
      { CASE(poll_rate_while_no_node_publishes_the_active_network), {}, timeout::network },
      { CASE(lazy_bucket_behind_a_load_balancer_skips_an_unreachable_first_slot),
        {},
        timeout::network },
      { CASE(bootstrap_error_lists_the_available_networks), {}, timeout::network },
    },
  };
}

} // namespace couchbase::test
