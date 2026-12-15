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
#include "core/cluster_label_listener.hxx"
#include "core/cluster_options.hxx"
#include "core/diagnostics.hxx"
#include "core/document_id.hxx"
#include "core/impl/wait_until_ready.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/operations/document_get.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
#include "core/ping_collector.hxx"
#include "core/ping_reporter.hxx"
#include "core/service_type.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"

#include <couchbase/cluster_state.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/fail_fast_retry_strategy.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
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
using couchbase::core::service_type;
using couchbase::core::topology::configuration;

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
  auto labels = std::make_shared<couchbase::core::cluster_label_listener>();
  return std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(
      std::make_shared<couchbase::core::tracing::noop_tracer>(), labels),
    couchbase::core::metrics::meter_wrapper::create(
      std::make_shared<couchbase::core::metrics::noop_meter>(), labels),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ make_credentials(), "127.0.0.1", seed_port, options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    nullptr);
}

void
send_mcbp_response(asio::ip::tcp::socket& sock,
                   std::uint8_t opcode,
                   std::uint16_t status,
                   std::uint32_t opaque,
                   std::string_view extras = {},
                   std::string_view value = {},
                   std::uint8_t datatype = 0)
{
  const auto total_body = static_cast<std::uint32_t>(extras.size() + value.size());
  std::vector<std::uint8_t> pkt(24 + total_body, 0);
  pkt[0] = 0x81;
  pkt[1] = opcode;
  pkt[4] = static_cast<std::uint8_t>(extras.size());
  pkt[5] = datatype;
  pkt[6] = static_cast<std::uint8_t>((status >> 8U) & 0xffU);
  pkt[7] = static_cast<std::uint8_t>(status & 0xffU);
  pkt[8] = static_cast<std::uint8_t>((total_body >> 24U) & 0xffU);
  pkt[9] = static_cast<std::uint8_t>((total_body >> 16U) & 0xffU);
  pkt[10] = static_cast<std::uint8_t>((total_body >> 8U) & 0xffU);
  pkt[11] = static_cast<std::uint8_t>(total_body & 0xffU);
  pkt[12] = static_cast<std::uint8_t>((opaque >> 24U) & 0xffU);
  pkt[13] = static_cast<std::uint8_t>((opaque >> 16U) & 0xffU);
  pkt[14] = static_cast<std::uint8_t>((opaque >> 8U) & 0xffU);
  pkt[15] = static_cast<std::uint8_t>(opaque & 0xffU);
  for (std::size_t i = 0; i < extras.size(); ++i) {
    pkt[24 + i] = static_cast<std::uint8_t>(extras[i]);
  }
  for (std::size_t i = 0; i < value.size(); ++i) {
    pkt[24 + extras.size() + i] = static_cast<std::uint8_t>(value[i]);
  }
  std::error_code ec;
  asio::write(sock, asio::buffer(pkt), ec);
}

// Multi-connection loopback MCBP server for testing session invalidation, reconnects, and GETs.
class multi_conn_kv_server
{
public:
  using get_handler =
    std::function<void(std::size_t conn_idx, asio::ip::tcp::socket& sock, std::uint32_t opaque)>;

  multi_conn_kv_server()
    : acceptor_{ io_, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 } }
    , port_{ acceptor_.local_endpoint().port() }
  {
  }

  ~multi_conn_kv_server()
  {
    stop();
  }

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  void set_config_json(std::string json)
  {
    config_json_ = std::move(json);
  }

  void set_error_map_json(std::string json)
  {
    error_map_json_ = std::move(json);
  }

  void set_hello_features(std::vector<std::uint16_t> features)
  {
    hello_features_ = std::move(features);
  }

  void set_get_handler(get_handler handler)
  {
    get_handler_ = std::move(handler);
  }

  [[nodiscard]] auto select_bucket_count() const -> std::size_t
  {
    return select_bucket_count_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto connection_count() const -> std::size_t
  {
    return connection_count_.load(std::memory_order_acquire);
  }

  void start()
  {
    do_accept();
    io_thread_ = std::thread([this]() {
      io_.run();
    });
  }

  void close_connection(std::size_t idx)
  {
    asio::post(io_, [this, idx]() {
      if (idx < sockets_.size() && sockets_[idx] != nullptr) {
        std::error_code ec;
        sockets_[idx]->close(ec);
      }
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
      io_.stop();
    });
    if (io_thread_.joinable()) {
      io_thread_.join();
    }
  }

private:
  void do_accept()
  {
    auto sock = std::make_shared<asio::ip::tcp::socket>(io_);
    acceptor_.async_accept(*sock, [this, sock](std::error_code ec) {
      if (ec || stopped_.load(std::memory_order_acquire)) {
        return;
      }
      const auto idx = connection_count_.fetch_add(1, std::memory_order_acq_rel);
      sockets_.push_back(sock);
      read_header(sock, idx);
      do_accept();
    });
  }

  void read_header(const std::shared_ptr<asio::ip::tcp::socket>& sock, std::size_t conn_idx)
  {
    auto hdr = std::make_shared<std::array<std::uint8_t, 24>>();
    asio::async_read(
      *sock, asio::buffer(*hdr), [this, sock, conn_idx, hdr](std::error_code ec, std::size_t) {
        if (ec || stopped_.load(std::memory_order_acquire)) {
          return;
        }
        const std::uint8_t opcode = (*hdr)[1];
        const std::uint32_t bodylen = (static_cast<std::uint32_t>((*hdr)[8]) << 24U) |
                                      (static_cast<std::uint32_t>((*hdr)[9]) << 16U) |
                                      (static_cast<std::uint32_t>((*hdr)[10]) << 8U) |
                                      static_cast<std::uint32_t>((*hdr)[11]);
        const std::uint32_t opaque = (static_cast<std::uint32_t>((*hdr)[12]) << 24U) |
                                     (static_cast<std::uint32_t>((*hdr)[13]) << 16U) |
                                     (static_cast<std::uint32_t>((*hdr)[14]) << 8U) |
                                     static_cast<std::uint32_t>((*hdr)[15]);
        auto dispatch = [this, sock, conn_idx, opcode, opaque]() {
          handle_packet(sock, conn_idx, opcode, opaque);
          if (!stopped_.load(std::memory_order_acquire) && sock->is_open()) {
            read_header(sock, conn_idx);
          }
        };
        if (bodylen > 0) {
          auto body = std::make_shared<std::vector<std::uint8_t>>(bodylen);
          asio::async_read(
            *sock,
            asio::buffer(*body),
            [body, dispatch = std::move(dispatch)](std::error_code bec, std::size_t) {
              if (!bec) {
                dispatch();
              }
            });
        } else {
          dispatch();
        }
      });
  }

  void handle_packet(const std::shared_ptr<asio::ip::tcp::socket>& sock,
                     std::size_t conn_idx,
                     std::uint8_t opcode,
                     std::uint32_t opaque)
  {
    if (opcode == 0x1f) { // hello
      std::string features_bytes;
      for (const auto f : hello_features_) {
        features_bytes.push_back(static_cast<char>((f >> 8U) & 0xffU));
        features_bytes.push_back(static_cast<char>(f & 0xffU));
      }
      send_mcbp_response(*sock, opcode, 0, opaque, {}, features_bytes);
    } else if (opcode == 0x20) { // sasl_list_mechs
      send_mcbp_response(*sock, opcode, 0, opaque, {}, "PLAIN");
    } else if (opcode == 0x21) { // sasl_auth
      send_mcbp_response(*sock, opcode, 0, opaque);
    } else if (opcode == 0xfe) { // get_error_map
      send_mcbp_response(*sock, opcode, 0, opaque, {}, error_map_json_, 0x01);
    } else if (opcode == 0x89) { // select_bucket
      select_bucket_count_.fetch_add(1, std::memory_order_acq_rel);
      send_mcbp_response(*sock, opcode, 0, opaque);
    } else if (opcode == 0xb5) { // get_cluster_config
      send_mcbp_response(*sock, opcode, 0, opaque, {}, config_json_, 0x01);
    } else if (opcode == 0x0a) { // noop
      send_mcbp_response(*sock, opcode, 0, opaque);
    } else if (opcode == 0x00) { // get
      if (get_handler_) {
        get_handler_(conn_idx, *sock, opaque);
      } else {
        const std::string flags(4, '\0');
        send_mcbp_response(*sock, opcode, 0, opaque, flags, "\"ok\"", 0x01);
      }
    }
  }

  asio::io_context io_{};
  asio::ip::tcp::acceptor acceptor_;
  std::uint16_t port_;
  std::string config_json_{};
  std::string error_map_json_{};
  std::vector<std::uint16_t> hello_features_{};
  get_handler get_handler_{};
  std::atomic_bool stopped_{ false };
  std::atomic<std::size_t> select_bucket_count_{ 0 };
  std::atomic<std::size_t> connection_count_{ 0 };
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> sockets_{};
  std::thread io_thread_{};
};

class collecting_ping_reporter : public couchbase::core::diag::ping_reporter
{
public:
  collecting_ping_reporter(std::mutex& mutex,
                           couchbase::core::diag::ping_result& result,
                           std::atomic<std::size_t>& pending,
                           std::function<void()> on_done)
    : mutex_{ mutex }
    , result_{ result }
    , pending_{ pending }
    , on_done_{ std::move(on_done) }
  {
  }

  void report(couchbase::core::diag::endpoint_ping_info&& info) override
  {
    {
      const std::scoped_lock lock(mutex_);
      result_.services[info.type].push_back(std::move(info));
    }
    if (pending_.fetch_sub(1, std::memory_order_acq_rel) == 1 && on_done_) {
      on_done_();
    }
  }

private:
  std::mutex& mutex_;
  couchbase::core::diag::ping_result& result_;
  std::atomic<std::size_t>& pending_;
  std::function<void()> on_done_;
};

class collecting_ping_collector : public couchbase::core::diag::ping_collector
{
public:
  explicit collecting_ping_collector(std::function<void()> on_done)
    : on_done_{ std::move(on_done) }
  {
  }

  auto build_reporter() -> std::shared_ptr<couchbase::core::diag::ping_reporter> override
  {
    pending_.fetch_add(1, std::memory_order_acq_rel);
    return std::make_shared<collecting_ping_reporter>(mutex_, result_, pending_, on_done_);
  }

  [[nodiscard]] auto result() const -> couchbase::core::diag::ping_result
  {
    const std::scoped_lock lock(mutex_);
    return result_;
  }

private:
  mutable std::mutex mutex_{};
  couchbase::core::diag::ping_result result_{};
  std::atomic<std::size_t> pending_{ 0 };
  std::function<void()> on_done_;
};

void
no_bucket_on_bootstrapped_session_stops_reopens_and_retries_operation([[maybe_unused]] context& ctx)
{
  multi_conn_kv_server server{};
  server.set_config_json(fmt::format(
    R"({{"revEpoch":1,"rev":1,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"thisNode":true,"hostname":"127.0.0.1","services":{{"kv":{}}}}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}}})",
    server.port()));
  server.set_get_handler(
    [](std::size_t conn_idx, asio::ip::tcp::socket& sock, std::uint32_t opaque) {
      if (conn_idx == 0) {
        send_mcbp_response(sock, 0x00, 0x0008, opaque); // NO_BUCKET
      } else {
        const std::string flags(4, '\0');
        send_mcbp_response(sock, 0x00, 0x0000, opaque, flags, "\"recovered\"", 0x01);
      }
    });
  server.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.config_poll_interval = 30s;
  options.key_value_timeout = 3s;

  auto bucket = make_bucket(io, tls, server.port(), options);
  std::atomic_bool got_response{ false };
  std::error_code get_ec{};
  std::string get_value{};

  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "initial bucket bootstrap succeeds");
    couchbase::core::operations::get_request req{
      couchbase::core::document_id{ "default", "_default", "_default", "doc-1" },
    };
    req.timeout = 3s;
    bucket->execute(std::move(req), [&](couchbase::core::operations::get_response&& resp) {
      get_ec = resp.ctx.ec();
      get_value.assign(reinterpret_cast<const char*>(resp.value.data()), resp.value.size());
      got_response = true;
      io.stop();
    });
  });

  asio::steady_timer guard{ io };
  guard.expires_after(4s);
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();

  assert_true(got_response.load(), "get operation completed after NO_BUCKET recovery");
  assert_success(get_ec, "retried get succeeded after replacement session selected bucket");
  assert_eq(get_value, std::string{ "\"recovered\"" }, "retried get returned expected document");
  assert_true(server.select_bucket_count() >= 2,
              "replacement session executed SELECT_BUCKET after NO_BUCKET");

  bucket->close();
  io.restart();
  io.run();
  server.stop();
}

void
conn_state_invalidated_error_map_status_stops_and_retries([[maybe_unused]] context& ctx)
{
  multi_conn_kv_server server{};
  server.set_hello_features({ 0x0007 }); // xerror
  server.set_error_map_json(
    R"({"version":1,"revision":1,"errors":{"e9":{"name":"CUSTOM_INVALIDATED","desc":"state invalidated","attrs":["conn-state-invalidated","retry-now"]}}})");
  server.set_config_json(fmt::format(
    R"({{"revEpoch":1,"rev":1,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"thisNode":true,"hostname":"127.0.0.1","services":{{"kv":{}}}}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}}})",
    server.port()));
  server.set_get_handler(
    [](std::size_t conn_idx, asio::ip::tcp::socket& sock, std::uint32_t opaque) {
      if (conn_idx == 0) {
        send_mcbp_response(sock, 0x00, 0x00e9, opaque); // custom conn-state-invalidated status
      } else {
        const std::string flags(4, '\0');
        send_mcbp_response(sock, 0x00, 0x0000, opaque, flags, "\"reopened\"", 0x01);
      }
    });
  server.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.config_poll_interval = 30s;
  options.key_value_timeout = 3s;

  auto bucket = make_bucket(io, tls, server.port(), options);
  std::atomic_bool got_response{ false };
  std::error_code get_ec{};
  std::string get_value{};

  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "initial bucket bootstrap succeeds");
    couchbase::core::operations::get_request req{
      couchbase::core::document_id{ "default", "_default", "_default", "doc-2" },
    };
    req.timeout = 3s;
    bucket->execute(std::move(req), [&](couchbase::core::operations::get_response&& resp) {
      get_ec = resp.ctx.ec();
      get_value.assign(reinterpret_cast<const char*>(resp.value.data()), resp.value.size());
      got_response = true;
      io.stop();
    });
  });

  asio::steady_timer guard{ io };
  guard.expires_after(4s);
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();

  assert_true(got_response.load(), "get operation completed after conn-state-invalidated recovery");
  assert_success(get_ec, "retried get succeeded after replacement session selected bucket");
  assert_eq(get_value, std::string{ "\"reopened\"" }, "retried get returned expected document");
  assert_true(server.select_bucket_count() >= 2,
              "replacement session executed SELECT_BUCKET after conn-state-invalidated");

  bucket->close();
  io.restart();
  io.run();
  server.stop();
}

void
restart_sessions_inserts_restarted_kv_session_at_kv_node_index([[maybe_unused]] context& ctx)
{
  multi_conn_kv_server server{};
  // Node 0 is query-only (no KV port); Node 1 is the sole KV node (kv_node_index == 0).
  server.set_config_json(fmt::format(
    R"({{"revEpoch":1,"rev":1,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"hostname":"127.0.0.1","services":{{"n1ql":8093}}}},{{"thisNode":true,"hostname":"127.0.0.1","services":{{"kv":{}}}}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}}})",
    server.port()));
  server.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.config_poll_interval = 30s;
  options.key_value_timeout = 3s;

  auto bucket = make_bucket(io, tls, server.port(), options);
  std::atomic_bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "bootstrap succeeds with non-KV node before KV node");
    bootstrapped = true;
    io.stop();
  });

  asio::steady_timer guard{ io };
  guard.expires_after(3s);
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();
  io.restart();
  assert_true(bootstrapped.load(), "initial bootstrap finished");

  // Drop connection 0 so remove_session() triggers restart_sessions().
  server.close_connection(0);

  // Issue a GET that requires vBucket 0 -> kv_node_index 0. If restart_sessions() wrongly stored
  // the replacement at raw node index 1, slot 0 would stay empty and routing would fail.
  std::atomic_bool get_done{ false };
  std::error_code get_ec{};
  couchbase::core::operations::get_request req{
    couchbase::core::document_id{ "default", "_default", "_default", "doc-kv-idx" },
  };
  req.timeout = 3s;
  bucket->execute(std::move(req), [&](couchbase::core::operations::get_response&& resp) {
    get_ec = resp.ctx.ec();
    get_done = true;
    io.stop();
  });

  guard.expires_after(4s);
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();

  assert_true(get_done.load(), "get completed against restarted session");
  assert_success(get_ec, "vbucket 0 routed to restarted session at kv_node_index 0");
  assert_true(bucket->unit_test_api().find_session_by_index(0).has_value(),
              "restarted session occupies kv_node_index 0");
  assert_false(bucket->unit_test_api().find_session_by_index(1).has_value(),
               "raw config.nodes index 1 is not occupied");

  bucket->close();
  io.restart();
  io.run();
  server.stop();
}

void
deferred_command_redispatches_when_topology_moves_vbucket([[maybe_unused]] context& ctx)
{
  multi_conn_kv_server live_server{};
  live_server.set_config_json(fmt::format(
    R"({{"revEpoch":1,"rev":1,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"hostname":"127.0.0.1","services":{{"kv":19999}}}},{{"thisNode":true,"hostname":"127.0.0.1","services":{{"kv":{}}}}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}}})",
    live_server.port()));
  live_server.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = true;
  options.config_poll_interval = 30s;
  options.key_value_timeout = 3s;

  auto bucket = make_bucket(io, tls, live_server.port(), options);

  // Install initial config rev=1 where vBucket 0 maps to slot 0 (stalled bootstrapping session).
  configuration cfg1{};
  cfg1.epoch = 1;
  cfg1.rev = 1;
  cfg1.node_locator = configuration::node_locator_type::vbucket;
  cfg1.vbmap = configuration::vbucket_map{ { 0 } };
  configuration::node n0{};
  n0.hostname = "127.0.0.1";
  n0.services_plain.key_value = 19999;
  configuration::node n1{};
  n1.hostname = "127.0.0.1";
  n1.services_plain.key_value = live_server.port();
  cfg1.nodes.push_back(n0);
  cfg1.nodes.push_back(n1);
  bucket->update_config(cfg1);

  // Slot 0: unbootstrapped session (!has_config()), so commands targeting slot 0 defer.
  couchbase::core::io::mcbp_session stalled_session{
    "client-id", "stalled",
    io,          couchbase::core::origin{ make_credentials(), "127.0.0.1", 19999, options },
    nullptr,     "default",
    {},
  };
  bucket->unit_test_api().add_session(0, stalled_session);

  // Slot 1: healthy bootstrapped session to live_server.
  couchbase::core::io::mcbp_session live_session{
    "client-id",
    "live",
    io,
    couchbase::core::origin{ make_credentials(), "127.0.0.1", live_server.port(), options },
    nullptr,
    "default",
    {},
  };
  std::atomic_bool live_booted{ false };
  live_session.bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "live session bootstrapped");
    live_booted = true;
    io.stop();
  });
  asio::steady_timer guard{ io };
  guard.expires_after(2s);
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();
  io.restart();
  assert_true(live_booted.load(), "live session is ready");
  bucket->unit_test_api().add_session(1, live_session);

  // Dispatch GET for vBucket 0 -> parked in deferred_commands_ behind stalled slot 0.
  std::atomic_bool get_done{ false };
  std::error_code get_ec{};
  couchbase::core::operations::get_request req{
    couchbase::core::document_id{ "default", "_default", "_default", "doc-deferred" },
  };
  req.timeout = 5s;
  bucket->execute(std::move(req), [&](couchbase::core::operations::get_response&& resp) {
    get_ec = resp.ctx.ec();
    get_done = true;
    io.stop();
  });
  assert_false(get_done.load(), "command is deferred while vbucket maps to stalled session");

  // Topology update rev=2 moves vBucket 0 to live slot 1; deferred command must drain and succeed.
  configuration cfg2 = cfg1;
  cfg2.rev = 2;
  cfg2.vbmap = configuration::vbucket_map{ { 1 } };
  bucket->update_config(cfg2);

  guard.expires_after(2s);
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();

  assert_true(get_done.load(), "deferred command drained and completed after topology move");
  assert_success(get_ec, "re-dispatched command succeeded on live slot 1");

  bucket->close();
  io.restart();
  io.run();
  live_server.stop();
}

void
bucket_ping_counts_absent_kv_sessions_as_not_ready_for_online([[maybe_unused]] context& ctx)
{
  multi_conn_kv_server node0{};
  multi_conn_kv_server node1{};
  const auto cfg_json = [&](std::size_t this_idx) {
    return fmt::format(
      R"({{"revEpoch":1,"rev":1,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"hostname":"127.0.0.1","services":{{"kv":{}}}{}}},{{"hostname":"127.0.0.1","services":{{"kv":{}}}{}}}] ,"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}}})",
      node0.port(),
      this_idx == 0 ? R"(,"thisNode":true)" : "",
      node1.port(),
      this_idx == 1 ? R"(,"thisNode":true)" : "");
  };
  node0.set_config_json(cfg_json(0));
  node1.set_config_json(cfg_json(1));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = true;
  options.config_poll_interval = 30s;

  auto bucket = make_bucket(io, tls, node0.port(), options);

  configuration cfg{};
  cfg.epoch = 1;
  cfg.rev = 1;
  cfg.node_locator = configuration::node_locator_type::vbucket;
  cfg.vbmap = configuration::vbucket_map{ { 0 } };
  configuration::node n0{};
  n0.hostname = "127.0.0.1";
  n0.services_plain.key_value = node0.port();
  configuration::node n1{};
  n1.hostname = "127.0.0.1";
  n1.services_plain.key_value = node1.port();
  cfg.nodes.push_back(n0);
  cfg.nodes.push_back(n1);
  bucket->update_config(cfg);

  auto boot_node = [&](std::uint16_t port) {
    couchbase::core::io::mcbp_session session{
      "client-id", "node",
      io,          couchbase::core::origin{ make_credentials(), "127.0.0.1", port, options },
      nullptr,     "default",
      {},
    };
    std::atomic_bool done{ false };
    session.bootstrap([&](std::error_code ec, const configuration&) {
      assert_success(ec, "session bootstrapped");
      done = true;
      io.stop();
    });
    asio::steady_timer guard{ io };
    guard.expires_after(2s);
    guard.async_wait([&](std::error_code ec) {
      if (!ec) {
        io.stop();
      }
    });
    io.run();
    guard.cancel();
    io.restart();
    assert_true(done.load(), "session ready");
    return session;
  };

  auto s0 = boot_node(node0.port());
  bucket->unit_test_api().add_session(0, s0);

  auto run_ping = [&]() {
    auto collector = std::make_shared<collecting_ping_collector>([&]() {
      io.stop();
    });
    bucket->ping(collector, 2s);
    asio::steady_timer guard{ io };
    guard.expires_after(2s);
    guard.async_wait([&](std::error_code ec) {
      if (!ec) {
        io.stop();
      }
    });
    io.run();
    guard.cancel();
    io.restart();
    return collector->result();
  };

  // With slot 1 absent from sessions_, online must be false while degraded is true.
  const auto partial_report = run_ping();
  assert_eq(partial_report.services.at(service_type::key_value).size(),
            std::size_t{ 2 },
            "ping reports both connected and absent KV nodes");
  assert_false(couchbase::core::impl::ping_predicate_satisfied(
                 partial_report, couchbase::cluster_state::online, { service_type::key_value }),
               "online is false when a required KV session is absent");
  assert_true(couchbase::core::impl::ping_predicate_satisfied(
                partial_report, couchbase::cluster_state::degraded, { service_type::key_value }),
              "degraded is true when at least one KV session is ok");

  // ping() initiated the missing lazy connection for slot 1; wait for it to bootstrap and confirm
  // a subsequent ping satisfies online without any KV traffic.
  const auto deadline = std::chrono::steady_clock::now() + 3s;
  couchbase::core::diag::ping_result full_report{};
  while (std::chrono::steady_clock::now() < deadline) {
    full_report = run_ping();
    if (couchbase::core::impl::ping_predicate_satisfied(
          full_report, couchbase::cluster_state::online, { service_type::key_value })) {
      break;
    }
    std::this_thread::sleep_for(20ms);
  }
  assert_eq(full_report.services.at(service_type::key_value).size(),
            std::size_t{ 2 },
            "ping reports both connected KV nodes");
  assert_true(couchbase::core::impl::ping_predicate_satisfied(
                full_report, couchbase::cluster_state::online, { service_type::key_value }),
              "online succeeds once ping connects the missing lazy KV session");

  bucket->close();
  io.run();
  node0.stop();
  node1.stop();
}

void
bucketless_session_does_not_stop_on_no_bucket([[maybe_unused]] context& ctx)
{
  multi_conn_kv_server server{};
  server.set_config_json(fmt::format(
    R"({{"revEpoch":1,"rev":1,"nodesExt":[{{"thisNode":true,"hostname":"127.0.0.1","services":{{"kv":{}}}}}]}})",
    server.port()));
  server.set_get_handler([](std::size_t, asio::ip::tcp::socket& sock, std::uint32_t opaque) {
    send_mcbp_response(sock, 0x00, 0x0008, opaque); // no_bucket
  });
  server.start();

  asio::io_context io{};
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  couchbase::core::io::mcbp_session session{
    "client-id", "node-0",
    io,          couchbase::core::origin{ make_credentials(), "127.0.0.1", server.port(), options },
    nullptr,
  };

  std::atomic_bool bootstrapped{ false };
  session.bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "bucket-less session bootstraps");
    bootstrapped = true;
    io.stop();
  });
  io.run();
  assert_true(bootstrapped.load(), "bucket-less session bootstrapped");

  std::atomic_bool get_done{ false };
  std::vector<std::byte> raw_get(24, std::byte{ 0 });
  raw_get[0] = std::byte{ 0x80 };
  raw_get[1] = std::byte{ 0x00 };
  const auto opaque = session.next_opaque();
  raw_get[12] = static_cast<std::byte>((opaque >> 24U) & 0xffU);
  raw_get[13] = static_cast<std::byte>((opaque >> 16U) & 0xffU);
  raw_get[14] = static_cast<std::byte>((opaque >> 8U) & 0xffU);
  raw_get[15] = static_cast<std::byte>(opaque & 0xffU);

  io.restart();
  session.write_and_subscribe(opaque,
                              std::move(raw_get),
                              [&](std::error_code,
                                  couchbase::retry_reason,
                                  couchbase::core::io::mcbp_message&&,
                                  std::optional<couchbase::core::key_value_error_map_info>) {
                                get_done = true;
                                io.stop();
                              });
  io.run();

  const bool still_running = !session.is_stopped();
  session.stop(couchbase::retry_reason::do_not_retry);
  io.restart();
  io.run();
  server.stop();

  assert_true(get_done.load(), "bucket-less session delivered no_bucket response to caller");
  assert_true(still_running, "bucket-less session stayed open after receiving no_bucket");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(no_bucket_on_bootstrapped_session_stops_reopens_and_retries_operation),
        {},
        timeout::network },
      { CASE(conn_state_invalidated_error_map_status_stops_and_retries), {}, timeout::network },
      { CASE(restart_sessions_inserts_restarted_kv_session_at_kv_node_index),
        {},
        timeout::network },
      { CASE(deferred_command_redispatches_when_topology_moves_vbucket), {}, timeout::network },
      { CASE(bucket_ping_counts_absent_kv_sessions_as_not_ready_for_online), {}, timeout::network },
      { CASE(bucketless_session_does_not_stop_on_no_bucket), {}, timeout::network },
    },
  };
}

} // namespace couchbase::test
