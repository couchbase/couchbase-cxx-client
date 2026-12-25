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
#include "core/cluster.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_label_listener.hxx"
#include "core/cluster_options.hxx"
#include "core/config_listener.hxx"
#include "core/error_context/key_value_status_code.hxx"
#include "core/impl/dns_srv_tracker.hxx"
#include "core/io/dns_config.hxx"
#include "core/io/http_session_manager.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
#include "core/protocol/cmd_get_cluster_config.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ip/udp.hpp>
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
#include <future>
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
using couchbase::core::topology::configuration;

class counting_config_listener : public couchbase::core::config_listener
{
public:
  explicit counting_config_listener(std::function<void(const configuration&)> cb = {})
    : cb_{ std::move(cb) }
  {
  }

  void update_config(configuration config) override
  {
    count_.fetch_add(1, std::memory_order_acq_rel);
    if (cb_) {
      cb_(config);
    }
  }

  [[nodiscard]] auto count() const -> std::size_t
  {
    return count_.load(std::memory_order_acquire);
  }

private:
  std::atomic<std::size_t> count_{ 0 };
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
encode_dns_name(std::string_view name) -> std::vector<std::uint8_t>
{
  std::vector<std::uint8_t> out;
  std::size_t pos = 0;
  while (pos < name.size()) {
    auto dot = name.find('.', pos);
    if (dot == std::string_view::npos) {
      dot = name.size();
    }
    const auto len = dot - pos;
    out.push_back(static_cast<std::uint8_t>(len));
    for (std::size_t i = pos; i < dot; ++i) {
      out.push_back(static_cast<std::uint8_t>(name[i]));
    }
    pos = dot + 1;
  }
  out.push_back(0);
  return out;
}

// Loopback UDP DNS responder answering SRV queries with a single target host/port.
class loopback_dns_srv_server
{
public:
  loopback_dns_srv_server(std::string target_host, std::uint16_t target_port)
    : socket_{ io_, asio::ip::udp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 } }
    , port_{ socket_.local_endpoint().port() }
    , target_host_{ std::move(target_host) }
    , target_port_{ target_port }
  {
  }

  ~loopback_dns_srv_server()
  {
    stop();
  }

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  void set_target(std::string target_host, std::uint16_t target_port)
  {
    const std::scoped_lock lock(target_mutex_);
    target_host_ = std::move(target_host);
    target_port_ = target_port;
  }

  [[nodiscard]] auto queries_received() const -> std::size_t
  {
    return queries_.load(std::memory_order_acquire);
  }

  void start()
  {
    do_receive();
    thread_ = std::thread([this]() {
      io_.run();
    });
  }

  void stop()
  {
    if (stopped_.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    if (!thread_.joinable()) {
      std::error_code ec;
      socket_.close(ec);
      return;
    }
    asio::post(io_, [this]() {
      std::error_code ec;
      socket_.close(ec);
    });
    thread_.join();
  }

private:
  void do_receive()
  {
    socket_.async_receive_from(
      asio::buffer(buf_), remote_, [this](std::error_code ec, std::size_t len) {
        if (ec || len < 12) {
          return;
        }
        queries_.fetch_add(1, std::memory_order_acq_rel);

        // Build minimal DNS response copying the header transaction ID and question section.
        std::vector<std::uint8_t> resp(buf_.begin(),
                                       buf_.begin() + static_cast<std::ptrdiff_t>(len));
        resp[2] = 0x81; // QR=1, RD=1
        resp[3] = 0x80; // RA=1, RCODE=0
        resp[6] = 0x00;
        resp[7] = 0x01; // ANCOUNT=1
        resp[8] = 0x00;
        resp[9] = 0x00;
        resp[10] = 0x00;
        resp[11] = 0x00;

        // Answer: pointer to QNAME at offset 12 (0xc00c), TYPE=SRV (33), CLASS=IN (1), TTL=60.
        std::string host;
        std::uint16_t port{ 0 };
        {
          const std::scoped_lock lock(target_mutex_);
          host = target_host_;
          port = target_port_;
        }
        const auto target_wire = encode_dns_name(host);
        const auto rdlength = static_cast<std::uint16_t>(6 + target_wire.size());
        resp.push_back(0xc0);
        resp.push_back(0x0c);
        resp.push_back(0x00);
        resp.push_back(0x21); // SRV
        resp.push_back(0x00);
        resp.push_back(0x01); // IN
        resp.push_back(0x00);
        resp.push_back(0x00);
        resp.push_back(0x00);
        resp.push_back(0x3c); // TTL 60
        resp.push_back(static_cast<std::uint8_t>((rdlength >> 8U) & 0xffU));
        resp.push_back(static_cast<std::uint8_t>(rdlength & 0xffU));
        // Priority=0, Weight=0, Port=port
        resp.push_back(0x00);
        resp.push_back(0x00);
        resp.push_back(0x00);
        resp.push_back(0x00);
        resp.push_back(static_cast<std::uint8_t>((port >> 8U) & 0xffU));
        resp.push_back(static_cast<std::uint8_t>(port & 0xffU));
        resp.insert(resp.end(), target_wire.begin(), target_wire.end());

        std::error_code send_ec;
        socket_.send_to(asio::buffer(resp), remote_, 0, send_ec);
        do_receive();
      });
  }

  asio::io_context io_{};
  asio::ip::udp::socket socket_;
  std::uint16_t port_;
  std::mutex target_mutex_{};
  std::string target_host_;
  std::uint16_t target_port_;
  asio::ip::udp::endpoint remote_{};
  std::array<std::uint8_t, 512> buf_{};
  std::atomic_bool stopped_{ false };
  std::atomic<std::size_t> queries_{ 0 };
  std::thread thread_{};
};

void
make_blank_configuration_does_not_double_nodes([[maybe_unused]] context& ctx)
{
  const std::vector<couchbase::core::topology::endpoint> endpoints{
    { "node1.example.com", "11210" },
    { "node2.example.com", "11211" },
  };

  const auto plain =
    couchbase::core::topology::make_blank_configuration(endpoints, /* use_tls */ false, true);
  assert_eq(plain.nodes.size(), std::size_t{ 2 }, "plain blank config keeps exact endpoint count");
  assert_eq(plain.nodes[0].hostname, std::string{ "node1.example.com" }, "first hostname matches");
  assert_eq(plain.nodes[0].services_plain.key_value.value_or(0),
            std::uint16_t{ 11210 },
            "first plain KV port matches");
  assert_eq(plain.nodes[1].hostname, std::string{ "node2.example.com" }, "second hostname matches");
  assert_eq(plain.nodes[1].services_plain.key_value.value_or(0),
            std::uint16_t{ 11211 },
            "second plain KV port matches");

  const auto tls =
    couchbase::core::topology::make_blank_configuration(endpoints, /* use_tls */ true, false);
  assert_eq(tls.nodes.size(), std::size_t{ 2 }, "TLS blank config keeps exact endpoint count");
  assert_eq(tls.nodes[0].services_tls.key_value.value_or(0),
            std::uint16_t{ 11210 },
            "first TLS KV port matches");
  assert_eq(tls.nodes[1].services_tls.key_value.value_or(0),
            std::uint16_t{ 11211 },
            "second TLS KV port matches");
}

void
bucket_rejects_mapless_configs_on_initial_open_and_forced_updates([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = true;
  options.config_poll_interval = 10s;
  options.config_poll_floor = 50ms;

  auto bucket = std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ make_credentials(), "127.0.0.1", 11210, options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    nullptr);

  auto listener = std::make_shared<counting_config_listener>();
  bucket->on_configuration_update(listener);

  // Initial config with absent vbmap must be rejected.
  configuration initial_no_map{};
  initial_no_map.epoch = 1;
  initial_no_map.rev = 1;
  initial_no_map.node_locator = configuration::node_locator_type::vbucket;
  bucket->update_config(initial_no_map);
  assert_false(bucket->is_configured(), "initial absent-vbmap config is rejected");
  assert_eq(listener->count(), std::size_t{ 0 }, "listeners are not notified on map-less reject");

  // Install a valid config.
  configuration valid{};
  valid.epoch = 1;
  valid.rev = 10;
  valid.node_locator = configuration::node_locator_type::vbucket;
  valid.vbmap = configuration::vbucket_map{ { 0 } };
  configuration::node n{};
  n.hostname = "127.0.0.1";
  n.services_plain.key_value = 11210;
  valid.nodes.push_back(n);
  bucket->update_config(valid);
  assert_true(bucket->is_configured(), "valid config initializes bucket");
  assert_eq(listener->count(), std::size_t{ 1 }, "valid config notifies listener");

  // Forced config with absent vbmap must be rejected without notifying listeners.
  configuration forced_no_map{};
  forced_no_map.epoch = 2;
  forced_no_map.rev = 1;
  forced_no_map.force = true;
  forced_no_map.node_locator = configuration::node_locator_type::vbucket;
  bucket->update_config(forced_no_map);
  assert_eq(listener->count(), std::size_t{ 1 }, "forced absent-vbmap config is rejected");

  // Forced config with empty vbmap must be rejected without notifying listeners.
  configuration forced_empty_map{};
  forced_empty_map.epoch = 2;
  forced_empty_map.rev = 2;
  forced_empty_map.force = true;
  forced_empty_map.node_locator = configuration::node_locator_type::vbucket;
  forced_empty_map.vbmap = configuration::vbucket_map{};
  bucket->update_config(forced_empty_map);
  assert_eq(listener->count(), std::size_t{ 1 }, "forced empty-vbmap config is rejected");

  // Verify the original rev 10 vbmap is still intact.
  std::shared_ptr<configuration> stored{};
  bucket->with_configuration([&](std::error_code ec, std::shared_ptr<configuration> cfg) {
    assert_success(ec, "with_configuration succeeds");
    stored = std::move(cfg);
  });
  assert_true(stored != nullptr, "stored configuration exists");
  assert_eq(stored->rev.value_or(0), std::int64_t{ 10 }, "stored rev remains 10");
  assert_true(stored->vbmap.has_value() && stored->vbmap->size() == 1,
              "stored vbmap remains intact");

  bucket->close();
  io.run();
}

void
dns_srv_tracker_throttles_refreshes_and_does_not_push_blank_configs([[maybe_unused]] context& ctx)
{
  loopback_dns_srv_server dns{ "127.0.0.1", 19110 };
  dns.start();

  asio::io_context io{};
  couchbase::core::io::dns::dns_config dns_cfg{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
  auto tracker = std::make_shared<couchbase::core::impl::dns_srv_tracker>(
    io, "cluster.test.local", dns_cfg, /* use_tls */ false, /* refresh_cooldown */ 10s);

  auto cfg_listener = std::make_shared<counting_config_listener>();
  tracker->register_config_listener(cfg_listener);

  std::atomic<std::size_t> refresh_callbacks{ 0 };
  couchbase::core::origin::node_list resolved_nodes{};
  tracker->on_refresh([&](couchbase::core::origin::node_list nodes) {
    resolved_nodes = std::move(nodes);
    refresh_callbacks.fetch_add(1, std::memory_order_acq_rel);
    // Clearing the callback re-entrantly must not deadlock on refresh_callback_mutex_.
    tracker->clear_refresh_callback();
    io.stop();
  });

  tracker->report_bootstrap_success({ "127.0.0.1:11210" });
  tracker->report_bootstrap_error("127.0.0.1:11210", couchbase::errc::common::unambiguous_timeout);

  asio::steady_timer guard{ io };
  guard.expires_after(scaled_budget(2s));
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();
  io.restart();

  assert_eq(refresh_callbacks.load(std::memory_order_acquire),
            std::size_t{ 1 },
            "refresh callback invoked with resolved DNS SRV seeds");
  assert_eq(resolved_nodes.size(), std::size_t{ 1 }, "one SRV seed returned");
  assert_eq(resolved_nodes[0].first, std::string{ "127.0.0.1" }, "resolved host matches");
  assert_eq(resolved_nodes[0].second, std::string{ "19110" }, "resolved port matches");
  assert_eq(
    cfg_listener->count(), std::size_t{ 0 }, "blank config is never pushed to config listeners");

  // Triggering another full failure inside the 10s cooldown must be throttled.
  tracker->report_bootstrap_success({ "127.0.0.1:11210" });
  tracker->report_bootstrap_error("127.0.0.1:11210", couchbase::errc::common::unambiguous_timeout);
  io.run();

  assert_eq(
    dns.queries_received(), std::size_t{ 1 }, "second refresh within cooldown is throttled");
  assert_eq(refresh_callbacks.load(std::memory_order_acquire),
            std::size_t{ 1 },
            "refresh callback not invoked during cooldown");

  tracker->clear_refresh_callback();
  dns.stop();
}

void
bucket_rebootstrap_keeps_bucket_alive_and_accepts_lower_rev_config([[maybe_unused]] context& ctx)
{
  // Stand up a loopback KV node representing a recreated cluster with lower (epoch, rev) = (1, 2).
  asio::io_context server_io{};
  asio::ip::tcp::acceptor acceptor{
    server_io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
  };
  const auto kv_port = acceptor.local_endpoint().port();
  const auto new_cluster_json = fmt::format(
    R"({{"revEpoch":1,"rev":2,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"thisNode":true,"hostname":"127.0.0.1","services":{{"kv":{},"n1ql":18093}}}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}}})",
    kv_port);

  auto server_sock = std::make_shared<asio::ip::tcp::socket>(server_io);
  acceptor.async_accept(*server_sock, [&](std::error_code accept_ec) {
    if (accept_ec) {
      return;
    }
    auto send_resp = [server_sock](std::uint8_t opcode,
                                   std::uint16_t status,
                                   std::uint32_t opaque,
                                   std::string_view value = {},
                                   std::uint8_t datatype = 0) {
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
      asio::write(*server_sock, asio::buffer(pkt), write_ec);
    };
    auto hdr = std::make_shared<std::array<std::uint8_t, 24>>();
    auto read_next = std::make_shared<std::function<void()>>();
    std::weak_ptr<std::function<void()>> weak_read_next = read_next;
    *read_next = [server_sock, hdr, weak_read_next, send_resp, new_cluster_json]() {
      auto next = weak_read_next.lock();
      if (!next) {
        return;
      }
      asio::async_read(
        *server_sock,
        asio::buffer(*hdr),
        [server_sock, hdr, next = std::move(next), send_resp, new_cluster_json](std::error_code ec,
                                                                                std::size_t) {
          if (ec) {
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
          auto dispatch_req = [opcode, opaque, next, send_resp, new_cluster_json]() {
            if (opcode == 0x1f) {
              send_resp(opcode, 0, opaque);
            } else if (opcode == 0x20) {
              send_resp(opcode, 0, opaque, "PLAIN");
            } else if (opcode == 0x21) {
              send_resp(opcode, 0, opaque);
            } else if (opcode == 0x89) {
              send_resp(opcode, 0, opaque);
            } else if (opcode == 0xb5) {
              send_resp(opcode, 0, opaque, new_cluster_json, 0x01);
            }
            (*next)();
          };
          if (bodylen > 0) {
            auto body = std::make_shared<std::vector<std::uint8_t>>(bodylen);
            asio::async_read(
              *server_sock,
              asio::buffer(*body),
              [body, dispatch_req = std::move(dispatch_req)](std::error_code bec, std::size_t) {
                if (!bec) {
                  dispatch_req();
                }
              });
          } else {
            dispatch_req();
          }
        });
    };
    (*read_next)();
  });
  std::thread server_thread([&server_io]() {
    server_io.run();
  });

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = true;
  options.config_poll_interval = 10s;
  options.config_poll_floor = 50ms;
  couchbase::core::origin origin{ make_credentials(), "127.0.0.1", 11210, options };

  auto http_mgr =
    std::make_shared<couchbase::core::io::http_session_manager>("client-id", io, tls, origin);
  auto labels = std::make_shared<couchbase::core::cluster_label_listener>();
  http_mgr->set_tracer(couchbase::core::tracing::tracer_wrapper::create(
    std::make_shared<couchbase::core::tracing::noop_tracer>(), labels));
  http_mgr->set_meter(couchbase::core::metrics::meter_wrapper::create(
    std::make_shared<couchbase::core::metrics::noop_meter>(), labels));
  http_mgr->set_app_telemetry_meter(std::make_shared<couchbase::core::app_telemetry_meter>());

  auto bucket = std::make_shared<couchbase::core::bucket>(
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
    origin,
    std::vector<couchbase::core::protocol::hello_feature>{},
    nullptr);
  bucket->on_configuration_update(http_mgr);

  // Seed bucket and http_session_manager with higher (epoch=5, rev=50).
  configuration old_cfg{};
  old_cfg.epoch = 5;
  old_cfg.rev = 50;
  old_cfg.node_locator = configuration::node_locator_type::vbucket;
  old_cfg.vbmap = configuration::vbucket_map{ { 0 } };
  configuration::node old_node{};
  old_node.hostname = "127.0.0.1";
  old_node.services_plain.key_value = 11210;
  old_node.services_plain.query = 8093;
  old_cfg.nodes.push_back(old_node);
  http_mgr->set_configuration(old_cfg, options);
  bucket->update_config(old_cfg);

  std::atomic_bool updated{ false };
  bucket->on_configuration_update(
    std::make_shared<counting_config_listener>([&](const configuration& cfg) {
      if (cfg.epoch == 1 && cfg.rev == 2) {
        updated = true;
        io.stop();
      }
    }));

  bucket->rebootstrap({ { "127.0.0.1", std::to_string(kv_port) } });

  asio::steady_timer guard{ io };
  guard.expires_after(scaled_budget(3s));
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();

  const bool bucket_open_after_rebootstrap = !bucket->is_closed();
  const auto updated_query_port =
    http_mgr->configuration().config.nodes.empty()
      ? std::uint16_t{ 0 }
      : http_mgr->configuration().config.nodes.at(0).services_plain.query.value_or(0);

  bucket->close();
  http_mgr->close();
  io.restart();
  io.run();
  asio::post(server_io, [&]() {
    std::error_code ignored;
    acceptor.close(ignored);
    server_sock->close(ignored);
    server_io.stop();
  });
  server_thread.join();

  assert_true(updated.load(), "rebootstrap delivered lower (epoch, rev) config from new cluster");
  assert_true(bucket_open_after_rebootstrap, "bucket stays open across rebootstrap");
  assert_eq(updated_query_port,
            std::uint16_t{ 18093 },
            "http_session_manager accepted validated lower-rev rebootstrap endpoints");
}

void
failed_bucket_bootstrap_leaves_zero_listeners_in_dns_srv_tracker([[maybe_unused]] context& ctx)
{
  // Bind and close an ephemeral port so connect fails immediately with connection refused.
  asio::io_context io{};
  asio::ip::tcp::acceptor tmp{ io,
                               asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 } };
  const auto refused_port = tmp.local_endpoint().port();
  tmp.close();

  couchbase::core::io::dns::dns_config dns_cfg{};
  auto tracker = std::make_shared<couchbase::core::impl::dns_srv_tracker>(
    io, "cluster.test.local", dns_cfg, /* use_tls */ false);

  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.bootstrap_timeout = scaled_budget(500ms);
  options.connect_timeout = scaled_budget(500ms);

  auto bucket = std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ make_credentials(), "127.0.0.1", refused_port, options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    tracker);

  std::weak_ptr<couchbase::core::bucket> bucket_probe{ bucket };
  std::error_code boot_ec{};
  std::atomic_bool done{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    boot_ec = ec;
    done = true;
    io.stop();
  });

  asio::steady_timer guard{ io };
  guard.expires_after(scaled_budget(2s));
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();

  assert_true(done.load(), "failed bootstrap invokes callback");
  assert_true(static_cast<bool>(boot_ec), "bootstrap fails against refused port");
  assert_eq(tracker->listener_count(),
            std::size_t{ 0 },
            "failed bucket bootstrap leaves zero listeners in dns_srv_tracker");

  bucket.reset();
  io.restart();
  io.run();
  assert_true(bucket_probe.expired(), "failed bucket is not retained by dns_srv_tracker");
}

class loopback_kv_server
{
public:
  explicit loopback_kv_server(std::string config_json)
    : config_json_{ std::move(config_json) }
    , acceptor_{ io_, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 } }
    , port_{ acceptor_.local_endpoint().port() }
  {
  }

  ~loopback_kv_server()
  {
    stop();
  }

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  [[nodiscard]] auto accepted_count() const -> std::size_t
  {
    return accepted_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto config_requests() const -> std::size_t
  {
    return config_requests_.load(std::memory_order_acquire);
  }

  void set_config_json(std::string json)
  {
    const std::scoped_lock lock(mutex_);
    config_json_ = std::move(json);
  }

  void set_silent(bool silent)
  {
    silent_.store(silent, std::memory_order_release);
  }

  void set_poll_config_status(std::uint16_t status)
  {
    poll_config_status_.store(status, std::memory_order_release);
  }

  void set_drop_config_polls(bool drop)
  {
    drop_config_polls_.store(drop, std::memory_order_release);
  }

  void set_poll_config_json(std::string json)
  {
    const std::scoped_lock lock(mutex_);
    poll_config_json_ = std::move(json);
  }

  void set_hold_bootstrap_config(bool hold)
  {
    hold_bootstrap_config_.store(hold, std::memory_order_release);
  }

  [[nodiscard]] auto held_bootstrap_config_count() const -> std::size_t
  {
    return held_bootstrap_config_count_.load(std::memory_order_acquire);
  }

  void release_held_bootstrap_config()
  {
    hold_bootstrap_config_.store(false, std::memory_order_release);
    asio::post(io_, [this]() {
      std::vector<held_config_reply> pending{};
      {
        const std::scoped_lock lock(mutex_);
        pending.swap(held_bootstrap_replies_);
      }
      for (auto& reply : pending) {
        if (!stopped_.load(std::memory_order_acquire)) {
          send_resp(reply.state->sock, reply.opcode, 0, reply.opaque, reply.json, 0x01);
          read_header(reply.state);
        }
      }
    });
  }

  [[nodiscard]] auto poll_requests() const -> std::size_t
  {
    return poll_requests_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto poll_error_responses() const -> std::size_t
  {
    return poll_error_responses_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto active_connections() const -> std::size_t
  {
    return active_connections_.load(std::memory_order_acquire);
  }

  void drop_active_connections()
  {
    asio::post(io_, [this]() {
      for (auto& sock : sockets_) {
        std::error_code ec;
        sock->shutdown(asio::ip::tcp::socket::shutdown_both, ec);
        sock->close(ec);
      }
      sockets_.clear();
    });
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
    if (!thread_.joinable()) {
      std::error_code ec;
      acceptor_.close(ec);
      const std::scoped_lock lock(mutex_);
      held_bootstrap_replies_.clear();
      return;
    }
    asio::post(io_, [this]() {
      std::error_code ec;
      acceptor_.close(ec);
      {
        const std::scoped_lock lock(mutex_);
        held_bootstrap_replies_.clear();
      }
      for (auto& sock : sockets_) {
        sock->close(ec);
      }
      sockets_.clear();
    });
    thread_.join();
  }

private:
  struct conn_state {
    std::shared_ptr<asio::ip::tcp::socket> sock;
    std::array<std::uint8_t, 24> hdr{};
    bool bootstrap_config_sent{ false };
    std::atomic<std::size_t>* active_counter{ nullptr };

    ~conn_state()
    {
      if (active_counter != nullptr) {
        active_counter->fetch_sub(1, std::memory_order_acq_rel);
      }
    }
  };

  void send_resp(const std::shared_ptr<asio::ip::tcp::socket>& sock,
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
    std::error_code ec;
    asio::write(*sock, asio::buffer(pkt), ec);
  }

  void accept_next()
  {
    auto sock = std::make_shared<asio::ip::tcp::socket>(io_);
    acceptor_.async_accept(*sock, [this, sock](std::error_code ec) {
      if (ec || stopped_.load(std::memory_order_acquire)) {
        return;
      }
      accepted_.fetch_add(1, std::memory_order_acq_rel);
      sockets_.push_back(sock);
      if (!silent_.load(std::memory_order_acquire)) {
        auto state = std::make_shared<conn_state>();
        state->sock = sock;
        active_connections_.fetch_add(1, std::memory_order_acq_rel);
        state->active_counter = &active_connections_;
        read_header(std::move(state));
      }
      accept_next();
    });
  }

  void read_header(std::shared_ptr<conn_state> state)
  {
    asio::async_read(
      *state->sock, asio::buffer(state->hdr), [this, state](std::error_code ec, std::size_t) {
        if (ec || stopped_.load(std::memory_order_acquire) ||
            silent_.load(std::memory_order_acquire)) {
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
        auto dispatch = [this, state, opcode, opaque]() {
          if (silent_.load(std::memory_order_acquire)) {
            return;
          }
          if (opcode == 0x1f || opcode == 0x21 || opcode == 0x89) {
            send_resp(state->sock, opcode, 0, opaque);
          } else if (opcode == 0x20) {
            send_resp(state->sock, opcode, 0, opaque, "PLAIN");
          } else if (opcode == 0xb5) {
            config_requests_.fetch_add(1, std::memory_order_acq_rel);
            const bool is_poll = state->bootstrap_config_sent;
            state->bootstrap_config_sent = true;
            if (is_poll) {
              poll_requests_.fetch_add(1, std::memory_order_acq_rel);
              if (drop_config_polls_.load(std::memory_order_acquire)) {
                read_header(state);
                return;
              }
              const auto poll_status = poll_config_status_.load(std::memory_order_acquire);
              if (poll_status != 0) {
                poll_error_responses_.fetch_add(1, std::memory_order_acq_rel);
                send_resp(state->sock, opcode, poll_status, opaque);
                read_header(state);
                return;
              }
            }
            std::string json;
            {
              const std::scoped_lock lock(mutex_);
              json = (is_poll && !poll_config_json_.empty()) ? poll_config_json_ : config_json_;
            }
            if (!is_poll && hold_bootstrap_config_.load(std::memory_order_acquire)) {
              {
                const std::scoped_lock lock(mutex_);
                held_bootstrap_replies_.push_back(
                  held_config_reply{ state, opcode, opaque, std::move(json) });
              }
              held_bootstrap_config_count_.fetch_add(1, std::memory_order_acq_rel);
              return;
            }
            send_resp(state->sock, opcode, 0, opaque, json, 0x01);
          }
          read_header(state);
        };
        if (bodylen > 0) {
          auto body = std::make_shared<std::vector<std::uint8_t>>(bodylen);
          asio::async_read(
            *state->sock,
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

  struct held_config_reply {
    std::shared_ptr<conn_state> state;
    std::uint8_t opcode{ 0 };
    std::uint32_t opaque{ 0 };
    std::string json{};
  };

  std::atomic_bool silent_{ false };
  std::atomic_bool drop_config_polls_{ false };
  std::atomic_bool hold_bootstrap_config_{ false };
  std::atomic<std::uint16_t> poll_config_status_{ 0 };
  std::atomic_bool stopped_{ false };
  std::atomic<std::size_t> accepted_{ 0 };
  std::atomic<std::size_t> active_connections_{ 0 };
  std::atomic<std::size_t> config_requests_{ 0 };
  std::atomic<std::size_t> held_bootstrap_config_count_{ 0 };
  std::atomic<std::size_t> poll_requests_{ 0 };
  std::atomic<std::size_t> poll_error_responses_{ 0 };
  std::mutex mutex_{};
  std::string config_json_;
  std::string poll_config_json_{};
  std::vector<held_config_reply> held_bootstrap_replies_{};
  asio::io_context io_{};
  asio::ip::tcp::acceptor acceptor_;
  std::uint16_t port_;
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> sockets_{};
  std::thread thread_{};
};

auto
make_kv_config_json(std::int64_t epoch, std::int64_t rev, std::uint16_t kv_port) -> std::string
{
  return fmt::format(
    R"({{"revEpoch":{},"rev":{},"name":"default","nodeLocator":"vbucket","nodesExt":[{{"thisNode":true,"hostname":"127.0.0.1","services":{{"kv":{}}}}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}}})",
    epoch,
    rev,
    kv_port);
}

void
silent_node_bootstrap_deadline_triggers_srv_refresh_and_cluster_rebootstrap(
  [[maybe_unused]] context& ctx)
{
  loopback_kv_server old_node{ "" };
  old_node.set_config_json(make_kv_config_json(5, 50, old_node.port()));
  old_node.start();

  loopback_kv_server new_node{ "" };
  new_node.set_config_json(make_kv_config_json(1, 2, new_node.port()));
  new_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", old_node.port() };
  dns.start();

  struct io_runner {
    asio::io_context io{};
    asio::executor_work_guard<asio::io_context::executor_type> work{ asio::make_work_guard(io) };
    std::thread thread{ [this]() {
      io.run();
    } };

    void stop()
    {
      work.reset();
      if (thread.joinable()) {
        thread.join();
      }
    }

    ~io_runner()
    {
      stop();
    }
  };

  struct cluster_guard {
    couchbase::core::cluster& cluster;
    bool closed{ false };

    void close()
    {
      if (closed) {
        return;
      }
      closed = true;
      std::promise<void> close_p;
      auto close_f = close_p.get_future();
      cluster.close([&close_p]() {
        close_p.set_value();
      });
      close_f.get();
    }

    ~cluster_guard()
    {
      close();
    }
  };

  io_runner runner{};

  const auto boot_timeout = scaled_budget(300ms);
  couchbase::core::cluster_options options{};
  options.enable_dns_srv = true;
  options.dns_config =
    couchbase::core::io::dns::dns_config{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
  options.bootstrap_timeout = boot_timeout;
  options.connect_timeout = boot_timeout;
  options.config_poll_interval = 30s;
  options.config_poll_floor = 50ms;

  auto cluster = couchbase::core::cluster(runner.io);
  cluster_guard cluster_cleanup{ cluster };
  {
    std::promise<std::error_code> open_p;
    auto open_f = open_p.get_future();
    cluster.open(
      couchbase::core::origin{ make_credentials(), "cluster.test.local", "11210", options },
      [&open_p](std::error_code ec) {
        open_p.set_value(ec);
      });
    assert_success(open_f.get(), "cluster opens via loopback DNS SRV server");
  }
  {
    std::promise<std::error_code> bucket_p;
    auto bucket_f = bucket_p.get_future();
    cluster.open_bucket("default", [&bucket_p](std::error_code ec) {
      bucket_p.set_value(ec);
    });
    assert_success(bucket_f.get(), "bucket opens against initial DNS SRV node");
  }

  const auto queries_before_outage = dns.queries_received();
  assert_eq(
    new_node.config_requests(), std::size_t{ 0 }, "replacement node has no traffic before outage");

  // Point SRV at the replacement node, make the old node go silent (accept TCP but never reply),
  // and drop the active connection so reconnect hits bootstrap_deadline_ with unambiguous_timeout.
  dns.set_target("127.0.0.1", new_node.port());
  old_node.set_silent(true);
  old_node.drop_active_connections();

  const auto wait_deadline = std::chrono::steady_clock::now() + scaled_budget(3s);
  while (new_node.config_requests() == 0 && std::chrono::steady_clock::now() < wait_deadline) {
    std::this_thread::sleep_for(20ms);
  }

  const auto queries_after_outage = dns.queries_received();
  const auto new_node_configs = new_node.config_requests();

  cluster_cleanup.close();
  runner.stop();
  dns.stop();
  old_node.stop();
  new_node.stop();

  assert_true(queries_after_outage > queries_before_outage,
              "bootstrap deadline on silent node triggered DNS SRV refresh");
  assert_true(new_node_configs >= 1,
              "cluster rebootstrap_from_seeds connected to replacement KV node from refreshed SRV");
}

void
rebootstrap_is_skipped_while_initial_bucket_bootstrap_is_in_flight([[maybe_unused]] context& ctx)
{
  loopback_kv_server silent_initial{ "" };
  silent_initial.set_silent(true);
  silent_initial.start();

  loopback_kv_server replacement{ "" };
  replacement.set_config_json(make_kv_config_json(1, 2, replacement.port()));
  replacement.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.bootstrap_timeout = scaled_budget(5s);
  options.connect_timeout = scaled_budget(5s);
  options.config_poll_interval = 30s;

  auto bucket = std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ make_credentials(), "127.0.0.1", silent_initial.port(), options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    nullptr);

  std::weak_ptr<couchbase::core::bucket> bucket_probe{ bucket };
  std::atomic_bool boot_done{ false };
  bucket->bootstrap([&](std::error_code, const configuration&) {
    boot_done = true;
  });

  // Trigger rebootstrap while initial bootstrap is still in flight on silent_initial.
  asio::steady_timer trigger_timer{ io };
  trigger_timer.expires_after(100ms);
  trigger_timer.async_wait([&](std::error_code ec) {
    if (!ec) {
      bucket->rebootstrap({ { "127.0.0.1", std::to_string(replacement.port()) } });
    }
  });

  asio::steady_timer close_timer{ io };
  close_timer.expires_after(300ms);
  close_timer.async_wait([&](std::error_code ec) {
    if (!ec) {
      bucket->close();
      io.stop();
    }
  });

  io.run();
  io.restart();
  io.run();

  const auto replacement_accepts = replacement.accepted_count();
  silent_initial.stop();
  replacement.stop();
  bucket.reset();

  assert_eq(replacement_accepts,
            std::size_t{ 0 },
            "rebootstrap is skipped while initial bucket bootstrap is still in flight");
  assert_true(boot_done.load(), "initial bootstrap handler completed when bucket closed");
  assert_true(bucket_probe.expired(), "bucket released cleanly without leaking sessions");
}

void
rebootstrap_preserves_existing_healthy_session_to_same_address([[maybe_unused]] context& ctx)
{
  loopback_kv_server node{ "" };
  node.set_config_json(make_kv_config_json(1, 1, node.port()));
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = true;
  options.config_poll_interval = 30s;
  options.config_poll_floor = 50ms;

  auto bucket = std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ make_credentials(), "127.0.0.1", node.port(), options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    nullptr);

  std::optional<couchbase::core::io::mcbp_session> orig_session{};
  std::atomic_bool rebootstrap_applied{ false };

  bucket->on_configuration_update(
    std::make_shared<counting_config_listener>([&](const configuration& cfg) {
      if (cfg.rev == 2) {
        rebootstrap_applied = true;
        io.stop();
      }
    }));

  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "initial bucket bootstrap succeeds");
    orig_session = bucket->unit_test_api().find_session_by_index(0);
    assert_true(orig_session.has_value(), "slot 0 has initial bootstrapped session");
    node.set_config_json(make_kv_config_json(1, 2, node.port()));
    bucket->rebootstrap({ { "127.0.0.1", std::to_string(node.port()) } });
  });

  asio::steady_timer guard{ io };
  guard.expires_after(scaled_budget(5s));
  guard.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  guard.cancel();

  const auto current_session = bucket->unit_test_api().find_session_by_index(0);
  const bool preserved = orig_session.has_value() && current_session.has_value() &&
                         current_session->id() == orig_session->id() && !orig_session->is_stopped();

  bucket->close();
  io.restart();
  io.run();
  node.stop();

  assert_true(rebootstrap_applied.load(), "rebootstrap applied rev 2 configuration");
  assert_true(preserved,
              "rebootstrap preserved existing healthy bootstrapped session at same address");
}

auto
make_two_node_kv_config_json(std::int64_t epoch,
                             std::int64_t rev,
                             std::uint16_t port_0,
                             std::uint16_t port_1,
                             std::size_t this_index) -> std::string
{
  return fmt::format(
    R"({{"revEpoch":{},"rev":{},"name":"default","nodeLocator":"vbucket","nodesExt":[{{"hostname":"127.0.0.1","services":{{"kv":{}}}{}}},{{"hostname":"127.0.0.1","services":{{"kv":{}}}{}}}],"vBucketServerMap":{{"numReplicas":1,"vBucketMap":[[0,1],[1,0]]}}}})",
    epoch,
    rev,
    port_0,
    this_index == 0 ? R"(,"thisNode":true)" : "",
    port_1,
    this_index == 1 ? R"(,"thisNode":true)" : "");
}

struct io_runner {
  asio::io_context io{};
  asio::executor_work_guard<asio::io_context::executor_type> work{ asio::make_work_guard(io) };
  std::thread thread{ [this]() {
    io.run();
  } };

  void stop()
  {
    work.reset();
    if (thread.joinable()) {
      thread.join();
    }
  }

  ~io_runner()
  {
    stop();
  }
};

struct cluster_guard {
  couchbase::core::cluster& cluster;
  bool closed{ false };

  void close()
  {
    if (closed) {
      return;
    }
    closed = true;
    std::promise<void> close_p;
    auto close_f = close_p.get_future();
    cluster.close([&close_p]() {
      close_p.set_value();
    });
    close_f.get();
  }

  ~cluster_guard()
  {
    close();
  }
};

void
run_poll_exhaustion_rebootstrap_case(bool drop_replies,
                                     std::uint16_t error_status = static_cast<std::uint16_t>(
                                       couchbase::core::key_value_status_code::unknown_command),
                                     bool lazy_connections = false)
{
  loopback_kv_server old_node_0{ "" };
  loopback_kv_server old_node_1{ "" };
  old_node_0.set_config_json(
    make_two_node_kv_config_json(5, 50, old_node_0.port(), old_node_1.port(), 0));
  old_node_1.set_config_json(
    make_two_node_kv_config_json(5, 50, old_node_0.port(), old_node_1.port(), 1));
  old_node_0.start();
  old_node_1.start();

  loopback_kv_server replacement_node{ "" };
  replacement_node.set_config_json(make_kv_config_json(1, 2, replacement_node.port()));
  replacement_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", old_node_0.port() };
  dns.start();

  io_runner runner{};

  couchbase::core::cluster_options options{};
  options.enable_dns_srv = true;
  options.enable_lazy_connections = lazy_connections;
  options.dns_config =
    couchbase::core::io::dns::dns_config{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
  options.bootstrap_timeout = scaled_budget(1s);
  options.connect_timeout = scaled_budget(1s);
  options.key_value_timeout = scaled_budget(150ms);
  options.config_poll_interval = scaled_budget(100ms);
  options.config_poll_floor = scaled_budget(50ms);

  auto cluster = couchbase::core::cluster(runner.io);
  cluster_guard cluster_cleanup{ cluster };
  {
    std::promise<std::error_code> open_p;
    auto open_f = open_p.get_future();
    cluster.open(
      couchbase::core::origin{ make_credentials(), "cluster.test.local", "11210", options },
      [&open_p](std::error_code ec) {
        open_p.set_value(ec);
      });
    assert_success(open_f.get(), "cluster opens via loopback DNS SRV server");
  }
  {
    std::promise<std::error_code> bucket_p;
    auto bucket_f = bucket_p.get_future();
    cluster.open_bucket("default", [&bucket_p](std::error_code ec) {
      bucket_p.set_value(ec);
    });
    assert_success(bucket_f.get(), "bucket opens against two-node cluster");
  }

  if (!lazy_connections) {
    const auto ready_deadline = std::chrono::steady_clock::now() + scaled_budget(3s);
    while (old_node_1.config_requests() == 0 && std::chrono::steady_clock::now() < ready_deadline) {
      std::this_thread::sleep_for(10ms);
    }
    assert_true(old_node_1.config_requests() >= 1, "second KV node bootstrapped");
    // Server increments config_requests before the client finishes processing the reply.
    std::this_thread::sleep_for(50ms);
  }

  const auto queries_before = dns.queries_received();
  assert_eq(replacement_node.config_requests(),
            std::size_t{ 0 },
            "replacement node has no traffic before poll exhaustion");

  dns.set_target("127.0.0.1", replacement_node.port());
  if (drop_replies) {
    old_node_0.set_drop_config_polls(true);
    old_node_1.set_drop_config_polls(true);
  } else {
    old_node_0.set_poll_config_status(error_status);
    old_node_1.set_poll_config_status(error_status);
  }

  const auto wait_deadline =
    std::chrono::steady_clock::now() + scaled_budget(drop_replies ? 8s : 3s);
  while (replacement_node.config_requests() == 0 &&
         std::chrono::steady_clock::now() < wait_deadline) {
    std::this_thread::sleep_for(20ms);
  }

  const auto queries_after = dns.queries_received();
  const auto replacement_configs = replacement_node.config_requests();
  const auto polls_0 = old_node_0.poll_requests();
  const auto polls_1 = old_node_1.poll_requests();

  cluster_cleanup.close();
  runner.stop();
  dns.stop();
  old_node_0.stop();
  old_node_1.stop();
  replacement_node.stop();

  assert_true(polls_0 >= 1, "first KV node received config poll");
  if (!lazy_connections) {
    assert_true(polls_1 >= 1, "second KV node received config poll");
  }
  assert_true(queries_after > queries_before,
              "bucket poll exhaustion across live KV sessions triggered DNS SRV refresh");
  assert_true(replacement_configs >= 1, "DNS SRV refresh rebootstrapped onto replacement KV node");
}

void
bucket_poll_exhaustion_on_errors_triggers_srv_refresh_and_rebootstrap([[maybe_unused]] context& ctx)
{
  run_poll_exhaustion_rebootstrap_case(/* drop_replies */ false);
}

void
bucket_poll_exhaustion_on_timeouts_triggers_srv_refresh_and_rebootstrap(
  [[maybe_unused]] context& ctx)
{
  run_poll_exhaustion_rebootstrap_case(/* drop_replies */ true);
}

void
bucket_poll_exhaustion_on_wire_temporary_failure_and_lazy_mode_triggers_srv_refresh(
  [[maybe_unused]] context& ctx)
{
  run_poll_exhaustion_rebootstrap_case(
    /* drop_replies */ false,
    static_cast<std::uint16_t>(couchbase::core::key_value_status_code::temporary_failure),
    /* lazy_connections */ true);
}

void
bucket_poll_partial_failure_does_not_trigger_srv_refresh([[maybe_unused]] context& ctx)
{
  loopback_kv_server failing_node{ "" };
  loopback_kv_server healthy_node{ "" };
  failing_node.set_config_json(
    make_two_node_kv_config_json(1, 10, failing_node.port(), healthy_node.port(), 0));
  healthy_node.set_config_json(
    make_two_node_kv_config_json(1, 10, failing_node.port(), healthy_node.port(), 1));
  failing_node.start();
  healthy_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", failing_node.port() };
  dns.start();

  io_runner runner{};

  couchbase::core::cluster_options options{};
  options.enable_dns_srv = true;
  options.dns_config =
    couchbase::core::io::dns::dns_config{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
  options.bootstrap_timeout = scaled_budget(1s);
  options.connect_timeout = scaled_budget(1s);
  options.key_value_timeout = scaled_budget(200ms);
  options.config_poll_interval = scaled_budget(80ms);
  options.config_poll_floor = scaled_budget(50ms);

  auto cluster = couchbase::core::cluster(runner.io);
  cluster_guard cluster_cleanup{ cluster };
  {
    std::promise<std::error_code> open_p;
    auto open_f = open_p.get_future();
    cluster.open(
      couchbase::core::origin{ make_credentials(), "cluster.test.local", "11210", options },
      [&open_p](std::error_code ec) {
        open_p.set_value(ec);
      });
    assert_success(open_f.get(), "cluster opens via loopback DNS SRV server");
  }
  {
    std::promise<std::error_code> bucket_p;
    auto bucket_f = bucket_p.get_future();
    cluster.open_bucket("default", [&bucket_p](std::error_code ec) {
      bucket_p.set_value(ec);
    });
    assert_success(bucket_f.get(), "bucket opens against two-node cluster");
  }

  const auto ready_deadline = std::chrono::steady_clock::now() + scaled_budget(3s);
  while (healthy_node.config_requests() == 0 && std::chrono::steady_clock::now() < ready_deadline) {
    std::this_thread::sleep_for(10ms);
  }
  assert_true(healthy_node.config_requests() >= 1, "healthy sibling KV node bootstrapped");
  // Server increments config_requests before the client finishes processing the reply.
  std::this_thread::sleep_for(50ms);

  const auto healthy_before = healthy_node.poll_requests();
  const auto queries_before = dns.queries_received();
  failing_node.set_poll_config_status(
    static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_command));

  const auto poll_deadline = std::chrono::steady_clock::now() + scaled_budget(3s);
  while (failing_node.poll_error_responses() < 2 &&
         std::chrono::steady_clock::now() < poll_deadline) {
    std::this_thread::sleep_for(20ms);
  }
  const auto healthy_target = std::max(healthy_before + 2, healthy_node.poll_requests() + 1);
  while (healthy_node.poll_requests() < healthy_target &&
         std::chrono::steady_clock::now() < poll_deadline) {
    std::this_thread::sleep_for(20ms);
  }

  const auto queries_after = dns.queries_received();
  const auto failing_errors = failing_node.poll_error_responses();
  const auto healthy_polls = healthy_node.poll_requests();

  cluster_cleanup.close();
  runner.stop();
  dns.stop();
  failing_node.stop();
  healthy_node.stop();

  assert_true(failing_errors >= 2, "failing node sent repeated post-injection error replies");
  assert_true(healthy_polls >= healthy_before + 2, "healthy sibling handled fallback polls");
  assert_eq(queries_after,
            queries_before,
            "partial poll failure with a healthy sibling does not trigger DNS SRV refresh");
}

void
bucket_poll_exhaustion_skips_srv_refresh_for_zero_kv_nodes_and_missing_network(
  [[maybe_unused]] context& ctx)
{
  {
    loopback_kv_server poll_target{ "" };
    poll_target.set_config_json(make_kv_config_json(1, 1, poll_target.port()));
    poll_target.set_poll_config_status(
      static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_command));
    poll_target.start();

    loopback_dns_srv_server dns{ "127.0.0.1", poll_target.port() };
    dns.start();

    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    couchbase::core::io::dns::dns_config dns_cfg{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
    auto tracker = std::make_shared<couchbase::core::impl::dns_srv_tracker>(
      io, "cluster.test.local", dns_cfg, /* use_tls */ false, /* refresh_cooldown */ 10s);

    couchbase::core::cluster_options options{};
    options.enable_lazy_connections = true;
    options.config_poll_interval = 30s;
    options.config_poll_floor = 50ms;
    couchbase::core::origin origin{ make_credentials(), "127.0.0.1", poll_target.port(), options };

    auto bucket = std::make_shared<couchbase::core::bucket>(
      "client-id",
      io,
      tls,
      couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
      couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
      std::make_shared<couchbase::core::orphan_reporter>(
        io, couchbase::core::orphan_reporter_options{}),
      std::make_shared<couchbase::core::app_telemetry_meter>(),
      "default",
      origin,
      std::vector<couchbase::core::protocol::hello_feature>{},
      tracker);

    couchbase::core::io::mcbp_session session(
      "client-id", {}, io, origin, nullptr, "default", {}, nullptr);
    bool session_ready{ false };
    session.bootstrap([&](std::error_code ec, const configuration&) {
      assert_success(ec, "helper session bootstrapped");
      session_ready = true;
      io.stop();
    });
    io.run_for(scaled_budget(2s));
    assert_true(session_ready, "helper session reached bootstrapped state");

    configuration zero_kv{};
    zero_kv.epoch = 1;
    zero_kv.rev = 2;
    zero_kv.node_locator = configuration::node_locator_type::vbucket;
    zero_kv.vbmap = configuration::vbucket_map{ { 0 } };
    configuration::node query_only{};
    query_only.index = 0;
    query_only.hostname = "127.0.0.1";
    query_only.services_plain.query = 8093;
    zero_kv.nodes.push_back(query_only);
    bucket->update_config(zero_kv);
    bucket->unit_test_api().add_session(0, session);

    bucket->fetch_config();
    const auto deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
    while (poll_target.poll_requests() == 0 && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_for(10ms);
    }
    io.restart();
    io.run_for(scaled_budget(150ms));

    const auto polls_seen = poll_target.poll_requests();
    const auto dns_queries = dns.queries_received();
    bucket->close();
    io.restart();
    io.run();
    dns.stop();
    poll_target.stop();

    assert_true(polls_seen >= 1, "poll reached the session");
    assert_eq(dns_queries,
              std::size_t{ 0 },
              "zero-KV-node configuration does not trigger a DNS SRV refresh");
  }

  // Missing-network temporary_failure must not refresh DNS SRV (CXXCBC-1319).
  {
    loopback_kv_server node{ "" };
    const auto valid_external_json = fmt::format(
      R"({{"revEpoch":1,"rev":1,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"thisNode":true,"hostname":"internal.local","services":{{"kv":11210}},"alternateAddresses":{{"external":{{"hostname":"127.0.0.1","ports":{{"kv":{}}}}}}}}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}}})",
      node.port());
    const std::string missing_external_json =
      R"({"revEpoch":1,"rev":2,"name":"default","nodeLocator":"vbucket","nodesExt":[{"thisNode":true,"hostname":"internal.local","services":{"kv":11210}}],"vBucketServerMap":{"numReplicas":0,"vBucketMap":[[0]]}})";
    node.set_config_json(valid_external_json);
    node.set_poll_config_json(missing_external_json);
    node.start();

    loopback_dns_srv_server dns{ "127.0.0.1", node.port() };
    dns.start();

    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    couchbase::core::io::dns::dns_config dns_cfg{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
    auto tracker = std::make_shared<couchbase::core::impl::dns_srv_tracker>(
      io, "cluster.test.local", dns_cfg, /* use_tls */ false, /* refresh_cooldown */ 10s);

    couchbase::core::cluster_options options{};
    options.network = "external";
    options.enable_tls = false;
    options.config_poll_interval = 30s;
    options.config_poll_floor = 50ms;

    auto bucket = std::make_shared<couchbase::core::bucket>(
      "client-id",
      io,
      tls,
      couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
      couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
      std::make_shared<couchbase::core::orphan_reporter>(
        io, couchbase::core::orphan_reporter_options{}),
      std::make_shared<couchbase::core::app_telemetry_meter>(),
      "default",
      couchbase::core::origin{ make_credentials(), "127.0.0.1", node.port(), options },
      std::vector<couchbase::core::protocol::hello_feature>{},
      tracker);

    bool bootstrapped{ false };
    bucket->bootstrap([&](std::error_code ec, const configuration&) {
      assert_success(ec, "external bucket bootstrapped");
      bootstrapped = true;
      io.stop();
    });
    io.run_for(scaled_budget(2s));
    assert_true(bootstrapped, "external bucket reached bootstrapped state");

    const auto polls_before = node.poll_requests();
    bucket->fetch_config();
    const auto deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
    while (node.poll_requests() <= polls_before && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_for(10ms);
    }
    io.restart();
    io.run_for(scaled_budget(150ms));

    const auto polls_after = node.poll_requests();
    const auto dns_queries = dns.queries_received();
    bucket->close();
    io.restart();
    io.run();
    dns.stop();
    node.stop();

    assert_true(polls_after > polls_before, "missing-network poll reached node");
    assert_eq(dns_queries,
              std::size_t{ 0 },
              "missing active-network config reply does not trigger a DNS SRV refresh");
  }
}

void
bucket_poll_exhaustion_after_node_removal_triggers_srv_refresh([[maybe_unused]] context& ctx)
{
  loopback_kv_server node_a{ "" };
  loopback_kv_server node_b{ "" };
  node_a.set_config_json(make_two_node_kv_config_json(5, 50, node_a.port(), node_b.port(), 0));
  node_b.set_config_json(make_two_node_kv_config_json(5, 50, node_a.port(), node_b.port(), 1));
  node_a.start();
  node_b.start();

  loopback_kv_server replacement_node{ "" };
  replacement_node.set_config_json(make_kv_config_json(1, 2, replacement_node.port()));
  replacement_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", replacement_node.port() };
  dns.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::io::dns::dns_config dns_cfg{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
  auto tracker = std::make_shared<couchbase::core::impl::dns_srv_tracker>(
    io, "cluster.test.local", dns_cfg, /* use_tls */ false, /* refresh_cooldown */ 10s);

  std::atomic_bool refresh_called{ false };
  couchbase::core::cluster_options options{};
  options.key_value_timeout = scaled_budget(200ms);
  options.config_poll_interval = 30s;
  options.config_poll_floor = 50ms;

  auto bucket = std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ make_credentials(), "127.0.0.1", node_a.port(), options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    tracker);

  tracker->on_refresh([&](couchbase::core::origin::node_list seeds) {
    refresh_called.store(true, std::memory_order_release);
    bucket->rebootstrap(std::move(seeds));
  });

  bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "two-node bucket bootstrapped");
    bootstrapped = true;
    io.stop();
  });
  io.run_for(scaled_budget(2s));
  assert_true(bootstrapped, "bucket reached bootstrapped state");

  const auto b_deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while (node_b.config_requests() == 0 && std::chrono::steady_clock::now() < b_deadline) {
    io.restart();
    io.run_for(10ms);
  }
  assert_true(node_b.config_requests() >= 1, "second KV node bootstrapped");
  io.restart();
  io.run_for(scaled_budget(50ms));

  const auto shrunk_json = fmt::format(
    R"({{"revEpoch":5,"rev":51,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"thisNode":true,"hostname":"127.0.0.1","services":{{"kv":{}}}}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0],[0]]}}}})",
    node_a.port());
  const auto shrunk_cfg =
    couchbase::core::protocol::parse_config(shrunk_json, "127.0.0.1", node_a.port());
  bucket->update_config(shrunk_cfg);

  const auto shrink_deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while (node_b.active_connections() > 0 && std::chrono::steady_clock::now() < shrink_deadline) {
    io.restart();
    io.run_for(10ms);
  }
  assert_eq(node_b.active_connections(),
            std::size_t{ 0 },
            "removed node B session was closed after two-to-one topology shrink");
  assert_eq(node_a.accepted_count(),
            std::size_t{ 1 },
            "surviving node A session was reused across topology shrink");

  node_a.set_poll_config_status(
    static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_command));
  bucket->fetch_config();

  const auto rebootstrap_deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while (replacement_node.config_requests() == 0 &&
         std::chrono::steady_clock::now() < rebootstrap_deadline) {
    io.restart();
    io.run_for(10ms);
  }

  const auto node_a_errors = node_a.poll_error_responses();
  const auto dns_queries = dns.queries_received();
  const auto replacement_configs = replacement_node.config_requests();
  const bool refreshed = refresh_called.load(std::memory_order_acquire);

  tracker->clear_refresh_callback();
  bucket->close();
  io.restart();
  io.run();
  dns.stop();
  node_a.stop();
  node_b.stop();
  replacement_node.stop();

  assert_true(node_a_errors >= 1, "surviving node A received failing poll after shrink");
  assert_true(refreshed, "dns_srv_tracker invoked refresh callback after node removal");
  assert_true(dns_queries >= 1, "poll exhaustion after node removal triggers DNS SRV query");
  assert_true(replacement_configs >= 1,
              "DNS SRV refresh after node removal rebootstraps onto replacement node");
}

void
bucket_poll_exhaustion_after_mid_poll_topology_update_skips_srv_refresh(
  [[maybe_unused]] context& ctx)
{
  loopback_kv_server node_a{ "" };
  loopback_kv_server node_c{ "" };
  node_a.set_config_json(make_kv_config_json(1, 10, node_a.port()));
  node_a.set_drop_config_polls(true);
  node_c.set_config_json(make_two_node_kv_config_json(1, 11, node_a.port(), node_c.port(), 1));
  node_a.start();
  node_c.start();

  loopback_dns_srv_server dns{ "127.0.0.1", node_a.port() };
  dns.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::io::dns::dns_config dns_cfg{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
  auto tracker = std::make_shared<couchbase::core::impl::dns_srv_tracker>(
    io, "cluster.test.local", dns_cfg, /* use_tls */ false, /* refresh_cooldown */ 10s);

  couchbase::core::cluster_options options{};
  options.config_poll_interval = 0ms;
  options.config_poll_floor = 50ms;

  auto bucket = std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ make_credentials(), "127.0.0.1", node_a.port(), options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    tracker);

  bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "single-node bucket bootstrapped");
    bootstrapped = true;
    io.stop();
  });
  io.run_for(scaled_budget(2s));
  assert_true(bootstrapped, "bucket reached bootstrapped state");

  bucket->fetch_config();
  const auto poll_deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while (node_a.poll_requests() == 0 && std::chrono::steady_clock::now() < poll_deadline) {
    io.restart();
    io.run_for(10ms);
  }
  assert_true(node_a.poll_requests() >= 1, "in-flight poll reached node A");

  const auto updated_cfg = couchbase::core::protocol::parse_config(
    make_two_node_kv_config_json(1, 11, node_a.port(), node_c.port(), 0),
    "127.0.0.1",
    node_a.port());
  bucket->update_config(updated_cfg);

  const auto c_deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while (node_c.config_requests() == 0 && std::chrono::steady_clock::now() < c_deadline) {
    io.restart();
    io.run_for(10ms);
  }
  assert_true(node_c.config_requests() >= 1, "healthy node C bootstrapped during in-flight poll");

  io.restart();
  // Config fetch timeout is clamped to at least 1 s (min_config_fetch_timeout).
  io.run_for(1200ms + scaled_budget(300ms));

  const auto dns_queries = dns.queries_received();
  bucket->close();
  io.restart();
  io.run();
  dns.stop();
  node_a.stop();
  node_c.stop();

  assert_eq(dns_queries,
            std::size_t{ 0 },
            "stale poll timeout after topology update does not erase healthy node C or refresh");
}

void
bucket_poll_exhaustion_with_no_bucket_candidate_does_not_erase_excluded_endpoint(
  [[maybe_unused]] context& ctx)
{
  loopback_kv_server node_a{ "" };
  loopback_kv_server node_b{ "" };
  node_a.set_config_json(make_two_node_kv_config_json(1, 10, node_a.port(), node_b.port(), 0));
  node_b.set_config_json(make_two_node_kv_config_json(1, 10, node_a.port(), node_b.port(), 1));
  node_a.start();
  node_b.start();

  loopback_dns_srv_server dns{ "127.0.0.1", node_a.port() };
  dns.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::io::dns::dns_config dns_cfg{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
  auto tracker = std::make_shared<couchbase::core::impl::dns_srv_tracker>(
    io, "cluster.test.local", dns_cfg, /* use_tls */ false, /* refresh_cooldown */ 10s);

  couchbase::core::cluster_options options{};
  options.key_value_timeout = scaled_budget(200ms);
  options.config_poll_interval = 30s;
  options.config_poll_floor = 50ms;

  auto bucket = std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ make_credentials(), "127.0.0.1", node_a.port(), options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    tracker);

  bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "two-node bucket bootstrapped");
    bootstrapped = true;
    io.stop();
  });
  io.run_for(scaled_budget(2s));
  assert_true(bootstrapped, "bucket reached bootstrapped state");

  const auto b_deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while (node_b.config_requests() == 0 && std::chrono::steady_clock::now() < b_deadline) {
    io.restart();
    io.run_for(10ms);
  }
  assert_true(node_b.config_requests() >= 1, "second KV node bootstrapped");
  io.restart();
  io.run_for(scaled_budget(50ms));

  node_a.set_poll_config_status(
    static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_command));
  node_b.set_poll_config_status(
    static_cast<std::uint16_t>(couchbase::core::key_value_status_code::no_bucket));

  bucket->fetch_config();
  const auto poll_deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while ((node_a.poll_error_responses() == 0 || node_b.poll_error_responses() == 0) &&
         std::chrono::steady_clock::now() < poll_deadline) {
    io.restart();
    io.run_for(10ms);
  }
  io.restart();
  io.run_for(scaled_budget(150ms));

  const auto a_errors = node_a.poll_error_responses();
  const auto b_errors = node_b.poll_error_responses();
  const auto dns_queries = dns.queries_received();

  bucket->close();
  io.restart();
  io.run();
  dns.stop();
  node_a.stop();
  node_b.stop();

  assert_true(a_errors >= 1, "node A returned eligible poll error");
  assert_true(b_errors >= 1, "node B returned no_bucket (request_canceled)");
  assert_eq(dns_queries,
            std::size_t{ 0 },
            "excluded no_bucket endpoint is not reported with sibling's eligible error");
}

auto
wait_for_bucket_revision(const std::shared_ptr<couchbase::core::bucket>& bucket,
                         std::int64_t expected_rev,
                         std::chrono::milliseconds budget) -> bool
{
  const auto deadline = std::chrono::steady_clock::now() + budget;
  while (std::chrono::steady_clock::now() < deadline) {
    std::optional<std::int64_t> observed{};
    bucket->with_configuration(
      [&observed](std::error_code ec,
                  const std::shared_ptr<couchbase::core::topology::configuration>& cfg) {
        if (!ec && cfg != nullptr && cfg->rev.has_value()) {
          observed = *cfg->rev;
        }
      });
    if (observed == expected_rev) {
      return true;
    }
    std::this_thread::sleep_for(1ms);
  }
  return false;
}

void
concurrent_topology_shrink_does_not_restore_removed_endpoint_in_tracker(
  [[maybe_unused]] context& ctx)
{
  loopback_kv_server node_a{ "" };
  loopback_kv_server node_b{ "" };
  loopback_kv_server replacement_node{ "" };
  const auto single_rev1 = fmt::format(
    R"({{"revEpoch":1,"rev":1,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"thisNode":true,"hostname":"127.0.0.1","services":{{"kv":{}}}}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0],[0]]}}}})",
    node_a.port());
  node_a.set_config_json(single_rev1);
  node_b.set_config_json(make_two_node_kv_config_json(1, 2, node_a.port(), node_b.port(), 1));
  replacement_node.set_config_json(make_kv_config_json(1, 5, replacement_node.port()));
  node_a.start();
  node_b.start();
  replacement_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", replacement_node.port() };
  dns.start();

  struct gated_bootstrap_listener : couchbase::core::impl::bootstrap_state_listener {
    std::shared_ptr<couchbase::core::impl::dns_srv_tracker> inner;
    std::chrono::milliseconds gate_budget;
    std::atomic_bool gate_armed{ false };
    std::atomic_bool timed_out{ false };
    std::mutex mu{};
    std::condition_variable cv{};
    bool entered{ false };
    bool released{ false };

    gated_bootstrap_listener(std::shared_ptr<couchbase::core::impl::dns_srv_tracker> tracker,
                             std::chrono::milliseconds budget)
      : inner(std::move(tracker))
      , gate_budget(budget)
    {
    }

    void report_bootstrap_error(const std::string& endpoint, std::error_code ec) override
    {
      inner->report_bootstrap_error(endpoint, ec);
    }

    void report_bootstrap_success(const std::vector<std::string>& endpoints) override
    {
      if (endpoints.size() == 2 && gate_armed.exchange(false, std::memory_order_acq_rel)) {
        std::unique_lock lock(mu);
        entered = true;
        cv.notify_all();
        if (!cv.wait_for(lock, gate_budget, [this]() {
              return released;
            })) {
          timed_out.store(true, std::memory_order_release);
        }
      }
      inner->report_bootstrap_success(endpoints);
    }

    void register_config_listener(
      std::shared_ptr<couchbase::core::config_listener> listener) override
    {
      inner->register_config_listener(std::move(listener));
    }

    void unregister_config_listener(
      std::shared_ptr<couchbase::core::config_listener> listener) override
    {
      inner->unregister_config_listener(std::move(listener));
    }

    void release()
    {
      const std::scoped_lock lock(mu);
      released = true;
      cv.notify_all();
    }
  };

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::io::dns::dns_config dns_cfg{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
  auto tracker = std::make_shared<couchbase::core::impl::dns_srv_tracker>(
    io, "cluster.test.local", dns_cfg, /* use_tls */ false, /* refresh_cooldown */ 10s);
  auto gated = std::make_shared<gated_bootstrap_listener>(tracker, scaled_budget(2s));

  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = true;
  options.config_poll_interval = 0ms;
  options.config_poll_floor = 50ms;

  auto bucket = std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ make_credentials(), "127.0.0.1", node_a.port(), options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    gated);

  std::atomic_bool refresh_called{ false };
  tracker->on_refresh([&](couchbase::core::origin::node_list seeds) {
    refresh_called.store(true, std::memory_order_release);
    bucket->rebootstrap(std::move(seeds));
  });

  bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "single-node lazy bucket bootstrapped");
    bootstrapped = true;
    io.stop();
  });
  io.run_for(scaled_budget(2s));
  assert_true(bootstrapped, "bucket reached bootstrapped state");

  const auto cfg_ab = couchbase::core::protocol::parse_config(
    make_two_node_kv_config_json(1, 2, node_a.port(), node_b.port(), 0),
    "127.0.0.1",
    node_a.port());
  const auto single_rev3 = fmt::format(
    R"({{"revEpoch":1,"rev":3,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"thisNode":true,"hostname":"127.0.0.1","services":{{"kv":{}}}}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0],[0]]}}}})",
    node_a.port());
  const auto cfg_a =
    couchbase::core::protocol::parse_config(single_rev3, "127.0.0.1", node_a.port());

  gated->gate_armed.store(true, std::memory_order_release);
  std::thread t1([&]() {
    bucket->update_config(cfg_ab);
  });
  bool reached{ false };
  {
    std::unique_lock lock(gated->mu);
    reached = gated->cv.wait_for(lock, scaled_budget(2s), [&]() {
      return gated->entered;
    });
  }
  if (!reached) {
    gated->release();
    t1.join();
    tracker->clear_refresh_callback();
    bucket->close();
    io.restart();
    io.run();
    dns.stop();
    node_a.stop();
    node_b.stop();
    replacement_node.stop();
  }
  assert_true(reached, "rev 2 update paused before tracker publication");
  std::thread t2([&]() {
    bucket->update_config(cfg_a);
  });
  const bool rev3_committed = wait_for_bucket_revision(bucket, 3, scaled_budget(2s));
  gated->release();
  t1.join();
  t2.join();
  const bool gate_timed_out = gated->timed_out.load(std::memory_order_acquire);
  if (!rev3_committed || gate_timed_out) {
    tracker->clear_refresh_callback();
    bucket->close();
    io.restart();
    io.run();
    dns.stop();
    node_a.stop();
    node_b.stop();
    replacement_node.stop();
  }
  assert_true(rev3_committed, "rev 3 topology shrink committed before releasing rev 2 gate");
  assert_false(gate_timed_out, "rev 2 publication gate released before timing out");

  node_a.set_poll_config_status(
    static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_command));
  bucket->fetch_config();

  const auto deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while (replacement_node.config_requests() == 0 && std::chrono::steady_clock::now() < deadline) {
    io.restart();
    io.run_for(10ms);
  }

  const auto node_a_errors = node_a.poll_error_responses();
  const auto dns_queries = dns.queries_received();
  const auto replacement_configs = replacement_node.config_requests();
  const bool refreshed = refresh_called.load(std::memory_order_acquire);

  tracker->clear_refresh_callback();
  bucket->close();
  io.restart();
  io.run();
  dns.stop();
  node_a.stop();
  node_b.stop();
  replacement_node.stop();

  assert_true(node_a_errors >= 1, "node A received failing poll after concurrent shrink");
  assert_true(refreshed, "serialized tracker publications preserved shrunk endpoint set");
  assert_true(dns_queries >= 1, "poll exhaustion triggered DNS SRV query after concurrent shrink");
  assert_true(replacement_configs >= 1,
              "DNS SRV refresh rebootstrapped onto replacement node after concurrent shrink");
}

void
lazy_poll_exhaustion_skips_srv_refresh_when_sibling_bootstraps_same_rev_mid_poll(
  [[maybe_unused]] context& ctx)
{
  loopback_kv_server node_a{ "" };
  loopback_kv_server node_b{ "" };
  node_a.set_config_json(make_two_node_kv_config_json(1, 10, node_a.port(), node_b.port(), 0));
  node_a.set_drop_config_polls(true);
  node_b.set_config_json(make_two_node_kv_config_json(1, 10, node_a.port(), node_b.port(), 1));
  node_a.start();
  node_b.start();

  loopback_dns_srv_server dns{ "127.0.0.1", node_a.port() };
  dns.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::io::dns::dns_config dns_cfg{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
  auto tracker = std::make_shared<couchbase::core::impl::dns_srv_tracker>(
    io, "cluster.test.local", dns_cfg, /* use_tls */ false, /* refresh_cooldown */ 10s);

  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = true;
  options.config_poll_interval = 0ms;
  options.config_poll_floor = 50ms;

  auto bucket = std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ make_credentials(), "127.0.0.1", node_a.port(), options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    tracker);

  bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "lazy bucket bootstrapped via node A");
    bootstrapped = true;
    io.stop();
  });
  io.run_for(scaled_budget(2s));
  assert_true(bootstrapped, "bucket reached bootstrapped state");

  bucket->fetch_config();
  const auto poll_deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while (node_a.poll_requests() == 0 && std::chrono::steady_clock::now() < poll_deadline) {
    io.restart();
    io.run_for(10ms);
  }
  assert_true(node_a.poll_requests() >= 1, "in-flight poll reached node A");

  assert_true(bucket->connect_session(1), "lazy slot 1 connects node B during in-flight poll");
  const auto b_deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while (node_b.config_requests() == 0 && std::chrono::steady_clock::now() < b_deadline) {
    io.restart();
    io.run_for(10ms);
  }
  assert_true(node_b.config_requests() >= 1, "healthy node B bootstrapped with same revision");

  io.restart();
  // Config fetch timeout is clamped to at least 1 s (min_config_fetch_timeout).
  io.run_for(1200ms + scaled_budget(300ms));

  const auto dns_queries = dns.queries_received();
  bucket->close();
  io.restart();
  io.run();
  dns.stop();
  node_a.stop();
  node_b.stop();

  assert_eq(dns_queries,
            std::size_t{ 0 },
            "poll timeout on node A does not report newly bootstrapped healthy node B as failed");
}

auto
make_three_node_kv_config_json(std::int64_t epoch,
                               std::int64_t rev,
                               std::uint16_t port_a,
                               std::uint16_t port_b,
                               std::uint16_t port_c,
                               std::size_t this_node_index) -> std::string
{
  return fmt::format(
    R"({{"revEpoch":{},"rev":{},"name":"default","nodeLocator":"vbucket","nodesExt":[{{{}"hostname":"127.0.0.1","services":{{"kv":{}}}}},{{{}"hostname":"127.0.0.1","services":{{"kv":{}}}}},{{{}"hostname":"127.0.0.1","services":{{"kv":{}}}}}],"vBucketServerMap":{{"numReplicas":1,"vBucketMap":[[0,1],[1,2]]}}}})",
    epoch,
    rev,
    this_node_index == 0 ? R"("thisNode":true,)" : "",
    port_a,
    this_node_index == 1 ? R"("thisNode":true,)" : "",
    port_b,
    this_node_index == 2 ? R"("thisNode":true,)" : "",
    port_c);
}

void
held_stale_sibling_bootstrap_reply_does_not_restore_removed_endpoint([[maybe_unused]] context& ctx)
{
  loopback_kv_server node_a{ "" };
  loopback_kv_server node_b{ "" };
  loopback_kv_server node_c{ "" };
  loopback_kv_server replacement_node{ "" };
  node_a.set_config_json(
    make_three_node_kv_config_json(1, 10, node_a.port(), node_b.port(), node_c.port(), 0));
  node_b.set_config_json(
    make_three_node_kv_config_json(1, 10, node_a.port(), node_b.port(), node_c.port(), 1));
  node_b.set_hold_bootstrap_config(true);
  node_c.set_config_json(
    make_three_node_kv_config_json(1, 10, node_a.port(), node_b.port(), node_c.port(), 2));
  replacement_node.set_config_json(make_kv_config_json(1, 20, replacement_node.port()));
  node_a.start();
  node_b.start();
  node_c.start();
  replacement_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", replacement_node.port() };
  dns.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::io::dns::dns_config dns_cfg{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
  auto tracker = std::make_shared<couchbase::core::impl::dns_srv_tracker>(
    io, "cluster.test.local", dns_cfg, /* use_tls */ false, /* refresh_cooldown */ 10s);

  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = false;
  options.config_poll_interval = 0ms;
  options.config_poll_floor = 50ms;

  auto bucket = std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ make_credentials(), "127.0.0.1", node_a.port(), options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    tracker);

  std::atomic_bool refresh_called{ false };
  tracker->on_refresh([&](couchbase::core::origin::node_list seeds) {
    refresh_called.store(true, std::memory_order_release);
    bucket->rebootstrap(std::move(seeds));
  });

  bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "three-node bucket bootstrapped on node A");
    bootstrapped = true;
  });
  const auto hold_deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while ((!bootstrapped || node_b.held_bootstrap_config_count() == 0) &&
         std::chrono::steady_clock::now() < hold_deadline) {
    io.restart();
    io.run_for(10ms);
  }
  assert_true(bootstrapped, "bucket reached bootstrapped state");
  assert_true(node_b.held_bootstrap_config_count() >= 1,
              "node B received and held its rev 10 bootstrap config request");

  // Shrink topology from {A, B, C} (rev 10) to {A, B} (rev 11) while B's rev 10 reply is held.
  const auto cfg_ab_rev11 = couchbase::core::protocol::parse_config(
    make_two_node_kv_config_json(1, 11, node_a.port(), node_b.port(), 0),
    "127.0.0.1",
    node_a.port());
  bucket->update_config(cfg_ab_rev11);
  io.restart();
  io.run_for(50ms);

  // Release B's stale rev 10 {A, B, C} bootstrap reply and let B finish bootstrapping.
  node_b.release_held_bootstrap_config();
  io.restart();
  io.run_for(100ms);

  // Fail config polls on both surviving nodes A and B.
  node_a.set_poll_config_status(
    static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_command));
  node_b.set_poll_config_status(
    static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_command));
  bucket->fetch_config();

  const auto refresh_deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while (replacement_node.config_requests() == 0 &&
         std::chrono::steady_clock::now() < refresh_deadline) {
    io.restart();
    io.run_for(10ms);
  }

  const auto node_a_errors = node_a.poll_error_responses();
  const auto node_b_errors = node_b.poll_error_responses();
  const auto dns_queries = dns.queries_received();
  const auto replacement_configs = replacement_node.config_requests();
  const bool refreshed = refresh_called.load(std::memory_order_acquire);

  tracker->clear_refresh_callback();
  bucket->close();
  io.restart();
  io.run();
  dns.stop();
  node_a.stop();
  node_b.stop();
  node_c.stop();
  replacement_node.stop();

  assert_true(node_a_errors >= 1, "node A received failing config poll");
  assert_true(node_b_errors >= 1, "node B received failing config poll after held reply completed");
  assert_true(refreshed, "stale rev 10 bootstrap reply did not restore removed node C in tracker");
  assert_true(dns_queries >= 1, "exhausting surviving nodes triggered DNS SRV query");
  assert_true(replacement_configs >= 1, "DNS SRV refresh rebootstrapped onto replacement node");
}

void
stale_poll_exhaustion_does_not_erase_concurrently_published_endpoint([[maybe_unused]] context& ctx)
{
  loopback_kv_server node_a{ "" };
  loopback_kv_server node_b{ "" };
  loopback_kv_server replacement_node{ "" };
  node_a.set_config_json(make_two_node_kv_config_json(1, 10, node_a.port(), node_b.port(), 0));
  node_b.set_config_json(make_two_node_kv_config_json(1, 10, node_a.port(), node_b.port(), 1));
  replacement_node.set_config_json(make_kv_config_json(1, 20, replacement_node.port()));
  node_a.start();
  node_b.start();
  replacement_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", replacement_node.port() };
  dns.start();

  const std::string node_b_endpoint = fmt::format("127.0.0.1:{}", node_b.port());

  struct gated_error_listener : couchbase::core::impl::bootstrap_state_listener {
    std::shared_ptr<couchbase::core::impl::dns_srv_tracker> inner;
    std::string target_b_endpoint;
    std::chrono::milliseconds gate_budget;
    std::atomic_bool gate_armed{ false };
    std::atomic_bool timed_out{ false };
    std::atomic_bool saw_single_b_success{ false };
    std::atomic<std::size_t> errors_after_single_b_success{ 0 };
    std::mutex mu{};
    std::condition_variable cv{};
    bool entered{ false };
    bool released{ false };

    gated_error_listener(std::shared_ptr<couchbase::core::impl::dns_srv_tracker> tracker,
                         std::string b_endpoint,
                         std::chrono::milliseconds budget)
      : inner(std::move(tracker))
      , target_b_endpoint(std::move(b_endpoint))
      , gate_budget(budget)
    {
    }

    void report_bootstrap_error(const std::string& endpoint, std::error_code ec) override
    {
      if (gate_armed.exchange(false, std::memory_order_acq_rel)) {
        std::unique_lock lock(mu);
        entered = true;
        cv.notify_all();
        if (!cv.wait_for(lock, gate_budget, [this]() {
              return released;
            })) {
          timed_out.store(true, std::memory_order_release);
        }
      }
      if (saw_single_b_success.load(std::memory_order_acquire)) {
        errors_after_single_b_success.fetch_add(1, std::memory_order_acq_rel);
      }
      inner->report_bootstrap_error(endpoint, ec);
    }

    void report_bootstrap_success(const std::vector<std::string>& endpoints) override
    {
      inner->report_bootstrap_success(endpoints);
      if (endpoints.size() == 1 && endpoints[0] == target_b_endpoint) {
        saw_single_b_success.store(true, std::memory_order_release);
      }
    }

    void register_config_listener(
      std::shared_ptr<couchbase::core::config_listener> listener) override
    {
      inner->register_config_listener(std::move(listener));
    }

    void unregister_config_listener(
      std::shared_ptr<couchbase::core::config_listener> listener) override
    {
      inner->unregister_config_listener(std::move(listener));
    }

    void release()
    {
      const std::scoped_lock lock(mu);
      released = true;
      cv.notify_all();
    }
  };

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::io::dns::dns_config dns_cfg{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
  auto tracker = std::make_shared<couchbase::core::impl::dns_srv_tracker>(
    io, "cluster.test.local", dns_cfg, /* use_tls */ false, /* refresh_cooldown */ 0ms);
  auto gated = std::make_shared<gated_error_listener>(tracker, node_b_endpoint, scaled_budget(2s));

  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = false;
  options.config_poll_interval = 0ms;
  options.config_poll_floor = 50ms;

  auto bucket = std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ make_credentials(), "127.0.0.1", node_a.port(), options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    gated);

  bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "two-node bucket bootstrapped");
    bootstrapped = true;
  });
  const auto bootstrap_deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while ((!bootstrapped || node_b.config_requests() == 0) &&
         std::chrono::steady_clock::now() < bootstrap_deadline) {
    io.restart();
    io.run_for(10ms);
  }
  io.restart();
  io.run_for(100ms);
  assert_true(bootstrapped, "bucket reached bootstrapped state");
  assert_true(node_b.config_requests() >= 1, "node B bootstrapped before poll exhaustion test");

  const auto single_b_rev11 = fmt::format(
    R"({{"revEpoch":1,"rev":11,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"thisNode":true,"hostname":"127.0.0.1","services":{{"kv":{}}}}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0],[0]]}}}})",
    node_b.port());
  const auto cfg_b_rev11 =
    couchbase::core::protocol::parse_config(single_b_rev11, "127.0.0.1", node_b.port());

  node_a.set_poll_config_status(
    static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_command));
  node_b.set_poll_config_status(
    static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_command));
  gated->gate_armed.store(true, std::memory_order_release);

  io.restart();
  auto work = asio::make_work_guard(io);
  std::thread io_thread([&]() {
    io.run();
  });

  bucket->fetch_config();

  bool reached{ false };
  {
    std::unique_lock lock(gated->mu);
    reached = gated->cv.wait_for(lock, scaled_budget(2s), [&]() {
      return gated->entered;
    });
  }
  if (!reached) {
    gated->release();
    bucket->close();
    work.reset();
    io_thread.join();
    dns.stop();
    node_a.stop();
    node_b.stop();
    replacement_node.stop();
  }
  assert_true(reached, "poll exhaustion paused before forwarding stale failure batch");

  std::thread t2([&]() {
    bucket->update_config(cfg_b_rev11);
  });
  const bool rev11_committed = wait_for_bucket_revision(bucket, 11, scaled_budget(2s));
  gated->release();
  t2.join();
  const bool gate_timed_out = gated->timed_out.load(std::memory_order_acquire);
  if (!rev11_committed || gate_timed_out) {
    bucket->close();
    work.reset();
    io_thread.join();
    dns.stop();
    node_a.stop();
    node_b.stop();
    replacement_node.stop();
  }
  assert_true(rev11_committed, "rev 11 topology update committed before releasing failure gate");
  assert_false(gate_timed_out, "failure batch gate released before timing out");

  // Wait for any DNS query posted prior to the rev 11 {B} publication to finish, then probe
  // tracker membership with an unrelated endpoint error to confirm {B} remains intact.
  std::this_thread::sleep_for(150ms);
  const auto dns_baseline = dns.queries_received();
  tracker->report_bootstrap_error("127.0.0.1:1", couchbase::errc::common::unambiguous_timeout);
  std::this_thread::sleep_for(150ms);
  const auto dns_after_probe = dns.queries_received();

  const bool saw_b_success = gated->saw_single_b_success.load(std::memory_order_acquire);
  const auto stale_errors_after_b =
    gated->errors_after_single_b_success.load(std::memory_order_acquire);

  bucket->close();
  work.reset();
  io_thread.join();
  dns.stop();
  node_a.stop();
  node_b.stop();
  replacement_node.stop();

  assert_true(saw_b_success, "rev 11 single-node {B} configuration published to tracker");
  assert_eq(stale_errors_after_b,
            std::size_t{ 0 },
            "stale failure batch serialized before newer {B} publication");
  assert_eq(dns_after_probe,
            dns_baseline,
            "newly published {B} endpoint remained in tracker after concurrent exhaustion");
}

void
poll_exhaustion_skips_srv_refresh_when_failed_session_reconnects_mid_poll(
  [[maybe_unused]] context& ctx)
{
  loopback_kv_server node_a{ "" };
  loopback_kv_server node_b{ "" };
  loopback_kv_server replacement_node{ "" };
  node_a.set_config_json(make_two_node_kv_config_json(1, 10, node_a.port(), node_b.port(), 0));
  node_b.set_config_json(make_two_node_kv_config_json(1, 10, node_a.port(), node_b.port(), 1));
  replacement_node.set_config_json(make_kv_config_json(1, 20, replacement_node.port()));
  node_a.start();
  node_b.start();
  replacement_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", replacement_node.port() };
  dns.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::io::dns::dns_config dns_cfg{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
  auto tracker = std::make_shared<couchbase::core::impl::dns_srv_tracker>(
    io, "cluster.test.local", dns_cfg, /* use_tls */ false, /* refresh_cooldown */ 10s);

  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = false;
  options.config_poll_interval = 0ms;
  options.config_poll_floor = 50ms;

  auto bucket = std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ make_credentials(), "127.0.0.1", node_a.port(), options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    tracker);

  bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "two-node bucket bootstrapped");
    bootstrapped = true;
  });
  const auto bootstrap_deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while ((!bootstrapped || node_b.config_requests() == 0) &&
         std::chrono::steady_clock::now() < bootstrap_deadline) {
    io.restart();
    io.run_for(10ms);
  }
  io.restart();
  io.run_for(100ms);
  assert_true(bootstrapped, "bucket reached bootstrapped state");
  assert_true(node_b.config_requests() >= 1, "node B bootstrapped before poll");

  node_a.set_poll_config_status(
    static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_command));
  node_b.set_drop_config_polls(true);
  bucket->fetch_config();

  // Wait until node A fails its poll and node B receives the in-flight poll request.
  const auto poll_deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while ((node_a.poll_error_responses() == 0 || node_b.poll_requests() == 0) &&
         std::chrono::steady_clock::now() < poll_deadline) {
    io.restart();
    io.run_for(10ms);
  }
  assert_true(node_a.poll_error_responses() >= 1, "old session A failed its config poll");
  assert_true(node_b.poll_requests() >= 1, "node B received the in-flight poll request");

  // Drop old session A and let a replacement session bootstrap at the same endpoint and rev 10
  // before node B's 1 s poll timeout fires.
  const auto node_a_configs_before = node_a.config_requests();
  node_a.drop_active_connections();
  const auto reconnect_deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
  while (node_a.config_requests() == node_a_configs_before &&
         std::chrono::steady_clock::now() < reconnect_deadline) {
    io.restart();
    io.run_for(10ms);
  }
  assert_true(node_a.config_requests() > node_a_configs_before,
              "replacement session A bootstrapped at same endpoint and revision mid-poll");

  // Pump past node B's 1 s poll timeout so the stale poll round finishes exhausting.
  const auto exhaust_deadline = std::chrono::steady_clock::now() + scaled_budget(1500ms);
  while (std::chrono::steady_clock::now() < exhaust_deadline) {
    io.restart();
    io.run_for(20ms);
  }

  const auto dns_queries = dns.queries_received();
  bucket->close();
  io.restart();
  io.run();
  dns.stop();
  node_a.stop();
  node_b.stop();
  replacement_node.stop();

  assert_eq(dns_queries,
            std::size_t{ 0 },
            "exhausting old A and B did not report healthy replacement session A as failed");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(make_blank_configuration_does_not_double_nodes) },
      { CASE(bucket_rejects_mapless_configs_on_initial_open_and_forced_updates) },
      { CASE(dns_srv_tracker_throttles_refreshes_and_does_not_push_blank_configs),
        {},
        timeout::network },
      { CASE(bucket_rebootstrap_keeps_bucket_alive_and_accepts_lower_rev_config),
        {},
        timeout::network },
      { CASE(failed_bucket_bootstrap_leaves_zero_listeners_in_dns_srv_tracker),
        {},
        timeout::network },
      { CASE(silent_node_bootstrap_deadline_triggers_srv_refresh_and_cluster_rebootstrap),
        {},
        timeout::network },
      { CASE(rebootstrap_is_skipped_while_initial_bucket_bootstrap_is_in_flight),
        {},
        timeout::network },
      { CASE(rebootstrap_preserves_existing_healthy_session_to_same_address),
        {},
        timeout::network },
      { CASE(bucket_poll_exhaustion_on_errors_triggers_srv_refresh_and_rebootstrap),
        {},
        timeout::network },
      { CASE(bucket_poll_exhaustion_on_timeouts_triggers_srv_refresh_and_rebootstrap),
        {},
        timeout::slow },
      { CASE(bucket_poll_exhaustion_on_wire_temporary_failure_and_lazy_mode_triggers_srv_refresh),
        {},
        timeout::network },
      { CASE(bucket_poll_partial_failure_does_not_trigger_srv_refresh), {}, timeout::network },
      { CASE(bucket_poll_exhaustion_skips_srv_refresh_for_zero_kv_nodes_and_missing_network),
        {},
        timeout::network },
      { CASE(bucket_poll_exhaustion_after_node_removal_triggers_srv_refresh),
        {},
        timeout::network },
      { CASE(bucket_poll_exhaustion_after_mid_poll_topology_update_skips_srv_refresh),
        {},
        timeout::slow },
      { CASE(bucket_poll_exhaustion_with_no_bucket_candidate_does_not_erase_excluded_endpoint),
        {},
        timeout::network },
      { CASE(concurrent_topology_shrink_does_not_restore_removed_endpoint_in_tracker),
        {},
        timeout::network },
      { CASE(lazy_poll_exhaustion_skips_srv_refresh_when_sibling_bootstraps_same_rev_mid_poll),
        {},
        timeout::slow },
      { CASE(held_stale_sibling_bootstrap_reply_does_not_restore_removed_endpoint),
        {},
        timeout::network },
      { CASE(stale_poll_exhaustion_does_not_erase_concurrently_published_endpoint),
        {},
        timeout::network },
      { CASE(poll_exhaustion_skips_srv_refresh_when_failed_session_reconnects_mid_poll),
        {},
        timeout::slow },
    },
  };
}

} // namespace couchbase::test
