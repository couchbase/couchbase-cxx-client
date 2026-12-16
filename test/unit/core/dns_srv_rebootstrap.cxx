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
#include "core/impl/dns_srv_tracker.hxx"
#include "core/io/dns_config.hxx"
#include "core/io/http_session_manager.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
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
    asio::post(io_, [this]() {
      std::error_code ec;
      socket_.close(ec);
      io_.stop();
    });
    if (thread_.joinable()) {
      thread_.join();
    }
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
    : acceptor_{ io_, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 } }
    , port_{ acceptor_.local_endpoint().port() }
    , config_json_{ std::move(config_json) }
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
    asio::post(io_, [this]() {
      std::error_code ec;
      acceptor_.close(ec);
      for (auto& sock : sockets_) {
        sock->close(ec);
      }
      sockets_.clear();
      io_.stop();
    });
    if (thread_.joinable()) {
      thread_.join();
    }
  }

private:
  struct conn_state {
    std::shared_ptr<asio::ip::tcp::socket> sock;
    std::array<std::uint8_t, 24> hdr{};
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
            std::string json;
            {
              const std::scoped_lock lock(mutex_);
              json = config_json_;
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

  asio::io_context io_{};
  asio::ip::tcp::acceptor acceptor_;
  std::uint16_t port_;
  std::mutex mutex_{};
  std::string config_json_;
  std::atomic_bool silent_{ false };
  std::atomic_bool stopped_{ false };
  std::atomic<std::size_t> accepted_{ 0 };
  std::atomic<std::size_t> config_requests_{ 0 };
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
    },
  };
}

} // namespace couchbase::test
