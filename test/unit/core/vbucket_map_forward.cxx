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
#include "core/document_id.hxx"
#include "core/impl/replica_utils.hxx"
#include "core/io/ip_protocol.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/mcbp/queue_request.hxx"
#include "core/mcbp/queue_response.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/operations/document_get.hxx"
#include "core/operations/document_get_replica.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
#include "core/protocol/client_opcode.hxx"
#include "core/protocol/client_request.hxx"
#include "core/protocol/cmd_get_cluster_config.hxx"
#include "core/protocol/magic.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/topology/configuration_json.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/json.hxx"

#include <couchbase/best_effort_retry_strategy.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/logger.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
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
            couchbase::core::cluster_options options,
            std::string seed_host = "127.0.0.1") -> std::shared_ptr<couchbase::core::bucket>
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
    couchbase::core::origin{ make_credentials(), std::move(seed_host), seed_port, options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    nullptr);
}

auto
make_bucket_config_json(std::int64_t rev,
                        const std::vector<std::uint16_t>& kv_ports,
                        std::size_t this_node_idx,
                        std::uint32_t num_replicas,
                        std::string_view vbmap_json,
                        std::string_view vbmap_forward_json = {}) -> std::string
{
  std::string nodes_ext;
  std::string server_list;
  for (std::size_t i = 0; i < kv_ports.size(); ++i) {
    if (i > 0) {
      nodes_ext += ",";
      server_list += ",";
    }
    nodes_ext += fmt::format(R"({{"services":{{"kv":{},"mgmt":8091}},"hostname":"127.0.0.1"{}}})",
                             kv_ports[i],
                             i == this_node_idx ? R"(,"thisNode":true)" : "");
    server_list += fmt::format(R"("127.0.0.1:{}")", kv_ports[i]);
  }

  std::string forward_field;
  if (!vbmap_forward_json.empty()) {
    forward_field = fmt::format(R"(,"vBucketMapForward":{})", vbmap_forward_json);
  }

  return fmt::format(
    R"({{"rev":{},"revEpoch":1,"name":"default","nodeLocator":"vbucket","nodesExt":[{}],"vBucketServerMap":{{"hashAlgorithm":"CRC","numReplicas":{},"serverList":[{}],"vBucketMap":{}{}}}}})",
    rev,
    nodes_ext,
    num_replicas,
    server_list,
    vbmap_json,
    forward_field);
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

class kv_node
{
public:
  using op_handler =
    std::function<void(std::uint8_t opcode, std::uint32_t opaque, asio::ip::tcp::socket& sock)>;

  kv_node()
    : acceptor_{ io_, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 } }
    , port_{ acceptor_.local_endpoint().port() }
  {
  }

  ~kv_node()
  {
    stop();
  }

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  void set_config(std::string json)
  {
    const std::scoped_lock lock(mutex_);
    config_json_ = std::move(json);
  }

  void set_config_status(std::uint16_t status)
  {
    const std::scoped_lock lock(mutex_);
    config_status_ = status;
  }

  void set_op_handler(op_handler handler)
  {
    const std::scoped_lock lock(mutex_);
    op_handler_ = std::move(handler);
  }

  [[nodiscard]] auto op_count() const -> std::size_t
  {
    return op_count_.load(std::memory_order_acquire);
  }

  void reset_op_count()
  {
    op_count_.store(0, std::memory_order_release);
  }

  void start()
  {
    do_accept();
    io_thread_ = std::thread([this]() {
      io_.run();
    });
  }

  void stop()
  {
    if (stopping_.exchange(true, std::memory_order_acq_rel)) {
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
      if (ec || stopping_.load(std::memory_order_acquire)) {
        return;
      }
      sockets_.push_back(sock);
      read_header(sock);
      do_accept();
    });
  }

  void read_header(const std::shared_ptr<asio::ip::tcp::socket>& sock)
  {
    auto hdr = std::make_shared<std::array<std::uint8_t, 24>>();
    asio::async_read(*sock, asio::buffer(*hdr), [this, sock, hdr](std::error_code ec, std::size_t) {
      if (ec || stopping_.load(std::memory_order_acquire)) {
        return;
      }
      const std::uint8_t opcode = (*hdr)[1];
      const std::uint32_t body_len = (static_cast<std::uint32_t>((*hdr)[8]) << 24U) |
                                     (static_cast<std::uint32_t>((*hdr)[9]) << 16U) |
                                     (static_cast<std::uint32_t>((*hdr)[10]) << 8U) | (*hdr)[11];
      const std::uint32_t opaque = (static_cast<std::uint32_t>((*hdr)[12]) << 24U) |
                                   (static_cast<std::uint32_t>((*hdr)[13]) << 16U) |
                                   (static_cast<std::uint32_t>((*hdr)[14]) << 8U) | (*hdr)[15];
      auto dispatch = [this, sock, opcode, opaque]() {
        handle_packet(sock, opcode, opaque);
        if (!stopping_.load(std::memory_order_acquire) && sock->is_open()) {
          read_header(sock);
        }
      };
      if (body_len > 0) {
        auto body = std::make_shared<std::vector<std::uint8_t>>(body_len);
        asio::async_read(*sock,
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
                     std::uint8_t opcode,
                     std::uint32_t opaque)
  {
    switch (opcode) {
      case 0x1f: // HELLO
        send_mcbp_response(*sock, opcode, 0x0000, opaque);
        break;
      case 0x20: // SASL_LIST_MECHS
        send_mcbp_response(*sock, opcode, 0x0000, opaque, {}, "PLAIN");
        break;
      case 0x21: // SASL_AUTH
      case 0x89: // SELECT_BUCKET
      case 0xfe: // GET_ERROR_MAP
        send_mcbp_response(*sock, opcode, 0x0000, opaque);
        break;
      case 0xb5: { // GET_CLUSTER_CONFIG
        std::string cfg;
        std::uint16_t cfg_status{ 0x0000 };
        {
          const std::scoped_lock lock(mutex_);
          cfg = config_json_;
          cfg_status = config_status_;
        }
        send_mcbp_response(*sock, opcode, cfg_status, opaque, {}, cfg);
        break;
      }
      default: {
        op_count_.fetch_add(1, std::memory_order_acq_rel);
        op_handler handler;
        {
          const std::scoped_lock lock(mutex_);
          handler = op_handler_;
        }
        if (handler) {
          handler(opcode, opaque, *sock);
        } else {
          const std::string flags(4, '\0');
          send_mcbp_response(*sock, opcode, 0x0000, opaque, flags, R"("ok")");
        }
        break;
      }
    }
  }

  asio::io_context io_{};
  asio::ip::tcp::acceptor acceptor_;
  std::uint16_t port_{ 0 };
  std::atomic_bool stopping_{ false };
  std::atomic_size_t op_count_{ 0 };
  std::mutex mutex_{};
  std::string config_json_{};
  std::uint16_t config_status_{ 0x0000 };
  op_handler op_handler_{};
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> sockets_{};
  std::thread io_thread_{};
};

// Ensures bucket->close() and io_thread.join() run even if an assertion throws.
struct bucket_io_guard {
  std::shared_ptr<couchbase::core::bucket> bucket;
  asio::executor_work_guard<asio::io_context::executor_type> work;
  std::thread io_thread;
  bool closed{ false };

  bucket_io_guard(std::shared_ptr<couchbase::core::bucket> b, asio::io_context& io)
    : bucket{ std::move(b) }
    , work{ asio::make_work_guard(io) }
    , io_thread{ [&io]() {
      io.run();
    } }
  {
  }

  void close_now()
  {
    if (closed) {
      return;
    }
    closed = true;
    bucket->close();
    work.reset();
    if (io_thread.joinable()) {
      io_thread.join();
    }
  }

  ~bucket_io_guard()
  {
    close_now();
  }
};

auto
wait_for_sessions(const std::shared_ptr<couchbase::core::bucket>& bucket,
                  std::size_t expected_count) -> bool
{
  const auto deadline = std::chrono::steady_clock::now() + 3s;
  while (std::chrono::steady_clock::now() < deadline) {
    bool all_ready = true;
    for (std::size_t i = 0; i < expected_count; ++i) {
      auto session = bucket->unit_test_api().find_session_by_index(i);
      if (!session || !session->has_config()) {
        all_ready = false;
        break;
      }
    }
    if (all_ready) {
      return true;
    }
    std::this_thread::sleep_for(5ms);
  }
  return false;
}

void
parses_vbucket_map_forward_and_validates_bounds([[maybe_unused]] context& ctx)
{
  const auto with_forward_json =
    make_bucket_config_json(1, { 11210, 11211 }, 0, 1, "[[0,1],[1,0]]", "[[1,0],[0,-1]]");
  const auto with_forward =
    couchbase::core::utils::json::parse(with_forward_json).as<configuration>();
  assert_true(with_forward.vbmap_forward.has_value(), "vBucketMapForward parsed when present");
  assert_eq(with_forward.vbmap_forward->size(), std::size_t{ 2 }, "forward map has 2 vbuckets");
  assert_eq(with_forward.vbmap_forward->at(0).at(0), std::int16_t{ 1 }, "vb 0 forward active");
  assert_eq(with_forward.vbmap_forward->at(0).at(1), std::int16_t{ 0 }, "vb 0 forward replica");
  assert_eq(with_forward.vbmap_forward->at(1).at(1), std::int16_t{ -1 }, "vb 1 forward -1 slot");

  // Valid forward slot overrides vbmap when using forward-map routing.
  assert_eq(with_forward.server_by_vbucket(0, 0).value(),
            std::size_t{ 0 },
            "vb 0 active uses vbmap without forward routing");
  assert_eq(with_forward.server_by_vbucket_with_forward(0, 0).value(),
            std::size_t{ 1 },
            "vb 0 active uses forward map with forward routing");
  // -1 slot in forward map falls back to vbmap cleanly.
  assert_true(!with_forward.server_by_vbucket_forward(1, 1).has_value(),
              "-1 forward slot returns empty");
  assert_eq(with_forward.server_by_vbucket_with_forward(1, 1).value(),
            std::size_t{ 0 },
            "-1 forward slot falls back to vbmap");

  // Out-of-range server index in forward map falls back to vbmap without crashing.
  configuration oob_cfg = with_forward;
  oob_cfg.vbmap_forward = configuration::vbucket_map{ { 99, 5 }, { 0, 1 } };
  assert_true(!oob_cfg.server_by_vbucket_forward(0, 0).has_value(),
              "out-of-range forward server index returns empty");
  assert_eq(oob_cfg.server_by_vbucket_with_forward(0, 0).value(),
            std::size_t{ 0 },
            "out-of-range forward server index falls back to vbmap");

  // Empty forward map falls back to vbmap without crashing.
  configuration empty_forward = with_forward;
  empty_forward.vbmap_forward = configuration::vbucket_map{};
  assert_eq(empty_forward.server_by_vbucket_with_forward(0, 0).value(),
            std::size_t{ 0 },
            "empty forward map falls back to vbmap");

  // Absent vBucketMapForward leaves vbmap_forward unset and falls back to vbmap.
  const auto without_forward_json = make_bucket_config_json(1, { 11210, 11211 }, 0, 1, "[[0,1]]");
  const auto without_forward =
    couchbase::core::utils::json::parse(without_forward_json).as<configuration>();
  assert_true(!without_forward.vbmap_forward.has_value(), "absent vBucketMapForward leaves empty");
  assert_eq(without_forward.server_by_vbucket_with_forward(0, 0).value(),
            std::size_t{ 0 },
            "absent forward map falls back to vbmap");
}

void
resolve_replica_index_uses_forward_map_and_falls_back_gracefully([[maybe_unused]] context& ctx)
{
  const auto json =
    make_bucket_config_json(1, { 11210, 11211, 11212 }, 0, 2, "[[0,1,2]]", "[[2,0,-1]]");
  const auto cfg = couchbase::core::utils::json::parse(json).as<configuration>();

  // Non-wrapping replica 0: current=1, forward=0.
  const auto d_cur =
    couchbase::core::impl::resolve_replica_index(cfg, 0, 0, /* wrap = */ false, false);
  assert_eq(d_cur.server_index.value(), std::size_t{ 1 }, "current replica 0 is node 1");
  const auto d_fwd =
    couchbase::core::impl::resolve_replica_index(cfg, 0, 0, /* wrap = */ false, true);
  assert_eq(d_fwd.server_index.value(), std::size_t{ 0 }, "forward replica 0 is node 0");

  // Non-wrapping replica 1: forward is -1 -> falls back to current replica 1 (node 2).
  const auto d_fallback =
    couchbase::core::impl::resolve_replica_index(cfg, 0, 1, /* wrap = */ false, true);
  assert_eq(d_fallback.server_index.value(),
            std::size_t{ 2 },
            "unassigned forward replica slot falls back to vbmap");

  // Wrapping replica 1: forward chain wraps from slot 1 (-1) to slot 0 (node 0).
  const auto d_wrap_fwd =
    couchbase::core::impl::resolve_replica_index(cfg, 0, 1, /* wrap = */ true, true);
  assert_eq(d_wrap_fwd.server_index.value(),
            std::size_t{ 0 },
            "wrap walks forward chain and selects readable forward replica 0");

  // Wrapping when forward chain has no readable replica at all -> falls back to vbmap.
  configuration no_fwd_replicas = cfg;
  no_fwd_replicas.vbmap_forward = configuration::vbucket_map{ { 2, -1, 99 } };
  const auto d_wrap_fallback =
    couchbase::core::impl::resolve_replica_index(no_fwd_replicas, 0, 1, /* wrap = */ true, true);
  assert_eq(d_wrap_fallback.server_index.value(),
            std::size_t{ 2 },
            "wrap falls back to vbmap when forward chain has no readable replica");
}

void
active_and_replica_mcbp_commands_route_via_forward_map_on_nmvb([[maybe_unused]] context& ctx)
{
  kv_node node0{};
  kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  // vbmap: active=0, replica0=1. vbmap_forward: active=1, replica0=0.
  node0.set_config(make_bucket_config_json(1, ports, 0, 1, "[[0,1]]", "[[1,0]]"));
  node1.set_config(make_bucket_config_json(1, ports, 1, 1, "[[0,1]]", "[[1,0]]"));

  const std::string flags(4, '\0');
  // Active GET (0x00): node0 returns NMVB with empty body; node1 succeeds.
  // Replica GET (0x83): node1 returns NMVB with empty body; node0 succeeds.
  node0.set_op_handler([flags](std::uint8_t opcode, std::uint32_t opaque, auto& sock) {
    if (opcode == 0x00) {
      send_mcbp_response(sock, opcode, 0x0007, opaque);
    } else {
      send_mcbp_response(sock, opcode, 0x0000, opaque, flags, R"("from-node0")");
    }
  });
  node1.set_op_handler([flags](std::uint8_t opcode, std::uint32_t opaque, auto& sock) {
    if (opcode == 0x83) {
      send_mcbp_response(sock, opcode, 0x0007, opaque);
    } else {
      send_mcbp_response(sock, opcode, 0x0000, opaque, flags, R"("from-node1")");
    }
  });

  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.config_poll_interval = 10s;
  auto bucket = make_bucket(io, tls, node0.port(), options);

  bucket_io_guard io_guard{ bucket, io };

  std::promise<std::error_code> bootstrap_promise;
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    bootstrap_promise.set_value(ec);
  });
  assert_success(bootstrap_promise.get_future().get(), "bucket bootstrapped");
  assert_true(wait_for_sessions(bucket, 2), "both KV sessions ready");

  // 1. Active get_request: NMVB on node0 -> forward retry hits node1.
  {
    node0.reset_op_count();
    node1.reset_op_count();
    couchbase::core::operations::get_request req{ couchbase::core::document_id{
      "default", "_default", "_default", "doc-active" } };
    req.timeout = 2s;
    std::promise<couchbase::core::operations::get_response> p;
    bucket->execute(std::move(req), [&](couchbase::core::operations::get_response resp) {
      p.set_value(std::move(resp));
    });
    const auto resp = p.get_future().get();
    assert_success(resp.ctx.ec(), "active get succeeded via forward map");
    assert_eq(node0.op_count(), std::size_t{ 1 }, "node0 received only the refused attempt");
    assert_eq(node1.op_count(), std::size_t{ 1 }, "node1 received the forward-mapped retry");
  }

  // 2. Chain-indexed replica get_replica_request (node_index = 1, no selection):
  // NMVB on node1 -> forward retry hits node0.
  {
    node0.reset_op_count();
    node1.reset_op_count();
    couchbase::core::document_id id{ "default", "_default", "_default", "doc-chain-replica" };
    id.node_index(1);
    couchbase::core::operations::get_replica_request req{ std::move(id) };
    req.timeout = 2s;
    std::promise<couchbase::core::operations::get_replica_response> p;
    bucket->execute(std::move(req), [&](couchbase::core::operations::get_replica_response resp) {
      p.set_value(std::move(resp));
    });
    const auto resp = p.get_future().get();
    assert_success(resp.ctx.ec(), "chain-indexed replica get succeeded via forward map");
    assert_eq(
      node1.op_count(), std::size_t{ 1 }, "node1 received only the refused replica attempt");
    assert_eq(
      node0.op_count(), std::size_t{ 1 }, "node0 received the forward-mapped replica retry");
  }

  // 3. resolve_route() replica get_replica_request (selection = { 0, false }):
  // NMVB on node1 -> forward retry hits node0.
  {
    node0.reset_op_count();
    node1.reset_op_count();
    couchbase::core::operations::get_replica_request req{ couchbase::core::document_id{
      "default", "_default", "_default", "doc-select-replica" } };
    req.selection = couchbase::core::impl::replica_selection{ 0, false };
    req.timeout = 2s;
    std::promise<couchbase::core::operations::get_replica_response> p;
    bucket->execute(std::move(req), [&](couchbase::core::operations::get_replica_response resp) {
      p.set_value(std::move(resp));
    });
    const auto resp = p.get_future().get();
    assert_success(resp.ctx.ec(), "resolve_route replica get succeeded via forward map");
    assert_eq(node1.op_count(), std::size_t{ 1 }, "node1 received only the refused select attempt");
    assert_eq(node0.op_count(), std::size_t{ 1 }, "node0 received the forward-mapped select retry");
  }

  io_guard.close_now();
  node0.stop();
  node1.stop();
}

void
nmvb_retry_switches_to_new_vbmap_once_newer_revision_arrives([[maybe_unused]] context& ctx)
{
  kv_node node0{};
  kv_node node1{};
  kv_node node2{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port(), node2.port() };

  // Rev 1: vbmap=[[0]], vbmap_forward=[[1]].
  // Rev 2: vbmap=[[2]], vbmap_forward=[[1]].
  const auto rev1_n0 = make_bucket_config_json(1, ports, 0, 0, "[[0]]", "[[1]]");
  const auto rev1_n1 = make_bucket_config_json(1, ports, 1, 0, "[[0]]", "[[1]]");
  const auto rev1_n2 = make_bucket_config_json(1, ports, 2, 0, "[[0]]", "[[1]]");
  const auto rev2_n0 = make_bucket_config_json(2, ports, 0, 0, "[[2]]", "[[1]]");

  node0.set_config(rev1_n0);
  node1.set_config(rev1_n1);
  node2.set_config(rev1_n2);

  const std::string flags(4, '\0');
  // Node0 returns NMVB carrying rev 2 config (JSON datatype 0x01) pointing active to node2.
  node0.set_op_handler([rev2_n0](std::uint8_t opcode, std::uint32_t opaque, auto& sock) {
    send_mcbp_response(sock, opcode, 0x0007, opaque, {}, rev2_n0, 0x01);
  });
  node1.set_op_handler([flags](std::uint8_t opcode, std::uint32_t opaque, auto& sock) {
    send_mcbp_response(sock, opcode, 0x0000, opaque, flags, R"("wrong-node1")");
  });
  node2.set_op_handler([flags](std::uint8_t opcode, std::uint32_t opaque, auto& sock) {
    send_mcbp_response(sock, opcode, 0x0000, opaque, flags, R"("from-node2")");
  });

  node0.start();
  node1.start();
  node2.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.config_poll_interval = 10s;
  auto bucket = make_bucket(io, tls, node0.port(), options);

  bucket_io_guard io_guard{ bucket, io };

  std::promise<std::error_code> bootstrap_promise;
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    bootstrap_promise.set_value(ec);
  });
  assert_success(bootstrap_promise.get_future().get(), "bucket bootstrapped");
  assert_true(wait_for_sessions(bucket, 3), "all 3 KV sessions ready");

  couchbase::core::operations::get_request req{ couchbase::core::document_id{
    "default", "_default", "_default", "doc-new-rev" } };
  req.timeout = 2s;
  std::promise<couchbase::core::operations::get_response> p;
  bucket->execute(std::move(req), [&](couchbase::core::operations::get_response resp) {
    p.set_value(std::move(resp));
  });
  const auto resp = p.get_future().get();

  io_guard.close_now();
  node0.stop();
  node1.stop();
  node2.stop();

  assert_success(resp.ctx.ec(), "get succeeded on rev 2 vbmap owner");
  assert_eq(node0.op_count(), std::size_t{ 1 }, "node0 handled initial attempt");
  assert_eq(
    node1.op_count(), std::size_t{ 0 }, "node1 from forward map was NOT used after rev 2 arrived");
  assert_eq(node2.op_count(), std::size_t{ 1 }, "node2 from rev 2 vbmap handled retry");
}

void
queue_request_keyed_and_premapped_vbucket_route_via_forward_map([[maybe_unused]] context& ctx)
{
  kv_node node0{};
  kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  // Rev 1: vbmap=[[0]], vbmap_forward=[[1]].
  node0.set_config(make_bucket_config_json(1, ports, 0, 0, "[[0]]", "[[1]]"));
  node1.set_config(make_bucket_config_json(1, ports, 1, 0, "[[0]]", "[[1]]"));

  const std::string flags(4, '\0');
  node0.set_op_handler([](std::uint8_t opcode, std::uint32_t opaque, auto& sock) {
    send_mcbp_response(sock, opcode, 0x0007, opaque);
  });
  node1.set_op_handler([flags](std::uint8_t opcode, std::uint32_t opaque, auto& sock) {
    send_mcbp_response(sock, opcode, 0x0000, opaque, flags, R"("ok")");
  });

  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.config_poll_interval = 10s;
  auto bucket = make_bucket(io, tls, node0.port(), options);

  bucket_io_guard io_guard{ bucket, io };

  std::promise<std::error_code> bootstrap_promise;
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    bootstrap_promise.set_value(ec);
  });
  assert_success(bootstrap_promise.get_future().get(), "bucket bootstrapped");
  assert_true(wait_for_sessions(bucket, 2), "both KV sessions ready");

  // 1. Keyed queue_request.
  {
    node0.reset_op_count();
    node1.reset_op_count();
    std::promise<std::error_code> p;
    auto req = std::make_shared<couchbase::core::mcbp::queue_request>(
      couchbase::core::protocol::magic::client_request,
      couchbase::core::protocol::client_opcode::get,
      [&](const std::shared_ptr<couchbase::core::mcbp::queue_response>&,
          const std::shared_ptr<couchbase::core::mcbp::queue_request>&,
          std::error_code ec) {
        p.set_value(ec);
      });
    req->retry_strategy_ = couchbase::make_best_effort_retry_strategy();
    req->key_ = { std::byte{ 'k' }, std::byte{ '1' } };
    assert_success(bucket->direct_dispatch(req), "keyed queue_request dispatched");
    assert_success(p.get_future().get(), "keyed queue_request succeeded via forward map");
    assert_eq(node0.op_count(), std::size_t{ 1 }, "node0 received only refused keyed request");
    assert_eq(node1.op_count(), std::size_t{ 1 }, "node1 received forward-mapped keyed retry");
  }

  // 2. Pre-mapped vbucket queue_request (empty key_).
  {
    node0.reset_op_count();
    node1.reset_op_count();
    std::promise<std::error_code> p;
    auto req = std::make_shared<couchbase::core::mcbp::queue_request>(
      couchbase::core::protocol::magic::client_request,
      couchbase::core::protocol::client_opcode::get,
      [&](const std::shared_ptr<couchbase::core::mcbp::queue_response>&,
          const std::shared_ptr<couchbase::core::mcbp::queue_request>&,
          std::error_code ec) {
        p.set_value(ec);
      });
    req->retry_strategy_ = couchbase::make_best_effort_retry_strategy();
    req->vbucket_ = 0;
    assert_success(bucket->direct_dispatch(req), "pre-mapped queue_request dispatched");
    assert_success(p.get_future().get(), "pre-mapped queue_request succeeded via forward map");
    assert_eq(node0.op_count(), std::size_t{ 1 }, "node0 received only refused pre-mapped request");
    assert_eq(node1.op_count(), std::size_t{ 1 }, "node1 received forward-mapped pre-mapped retry");
  }

  io_guard.close_now();
  node0.stop();
  node1.stop();
}

struct log_entry {
  couchbase::logger::log_level level;
  std::string message;
};

class captured_log
{
public:
  captured_log()
  {
    couchbase::logger::register_log_callback([state = state_](std::string_view msg,
                                                              couchbase::logger::log_level level,
                                                              auto /* location */) {
      const std::scoped_lock lock(state->mutex);
      state->entries.push_back({ level, std::string{ msg } });
    });
    couchbase::logger::set_level(couchbase::logger::log_level::trace);
  }

  captured_log(const captured_log&) = delete;
  captured_log(captured_log&&) = delete;
  auto operator=(const captured_log&) -> captured_log& = delete;
  auto operator=(captured_log&&) -> captured_log& = delete;

  ~captured_log()
  {
    couchbase::logger::unregister_log_callback();
    couchbase::logger::set_level(couchbase::logger::log_level::info);
  }

  [[nodiscard]] auto count(couchbase::logger::log_level level, std::string_view text) const
    -> std::size_t
  {
    const std::scoped_lock lock(state_->mutex);
    std::size_t hits = 0;
    for (const auto& entry : state_->entries) {
      if (entry.level == level && entry.message.find(text) != std::string::npos) {
        ++hits;
      }
    }
    return hits;
  }

  void clear()
  {
    const std::scoped_lock lock(state_->mutex);
    state_->entries.clear();
  }

private:
  struct state {
    mutable std::mutex mutex{};
    std::vector<log_entry> entries{};
  };

  std::shared_ptr<state> state_{ std::make_shared<state>() };
};

void
nmvb_non_newer_config_is_dropped_without_full_parse([[maybe_unused]] context& ctx)
{
  kv_node node0{};
  kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  // Bootstrap at (epoch = 1, rev = 20); vbmap=[[0]], vbmap_forward=[[1]].
  node0.set_config(make_bucket_config_json(20, ports, 0, 0, "[[0]]", "[[1]]"));
  node1.set_config(make_bucket_config_json(20, ports, 1, 0, "[[0]]", "[[1]]"));

  const std::string flags(4, '\0');
  std::mutex nmvb_mutex;
  std::string nmvb_payload;
  node0.set_op_handler([&](std::uint8_t opcode, std::uint32_t opaque, auto& sock) {
    std::string payload;
    {
      const std::scoped_lock lock(nmvb_mutex);
      payload = nmvb_payload;
    }
    send_mcbp_response(sock, opcode, 0x0007, opaque, {}, payload, 0x01);
  });
  node1.set_op_handler([flags](std::uint8_t opcode, std::uint32_t opaque, auto& sock) {
    send_mcbp_response(sock, opcode, 0x0000, opaque, flags, R"("from-node1")");
  });

  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.config_poll_interval = 10s;
  auto bucket = make_bucket(io, tls, node0.port(), options);

  bucket_io_guard io_guard{ bucket, io };

  std::promise<std::error_code> bootstrap_promise;
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    bootstrap_promise.set_value(ec);
  });
  assert_success(bootstrap_promise.get_future().get(), "bucket bootstrapped");
  assert_true(wait_for_sessions(bucket, 2), "both KV sessions ready");

  captured_log log;

  auto run_get = [&](std::string_view key) {
    couchbase::core::operations::get_request req{ couchbase::core::document_id{
      "default", "_default", "_default", std::string{ key } } };
    req.timeout = 2s;
    std::promise<couchbase::core::operations::get_response> p;
    bucket->execute(std::move(req), [&](couchbase::core::operations::get_response resp) {
      p.set_value(std::move(resp));
    });
    return p.get_future().get();
  };

  // Equal (1:20), older rev (1:19), and older epoch (0:999), each with an invalid nodesExt:
  // pre-parse check must drop them without calling parse_config().
  for (const std::string_view body : {
         std::string_view{
           R"({"rev":20,"revEpoch":1,"name":"default","nodesExt":"invalid-sentinel"})" },
         std::string_view{
           R"({"rev":19,"revEpoch":1,"name":"default","nodesExt":"invalid-sentinel"})" },
         std::string_view{
           R"({"rev":999,"revEpoch":0,"name":"default","nodesExt":"invalid-sentinel"})" },
       }) {
    log.clear();
    {
      const std::scoped_lock lock(nmvb_mutex);
      nmvb_payload = std::string{ body };
    }
    const auto resp = run_get("doc-drop");
    assert_success(resp.ctx.ec(), "get succeeded via forward map after dropped nmvb config");
    assert_eq(log.count(couchbase::logger::log_level::debug,
                        "unable to parse cluster configuration from not_my_vbucket response"),
              std::size_t{ 0 },
              "non-newer nmvb config must not reach protocol::parse_config()");
    assert_true(log.count(couchbase::logger::log_level::trace,
                          "ignoring not_my_vbucket configuration without parsing it") >= 1,
                "dropped nmvb config is logged at trace level");
  }

  // Malformed top-level JSON falls back to protocol::parse_config() and still retries cleanly.
  log.clear();
  {
    const std::scoped_lock lock(nmvb_mutex);
    nmvb_payload = "{not-valid-json";
  }
  assert_success(run_get("doc-malformed").ctx.ec(),
                 "get still succeeds when malformed nmvb config falls back to parse_config()");
  assert_eq(log.count(couchbase::logger::log_level::debug,
                      "unable to parse cluster configuration from not_my_vbucket response"),
            std::size_t{ 1 },
            "malformed nmvb config falls back to protocol::parse_config()");

  // Strictly newer revision (1:21) parses and applies normally.
  log.clear();
  {
    const std::scoped_lock lock(nmvb_mutex);
    nmvb_payload = make_bucket_config_json(21, ports, 0, 0, "[[1]]");
  }
  assert_success(run_get("doc-newer").ctx.ec(), "get succeeds after newer nmvb config");
  const auto session0 = bucket->unit_test_api().find_session_by_index(0);
  assert_true(session0.has_value() && session0->config().has_value(), "session 0 has config");
  assert_eq(session0->config()->rev.value_or(0),
            std::int64_t{ 21 },
            "strictly newer nmvb config was parsed and applied");

  io_guard.close_now();
  node0.stop();
  node1.stop();
}

void
bootstrap_resolves_host_placeholder_to_bootstrap_hostname_consistently(
  [[maybe_unused]] context& ctx)
{
  // 1. Bucket bootstrap + poll via "localhost" with "$HOST" in nodesExt.
  {
    kv_node node0{};
    auto make_host_placeholder_config = [&](std::int64_t rev) {
      return fmt::format(
        R"({{"rev":{},"revEpoch":1,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"services":{{"kv":{},"mgmt":8091}},"hostname":"$HOST","thisNode":true}}],"vBucketServerMap":{{"hashAlgorithm":"CRC","numReplicas":0,"serverList":["$HOST:{}"],"vBucketMap":[[0]]}}}})",
        rev,
        node0.port(),
        node0.port());
    };
    node0.set_config(make_host_placeholder_config(1));
    node0.start();

    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    couchbase::core::cluster_options options{};
    options.enable_tls = false;
    options.use_ip_protocol = couchbase::core::io::ip_protocol::force_ipv4;
    options.config_poll_interval = 50ms;
    options.config_poll_floor = 50ms;
    auto bucket = make_bucket(io, tls, node0.port(), options, "localhost");

    bucket_io_guard io_guard{ bucket, io };

    std::promise<std::error_code> bootstrap_promise;
    bucket->bootstrap([&](std::error_code ec, const configuration&) {
      bootstrap_promise.set_value(ec);
    });
    assert_success(bootstrap_promise.get_future().get(), "bucket bootstrapped via localhost");
    assert_true(wait_for_sessions(bucket, 1), "KV session ready");

    const auto session_after_bootstrap = bucket->unit_test_api().find_session_by_index(0);
    assert_true(session_after_bootstrap.has_value() &&
                  session_after_bootstrap->config().has_value(),
                "session has config after bootstrap");
    assert_eq(session_after_bootstrap->config()->nodes.at(0).hostname,
              std::string{ "localhost" },
              "$HOST at bootstrap resolves to bootstrap_hostname_ rather than resolved IP");
    assert_eq(session_after_bootstrap->bootstrap_hostname(),
              std::string{ "localhost" },
              "the seed connection serves node 0; no second connection to the resolved IP");
    const std::string initial_session_id = session_after_bootstrap->id();

    // Advance config rev so the next poll applies a new revision with the same "$HOST".
    node0.set_config(make_host_placeholder_config(2));
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    bool polled_rev2 = false;
    while (std::chrono::steady_clock::now() < deadline) {
      auto cur = bucket->unit_test_api().find_session_by_index(0);
      if (cur && cur->config() && cur->config()->rev.value_or(0) >= 2) {
        polled_rev2 = true;
        assert_eq(cur->config()->nodes.at(0).hostname,
                  std::string{ "localhost" },
                  "$HOST after poll stays bootstrap_hostname_");
        assert_eq(cur->id(),
                  initial_session_id,
                  "matching hostname across bootstrap and poll does not restart the session");
        break;
      }
      std::this_thread::sleep_for(10ms);
    }
    assert_true(polled_rev2, "post-bootstrap poll delivered revision 2");

    io_guard.close_now();
    node0.stop();
  }

  // 2. Bucket-less (GCCCP) fallback blank config uses bootstrap_hostname_ on no_bucket.
  {
    kv_node node0{};
    node0.set_config_status(0x0008); // no_bucket
    node0.start();

    asio::io_context io{};
    couchbase::core::cluster_options options{};
    options.enable_tls = false;
    options.use_ip_protocol = couchbase::core::io::ip_protocol::force_ipv4;
    couchbase::core::origin origin{ make_credentials(), "localhost", node0.port(), options };
    couchbase::core::io::mcbp_session session{ "client-id", "node-uuid", io, origin, nullptr };

    std::promise<std::pair<std::error_code, configuration>> p;
    session.bootstrap([&](std::error_code ec, configuration cfg) {
      p.set_value({ ec, std::move(cfg) });
    });

    auto work = asio::make_work_guard(io);
    std::thread io_thread([&io]() {
      io.run();
    });

    const auto [ec, cfg] = p.get_future().get();
    session.stop(couchbase::retry_reason::do_not_retry);
    work.reset();
    io_thread.join();
    node0.stop();

    assert_success(ec, "bucket-less session completed bootstrap with fallback blank config");
    assert_eq(cfg.nodes.size(), std::size_t{ 1 }, "blank config has one node");
    assert_eq(cfg.nodes.at(0).hostname,
              std::string{ "localhost" },
              "fallback blank config uses bootstrap_hostname_ rather than resolved IP");
  }

  // 3. Bucket bootstrap via "localhost" against a config advertising "127.0.0.1" without thisNode.
  {
    kv_node node0{};
    node0.set_config(fmt::format(
      R"({{"rev":1,"revEpoch":1,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"services":{{"kv":{},"mgmt":8091}},"hostname":"127.0.0.1"}}],"vBucketServerMap":{{"hashAlgorithm":"CRC","numReplicas":0,"serverList":["127.0.0.1:{}"],"vBucketMap":[[0]]}}}})",
      node0.port(),
      node0.port()));
    node0.start();

    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    couchbase::core::cluster_options options{};
    options.enable_tls = false;
    options.use_ip_protocol = couchbase::core::io::ip_protocol::force_ipv4;
    options.config_poll_interval = 10s;
    auto bucket = make_bucket(io, tls, node0.port(), options, "localhost");

    bucket_io_guard io_guard{ bucket, io };

    std::promise<std::error_code> bootstrap_promise;
    bucket->bootstrap([&](std::error_code ec, const configuration&) {
      bootstrap_promise.set_value(ec);
    });
    assert_success(
      bootstrap_promise.get_future().get(),
      "localhost seed bootstraps when config advertises resolved 127.0.0.1 without thisNode");
    assert_true(wait_for_sessions(bucket, 1), "KV session ready");
    const auto session0 = bucket->unit_test_api().find_session_by_index(0);
    assert_true(session0.has_value(), "session registered at index 0");
    assert_eq(session0->index(), std::size_t{ 0 }, "session identifies node 0 via resolved IP");

    io_guard.close_now();
    node0.stop();
  }
}

void
bucketless_session_resolves_host_placeholder_consistently([[maybe_unused]] context& ctx)
{
  kv_node node0{};
  auto cfg_json = [&node0](int rev) {
    return fmt::format(
      R"({{"rev":{},"revEpoch":1,"nodesExt":[{{"services":{{"kv":{},"mgmt":8091}},"hostname":"$HOST","thisNode":true}}]}})",
      rev,
      node0.port());
  };
  node0.set_config(cfg_json(1));
  node0.start();

  asio::io_context io{};
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.use_ip_protocol = couchbase::core::io::ip_protocol::force_ipv4;
  couchbase::core::origin origin{ make_credentials(), "localhost", node0.port(), options };
  couchbase::core::io::mcbp_session session{ "client-id", "node-uuid", io, origin, nullptr };

  std::promise<std::error_code> p;
  session.bootstrap([&](std::error_code ec, configuration) {
    p.set_value(ec);
  });
  auto work = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });
  const auto ec = p.get_future().get();
  const auto after_bootstrap = session.config();

  node0.set_config(cfg_json(2));
  couchbase::core::protocol::client_request<
    couchbase::core::protocol::get_cluster_config_request_body>
    req;
  req.opaque(session.next_opaque());
  session.write_and_flush(req.data());
  std::optional<configuration> after_poll{};
  const auto deadline = std::chrono::steady_clock::now() + 3s;
  while (std::chrono::steady_clock::now() < deadline) {
    after_poll = session.config();
    if (after_poll && after_poll->rev == 2) {
      break;
    }
    std::this_thread::sleep_for(10ms);
  }

  session.stop(couchbase::retry_reason::do_not_retry);
  work.reset();
  io_thread.join();
  node0.stop();

  assert_success(ec, "bucket-less session bootstraps from a GCCCP configuration");
  assert_true(after_bootstrap.has_value() && after_poll.has_value() && after_poll->rev == 2,
              "bootstrap and poll configurations both applied");
  assert_eq(after_bootstrap->nodes.at(0).hostname,
            std::string{ "localhost" },
            "$HOST in the bootstrap GCCCP configuration resolves to the bootstrap hostname");
  assert_eq(after_poll->nodes.at(0).hostname,
            after_bootstrap->nodes.at(0).hostname,
            "$HOST resolves to the same hostname at bootstrap and on the first poll");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(parses_vbucket_map_forward_and_validates_bounds) },
      { CASE(resolve_replica_index_uses_forward_map_and_falls_back_gracefully) },
      { CASE(active_and_replica_mcbp_commands_route_via_forward_map_on_nmvb),
        {},
        timeout::network },
      { CASE(nmvb_retry_switches_to_new_vbmap_once_newer_revision_arrives), {}, timeout::network },
      { CASE(queue_request_keyed_and_premapped_vbucket_route_via_forward_map),
        {},
        timeout::network },
      { CASE(nmvb_non_newer_config_is_dropped_without_full_parse), {}, timeout::network },
      { CASE(bucketless_session_resolves_host_placeholder_consistently), {}, timeout::network },
      { CASE(bootstrap_resolves_host_placeholder_to_bootstrap_hostname_consistently),
        {},
        timeout::network },
    },
  };
}

} // namespace couchbase::test
