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
#include "core/cluster_label_listener.hxx"
#include "core/cluster_options.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/io/mcbp_session_unit_test_api.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/operations/document_get.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
#include "core/protocol/cmd_get_cluster_config.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"

#include <couchbase/error_codes.hxx>
#include <couchbase/logger.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/write.hpp>
#include <spdlog/fmt/fmt.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <future>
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

auto
make_bucket_config_json(std::int64_t epoch,
                        std::int64_t rev,
                        const std::vector<std::uint16_t>& kv_ports,
                        std::size_t this_node_idx,
                        std::string_view vbmap_json) -> std::string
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
  return fmt::format(
    R"({{"rev":{},"revEpoch":{},"name":"default","nodeLocator":"vbucket","nodesExt":[{}],"vBucketServerMap":{{"hashAlgorithm":"CRC","numReplicas":0,"serverList":[{}],"vBucketMap":{}}}}})",
    rev,
    epoch,
    nodes_ext,
    server_list,
    vbmap_json);
}

auto
build_mcbp_response(std::uint8_t opcode,
                    std::uint16_t status,
                    std::uint32_t opaque,
                    std::string_view extras = {},
                    std::string_view value = {},
                    std::uint8_t datatype = 0) -> std::vector<std::uint8_t>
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
  return pkt;
}

auto
build_cluster_map_push(std::int64_t epoch,
                       std::int64_t rev,
                       std::string_view bucket_name,
                       std::string_view json_body) -> std::vector<std::uint8_t>
{
  const auto key_len = static_cast<std::uint16_t>(bucket_name.size());
  const std::uint8_t ext_len = 16;
  const auto total_body = static_cast<std::uint32_t>(ext_len + key_len + json_body.size());
  std::vector<std::uint8_t> pkt(24 + total_body, 0);
  pkt[0] = 0x82; // server_request
  pkt[1] = 0x01; // cluster_map_change_notification
  pkt[2] = static_cast<std::uint8_t>((key_len >> 8U) & 0xffU);
  pkt[3] = static_cast<std::uint8_t>(key_len & 0xffU);
  pkt[4] = ext_len;
  pkt[8] = static_cast<std::uint8_t>((total_body >> 24U) & 0xffU);
  pkt[9] = static_cast<std::uint8_t>((total_body >> 16U) & 0xffU);
  pkt[10] = static_cast<std::uint8_t>((total_body >> 8U) & 0xffU);
  pkt[11] = static_cast<std::uint8_t>(total_body & 0xffU);

  const auto u_epoch = static_cast<std::uint64_t>(epoch);
  const auto u_rev = static_cast<std::uint64_t>(rev);
  for (int i = 0; i < 8; ++i) {
    pkt[24 + static_cast<std::size_t>(i)] =
      static_cast<std::uint8_t>((u_epoch >> (56U - static_cast<unsigned>(i * 8))) & 0xffU);
    pkt[32 + static_cast<std::size_t>(i)] =
      static_cast<std::uint8_t>((u_rev >> (56U - static_cast<unsigned>(i * 8))) & 0xffU);
  }
  for (std::size_t i = 0; i < bucket_name.size(); ++i) {
    pkt[24 + ext_len + i] = static_cast<std::uint8_t>(bucket_name[i]);
  }
  for (std::size_t i = 0; i < json_body.size(); ++i) {
    pkt[24 + ext_len + key_len + i] = static_cast<std::uint8_t>(json_body[i]);
  }
  return pkt;
}

auto
build_cluster_map_push_4byte_extras(std::string_view bucket_name, std::string_view json_body)
  -> std::vector<std::uint8_t>
{
  const auto key_len = static_cast<std::uint16_t>(bucket_name.size());
  const std::uint8_t ext_len = 4;
  const auto total_body = static_cast<std::uint32_t>(ext_len + key_len + json_body.size());
  std::vector<std::uint8_t> pkt(24 + total_body, 0);
  pkt[0] = 0x82; // server_request
  pkt[1] = 0x01; // cluster_map_change_notification
  pkt[2] = static_cast<std::uint8_t>((key_len >> 8U) & 0xffU);
  pkt[3] = static_cast<std::uint8_t>(key_len & 0xffU);
  pkt[4] = ext_len;
  pkt[8] = static_cast<std::uint8_t>((total_body >> 24U) & 0xffU);
  pkt[9] = static_cast<std::uint8_t>((total_body >> 16U) & 0xffU);
  pkt[10] = static_cast<std::uint8_t>((total_body >> 8U) & 0xffU);
  pkt[11] = static_cast<std::uint8_t>(total_body & 0xffU);
  pkt[27] = 1; // protocol_revision = 1
  for (std::size_t i = 0; i < bucket_name.size(); ++i) {
    pkt[24 + ext_len + i] = static_cast<std::uint8_t>(bucket_name[i]);
  }
  for (std::size_t i = 0; i < json_body.size(); ++i) {
    pkt[24 + ext_len + key_len + i] = static_cast<std::uint8_t>(json_body[i]);
  }
  return pkt;
}

auto
make_nmvb_message(std::string_view json_body) -> couchbase::core::io::mcbp_message
{
  couchbase::core::io::mcbp_message msg{};
  msg.header.magic = 0x81;
  msg.header.opcode = 0x00;
  msg.header.datatype = 0x01;
  msg.header.specific = 0x0700; // network-order 0x0007 (not_my_vbucket)
  msg.body.resize(json_body.size());
  std::memcpy(msg.body.data(), json_body.data(), json_body.size());
  return msg;
}

class kv_node
{
public:
  kv_node()
    : acceptor_{ io_, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 } }
    , port_{ acceptor_.local_endpoint().port() }
  {
  }

  ~kv_node()
  {
    stop();
  }

  kv_node(const kv_node&) = delete;
  kv_node(kv_node&&) = delete;
  auto operator=(const kv_node&) -> kv_node& = delete;
  auto operator=(kv_node&&) -> kv_node& = delete;

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  void set_config(std::string json)
  {
    const std::scoped_lock lock(mutex_);
    config_json_ = std::move(json);
  }

  // Sends the bytes before each response to GET_CLUSTER_CONFIG.
  void set_push_before_config(std::vector<std::uint8_t> bytes)
  {
    const std::scoped_lock lock(mutex_);
    push_before_config_ = std::move(bytes);
  }

  // Announces collections in HELLO and resolves every collection name.
  void enable_collections()
  {
    collections_ = true;
  }

  void send_raw_to_latest(std::vector<std::uint8_t> bytes)
  {
    std::promise<void> done;
    auto f = done.get_future();
    asio::post(io_, [this, bytes = std::move(bytes), p = std::move(done)]() mutable {
      if (!sockets_.empty() && sockets_.back() != nullptr && sockets_.back()->is_open()) {
        std::error_code ec;
        asio::write(*sockets_.back(), asio::buffer(bytes), ec);
      }
      p.set_value();
    });
    f.get();
  }

  void drop_connections()
  {
    std::promise<void> done;
    auto f = done.get_future();
    asio::post(io_, [this, p = std::move(done)]() mutable {
      std::error_code ec;
      for (const auto& s : sockets_) {
        if (s != nullptr) {
          s->close(ec);
        }
      }
      sockets_.clear();
      p.set_value();
    });
    f.get();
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
        asio::async_read(
          *sock,
          asio::buffer(*body),
          [this, body, dispatch = std::move(dispatch)](std::error_code bec, std::size_t) mutable {
            if (bec || stopping_.load(std::memory_order_acquire)) {
              return;
            }
            dispatch();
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
    auto send = [&sock](const std::vector<std::uint8_t>& pkt) {
      std::error_code ec;
      asio::write(*sock, asio::buffer(pkt), ec);
    };
    switch (opcode) {
      case 0x1f: // HELLO
        send(build_mcbp_response(
          opcode, 0x0000, opaque, {}, collections_ ? std::string("\x00\x12", 2) : std::string{}));
        break;
      case 0x20: // SASL_LIST_MECHS
        send(build_mcbp_response(opcode, 0x0000, opaque, {}, "PLAIN"));
        break;
      case 0x21: // SASL_AUTH
      case 0x89: // SELECT_BUCKET
        send(build_mcbp_response(opcode, 0x0000, opaque));
        break;
      case 0xfe: // GET_ERROR_MAP
        send(build_mcbp_response(
          opcode, 0x0000, opaque, {}, R"({"version":1,"revision":1,"errors":{}})"));
        break;
      case 0xb5: { // GET_CLUSTER_CONFIG
        std::string cfg;
        std::vector<std::uint8_t> push;
        {
          const std::scoped_lock lock(mutex_);
          cfg = config_json_;
          push = push_before_config_;
        }
        if (!push.empty()) {
          send(push);
        }
        send(build_mcbp_response(opcode, 0x0000, opaque, {}, cfg, 0x01));
      } break;
      case 0xbb: // GET_COLLECTION_ID: manifest id and collection id
        send(build_mcbp_response(opcode, 0x0000, opaque, std::string(11, '\0') + '\x08'));
        break;
      default:
        send(build_mcbp_response(opcode, 0x0001, opaque));
        break;
    }
  }

  asio::io_context io_{};
  asio::ip::tcp::acceptor acceptor_;
  std::uint16_t port_;
  std::mutex mutex_{};
  std::string config_json_{};
  std::vector<std::uint8_t> push_before_config_{};
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> sockets_{};
  std::atomic_bool stopping_{ false };
  std::atomic_bool collections_{ false };
  std::thread io_thread_{};
};

class captured_log
{
public:
  captured_log()
  {
    couchbase::logger::register_log_callback([state = state_](std::string_view msg,
                                                              couchbase::logger::log_level level,
                                                              auto /* location */) {
      std::function<void(std::string_view)> observer{};
      {
        const std::scoped_lock lock(state->mutex);
        state->entries.emplace_back(level, std::string{ msg });
        observer = state->observer;
      }
      if (observer) {
        observer(msg);
      }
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

  // Calls the observer with each line, on the thread that logs it.
  void observe(std::function<void(std::string_view)> observer)
  {
    const std::scoped_lock lock(state_->mutex);
    state_->observer = std::move(observer);
  }

  [[nodiscard]] auto count(couchbase::logger::log_level level, std::string_view text) const
    -> std::size_t
  {
    const std::scoped_lock lock(state_->mutex);
    std::size_t hits = 0;
    for (const auto& [lvl, message] : state_->entries) {
      if (lvl == level && message.find(text) != std::string::npos) {
        ++hits;
      }
    }
    return hits;
  }

  // The positions of the lines that contain the text, at any level.
  [[nodiscard]] auto positions(std::string_view text) const -> std::vector<std::size_t>
  {
    const std::scoped_lock lock(state_->mutex);
    std::vector<std::size_t> hits{};
    for (std::size_t i = 0; i < state_->entries.size(); ++i) {
      if (state_->entries[i].second.find(text) != std::string::npos) {
        hits.push_back(i);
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
    std::vector<std::pair<couchbase::logger::log_level, std::string>> entries{};
    std::function<void(std::string_view)> observer{};
  };
  std::shared_ptr<state> state_{ std::make_shared<state>() };
};

class bucket_io_guard
{
public:
  bucket_io_guard(std::shared_ptr<couchbase::core::bucket> bucket, asio::io_context& io)
    : bucket_(std::move(bucket))
    , work_(asio::make_work_guard(io))
    , thread_([&io]() {
      io.run();
    })
  {
  }

  ~bucket_io_guard()
  {
    close_now();
  }

  bucket_io_guard(const bucket_io_guard&) = delete;
  bucket_io_guard(bucket_io_guard&&) = delete;
  auto operator=(const bucket_io_guard&) -> bucket_io_guard& = delete;
  auto operator=(bucket_io_guard&&) -> bucket_io_guard& = delete;

  void close_now()
  {
    if (closed_) {
      return;
    }
    closed_ = true;
    bucket_->close();
    work_.reset();
    if (thread_.joinable()) {
      thread_.join();
    }
  }

private:
  std::shared_ptr<couchbase::core::bucket> bucket_;
  asio::executor_work_guard<asio::io_context::executor_type> work_;
  std::thread thread_;
  bool closed_{ false };
};

auto
get_bucket_config(const std::shared_ptr<couchbase::core::bucket>& bucket)
  -> std::shared_ptr<configuration>
{
  std::promise<std::shared_ptr<configuration>> p;
  bucket->with_configuration([&](std::error_code, std::shared_ptr<configuration> cfg) {
    p.set_value(std::move(cfg));
  });
  return p.get_future().get();
}

void
drain_io(asio::io_context& io)
{
  std::promise<void> p;
  asio::post(io, [&]() {
    p.set_value();
  });
  p.get_future().get();
}

auto
wait_for_sessions(const std::shared_ptr<couchbase::core::bucket>& bucket, std::size_t count) -> bool
{
  const auto deadline = std::chrono::steady_clock::now() + scaled_budget(3s);
  while (std::chrono::steady_clock::now() < deadline) {
    bool all_ready = true;
    for (std::size_t i = 0; i < count; ++i) {
      auto s = bucket->unit_test_api().find_session_by_index(i);
      if (!s || !s->is_bootstrapped() || s->is_stopped()) {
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

auto
wait_until(const std::function<bool()>& pred, std::chrono::milliseconds budget = 2000ms) -> bool
{
  const auto deadline = std::chrono::steady_clock::now() + budget;
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) {
      return true;
    }
    std::this_thread::sleep_for(5ms);
  }
  return pred();
}

void
second_session_skips_pushed_and_nmvb_config_already_applied([[maybe_unused]] context& ctx)
{
  kv_node node0{};
  kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_config(make_bucket_config_json(1, 10, ports, 0, "[[0]]"));
  node1.set_config(make_bucket_config_json(1, 10, ports, 1, "[[0]]"));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.config_poll_interval = 30s;
  auto bucket = make_bucket(io, tls, node0.port(), options);
  bucket_io_guard io_guard{ bucket, io };

  std::promise<std::error_code> bp;
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    bp.set_value(ec);
  });
  assert_success(bp.get_future().get(), "bucket bootstrapped");
  assert_true(wait_for_sessions(bucket, 2), "both sessions ready");

  captured_log log;

  // 16-byte extras push: node0 parses 1:11, node1 skips 1:11 without parsing (unparseable sentinel
  // nodesExt proves parse_config() is not reached).
  node0.send_raw_to_latest(
    build_cluster_map_push(1, 11, "default", make_bucket_config_json(1, 11, ports, 0, "[[1]]")));
  assert_true(wait_until([&]() {
                return get_bucket_config(bucket)->rev.value_or(0) == 11;
              }),
              "bucket applied rev 1:11 from node0");

  log.clear();
  const std::string sentinel_1_11 =
    R"({"rev":11,"revEpoch":1,"name":"default","nodesExt":"invalid-sentinel"})";
  node1.send_raw_to_latest(build_cluster_map_push(1, 11, "default", sentinel_1_11));
  assert_true(wait_until([&]() {
                return log.count(couchbase::logger::log_level::trace,
                                 "ignoring pushed configuration without parsing it") >= 1;
              }),
              "node1 skipped pushed rev 1:11 without parsing");
  assert_eq(log.count(couchbase::logger::log_level::trace, "parsing pushed configuration"),
            std::size_t{ 0 },
            "node1 did not parse rev 1:11");

  // NMVB carrying 1:11 on node1 is also skipped without parsing and logs the shared revision.
  log.clear();
  auto session1 = bucket->unit_test_api().find_session_by_index(1);
  assert_true(session1.has_value(), "session1 present");
  session1->handle_not_my_vbucket(make_nmvb_message(sentinel_1_11));
  assert_eq(log.count(couchbase::logger::log_level::warn, "as it could not be parsed"),
            std::size_t{ 0 },
            "node1 skipped nmvb rev 1:11 without reaching parse_config()");
  assert_eq(log.count(couchbase::logger::log_level::trace, "shared=1.11"),
            std::size_t{ 1 },
            "nmvb skip log identifies the shared applied revision");

  // 4-byte extras push (no revision in extras): falls back to scan_config_revision() so node1 skips
  // 1:12 after node0 applies it.
  node0.send_raw_to_latest(build_cluster_map_push_4byte_extras(
    "default", make_bucket_config_json(1, 12, ports, 0, "[[0]]")));
  assert_true(wait_until([&]() {
                return get_bucket_config(bucket)->rev.value_or(0) == 12;
              }),
              "bucket applied 4-byte-extras rev 1:12 from node0");

  log.clear();
  const std::string sentinel_1_12 =
    R"({"rev":12,"revEpoch":1,"name":"default","nodesExt":"invalid-sentinel"})";
  node1.send_raw_to_latest(build_cluster_map_push_4byte_extras("default", sentinel_1_12));
  assert_true(wait_until([&]() {
                return log.count(couchbase::logger::log_level::trace,
                                 "ignoring pushed configuration without parsing it") >= 1;
              }),
              "node1 skipped 4-byte-extras pushed rev 1:12 via top-level scan");

  io_guard.close_now();
  node0.stop();
  node1.stop();
}

void
mapless_vbucket_config_does_not_suppress_valid_map_on_sibling_session([[maybe_unused]] context& ctx)
{
  kv_node node0{};
  kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_config(make_bucket_config_json(1, 1, ports, 0, "[[0]]"));
  node1.set_config(make_bucket_config_json(1, 1, ports, 1, "[[0]]"));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.config_poll_interval = 30s;
  auto bucket = make_bucket(io, tls, node0.port(), options);
  bucket_io_guard io_guard{ bucket, io };

  std::promise<std::error_code> bp;
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    bp.set_value(ec);
  });
  assert_success(bp.get_future().get(), "bucket bootstrapped");
  assert_true(wait_for_sessions(bucket, 2), "both sessions ready");

  auto session0 = bucket->unit_test_api().find_session_by_index(0);
  assert_true(session0.has_value(), "session0 present");
  const std::string mapless_1_2 = fmt::format(
    R"({{"revEpoch":1,"rev":2,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"services":{{"kv":{},"mgmt":8091}},"hostname":"127.0.0.1","thisNode":true}}]}})",
    node0.port());
  session0->handle_not_my_vbucket(make_nmvb_message(mapless_1_2));
  drain_io(io);
  assert_eq(get_bucket_config(bucket)->rev.value_or(0),
            std::int64_t{ 1 },
            "bucket rejected map-less vbucket config 1:2");

  node1.send_raw_to_latest(
    build_cluster_map_push(1, 2, "default", make_bucket_config_json(1, 2, ports, 1, "[[1]]")));
  assert_true(wait_until([&]() {
                return get_bucket_config(bucket)->rev.value_or(0) == 2;
              }),
              "sibling session1 parsed and applied valid rev 1:2");

  io_guard.close_now();
  node0.stop();
  node1.stop();
}

void
stopped_accepting_session_does_not_suppress_surviving_session_recovery(
  [[maybe_unused]] context& ctx)
{
  kv_node node0{};
  kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_config(make_bucket_config_json(1, 1, ports, 0, "[[0]]"));
  node1.set_config(make_bucket_config_json(1, 1, ports, 1, "[[0]]"));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.config_poll_interval = 30s;
  auto bucket = make_bucket(io, tls, node0.port(), options);
  bucket_io_guard io_guard{ bucket, io };

  std::promise<std::error_code> bp;
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    bp.set_value(ec);
  });
  assert_success(bp.get_future().get(), "bucket bootstrapped");
  assert_true(wait_for_sessions(bucket, 2), "both sessions ready");

  auto session0 = bucket->unit_test_api().find_session_by_index(0);
  auto session1 = bucket->unit_test_api().find_session_by_index(1);
  assert_true(session0.has_value() && session1.has_value(), "both sessions present");

  // Push rev 1:2 followed immediately by auth_stale (0x001f) in the same TCP write so session0
  // stops before its posted listener->update_config(1:2) runs.
  auto combined =
    build_cluster_map_push(1, 2, "default", make_bucket_config_json(1, 2, ports, 0, "[[1]]"));
  auto stale = build_mcbp_response(0x00, 0x001f, 0xdeadbeefU);
  combined.insert(combined.end(), stale.begin(), stale.end());
  node0.send_raw_to_latest(std::move(combined));

  assert_true(wait_until([&]() {
                return session0->is_stopped();
              }),
              "session0 stopped by auth_stale");
  drain_io(io);
  assert_eq(get_bucket_config(bucket)->rev.value_or(0),
            std::int64_t{ 1 },
            "bucket stayed at rev 1:1 when stopped session0 dropped delivery");

  // Surviving session1 pushes rev 1:2: must parse and advance the bucket immediately.
  node1.send_raw_to_latest(
    build_cluster_map_push(1, 2, "default", make_bucket_config_json(1, 2, ports, 1, "[[1]]")));
  assert_true(wait_until([&]() {
                return get_bucket_config(bucket)->rev.value_or(0) == 2;
              }),
              "surviving session1 recovered rev 1:2 via push without waiting for poll");

  // Repeat with not_my_vbucket recovery after session0 reconnects and stops on rev 1:3.
  assert_true(wait_for_sessions(bucket, 2), "session0 reconnected");
  auto session0_reconnected = bucket->unit_test_api().find_session_by_index(0);
  assert_true(session0_reconnected.has_value(), "reconnected session0 present");
  auto combined3 =
    build_cluster_map_push(1, 3, "default", make_bucket_config_json(1, 3, ports, 0, "[[0]]"));
  auto stale3 = build_mcbp_response(0x00, 0x001f, 0xfeedfaceU);
  combined3.insert(combined3.end(), stale3.begin(), stale3.end());
  node0.send_raw_to_latest(std::move(combined3));

  assert_true(wait_until([&]() {
                return session0_reconnected->is_stopped();
              }),
              "reconnected session0 stopped by auth_stale");
  drain_io(io);
  assert_eq(get_bucket_config(bucket)->rev.value_or(0),
            std::int64_t{ 2 },
            "bucket stayed at rev 1:2 when stopped session0 dropped rev 1:3");

  session1->handle_not_my_vbucket(
    make_nmvb_message(make_bucket_config_json(1, 3, ports, 1, "[[0]]")));
  assert_true(wait_until([&]() {
                return get_bucket_config(bucket)->rev.value_or(0) == 3;
              }),
              "surviving session1 recovered rev 1:3 via not_my_vbucket");

  io_guard.close_now();
  node0.stop();
  node1.stop();
}

void
pre_force_session_cannot_poison_applied_revision_after_forced_reset([[maybe_unused]] context& ctx)
{
  kv_node old_node{};
  kv_node new_node{};
  old_node.set_config(make_bucket_config_json(5, 100, { old_node.port() }, 0, "[[0]]"));
  new_node.set_config(make_bucket_config_json(1, 1, { new_node.port() }, 0, "[[0]]"));
  old_node.start();
  new_node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.config_poll_interval = 30s;
  auto bucket = make_bucket(io, tls, old_node.port(), options);
  bucket_io_guard io_guard{ bucket, io };

  std::promise<std::error_code> bp;
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    bp.set_value(ec);
  });
  assert_success(bp.get_future().get(), "bucket bootstrapped on Cluster 1 (5:100)");
  assert_true(wait_for_sessions(bucket, 1), "old_node session ready");
  auto old_session = bucket->unit_test_api().find_session_by_index(0);
  assert_true(old_session.has_value(), "old_session present");

  auto forced_cfg = couchbase::core::protocol::parse_config(
    make_bucket_config_json(1, 1, { new_node.port() }, 0, "[[0]]"), "127.0.0.1", new_node.port());
  forced_cfg.force = true;

  // Enqueue a pre-force 5:101 update on old_session (taking a pending claim on applied_revision_)
  // and immediately apply Cluster 2's forced 1:1 reset in the same io_context turn. The reset must
  // clear the pre-force claim, stop old_session, and keep Cluster 2 at 1:1.
  std::promise<void> race_done;
  asio::post(io, [&]() {
    old_session->handle_not_my_vbucket(
      make_nmvb_message(make_bucket_config_json(5, 101, { old_node.port() }, 0, "[[0]]")));
    bucket->update_config(forced_cfg);
    race_done.set_value();
  });
  race_done.get_future().get();

  assert_true(wait_until([&]() {
                return old_session->is_stopped();
              }),
              "old_session stopped");
  assert_true(wait_for_sessions(bucket, 1), "new_node bootstrapped at rev 1:1");
  drain_io(io);
  assert_eq(get_bucket_config(bucket)->epoch.value_or(0),
            std::int64_t{ 1 },
            "bucket stayed on Cluster 2 epoch 1");
  assert_eq(get_bucket_config(bucket)->rev.value_or(0),
            std::int64_t{ 1 },
            "bucket stayed on Cluster 2 rev 1");

  // Cluster 2's new_node pushes rev 1:2: must be parsed and applied.
  new_node.send_raw_to_latest(build_cluster_map_push(
    1, 2, "default", make_bucket_config_json(1, 2, { new_node.port() }, 0, "[[0]]")));
  assert_true(wait_until([&]() {
                const auto cfg = get_bucket_config(bucket);
                return cfg->epoch.value_or(0) == 1 && cfg->rev.value_or(0) == 2;
              }),
              "Cluster 2 push 1:2 applied without poisoning from pre-force 5:101");

  io_guard.close_now();
  old_node.stop();
  new_node.stop();
}

void
non_forced_bootstrap_revision_prevents_redundant_push_parse([[maybe_unused]] context& ctx)
{
  kv_node node0{};
  kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_config(make_bucket_config_json(1, 10, ports, 0, "[[0]]"));
  node1.set_config(make_bucket_config_json(1, 11, ports, 1, "[[1]]"));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.config_poll_interval = 30s;
  auto bucket = make_bucket(io, tls, node0.port(), options);
  bucket_io_guard io_guard{ bucket, io };

  std::promise<std::error_code> bp;
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    bp.set_value(ec);
  });
  assert_success(bp.get_future().get(), "bucket bootstrapped");
  assert_true(wait_for_sessions(bucket, 2), "both sessions ready");
  assert_eq(get_bucket_config(bucket)->rev.value_or(0),
            std::int64_t{ 11 },
            "bucket applied rev 1:11 from node1 bootstrap");

  captured_log log;
  const std::string sentinel_1_11 =
    R"({"rev":11,"revEpoch":1,"name":"default","nodesExt":"invalid-sentinel"})";
  node0.send_raw_to_latest(build_cluster_map_push(1, 11, "default", sentinel_1_11));
  assert_true(wait_until([&]() {
                return log.count(couchbase::logger::log_level::trace,
                                 "ignoring pushed configuration without parsing it") >= 1;
              }),
              "node0 skipped pushed rev 1:11 already applied during node1 bootstrap");
  assert_eq(log.count(couchbase::logger::log_level::trace, "parsing pushed configuration"),
            std::size_t{ 0 },
            "node0 did not parse rev 1:11");

  io_guard.close_now();
  node0.stop();
  node1.stop();
}

void
null_shared_applied_revision_falls_back_to_private_instance([[maybe_unused]] context& ctx)
{
  kv_node node0{};
  const std::vector<std::uint16_t> ports{ node0.port() };
  node0.set_config(make_bucket_config_json(1, 1, ports, 0, "[[0]]"));
  node0.start();

  asio::io_context io{};
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  couchbase::core::origin origin{ make_credentials(), "127.0.0.1", node0.port(), options };
  couchbase::core::io::mcbp_session session{ "client-id", "node-uuid", io,
                                             origin,      nullptr,     "default" };

  auto work = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });

  std::promise<std::error_code> bp;
  session.bootstrap([&](std::error_code ec, configuration) {
    bp.set_value(ec);
  });
  assert_success(bp.get_future().get(), "session bootstrapped");

  session.share_applied_revision(nullptr);
  session.handle_not_my_vbucket(
    make_nmvb_message(make_bucket_config_json(1, 2, ports, 0, "[[0]]")));
  assert_true(wait_until([&]() {
                const auto cfg = session.config();
                return cfg.has_value() && cfg->rev.value_or(0) == 2;
              }),
              "session handles nmvb and updates config after share_applied_revision(nullptr)");

  session.stop(couchbase::retry_reason::do_not_retry);
  work.reset();
  io_thread.join();
  node0.stop();
}

auto
options_with_poll_interval(std::chrono::milliseconds interval) -> couchbase::core::cluster_options
{
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.config_poll_interval = interval;
  return options;
}

auto
bootstrap_bucket(const std::shared_ptr<couchbase::core::bucket>& bucket) -> std::error_code
{
  std::promise<std::error_code> done;
  bucket->bootstrap([&done](std::error_code ec, const configuration&) {
    done.set_value(ec);
  });
  return done.get_future().get();
}

void
assert_dropped_at_bootstrap(kv_node& node, const std::string& json)
{
  node.set_config(json);
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const captured_log log;
  auto bucket = make_bucket(io, tls, node.port(), options_with_poll_interval(30s));
  bucket_io_guard io_guard{ bucket, io };
  const auto ec = bootstrap_bucket(bucket);
  io_guard.close_now();
  node.stop();

  assert_eq(ec,
            std::error_code{ couchbase::errc::network::configuration_not_available },
            "the bucket does not accept the config");
  assert_eq(log.count(couchbase::logger::log_level::info, json),
            std::size_t{ 1 },
            "the dropped config is logged in full once");
}

void
bootstrap_config_without_a_vbucket_map_is_logged_in_full([[maybe_unused]] context& ctx)
{
  kv_node node{};
  assert_dropped_at_bootstrap(node, make_bucket_config_json(1, 11, { node.port() }, 0, "null"));
}

void
bootstrap_config_without_this_node_is_logged_in_full([[maybe_unused]] context& ctx)
{
  kv_node node{};
  // Port 1 is not the port of the node, and no node is marked as "thisNode".
  assert_dropped_at_bootstrap(node, make_bucket_config_json(1, 11, { 1 }, 1, "[[0]]"));
}

// Bootstraps at revision 1.10, then rebootstraps twice from a node that sends this revision.
void
assert_dropped_at_rebootstrap(std::int64_t rev)
{
  kv_node node{};
  node.set_config(make_bucket_config_json(1, 10, { node.port() }, 0, "[[0]]"));
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const captured_log log;
  auto bucket = make_bucket(io, tls, node.port(), options_with_poll_interval(30s));
  bucket_io_guard io_guard{ bucket, io };
  const auto ec = bootstrap_bucket(bucket);
  const auto json = make_bucket_config_json(1, rev, { node.port() }, 0, "null");
  node.set_config(json);
  bool ignored = true;
  for (std::size_t attempt = 1; attempt <= 2; ++attempt) {
    bucket->rebootstrap({ { "127.0.0.1", std::to_string(node.port()) } });
    ignored = ignored && wait_until(
                           [&log, attempt]() {
                             return log.count(couchbase::logger::log_level::debug,
                                              "config without a vbucket map, ignoring") == attempt;
                           },
                           scaled_budget(2s));
  }
  io_guard.close_now();
  node.stop();

  assert_success(ec, "bucket bootstrapped");
  assert_true(ignored, "each rebootstrap ignores the config");
  assert_eq(log.count(couchbase::logger::log_level::info, json),
            std::size_t{ 1 },
            "the dropped config is logged in full once");
}

void
rebootstrap_config_without_a_vbucket_map_is_logged_in_full([[maybe_unused]] context& ctx)
{
  assert_dropped_at_rebootstrap(11);
}

void
rebootstrap_config_with_an_older_revision_is_logged_in_full([[maybe_unused]] context& ctx)
{
  assert_dropped_at_rebootstrap(1);
}

// A session skips a config that another session delivered, so its own config can be older than the
// config of the bucket.
void
dropped_config_is_compared_with_the_config_of_the_bucket([[maybe_unused]] context& ctx)
{
  kv_node node0{};
  kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_config(make_bucket_config_json(1, 1, ports, 0, "[[0]]"));
  node1.set_config(make_bucket_config_json(1, 1, ports, 1, "[[0]]"));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const captured_log log;
  auto bucket = make_bucket(io, tls, node0.port(), options_with_poll_interval(30s));
  bucket_io_guard io_guard{ bucket, io };
  assert_success(bootstrap_bucket(bucket), "bucket bootstrapped");
  assert_true(wait_for_sessions(bucket, 2), "both sessions ready");
  drain_io(io);

  const auto session0 = bucket->unit_test_api().find_session_by_index(0);
  const auto session1 = bucket->unit_test_api().find_session_by_index(1);
  assert_true(session0.has_value() && session1.has_value(), "both sessions present");
  session0->handle_not_my_vbucket(
    make_nmvb_message(make_bucket_config_json(1, 2, ports, 0, "[[1]]")));
  assert_true(wait_until(
                [&]() {
                  return get_bucket_config(bucket)->rev.value_or(0) == 2;
                },
                scaled_budget(2s)),
              "the bucket applied 1.2 from session0");
  session1->handle_not_my_vbucket(make_nmvb_message(make_bucket_config_json(1, 3, ports, 1, "[]")));
  io_guard.close_now();
  node0.stop();
  node1.stop();

  assert_eq(log.count(couchbase::logger::log_level::info,
                      "Dropping config for bucket [default] (revision 1.2 -> 1.3)"),
            std::size_t{ 1 },
            "the line has the revision that the bucket uses");
}

auto
make_mapless_config_json(std::int64_t rev, std::uint16_t kv_port, std::string_view node_locator)
  -> std::string
{
  return fmt::format(
    R"({{"revEpoch":1,"rev":{},"name":"default","nodeLocator":"{}","nodesExt":[{{"services":{{"kv":{},"mgmt":8091}},"hostname":"127.0.0.1","thisNode":true}}]}})",
    rev,
    node_locator,
    kv_port);
}

// Bootstraps a bucket with config 1.1, which has two vbuckets. Then its session receives the given
// configs, in order. Returns the revisions that the session and the bucket use at the end.
auto
revisions_after(const std::function<std::vector<std::string>(std::uint16_t)>& make_configs)
  -> std::pair<std::string, std::string>
{
  kv_node node{};
  node.set_config(make_bucket_config_json(1, 1, { node.port() }, 0, "[[0],[0]]"));
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_bucket(io, tls, node.port(), options_with_poll_interval(30s));
  bucket_io_guard io_guard{ bucket, io };
  assert_success(bootstrap_bucket(bucket), "bucket bootstrapped");
  assert_true(wait_for_sessions(bucket, 1), "session ready");
  drain_io(io);

  const auto session = bucket->unit_test_api().find_session_by_index(0);
  assert_true(session.has_value(), "session present");
  for (const auto& json : make_configs(node.port())) {
    session->handle_not_my_vbucket(make_nmvb_message(json));
    drain_io(io);
  }
  const auto session_cfg = session->config();
  const auto bucket_cfg = get_bucket_config(bucket);
  assert_true(session_cfg.has_value(), "session config present");
  assert_true(bucket_cfg != nullptr, "bucket config present");
  auto revisions = std::make_pair(session_cfg->rev_str(), bucket_cfg->rev_str());
  io_guard.close_now();
  node.stop();
  return revisions;
}

void
config_without_a_vbucket_map_does_not_hide_the_valid_one([[maybe_unused]] context& ctx)
{
  const auto [session_rev, bucket_rev] = revisions_after([](std::uint16_t port) {
    return std::vector<std::string>{
      make_mapless_config_json(2, port, "vbucket"),
      make_bucket_config_json(1, 2, { port }, 0, "[[0],[-1]]"),
    };
  });
  assert_eq(
    session_rev, std::string{ "1.2" }, "the session is at the revision of the valid config");
  assert_eq(bucket_rev, std::string{ "1.2" }, "the bucket applied the valid config");
}

void
config_without_a_vbucket_map_keeps_the_number_of_vbuckets([[maybe_unused]] context& ctx)
{
  const auto [session_rev, bucket_rev] = revisions_after([](std::uint16_t port) {
    return std::vector<std::string>{
      make_mapless_config_json(2, port, "vbucket"),
      make_bucket_config_json(1, 3, { port }, 0, "[[0]]"),
    };
  });
  assert_eq(session_rev, std::string{ "1.1" }, "the session dropped both configs");
  assert_eq(bucket_rev, std::string{ "1.1" }, "the bucket kept its config");
}

void
config_without_a_vbucket_map_is_delivered_once([[maybe_unused]] context& ctx)
{
  const captured_log log;
  const auto [session_rev, bucket_rev] = revisions_after([](std::uint16_t port) {
    return std::vector<std::string>{
      make_mapless_config_json(2, port, "vbucket"),
      make_mapless_config_json(2, port, "vbucket"),
    };
  });
  assert_eq(session_rev, std::string{ "1.1" }, "the session kept its config");
  assert_eq(bucket_rev, std::string{ "1.1" }, "the bucket kept its config");
  assert_eq(log.count(couchbase::logger::log_level::warn, "has no non-empty partition map"),
            std::size_t{ 1 },
            "the bucket rejected the config once");
}

// The periodic poll is off, so only the poll that the bucket schedules when it rejects the config
// can deliver 1.2.
void
config_without_a_vbucket_map_makes_the_bucket_poll([[maybe_unused]] context& ctx)
{
  kv_node node{};
  node.set_config(make_bucket_config_json(1, 1, { node.port() }, 0, "[[0]]"));
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_bucket(io, tls, node.port(), options_with_poll_interval(0ms));
  bucket_io_guard io_guard{ bucket, io };
  assert_success(bootstrap_bucket(bucket), "bucket bootstrapped");
  assert_true(wait_for_sessions(bucket, 1), "session ready");

  node.set_config(make_bucket_config_json(1, 2, { node.port() }, 0, "[[0]]"));
  const auto session = bucket->unit_test_api().find_session_by_index(0);
  assert_true(session.has_value(), "session present");
  session->handle_not_my_vbucket(
    make_nmvb_message(make_mapless_config_json(2, node.port(), "vbucket")));
  const bool applied = wait_until(
    [&bucket]() {
      return get_bucket_config(bucket)->rev.value_or(0) == 2;
    },
    scaled_budget(2s));
  io_guard.close_now();
  node.stop();
  assert_true(applied, "the bucket polled and applied the valid config");
}

void
ketama_config_replaces_a_config_with_a_vbucket_map([[maybe_unused]] context& ctx)
{
  const auto [session_rev, bucket_rev] = revisions_after([](std::uint16_t port) {
    return std::vector<std::string>{ make_mapless_config_json(2, port, "ketama") };
  });
  assert_eq(session_rev, std::string{ "1.2" }, "the session applied the config");
  assert_eq(bucket_rev, std::string{ "1.2" }, "the bucket applied the config");
}

// The poll that follows a rejection waits for config_poll_floor, so only a new session can deliver
// 1.2 in time.
void
reconnecting_session_without_a_vbucket_map_does_not_hide_the_valid_one(
  [[maybe_unused]] context& ctx)
{
  kv_node node{};
  node.set_config(make_bucket_config_json(1, 1, { node.port() }, 0, "[[0]]"));
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const captured_log log;
  auto options = options_with_poll_interval(30s);
  options.config_poll_floor = 30s;
  auto bucket = make_bucket(io, tls, node.port(), options);
  bucket_io_guard io_guard{ bucket, io };
  assert_success(bootstrap_bucket(bucket), "bucket bootstrapped");
  assert_true(wait_for_sessions(bucket, 1), "session ready");

  node.set_config(make_mapless_config_json(2, node.port(), "vbucket"));
  node.drop_connections();
  const bool rejected = wait_until(
    [&log]() {
      return log.count(couchbase::logger::log_level::warn, "has no non-empty partition map") >= 1;
    },
    scaled_budget(2s));

  node.set_config(make_bucket_config_json(1, 2, { node.port() }, 0, "[[0]]"));
  const bool applied = wait_until(
    [&bucket]() {
      const auto cfg = get_bucket_config(bucket);
      return cfg != nullptr && cfg->rev.value_or(0) == 2;
    },
    scaled_budget(2s));
  const auto session = bucket->unit_test_api().find_session_by_index(0);
  const auto session_cfg = session.has_value() ? session->config() : std::nullopt;
  io_guard.close_now();
  node.stop();

  assert_true(rejected, "the bucket rejected the mapless bootstrap config");
  assert_true(applied, "the bucket applied the valid config of the same revision");
  assert_true(session_cfg.has_value() && session_cfg->vbmap.has_value(),
              "the active session holds a vbucket map");
  assert_eq(session_cfg->rev_str(), std::string{ "1.2" }, "the session is at revision 1.2");
}

void
secondary_session_without_a_vbucket_map_does_not_hide_the_valid_one([[maybe_unused]] context& ctx)
{
  kv_node node0{};
  kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_config(make_bucket_config_json(1, 1, ports, 0, "[[0],[0]]"));
  node1.set_config(make_bucket_config_json(1, 2, ports, 1, "null"));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const captured_log log;
  auto bucket = make_bucket(io, tls, node0.port(), options_with_poll_interval(30s));
  bucket_io_guard io_guard{ bucket, io };
  assert_success(bootstrap_bucket(bucket), "bucket bootstrapped");

  const bool rejected = wait_until(
    [&log]() {
      return log.count(couchbase::logger::log_level::warn, "has no non-empty partition map") >= 1;
    },
    scaled_budget(2s));

  node1.set_config(make_bucket_config_json(1, 2, ports, 1, "[[0],[1]]"));
  const bool applied = wait_until(
    [&bucket]() {
      const auto cfg = get_bucket_config(bucket);
      const auto s1 = bucket->unit_test_api().find_session_by_index(1);
      return cfg != nullptr && cfg->rev.value_or(0) == 2 && s1.has_value() &&
             s1->is_bootstrapped() && !s1->is_stopped();
    },
    scaled_budget(2s));
  assert_true(rejected, "the bucket rejected the mapless secondary bootstrap config");
  assert_true(applied, "the secondary session reconnected and delivered the valid config");

  const auto session1 = bucket->unit_test_api().find_session_by_index(1);
  assert_true(session1.has_value(), "secondary session present");
  session1->handle_not_my_vbucket(
    make_nmvb_message(make_bucket_config_json(1, 3, ports, 1, "[[0]]")));
  drain_io(io);
  const auto session1_cfg = session1->config();
  const auto bucket_cfg = get_bucket_config(bucket);
  io_guard.close_now();
  node0.stop();
  node1.stop();

  assert_true(session1_cfg.has_value() && session1_cfg->vbmap.has_value(),
              "the secondary session kept its vbucket map");
  assert_eq(session1_cfg->rev_str(),
            std::string{ "1.2" },
            "the secondary session dropped the config with a different vbucket count");
  assert_true(bucket_cfg != nullptr, "bucket config present");
  assert_eq(bucket_cfg->rev_str(), std::string{ "1.2" }, "the bucket kept revision 1.2");
}

void
reconnecting_ketama_session_bootstraps_without_a_vbucket_map([[maybe_unused]] context& ctx)
{
  kv_node node{};
  node.set_config(make_mapless_config_json(1, node.port(), "ketama"));
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_bucket(io, tls, node.port(), options_with_poll_interval(30s));
  bucket_io_guard io_guard{ bucket, io };
  assert_success(bootstrap_bucket(bucket), "ketama bucket bootstrapped");
  assert_true(wait_for_sessions(bucket, 1), "ketama session ready");
  const auto initial_session_id = bucket->unit_test_api().find_session_by_index(0)->id();

  node.set_config(make_mapless_config_json(2, node.port(), "ketama"));
  node.drop_connections();
  const bool applied = wait_until(
    [&bucket, &initial_session_id]() {
      const auto cfg = get_bucket_config(bucket);
      const auto session = bucket->unit_test_api().find_session_by_index(0);
      return cfg != nullptr && cfg->rev.value_or(0) == 2 && session.has_value() &&
             session->id() != initial_session_id && session->is_bootstrapped() &&
             !session->is_stopped();
    },
    scaled_budget(2s));
  io_guard.close_now();
  node.stop();

  assert_true(applied, "reconnecting ketama session bootstrapped without a vbucket map");
}

void
on_demand_session_without_a_vbucket_map_does_not_hide_the_valid_one([[maybe_unused]] context& ctx)
{
  kv_node node0{};
  kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_config(make_bucket_config_json(1, 1, ports, 0, "[[0],[0]]"));
  node1.set_config(make_bucket_config_json(1, 2, ports, 1, "null"));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const captured_log log;
  auto options = options_with_poll_interval(0ms);
  options.enable_lazy_connections = true;
  auto bucket = make_bucket(io, tls, node0.port(), options);
  bucket_io_guard io_guard{ bucket, io };
  assert_success(bootstrap_bucket(bucket), "bucket bootstrapped");
  assert_true(bucket->connect_session(1), "the second session was opened");
  const bool rejected = wait_until(
    [&log]() {
      return log.count(couchbase::logger::log_level::warn, "has no non-empty partition map") >= 1;
    },
    scaled_budget(2s));

  node1.set_config(make_bucket_config_json(1, 2, ports, 1, "[[0],[1]]"));
  const bool applied = wait_until(
    [&bucket]() {
      const auto cfg = get_bucket_config(bucket);
      return cfg != nullptr && cfg->rev.value_or(0) == 2;
    },
    scaled_budget(2s));

  assert_true(rejected, "the bucket rejected the mapless config of the on-demand session");
  assert_true(applied, "the bucket applied the valid config of the same revision");
}

// The bucket logs the rejection before it stops the session. An operation sent at that moment must
// wait for the next session. On the rejected one, its collection lookup would be canceled.
void
operation_sent_while_a_mapless_session_is_rejected_completes([[maybe_unused]] context& ctx)
{
  kv_node node{};
  node.enable_collections();
  node.set_config(make_bucket_config_json(1, 1, { node.port() }, 0, "[[0]]"));
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  captured_log log;
  auto options = options_with_poll_interval(0ms);
  options.key_value_timeout = scaled_budget(2500ms);
  auto bucket = make_bucket(io, tls, node.port(), options);
  std::promise<std::error_code> get_result;
  std::atomic_bool sent{ false };
  bucket_io_guard io_guard{ bucket, io };
  assert_success(bootstrap_bucket(bucket), "bucket bootstrapped");

  log.observe([&](std::string_view line) {
    if (line.find("has no non-empty partition map") == std::string_view::npos ||
        sent.exchange(true)) {
      return;
    }
    node.set_config(make_bucket_config_json(1, 2, { node.port() }, 0, "[[0]]"));
    bucket->execute(couchbase::core::operations::get_request{ couchbase::core::document_id{
                      "default", "scope", "collection", "key" } },
                    [&get_result](const couchbase::core::operations::get_response& resp) {
                      get_result.set_value(resp.ctx.ec());
                    });
  });
  node.set_config(make_mapless_config_json(2, node.port(), "vbucket"));
  node.drop_connections();

  auto result = get_result.get_future();
  assert_true(result.wait_for(scaled_budget(4s)) == std::future_status::ready,
              "the operation completed");
  assert_eq(result.get(),
            std::error_code{ couchbase::errc::key_value::document_not_found },
            "the node answered the operation");
}

void
ketama_session_keeps_config_when_mapless_unknown_config_arrives([[maybe_unused]] context& ctx)
{
  kv_node node{};
  node.set_config(make_mapless_config_json(1, node.port(), "ketama"));
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const captured_log log;
  auto bucket = make_bucket(io, tls, node.port(), options_with_poll_interval(30s));
  bucket_io_guard io_guard{ bucket, io };
  assert_success(bootstrap_bucket(bucket), "ketama bucket bootstrapped");
  assert_true(wait_for_sessions(bucket, 1), "ketama session ready");
  drain_io(io);

  const auto session = bucket->unit_test_api().find_session_by_index(0);
  assert_true(session.has_value(), "session present");
  const auto unknown_locator_json = fmt::format(
    R"({{"revEpoch":1,"rev":2,"name":"default","nodesExt":[{{"services":{{"kv":{},"mgmt":8091}},"hostname":"127.0.0.1","thisNode":true}}]}})",
    node.port());
  session->handle_not_my_vbucket(make_nmvb_message(unknown_locator_json));
  drain_io(io);
  session->handle_not_my_vbucket(
    make_nmvb_message(make_mapless_config_json(2, node.port(), "ketama")));
  drain_io(io);

  const auto session_cfg = session->config();
  const auto bucket_cfg = get_bucket_config(bucket);
  io_guard.close_now();
  node.stop();

  assert_eq(log.count(couchbase::logger::log_level::warn, "has no non-empty partition map"),
            std::size_t{ 1 },
            "the bucket rejected the mapless config with unknown locator");
  assert_true(session_cfg.has_value(), "session config present");
  assert_eq(session_cfg->rev_str(), std::string{ "1.2" }, "the session applied the ketama config");
  assert_true(session_cfg->node_locator == configuration::node_locator_type::ketama,
              "the session kept the ketama locator");
  assert_true(bucket_cfg != nullptr, "bucket config present");
  assert_eq(bucket_cfg->rev_str(), std::string{ "1.2" }, "the bucket applied the ketama config");
}

void
mapless_revision_watermark_resets_when_session_advances([[maybe_unused]] context& ctx)
{
  const captured_log log;
  const auto [session_rev, bucket_rev] = revisions_after([](std::uint16_t port) {
    return std::vector<std::string>{
      make_mapless_config_json(3, port, "vbucket"),
      make_bucket_config_json(1, 2, { port }, 0, "[[0],[0]]"),
      make_mapless_config_json(3, port, "vbucket"),
    };
  });
  assert_eq(session_rev, std::string{ "1.2" }, "the session advanced to the valid config");
  assert_eq(bucket_rev, std::string{ "1.2" }, "the bucket applied the valid config");
  assert_eq(log.count(couchbase::logger::log_level::warn, "has no non-empty partition map"),
            std::size_t{ 2 },
            "the second mapless 1.3 was delivered after config_ advanced");
}

void
pushed_mapless_config_is_delivered_once_and_does_not_hide_the_valid_one(
  [[maybe_unused]] context& ctx)
{
  kv_node node{};
  node.set_config(make_bucket_config_json(1, 1, { node.port() }, 0, "[[0],[0]]"));
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const captured_log log;
  auto bucket = make_bucket(io, tls, node.port(), options_with_poll_interval(30s));
  bucket_io_guard io_guard{ bucket, io };
  assert_success(bootstrap_bucket(bucket), "bucket bootstrapped");
  assert_true(wait_for_sessions(bucket, 1), "session ready");
  drain_io(io);

  const auto mapless_push =
    build_cluster_map_push(1, 2, "default", make_mapless_config_json(2, node.port(), "vbucket"));
  node.send_raw_to_latest(mapless_push);
  node.send_raw_to_latest(mapless_push);
  const bool rejected = wait_until(
    [&log]() {
      return log.count(couchbase::logger::log_level::warn, "has no non-empty partition map") >= 1;
    },
    scaled_budget(2s));

  node.send_raw_to_latest(build_cluster_map_push(
    1, 2, "default", make_bucket_config_json(1, 2, { node.port() }, 0, "[[0],[-1]]")));
  const bool applied = wait_until(
    [&bucket]() {
      const auto cfg = get_bucket_config(bucket);
      return cfg != nullptr && cfg->rev.value_or(0) == 2;
    },
    scaled_budget(2s));
  const auto session = bucket->unit_test_api().find_session_by_index(0);
  const auto session_cfg = session.has_value() ? session->config() : std::nullopt;
  io_guard.close_now();
  node.stop();

  assert_true(rejected, "the bucket rejected the pushed mapless config");
  assert_true(applied, "the bucket applied the pushed valid config of the same revision");
  assert_eq(log.count(couchbase::logger::log_level::warn, "has no non-empty partition map"),
            std::size_t{ 1 },
            "the repeated pushed mapless config was delivered once");
  assert_true(session_cfg.has_value() && session_cfg->vbmap.has_value(),
              "the session holds the valid vbucket map");
  assert_eq(session_cfg->rev_str(), std::string{ "1.2" }, "the session is at revision 1.2");
}

void
polled_config_without_a_vbucket_map_is_logged_in_full([[maybe_unused]] context& ctx)
{
  kv_node node{};
  node.set_config(make_bucket_config_json(1, 10, { node.port() }, 0, "[[0]]"));
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const captured_log log;
  auto options = options_with_poll_interval(50ms);
  options.config_poll_floor = 50ms;
  auto bucket = make_bucket(io, tls, node.port(), options);
  bucket_io_guard io_guard{ bucket, io };
  const auto ec = bootstrap_bucket(bucket);
  const auto json = make_bucket_config_json(1, 11, { node.port() }, 0, "null");
  node.set_config(json);
  const bool polled_twice = wait_until(
    [&log]() {
      return log.count(couchbase::logger::log_level::debug, "config poll failed") >= 2;
    },
    scaled_budget(2s));
  bucket->update_config(couchbase::core::protocol::parse_config(json, "127.0.0.1", node.port()));
  io_guard.close_now();
  node.stop();

  assert_success(ec, "bucket bootstrapped");
  assert_true(polled_twice, "the config is polled again after it was dropped");
  assert_eq(log.count(couchbase::logger::log_level::info, json),
            std::size_t{ 1 },
            "the dropped config is logged in full once");
  assert_eq(log.count(couchbase::logger::log_level::info, "Dropping config"),
            std::size_t{ 1 },
            "the bucket does not log a revision that its session logged");
}

auto
make_standalone_session(asio::io_context& io,
                        const kv_node& node,
                        bool dump_configuration = false,
                        const std::string& network = "auto",
                        std::optional<std::string> bucket_name = "default")
  -> couchbase::core::io::mcbp_session
{
  couchbase::core::cluster_options options{};
  options.network = network;
  options.enable_tls = false;
  options.dump_configuration = dump_configuration;
  return {
    "client-id", "node-uuid",
    io,          couchbase::core::origin{ make_credentials(), "127.0.0.1", node.port(), options },
    nullptr,     std::move(bucket_name)
  };
}

auto
bootstrap_session(couchbase::core::io::mcbp_session& session) -> std::error_code
{
  std::promise<std::error_code> done;
  session.bootstrap([&done](std::error_code ec, const configuration&) {
    done.set_value(ec);
  });
  return done.get_future().get();
}

// The config of a session without a bucket never has a vbucket map.
void
session_without_a_bucket_accepts_a_newer_config([[maybe_unused]] context& ctx)
{
  const auto cluster_config = [](std::int64_t rev, std::uint16_t port) {
    return fmt::format(
      R"({{"revEpoch":1,"rev":{},"nodesExt":[{{"services":{{"kv":{},"mgmt":8091}},"hostname":"127.0.0.1","thisNode":true}}]}})",
      rev,
      port);
  };
  kv_node node{};
  node.set_config(cluster_config(1, node.port()));
  node.start();
  asio::io_context io{};
  couchbase::core::io::mcbp_session session{
    "client-id",
    "node-uuid",
    io,
    couchbase::core::origin{
      make_credentials(), "127.0.0.1", node.port(), options_with_poll_interval(30s) },
    nullptr,
  };
  auto work = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });

  const auto ec = bootstrap_session(session);
  session.handle_not_my_vbucket(make_nmvb_message(cluster_config(2, node.port())));
  const auto config = session.config();
  session.stop(couchbase::retry_reason::do_not_retry);
  work.reset();
  io_thread.join();
  node.stop();

  assert_success(ec, "session bootstrapped");
  assert_true(config.has_value(), "the session has a config");
  assert_eq(config->rev_str(), std::string{ "1.2" }, "the session applied the newer config");
}

void
mapless_config_before_listener_attach_does_not_suppress_later_delivery(
  [[maybe_unused]] context& ctx)
{
  class recording_listener : public couchbase::core::config_listener
  {
  public:
    void update_config(configuration config) override
    {
      if (config.rev.value_or(0) == 2 && !config.vbmap.has_value()) {
        mapless_deliveries.fetch_add(1, std::memory_order_acq_rel);
      }
    }

    std::atomic<std::size_t> mapless_deliveries{ 0 };
  };

  kv_node node{};
  node.set_config(make_bucket_config_json(1, 1, { node.port() }, 0, "[[0]]"));
  node.start();
  asio::io_context io{};
  auto session = make_standalone_session(io, node);
  auto work = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });

  const auto ec = bootstrap_session(session);
  const auto mapless = make_mapless_config_json(2, node.port(), "vbucket");
  session.handle_not_my_vbucket(make_nmvb_message(mapless));

  auto listener = std::make_shared<recording_listener>();
  session.on_configuration_update(listener);
  session.handle_not_my_vbucket(make_nmvb_message(mapless));
  session.handle_not_my_vbucket(make_nmvb_message(mapless));
  const bool delivered = wait_until(
    [&listener]() {
      return listener->mapless_deliveries.load(std::memory_order_acquire) >= 1;
    },
    scaled_budget(2s));
  drain_io(io);
  const auto count = listener->mapless_deliveries.load(std::memory_order_acquire);

  session.stop(couchbase::retry_reason::do_not_retry);
  work.reset();
  io_thread.join();
  node.stop();

  assert_success(ec, "session bootstrapped");
  assert_true(delivered, "the mapless config was delivered after listener attach");
  assert_eq(count, std::size_t{ 1 }, "the repeated mapless config was delivered once");
}

void
pushed_config_that_does_not_name_the_bucket_is_logged_in_full([[maybe_unused]] context& ctx)
{
  kv_node node{};
  node.set_config(make_bucket_config_json(1, 10, { node.port() }, 0, "[[0]]"));
  node.start();
  asio::io_context io{};
  auto session = make_standalone_session(io, node);
  auto work = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });
  const captured_log log;

  const auto ec = bootstrap_session(session);
  auto json = make_bucket_config_json(1, 11, { node.port() }, 0, "[[0]]");
  const std::string_view name{ R"("name":"default",)" };
  json.erase(json.find(name), name.size());
  node.send_raw_to_latest(build_cluster_map_push(1, 11, "default", json));
  const bool ignored = wait_until(
    [&log]() {
      return log.count(couchbase::logger::log_level::debug, "does not name the bucket") == 1;
    },
    scaled_budget(2s));
  session.stop(couchbase::retry_reason::do_not_retry);
  work.reset();
  io_thread.join();
  node.stop();

  assert_success(ec, "session bootstrapped");
  assert_true(ignored, "the session ignores the config");
  assert_eq(log.count(couchbase::logger::log_level::info,
                      "Dropping config for bucket [default] (revision 1.10 -> 1.11)"),
            std::size_t{ 1 },
            "the dropped config is logged once");
  assert_eq(log.count(couchbase::logger::log_level::info, json),
            std::size_t{ 1 },
            "the dropped config is logged in full");
}

struct failing_bootstrap {
  std::string json{};
  std::string reason{};
  std::string line{ "Dropping config for bucket [default] at revision 1.10 from" };
  std::string network{ "auto" };
  std::optional<std::string> bucket_name{ "default" };
};

// Repeated bootstrap attempts with the same unusable config log its JSON once, before the
// disconnect reason.
void
assert_logged_once_when_bootstrap_fails(kv_node& node, const failing_bootstrap& failing)
{
  node.set_config(failing.json);
  node.start();
  asio::io_context io{};
  const captured_log log;
  auto session = make_standalone_session(io, node, false, failing.network, failing.bucket_name);
  auto work = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });

  session.bootstrap([](std::error_code, const configuration&) {
  });
  const bool repeated = wait_until(
    [&log, &failing]() {
      return log.positions(failing.reason).size() >= 3;
    },
    scaled_budget(2s));
  session.stop(couchbase::retry_reason::do_not_retry);
  work.reset();
  io_thread.join();
  node.stop();

  assert_true(repeated, "the session repeats the bootstrap");
  assert_eq(log.count(couchbase::logger::log_level::info, failing.line),
            std::size_t{ 1 },
            "the config is logged once");
  assert_eq(log.count(couchbase::logger::log_level::info, failing.json),
            std::size_t{ 1 },
            "the config is logged in full");
  assert_true(log.positions(failing.json).front() < log.positions(failing.reason).front(),
              "the config is logged before the session disconnects");
}

void
bootstrap_config_with_an_empty_vbucket_map_is_logged_in_full([[maybe_unused]] context& ctx)
{
  kv_node node{};
  assert_logged_once_when_bootstrap_fails(
    node,
    { make_bucket_config_json(1, 10, { node.port() }, 0, "[]"),
      "the server sent an empty vbucket map" });
}

void
bootstrap_config_without_a_usable_address_is_logged_in_full([[maybe_unused]] context& ctx)
{
  kv_node node{};
  assert_logged_once_when_bootstrap_fails(
    node,
    { make_bucket_config_json(1, 10, { node.port() }, 0, "[[0]]"),
      R"(rev=1.10 has no usable address on network "external")",
      "Dropping config for bucket [default] at revision 1.10 from",
      "external" });
}

void
bootstrap_config_without_a_bucket_is_logged_in_full([[maybe_unused]] context& ctx)
{
  kv_node node{};
  assert_logged_once_when_bootstrap_fails(
    node,
    { fmt::format(
        R"({{"rev":10,"revEpoch":1,"nodesExt":[{{"services":{{"kv":{},"mgmt":8091}},"thisNode":true,"hostname":"127.0.0.1"}}]}})",
        node.port()),
      R"(rev=1.10 has no usable address on network "external")",
      "Dropping cluster-level config at revision 1.10 from",
      "external",
      std::nullopt });
}

// No listener receives a config that is pushed during the bootstrap, so the config that makes the
// bootstrap fail is logged even if it is not newer.
void
config_pushed_during_bootstrap_does_not_hide_the_failing_one([[maybe_unused]] context& ctx)
{
  for (const std::int64_t rev : { 9, 10 }) {
    kv_node node{};
    node.set_push_before_config(build_cluster_map_push(
      1, 10, "default", make_bucket_config_json(1, 10, { node.port() }, 0, "[[0]]")));
    assert_logged_once_when_bootstrap_fails(
      node,
      { make_bucket_config_json(1, rev, { node.port() }, 0, "[]"),
        "the server sent an empty vbucket map",
        fmt::format("Dropping config for bucket [default] at revision 1.{} from", rev) });
  }
}

// Bootstraps a bucket from a node that pushes this revision without a vbucket map before it answers
// GET_CLUSTER_CONFIG. The reply has revision 1.2.
void
assert_bootstraps_after_mapless_push(kv_node& node, std::int64_t pushed_rev, std::string reply)
{
  node.set_push_before_config(build_cluster_map_push(
    1, pushed_rev, "default", make_mapless_config_json(pushed_rev, node.port(), "vbucket")));
  node.set_config(std::move(reply));
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_bucket(io, tls, node.port(), options_with_poll_interval(30s));
  bucket_io_guard io_guard{ bucket, io };
  const auto ec = bootstrap_bucket(bucket);
  assert_success(ec, "the bucket opens");
  const auto config = get_bucket_config(bucket);
  io_guard.close_now();
  node.stop();

  assert_true(config != nullptr, "the bucket has a config");
  assert_eq(config->rev_str(), std::string{ "1.2" }, "the bucket uses the valid reply");
}

void
first_bootstrap_applies_the_valid_reply_after_an_older_mapless_push([[maybe_unused]] context& ctx)
{
  kv_node node{};
  assert_bootstraps_after_mapless_push(
    node, 1, make_bucket_config_json(1, 2, { node.port() }, 0, "[[0]]"));
}

void
first_bootstrap_applies_the_valid_reply_after_a_mapless_push_of_the_same_revision(
  [[maybe_unused]] context& ctx)
{
  kv_node node{};
  assert_bootstraps_after_mapless_push(
    node, 2, make_bucket_config_json(1, 2, { node.port() }, 0, "[[0]]"));
}

void
first_bootstrap_applies_the_valid_reply_after_a_newer_mapless_push([[maybe_unused]] context& ctx)
{
  kv_node node{};
  assert_bootstraps_after_mapless_push(
    node, 3, make_bucket_config_json(1, 2, { node.port() }, 0, "[[0]]"));
}

void
first_bootstrap_applies_a_ketama_reply_after_a_mapless_push_of_the_same_revision(
  [[maybe_unused]] context& ctx)
{
  kv_node node{};
  assert_bootstraps_after_mapless_push(node, 2, make_mapless_config_json(2, node.port(), "ketama"));
}

void
first_bootstrap_fails_when_neither_push_nor_reply_has_a_vbucket_map([[maybe_unused]] context& ctx)
{
  kv_node node{};
  const auto json = make_bucket_config_json(1, 2, { node.port() }, 0, "null");
  node.set_push_before_config(build_cluster_map_push(1, 2, "default", json));
  assert_dropped_at_bootstrap(node, json);
}

void
rebootstrap_applies_the_valid_reply_after_a_mapless_push([[maybe_unused]] context& ctx)
{
  kv_node node{};
  node.set_config(make_bucket_config_json(1, 1, { node.port() }, 0, "[[0]]"));
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_bucket(io, tls, node.port(), options_with_poll_interval(30s));
  bucket_io_guard io_guard{ bucket, io };
  assert_success(bootstrap_bucket(bucket), "bucket bootstrapped");

  node.set_push_before_config(
    build_cluster_map_push(1, 2, "default", make_mapless_config_json(2, node.port(), "vbucket")));
  node.set_config(make_bucket_config_json(1, 2, { node.port() }, 0, "[[0]]"));
  bucket->rebootstrap({ { "127.0.0.1", std::to_string(node.port()) } });
  const bool applied = wait_until(
    [&bucket]() {
      return get_bucket_config(bucket)->rev_str() == "1.2";
    },
    scaled_budget(2s));
  io_guard.close_now();
  node.stop();

  assert_true(applied, "the bucket applied the valid reply");
}

void
successful_bootstrap_does_not_log_a_dropped_config([[maybe_unused]] context& ctx)
{
  kv_node node{};
  const auto json = make_bucket_config_json(1, 10, { node.port() }, 0, "[[0]]");
  node.set_config(json);
  node.start();
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const captured_log log;
  auto bucket = make_bucket(io, tls, node.port(), options_with_poll_interval(30s));
  bucket_io_guard io_guard{ bucket, io };
  const auto ec = bootstrap_bucket(bucket);
  io_guard.close_now();
  node.stop();

  assert_success(ec, "bucket bootstrapped");
  assert_eq(log.count(couchbase::logger::log_level::info, json),
            std::size_t{ 1 },
            "the config is logged in full once");
  assert_eq(log.count(couchbase::logger::log_level::info, "Saw config for bucket [default]"),
            std::size_t{ 1 },
            "the config is logged as accepted");
  assert_eq(log.count(couchbase::logger::log_level::info, "Dropping"),
            std::size_t{ 0 },
            "no config is logged as dropped");
}

// The callback stops the session between the arrival of a polled config and the check that drops
// it.
void
stopped_session_does_not_log_a_dropped_config([[maybe_unused]] context& ctx)
{
  kv_node node{};
  node.set_config(make_bucket_config_json(1, 10, { node.port() }, 0, "[[0]]"));
  node.start();
  asio::io_context io{};
  auto session = make_standalone_session(io, node, true);
  auto work = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });
  std::atomic<std::size_t> dropped{ 0 };
  couchbase::logger::register_log_callback(
    [&session, &dropped](
      std::string_view msg, couchbase::logger::log_level /* level */, auto /* location */) {
      if (msg.find("configuration from get_cluster_config response") != std::string_view::npos) {
        session.stop(couchbase::retry_reason::do_not_retry);
      } else if (msg.find("Dropping config") != std::string_view::npos) {
        ++dropped;
      }
    });
  couchbase::logger::set_level(couchbase::logger::log_level::trace);

  const auto ec = bootstrap_session(session);
  node.send_raw_to_latest(build_mcbp_response(
    0xb5, 0x0000, 0, {}, make_bucket_config_json(1, 11, { node.port() }, 0, "[]"), 0x01));
  const bool stopped = wait_until(
    [&session]() {
      return session.is_stopped();
    },
    scaled_budget(2s));
  session.stop(couchbase::retry_reason::do_not_retry);
  work.reset();
  io_thread.join();
  couchbase::logger::unregister_log_callback();
  couchbase::logger::set_level(couchbase::logger::log_level::info);
  node.stop();

  assert_success(ec, "session bootstrapped");
  assert_true(stopped, "the callback stopped the session");
  assert_eq(dropped.load(), std::size_t{ 0 }, "a stopped session logs nothing");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(second_session_skips_pushed_and_nmvb_config_already_applied), {}, timeout::network },
      { CASE(mapless_vbucket_config_does_not_suppress_valid_map_on_sibling_session),
        {},
        timeout::network },
      { CASE(stopped_accepting_session_does_not_suppress_surviving_session_recovery),
        {},
        timeout::network },
      { CASE(pre_force_session_cannot_poison_applied_revision_after_forced_reset),
        {},
        timeout::network },
      { CASE(non_forced_bootstrap_revision_prevents_redundant_push_parse), {}, timeout::network },
      { CASE(null_shared_applied_revision_falls_back_to_private_instance), {}, timeout::network },
      { CASE(bootstrap_config_without_a_vbucket_map_is_logged_in_full), {}, timeout::network },
      { CASE(bootstrap_config_without_this_node_is_logged_in_full), {}, timeout::network },
      { CASE(rebootstrap_config_without_a_vbucket_map_is_logged_in_full), {}, timeout::network },
      { CASE(rebootstrap_config_with_an_older_revision_is_logged_in_full), {}, timeout::network },
      { CASE(dropped_config_is_compared_with_the_config_of_the_bucket), {}, timeout::network },
      { CASE(config_without_a_vbucket_map_does_not_hide_the_valid_one), {}, timeout::network },
      { CASE(config_without_a_vbucket_map_keeps_the_number_of_vbuckets), {}, timeout::network },
      { CASE(config_without_a_vbucket_map_is_delivered_once), {}, timeout::network },
      { CASE(config_without_a_vbucket_map_makes_the_bucket_poll), {}, timeout::network },
      { CASE(ketama_config_replaces_a_config_with_a_vbucket_map), {}, timeout::network },
      { CASE(reconnecting_session_without_a_vbucket_map_does_not_hide_the_valid_one),
        {},
        timeout::network },
      { CASE(secondary_session_without_a_vbucket_map_does_not_hide_the_valid_one),
        {},
        timeout::network },
      { CASE(reconnecting_ketama_session_bootstraps_without_a_vbucket_map), {}, timeout::network },
      { CASE(on_demand_session_without_a_vbucket_map_does_not_hide_the_valid_one),
        {},
        timeout::network },
      { CASE(operation_sent_while_a_mapless_session_is_rejected_completes), {}, timeout::network },
      { CASE(ketama_session_keeps_config_when_mapless_unknown_config_arrives),
        {},
        timeout::network },
      { CASE(mapless_revision_watermark_resets_when_session_advances), {}, timeout::network },
      { CASE(pushed_mapless_config_is_delivered_once_and_does_not_hide_the_valid_one),
        {},
        timeout::network },
      { CASE(polled_config_without_a_vbucket_map_is_logged_in_full), {}, timeout::network },
      { CASE(session_without_a_bucket_accepts_a_newer_config), {}, timeout::network },
      { CASE(mapless_config_before_listener_attach_does_not_suppress_later_delivery),
        {},
        timeout::network },
      { CASE(pushed_config_that_does_not_name_the_bucket_is_logged_in_full), {}, timeout::network },
      { CASE(bootstrap_config_with_an_empty_vbucket_map_is_logged_in_full), {}, timeout::network },
      { CASE(bootstrap_config_without_a_usable_address_is_logged_in_full), {}, timeout::network },
      { CASE(bootstrap_config_without_a_bucket_is_logged_in_full), {}, timeout::network },
      { CASE(config_pushed_during_bootstrap_does_not_hide_the_failing_one), {}, timeout::network },
      { CASE(first_bootstrap_applies_the_valid_reply_after_an_older_mapless_push),
        {},
        timeout::network },
      { CASE(first_bootstrap_applies_the_valid_reply_after_a_mapless_push_of_the_same_revision),
        {},
        timeout::network },
      { CASE(first_bootstrap_applies_the_valid_reply_after_a_newer_mapless_push),
        {},
        timeout::network },
      { CASE(first_bootstrap_applies_a_ketama_reply_after_a_mapless_push_of_the_same_revision),
        {},
        timeout::network },
      { CASE(first_bootstrap_fails_when_neither_push_nor_reply_has_a_vbucket_map),
        {},
        timeout::network },
      { CASE(rebootstrap_applies_the_valid_reply_after_a_mapless_push), {}, timeout::network },
      { CASE(successful_bootstrap_does_not_log_a_dropped_config), {}, timeout::network },
      { CASE(stopped_session_does_not_log_a_dropped_config), {}, timeout::network },
    },
  };
}
} // namespace couchbase::test
