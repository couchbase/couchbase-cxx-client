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
#include "core/config_listener.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/mcbp/queue_request.hxx"
#include "core/mcbp/queue_response.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
#include "core/protocol/cmd_get_cluster_config.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"

#include <couchbase/best_effort_retry_strategy.hxx>
#include <couchbase/error_codes.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/write.hpp>
#include <spdlog/fmt/fmt.h>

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

class callback_config_listener : public couchbase::core::config_listener
{
public:
  explicit callback_config_listener(std::function<void(const configuration&)> cb)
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
            couchbase::core::cluster_options options = {})
  -> std::shared_ptr<couchbase::core::bucket>
{
  options.enable_tls = false;
  if (options.config_poll_interval == couchbase::core::cluster_options{}.config_poll_interval) {
    options.config_poll_interval = 30s;
  }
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
                        std::string_view vbmap_json = "[[0],[1]]") -> std::string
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

class rollback_kv_node
{
public:
  rollback_kv_node()
    : acceptor_{ io_, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 } }
    , port_{ acceptor_.local_endpoint().port() }
  {
  }

  ~rollback_kv_node()
  {
    stop();
  }

  rollback_kv_node(const rollback_kv_node&) = delete;
  rollback_kv_node(rollback_kv_node&&) = delete;
  auto operator=(const rollback_kv_node&) -> rollback_kv_node& = delete;
  auto operator=(rollback_kv_node&&) -> rollback_kv_node& = delete;

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  [[nodiscard]] auto held_bootstrap_count() const -> std::size_t
  {
    return held_bootstrap_count_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto connection_count() const -> std::size_t
  {
    const std::scoped_lock lock(mutex_);
    return sockets_.size();
  }

  [[nodiscard]] auto poll_count() const -> std::size_t
  {
    return poll_count_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto last_get_conn_index() const -> std::optional<std::size_t>
  {
    const std::scoped_lock lock(mutex_);
    return last_get_conn_index_;
  }

  void set_config(std::string json)
  {
    const std::scoped_lock lock(mutex_);
    config_json_ = std::move(json);
  }

  void set_poll_config(std::string json)
  {
    const std::scoped_lock lock(mutex_);
    poll_config_json_ = std::move(json);
  }

  void set_hold_bootstrap_config(bool hold)
  {
    hold_bootstrap_config_.store(hold, std::memory_order_release);
  }

  void set_poll_error_status(std::uint16_t status)
  {
    poll_error_status_.store(status, std::memory_order_release);
  }

  void set_hold_poll_config(bool hold)
  {
    hold_poll_config_.store(hold, std::memory_order_release);
  }

  void release_held_bootstrap_replies()
  {
    release_held_replies(held_bootstrap_replies_);
  }

  void release_held_poll_replies()
  {
    release_held_replies(held_poll_replies_);
  }

  void close_active_connections()
  {
    std::promise<void> done;
    auto f = done.get_future();
    asio::post(io_, [this, p = std::move(done)]() mutable {
      std::vector<std::shared_ptr<asio::ip::tcp::socket>> snapshot{};
      {
        const std::scoped_lock lock(mutex_);
        snapshot = sockets_;
      }
      for (const auto& s : snapshot) {
        if (s != nullptr && s->is_open()) {
          std::error_code ec;
          s->shutdown(asio::ip::tcp::socket::shutdown_both, ec);
          s->close(ec);
        }
      }
      p.set_value();
    });
    f.get();
  }

  void send_raw_to_latest(std::vector<std::uint8_t> bytes)
  {
    send_raw(std::nullopt, std::move(bytes));
  }

  void send_raw_to_connection(std::size_t index, std::vector<std::uint8_t> bytes)
  {
    send_raw(index, std::move(bytes));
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
      std::vector<std::shared_ptr<asio::ip::tcp::socket>> snapshot{};
      {
        const std::scoped_lock lock(mutex_);
        held_bootstrap_replies_.clear();
        held_poll_replies_.clear();
        snapshot.swap(sockets_);
      }
      for (const auto& s : snapshot) {
        if (s != nullptr) {
          s->close(ec);
        }
      }
      io_.stop();
    });
    if (io_thread_.joinable()) {
      io_thread_.join();
    }
  }

private:
  struct conn_state {
    std::shared_ptr<asio::ip::tcp::socket> sock;
    std::size_t index{ 0 };
    bool bootstrap_config_sent{ false };
  };

  struct held_reply {
    std::shared_ptr<conn_state> state;
    std::uint8_t opcode{ 0 };
    std::uint32_t opaque{ 0 };
    std::string json{};
  };

  void release_held_replies(std::vector<held_reply>& source)
  {
    std::promise<void> done;
    auto f = done.get_future();
    asio::post(io_, [this, &source, p = std::move(done)]() mutable {
      std::vector<held_reply> pending{};
      {
        const std::scoped_lock lock(mutex_);
        pending.swap(source);
      }
      for (auto& reply : pending) {
        if (!stopping_.load(std::memory_order_acquire) && reply.state->sock->is_open()) {
          std::error_code ec;
          asio::write(*reply.state->sock,
                      asio::buffer(build_mcbp_response(
                        reply.opcode, 0x0000, reply.opaque, {}, reply.json, 0x01)),
                      ec);
          if (!ec) {
            read_header(reply.state);
          }
        }
      }
      p.set_value();
    });
    f.get();
  }

  void send_raw(std::optional<std::size_t> index, std::vector<std::uint8_t> bytes)
  {
    std::promise<void> done;
    auto f = done.get_future();
    asio::post(io_, [this, index, bytes = std::move(bytes), p = std::move(done)]() mutable {
      std::shared_ptr<asio::ip::tcp::socket> target{};
      {
        const std::scoped_lock lock(mutex_);
        if (index.has_value()) {
          if (*index < sockets_.size()) {
            target = sockets_[*index];
          }
        } else if (!sockets_.empty()) {
          target = sockets_.back();
        }
      }
      if (target != nullptr && target->is_open()) {
        std::error_code ec;
        asio::write(*target, asio::buffer(bytes), ec);
      }
      p.set_value();
    });
    f.get();
  }

  void do_accept()
  {
    auto sock = std::make_shared<asio::ip::tcp::socket>(io_);
    acceptor_.async_accept(*sock, [this, sock](std::error_code ec) {
      if (ec || stopping_.load(std::memory_order_acquire)) {
        return;
      }
      std::size_t conn_idx{ 0 };
      {
        const std::scoped_lock lock(mutex_);
        conn_idx = sockets_.size();
        sockets_.push_back(sock);
      }
      auto state = std::make_shared<conn_state>();
      state->sock = sock;
      state->index = conn_idx;
      read_header(std::move(state));
      do_accept();
    });
  }

  void read_header(std::shared_ptr<conn_state> state)
  {
    auto hdr = std::make_shared<std::array<std::uint8_t, 24>>();
    asio::async_read(
      *state->sock, asio::buffer(*hdr), [this, state, hdr](std::error_code ec, std::size_t) {
        if (ec || stopping_.load(std::memory_order_acquire)) {
          return;
        }
        const std::uint8_t opcode = (*hdr)[1];
        const std::uint16_t key_len = static_cast<std::uint16_t>(
          (static_cast<std::uint16_t>((*hdr)[2]) << 8U) | static_cast<std::uint16_t>((*hdr)[3]));
        const std::uint32_t body_len = (static_cast<std::uint32_t>((*hdr)[8]) << 24U) |
                                       (static_cast<std::uint32_t>((*hdr)[9]) << 16U) |
                                       (static_cast<std::uint32_t>((*hdr)[10]) << 8U) | (*hdr)[11];
        const std::uint32_t opaque = (static_cast<std::uint32_t>((*hdr)[12]) << 24U) |
                                     (static_cast<std::uint32_t>((*hdr)[13]) << 16U) |
                                     (static_cast<std::uint32_t>((*hdr)[14]) << 8U) | (*hdr)[15];
        auto dispatch =
          [this, state, opcode, opaque, key_len](const std::vector<std::uint8_t>& body) {
            if (handle_packet(state, opcode, opaque, key_len, body) &&
                !stopping_.load(std::memory_order_acquire) && state->sock->is_open()) {
              read_header(state);
            }
          };
        if (body_len > 0) {
          auto body = std::make_shared<std::vector<std::uint8_t>>(body_len);
          asio::async_read(
            *state->sock,
            asio::buffer(*body),
            [this, body, dispatch = std::move(dispatch)](std::error_code bec, std::size_t) mutable {
              if (bec || stopping_.load(std::memory_order_acquire)) {
                return;
              }
              dispatch(*body);
            });
        } else {
          dispatch({});
        }
      });
  }

  auto handle_packet(const std::shared_ptr<conn_state>& state,
                     std::uint8_t opcode,
                     std::uint32_t opaque,
                     std::uint16_t key_len,
                     const std::vector<std::uint8_t>& body) -> bool
  {
    auto send = [&state](const std::vector<std::uint8_t>& pkt) {
      std::error_code ec;
      asio::write(*state->sock, asio::buffer(pkt), ec);
    };
    switch (opcode) {
      case 0x1f: { // HELLO: negotiate requested known-version poll (0x1d) and brief push (0x1f)
        std::string negotiated;
        for (std::size_t i = key_len; i + 1 < body.size(); i += 2) {
          const auto code = static_cast<std::uint16_t>((static_cast<std::uint16_t>(body[i]) << 8U) |
                                                       static_cast<std::uint16_t>(body[i + 1]));
          if (code == 0x001dU || code == 0x001fU) {
            negotiated.push_back(static_cast<char>(body[i]));
            negotiated.push_back(static_cast<char>(body[i + 1]));
          }
        }
        send(build_mcbp_response(opcode, 0x0000, opaque, {}, negotiated));
        return true;
      }
      case 0x20: // SASL_LIST_MECHS
        send(build_mcbp_response(opcode, 0x0000, opaque, {}, "PLAIN"));
        return true;
      case 0x21: // SASL_AUTH
      case 0x89: // SELECT_BUCKET
        send(build_mcbp_response(opcode, 0x0000, opaque));
        return true;
      case 0xfe: // GET_ERROR_MAP
        send(build_mcbp_response(
          opcode, 0x0000, opaque, {}, R"({"version":1,"revision":1,"errors":{}})"));
        return true;
      case 0x00: { // GET
        {
          const std::scoped_lock lock(mutex_);
          last_get_conn_index_ = state->index;
        }
        const std::array<char, 4> flags{ 0, 0, 0, 0 };
        send(build_mcbp_response(opcode,
                                 0x0000,
                                 opaque,
                                 std::string_view{ flags.data(), flags.size() },
                                 R"({"ok":true})"));
        return true;
      }
      case 0xb5: { // GET_CLUSTER_CONFIG
        const bool is_poll = state->bootstrap_config_sent;
        state->bootstrap_config_sent = true;
        if (is_poll) {
          poll_count_.fetch_add(1, std::memory_order_acq_rel);
          const auto err_status = poll_error_status_.load(std::memory_order_acquire);
          if (err_status != 0) {
            send(build_mcbp_response(opcode, err_status, opaque));
            return true;
          }
        }
        std::string cfg;
        {
          const std::scoped_lock lock(mutex_);
          cfg = (is_poll && !poll_config_json_.empty()) ? poll_config_json_ : config_json_;
        }
        if (!is_poll && hold_bootstrap_config_.load(std::memory_order_acquire)) {
          {
            const std::scoped_lock lock(mutex_);
            held_bootstrap_replies_.push_back(held_reply{ state, opcode, opaque, std::move(cfg) });
          }
          held_bootstrap_count_.fetch_add(1, std::memory_order_acq_rel);
          return false;
        }
        if (is_poll && hold_poll_config_.load(std::memory_order_acquire)) {
          {
            const std::scoped_lock lock(mutex_);
            held_poll_replies_.push_back(held_reply{ state, opcode, opaque, std::move(cfg) });
          }
          return false;
        }
        send(build_mcbp_response(opcode, 0x0000, opaque, {}, cfg, 0x01));
        return true;
      }
      default:
        send(build_mcbp_response(opcode, 0x0001, opaque));
        return true;
    }
  }

  asio::io_context io_{};
  asio::ip::tcp::acceptor acceptor_;
  std::uint16_t port_;
  mutable std::mutex mutex_{};
  std::string config_json_{};
  std::string poll_config_json_{};
  std::vector<held_reply> held_bootstrap_replies_{};
  std::vector<held_reply> held_poll_replies_{};
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> sockets_{};
  std::optional<std::size_t> last_get_conn_index_{};
  std::atomic_bool hold_bootstrap_config_{ false };
  std::atomic_bool hold_poll_config_{ false };
  std::atomic<std::uint16_t> poll_error_status_{ 0 };
  std::atomic<std::size_t> held_bootstrap_count_{ 0 };
  std::atomic<std::size_t> poll_count_{ 0 };
  std::atomic_bool stopping_{ false };
  std::thread io_thread_{};
};

class bucket_io_guard
{
public:
  bucket_io_guard(std::shared_ptr<couchbase::core::bucket> bucket,
                  asio::io_context& io,
                  std::size_t thread_count = 1)
    : bucket_(std::move(bucket))
    , work_(asio::make_work_guard(io))
  {
    threads_.reserve(thread_count);
    for (std::size_t i = 0; i < thread_count; ++i) {
      threads_.emplace_back([&io]() {
        io.run();
      });
    }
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
    for (auto& t : threads_) {
      if (t.joinable()) {
        t.join();
      }
    }
    threads_.clear();
  }

private:
  std::shared_ptr<couchbase::core::bucket> bucket_;
  asio::executor_work_guard<asio::io_context::executor_type> work_;
  std::vector<std::thread> threads_{};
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

auto
wait_for_revision(const std::shared_ptr<couchbase::core::bucket>& bucket,
                  std::int64_t epoch,
                  std::int64_t rev,
                  std::chrono::milliseconds budget = 2000ms) -> bool
{
  return wait_until(
    [&]() {
      const auto cfg = get_bucket_config(bucket);
      return cfg != nullptr && cfg->epoch.value_or(0) == epoch && cfg->rev.value_or(0) == rev;
    },
    budget);
}

auto
wait_for_sessions(const std::shared_ptr<couchbase::core::bucket>& bucket, std::size_t count) -> bool
{
  return wait_until(
    [&]() {
      for (std::size_t i = 0; i < count; ++i) {
        auto s = bucket->unit_test_api().find_session_by_index(i);
        if (!s || !s->is_bootstrapped() || s->is_stopped()) {
          return false;
        }
      }
      return true;
    },
    scaled_budget(3s));
}

// Closes the connections of `node` and waits until the bucket has removed the session it holds in
// slot `index`. remove_session() records the loss in reconnect_schedule_ and erases the session
// under one lock. The slot is empty only until the reconnect backoff expires, so the wait compares
// session ids and does not require an empty slot.
auto
drop_session(const std::shared_ptr<couchbase::core::bucket>& bucket,
             rollback_kv_node& node,
             std::size_t index) -> bool
{
  const auto dropped = bucket->unit_test_api().find_session_by_index(index);
  if (!dropped) {
    return false;
  }
  node.close_active_connections();
  return wait_until(
    [&]() {
      const auto current = bucket->unit_test_api().find_session_by_index(index);
      return !current || current->id() != dropped->id();
    },
    scaled_budget(2s));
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
rollback_rebootstrap_replaces_sessions_at_reused_endpoints_and_accepts_subsequent_configs(
  [[maybe_unused]] context& ctx)
{
  rollback_kv_node node0{};
  rollback_kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_config(make_bucket_config_json(2, 50, ports, 0));
  node1.set_config(make_bucket_config_json(2, 50, ports, 1));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_bucket(io, tls, node0.port());
  bucket_io_guard io_guard{ bucket, io };

  assert_success(bootstrap_bucket(bucket), "bucket bootstrapped on pre-rollback cluster (2, 50)");
  assert_true(wait_for_sessions(bucket, 2), "both pre-rollback KV sessions ready");

  const auto old_s0 = bucket->unit_test_api().find_session_by_index(0);
  const auto old_s1 = bucket->unit_test_api().find_session_by_index(1);
  assert_true(old_s0.has_value() && old_s1.has_value(), "pre-rollback sessions exist");
  const auto old_id0 = old_s0->id();
  const auto old_id1 = old_s1->id();

  // Switch reused endpoints to a recreated cluster rolling back to (1, 1).
  node0.set_config(make_bucket_config_json(1, 1, ports, 0));
  node1.set_config(make_bucket_config_json(1, 1, ports, 1));
  bucket->rebootstrap({ { "127.0.0.1", std::to_string(node0.port()) } });

  assert_true(wait_until(
                [&]() {
                  const auto cfg = get_bucket_config(bucket);
                  if (cfg == nullptr || cfg->epoch.value_or(0) != 1 || cfg->rev.value_or(0) != 1) {
                    return false;
                  }
                  const auto s0 = bucket->unit_test_api().find_session_by_index(0);
                  const auto s1 = bucket->unit_test_api().find_session_by_index(1);
                  return s0.has_value() && s1.has_value() && s0->id() != old_id0 &&
                         s1->id() != old_id1 && s0->is_bootstrapped() && !s0->is_stopped() &&
                         s1->is_bootstrapped() && !s1->is_stopped();
                },
                scaled_budget(3s)),
              "rollback installed recovered session and established fresh sibling session");
  assert_true(old_s0->is_stopped() && old_s1->is_stopped(), "pre-rollback sessions stopped");

  // Full push on slot 0, full push on slot 1, and brief push (0x1f -> 0x1d poll) on slot 1 must all
  // apply in the new revision space.
  node0.send_raw_to_latest(
    build_cluster_map_push(1, 2, "default", make_bucket_config_json(1, 2, ports, 0, "[[1],[0]]")));
  assert_true(wait_for_revision(bucket, 1, 2, scaled_budget(2s)),
              "slot 0 session accepted post-rollback config (1, 2)");

  node1.send_raw_to_latest(
    build_cluster_map_push(1, 3, "default", make_bucket_config_json(1, 3, ports, 1, "[[0],[1]]")));
  assert_true(wait_for_revision(bucket, 1, 3, scaled_budget(2s)),
              "slot 1 session accepted post-rollback config (1, 3)");

  node0.set_poll_config(make_bucket_config_json(1, 4, ports, 0, "[[1],[0]]"));
  node1.set_poll_config(make_bucket_config_json(1, 4, ports, 1, "[[1],[0]]"));
  node1.send_raw_to_latest(build_cluster_map_push(1, 4, "default", ""));
  assert_true(wait_for_revision(bucket, 1, 4, scaled_budget(2s)),
              "brief push on post-rollback sibling fetched and applied (1, 4)");

  const auto s0 = bucket->unit_test_api().find_session_by_index(0);
  const auto s1 = bucket->unit_test_api().find_session_by_index(1);
  assert_true(s0.has_value() && s0->config().has_value() && s0->config()->epoch.value_or(0) == 1 &&
                s0->config()->rev.value_or(0) >= 2,
              "slot 0 session cached post-rollback revision space");
  assert_true(s1.has_value() && s1->config().has_value() && s1->config()->epoch.value_or(0) == 1 &&
                s1->config()->rev.value_or(0) >= 3,
              "slot 1 session cached post-rollback revision space");
}

void
rollback_replaces_still_bootstrapping_sibling_and_fences_initial_bootstrap(
  [[maybe_unused]] context& ctx)
{
  // Part 1: still-bootstrapping sibling session is replaced and stopped on backward rollback.
  {
    rollback_kv_node node0{};
    rollback_kv_node node1{};
    const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
    node0.set_config(make_bucket_config_json(2, 50, ports, 0));
    node1.set_config(make_bucket_config_json(2, 50, ports, 1));
    node1.set_hold_bootstrap_config(true);
    node0.start();
    node1.start();

    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    auto bucket = make_bucket(io, tls, node0.port());
    bucket_io_guard io_guard{ bucket, io };

    assert_success(bootstrap_bucket(bucket), "bucket bootstrapped on node0 (2, 50)");
    assert_true(wait_until(
                  [&]() {
                    return node1.held_bootstrap_count() >= 1;
                  },
                  scaled_budget(2s)),
                "pre-rollback sibling on node1 held during bootstrap");

    const auto old_s1 = bucket->unit_test_api().find_session_by_index(1);
    assert_true(old_s1.has_value() && !old_s1->is_bootstrapped(),
                "slot 1 holds still-bootstrapping pre-rollback sibling");
    const auto old_id1 = old_s1->id();

    node0.set_config(make_bucket_config_json(1, 1, ports, 0));
    node1.set_config(make_bucket_config_json(1, 1, ports, 1));
    node1.set_hold_bootstrap_config(false);
    bucket->rebootstrap({ { "127.0.0.1", std::to_string(node0.port()) } });

    assert_true(wait_until(
                  [&]() {
                    const auto cfg = get_bucket_config(bucket);
                    const auto s1 = bucket->unit_test_api().find_session_by_index(1);
                    return cfg != nullptr && cfg->epoch.value_or(0) == 1 &&
                           cfg->rev.value_or(0) == 1 && s1.has_value() && s1->id() != old_id1 &&
                           s1->is_bootstrapped() && !s1->is_stopped();
                  },
                  scaled_budget(3s)),
                "rollback replaced still-bootstrapping sibling with fresh session");
    assert_true(old_s1->is_stopped(), "pre-rollback still-bootstrapping sibling stopped");

    node1.release_held_bootstrap_replies();
    drain_io(io);
    const auto cfg_after = get_bucket_config(bucket);
    assert_eq(cfg_after->epoch.value_or(0), std::int64_t{ 1 }, "epoch remained 1");
    assert_eq(cfg_after->rev.value_or(0), std::int64_t{ 1 }, "rev remained 1");
  }

  // Part 2: forced rollback arriving while initial bucket::bootstrap() is in flight fences the
  // delayed initial bootstrap session so it cannot overwrite the post-rollback config or session.
  {
    rollback_kv_node old_node{};
    rollback_kv_node new_node{};
    old_node.set_config(make_bucket_config_json(2, 50, { old_node.port() }, 0, "[[0]]"));
    old_node.set_hold_bootstrap_config(true);
    new_node.set_config(make_bucket_config_json(1, 1, { new_node.port() }, 0, "[[0]]"));
    old_node.start();
    new_node.start();

    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    auto bucket = make_bucket(io, tls, old_node.port());
    bucket_io_guard io_guard{ bucket, io };

    std::promise<std::error_code> boot_p;
    bucket->bootstrap([&](std::error_code ec, const configuration&) {
      boot_p.set_value(ec);
    });
    assert_true(wait_until(
                  [&]() {
                    return old_node.held_bootstrap_count() >= 1;
                  },
                  scaled_budget(2s)),
                "initial bootstrap held at old_node");

    // Apply pre-rollback (2, 50) then forced rollback (1, 1) on new_node while initial bootstrap
    // is still in flight.
    bucket->update_config(couchbase::core::protocol::parse_config(
      make_bucket_config_json(2, 50, { old_node.port() }, 0, "[[0]]"),
      "127.0.0.1",
      old_node.port()));
    auto forced_1_1 = couchbase::core::protocol::parse_config(
      make_bucket_config_json(1, 1, { new_node.port() }, 0, "[[0]]"), "127.0.0.1", new_node.port());
    forced_1_1.force = true;
    bucket->update_config(forced_1_1);
    assert_true(wait_for_sessions(bucket, 1), "post-rollback session bootstrapped on new_node");
    const auto post_rollback_id = bucket->unit_test_api().find_session_by_index(0)->id();

    // Release old_node's held (2, 50) bootstrap reply; initial bootstrap must fence it.
    old_node.release_held_bootstrap_replies();
    assert_success(boot_p.get_future().get(), "initial bootstrap handler completed");
    drain_io(io);

    const auto cfg_after = get_bucket_config(bucket);
    assert_eq(cfg_after->epoch.value_or(0),
              std::int64_t{ 1 },
              "delayed initial bootstrap did not overwrite post-rollback epoch");
    assert_eq(cfg_after->rev.value_or(0),
              std::int64_t{ 1 },
              "delayed initial bootstrap did not overwrite post-rollback rev");
    const auto slot0 = bucket->unit_test_api().find_session_by_index(0);
    assert_true(slot0.has_value() && slot0->id() == post_rollback_id && !slot0->is_stopped(),
                "post-rollback session at slot 0 was not overwritten or stranded");
  }
}

void
rollback_cancels_active_poll_before_failover_and_clears_pending_followup(
  [[maybe_unused]] context& ctx)
{
  rollback_kv_node node0{};
  rollback_kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_config(make_bucket_config_json(2, 50, ports, 0));
  node1.set_config(make_bucket_config_json(2, 50, ports, 1));
  node0.set_poll_error_status(
    0x0001); // document_not_found -> sets saw_invalid_config on candidate 0
  node1.set_poll_config(make_bucket_config_json(2, 51, ports, 1));
  node1.set_hold_poll_config(true);
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.config_poll_interval = 30s;
  options.config_poll_floor = 50ms;
  auto bucket = make_bucket(io, tls, node0.port(), options);
  bucket_io_guard io_guard{ bucket, io };

  assert_success(bootstrap_bucket(bucket), "bucket bootstrapped at (2, 50)");
  assert_true(wait_for_sessions(bucket, 2), "both pre-rollback sessions ready");

  // Candidate 0 returns not_found (saw_invalid_config=true) and fails over to held candidate 1.
  // A second fetch_config() marks pending_followup_poll_=true.
  bucket->fetch_config();
  assert_true(wait_until(
                [&]() {
                  return node0.poll_count() == 1 && node1.poll_count() == 1;
                },
                scaled_budget(2s)),
              "pre-rollback poll saw not_found on node0 and held on node1");
  bucket->fetch_config();

  // Roll back to (1, 1) on the same endpoints.
  node0.set_poll_error_status(0);
  node0.set_config(make_bucket_config_json(1, 1, ports, 0));
  node1.set_config(make_bucket_config_json(1, 1, ports, 1));
  node0.set_poll_config(make_bucket_config_json(1, 2, ports, 0));
  node1.set_poll_config(make_bucket_config_json(1, 2, ports, 1));
  node1.set_hold_poll_config(false);
  bucket->rebootstrap({ { "127.0.0.1", std::to_string(node0.port()) } });

  assert_true(wait_for_revision(bucket, 1, 1, scaled_budget(3s)), "bucket rolled back to (1, 1)");
  assert_true(wait_for_sessions(bucket, 2), "both post-rollback sessions ready");
  node1.release_held_poll_replies();
  drain_io(io);

  // Wait past config_poll_floor (50ms): cancelling active_poll_ prevents the saw_invalid_config
  // exhaustion path from scheduling a floor-delay poll.
  std::this_thread::sleep_for(150ms);
  assert_eq(node0.poll_count() + node1.poll_count(),
            std::size_t{ 2 },
            "rollback cancelled active_poll_ so saw_invalid_config did not arm a floor followup");

  const auto cfg_after = get_bucket_config(bucket);
  assert_eq(cfg_after->epoch.value_or(0), std::int64_t{ 1 }, "epoch stayed at 1");
  assert_eq(cfg_after->rev.value_or(0), std::int64_t{ 1 }, "rev stayed at 1");

  // One explicit post-rollback poll advances to (1, 2) and must not trigger a second floor-delay
  // poll from a stale pre-rollback pending_followup_poll_ flag.
  bucket->fetch_config();
  assert_true(wait_for_revision(bucket, 1, 2, scaled_budget(2s)),
              "post-rollback poll advanced bucket to (1, 2)");
  std::this_thread::sleep_for(150ms);
  assert_eq(node0.poll_count() + node1.poll_count(),
            std::size_t{ 3 },
            "stale pending_followup_poll_ did not schedule an extra post-rollback poll");
}

void
rollback_resets_reconnect_backoff_so_reused_sibling_connects_immediately(
  [[maybe_unused]] context& ctx)
{
  rollback_kv_node node0{};
  rollback_kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_config(make_bucket_config_json(5, 50, ports, 0));
  node1.set_config(make_bucket_config_json(5, 50, ports, 1));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_bucket(io, tls, node0.port());
  bucket_io_guard io_guard{ bucket, io };

  assert_success(bootstrap_bucket(bucket), "bucket bootstrapped at (5, 50)");
  assert_true(wait_for_sessions(bucket, 2), "both pre-rollback sessions ready");

  // Drop node1's connection immediately so remove_session() records a loss in reconnect_schedule_
  // and puts node1 into reconnect backoff (50..100ms) with restart_timer_ armed.
  assert_true(drop_session(bucket, node1, 1), "pre-rollback sibling session removed");

  // Observe slot 1 synchronously when apply_config() notifies listeners for the (4, 1) rollback.
  // Resetting reconnect_schedule_ clears the backoff so may_connect() opens slot 1 during
  // apply_config().
  std::promise<bool> slot1_created_promise;
  auto slot1_created_future = slot1_created_promise.get_future();
  std::atomic_bool slot1_observed{ false };
  bucket->on_configuration_update(
    std::make_shared<callback_config_listener>([&](const configuration& cfg) {
      if (cfg.epoch == 4 && cfg.rev == 1 && !slot1_observed.exchange(true)) {
        slot1_created_promise.set_value(
          bucket->unit_test_api().find_session_by_index(1).has_value());
      }
    }));

  node0.set_config(make_bucket_config_json(4, 1, ports, 0));
  node1.set_config(make_bucket_config_json(4, 1, ports, 1));
  bucket->rebootstrap({ { "127.0.0.1", std::to_string(node0.port()) } });

  assert_true(wait_for_revision(bucket, 4, 1, scaled_budget(3s)), "rollback committed (4, 1)");
  assert_true(slot1_created_future.wait_for(scaled_budget(3s)) == std::future_status::ready,
              "config listener observed (4, 1) rollback notification");
  assert_true(slot1_created_future.get(),
              "rollback reset reconnect_schedule_ and started fresh sibling immediately");
  assert_true(wait_for_sessions(bucket, 2), "fresh sibling on node1 bootstrapped cleanly");

  // Drop the fresh sibling while the cancelled pre-rollback restart_timer_ deadline would still be
  // in the future, across four rollback cycles so jittered backoff intervals reliably cover
  // now < cancelled_expiry <= fresh_not_before. Clearing restart_timer_'s expiry on rollback
  // ensures may_connect() arms a replacement wait and reconnects slot 1 without external traffic.
  for (std::int64_t next_epoch = 4; next_epoch >= 1; --next_epoch) {
    if (next_epoch < 4) {
      assert_true(drop_session(bucket, node1, 1),
                  "pre-rollback sibling removed before next rollback cycle");
      node0.set_config(make_bucket_config_json(next_epoch, 1, ports, 0));
      node1.set_config(make_bucket_config_json(next_epoch, 1, ports, 1));
      bucket->rebootstrap({ { "127.0.0.1", std::to_string(node0.port()) } });
      assert_true(wait_for_revision(bucket, next_epoch, 1, scaled_budget(3s)),
                  "rollback cycle committed");
      assert_true(wait_for_sessions(bucket, 2), "fresh sibling bootstrapped for rollback cycle");
    }

    std::this_thread::sleep_for(15ms);
    assert_true(drop_session(bucket, node1, 1), "post-rollback sibling removed");
    assert_true(wait_for_sessions(bucket, 2),
                "post-rollback sibling reconnected automatically after cancelled timer expiry");
  }
}

void
rollback_drains_deferred_kv_request_onto_post_rollback_sibling_session(
  [[maybe_unused]] context& ctx)
{
  rollback_kv_node node0{};
  rollback_kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_config(make_bucket_config_json(2, 50, ports, 0, "[[0],[1]]"));
  node1.set_config(make_bucket_config_json(2, 50, ports, 1, "[[0],[1]]"));
  node1.set_hold_bootstrap_config(true);
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_bucket(io, tls, node0.port());
  bucket_io_guard io_guard{ bucket, io };

  assert_success(bootstrap_bucket(bucket), "bucket bootstrapped on node0 (2, 50)");
  assert_true(wait_until(
                [&]() {
                  return node1.held_bootstrap_count() >= 1;
                },
                scaled_budget(2s)),
              "pre-rollback sibling on node1 held during bootstrap");

  // Dispatch a real KV GET mapped to vbucket 1 (slot 1 / node1). It defers behind the
  // still-bootstrapping pre-rollback sibling session.
  std::promise<std::error_code> get_ec;
  auto get_future = get_ec.get_future();
  auto req = std::make_shared<couchbase::core::mcbp::queue_request>(
    couchbase::core::protocol::magic::client_request,
    couchbase::core::protocol::client_opcode::get,
    [p = std::move(get_ec)](const std::shared_ptr<couchbase::core::mcbp::queue_response>&,
                            const std::shared_ptr<couchbase::core::mcbp::queue_request>&,
                            std::error_code ec) mutable {
      p.set_value(ec);
    });
  req->retry_strategy_ = couchbase::make_best_effort_retry_strategy();
  req->vbucket_ = 1;
  assert_success(bucket->direct_dispatch(req), "KV GET for vbucket 1 accepted into deferred queue");

  // Roll back to (1, 1) with node1 answering new connections immediately.
  node0.set_config(make_bucket_config_json(1, 1, ports, 0, "[[0],[1]]"));
  node1.set_config(make_bucket_config_json(1, 1, ports, 1, "[[0],[1]]"));
  node1.set_hold_bootstrap_config(false);
  bucket->rebootstrap({ { "127.0.0.1", std::to_string(node0.port()) } });

  assert_eq(get_future.wait_for(scaled_budget(3s)),
            std::future_status::ready,
            "deferred KV GET completed promptly after rollback");
  assert_success(get_future.get(), "deferred KV GET succeeded on post-rollback cluster");
  const auto served_conn = node1.last_get_conn_index();
  assert_true(served_conn.has_value() && *served_conn >= 1,
              "KV GET executed on node1's post-rollback connection (index >= 1)");
}

void
monotonic_same_cluster_rebootstrap_preserves_healthy_sessions_at_unchanged_endpoints(
  [[maybe_unused]] context& ctx)
{
  rollback_kv_node node0{};
  rollback_kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_config(make_bucket_config_json(1, 5, ports, 0));
  node1.set_config(make_bucket_config_json(1, 5, ports, 1));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_bucket(io, tls, node0.port());
  bucket_io_guard io_guard{ bucket, io };

  std::atomic<std::size_t> rev5_updates{ 0 };
  std::atomic<std::size_t> rev6_updates{ 0 };
  bucket->on_configuration_update(
    std::make_shared<callback_config_listener>([&](const configuration& cfg) {
      if (cfg.epoch == 1 && cfg.rev == 5) {
        rev5_updates.fetch_add(1, std::memory_order_acq_rel);
      } else if (cfg.epoch == 1 && cfg.rev == 6) {
        rev6_updates.fetch_add(1, std::memory_order_acq_rel);
      }
    }));

  assert_success(bootstrap_bucket(bucket), "bucket bootstrapped at (1, 5)");
  assert_true(wait_for_sessions(bucket, 2), "both sessions ready at (1, 5)");

  const auto orig_id0 = bucket->unit_test_api().find_session_by_index(0)->id();
  const auto orig_id1 = bucket->unit_test_api().find_session_by_index(1)->id();
  const auto rev5_before = rev5_updates.load(std::memory_order_acquire);

  // Equal-revision forced refresh (1, 5) -> (1, 5) preserves healthy sessions.
  bucket->rebootstrap({ { "127.0.0.1", std::to_string(node0.port()) } });
  assert_true(wait_until(
                [&]() {
                  return rev5_updates.load(std::memory_order_acquire) > rev5_before;
                },
                scaled_budget(3s)),
              "equal-revision forced rebootstrap applied (1, 5)");

  const auto after_eq0 = bucket->unit_test_api().find_session_by_index(0);
  const auto after_eq1 = bucket->unit_test_api().find_session_by_index(1);
  assert_true(after_eq0.has_value() && after_eq0->id() == orig_id0 && !after_eq0->is_stopped(),
              "equal-revision forced rebootstrap preserved slot 0 session");
  assert_true(after_eq1.has_value() && after_eq1->id() == orig_id1 && !after_eq1->is_stopped(),
              "equal-revision forced rebootstrap preserved slot 1 session");

  // Higher-revision forced refresh (1, 5) -> (1, 6) preserves healthy sessions.
  node0.set_config(make_bucket_config_json(1, 6, ports, 0));
  node1.set_config(make_bucket_config_json(1, 6, ports, 1));
  bucket->rebootstrap({ { "127.0.0.1", std::to_string(node0.port()) } });
  assert_true(wait_until(
                [&]() {
                  return rev6_updates.load(std::memory_order_acquire) >= 1;
                },
                scaled_budget(3s)),
              "higher-revision forced rebootstrap applied (1, 6)");

  const auto after_inc0 = bucket->unit_test_api().find_session_by_index(0);
  const auto after_inc1 = bucket->unit_test_api().find_session_by_index(1);
  assert_true(after_inc0.has_value() && after_inc0->id() == orig_id0 && !after_inc0->is_stopped(),
              "higher-revision forced rebootstrap preserved slot 0 session");
  assert_true(after_inc1.has_value() && after_inc1->id() == orig_id1 && !after_inc1->is_stopped(),
              "higher-revision forced rebootstrap preserved slot 1 session");

  node1.send_raw_to_latest(
    build_cluster_map_push(1, 7, "default", make_bucket_config_json(1, 7, ports, 1, "[[1],[0]]")));
  assert_true(wait_for_revision(bucket, 1, 7, scaled_budget(2s)),
              "preserved sibling session accepted subsequent monotonic update (1, 7)");
}

void
concurrent_rollback_and_pre_rollback_deliveries_are_race_free([[maybe_unused]] context& ctx)
{
  rollback_kv_node node0{};
  rollback_kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_config(make_bucket_config_json(4, 50, ports, 0));
  node1.set_config(make_bucket_config_json(4, 50, ports, 1));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_bucket(io, tls, node0.port());
  std::atomic<std::size_t> routed_global_pushes{ 0 };
  bucket->on_config_push_router(
    [&](std::string_view key, std::optional<configuration::revision_id>) {
      if (key.empty()) {
        routed_global_pushes.fetch_add(1, std::memory_order_acq_rel);
      }
    });
  bucket_io_guard io_guard{ bucket, io, /*thread_count=*/2 };

  assert_success(bootstrap_bucket(bucket), "bucket bootstrapped on two-thread io_context");
  assert_true(wait_for_sessions(bucket, 2), "initial sessions ready");

  // Run three consecutive backward rollbacks (4,50 -> 3,1 -> 2,1 -> 1,1) while an attacker thread
  // continuously fires stale NMVB, full push, bucket brief push, and global brief push frames
  // against the pre-rollback sessions until each rollback finishes.
  for (std::int64_t next_epoch = 3; next_epoch >= 1; --next_epoch) {
    const auto stale_epoch = next_epoch + 1;
    const auto old_s0 = bucket->unit_test_api().find_session_by_index(0);
    const auto old_s1 = bucket->unit_test_api().find_session_by_index(1);
    assert_true(old_s0.has_value() && old_s1.has_value(), "pre-rollback sessions present");
    const auto old_id0 = old_s0->id();
    const auto old_id1 = old_s1->id();

    node0.set_config(make_bucket_config_json(next_epoch, 1, ports, 0));
    node1.set_config(make_bucket_config_json(next_epoch, 1, ports, 1));
    node0.set_poll_config(make_bucket_config_json(next_epoch, 1, ports, 0));
    node1.set_poll_config(make_bucket_config_json(next_epoch, 1, ports, 1));

    const auto stale_nmvb = make_nmvb_message(make_bucket_config_json(stale_epoch, 51, ports, 0));
    const auto stale_push = build_cluster_map_push(
      stale_epoch, 52, "default", make_bucket_config_json(stale_epoch, 52, ports, 1));
    const auto stale_brief = build_cluster_map_push(stale_epoch, 53, "default", "");
    const auto stale_global = build_cluster_map_push(stale_epoch, 54, "", "");

    const auto pre_conn0 = node0.connection_count() - 1;
    const auto pre_conn1 = node1.connection_count() - 1;
    std::atomic_bool stop_attacker{ false };
    std::thread attacker([&]() {
      while (!stop_attacker.load(std::memory_order_acquire)) {
        old_s0->handle_not_my_vbucket(stale_nmvb);
        node1.send_raw_to_connection(pre_conn1, stale_push);
        node0.send_raw_to_connection(pre_conn0, stale_brief);
        node0.send_raw_to_connection(pre_conn0, stale_global);
        std::this_thread::yield();
      }
    });

    bucket->rebootstrap({ { "127.0.0.1", std::to_string(node0.port()) } });

    const bool rolled_back = wait_until(
      [&]() {
        const auto cfg = get_bucket_config(bucket);
        const auto s0 = bucket->unit_test_api().find_session_by_index(0);
        const auto s1 = bucket->unit_test_api().find_session_by_index(1);
        return cfg != nullptr && cfg->epoch.value_or(0) == next_epoch &&
               cfg->rev.value_or(0) == 1 && s0.has_value() && s1.has_value() &&
               s0->id() != old_id0 && s1->id() != old_id1 && s0->is_bootstrapped() &&
               !s0->is_stopped() && s1->is_bootstrapped() && !s1->is_stopped();
      },
      scaled_budget(3s));
    stop_attacker.store(true, std::memory_order_release);
    attacker.join();

    assert_true(rolled_back, "rollback established fresh post-rollback sessions under stale load");
    assert_true(old_s0->is_stopped() && old_s1->is_stopped(), "pre-rollback sessions stopped");
  }

  // Confirm post-rollback config stays in epoch 1 and routes post-rollback global and bucket
  // pushes.
  const auto global_before = routed_global_pushes.load(std::memory_order_acquire);
  node0.send_raw_to_latest(build_cluster_map_push(1, 2, "", ""));
  assert_true(wait_until(
                [&]() {
                  return routed_global_pushes.load(std::memory_order_acquire) > global_before;
                },
                scaled_budget(2s)),
              "post-rollback session still routes global brief pushes");

  node1.send_raw_to_latest(
    build_cluster_map_push(1, 2, "default", make_bucket_config_json(1, 2, ports, 1, "[[1],[0]]")));
  assert_true(wait_for_revision(bucket, 1, 2, scaled_budget(2s)),
              "post-rollback push (1, 2) applied cleanly");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(
          rollback_rebootstrap_replaces_sessions_at_reused_endpoints_and_accepts_subsequent_configs),
        {},
        timeout::network },
      { CASE(rollback_replaces_still_bootstrapping_sibling_and_fences_initial_bootstrap),
        {},
        timeout::network },
      { CASE(rollback_cancels_active_poll_before_failover_and_clears_pending_followup),
        {},
        timeout::network },
      { CASE(rollback_resets_reconnect_backoff_so_reused_sibling_connects_immediately),
        {},
        timeout::network },
      { CASE(rollback_drains_deferred_kv_request_onto_post_rollback_sibling_session),
        {},
        timeout::network },
      { CASE(monotonic_same_cluster_rebootstrap_preserves_healthy_sessions_at_unchanged_endpoints),
        {},
        timeout::network },
      { CASE(concurrent_rollback_and_pre_rollback_deliveries_are_race_free), {}, timeout::network },
    },
  };
}
} // namespace couchbase::test
