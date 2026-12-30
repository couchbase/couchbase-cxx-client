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
#include "core/config_poll_policy.hxx"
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
#include <couchbase/network_options.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/socket_base.hpp>
#include <asio/steady_timer.hpp>
#include <asio/write.hpp>
#include <spdlog/fmt/fmt.h>

#include <algorithm>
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
#include <tuple>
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
                        std::size_t this_index,
                        bool with_forward_map = false) -> std::string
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
  const std::string forward_json = with_forward_map ? R"(,"vBucketMapForward":[[0]])" : "";
  return fmt::format(
    R"({{"revEpoch":1,"rev":{},"name":"default","nodeLocator":"vbucket","nodesExt":[{}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]{}}}}})",
    rev,
    nodes_json,
    forward_json);
}

enum class poll_behavior : std::uint8_t {
  respond_ok,
  respond_empty_ok,
  respond_not_found,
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

  void set_poll_delay(std::chrono::milliseconds delay)
  {
    const std::scoped_lock lock(mutex_);
    poll_delay_ = delay;
  }

  void set_small_recv_buffer(bool enabled)
  {
    const std::scoped_lock lock(mutex_);
    small_recv_buffer_ = enabled;
  }

  void pause_reads_after_bootstrap(bool enabled)
  {
    const std::scoped_lock lock(mutex_);
    pause_after_bootstrap_ = enabled;
  }

  void resume_reads()
  {
    asio::post(io_, [this]() {
      std::vector<std::shared_ptr<conn_state>> paused;
      {
        const std::scoped_lock lock(mutex_);
        pause_after_bootstrap_ = false;
        paused.swap(paused_conns_);
      }
      for (auto& st : paused) {
        if (!stopped_.load(std::memory_order_acquire) && st->sock->is_open()) {
          read_header(std::move(st));
        }
      }
    });
  }

  void set_supported_hello_features(std::vector<std::uint16_t> features)
  {
    const std::scoped_lock lock(mutex_);
    supported_hello_features_ = std::move(features);
  }

  [[nodiscard]] auto requested_hello_features() const -> std::vector<std::uint16_t>
  {
    const std::scoped_lock lock(mutex_);
    return requested_hello_features_;
  }

  [[nodiscard]] auto recorded_poll_extras() const -> std::vector<std::vector<std::uint8_t>>
  {
    const std::scoped_lock lock(mutex_);
    return recorded_poll_extras_;
  }

  void push_brief_16(std::int64_t epoch, std::int64_t rev, std::string bucket_name)
  {
    push_config(epoch, rev, std::move(bucket_name), {});
  }

  void push_brief_4(std::uint32_t rev, std::string bucket_name)
  {
    asio::post(io_, [this, rev, bname = std::move(bucket_name)]() {
      if (stopped_.load(std::memory_order_acquire)) {
        return;
      }
      const auto extlen = std::uint8_t{ 4 };
      const auto keylen = static_cast<std::uint16_t>(bname.size());
      const auto bodylen = static_cast<std::uint32_t>(extlen + keylen);
      std::vector<std::uint8_t> pkt(24 + bodylen, 0);
      pkt[0] = 0x82; // server_request
      pkt[1] = 0x01; // cluster_map_change_notification
      pkt[2] = static_cast<std::uint8_t>((keylen >> 8U) & 0xffU);
      pkt[3] = static_cast<std::uint8_t>(keylen & 0xffU);
      pkt[4] = extlen;
      pkt[8] = static_cast<std::uint8_t>((bodylen >> 24U) & 0xffU);
      pkt[9] = static_cast<std::uint8_t>((bodylen >> 16U) & 0xffU);
      pkt[10] = static_cast<std::uint8_t>((bodylen >> 8U) & 0xffU);
      pkt[11] = static_cast<std::uint8_t>(bodylen & 0xffU);
      pkt[24] = static_cast<std::uint8_t>((rev >> 24U) & 0xffU);
      pkt[25] = static_cast<std::uint8_t>((rev >> 16U) & 0xffU);
      pkt[26] = static_cast<std::uint8_t>((rev >> 8U) & 0xffU);
      pkt[27] = static_cast<std::uint8_t>(rev & 0xffU);
      for (std::size_t i = 0; i < bname.size(); ++i) {
        pkt[28 + i] = static_cast<std::uint8_t>(bname[i]);
      }
      for (const auto& s : sockets_) {
        if (s != nullptr && s->is_open()) {
          std::error_code ec;
          asio::write(*s, asio::buffer(pkt), ec);
        }
      }
    });
  }

  void push_brief_no_extras(std::string bucket_name)
  {
    asio::post(io_, [this, bname = std::move(bucket_name)]() {
      if (stopped_.load(std::memory_order_acquire)) {
        return;
      }
      const auto keylen = static_cast<std::uint16_t>(bname.size());
      const auto bodylen = static_cast<std::uint32_t>(keylen);
      std::vector<std::uint8_t> pkt(24 + bodylen, 0);
      pkt[0] = 0x82; // server_request
      pkt[1] = 0x01; // cluster_map_change_notification
      pkt[2] = static_cast<std::uint8_t>((keylen >> 8U) & 0xffU);
      pkt[3] = static_cast<std::uint8_t>(keylen & 0xffU);
      pkt[8] = static_cast<std::uint8_t>((bodylen >> 24U) & 0xffU);
      pkt[9] = static_cast<std::uint8_t>((bodylen >> 16U) & 0xffU);
      pkt[10] = static_cast<std::uint8_t>((bodylen >> 8U) & 0xffU);
      pkt[11] = static_cast<std::uint8_t>(bodylen & 0xffU);
      for (std::size_t i = 0; i < bname.size(); ++i) {
        pkt[24 + i] = static_cast<std::uint8_t>(bname[i]);
      }
      for (const auto& s : sockets_) {
        if (s != nullptr && s->is_open()) {
          std::error_code ec;
          asio::write(*s, asio::buffer(pkt), ec);
        }
      }
    });
  }

  void push_config(std::int64_t epoch, std::int64_t rev, std::string bucket_name, std::string json)
  {
    asio::post(io_,
               [this, epoch, rev, bname = std::move(bucket_name), payload = std::move(json)]() {
                 if (stopped_.load(std::memory_order_acquire)) {
                   return;
                 }
                 const auto extlen = std::uint8_t{ 16 };
                 const auto keylen = static_cast<std::uint16_t>(bname.size());
                 const auto bodylen = static_cast<std::uint32_t>(extlen + keylen + payload.size());
                 std::vector<std::uint8_t> pkt(24 + bodylen, 0);
                 pkt[0] = 0x82; // server_request
                 pkt[1] = 0x01; // cluster_map_change_notification
                 pkt[2] = static_cast<std::uint8_t>((keylen >> 8U) & 0xffU);
                 pkt[3] = static_cast<std::uint8_t>(keylen & 0xffU);
                 pkt[4] = extlen;
                 pkt[5] = 0x01; // JSON
                 pkt[8] = static_cast<std::uint8_t>((bodylen >> 24U) & 0xffU);
                 pkt[9] = static_cast<std::uint8_t>((bodylen >> 16U) & 0xffU);
                 pkt[10] = static_cast<std::uint8_t>((bodylen >> 8U) & 0xffU);
                 pkt[11] = static_cast<std::uint8_t>(bodylen & 0xffU);
                 const auto write_u64 = [&](std::size_t off, std::uint64_t v) {
                   for (std::size_t i = 0; i < 8; ++i) {
                     pkt[off + i] = static_cast<std::uint8_t>((v >> (56U - i * 8U)) & 0xffU);
                   }
                 };
                 write_u64(24, static_cast<std::uint64_t>(epoch));
                 write_u64(32, static_cast<std::uint64_t>(rev));
                 for (std::size_t i = 0; i < bname.size(); ++i) {
                   pkt[40 + i] = static_cast<std::uint8_t>(bname[i]);
                 }
                 for (std::size_t i = 0; i < payload.size(); ++i) {
                   pkt[40 + bname.size() + i] = static_cast<std::uint8_t>(payload[i]);
                 }
                 for (const auto& s : sockets_) {
                   if (s != nullptr && s->is_open()) {
                     std::error_code ec;
                     asio::write(*s, asio::buffer(pkt), ec);
                   }
                 }
               });
  }

  [[nodiscard]] auto received_frames() const
    -> std::vector<std::tuple<std::uint8_t, std::uint32_t, std::uint32_t>>
  {
    const std::scoped_lock lock(mutex_);
    return received_frames_;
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
      bool small_buf{ false };
      {
        const std::scoped_lock lock(mutex_);
        small_buf = small_recv_buffer_;
      }
      if (small_buf) {
        std::error_code opt_ec;
        // Keep SO_RCVBUF >= 2 * loopback MTU (64 KiB on Linux) so TCP does not stall in
        // silly-window persist backoff while draining 64 KiB test frames.
        constexpr int loopback_mtu_bytes = 0x10000;
        sock->set_option(asio::socket_base::receive_buffer_size(2 * loopback_mtu_bytes), opt_ec);
      }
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
          state->body.clear();
          handle_packet(std::move(state), opcode, opaque);
        }
      });
  }

  void handle_packet(std::shared_ptr<conn_state> state, std::uint8_t opcode, std::uint32_t opaque)
  {
    auto& sock = *state->sock;
    const auto bodylen = static_cast<std::uint32_t>(state->body.size());
    if (state->bootstrap_config_sent) {
      const std::scoped_lock lock(mutex_);
      received_frames_.emplace_back(opcode, opaque, bodylen);
    }
    if (opcode == 0x1f) { // hello
      const auto keylen = static_cast<std::uint16_t>(
        (static_cast<std::uint16_t>(state->hdr[2]) << 8U) | state->hdr[3]);
      std::vector<std::uint16_t> requested{};
      if (state->body.size() >= keylen) {
        for (std::size_t off = keylen; off + 1 < state->body.size(); off += 2) {
          requested.push_back(static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(state->body[off]) << 8U) | state->body[off + 1]));
        }
      }
      std::string reply_features{};
      {
        const std::scoped_lock lock(mutex_);
        requested_hello_features_ = requested;
        for (const auto feat : requested) {
          if (std::find(supported_hello_features_.begin(), supported_hello_features_.end(), feat) !=
              supported_hello_features_.end()) {
            reply_features.push_back(static_cast<char>((feat >> 8U) & 0xffU));
            reply_features.push_back(static_cast<char>(feat & 0xffU));
          }
        }
      }
      send_resp(sock, opcode, 0, opaque, reply_features);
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
    } else if (opcode == 0x01) { // upsert (set)
      send_resp(sock, opcode, 0, opaque);
    } else if (opcode == 0xb5) { // get_cluster_config
      if (!state->bootstrap_config_sent) {
        std::string json;
        bool pause_now{ false };
        {
          const std::scoped_lock lock(mutex_);
          json = bootstrap_config_json_;
          pause_now = pause_after_bootstrap_;
        }
        state->bootstrap_config_sent = true;
        send_resp(sock, opcode, 0, opaque, json, 0x01);
        if (pause_now) {
          const std::scoped_lock lock(mutex_);
          paused_conns_.push_back(std::move(state));
          return;
        }
      } else {
        const std::uint8_t extlen = state->hdr[4];
        std::vector<std::uint8_t> extras{};
        if (extlen > 0 && state->body.size() >= extlen) {
          extras.assign(state->body.begin(), state->body.begin() + extlen);
        }
        poll_count_.fetch_add(1, std::memory_order_acq_rel);
        poll_behavior behavior{};
        std::string json;
        std::function<void()> cb;
        std::chrono::milliseconds delay{ 0 };
        {
          const std::scoped_lock lock(mutex_);
          recorded_poll_extras_.push_back(std::move(extras));
          behavior = poll_behavior_;
          json = poll_config_json_;
          cb = on_poll_received_;
          delay = poll_delay_;
        }
        if (cb) {
          cb();
        }
        auto reply = [sock_ptr = state->sock, opcode, opaque, behavior, json = std::move(json)]() {
          if (!sock_ptr->is_open()) {
            return;
          }
          if (behavior == poll_behavior::respond_ok) {
            send_resp(*sock_ptr, opcode, 0, opaque, json, 0x01);
          } else if (behavior == poll_behavior::respond_empty_ok) {
            send_resp(*sock_ptr, opcode, 0, opaque, {}, 0x00);
          } else if (behavior == poll_behavior::respond_not_found) {
            send_resp(*sock_ptr, opcode, 0x0001, opaque); // key_enoent / not_found
          } else if (behavior == poll_behavior::respond_error) {
            send_resp(*sock_ptr, opcode, 0x0081, opaque); // unknown_command
          }
        };
        if (delay > 0ms && behavior != poll_behavior::hang) {
          auto timer = std::make_shared<asio::steady_timer>(io_);
          timer->expires_after(delay);
          timer->async_wait([this, timer, reply = std::move(reply)](std::error_code ec) {
            if (!ec && !stopped_.load(std::memory_order_acquire)) {
              reply();
            }
          });
        } else {
          reply();
        }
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
  std::chrono::milliseconds poll_delay_{ 0 };
  bool small_recv_buffer_{ false };
  bool pause_after_bootstrap_{ false };
  std::vector<std::shared_ptr<conn_state>> paused_conns_{};
  std::vector<std::uint16_t> supported_hello_features_{};
  std::vector<std::uint16_t> requested_hello_features_{};
  std::vector<std::vector<std::uint8_t>> recorded_poll_extras_{};
  std::vector<std::tuple<std::uint8_t, std::uint32_t, std::uint32_t>> received_frames_{};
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

struct poll_round {
  std::size_t polls0{};
  std::size_t polls1{};
  std::int64_t applied_rev{};
};

// Bootstraps a session to each node at revision 2, then runs one poll round. Each node answers the
// poll with its own config. With forced_rev, the bucket has that revision before the round, and the
// sessions still have revision 2.
auto
run_one_poll_round(const std::function<std::string(const std::vector<std::uint16_t>&)>& answer0,
                   const std::function<std::string(const std::vector<std::uint16_t>&)>& answer1,
                   std::optional<std::int64_t> forced_rev = {}) -> poll_round
{
  loopback_kv_node node0{};
  loopback_kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_bootstrap_config(make_bucket_config_json(2, ports, 0));
  node1.set_bootstrap_config(make_bucket_config_json(2, ports, 1));
  node0.set_poll_response(poll_behavior::respond_ok, answer0(ports));
  node1.set_poll_response(poll_behavior::respond_ok, answer1(ports));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = true;
  options.config_poll_interval = 30s;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 5s;

  auto bucket = make_bucket(io, tls, node0.port(), options);
  std::atomic<std::int64_t> applied_rev{ 0 };
  bucket->on_configuration_update(
    std::make_shared<recording_config_listener>([&](const configuration& cfg) {
      applied_rev = cfg.rev.value_or(0);
    }));
  auto s0 = bootstrap_session(io, options, node0.port(), bucket);
  auto s1 = bootstrap_session(io, options, node1.port(), bucket);
  bucket->unit_test_api().add_session(0, s0);
  bucket->unit_test_api().add_session(1, s1);

  if (forced_rev) {
    // A forced config makes the bucket share its applied revision with the added sessions.
    auto config = couchbase::core::protocol::parse_config(
      make_bucket_config_json(*forced_rev, ports, 0), "127.0.0.1", node0.port());
    config.force = true;
    bucket->update_config(std::move(config));
  }

  bucket->fetch_config();
  // Wait longer than several config_poll_floor periods. Periodic polling is not armed, so a second
  // round runs only if the first schedules a follow-up.
  asio::steady_timer window{ io };
  window.expires_after(std::min<std::chrono::milliseconds>(scaled_budget(1s), 5s));
  window.async_wait([&io](std::error_code) {
    io.stop();
  });
  io.run();
  io.restart();

  const poll_round result{ node0.poll_count(), node1.poll_count(), applied_rev.load() };
  bucket->close();
  io.run();
  node0.stop();
  node1.stop();
  return result;
}

auto
config_with_another_number_of_vbuckets(std::int64_t rev,
                                       const std::vector<std::uint16_t>& ports,
                                       std::size_t this_node_idx) -> std::string
{
  auto json = make_bucket_config_json(rev, ports, this_node_idx);
  const std::string_view key{ R"("vBucketMap":[)" };
  json.insert(json.find(key) + key.size(), "[0],[0],[0],");
  return json;
}

void
poll_asks_the_next_session_after_another_number_of_vbuckets([[maybe_unused]] context& ctx)
{
  const auto round = run_one_poll_round(
    [](const auto& ports) {
      return config_with_another_number_of_vbuckets(3, ports, 0);
    },
    [](const auto& ports) {
      return make_bucket_config_json(3, ports, 1);
    });
  assert_eq(round.polls0, std::size_t{ 1 }, "the first session is asked once");
  assert_eq(round.polls1, std::size_t{ 1 }, "the next session is asked in the same round");
  assert_eq(round.applied_rev, std::int64_t{ 3 }, "the config of the next session is applied");
}

void
another_number_of_vbuckets_does_not_shorten_the_poll_interval([[maybe_unused]] context& ctx)
{
  const auto round = run_one_poll_round(
    [](const auto& ports) {
      return config_with_another_number_of_vbuckets(3, ports, 0);
    },
    [](const auto& ports) {
      return config_with_another_number_of_vbuckets(3, ports, 1);
    });
  assert_eq(round.polls0, std::size_t{ 1 }, "the first session is asked once");
  assert_eq(round.polls1, std::size_t{ 1 }, "the second session is asked once");
  assert_eq(round.applied_rev, std::int64_t{ 2 }, "the config is not applied");
}

void
poll_succeeds_with_current_or_older_config_of_another_number_of_vbuckets(
  [[maybe_unused]] context& ctx)
{
  for (const std::int64_t rev : { 1, 2 }) {
    const auto answer = [rev](const auto& ports) {
      return config_with_another_number_of_vbuckets(rev, ports, 0);
    };
    const auto round = run_one_poll_round(answer, answer);
    assert_eq(round.polls0 + round.polls1, std::size_t{ 1 }, "one session is asked");
    assert_eq(round.applied_rev, std::int64_t{ 2 }, "the dropped config is not applied");
  }
}

void
poll_succeeds_with_another_number_of_vbuckets_at_a_revision_that_the_bucket_has(
  [[maybe_unused]] context& ctx)
{
  for (const std::int64_t rev : { 4, 5 }) {
    const auto answer = [rev](const auto& ports) {
      return config_with_another_number_of_vbuckets(rev, ports, 0);
    };
    const auto round = run_one_poll_round(answer, answer, 5);
    assert_eq(round.polls0 + round.polls1, std::size_t{ 1 }, "one session is asked");
    assert_eq(round.applied_rev, std::int64_t{ 5 }, "the bucket keeps its config");
  }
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
                  return read_bucket_rev() == "1.4";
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
  assert_eq(rev_before_bad_update, std::string{ "1.2" }, "rev 2 was active before rejected update");
  assert_eq(rev_after_no_ext,
            std::string{ "1.2" },
            "rev 3 with zero external nodes was rejected keeping rev 2 intact");
  assert_eq(rev_after_mgmt_only,
            std::string{ "1.2" },
            "rev 3 with mgmt-only external ports was rejected keeping rev 2 intact");
  assert_true(slot0_kept && slot1_kept && slot2_kept,
              "all active sessions remained intact after rejecting unusable external configs");
  assert_true(polls_after_rev3 > polls_before, "bucket polled rev 3 mgmt-only config");
  assert_eq(rev_after_polled_mgmt_only,
            std::string{ "1.2" },
            "polled rev 3 mgmt-only config was rejected keeping rev 2 intact");
  assert_eq(rev_after_rev4, std::string{ "1.4" }, "bucket recovered to valid rev 4 via polling");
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
  const auto older_errors = log.count_containing("ignoring configuration rev=1.1");

  // Newer revision (1:3) without external addresses logs ERROR once across repeated polls.
  log.clear();
  node_0.set_poll_response(poll_behavior::respond_ok, external_config_json(3, 0, none));
  poll_times(4);
  const auto newer_rev3_errors = log.count_containing("ignoring configuration rev=1.3");

  // Distinct newer revision (1:4) logs one new ERROR.
  node_0.set_poll_response(poll_behavior::respond_ok, external_config_json(4, 0, none));
  poll_times(2);
  const auto newer_rev4_errors = log.count_containing("ignoring configuration rev=1.4");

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
      couchbase::logger::set_level(couchbase::logger::log_level::warn);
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

void
rebalance_forward_map_accelerates_poll_to_one_second_and_reverts([[maybe_unused]] context& ctx)
{
  loopback_kv_node node{};
  const std::vector<std::uint16_t> ports{ node.port() };
  const auto rev1_json = make_bucket_config_json(1, ports, 0, /*with_forward_map=*/false);
  const auto rev2_rebal_json = make_bucket_config_json(2, ports, 0, /*with_forward_map=*/true);
  const auto rev3_done_json = make_bucket_config_json(3, ports, 0, /*with_forward_map=*/false);
  node.set_bootstrap_config(rev1_json);
  node.set_poll_response(poll_behavior::respond_ok, rev3_done_json);
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.config_poll_interval = 5s;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 5s;

  auto bucket = make_bucket(io, tls, node.port(), options);
  std::atomic<std::int64_t> latest_rev{ 0 };
  bucket->on_configuration_update(
    std::make_shared<recording_config_listener>([&](const configuration& cfg) {
      if (cfg.rev.has_value()) {
        latest_rev.store(cfg.rev.value(), std::memory_order_release);
      }
    }));

  auto run_until = [&io](auto&& predicate, std::chrono::milliseconds budget) -> bool {
    const auto deadline = std::chrono::steady_clock::now() + budget;
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_for(10ms);
    }
    return predicate();
  };

  bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "bucket bootstrap succeeds");
    bootstrapped = true;
  });
  assert_true(run_until(
                [&]() {
                  return bootstrapped;
                },
                scaled_budget(2s)),
              "bucket bootstrapped");

  // Confirm the 5 s heartbeat has not fired.
  run_until(
    []() {
      return false;
    },
    100ms);
  const auto polls_before_rebalance = node.poll_count();

  // Apply rev 2 with vBucketMapForward to tighten the 5 s heartbeat to 1 s.
  auto cfg2 = couchbase::core::protocol::parse_config(rev2_rebal_json, "127.0.0.1", node.port());
  bucket->update_config(std::move(cfg2));

  const bool polled_during_rebalance = run_until(
    [&]() {
      return node.poll_count() > polls_before_rebalance &&
             latest_rev.load(std::memory_order_acquire) >= 3;
    },
    scaled_budget(2500ms));

  // Rev 3 clears vBucketMapForward; confirm no poll fires for 1.5 s.
  const auto polls_after_rev3 = node.poll_count();
  run_until(
    []() {
      return false;
    },
    1500ms);
  const auto polls_after_revert_window = node.poll_count();

  bucket->close();
  io.restart();
  io.run();
  node.stop();

  assert_true(polled_during_rebalance, "rebalance config polled within 2.5 s");
  assert_eq(latest_rev.load(std::memory_order_acquire),
            std::int64_t{ 3 },
            "rebalance poll delivered rev 3");
  assert_eq(polls_after_revert_window,
            polls_after_rev3,
            "poll cadence returned to 5 s after vBucketMapForward cleared");

  // Bootstrapping directly into a config that already has vBucketMapForward starts at 1s.
  {
    loopback_kv_node rebal_node{};
    const std::vector<std::uint16_t> rebal_ports{ rebal_node.port() };
    rebal_node.set_bootstrap_config(
      make_bucket_config_json(1, rebal_ports, 0, /*with_forward_map=*/true));
    rebal_node.set_poll_response(
      poll_behavior::respond_ok,
      make_bucket_config_json(2, rebal_ports, 0, /*with_forward_map=*/false));
    rebal_node.start();

    asio::io_context rebal_io{};
    couchbase::core::tls_context_provider rebal_tls{};
    couchbase::core::cluster_options rebal_opts{};
    rebal_opts.config_poll_interval = 5s;
    rebal_opts.config_poll_floor = 50ms;
    rebal_opts.key_value_timeout = 5s;

    auto rebal_bucket = make_bucket(rebal_io, rebal_tls, rebal_node.port(), rebal_opts);
    std::atomic<std::int64_t> rebal_rev{ 0 };
    rebal_bucket->on_configuration_update(
      std::make_shared<recording_config_listener>([&](const configuration& cfg) {
        if (cfg.rev.has_value()) {
          rebal_rev.store(cfg.rev.value(), std::memory_order_release);
        }
      }));

    auto wait_rebal = [&rebal_io](auto&& predicate, std::chrono::milliseconds budget) -> bool {
      const auto deadline = std::chrono::steady_clock::now() + budget;
      while (!predicate() && std::chrono::steady_clock::now() < deadline) {
        rebal_io.restart();
        rebal_io.run_for(10ms);
      }
      return predicate();
    };

    bool rebal_booted{ false };
    rebal_bucket->bootstrap([&](std::error_code ec, const configuration&) {
      assert_success(ec, "rebalancing bucket bootstrap succeeds");
      rebal_booted = true;
    });
    assert_true(wait_rebal(
                  [&]() {
                    return rebal_booted;
                  },
                  scaled_budget(2s)),
                "rebalancing bucket bootstrapped");

    const bool first_poll_fast = wait_rebal(
      [&]() {
        return rebal_node.poll_count() >= 1 && rebal_rev.load(std::memory_order_acquire) >= 2;
      },
      scaled_budget(2500ms));

    rebal_bucket->close();
    rebal_io.restart();
    rebal_io.run();
    rebal_node.stop();

    assert_true(first_poll_fast, "bootstrap config with vBucketMapForward polled within 2.5 s");
  }
}

void
bucket_fetch_timeout_clamps_to_one_to_five_seconds([[maybe_unused]] context& ctx)
{
  // Lower bound: 50 ms poll interval and KV timeout with 250 ms server delay succeed under the
  // 1 s fetch timeout floor.
  {
    loopback_kv_node node0{};
    loopback_kv_node node1{};
    const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
    node0.set_bootstrap_config(make_bucket_config_json(1, ports, 0));
    node1.set_bootstrap_config(make_bucket_config_json(1, ports, 1));
    node0.set_poll_delay(250ms);
    node0.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(2, ports, 0));
    node1.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(3, ports, 1));
    node0.start();
    node1.start();

    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    couchbase::core::cluster_options options{};
    options.enable_lazy_connections = true;
    options.config_poll_interval = 50ms;
    options.config_poll_floor = 50ms;
    options.key_value_timeout = 50ms;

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
    guard.expires_after(scaled_budget(3s));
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

    assert_eq(node0.poll_count(), std::size_t{ 1 }, "node0 received poll");
    assert_eq(node1.poll_count(),
              std::size_t{ 0 },
              "250 ms reply stayed on node0 without failover to node1");
    assert_eq(latest_rev.load(std::memory_order_acquire),
              std::int64_t{ 2 },
              "node0 delivered rev 2 under the 1 s fetch timeout floor");
  }

  // Upper bound: 10 s poll interval and 10 s KV timeout fail over at the 5 s fetch timeout cap.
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
    options.config_poll_interval = 10s;
    options.config_poll_floor = 50ms;
    options.key_value_timeout = 10s;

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

    const auto start = std::chrono::steady_clock::now();
    bucket->fetch_config();

    asio::steady_timer guard{ io };
    guard.expires_after(scaled_budget(7500ms));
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
    node0.stop();
    node1.stop();

    assert_eq(node0.poll_count(), std::size_t{ 1 }, "node0 received hung poll");
    assert_eq(node1.poll_count(), std::size_t{ 1 }, "poll failed over to node1 at 5s cap");
    assert_eq(latest_rev.load(std::memory_order_acquire),
              std::int64_t{ 2 },
              "failover after 5s cap delivered rev 2");
    assert_true(elapsed >= 4500ms && elapsed < scaled_budget(7500ms),
                "failover completed at the 5 s fetch timeout cap");
  }
}

void
zero_config_poll_interval_disables_bucket_polling_but_applies_pushes([[maybe_unused]] context& ctx)
{
  // network_options keeps <= 0 ms to disable polling and floors positive intervals.
  {
    couchbase::network_options opts{};
    opts.config_poll_interval(0ms);
    assert_eq(
      opts.build().config_poll_interval, 0ms, "network_options preserves 0ms to disable polling");
    opts.config_poll_interval(-100ms);
    assert_eq(opts.build().config_poll_interval,
              -100ms,
              "network_options preserves negative interval to disable polling");
    opts.config_poll_interval(10ms);
    assert_eq(opts.build().config_poll_interval,
              couchbase::network_options::default_config_poll_floor,
              "network_options floors positive intervals below config_poll_floor");
  }

  auto check_disabled_case = [](std::chrono::milliseconds interval,
                                std::chrono::milliseconds floor,
                                std::string_view label) {
    loopback_kv_node node{};
    const std::vector<std::uint16_t> ports{ node.port() };
    node.set_bootstrap_config(make_bucket_config_json(1, ports, 0));
    node.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(1, ports, 0));
    node.start();

    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    couchbase::core::cluster_options options{};
    options.config_poll_interval = interval;
    options.config_poll_floor = floor;

    auto bucket = make_bucket(io, tls, node.port(), options);
    std::atomic<std::int64_t> latest_rev{ 0 };
    bucket->on_configuration_update(
      std::make_shared<recording_config_listener>([&](const configuration& cfg) {
        if (cfg.rev.has_value()) {
          latest_rev.store(cfg.rev.value(), std::memory_order_release);
        }
      }));

    auto run_until = [&io](auto&& predicate, std::chrono::milliseconds budget) -> bool {
      const auto deadline = std::chrono::steady_clock::now() + budget;
      while (!predicate() && std::chrono::steady_clock::now() < deadline) {
        io.restart();
        io.run_for(10ms);
      }
      return predicate();
    };

    bool bootstrapped{ false };
    bucket->bootstrap([&](std::error_code ec, const configuration&) {
      assert_success(ec, fmt::format("bucket bootstrap succeeds ({})", label));
      bootstrapped = true;
    });
    assert_true(run_until(
                  [&]() {
                    return bootstrapped;
                  },
                  scaled_budget(2s)),
                fmt::format("bucket bootstrapped ({})", label));

    // Wait 300ms: zero periodic polls must arrive.
    run_until(
      []() {
        return false;
      },
      300ms);
    const auto polls_after_wait = node.poll_count();

    // Server push rev 2 with vBucketMapForward applies and leaves periodic polling disabled.
    node.push_config(1, 2, "default", make_bucket_config_json(2, ports, 0, true));
    const bool pushed_applied = run_until(
      [&]() {
        return latest_rev.load(std::memory_order_acquire) >= 2;
      },
      scaled_budget(2s));

    run_until(
      []() {
        return false;
      },
      150ms);
    const auto polls_after_push = node.poll_count();

    bucket->close();
    io.restart();
    io.run();
    node.stop();

    assert_eq(polls_after_wait,
              std::size_t{ 0 },
              fmt::format("zero periodic polls sent over 300ms ({})", label));
    assert_true(pushed_applied,
                fmt::format("server push rev 2 applied with polling disabled ({})", label));
    assert_eq(polls_after_push,
              std::size_t{ 0 },
              fmt::format("push with forward map did not arm periodic polling ({})", label));
  };

  check_disabled_case(0ms, 50ms, "interval=0ms, floor=50ms");
  check_disabled_case(0ms, 0ms, "interval=0ms, floor=0ms");
  check_disabled_case(-100ms, 50ms, "interval=-100ms, floor=50ms");

  // On-demand fetch_config() and empty-vbmap follow-up run once each at 0 ms interval and floor.
  {
    loopback_kv_node node{};
    const std::vector<std::uint16_t> ports{ node.port() };
    const auto empty_vbmap_json = fmt::format(
      R"({{"revEpoch":1,"rev":2,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"thisNode":true,"hostname":"127.0.0.1","services":{{"kv":{}}}}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[]}}}})",
      node.port());
    const auto rev3_json = make_bucket_config_json(3, ports, 0);
    node.set_bootstrap_config(make_bucket_config_json(1, ports, 0));
    node.set_poll_response(poll_behavior::respond_ok, empty_vbmap_json);
    node.set_on_poll_received([&]() {
      if (node.poll_count() == 1) {
        node.set_poll_response(poll_behavior::respond_ok, rev3_json);
      }
    });
    node.start();

    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    couchbase::core::cluster_options options{};
    options.config_poll_interval = 0ms;
    options.config_poll_floor = 0ms;

    auto bucket = make_bucket(io, tls, node.port(), options);
    std::atomic<std::int64_t> latest_rev{ 0 };
    bucket->on_configuration_update(
      std::make_shared<recording_config_listener>([&](const configuration& cfg) {
        if (cfg.rev.has_value()) {
          latest_rev.store(cfg.rev.value(), std::memory_order_release);
        }
      }));

    auto run_until = [&io](auto&& predicate, std::chrono::milliseconds budget) -> bool {
      const auto deadline = std::chrono::steady_clock::now() + budget;
      while (!predicate() && std::chrono::steady_clock::now() < deadline) {
        io.restart();
        io.run_for(10ms);
      }
      return predicate();
    };

    bool bootstrapped{ false };
    bucket->bootstrap([&](std::error_code ec, const configuration&) {
      assert_success(ec, "bootstrap succeeds with 0ms interval and 0ms floor");
      bootstrapped = true;
    });
    assert_true(run_until(
                  [&]() {
                    return bootstrapped;
                  },
                  scaled_budget(2s)),
                "bucket bootstrapped");

    bucket->fetch_config();
    assert_true(run_until(
                  [&]() {
                    return latest_rev.load(std::memory_order_acquire) >= 3;
                  },
                  scaled_budget(2s)),
                "on-demand fetch and empty-vbmap follow-up delivered rev 3");
    const auto polls_after_recovery = node.poll_count();

    run_until(
      []() {
        return false;
      },
      200ms);
    const auto polls_after_idle = node.poll_count();

    bucket->close();
    io.restart();
    io.run();
    node.stop();

    assert_eq(polls_after_recovery,
              std::size_t{ 2 },
              "exactly one on-demand poll and one empty-vbmap follow-up ran");
    assert_eq(
      polls_after_idle, polls_after_recovery, "follow-up poll did not re-arm periodic polling");
  }
}

void
config_poll_flushes_ahead_of_queued_kv_writes([[maybe_unused]] context& ctx)
{
  loopback_kv_node node{};
  const std::vector<std::uint16_t> ports{ node.port() };
  node.set_bootstrap_config(make_bucket_config_json(1, ports, 0));
  node.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(2, ports, 0));
  node.set_small_recv_buffer(true);
  node.pause_reads_after_bootstrap(true);
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = true;
  options.config_poll_interval = 30s;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 5s;

  auto bucket = make_bucket(io, tls, node.port(), options);
  std::atomic<std::int64_t> latest_rev{ 0 };
  bucket->on_configuration_update(
    std::make_shared<recording_config_listener>([&](const configuration& cfg) {
      if (cfg.rev.has_value()) {
        latest_rev.store(cfg.rev.value(), std::memory_order_release);
      }
    }));

  auto s0 = bootstrap_session(io, options, node.port(), bucket);
  bucket->unit_test_api().add_session(0, s0);

  auto make_large_upsert = [](std::uint32_t opaque, std::size_t value_size) {
    // Minimal valid MCBP SET (0x01) request: 8-byte extras, 4-byte key, value_size payload.
    const std::uint8_t extlen = 8;
    const std::uint16_t keylen = 4;
    const auto bodylen = static_cast<std::uint32_t>(extlen + keylen + value_size);
    std::vector<std::byte> pkt(24 + bodylen, std::byte{ 0x41 });
    pkt[0] = std::byte{ 0x80 };
    pkt[1] = std::byte{ 0x01 }; // upsert (set)
    pkt[2] = std::byte{ 0x00 };
    pkt[3] = std::byte{ 0x04 };
    pkt[4] = std::byte{ extlen };
    pkt[5] = std::byte{ 0x00 };
    pkt[6] = std::byte{ 0x00 };
    pkt[7] = std::byte{ 0x00 };
    pkt[8] = static_cast<std::byte>((bodylen >> 24U) & 0xffU);
    pkt[9] = static_cast<std::byte>((bodylen >> 16U) & 0xffU);
    pkt[10] = static_cast<std::byte>((bodylen >> 8U) & 0xffU);
    pkt[11] = static_cast<std::byte>(bodylen & 0xffU);
    pkt[12] = static_cast<std::byte>((opaque >> 24U) & 0xffU);
    pkt[13] = static_cast<std::byte>((opaque >> 16U) & 0xffU);
    pkt[14] = static_cast<std::byte>((opaque >> 8U) & 0xffU);
    pkt[15] = static_cast<std::byte>(opaque & 0xffU);
    for (std::size_t i = 16; i < 24 + extlen; ++i) {
      pkt[i] = std::byte{ 0 };
    }
    return pkt;
  };

  constexpr std::size_t batch1_count = 48;
  constexpr std::size_t batch2_count = 8;
  constexpr std::size_t value_size = 0x10000;
  std::atomic<std::size_t> kv_replies{ 0 };

  // Batch #1: 48 x 64 KiB (3 MiB) fills loopback TCP buffers so async_write stays in flight while
  // server reads are paused.
  for (std::size_t i = 0; i < batch1_count; ++i) {
    const auto opaque = s0.next_opaque();
    s0.write_and_subscribe(opaque,
                           make_large_upsert(opaque, value_size),
                           [&](std::error_code ec,
                               couchbase::retry_reason,
                               couchbase::core::io::mcbp_message&&,
                               const std::optional<couchbase::core::key_value_error_map_info>&) {
                             if (!ec) {
                               kv_replies.fetch_add(1, std::memory_order_acq_rel);
                             }
                           });
  }
  // Drive ready handlers so the posted do_write() moves batch #1 into writing_ and starts
  // async_write on the paused socket regardless of runner speed (e.g. under Valgrind).
  io.poll();

  // Batch #2: 8 more unsent KV frames queued behind the in-flight batch #1.
  for (std::size_t i = 0; i < batch2_count; ++i) {
    const auto opaque = s0.next_opaque();
    s0.write_and_subscribe(opaque,
                           make_large_upsert(opaque, value_size),
                           [&](std::error_code ec,
                               couchbase::retry_reason,
                               couchbase::core::io::mcbp_message&&,
                               const std::optional<couchbase::core::key_value_error_map_info>&) {
                             if (!ec) {
                               kv_replies.fetch_add(1, std::memory_order_acq_rel);
                             }
                           });
  }

  // Enqueue the config poll while batch #2 is waiting in the output queue.
  bucket->fetch_config();

  // Resume server reads and drain all frames + config reply.
  node.resume_reads();
  const auto deadline = std::chrono::steady_clock::now() + scaled_budget(4s);
  while ((kv_replies.load(std::memory_order_acquire) < batch1_count + batch2_count ||
          latest_rev.load(std::memory_order_acquire) < 2) &&
         std::chrono::steady_clock::now() < deadline) {
    io.restart();
    io.run_for(10ms);
  }

  const auto completed_kv = kv_replies.load(std::memory_order_acquire);
  const auto frames = node.received_frames();
  bucket->close();
  io.restart();
  io.run();
  node.stop();

  assert_eq(completed_kv, batch1_count + batch2_count, "all queued KV writes completed intact");
  assert_eq(latest_rev.load(std::memory_order_acquire),
            std::int64_t{ 2 },
            "priority config poll delivered rev 2");
  assert_eq(frames.size(),
            batch1_count + batch2_count + 1,
            "server received all KV frames and the GET_CLUSTER_CONFIG frame");

  std::optional<std::size_t> poll_pos{};
  for (std::size_t i = 0; i < frames.size(); ++i) {
    const auto [opcode, opaque, bodylen] = frames[i];
    static_cast<void>(opaque);
    if (opcode == 0xb5) {
      poll_pos = i;
      assert_eq(bodylen, std::uint32_t{ 0 }, "GET_CLUSTER_CONFIG frame arrived uncorrupted");
    } else {
      assert_eq(opcode, std::uint8_t{ 0x01 }, "KV frame opcode arrived uncorrupted");
      assert_eq(bodylen,
                static_cast<std::uint32_t>(8 + 4 + value_size),
                "KV frame body length arrived uncorrupted");
    }
  }
  assert_true(poll_pos.has_value(), "GET_CLUSTER_CONFIG frame reached the server");
  assert_eq(
    *poll_pos, batch1_count, "GET_CLUSTER_CONFIG flushed right after batch #1 and before batch #2");
}

void
config_poll_policy_handles_disable_rebalance_and_timeout_bounds([[maybe_unused]] context& ctx)
{
  using couchbase::core::config_fetch_timeout;
  using couchbase::core::effective_config_poll_interval;
  using couchbase::core::followup_config_poll_delay;

  // Disable semantics (<= 0 ms) across floor and rebalance states.
  assert_false(effective_config_poll_interval(0ms, 50ms, false).has_value(),
               "0 ms interval disables polling with 50 ms floor");
  assert_false(effective_config_poll_interval(0ms, 0ms, false).has_value(),
               "0 ms interval disables polling with 0 ms floor");
  assert_false(effective_config_poll_interval(-100ms, 50ms, true).has_value(),
               "negative interval disables polling during rebalance");

  // Positive intervals respect floor and 1 s rebalance cap.
  assert_eq(effective_config_poll_interval(10ms, 50ms, false).value(),
            50ms,
            "positive interval below floor clamps up to floor");
  assert_eq(effective_config_poll_interval(5s, 50ms, false).value(),
            5s,
            "normal interval preserved when not rebalancing");
  assert_eq(effective_config_poll_interval(5s, 50ms, true).value(),
            1s,
            "rebalancing caps 5 s interval to 1 s");
  assert_eq(effective_config_poll_interval(500ms, 50ms, true).value(),
            500ms,
            "rebalancing keeps sub-1 s interval");
  assert_eq(effective_config_poll_interval(200ms, 0ms, false).value(),
            200ms,
            "positive interval preserved with 0 ms floor");

  // Fetch timeout clamps to [1 s, 5 s].
  assert_eq(config_fetch_timeout(std::nullopt), 1s, "disabled polling clamps fetch timeout to 1 s");
  assert_eq(config_fetch_timeout(50ms), 1s, "50 ms poll interval clamps fetch timeout to 1 s");
  assert_eq(config_fetch_timeout(1s), 1s, "1 s lower boundary preserved");
  assert_eq(config_fetch_timeout(2500ms), 2500ms, "default 2.5 s preserved");
  assert_eq(config_fetch_timeout(5s), 5s, "5 s upper boundary preserved");
  assert_eq(config_fetch_timeout(10s), 5s, "10 s poll interval clamps fetch timeout to 5 s");

  // Follow-up delay stays positive when floor <= 0 ms.
  assert_eq(followup_config_poll_delay(50ms), 50ms, "positive floor preserved");
  assert_eq(followup_config_poll_delay(0ms),
            couchbase::core::timeout_defaults::config_poll_floor,
            "0 ms floor falls back to default positive floor");
}

auto
decode_be_i64(const std::vector<std::uint8_t>& buf, std::size_t off) -> std::int64_t
{
  std::uint64_t v = 0;
  for (std::size_t i = 0; i < 8; ++i) {
    v = (v << 8U) | buf[off + i];
  }
  return static_cast<std::int64_t>(v);
}

void
hello_requests_known_version_and_brief_push_features([[maybe_unused]] context& ctx)
{
  auto contains = [](const std::vector<std::uint16_t>& feats, std::uint16_t code) {
    return std::find(feats.begin(), feats.end(), code) != feats.end();
  };

  auto check_case = [&](bool enable_push) {
    loopback_kv_node node{};
    const std::vector<std::uint16_t> ports{ node.port() };
    node.set_supported_hello_features({ 0x0c, 0x1d, 0x1e, 0x1f });
    node.set_bootstrap_config(make_bucket_config_json(1, ports, 0));
    node.start();

    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    couchbase::core::cluster_options options{};
    options.enable_clustermap_notification = enable_push;
    options.config_poll_interval = 0ms;

    auto bucket = make_bucket(io, tls, node.port(), options);
    bool bootstrapped{ false };
    bucket->bootstrap([&](std::error_code ec, const configuration&) {
      assert_success(ec, "bucket bootstrap succeeds");
      bootstrapped = true;
    });
    const auto deadline = std::chrono::steady_clock::now() + scaled_budget(2s);
    while (!bootstrapped && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_for(10ms);
    }
    assert_true(bootstrapped, "bucket bootstrapped");

    const auto requested = node.requested_hello_features();
    bucket->close();
    io.restart();
    io.run();
    node.stop();

    assert_true(contains(requested, 0x1d), "HELLO requests 0x1d regardless of push toggle");
    assert_true(contains(requested, 0x1e), "HELLO requests 0x1e regardless of push toggle");
    assert_false(contains(requested, 0x0d), "HELLO never requests legacy 0x0d full push");
    if (enable_push) {
      assert_true(contains(requested, 0x1f), "HELLO requests 0x1f when push is enabled");
    } else {
      assert_false(contains(requested, 0x1f), "HELLO omits 0x1f when push is disabled");
    }
  };

  check_case(true);
  check_case(false);
}

auto
bootstrapped_session_count(const std::shared_ptr<couchbase::core::bucket>& bucket) -> std::size_t
{
  std::size_t ready{ 0 };
  bucket->for_each_session([&ready](couchbase::core::io::mcbp_session& session) {
    if (session.is_bootstrapped() && !session.is_stopped()) {
      ++ready;
    }
  });
  return ready;
}

void
known_version_poll_sends_revision_and_treats_empty_success_as_no_failover(
  [[maybe_unused]] context& ctx)
{
  loopback_kv_node node0{};
  loopback_kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_supported_hello_features({ 0x0c, 0x1d, 0x1e, 0x1f });
  node1.set_supported_hello_features({ 0x0c, 0x1d, 0x1e, 0x1f });
  node0.set_bootstrap_config(make_bucket_config_json(4, ports, 0));
  node1.set_bootstrap_config(make_bucket_config_json(4, ports, 1));
  node0.set_poll_response(poll_behavior::respond_empty_ok);
  node1.set_poll_response(poll_behavior::respond_empty_ok);
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.config_poll_interval = 5000ms;
  options.config_poll_floor = 50ms;

  auto bucket = make_bucket(io, tls, node0.port(), options);
  bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "bootstrap succeeds");
    bootstrapped = true;
  });

  auto run_until = [&io](auto&& predicate, std::chrono::milliseconds budget) -> bool {
    const auto deadline = std::chrono::steady_clock::now() + budget;
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_for(10ms);
    }
    return predicate();
  };

  assert_true(run_until(
                [&]() {
                  return bootstrapped && bootstrapped_session_count(bucket) == 2;
                },
                scaled_budget(2s)),
              "both sessions connected");

  bucket->fetch_config();

  assert_true(run_until(
                [&]() {
                  return node0.poll_count() + node1.poll_count() >= 1;
                },
                scaled_budget(2s)),
              "first known-version poll arrived");

  // Wait past the 50 ms floor follow-up (and well below the 5 s periodic interval) to confirm no
  // same-pass failover or floor follow-up retry fired.
  run_until(
    []() {
      return false;
    },
    150ms);

  const auto total_polls = node0.poll_count() + node1.poll_count();
  auto extras0 = node0.recorded_poll_extras();
  auto extras1 = node1.recorded_poll_extras();
  const auto& first_extras = !extras0.empty() ? extras0.front() : extras1.front();

  bucket->close();
  io.restart();
  io.run();
  node0.stop();
  node1.stop();

  assert_eq(total_polls, std::size_t{ 1 }, "empty 0x1d success ends pass without failover");
  assert_eq(first_extras.size(), std::size_t{ 16 }, "0x1d poll carries 16-byte extras");
  assert_eq(decode_be_i64(first_extras, 0), std::int64_t{ 1 }, "known epoch = 1");
  assert_eq(decode_be_i64(first_extras, 8), std::int64_t{ 4 }, "known rev = 4");
}

void
brief_push_publishes_intermediate_config_mid_pass_and_updates_known_version(
  [[maybe_unused]] context& ctx)
{
  loopback_kv_node node0{};
  loopback_kv_node node1{};
  loopback_kv_node node2{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port(), node2.port() };
  for (auto* n : { &node0, &node1, &node2 }) {
    n->set_supported_hello_features({ 0x0c, 0x1d, 0x1e, 0x1f });
  }
  node0.set_bootstrap_config(make_bucket_config_json(1, ports, 0));
  node1.set_bootstrap_config(make_bucket_config_json(1, ports, 1));
  node2.set_bootstrap_config(make_bucket_config_json(1, ports, 2));

  // Node 0 serves lagging rev 3; node 1 answers empty after a 250 ms delay; node 2 serves rev 5.
  node0.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(3, ports, 0));
  node1.set_poll_response(poll_behavior::respond_empty_ok);
  node1.set_poll_delay(250ms);
  node2.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(5, ports, 2));

  node0.start();
  node1.start();
  node2.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.config_poll_interval = 0ms; // periodic polling disabled

  auto bucket = make_bucket(io, tls, node0.port(), options);
  std::mutex rev_mutex;
  std::vector<std::int64_t> seen_revs{};
  std::atomic<bool> saw_rev3_before_rev5{ false };
  bucket->on_configuration_update(
    std::make_shared<recording_config_listener>([&](const configuration& cfg) {
      if (!cfg.rev.has_value()) {
        return;
      }
      const std::scoped_lock lock(rev_mutex);
      seen_revs.push_back(*cfg.rev);
      if (*cfg.rev == 3 && node2.poll_count() == 0) {
        saw_rev3_before_rev5.store(true, std::memory_order_release);
      }
    }));

  auto run_until = [&io](auto&& predicate, std::chrono::milliseconds budget) -> bool {
    const auto deadline = std::chrono::steady_clock::now() + budget;
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_for(10ms);
    }
    return predicate();
  };

  bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "bootstrap succeeds");
    bootstrapped = true;
  });
  assert_true(run_until(
                [&]() {
                  return bootstrapped && bootstrapped_session_count(bucket) == 3;
                },
                scaled_budget(2s)),
              "all 3 sessions connected");

  // Brief push (empty body) announcing (1, 5) for bucket "default".
  node0.push_brief_16(1, 5, "default");

  assert_true(run_until(
                [&]() {
                  const std::scoped_lock lock(rev_mutex);
                  return !seen_revs.empty() && seen_revs.back() == 5;
                },
                scaled_budget(4s)),
              "bucket reached pushed rev 5 via push-triggered fetch pass");

  const auto extras1 = node1.recorded_poll_extras();
  const auto extras2 = node2.recorded_poll_extras();

  bucket->close();
  io.restart();
  io.run();
  node0.stop();
  node1.stop();
  node2.stop();

  assert_true(saw_rev3_before_rev5.load(std::memory_order_acquire),
              "intermediate rev 3 was published mid-pass before later node answered");
  assert_false(extras1.empty(), "node 1 was polled in the pass");
  assert_eq(extras1.front().size(), std::size_t{ 16 }, "node 1 received 16-byte extras");
  assert_eq(decode_be_i64(extras1.front(), 8),
            std::int64_t{ 3 },
            "node 1 received updated known rev 3 from node 0");
  assert_false(extras2.empty(), "node 2 was polled in the pass");
  assert_eq(
    decode_be_i64(extras2.front(), 8), std::int64_t{ 3 }, "node 2 received updated known rev 3");
}

void
brief_push_handles_four_byte_extras_unknown_extras_retries_and_burst_coalescing(
  [[maybe_unused]] context& ctx)
{
  loopback_kv_node node{};
  const std::vector<std::uint16_t> ports{ node.port() };
  node.set_supported_hello_features({ 0x0c, 0x1d, 0x1e, 0x1f });

  auto make_epoch0_json = [&](std::int64_t rev) {
    return fmt::format(
      R"({{"rev":{},"name":"default","nodeLocator":"vbucket","nodesExt":[{{"hostname":"127.0.0.1","services":{{"kv":{}}},"thisNode":true}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}}})",
      rev,
      node.port());
  };

  node.set_bootstrap_config(make_epoch0_json(1));
  node.set_poll_response(poll_behavior::respond_empty_ok);
  std::atomic<std::size_t> retry_phase_polls{ 0 };
  node.set_on_poll_received([&]() {
    const auto n = retry_phase_polls.fetch_add(1, std::memory_order_acq_rel) + 1;
    // Answer empty on attempts 1 and 2; update response before attempt 3 so attempt 3 serves rev 5.
    if (n == 2) {
      node.set_poll_response(poll_behavior::respond_ok, make_epoch0_json(5));
    }
  });
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.config_poll_interval = 0ms;

  auto bucket = make_bucket(io, tls, node.port(), options);
  std::atomic<std::int64_t> latest_rev{ 0 };
  bucket->on_configuration_update(
    std::make_shared<recording_config_listener>([&](const configuration& cfg) {
      if (cfg.rev.has_value()) {
        latest_rev.store(*cfg.rev, std::memory_order_release);
      }
    }));

  auto run_until = [&io](auto&& predicate, std::chrono::milliseconds budget) -> bool {
    const auto deadline = std::chrono::steady_clock::now() + budget;
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_for(10ms);
    }
    return predicate();
  };

  bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "bootstrap succeeds");
    bootstrapped = true;
  });
  assert_true(run_until(
                [&]() {
                  return bootstrapped;
                },
                scaled_budget(2s)),
              "bucket bootstrapped");

  // 1. 4-byte extras brief push triggers retry loop until rev 5 arrives on attempt 3.
  node.push_brief_4(5, "default");
  assert_true(run_until(
                [&]() {
                  return latest_rev.load(std::memory_order_acquire) == 5;
                },
                scaled_budget(2s)),
              "4-byte brief push retried and applied rev 5");
  assert_eq(retry_phase_polls.load(std::memory_order_acquire),
            std::size_t{ 3 },
            "retried after empty 0x1d replies until rev 5 arrived");

  // 2. Burst pushes while a fetch is running coalesce to the highest version (rev 10).
  node.set_on_poll_received({});
  node.set_poll_delay(scaled_budget(120ms));
  node.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(7, ports, 0));
  const auto polls_before_burst = node.poll_count();
  node.push_brief_16(1, 7, "default");
  assert_true(run_until(
                [&]() {
                  return node.poll_count() > polls_before_burst;
                },
                scaled_budget(2s)),
              "first burst fetch in flight");
  node.set_poll_delay(0ms);
  node.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(10, ports, 0));
  node.push_brief_16(1, 8, "default");
  node.push_brief_16(1, 10, "default");
  node.push_brief_16(1, 9, "default");
  assert_true(run_until(
                [&]() {
                  return latest_rev.load(std::memory_order_acquire) == 10;
                },
                scaled_budget(2s)),
              "coalesced burst pushes converged to rev 10");
  assert_eq(node.poll_count() - polls_before_burst,
            std::size_t{ 2 },
            "burst pushes coalesced into one follow-up fetch");

  // 3. Unknown extras length (0 bytes) triggers a single fetch.
  const auto polls_before_unknown = node.poll_count();
  node.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(11, ports, 0));
  node.push_brief_no_extras("default");
  assert_true(run_until(
                [&]() {
                  return latest_rev.load(std::memory_order_acquire) == 11;
                },
                scaled_budget(2s)),
              "unknown-extras brief push triggered config fetch and applied rev 11");
  assert_eq(node.poll_count() - polls_before_unknown,
            std::size_t{ 1 },
            "unknown-extras brief push triggered exactly one fetch");

  bucket->close();
  io.restart();
  io.run();
  node.stop();
}

void
pre_7_6_server_without_0x1d_0x1f_receives_full_configs_via_polling([[maybe_unused]] context& ctx)
{
  loopback_kv_node node{};
  const std::vector<std::uint16_t> ports{ node.port() };
  // Pre-7.6 server echoes neither 0x1d nor 0x1f.
  node.set_supported_hello_features({ 0x0c });
  node.set_bootstrap_config(make_bucket_config_json(1, ports, 0));
  node.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(2, ports, 0));
  node.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.config_poll_interval = 100ms;
  options.config_poll_floor = 50ms;

  auto bucket = make_bucket(io, tls, node.port(), options);
  std::atomic<std::int64_t> latest_rev{ 0 };
  bucket->on_configuration_update(
    std::make_shared<recording_config_listener>([&](const configuration& cfg) {
      if (cfg.rev.has_value()) {
        latest_rev.store(*cfg.rev, std::memory_order_release);
      }
    }));

  auto run_until = [&io](auto&& predicate, std::chrono::milliseconds budget) -> bool {
    const auto deadline = std::chrono::steady_clock::now() + budget;
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_for(10ms);
    }
    return predicate();
  };

  bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "bootstrap succeeds on pre-7.6 server");
    bootstrapped = true;
  });
  assert_true(run_until(
                [&]() {
                  return bootstrapped && latest_rev.load(std::memory_order_acquire) >= 2;
                },
                scaled_budget(2s)),
              "pre-7.6 server delivered full config rev 2 via periodic polling");

  const auto extras = node.recorded_poll_extras();
  bucket->close();
  io.restart();
  io.run();
  node.stop();

  assert_false(extras.empty(), "poll reached pre-7.6 server");
  assert_true(extras.front().empty(), "pre-7.6 poll sent 0-byte extras");
}

void
simultaneous_brief_pushes_across_all_sessions_coalesce_to_single_fetch(
  [[maybe_unused]] context& ctx)
{
  loopback_kv_node node0{};
  loopback_kv_node node1{};
  loopback_kv_node node2{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port(), node2.port() };
  for (std::size_t i = 0; i < 3; ++i) {
    auto* n = (i == 0) ? &node0 : (i == 1 ? &node1 : &node2);
    n->set_supported_hello_features({ 0x0c, 0x1d, 0x1e, 0x1f });
    n->set_bootstrap_config(make_bucket_config_json(1, ports, i));
    n->set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(6, ports, i));
    n->start();
  }

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.config_poll_interval = 0ms;

  auto bucket = make_bucket(io, tls, node0.port(), options);
  std::atomic<std::int64_t> latest_rev{ 0 };
  bucket->on_configuration_update(
    std::make_shared<recording_config_listener>([&](const configuration& cfg) {
      if (cfg.rev.has_value()) {
        latest_rev.store(*cfg.rev, std::memory_order_release);
      }
    }));

  // Drive io_context on 2 threads to exercise concurrent push handlers under TSan.
  auto work = asio::make_work_guard(io);
  std::thread t1([&io]() {
    io.run();
  });
  std::thread t2([&io]() {
    io.run();
  });

  auto wait_for = [](auto&& pred, std::chrono::milliseconds budget) {
    const auto deadline = std::chrono::steady_clock::now() + budget;
    while (!pred() && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(5ms);
    }
    return pred();
  };

  std::mutex ec_mutex;
  std::error_code bootstrap_ec{};
  std::atomic<bool> bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    {
      const std::scoped_lock lock(ec_mutex);
      bootstrap_ec = ec;
    }
    bootstrapped.store(true, std::memory_order_release);
  });
  const bool all_connected = wait_for(
    [&]() {
      return bootstrapped.load(std::memory_order_acquire) &&
             bootstrapped_session_count(bucket) == 3;
    },
    scaled_budget(2s));

  bool applied_rev6{ false };
  if (all_connected) {
    node0.push_brief_16(1, 6, "default");
    node1.push_brief_16(1, 6, "default");
    node2.push_brief_16(1, 6, "default");

    applied_rev6 = wait_for(
      [&]() {
        return latest_rev.load(std::memory_order_acquire) == 6;
      },
      scaled_budget(2s));
    std::this_thread::sleep_for(50ms);
  }

  const auto total_polls = node0.poll_count() + node1.poll_count() + node2.poll_count();

  bucket->close();
  work.reset();
  t1.join();
  t2.join();
  node0.stop();
  node1.stop();
  node2.stop();

  assert_success(bootstrap_ec, "bootstrap succeeds");
  assert_true(all_connected, "all 3 sessions connected");
  assert_true(applied_rev6, "bucket applied rev 6 from coalesced multi-session brief pushes");
  assert_eq(total_polls, std::size_t{ 1 }, "three simultaneous brief pushes triggered one fetch");
}

void
not_found_on_first_candidate_followed_by_success_does_not_schedule_floor_followup(
  [[maybe_unused]] context& ctx)
{
  loopback_kv_node node0{};
  loopback_kv_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_supported_hello_features({ 0x0c, 0x1d, 0x1e, 0x1f });
  node1.set_supported_hello_features({ 0x0c, 0x1d, 0x1e, 0x1f });
  node0.set_bootstrap_config(make_bucket_config_json(1, ports, 0));
  node1.set_bootstrap_config(make_bucket_config_json(1, ports, 1));
  node0.set_poll_response(poll_behavior::respond_not_found);
  node1.set_poll_response(poll_behavior::respond_ok, make_bucket_config_json(3, ports, 1));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.config_poll_interval = 0ms; // periodic polling disabled
  options.config_poll_floor = 50ms;

  auto bucket = make_bucket(io, tls, node0.port(), options);
  std::atomic<std::int64_t> latest_rev{ 0 };
  bucket->on_configuration_update(
    std::make_shared<recording_config_listener>([&](const configuration& cfg) {
      if (cfg.rev.has_value()) {
        latest_rev.store(*cfg.rev, std::memory_order_release);
      }
    }));

  auto run_until = [&io](auto&& predicate, std::chrono::milliseconds budget) -> bool {
    const auto deadline = std::chrono::steady_clock::now() + budget;
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_for(10ms);
    }
    return predicate();
  };

  bool bootstrapped{ false };
  bucket->bootstrap([&](std::error_code ec, const configuration&) {
    assert_success(ec, "bootstrap succeeds");
    bootstrapped = true;
  });
  assert_true(run_until(
                [&]() {
                  return bootstrapped && bootstrapped_session_count(bucket) == 2;
                },
                scaled_budget(2s)),
              "both sessions connected");

  node0.push_brief_16(1, 3, "default");
  assert_true(run_until(
                [&]() {
                  return latest_rev.load(std::memory_order_acquire) == 3;
                },
                scaled_budget(2s)),
              "bucket applied rev 3 from surviving candidate");

  const auto polls_after_apply = node0.poll_count() + node1.poll_count();
  // Wait well past the 50 ms config_poll_floor to confirm no spurious follow-up poll fires.
  run_until(
    []() {
      return false;
    },
    140ms);
  const auto polls_after_wait = node0.poll_count() + node1.poll_count();

  bucket->close();
  io.restart();
  io.run();
  node0.stop();
  node1.stop();

  assert_eq(
    polls_after_wait,
    polls_after_apply,
    "not_found on candidate 0 followed by candidate 1 success schedules no floor follow-up");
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
      { CASE(poll_asks_the_next_session_after_another_number_of_vbuckets), {}, timeout::network },
      { CASE(another_number_of_vbuckets_does_not_shorten_the_poll_interval), {}, timeout::network },
      { CASE(poll_succeeds_with_current_or_older_config_of_another_number_of_vbuckets),
        {},
        timeout::network },
      { CASE(poll_succeeds_with_another_number_of_vbuckets_at_a_revision_that_the_bucket_has),
        {},
        timeout::network },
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
      { CASE(rebalance_forward_map_accelerates_poll_to_one_second_and_reverts), {}, timeout::slow },
      { CASE(bucket_fetch_timeout_clamps_to_one_to_five_seconds), {}, timeout::slow },
      { CASE(zero_config_poll_interval_disables_bucket_polling_but_applies_pushes),
        {},
        timeout::network },
      { CASE(config_poll_flushes_ahead_of_queued_kv_writes), {}, timeout::network },
      { CASE(config_poll_policy_handles_disable_rebalance_and_timeout_bounds),
        {},
        timeout::instant },
      { CASE(hello_requests_known_version_and_brief_push_features), {}, timeout::network },
      { CASE(known_version_poll_sends_revision_and_treats_empty_success_as_no_failover),
        {},
        timeout::network },
      { CASE(brief_push_publishes_intermediate_config_mid_pass_and_updates_known_version),
        {},
        timeout::network },
      { CASE(brief_push_handles_four_byte_extras_unknown_extras_retries_and_burst_coalescing),
        {},
        timeout::network },
      { CASE(pre_7_6_server_without_0x1d_0x1f_receives_full_configs_via_polling),
        {},
        timeout::network },
      { CASE(simultaneous_brief_pushes_across_all_sessions_coalesce_to_single_fetch),
        {},
        timeout::network },
      { CASE(not_found_on_first_candidate_followed_by_success_does_not_schedule_floor_followup),
        {},
        timeout::network },
    },
  };
}

} // namespace couchbase::test
