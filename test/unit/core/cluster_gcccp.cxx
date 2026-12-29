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

#include "core/cluster.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_options.hxx"
#include "core/diagnostics.hxx"
#include "core/io/dns_config.hxx"
#include "core/io/http_session_manager.hxx"
#include "core/origin.hxx"
#include "core/service_type.hxx"

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ip/udp.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/steady_timer.hpp>
#include <asio/write.hpp>
#include <spdlog/fmt/fmt.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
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

auto
make_gcccp_config_json(std::int64_t rev,
                       const std::vector<std::uint16_t>& kv_ports,
                       std::size_t this_index,
                       std::uint16_t query_port,
                       std::string_view cluster_name,
                       bool with_read_from_replica) -> std::string
{
  std::string nodes_json;
  for (std::size_t i = 0; i < kv_ports.size(); ++i) {
    if (i > 0) {
      nodes_json += ",";
    }
    nodes_json += fmt::format(R"({{"hostname":"127.0.0.1","services":{{"kv":{},"n1ql":{}}}{}}})",
                              kv_ports[i],
                              query_port,
                              i == this_index ? R"(,"thisNode":true)" : "");
  }
  const std::string caps_json =
    with_read_from_replica ? R"(,"clusterCapabilities":{"n1ql":["readFromReplica"]})" : "";
  return fmt::format(
    R"({{"revEpoch":1,"rev":{},"clusterName":"{}","clusterUUID":"uuid-{}","nodesExt":[{}]{}}})",
    rev,
    cluster_name,
    rev,
    nodes_json,
    caps_json);
}

void
send_mcbp_resp(asio::ip::tcp::socket& sock,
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
  asio::write(sock, asio::buffer(pkt), ec);
}

class gcccp_loopback_node
{
public:
  gcccp_loopback_node()
    : acceptor_{ io_, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 } }
    , port_{ acceptor_.local_endpoint().port() }
  {
  }

  ~gcccp_loopback_node()
  {
    stop();
  }

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  void set_bootstrap_config(std::string json)
  {
    const std::scoped_lock lock(mutex_);
    bootstrap_json_ = std::move(json);
  }

  void set_poll_config(std::string json, bool hang = false)
  {
    const std::scoped_lock lock(mutex_);
    poll_json_ = std::move(json);
    hang_on_poll_ = hang;
  }

  void set_poll_delay(std::chrono::milliseconds delay)
  {
    const std::scoped_lock lock(mutex_);
    poll_delay_ = delay;
  }

  void set_supported_hello_features(std::vector<std::uint16_t> features)
  {
    const std::scoped_lock lock(mutex_);
    supported_hello_features_ = std::move(features);
  }

  void set_poll_empty_ok(bool empty_ok)
  {
    const std::scoped_lock lock(mutex_);
    poll_empty_ok_ = empty_ok;
  }

  [[nodiscard]] auto recorded_gcccp_poll_extras() const -> std::vector<std::vector<std::uint8_t>>
  {
    const std::scoped_lock lock(mutex_);
    return recorded_gcccp_poll_extras_;
  }

  void push_brief_to_bucket_conns(std::int64_t epoch, std::int64_t rev, std::string key)
  {
    asio::post(io_, [this, epoch, rev, bname = std::move(key)]() {
      if (stopped_.load(std::memory_order_acquire)) {
        return;
      }
      const auto extlen = std::uint8_t{ 16 };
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
      for (const auto& [s, flags] : conn_sockets_) {
        if (s != nullptr && s->is_open() && flags != nullptr && flags->bucket_selected) {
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

  void push_brief_to_gcccp_conns(std::int64_t epoch, std::int64_t rev, std::string key)
  {
    asio::post(io_, [this, epoch, rev, key = std::move(key)]() {
      if (stopped_.load(std::memory_order_acquire)) {
        return;
      }
      const auto extlen = std::uint8_t{ 16 };
      const auto keylen = static_cast<std::uint16_t>(key.size());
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
      const auto write_u64 = [&](std::size_t off, std::uint64_t v) {
        for (std::size_t i = 0; i < 8; ++i) {
          pkt[off + i] = static_cast<std::uint8_t>((v >> (56U - i * 8U)) & 0xffU);
        }
      };
      write_u64(24, static_cast<std::uint64_t>(epoch));
      write_u64(32, static_cast<std::uint64_t>(rev));
      for (std::size_t i = 0; i < key.size(); ++i) {
        pkt[40 + i] = static_cast<std::uint8_t>(key[i]);
      }
      for (const auto& [sock, flags] : conn_sockets_) {
        if (sock != nullptr && sock->is_open() && flags != nullptr && !flags->bucket_selected) {
          std::error_code ec;
          asio::write(*sock, asio::buffer(pkt), ec);
        }
      }
    });
  }

  [[nodiscard]] auto bucket_poll_count() const -> std::size_t
  {
    return bucket_polls_.load(std::memory_order_acquire);
  }

  void set_on_poll(std::function<void()> cb)
  {
    const std::scoped_lock lock(mutex_);
    on_poll_ = std::move(cb);
  }

  void set_bucket_config(std::string json)
  {
    const std::scoped_lock lock(mutex_);
    bucket_json_ = std::move(json);
  }

  void set_bucket_poll_config(std::string json)
  {
    const std::scoped_lock lock(mutex_);
    bucket_poll_json_ = std::move(json);
  }

  void set_silent(bool silent)
  {
    silent_.store(silent, std::memory_order_release);
  }

  void hold_bootstrap_config(bool hold)
  {
    const std::scoped_lock lock(mutex_);
    hold_bootstrap_ = hold;
  }

  void release_bootstrap_config()
  {
    asio::post(io_, [this]() {
      std::vector<pending_bootstrap> to_release;
      std::string json;
      {
        const std::scoped_lock lock(mutex_);
        hold_bootstrap_ = false;
        to_release.swap(held_bootstraps_);
        json = bootstrap_json_;
      }
      for (auto& item : to_release) {
        if (!stopped_.load(std::memory_order_acquire) && item.sock->is_open()) {
          send_mcbp_resp(*item.sock, 0xb5, 0, item.opaque, json, 0x01);
          read_header(item.sock, std::move(item.conn));
        }
      }
    });
  }

  void drop_active_connections()
  {
    asio::post(io_, [this]() {
      for (const auto& s : sockets_) {
        if (s != nullptr) {
          std::error_code ec;
          s->shutdown(asio::ip::tcp::socket::shutdown_both, ec);
          s->close(ec);
        }
      }
      sockets_.clear();
    });
  }

  [[nodiscard]] auto bootstrap_waiting() const -> std::size_t
  {
    return bootstrap_waiting_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto accepted_count() const -> std::size_t
  {
    return accepted_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto poll_count() const -> std::size_t
  {
    return polls_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto closed_count() const -> std::size_t
  {
    return closed_.load(std::memory_order_acquire);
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
      conn_sockets_.clear();
      io_.stop();
    });
    if (io_thread_.joinable()) {
      io_thread_.join();
    }
  }

private:
  struct conn_flags {
    bool first_config_sent{ false };
    bool bucket_selected{ false };
  };

  struct pending_bootstrap {
    std::shared_ptr<asio::ip::tcp::socket> sock;
    std::shared_ptr<conn_flags> conn;
    std::uint32_t opaque{ 0 };
  };

  void do_accept()
  {
    auto sock = std::make_shared<asio::ip::tcp::socket>(io_);
    acceptor_.async_accept(*sock, [this, sock](std::error_code ec) {
      if (ec || stopped_.load(std::memory_order_acquire)) {
        return;
      }
      accepted_.fetch_add(1, std::memory_order_acq_rel);
      auto flags = std::make_shared<conn_flags>();
      sockets_.push_back(sock);
      conn_sockets_.emplace_back(sock, flags);
      if (!silent_.load(std::memory_order_acquire)) {
        read_header(sock, std::move(flags));
      }
      do_accept();
    });
  }

  void read_header(const std::shared_ptr<asio::ip::tcp::socket>& sock,
                   std::shared_ptr<conn_flags> conn)
  {
    auto hdr = std::make_shared<std::array<std::uint8_t, 24>>();
    asio::async_read(
      *sock,
      asio::buffer(*hdr),
      [this, sock, conn = std::move(conn), hdr](std::error_code ec, std::size_t) mutable {
        if (ec || stopped_.load(std::memory_order_acquire) ||
            silent_.load(std::memory_order_acquire)) {
          if (ec && !stopped_.load(std::memory_order_acquire)) {
            closed_.fetch_add(1, std::memory_order_acq_rel);
          }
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
        auto dispatch =
          [this, sock, conn, hdr, opcode, opaque](const std::vector<std::uint8_t>& body) mutable {
            if (silent_.load(std::memory_order_acquire)) {
              return;
            }
            const bool paused = handle_packet(sock, conn, *hdr, body, opcode, opaque);
            if (!paused && !stopped_.load(std::memory_order_acquire) && sock->is_open()) {
              read_header(sock, std::move(conn));
            }
          };
        if (bodylen > 0) {
          auto body = std::make_shared<std::vector<std::uint8_t>>(bodylen);
          asio::async_read(
            *sock,
            asio::buffer(*body),
            [body, dispatch = std::move(dispatch)](std::error_code bec, std::size_t) mutable {
              if (!bec) {
                dispatch(*body);
              }
            });
        } else {
          const std::vector<std::uint8_t> empty_body{};
          dispatch(empty_body);
        }
      });
  }

  auto handle_packet(const std::shared_ptr<asio::ip::tcp::socket>& sock,
                     const std::shared_ptr<conn_flags>& conn,
                     const std::array<std::uint8_t, 24>& hdr,
                     const std::vector<std::uint8_t>& body,
                     std::uint8_t opcode,
                     std::uint32_t opaque) -> bool
  {
    if (opcode == 0x1f) { // hello
      const auto keylen =
        static_cast<std::uint16_t>((static_cast<std::uint16_t>(hdr[2]) << 8U) | hdr[3]);
      std::string reply_features{};
      {
        const std::scoped_lock lock(mutex_);
        if (body.size() >= keylen) {
          for (std::size_t off = keylen; off + 1 < body.size(); off += 2) {
            const auto feat = static_cast<std::uint16_t>(
              (static_cast<std::uint16_t>(body[off]) << 8U) | body[off + 1]);
            if (std::find(supported_hello_features_.begin(),
                          supported_hello_features_.end(),
                          feat) != supported_hello_features_.end()) {
              reply_features.push_back(static_cast<char>((feat >> 8U) & 0xffU));
              reply_features.push_back(static_cast<char>(feat & 0xffU));
            }
          }
        }
      }
      send_mcbp_resp(*sock, opcode, 0, opaque, reply_features);
    } else if (opcode == 0x20) { // sasl_list_mechs
      send_mcbp_resp(*sock, opcode, 0, opaque, "PLAIN");
    } else if (opcode == 0x21) { // sasl_auth
      send_mcbp_resp(*sock, opcode, 0, opaque);
    } else if (opcode == 0x89) { // select_bucket
      conn->bucket_selected = true;
      send_mcbp_resp(*sock, opcode, 0, opaque);
    } else if (opcode == 0x0a) { // noop
      send_mcbp_resp(*sock, opcode, 0, opaque);
    } else if (opcode == 0xb5) { // get_cluster_config
      if (!conn->first_config_sent) {
        conn->first_config_sent = true;
        std::string json;
        {
          const std::scoped_lock lock(mutex_);
          if (!conn->bucket_selected && hold_bootstrap_) {
            held_bootstraps_.push_back(pending_bootstrap{ sock, conn, opaque });
            bootstrap_waiting_.fetch_add(1, std::memory_order_acq_rel);
            return true;
          }
          json = (conn->bucket_selected && !bucket_json_.empty()) ? bucket_json_ : bootstrap_json_;
        }
        send_mcbp_resp(*sock, opcode, 0, opaque, json, 0x01);
      } else {
        const std::uint8_t extlen = hdr[4];
        std::vector<std::uint8_t> extras{};
        if (extlen > 0 && body.size() >= extlen) {
          extras.assign(body.begin(), body.begin() + extlen);
        }
        polls_.fetch_add(1, std::memory_order_acq_rel);
        std::string json;
        bool empty_ok{ false };
        bool hang{ false };
        std::chrono::milliseconds delay{ 0 };
        std::function<void()> cb;
        {
          const std::scoped_lock lock(mutex_);
          if (!conn->bucket_selected) {
            recorded_gcccp_poll_extras_.push_back(std::move(extras));
            empty_ok = poll_empty_ok_;
            json = poll_json_.empty() ? bootstrap_json_ : poll_json_;
          } else {
            bucket_polls_.fetch_add(1, std::memory_order_acq_rel);
            if (!bucket_poll_json_.empty()) {
              json = bucket_poll_json_;
            } else {
              json = !bucket_json_.empty() ? bucket_json_ : bootstrap_json_;
            }
          }
          hang = hang_on_poll_;
          delay = poll_delay_;
          cb = on_poll_;
        }
        if (cb) {
          cb();
        }
        if (!hang) {
          if (delay > 0ms) {
            auto timer = std::make_shared<asio::steady_timer>(io_);
            timer->expires_after(delay);
            timer->async_wait([this, timer, sock, opcode, opaque, empty_ok, json = std::move(json)](
                                std::error_code ec) {
              if (!ec && !stopped_.load(std::memory_order_acquire) && sock->is_open()) {
                if (empty_ok) {
                  send_mcbp_resp(*sock, opcode, 0, opaque, {}, 0x00);
                } else {
                  send_mcbp_resp(*sock, opcode, 0, opaque, json, 0x01);
                }
              }
            });
          } else if (empty_ok) {
            send_mcbp_resp(*sock, opcode, 0, opaque, {}, 0x00);
          } else {
            send_mcbp_resp(*sock, opcode, 0, opaque, json, 0x01);
          }
        }
      }
    }
    return false;
  }

  asio::io_context io_{};
  asio::ip::tcp::acceptor acceptor_;
  std::uint16_t port_;
  std::atomic_bool stopped_{ false };
  std::atomic_bool silent_{ false };
  std::atomic<std::size_t> accepted_{ 0 };
  std::atomic<std::size_t> polls_{ 0 };
  std::atomic<std::size_t> bucket_polls_{ 0 };
  std::atomic<std::size_t> closed_{ 0 };
  std::atomic<std::size_t> bootstrap_waiting_{ 0 };
  mutable std::mutex mutex_{};
  std::vector<std::uint16_t> supported_hello_features_{};
  std::vector<std::vector<std::uint8_t>> recorded_gcccp_poll_extras_{};
  bool poll_empty_ok_{ false };
  std::string bootstrap_json_{};
  std::string poll_json_{};
  std::string bucket_json_{};
  std::string bucket_poll_json_{};
  bool hang_on_poll_{ false };
  std::chrono::milliseconds poll_delay_{ 0 };
  bool hold_bootstrap_{ false };
  std::vector<pending_bootstrap> held_bootstraps_{};
  std::function<void()> on_poll_{};
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> sockets_{};
  std::vector<std::pair<std::shared_ptr<asio::ip::tcp::socket>, std::shared_ptr<conn_flags>>>
    conn_sockets_{};
  std::thread io_thread_{};
};

// Ensures cluster::close() and io_thread.join() run even if an assertion throws.
struct cluster_io_guard {
  couchbase::core::cluster& cluster;
  std::thread& io_thread;
  bool closed{ false };

  void close_now()
  {
    if (closed) {
      return;
    }
    closed = true;
    std::promise<void> close_promise;
    cluster.close([&]() {
      close_promise.set_value();
    });
    close_promise.get_future().get();
    if (io_thread.joinable()) {
      io_thread.join();
    }
  }

  ~cluster_io_guard()
  {
    close_now();
  }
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

template<typename Predicate>
auto
wait_until(Predicate&& pred, std::chrono::milliseconds budget = 10s) -> bool
{
  const auto deadline = std::chrono::steady_clock::now() + scaled_budget(budget);
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) {
      return true;
    }
    std::this_thread::sleep_for(10ms);
  }
  return pred();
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
        std::vector<std::uint8_t> resp(buf_.begin(),
                                       buf_.begin() + static_cast<std::ptrdiff_t>(len));
        resp[2] = 0x81;
        resp[3] = 0x80;
        resp[6] = 0x00;
        resp[7] = 0x01;
        resp[8] = 0x00;
        resp[9] = 0x00;
        resp[10] = 0x00;
        resp[11] = 0x00;

        std::string host;
        std::uint16_t port = 0;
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
        resp.push_back(0x21);
        resp.push_back(0x00);
        resp.push_back(0x01);
        resp.push_back(0x00);
        resp.push_back(0x00);
        resp.push_back(0x00);
        resp.push_back(0x3c);
        resp.push_back(static_cast<std::uint8_t>((rdlength >> 8U) & 0xffU));
        resp.push_back(static_cast<std::uint8_t>(rdlength & 0xffU));
        resp.push_back(0x00);
        resp.push_back(0x00);
        resp.push_back(0x00);
        resp.push_back(0x00);
        resp.push_back(static_cast<std::uint8_t>((port >> 8U) & 0xffU));
        resp.push_back(static_cast<std::uint8_t>(port & 0xffU));
        resp.insert(resp.end(), target_wire.begin(), target_wire.end());

        std::error_code send_ec;
        socket_.send_to(asio::buffer(resp), remote_, 0, send_ec);
        if (!stopped_.load(std::memory_order_acquire)) {
          do_receive();
        }
      });
  }

  asio::io_context io_{};
  asio::ip::udp::socket socket_;
  std::uint16_t port_;
  std::mutex target_mutex_{};
  std::string target_host_;
  std::uint16_t target_port_;
  std::atomic_bool stopped_{ false };
  std::array<std::uint8_t, 512> buf_{};
  asio::ip::udp::endpoint remote_{};
  std::thread thread_{};
};

auto
make_bucket_config_json(std::int64_t rev,
                        const std::vector<std::uint16_t>& kv_ports,
                        std::size_t this_index,
                        std::string_view bucket_name) -> std::string
{
  std::string nodes_json;
  for (std::size_t i = 0; i < kv_ports.size(); ++i) {
    if (i > 0) {
      nodes_json += ",";
    }
    nodes_json += fmt::format(R"({{"hostname":"127.0.0.1","services":{{"kv":{}}}{}}})",
                              kv_ports[i],
                              i == this_index ? R"(,"thisNode":true)" : "");
  }
  return fmt::format(
    R"({{"revEpoch":1,"rev":{},"name":"{}","nodeLocator":"vbucket","nodesExt":[{}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}}})",
    rev,
    bucket_name,
    nodes_json);
}

void
disconnecting_bootstrap_node_fails_over_gcccp_and_reports_in_ping_and_diagnostics(
  [[maybe_unused]] context& ctx)
{
  gcccp_loopback_node node0{};
  gcccp_loopback_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_bootstrap_config(make_gcccp_config_json(1, ports, 0, 8093, "c1", false));
  node1.set_bootstrap_config(make_gcccp_config_json(2, ports, 1, 18093, "c2", true));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.config_poll_interval = 10s;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 5s;
  options.connect_timeout = 5s;

  std::promise<std::error_code> open_promise;
  cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
               [&](std::error_code ec) {
                 open_promise.set_value(ec);
               });
  assert_success(open_promise.get_future().get(), "bucket-less cluster opens on node0");
  assert_eq(node0.accepted_count(), std::size_t{ 1 }, "initial session connected to node0");

  // Shut down node0 completely; GCCCP must fail over to surviving node1.
  node0.stop();

  const auto mgr_result = cluster.http_session_manager();
  assert_success(mgr_result.first, "http_session_manager is available");
  const auto mgr = mgr_result.second;

  const bool failed_over = wait_until([&]() {
    return node1.accepted_count() >= 1 &&
           mgr->configuration_capabilities().supports_read_from_replica();
  });
  assert_true(failed_over, "GCCCP failed over to node1 and applied rev 2 cluster config");
  assert_eq(mgr->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 18093 },
            "http_session_manager updated endpoints from replacement GCCCP session");

  // Cluster diagnostics() must report the replacement node1 KV session.
  std::promise<couchbase::core::diag::diagnostics_result> diag_promise;
  cluster.diagnostics("report-1", [&](couchbase::core::diag::diagnostics_result res) {
    diag_promise.set_value(std::move(res));
  });
  const auto diag_res = diag_promise.get_future().get();
  const auto kv_diag_it = diag_res.services.find(service_type::key_value);
  assert_true(kv_diag_it != diag_res.services.end() && !kv_diag_it->second.empty(),
              "diagnostics reports replacement GCCCP KV endpoint");
  assert_eq(kv_diag_it->second.front().remote,
            fmt::format("127.0.0.1:{}", node1.port()),
            "diagnostics remote matches surviving node1");

  // Cluster ping() must also report the replacement node1 KV session as ok.
  std::promise<couchbase::core::diag::ping_result> ping_promise;
  cluster.ping("ping-1",
               std::nullopt,
               std::set<service_type>{ service_type::key_value },
               5s,
               [&](couchbase::core::diag::ping_result res) {
                 ping_promise.set_value(std::move(res));
               });
  const auto ping_res = ping_promise.get_future().get();
  const auto kv_ping_it = ping_res.services.find(service_type::key_value);
  assert_true(kv_ping_it != ping_res.services.end() && !kv_ping_it->second.empty(),
              "ping reports replacement GCCCP KV endpoint");
  assert_true(kv_ping_it->second.front().state == couchbase::core::diag::ping_state::ok,
              "replacement GCCCP KV endpoint pings ok");

  io_guard.close_now();
  node1.stop();
}

void
bucketless_cluster_periodic_polling_updates_endpoints_and_capabilities(
  [[maybe_unused]] context& ctx)
{
  gcccp_loopback_node node0{};
  const std::vector<std::uint16_t> ports{ node0.port() };
  node0.set_bootstrap_config(make_gcccp_config_json(1, ports, 0, 8093, "old-name", false));
  node0.set_poll_config(make_gcccp_config_json(2, ports, 0, 18093, "new-name", true));
  node0.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.config_poll_interval = 60ms;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 5s;

  std::promise<std::error_code> open_promise;
  cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
               [&](std::error_code ec) {
                 open_promise.set_value(ec);
               });
  assert_success(open_promise.get_future().get(), "bucket-less cluster opens");

  const auto mgr_result = cluster.http_session_manager();
  assert_success(mgr_result.first, "http_session_manager is available");
  const auto mgr = mgr_result.second;

  const bool updated = wait_until([&]() {
    return node0.poll_count() >= 1 &&
           mgr->configuration_capabilities().supports_read_from_replica() &&
           mgr->configuration().config.nodes.at(0).services_plain.query.value_or(0) == 18093;
  });
  assert_true(updated,
              "periodic GCCCP polling delivered updated endpoints and capabilities without pushes");

  io_guard.close_now();
  node0.stop();
}

void
hung_gcccp_poll_times_out_and_fails_over_to_surviving_node([[maybe_unused]] context& ctx)
{
  gcccp_loopback_node node0{};
  gcccp_loopback_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_bootstrap_config(make_gcccp_config_json(1, ports, 0, 8093, "c1", false));
  node0.set_poll_config({}, /* hang */ true);
  node1.set_bootstrap_config(make_gcccp_config_json(2, ports, 1, 18094, "c2", true));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.config_poll_interval = 60ms;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 500ms;

  std::promise<std::error_code> open_promise;
  cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
               [&](std::error_code ec) {
                 open_promise.set_value(ec);
               });
  assert_success(open_promise.get_future().get(), "bucket-less cluster opens on node0");

  const auto mgr_result = cluster.http_session_manager();
  assert_success(mgr_result.first, "http_session_manager is available");
  const auto mgr = mgr_result.second;

  const bool failed_over = wait_until([&]() {
    return node0.poll_count() >= 1 && node1.accepted_count() >= 1 &&
           mgr->configuration().config.nodes.at(0).services_plain.query.value_or(0) == 18094;
  });
  assert_true(failed_over, "hung GCCCP poll timed out and failed over to surviving node1");

  io_guard.close_now();
  node0.stop();
  node1.stop();
}

void
cluster_close_stops_in_flight_gcccp_poll_cleanly([[maybe_unused]] context& ctx)
{
  gcccp_loopback_node node0{};
  const std::vector<std::uint16_t> ports{ node0.port() };
  node0.set_bootstrap_config(make_gcccp_config_json(1, ports, 0, 8093, "c1", false));
  std::atomic_bool poll_in_flight{ false };
  node0.set_poll_config({}, /* hang */ true);
  node0.set_on_poll([&]() {
    poll_in_flight.store(true, std::memory_order_release);
  });
  node0.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.config_poll_interval = 50ms;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 10s;

  std::promise<std::error_code> open_promise;
  cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
               [&](std::error_code ec) {
                 open_promise.set_value(ec);
               });
  assert_success(open_promise.get_future().get(), "cluster opens");

  assert_true(wait_until([&]() {
                return poll_in_flight.load(std::memory_order_acquire);
              }),
              "in-flight GCCCP poll reached server");

  const auto close_start = std::chrono::steady_clock::now();
  io_guard.close_now();
  const auto close_elapsed = std::chrono::steady_clock::now() - close_start;

  assert_true(close_elapsed < 2s, "close() stopped while a hung GCCCP poll was in flight");

  // Verify close() cancels an armed long poll timer immediately.
  asio::io_context io_long{};
  couchbase::core::cluster cluster_long{ io_long };
  std::thread io_long_thread([&io_long]() {
    io_long.run();
  });
  cluster_io_guard io_long_guard{ cluster_long, io_long_thread };

  couchbase::core::cluster_options long_options{};
  long_options.enable_tls = false;
  long_options.enable_dns_srv = false;
  long_options.config_poll_interval = 10s;
  long_options.config_poll_floor = 10s;

  std::promise<std::error_code> open_long_promise;
  cluster_long.open(
    couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), long_options },
    [&](std::error_code ec) {
      open_long_promise.set_value(ec);
    });
  assert_success(open_long_promise.get_future().get(), "second cluster opens");

  const auto long_close_start = std::chrono::steady_clock::now();
  io_long_guard.close_now();
  const auto long_close_elapsed = std::chrono::steady_clock::now() - long_close_start;

  assert_true(long_close_elapsed < 2s, "close() cancelled armed 10s GCCCP poll timer promptly");
  node0.stop();
}

void
update_credentials_on_open_cluster_does_not_deadlock([[maybe_unused]] context& ctx)
{
  gcccp_loopback_node node0{};
  const std::vector<std::uint16_t> ports{ node0.port() };
  node0.set_bootstrap_config(make_gcccp_config_json(1, ports, 0, 8093, "c1", false));
  node0.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.config_poll_interval = 10s;
  options.config_poll_floor = 50ms;

  std::promise<std::error_code> open_promise;
  cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
               [&](std::error_code ec) {
                 open_promise.set_value(ec);
               });
  assert_success(open_promise.get_future().get(), "cluster opens");

  auto updated = make_credentials();
  updated.password = "new-pass";
  assert_success(cluster.update_credentials(std::move(updated)).ec,
                 "update_credentials succeeds without self-deadlock");

  io_guard.close_now();
  node0.stop();
}

void
gcccp_poll_during_srv_rebootstrap_does_not_dial_or_replace_recovered_session(
  [[maybe_unused]] context& ctx)
{
  gcccp_loopback_node old_node{};
  gcccp_loopback_node new_node{};
  old_node.set_bootstrap_config(
    make_gcccp_config_json(50, { old_node.port() }, 0, 8093, "old", false));
  new_node.set_bootstrap_config(
    make_gcccp_config_json(1, { new_node.port() }, 0, 18093, "new", false));
  old_node.start();
  new_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", old_node.port() };
  dns.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  const auto boot_timeout = scaled_budget(500ms);
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = true;
  options.dns_config =
    couchbase::core::io::dns::dns_config{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
  options.bootstrap_timeout = boot_timeout;
  options.connect_timeout = boot_timeout;
  options.config_poll_interval = 50ms;
  options.config_poll_floor = 50ms;

  std::promise<std::error_code> open_promise;
  cluster.open(
    couchbase::core::origin{ make_credentials(), "cluster.test.local", "11210", options },
    [&](std::error_code ec) {
      open_promise.set_value(ec);
    });
  assert_success(open_promise.get_future().get(), "bucket-less cluster opens via DNS SRV");

  const auto mgr_result = cluster.http_session_manager();
  assert_success(mgr_result.first, "http_session_manager is available");
  const auto mgr = mgr_result.second;
  assert_eq(mgr->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 8093 },
            "initial query endpoint points to old_node");

  // Point SRV to new_node, pause new_node's bootstrap response, and silence old_node so failover
  // triggers SRV rebootstrap while session_ is empty.
  dns.set_target("127.0.0.1", new_node.port());
  new_node.hold_bootstrap_config(true);
  old_node.set_silent(true);
  old_node.drop_active_connections();

  assert_true(wait_until([&]() {
                return new_node.bootstrap_waiting() >= 1;
              }),
              "SRV rebootstrap reached new_node and is in flight");

  // Make old_node responsive again while rebootstrap_session_ is in flight and let multiple 50ms
  // GCCCP poll ticks fire. The poll timer must not start a competing dial against old_node.
  const auto old_accepts_before = old_node.accepted_count();
  old_node.set_silent(false);
  std::this_thread::sleep_for(150ms);

  new_node.release_bootstrap_config();

  const bool switched = wait_until([&]() {
    const auto nodes = mgr->configuration().config.nodes;
    return !nodes.empty() && nodes.at(0).services_plain.query.value_or(0) == 18093;
  });
  assert_true(switched, "SRV rebootstrap installed new_node endpoints");

  std::this_thread::sleep_for(150ms);
  assert_eq(old_node.accepted_count(),
            old_accepts_before,
            "GCCCP poll timer did not dial old_node while SRV rebootstrap was in flight");
  assert_eq(mgr->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 18093 },
            "recovered new_node session was not replaced by higher-rev old_node");

  io_guard.close_now();
  dns.stop();
  old_node.stop();
  new_node.stop();
}

void
open_bucket_uses_cluster_config_when_gcccp_session_is_absent([[maybe_unused]] context& ctx)
{
  gcccp_loopback_node node0{};
  gcccp_loopback_node node1{};
  const std::vector<std::uint16_t> initial_ports{ node0.port(), node1.port() };
  const std::vector<std::uint16_t> migrated_ports{ node1.port() };

  node0.set_bootstrap_config(make_gcccp_config_json(1, initial_ports, 0, 8093, "c1", false));
  node0.set_bucket_config(make_bucket_config_json(1, initial_ports, 0, "bucket_a"));
  node0.set_bucket_poll_config(make_bucket_config_json(2, migrated_ports, 0, "bucket_a"));

  node1.set_bootstrap_config(make_gcccp_config_json(2, migrated_ports, 0, 18093, "c1", false));
  node1.set_bucket_config(make_bucket_config_json(2, migrated_ports, 0, "bucket_b"));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.config_poll_interval = 50ms;
  options.config_poll_floor = 50ms;
  options.bootstrap_timeout = scaled_budget(2s);
  options.connect_timeout = scaled_budget(1s);

  std::promise<std::error_code> open_promise;
  cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
               [&](std::error_code ec) {
                 open_promise.set_value(ec);
               });
  assert_success(open_promise.get_future().get(), "cluster opens on initial seed node0");

  {
    std::promise<std::error_code> bucket_a_promise;
    cluster.open_bucket("bucket_a", [&](std::error_code ec) {
      bucket_a_promise.set_value(ec);
    });
    assert_success(bucket_a_promise.get_future().get(), "first bucket opens");
  }

  const auto mgr_result = cluster.http_session_manager();
  assert_success(mgr_result.first, "http_session_manager is available");
  const auto mgr = mgr_result.second;

  // Wait for bucket_a to poll rev 2 (node1 only), updating cluster_config_.
  assert_true(wait_until([&]() {
                const auto nodes = mgr->configuration().config.nodes;
                return nodes.size() == 1 &&
                       nodes.at(0).services_plain.key_value.value_or(0) == node1.port();
              }),
              "cluster_config_ updated to migrated topology listing node1");

  // Hold node1's GCCCP bootstrap while shutting down node0 so session_ stays absent while
  // bucket_b opens; bucket_b still bootstraps via cluster_config_ even without a live GCCCP
  // session.
  node1.hold_bootstrap_config(true);
  node0.stop();
  const auto node0_remote = fmt::format("127.0.0.1:{}", node0.port());
  assert_true(wait_until([&]() {
                if (node1.bootstrap_waiting() < 1) {
                  return false;
                }
                std::promise<couchbase::core::diag::diagnostics_result> diag_p;
                cluster.diagnostics({}, [&](couchbase::core::diag::diagnostics_result&& res) {
                  diag_p.set_value(std::move(res));
                });
                const auto diag = diag_p.get_future().get();
                const auto kv_it = diag.services.find(service_type::key_value);
                if (kv_it == diag.services.end()) {
                  return true;
                }
                for (const auto& ep : kv_it->second) {
                  if (ep.remote == node0_remote) {
                    return false;
                  }
                }
                return true;
              }),
              "lost GCCCP session on dead seed node0 is removed and failover dials node1");

  {
    std::promise<std::error_code> bucket_b_promise;
    cluster.open_bucket("bucket_b", [&](std::error_code ec) {
      bucket_b_promise.set_value(ec);
    });
    assert_success(
      bucket_b_promise.get_future().get(),
      "second bucket opens via cluster_config_ even with dead seed and no GCCCP session");
  }

  node1.release_bootstrap_config();
  const auto node1_remote = fmt::format("127.0.0.1:{}", node1.port());
  assert_true(wait_until([&]() {
                std::promise<couchbase::core::diag::diagnostics_result> diag_p;
                cluster.diagnostics({}, [&](couchbase::core::diag::diagnostics_result&& res) {
                  diag_p.set_value(std::move(res));
                });
                const auto diag = diag_p.get_future().get();
                const auto kv_it = diag.services.find(service_type::key_value);
                if (kv_it == diag.services.end()) {
                  return false;
                }
                for (const auto& ep : kv_it->second) {
                  if (!ep.bucket.has_value() && ep.remote == node1_remote) {
                    return true;
                  }
                }
                return false;
              }),
              "replacement GCCCP session attaches to node1 once bootstrap completes");

  io_guard.close_now();
  node1.stop();
}

void
concurrent_open_bucket_and_update_credentials_do_not_deadlock([[maybe_unused]] context& ctx)
{
  gcccp_loopback_node node0{};
  const std::vector<std::uint16_t> ports{ node0.port() };
  node0.set_bootstrap_config(make_gcccp_config_json(1, ports, 0, 8093, "c1", false));
  node0.set_bucket_config(make_bucket_config_json(1, ports, 0, "default"));
  node0.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.config_poll_interval = 10s;
  options.config_poll_floor = 50ms;
  options.bootstrap_timeout = scaled_budget(2s);
  options.connect_timeout = scaled_budget(1s);

  std::promise<std::error_code> open_promise;
  cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
               [&](std::error_code ec) {
                 open_promise.set_value(ec);
               });
  assert_success(open_promise.get_future().get(), "cluster opens");

  std::atomic_bool done{ false };
  std::atomic_bool rotator_failed{ false };
  std::thread rotator([&]() {
    for (int i = 0; i < 32 && !done.load(std::memory_order_acquire); ++i) {
      auto creds = make_credentials();
      creds.password = fmt::format("pass-{}", i);
      if (cluster.update_credentials(std::move(creds)).ec) {
        rotator_failed.store(true, std::memory_order_release);
        break;
      }
    }
  });
  struct thread_join_guard {
    std::atomic_bool& done;
    std::thread& thread;
    ~thread_join_guard()
    {
      done.store(true, std::memory_order_release);
      if (thread.joinable()) {
        thread.join();
      }
    }
  } rotator_guard{ done, rotator };

  for (int i = 0; i < 8; ++i) {
    std::promise<std::error_code> bucket_promise;
    cluster.open_bucket(fmt::format("bucket_{}", i), [&](std::error_code ec) {
      bucket_promise.set_value(ec);
    });
    assert_success(bucket_promise.get_future().get(), "concurrent open_bucket succeeds");
  }

  done.store(true, std::memory_order_release);
  rotator.join();
  assert_true(!rotator_failed.load(std::memory_order_acquire),
              "concurrent update_credentials calls succeeded");

  io_guard.close_now();
  node0.stop();
}

auto
make_external_gcccp_config_json(std::int64_t rev,
                                const std::vector<std::uint16_t>& external_kv_ports,
                                std::uint16_t external_query_port,
                                bool with_read_from_replica) -> std::string
{
  std::string nodes_json;
  for (std::size_t i = 0; i < external_kv_ports.size(); ++i) {
    if (i > 0) {
      nodes_json += ",";
    }
    nodes_json += fmt::format(
      R"({{"hostname":"node{}.internal","services":{{"kv":11210,"n1ql":8093}},)"
      R"("alternateAddresses":{{"external":{{"hostname":"127.0.0.1","ports":{{"kv":{},"n1ql":{}}}}}}}}})",
      i,
      external_kv_ports[i],
      external_query_port);
  }
  const std::string caps_json =
    with_read_from_replica ? R"(,"clusterCapabilities":{"n1ql":["readFromReplica"]})" : "";
  return fmt::format(
    R"({{"revEpoch":1,"rev":{},"clusterName":"ext","clusterUUID":"ext-{}","nodesExt":[{}]{}}})",
    rev,
    rev,
    nodes_json,
    caps_json);
}

void
gcccp_polling_and_failover_continue_while_bucket_is_open([[maybe_unused]] context& ctx)
{
  gcccp_loopback_node node0{};
  gcccp_loopback_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_bootstrap_config(make_gcccp_config_json(1, ports, 0, 8093, "c1", false));
  node0.set_bucket_config(make_bucket_config_json(1, ports, 0, "default"));
  node0.set_bucket_poll_config(make_bucket_config_json(1, ports, 0, "default"));

  node1.set_bootstrap_config(make_gcccp_config_json(3, ports, 1, 28093, "c3", true));
  node1.set_bucket_config(make_bucket_config_json(1, ports, 1, "default"));
  node1.set_bucket_poll_config(make_bucket_config_json(1, ports, 1, "default"));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.config_poll_interval = 60ms;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 5s;
  options.connect_timeout = 5s;

  std::promise<std::error_code> open_promise;
  cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
               [&](std::error_code ec) {
                 open_promise.set_value(ec);
               });
  assert_success(open_promise.get_future().get(), "cluster opens on node0");

  {
    std::promise<std::error_code> bucket_promise;
    cluster.open_bucket("default", [&](std::error_code ec) {
      bucket_promise.set_value(ec);
    });
    assert_success(bucket_promise.get_future().get(), "bucket opens");
  }

  const auto mgr_result = cluster.http_session_manager();
  assert_success(mgr_result.first, "http_session_manager is available");
  const auto mgr = mgr_result.second;

  // Publish rev 2 only after the bucket is open so a pre-bucket poll cannot satisfy the assertion.
  node0.set_poll_config(make_gcccp_config_json(2, ports, 0, 18093, "c2", true));

  // Bucket configs stay pinned at rev 1, so rev 2 can arrive only through cluster GCCCP polling.
  const bool polled_with_bucket_open = wait_until([&]() {
    const auto nodes = mgr->configuration().config.nodes;
    return !nodes.empty() && nodes.at(0).services_plain.query.value_or(0) == 18093 &&
           mgr->configuration_capabilities().supports_read_from_replica();
  });
  assert_true(
    polled_with_bucket_open,
    "GCCCP periodic polling updates HTTP endpoints and capabilities while bucket is open");

  // Shut down node0 while the bucket remains open; cluster GCCCP must fail over to node1.
  node0.stop();
  const auto node1_remote = fmt::format("127.0.0.1:{}", node1.port());
  const bool failed_over_with_bucket_open = wait_until([&]() {
    const auto nodes = mgr->configuration().config.nodes;
    if (nodes.empty() || nodes.at(0).services_plain.query.value_or(0) != 28093) {
      return false;
    }
    std::promise<couchbase::core::diag::diagnostics_result> diag_p;
    cluster.diagnostics({}, [&](couchbase::core::diag::diagnostics_result&& res) {
      diag_p.set_value(std::move(res));
    });
    const auto diag = diag_p.get_future().get();
    const auto kv_it = diag.services.find(service_type::key_value);
    if (kv_it == diag.services.end()) {
      return false;
    }
    for (const auto& ep : kv_it->second) {
      if (!ep.bucket.has_value() && ep.remote == node1_remote) {
        return true;
      }
    }
    return false;
  });
  assert_true(failed_over_with_bucket_open,
              "GCCCP session fails over to surviving node1 while bucket is open");

  io_guard.close_now();
  node1.stop();
}

void
default_network_prunes_non_config_seed_and_moves_gcccp_to_config_node([[maybe_unused]] context& ctx)
{
  gcccp_loopback_node seed_node{};
  gcccp_loopback_node config_node{};
  const std::vector<std::uint16_t> config_ports{ config_node.port() };
  seed_node.set_bootstrap_config(make_gcccp_config_json(1, config_ports, 0, 8093, "c1", false));
  config_node.set_bootstrap_config(make_gcccp_config_json(1, config_ports, 0, 8093, "c1", false));
  config_node.set_poll_config(make_gcccp_config_json(2, config_ports, 0, 18093, "c2", true));
  config_node.hold_bootstrap_config(true);
  seed_node.start();
  config_node.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.network = "default";
  options.config_poll_interval = 60ms;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 5s;
  options.connect_timeout = 5s;

  std::promise<std::error_code> open_promise;
  cluster.open(
    couchbase::core::origin{ make_credentials(), "127.0.0.1", seed_node.port(), options },
    [&](std::error_code ec) {
      open_promise.set_value(ec);
    });
  assert_success(open_promise.get_future().get(), "cluster opens via non-config default seed");

  const auto config_remote = fmt::format("127.0.0.1:{}", config_node.port());

  const auto [origin_ec, current_origin] = cluster.origin();
  assert_success(origin_ec, "origin is available");
  const auto origin_addrs = current_origin.get_node_addresses();
  assert_eq(origin_addrs.size(), std::size_t{ 1 }, "origin holds only config KV node");
  assert_eq(origin_addrs.at(0), config_remote, "non-config seed pruned from origin on default");

  // ping() and diagnostics() work immediately after open() while replacement GCCCP connects.
  assert_true(wait_until([&]() {
                return config_node.bootstrap_waiting() >= 1;
              }),
              "replacement GCCCP bootstrap started asynchronously against config_node");
  {
    std::promise<couchbase::core::diag::ping_result> ping_p;
    cluster.ping("ping-open",
                 std::nullopt,
                 std::set<service_type>{ service_type::key_value },
                 5s,
                 [&](couchbase::core::diag::ping_result res) {
                   ping_p.set_value(std::move(res));
                 });
    const auto ping_res = ping_p.get_future().get();
    const auto kv_ping = ping_res.services.find(service_type::key_value);
    assert_true(kv_ping != ping_res.services.end() && !kv_ping->second.empty() &&
                  kv_ping->second.front().state == couchbase::core::diag::ping_state::ok,
                "ping reports KV ok right after open while replacement GCCCP connects");
  }
  std::this_thread::sleep_for(120ms);
  assert_eq(seed_node.poll_count(),
            std::size_t{ 0 },
            "non-config seed is not polled while replacement GCCCP connects");

  config_node.release_bootstrap_config();

  const auto mgr_result = cluster.http_session_manager();
  assert_success(mgr_result.first, "http_session_manager is available");
  const auto mgr = mgr_result.second;

  const bool moved_to_config_node = wait_until([&]() {
    if (config_node.accepted_count() < 1 || config_node.poll_count() < 1 ||
        seed_node.closed_count() < 1) {
      return false;
    }
    const auto nodes = mgr->configuration().config.nodes;
    if (nodes.empty() || nodes.at(0).services_plain.query.value_or(0) != 18093) {
      return false;
    }
    std::promise<couchbase::core::diag::diagnostics_result> diag_p;
    cluster.diagnostics({}, [&](couchbase::core::diag::diagnostics_result&& res) {
      diag_p.set_value(std::move(res));
    });
    const auto diag = diag_p.get_future().get();
    const auto kv_it = diag.services.find(service_type::key_value);
    if (kv_it == diag.services.end() || kv_it->second.size() != 1) {
      return false;
    }
    return kv_it->second.front().remote == config_remote;
  });
  assert_true(moved_to_config_node,
              "initial_session closed seed connection and moved GCCCP polling to config_node");
  assert_eq(seed_node.poll_count(), std::size_t{ 0 }, "non-config seed was never polled");

  // Dropping config_node must reconnect to config_node and never redial the pruned seed.
  const auto config_accepts_before = config_node.accepted_count();
  config_node.drop_active_connections();
  assert_true(wait_until([&]() {
                return config_node.accepted_count() > config_accepts_before;
              }),
              "GCCCP reconnected to config_node");
  assert_eq(seed_node.accepted_count(),
            std::size_t{ 1 },
            "failover did not redial pruned default-network seed");

  io_guard.close_now();
  seed_node.stop();
  config_node.stop();
}

void
external_network_moves_gcccp_off_private_link_seed_port_to_config_node(
  [[maybe_unused]] context& ctx)
{
  gcccp_loopback_node seed_node{};
  gcccp_loopback_node node1{};
  gcccp_loopback_node node2{};
  const std::vector<std::uint16_t> ext_ports{ node1.port(), node2.port() };
  seed_node.set_bootstrap_config(make_external_gcccp_config_json(1, ext_ports, 8093, false));
  node1.set_bootstrap_config(make_external_gcccp_config_json(1, ext_ports, 8093, false));
  node1.set_poll_config(make_external_gcccp_config_json(2, ext_ports, 18093, true));
  node2.set_bootstrap_config(make_external_gcccp_config_json(1, ext_ports, 8093, false));
  node2.set_poll_config(make_external_gcccp_config_json(2, ext_ports, 18093, true));
  seed_node.start();
  node1.start();
  node2.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.network = "external";
  options.config_poll_interval = 60ms;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 5s;
  options.connect_timeout = 5s;

  std::promise<std::error_code> open_promise;
  cluster.open(
    couchbase::core::origin{ make_credentials(), "127.0.0.1", seed_node.port(), options },
    [&](std::error_code ec) {
      open_promise.set_value(ec);
    });
  assert_success(open_promise.get_future().get(), "cluster opens via external seed port");

  const auto node1_remote = fmt::format("127.0.0.1:{}", node1.port());
  const auto node2_remote = fmt::format("127.0.0.1:{}", node2.port());
  const std::set<std::string> expected_addrs{ node1_remote, node2_remote };

  const auto [origin_ec, current_origin] = cluster.origin();
  assert_success(origin_ec, "origin is available");
  const auto origin_addrs = current_origin.get_node_addresses();
  const std::set<std::string> actual_addrs(origin_addrs.begin(), origin_addrs.end());
  assert_eq(actual_addrs, expected_addrs, "origin holds only external config KV nodes");

  const auto mgr_result = cluster.http_session_manager();
  assert_success(mgr_result.first, "http_session_manager is available");
  const auto mgr = mgr_result.second;

  const bool moved_to_external_node = wait_until([&]() {
    if ((node1.poll_count() + node2.poll_count()) < 1 || seed_node.closed_count() < 1) {
      return false;
    }
    if (!mgr->configuration_capabilities().supports_read_from_replica()) {
      return false;
    }
    std::promise<couchbase::core::diag::diagnostics_result> diag_p;
    cluster.diagnostics({}, [&](couchbase::core::diag::diagnostics_result&& res) {
      diag_p.set_value(std::move(res));
    });
    const auto diag = diag_p.get_future().get();
    const auto kv_it = diag.services.find(service_type::key_value);
    if (kv_it == diag.services.end() || kv_it->second.size() != 1) {
      return false;
    }
    return expected_addrs.count(kv_it->second.front().remote) == 1;
  });
  assert_true(moved_to_external_node,
              "GCCCP moved off external seed port to a config-listed external KV node");
  assert_eq(seed_node.poll_count(), std::size_t{ 0 }, "external seed port was never polled");

  // Dropping external KV connections must fail over within external config nodes, never seed_node.
  const auto external_accepts_before = node1.accepted_count() + node2.accepted_count();
  node1.drop_active_connections();
  node2.drop_active_connections();
  assert_true(wait_until([&]() {
                return (node1.accepted_count() + node2.accepted_count()) > external_accepts_before;
              }),
              "GCCCP reconnected to an external config KV node");
  assert_eq(seed_node.accepted_count(), std::size_t{ 1 }, "external seed port was never redialed");

  io_guard.close_now();
  seed_node.stop();
  node1.stop();
  node2.stop();
}

void
non_config_seed_with_zero_kv_nodes_preserves_origin_and_session([[maybe_unused]] context& ctx)
{
  gcccp_loopback_node seed_node{};
  seed_node.set_bootstrap_config(
    R"({"revEpoch":1,"rev":1,"clusterName":"q","clusterUUID":"q-1","nodesExt":[{"hostname":"127.0.0.1","services":{"n1ql":8093}}]})");
  seed_node.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.network = "default";
  options.config_poll_interval = 10s;
  options.config_poll_floor = 50ms;

  std::promise<std::error_code> open_promise;
  cluster.open(
    couchbase::core::origin{ make_credentials(), "127.0.0.1", seed_node.port(), options },
    [&](std::error_code ec) {
      open_promise.set_value(ec);
    });
  assert_success(open_promise.get_future().get(), "cluster opens on zero-KV-node config");

  const auto seed_remote = fmt::format("127.0.0.1:{}", seed_node.port());
  const auto [origin_ec, current_origin] = cluster.origin();
  assert_success(origin_ec, "origin is available");
  const auto origin_addrs = current_origin.get_node_addresses();
  assert_eq(origin_addrs.size(), std::size_t{ 1 }, "fallback seed preserved when config has 0 KV");
  assert_eq(origin_addrs.at(0), seed_remote, "origin still holds seed address");

  std::promise<couchbase::core::diag::diagnostics_result> diag_p;
  cluster.diagnostics({}, [&](couchbase::core::diag::diagnostics_result&& res) {
    diag_p.set_value(std::move(res));
  });
  const auto diag = diag_p.get_future().get();
  const auto kv_it = diag.services.find(service_type::key_value);
  assert_true(kv_it != diag.services.end() && kv_it->second.size() == 1 &&
                kv_it->second.front().remote == seed_remote,
              "initial_session kept when config lists zero KV nodes");

  io_guard.close_now();
  seed_node.stop();
}

void
unreachable_config_node_closes_non_config_seed_and_stops_cleanly([[maybe_unused]] context& ctx)
{
  gcccp_loopback_node seed_node{};
  gcccp_loopback_node dead_node{};
  const auto dead_port = dead_node.port();
  dead_node.stop();

  seed_node.set_bootstrap_config(make_gcccp_config_json(1, { dead_port }, 0, 8093, "c1", false));
  seed_node.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.network = "default";
  options.config_poll_interval = 60ms;
  options.config_poll_floor = 50ms;
  options.bootstrap_timeout = scaled_budget(500ms);
  options.connect_timeout = scaled_budget(500ms);

  std::promise<std::error_code> open_promise;
  cluster.open(
    couchbase::core::origin{ make_credentials(), "127.0.0.1", seed_node.port(), options },
    [&](std::error_code ec) {
      open_promise.set_value(ec);
    });
  assert_success(open_promise.get_future().get(),
                 "cluster::open() completes promptly even when replacement config node is down");

  assert_true(wait_until([&]() {
                return seed_node.closed_count() >= 1;
              }),
              "non-config seed session is closed after replacement connect fails");
  assert_eq(seed_node.poll_count(), std::size_t{ 0 }, "non-config seed was never polled");

  io_guard.close_now();
  seed_node.stop();
}

void
gcccp_session_lost_with_bucket_open_fails_over_before_next_poll([[maybe_unused]] context& ctx)
{
  gcccp_loopback_node node0{};
  gcccp_loopback_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_bootstrap_config(make_gcccp_config_json(1, ports, 0, 8093, "c1", false));
  node0.set_bucket_config(make_bucket_config_json(1, ports, 0, "default"));
  node0.set_bucket_poll_config(make_bucket_config_json(1, ports, 0, "default"));
  node1.set_bootstrap_config(make_gcccp_config_json(1, ports, 1, 8093, "c1", false));
  node1.set_bucket_config(make_bucket_config_json(1, ports, 1, "default"));
  node1.set_bucket_poll_config(make_bucket_config_json(1, ports, 1, "default"));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  // No poll tick falls inside the wait below, so only the stop handler can start the failover.
  options.config_poll_interval = 30s;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 5s;
  options.connect_timeout = 5s;

  std::promise<std::error_code> open_promise;
  cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
               [&](std::error_code ec) {
                 open_promise.set_value(ec);
               });
  assert_success(open_promise.get_future().get(), "cluster opens on node0");
  {
    std::promise<std::error_code> bucket_promise;
    cluster.open_bucket("default", [&](std::error_code ec) {
      bucket_promise.set_value(ec);
    });
    assert_success(bucket_promise.get_future().get(), "bucket opens");
  }

  node0.stop();
  const auto node1_remote = fmt::format("127.0.0.1:{}", node1.port());
  const bool failed_over = wait_until(
    [&]() {
      std::promise<couchbase::core::diag::diagnostics_result> diag_p;
      cluster.diagnostics({}, [&](couchbase::core::diag::diagnostics_result&& res) {
        diag_p.set_value(std::move(res));
      });
      const auto diag = diag_p.get_future().get();
      const auto kv_it = diag.services.find(service_type::key_value);
      if (kv_it == diag.services.end()) {
        return false;
      }
      for (const auto& ep : kv_it->second) {
        if (!ep.bucket.has_value() && ep.remote == node1_remote) {
          return true;
        }
      }
      return false;
    },
    3s);
  assert_true(failed_over, "lost GCCCP session is replaced on node1 without waiting for a poll");

  io_guard.close_now();
  node1.stop();
}

void
non_config_seed_is_closed_before_first_poll([[maybe_unused]] context& ctx)
{
  gcccp_loopback_node seed_node{};
  gcccp_loopback_node config_node{};
  const std::vector<std::uint16_t> config_ports{ config_node.port() };
  seed_node.set_bootstrap_config(make_gcccp_config_json(1, config_ports, 0, 8093, "c1", false));
  config_node.set_bootstrap_config(make_gcccp_config_json(1, config_ports, 0, 8093, "c1", false));
  seed_node.start();
  config_node.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.network = "default";
  // No poll tick falls inside the wait below, so only attach_gcccp_session() can start the
  // replacement.
  options.config_poll_interval = 30s;
  options.config_poll_floor = 50ms;

  std::promise<std::error_code> open_promise;
  cluster.open(
    couchbase::core::origin{ make_credentials(), "127.0.0.1", seed_node.port(), options },
    [&](std::error_code ec) {
      open_promise.set_value(ec);
    });
  assert_success(open_promise.get_future().get(), "cluster opens via non-config seed");

  assert_true(wait_until(
                [&]() {
                  return seed_node.closed_count() >= 1;
                },
                3s),
              "non-config seed is closed without waiting for a poll");

  io_guard.close_now();
  seed_node.stop();
  config_node.stop();
}
void
auto_network_picks_external_by_seed_port_on_shared_host_and_rejects_empty_external_poll(
  [[maybe_unused]] context& ctx)
{
  gcccp_loopback_node ext_node{};
  gcccp_loopback_node internal_node{};

  // Allocate an unused port that refuses TCP connections to exercise seed-order priority.
  std::uint16_t refused_default_port{ 0 };
  {
    asio::io_context probe_io{};
    asio::ip::tcp::acceptor probe_acceptor{
      probe_io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
    };
    refused_default_port = probe_acceptor.local_endpoint().port();
    probe_acceptor.close();
  }

  const std::string gcccp_rev1 = fmt::format(
    R"({{"revEpoch":1,"rev":1,"clusterName":"c1","nodesExt":[)"
    R"({{"hostname":"127.0.0.1","thisNode":true,"services":{{"kv":{},"n1ql":8093}},)"
    R"("alternateAddresses":{{"external":{{"hostname":"127.0.0.1","ports":{{"kv":{},"n1ql":38093}}}}}}}},)"
    R"({{"hostname":"127.0.0.1","services":{{"kv":{},"n1ql":8093}}}})"
    R"(]}})",
    refused_default_port,
    ext_node.port(),
    internal_node.port());

  const std::string gcccp_rev2_no_ext =
    fmt::format(R"({{"revEpoch":1,"rev":2,"clusterName":"c1","nodesExt":[)"
                R"({{"hostname":"127.0.0.1","thisNode":true,"services":{{"kv":{},"n1ql":8093}}}})"
                R"(]}})",
                internal_node.port());

  const std::string gcccp_rev2_valid = fmt::format(
    R"({{"revEpoch":1,"rev":2,"clusterName":"c1","nodesExt":[)"
    R"({{"hostname":"127.0.0.1","thisNode":true,"services":{{"kv":{},"n1ql":8093}},)"
    R"("alternateAddresses":{{"external":{{"hostname":"127.0.0.1","ports":{{"kv":{},"n1ql":38093}}}}}}}})"
    R"(]}})",
    internal_node.port(),
    ext_node.port());

  const std::string bucket_rev1 = fmt::format(
    R"({{"revEpoch":1,"rev":1,"name":"default","nodeLocator":"vbucket","nodesExt":[)"
    R"({{"hostname":"127.0.0.1","thisNode":true,"services":{{"kv":{}}},)"
    R"("alternateAddresses":{{"external":{{"hostname":"127.0.0.1","ports":{{"kv":{}}}}}}}}},)"
    R"({{"hostname":"127.0.0.1","services":{{"kv":{}}}}})"
    R"(],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0],[1]]}}}})",
    internal_node.port(),
    ext_node.port(),
    internal_node.port());

  ext_node.set_bootstrap_config(gcccp_rev1);
  ext_node.set_poll_config(gcccp_rev2_no_ext);
  ext_node.set_bucket_config(bucket_rev1);
  internal_node.set_bootstrap_config(gcccp_rev1);
  ext_node.start();
  internal_node.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.network = "auto";
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.preserve_bootstrap_nodes_order = true;
  options.config_poll_interval = 50ms;
  options.config_poll_floor = 50ms;
  options.bootstrap_timeout = scaled_budget(2s);
  options.connect_timeout = scaled_budget(1s);

  couchbase::core::origin open_origin{
    make_credentials(), "127.0.0.1", refused_default_port, options
  };
  open_origin.set_nodes({
    { "127.0.0.1", std::to_string(refused_default_port) },
    { "127.0.0.1", std::to_string(ext_node.port()) },
  });

  std::promise<std::error_code> open_promise;
  cluster.open(std::move(open_origin), [&](std::error_code ec) {
    open_promise.set_value(ec);
  });
  assert_success(open_promise.get_future().get(), "cluster opens on external seed port");

  const auto mgr_result = cluster.http_session_manager();
  assert_success(mgr_result.first, "http_session_manager is available");
  const auto mgr = mgr_result.second;
  assert_eq(mgr->configuration().network,
            std::string{ "external" },
            "auto network picks external by matching seed port on shared hostname");

  // Wait for at least one GCCCP poll delivering rev 2 (zero external nodes) and verify it is
  // rejected while rev 1 and network="external" stay intact.
  assert_true(wait_until(
                [&]() {
                  return ext_node.poll_count() >= 1;
                },
                3s),
              "GCCCP poller fetched rev 2 without external addresses");
  std::this_thread::sleep_for(100ms);
  const auto snap = mgr->configuration();
  assert_eq(snap.network, std::string{ "external" }, "selected network remains immutable");
  assert_eq(snap.config.rev.value_or(-1),
            std::int64_t{ 1 },
            "cluster GCCCP poll with zero external nodes is rejected keeping rev 1");

  // Valid rev 2 advances the manager only when the initial GCCCP session kept rev 1.
  ext_node.set_poll_config(gcccp_rev2_valid);
  assert_true(wait_until(
                [&]() {
                  return mgr->configuration().config.rev.value_or(-1) == 2;
                },
                3s),
              "initial GCCCP session rejected zero-external rev 2 and accepts later valid rev 2");

  // Replacement GCCCP bootstrap rejects zero-external rev 3 before caching it, so a later valid
  // rev 3 advances the manager without requiring rev 4.
  const std::string gcccp_rev3_no_ext =
    fmt::format(R"({{"revEpoch":1,"rev":3,"clusterName":"c1","nodesExt":[)"
                R"({{"hostname":"127.0.0.1","thisNode":true,"services":{{"kv":{},"n1ql":8093}}}})"
                R"(]}})",
                internal_node.port());
  const std::string gcccp_rev3_valid = fmt::format(
    R"({{"revEpoch":1,"rev":3,"clusterName":"c1","nodesExt":[)"
    R"({{"hostname":"127.0.0.1","thisNode":true,"services":{{"kv":{},"n1ql":8093}},)"
    R"("alternateAddresses":{{"external":{{"hostname":"127.0.0.1","ports":{{"kv":{},"n1ql":38093}}}}}}}})"
    R"(]}})",
    internal_node.port(),
    ext_node.port());

  const auto accepted_before_drop = ext_node.accepted_count();
  ext_node.set_bootstrap_config(gcccp_rev3_no_ext);
  ext_node.set_poll_config(gcccp_rev3_no_ext);
  ext_node.drop_active_connections();
  assert_true(wait_until(
                [&]() {
                  return ext_node.accepted_count() >= accepted_before_drop + 2;
                },
                3s),
              "replacement GCCCP session rejected zero-external rev 3 and retried bootstrap");
  assert_eq(mgr->configuration().config.rev.value_or(-1),
            std::int64_t{ 2 },
            "replacement bootstrap with zero-external rev 3 leaves manager at rev 2");

  ext_node.set_bootstrap_config(gcccp_rev3_valid);
  ext_node.set_poll_config(gcccp_rev3_valid);
  assert_true(wait_until(
                [&]() {
                  return mgr->configuration().config.rev.value_or(-1) == 3;
                },
                3s),
              "replacement GCCCP session recovers to valid rev 3 without requiring rev 4");

  // Opening a bucket keeps network="external" and does not dial node 1's internal port.
  std::promise<std::error_code> bucket_promise;
  cluster.open_bucket("default", [&](std::error_code ec) {
    bucket_promise.set_value(ec);
  });
  assert_success(bucket_promise.get_future().get(), "bucket opens on external network");
  std::this_thread::sleep_for(100ms);
  assert_eq(internal_node.accepted_count(),
            std::size_t{ 0 },
            "bucket kept external network and never dialed node 1 internal port");

  io_guard.close_now();
  ext_node.stop();
  internal_node.stop();
}

void
gcccp_fetch_timeout_floors_at_one_second([[maybe_unused]] context& ctx)
{
  gcccp_loopback_node node0{};
  gcccp_loopback_node node1{};
  const std::vector<std::uint16_t> ports{ node0.port(), node1.port() };
  node0.set_bootstrap_config(make_gcccp_config_json(1, ports, 0, 8093, "c1", false));
  node0.set_poll_delay(250ms);
  node0.set_poll_config(make_gcccp_config_json(2, ports, 0, 18093, "c2", true));
  node1.set_bootstrap_config(make_gcccp_config_json(3, ports, 1, 28093, "c3", true));
  node0.start();
  node1.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.config_poll_interval = 50ms;
  options.config_poll_floor = 50ms;
  options.key_value_timeout = 5s;
  options.connect_timeout = 5s;

  std::promise<std::error_code> open_promise;
  cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
               [&](std::error_code ec) {
                 open_promise.set_value(ec);
               });
  assert_success(open_promise.get_future().get(), "cluster opens on node0");

  const auto mgr_result = cluster.http_session_manager();
  assert_success(mgr_result.first, "http_session_manager is available");
  const auto mgr = mgr_result.second;

  const bool updated = wait_until(
    [&]() {
      const auto nodes = mgr->configuration().config.nodes;
      return !nodes.empty() && nodes.at(0).services_plain.query.value_or(0) == 18093 &&
             mgr->configuration_capabilities().supports_read_from_replica();
    },
    3s);

  io_guard.close_now();
  node0.stop();
  node1.stop();

  assert_true(updated, "250 ms delayed GCCCP poll succeeded under the 1 s fetch timeout floor");
  assert_eq(node1.accepted_count(),
            std::size_t{ 0 },
            "250 ms GCCCP reply stayed on node0 without failover to node1");
}

void
zero_config_poll_interval_disables_gcccp_polling_preserves_pushes_and_seed_pruning(
  [[maybe_unused]] context& ctx)
{
  auto check_case = [](std::chrono::milliseconds interval,
                       std::chrono::milliseconds floor,
                       std::string_view label) {
    gcccp_loopback_node node0{};
    const std::vector<std::uint16_t> ports{ node0.port() };
    node0.set_bootstrap_config(make_gcccp_config_json(1, ports, 0, 8093, "c1", false));
    node0.set_poll_config(make_gcccp_config_json(2, ports, 0, 18093, "c2", true));
    node0.start();

    asio::io_context io{};
    couchbase::core::cluster cluster{ io };
    std::thread io_thread([&io]() {
      io.run();
    });
    cluster_io_guard io_guard{ cluster, io_thread };

    couchbase::core::cluster_options options{};
    options.enable_tls = false;
    options.enable_dns_srv = false;
    options.config_poll_interval = interval;
    options.config_poll_floor = floor;
    options.key_value_timeout = 5s;
    options.connect_timeout = 5s;

    std::promise<std::error_code> open_promise;
    cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
                 [&](std::error_code ec) {
                   open_promise.set_value(ec);
                 });
    assert_success(open_promise.get_future().get(),
                   fmt::format("cluster opens with polling disabled ({})", label));

    const auto mgr_result = cluster.http_session_manager();
    assert_success(mgr_result.first, "http_session_manager is available");
    const auto mgr = mgr_result.second;

    std::this_thread::sleep_for(300ms);
    const auto polls_after_wait = node0.poll_count();

    // Server push rev 2 applies while periodic polling stays disabled.
    node0.push_config(1, 2, "", make_gcccp_config_json(2, ports, 0, 18093, "c2", true));
    const bool pushed_applied = wait_until(
      [&]() {
        const auto nodes = mgr->configuration().config.nodes;
        return !nodes.empty() && nodes.at(0).services_plain.query.value_or(0) == 18093 &&
               mgr->configuration_capabilities().supports_read_from_replica();
      },
      3s);

    io_guard.close_now();
    node0.stop();

    assert_eq(polls_after_wait,
              std::size_t{ 0 },
              fmt::format("zero GCCCP periodic polls over 300ms ({})", label));
    assert_true(pushed_applied,
                fmt::format("cluster server push applied while polling disabled ({})", label));
    assert_eq(node0.poll_count(),
              std::size_t{ 0 },
              fmt::format("server push did not trigger GCCCP periodic polling ({})", label));
  };

  check_case(0ms, 50ms, "interval=0ms, floor=50ms");
  check_case(0ms, 0ms, "interval=0ms, floor=0ms");

  // Non-config seed replacement runs while periodic polling is disabled.
  {
    gcccp_loopback_node seed_node{};
    gcccp_loopback_node config_node{};
    const std::vector<std::uint16_t> config_ports{ config_node.port() };
    seed_node.set_bootstrap_config(make_gcccp_config_json(1, config_ports, 0, 8093, "c1", false));
    config_node.set_bootstrap_config(make_gcccp_config_json(1, config_ports, 0, 8093, "c1", false));
    seed_node.start();
    config_node.start();

    asio::io_context io{};
    couchbase::core::cluster cluster{ io };
    std::thread io_thread([&io]() {
      io.run();
    });
    cluster_io_guard io_guard{ cluster, io_thread };

    couchbase::core::cluster_options options{};
    options.enable_tls = false;
    options.enable_dns_srv = false;
    options.network = "default";
    options.config_poll_interval = 0ms;
    options.config_poll_floor = 0ms;

    std::promise<std::error_code> open_promise;
    cluster.open(
      couchbase::core::origin{ make_credentials(), "127.0.0.1", seed_node.port(), options },
      [&](std::error_code ec) {
        open_promise.set_value(ec);
      });
    assert_success(open_promise.get_future().get(), "cluster opens via non-config seed");

    assert_true(wait_until(
                  [&]() {
                    return seed_node.closed_count() >= 1 && config_node.accepted_count() >= 1;
                  },
                  3s),
                "non-config seed replaced by config_node with polling disabled");
    std::this_thread::sleep_for(200ms);
    assert_eq(seed_node.poll_count(), std::size_t{ 0 }, "seed received zero polls");
    assert_eq(config_node.poll_count(), std::size_t{ 0 }, "config_node received zero polls");

    io_guard.close_now();
    seed_node.stop();
    config_node.stop();
  }
}

void
gcccp_known_version_poll_sends_revision_and_handles_empty_success_without_failover(
  [[maybe_unused]] context& ctx)
{
  gcccp_loopback_node node0{};
  const std::vector<std::uint16_t> ports{ node0.port() };
  node0.set_supported_hello_features({ 0x0c, 0x1d, 0x1e, 0x1f });
  node0.set_bootstrap_config(make_gcccp_config_json(3, ports, 0, 8093, "c1", false));
  node0.set_poll_empty_ok(true);
  node0.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.config_poll_interval = 100ms;
  options.config_poll_floor = 50ms;

  std::promise<std::error_code> open_promise;
  cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
               [&](std::error_code ec) {
                 open_promise.set_value(ec);
               });
  assert_success(open_promise.get_future().get(), "cluster opens");

  assert_true(wait_until(
                [&]() {
                  return node0.poll_count() >= 2;
                },
                3s),
              "at least two GCCCP polls completed");

  const auto extras = node0.recorded_gcccp_poll_extras();
  const auto closed = node0.closed_count();
  const auto accepted = node0.accepted_count();

  io_guard.close_now();
  node0.stop();

  assert_eq(
    closed, std::size_t{ 0 }, "empty 0x1d success did not close or fail over GCCCP session");
  assert_eq(accepted, std::size_t{ 1 }, "GCCCP kept its single session without reconnecting");
  assert_false(extras.empty(), "recorded GCCCP poll extras");
  assert_eq(extras.front().size(), std::size_t{ 16 }, "GCCCP poll sent 16-byte extras");
  auto be64 = [](const std::vector<std::uint8_t>& buf, std::size_t off) {
    std::uint64_t v = 0;
    for (std::size_t i = 0; i < 8; ++i) {
      v = (v << 8U) | buf[off + i];
    }
    return static_cast<std::int64_t>(v);
  };
  assert_eq(be64(extras.front(), 0), std::int64_t{ 1 }, "GCCCP known epoch = 1");
  assert_eq(be64(extras.front(), 8), std::int64_t{ 3 }, "GCCCP known rev = 3");
}

void
empty_key_brief_push_on_bucket_session_triggers_cluster_config_fetch([[maybe_unused]] context& ctx)
{
  gcccp_loopback_node node0{};
  const std::vector<std::uint16_t> ports{ node0.port() };
  node0.set_supported_hello_features({ 0x0c, 0x1d, 0x1e, 0x1f });
  node0.set_bootstrap_config(make_gcccp_config_json(1, ports, 0, 8093, "c1", false));
  node0.set_poll_config(make_gcccp_config_json(5, ports, 0, 18093, "c5", true));
  node0.set_bucket_config(fmt::format(
    R"({{"revEpoch":1,"rev":1,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"hostname":"127.0.0.1","services":{{"kv":{},"n1ql":8093}},"thisNode":true}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}}})",
    node0.port()));
  node0.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.config_poll_interval = 0ms; // periodic polling disabled

  std::promise<std::error_code> open_promise;
  cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
               [&](std::error_code ec) {
                 open_promise.set_value(ec);
               });
  assert_success(open_promise.get_future().get(), "cluster opens");

  std::promise<std::error_code> bucket_promise;
  cluster.open_bucket("default", [&](std::error_code ec) {
    bucket_promise.set_value(ec);
  });
  assert_success(bucket_promise.get_future().get(), "bucket opens");

  const auto mgr_result = cluster.http_session_manager();
  assert_success(mgr_result.first, "http_session_manager is available");
  const auto mgr = mgr_result.second;

  // Deliver empty-key brief push ONLY on the bucket-selected KV connection.
  node0.push_brief_to_bucket_conns(1, 5, "");

  const bool updated = wait_until(
    [&]() {
      const auto nodes = mgr->configuration().config.nodes;
      return !nodes.empty() && nodes.at(0).services_plain.query.value_or(0) == 18093 &&
             mgr->configuration_capabilities().supports_read_from_replica();
    },
    3s);

  const auto gcccp_extras = node0.recorded_gcccp_poll_extras();
  io_guard.close_now();
  node0.stop();

  assert_true(updated,
              "empty-key brief push on bucket session triggered GCCCP fetch and applied rev 5");
  assert_false(gcccp_extras.empty(), "GCCCP session sent GET_CLUSTER_CONFIG after routed push");
}

void
brief_push_routes_bucket_key_from_gcccp_and_ignores_unopened_bucket([[maybe_unused]] context& ctx)
{
  gcccp_loopback_node node0{};
  const std::vector<std::uint16_t> ports{ node0.port() };
  node0.set_supported_hello_features({ 0x0c, 0x1d, 0x1e, 0x1f });
  node0.set_bootstrap_config(make_gcccp_config_json(1, ports, 0, 8093, "c1", false));
  node0.set_bucket_config(fmt::format(
    R"({{"revEpoch":1,"rev":1,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"hostname":"127.0.0.1","services":{{"kv":{},"n1ql":8093}},"thisNode":true}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}}})",
    node0.port()));
  node0.set_bucket_poll_config(fmt::format(
    R"({{"revEpoch":1,"rev":4,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"hostname":"127.0.0.1","services":{{"kv":{},"n1ql":8093}},"thisNode":true}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}}})",
    node0.port()));
  node0.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.config_poll_interval = 0ms; // periodic polling disabled

  std::promise<std::error_code> open_promise;
  cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
               [&](std::error_code ec) {
                 open_promise.set_value(ec);
               });
  assert_success(open_promise.get_future().get(), "cluster opens");

  std::promise<std::error_code> bucket_promise;
  cluster.open_bucket("default", [&](std::error_code ec) {
    bucket_promise.set_value(ec);
  });
  assert_success(bucket_promise.get_future().get(), "bucket opens");

  // Brief push for an unopened bucket on the GCCCP session must not trigger any fetch.
  node0.push_brief_to_gcccp_conns(1, 4, "unopened");
  std::this_thread::sleep_for(60ms);
  const auto polls_after_unopened = node0.poll_count();

  // Brief push for "default" on the GCCCP session must route to the open bucket.
  node0.push_brief_to_gcccp_conns(1, 4, "default");
  const bool bucket_fetched = wait_until(
    [&]() {
      return node0.bucket_poll_count() >= 1;
    },
    3s);
  const auto gcccp_polls = node0.recorded_gcccp_poll_extras().size();

  io_guard.close_now();
  node0.stop();

  assert_eq(
    polls_after_unopened, std::size_t{ 0 }, "unopened-bucket brief push triggered no config fetch");
  assert_true(bucket_fetched, "bucket-key brief push on GCCCP session triggered bucket fetch");
  assert_eq(gcccp_polls, std::size_t{ 0 }, "bucket-key brief push did not trigger GCCCP poll");
}

void
bucket_revision_does_not_suppress_gcccp_known_version_polls_or_global_brief_push(
  [[maybe_unused]] context& ctx)
{
  gcccp_loopback_node node0{};
  const std::vector<std::uint16_t> ports{ node0.port() };
  node0.set_supported_hello_features({ 0x0c, 0x1d, 0x1e, 0x1f });
  node0.set_bootstrap_config(make_gcccp_config_json(3, ports, 0, 8093, "c3", false));
  node0.set_poll_config(make_gcccp_config_json(4, ports, 0, 18093, "c4", true));
  // Bucket uses an independent, much higher revision (1, 100) than the global cluster config (1,3).
  node0.set_bucket_config(fmt::format(
    R"({{"revEpoch":1,"rev":100,"name":"default","nodeLocator":"vbucket","nodesExt":[{{"hostname":"127.0.0.1","services":{{"kv":{},"n1ql":8093}},"thisNode":true}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}}})",
    node0.port()));
  node0.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.config_poll_interval = 0ms; // periodic polling disabled

  std::promise<std::error_code> open_promise;
  cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
               [&](std::error_code ec) {
                 open_promise.set_value(ec);
               });
  assert_success(open_promise.get_future().get(), "cluster opens");

  std::promise<std::error_code> bucket_promise;
  cluster.open_bucket("default", [&](std::error_code ec) {
    bucket_promise.set_value(ec);
  });
  assert_success(bucket_promise.get_future().get(), "bucket opens");

  // Global brief push for (1, 4) must not be suppressed by bucket revision (1, 100), and the
  // resulting GCCCP 0x1d poll must carry global known version (1, 3). A subsequent push for (1, 5)
  // must then carry global known version (1, 4), confirming (1, 4) advanced GCCCP tracking.
  node0.push_brief_to_gcccp_conns(1, 4, "");
  const bool first_fetched = wait_until(
    [&]() {
      return node0.recorded_gcccp_poll_extras().size() >= 1;
    },
    3s);

  if (first_fetched) {
    // Allow the posted update_cluster_config((1, 4)) callback to confirm (1, 4) before pushing 5.
    std::this_thread::sleep_for(scaled_budget(100ms));
    std::promise<void> drained;
    asio::post(io, [&]() {
      drained.set_value();
    });
    drained.get_future().get();
    node0.set_poll_config(make_gcccp_config_json(5, ports, 0, 18093, "c5", true));
    node0.push_brief_to_gcccp_conns(1, 5, "");
  }
  const bool second_fetched =
    first_fetched && wait_until(
                       [&]() {
                         return node0.recorded_gcccp_poll_extras().size() >= 2;
                       },
                       3s);

  const auto gcccp_extras = node0.recorded_gcccp_poll_extras();
  io_guard.close_now();
  node0.stop();

  assert_true(first_fetched,
              "global brief push (1,4) triggered GCCCP fetch despite bucket rev (1,100)");
  assert_true(second_fetched, "second global brief push (1,5) triggered GCCCP fetch");
  assert_true(gcccp_extras.size() >= 2, "recorded two GCCCP polls");
  assert_eq(gcccp_extras[0].size(), std::size_t{ 16 }, "first GCCCP poll carried 16-byte extras");
  assert_eq(gcccp_extras[1].size(), std::size_t{ 16 }, "second GCCCP poll carried 16-byte extras");
  auto be64 = [](const std::vector<std::uint8_t>& buf, std::size_t off) {
    std::uint64_t v = 0;
    for (std::size_t i = 0; i < 8; ++i) {
      v = (v << 8U) | buf[off + i];
    }
    return static_cast<std::int64_t>(v);
  };
  assert_eq(be64(gcccp_extras[0], 0), std::int64_t{ 1 }, "first GCCCP known epoch is 1");
  assert_eq(be64(gcccp_extras[0], 8),
            std::int64_t{ 3 },
            "first GCCCP known rev remains 3 (not bucket 100)");
  assert_eq(be64(gcccp_extras[1], 0), std::int64_t{ 1 }, "second GCCCP known epoch is 1");
  assert_eq(be64(gcccp_extras[1], 8),
            std::int64_t{ 4 },
            "second GCCCP known rev advances to 4 after global (1,4)");
}

void
gcccp_brief_push_during_bootstrap_fetches_once_session_becomes_ready([[maybe_unused]] context& ctx)
{
  gcccp_loopback_node node0{};
  const std::vector<std::uint16_t> ports{ node0.port() };
  node0.set_supported_hello_features({ 0x0c, 0x1d, 0x1e, 0x1f });
  node0.set_bootstrap_config(make_gcccp_config_json(1, ports, 0, 8093, "c1", false));
  node0.set_poll_config(make_gcccp_config_json(5, ports, 0, 18093, "c5", true));
  node0.hold_bootstrap_config(true);
  node0.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });
  cluster_io_guard io_guard{ cluster, io_thread };

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = false;
  options.config_poll_interval = 0ms; // periodic polling disabled

  std::promise<std::error_code> open_promise;
  cluster.open(couchbase::core::origin{ make_credentials(), "127.0.0.1", node0.port(), options },
               [&](std::error_code ec) {
                 open_promise.set_value(ec);
               });

  const bool held = wait_until(
    [&]() {
      return node0.bootstrap_waiting() >= 1;
    },
    3s);

  // Send brief push (1, 5) while bootstrap GET_CLUSTER_CONFIG is held, then release rev (1, 1).
  // The bounded push retry must fetch rev (1, 5) once the session finishes bootstrapping.
  if (held) {
    node0.push_brief_to_gcccp_conns(1, 5, "");
    node0.release_bootstrap_config();
  }

  const auto open_ec = open_promise.get_future().get();
  const auto mgr_result = cluster.http_session_manager();
  const bool updated =
    !open_ec && !mgr_result.first &&
    wait_until(
      [&]() {
        const auto nodes = mgr_result.second->configuration().config.nodes;
        return !nodes.empty() && nodes.at(0).services_plain.query.value_or(0) == 18093 &&
               mgr_result.second->configuration_capabilities().supports_read_from_replica();
      },
      3s);

  io_guard.close_now();
  node0.stop();

  assert_true(held, "bootstrap config request reached loopback node");
  assert_success(open_ec, "cluster opens after releasing bootstrap config");
  assert_true(updated,
              "brief push received during bootstrap triggered GCCCP fetch once session was ready");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(disconnecting_bootstrap_node_fails_over_gcccp_and_reports_in_ping_and_diagnostics),
        {},
        timeout::network },
      { CASE(bucketless_cluster_periodic_polling_updates_endpoints_and_capabilities),
        {},
        timeout::network },
      { CASE(hung_gcccp_poll_times_out_and_fails_over_to_surviving_node), {}, timeout::network },
      { CASE(cluster_close_stops_in_flight_gcccp_poll_cleanly), {}, timeout::network },
      { CASE(update_credentials_on_open_cluster_does_not_deadlock), {}, timeout::network },
      { CASE(gcccp_poll_during_srv_rebootstrap_does_not_dial_or_replace_recovered_session),
        {},
        timeout::network },
      { CASE(open_bucket_uses_cluster_config_when_gcccp_session_is_absent), {}, timeout::network },
      { CASE(concurrent_open_bucket_and_update_credentials_do_not_deadlock), {}, timeout::network },
      { CASE(gcccp_polling_and_failover_continue_while_bucket_is_open), {}, timeout::network },
      { CASE(default_network_prunes_non_config_seed_and_moves_gcccp_to_config_node),
        {},
        timeout::network },
      { CASE(external_network_moves_gcccp_off_private_link_seed_port_to_config_node),
        {},
        timeout::network },
      { CASE(non_config_seed_with_zero_kv_nodes_preserves_origin_and_session),
        {},
        timeout::network },
      { CASE(unreachable_config_node_closes_non_config_seed_and_stops_cleanly),
        {},
        timeout::network },
      { CASE(gcccp_session_lost_with_bucket_open_fails_over_before_next_poll),
        {},
        timeout::network },
      { CASE(non_config_seed_is_closed_before_first_poll), {}, timeout::network },
      { CASE(
          auto_network_picks_external_by_seed_port_on_shared_host_and_rejects_empty_external_poll),
        {},
        timeout::network },
      { CASE(gcccp_fetch_timeout_floors_at_one_second), {}, timeout::network },
      { CASE(zero_config_poll_interval_disables_gcccp_polling_preserves_pushes_and_seed_pruning),
        {},
        timeout::network },
      { CASE(gcccp_known_version_poll_sends_revision_and_handles_empty_success_without_failover),
        {},
        timeout::network },
      { CASE(empty_key_brief_push_on_bucket_session_triggers_cluster_config_fetch),
        {},
        timeout::network },
      { CASE(brief_push_routes_bucket_key_from_gcccp_and_ignores_unopened_bucket),
        {},
        timeout::network },
      { CASE(bucket_revision_does_not_suppress_gcccp_known_version_polls_or_global_brief_push),
        {},
        timeout::network },
      { CASE(gcccp_brief_push_during_bootstrap_fetches_once_session_becomes_ready),
        {},
        timeout::network },
    },
  };
}

} // namespace couchbase::test
