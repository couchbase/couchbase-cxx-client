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

#include "utils/loopback_dns_srv_server.hxx"

#include "core/bucket.hxx"
#include "core/cluster.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_label_listener.hxx"
#include "core/cluster_options.hxx"
#include "core/error_context/key_value_status_code.hxx"
#include "core/io/dns_config.hxx"
#include "core/io/http_session_manager.hxx"
#include "core/logger/logger.hxx"
#include "core/origin.hxx"
#include "core/topology/configuration.hxx"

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
#include <functional>
#include <future>
#include <map>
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
using utils::loopback_dns_srv_server;

auto
make_credentials(std::string password = "pass") -> couchbase::core::cluster_credentials
{
  couchbase::core::cluster_credentials auth{};
  auth.username = "user";
  auth.password = std::move(password);
  auth.allowed_sasl_mechanisms = { "PLAIN" };
  return auth;
}

auto
wait_until(const std::function<bool()>& pred, std::chrono::milliseconds timeout = 2s) -> bool
{
  const auto deadline = std::chrono::steady_clock::now() + scaled_budget(timeout);
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) {
      return true;
    }
    std::this_thread::sleep_for(5ms);
  }
  return pred();
}

auto
make_gcccp_config_json(std::int64_t rev,
                       std::uint16_t kv_port,
                       std::uint16_t query_port,
                       std::string_view cluster_name,
                       std::string_view cluster_uuid,
                       bool with_read_from_replica,
                       std::optional<std::uint16_t> mgmt_port = std::nullopt,
                       std::optional<std::string_view> app_telemetry_path = std::nullopt)
  -> std::string
{
  std::string services = fmt::format(R"("kv":{},"n1ql":{})", kv_port, query_port);
  if (mgmt_port.has_value()) {
    services += fmt::format(R"(,"mgmt":{})", *mgmt_port);
  }
  std::string extra_node_fields{};
  if (app_telemetry_path.has_value()) {
    extra_node_fields = fmt::format(R"(,"appTelemetryPath":"{}")", *app_telemetry_path);
  }
  const std::string caps_json =
    with_read_from_replica ? R"(,"clusterCapabilities":{"n1ql":["readFromReplica"]})" : "";
  return fmt::format(
    R"({{"revEpoch":1,"rev":{},"clusterName":"{}","clusterUUID":"{}","nodesExt":[{{"hostname":"127.0.0.1","nodeUUID":"node-1","services":{{{}}},"thisNode":true{}}}]{}}})",
    rev,
    cluster_name,
    cluster_uuid,
    services,
    extra_node_fields,
    caps_json);
}

auto
make_bucket_config_json(std::int64_t rev,
                        std::uint16_t kv_port,
                        std::uint16_t query_port,
                        std::string_view bucket_name,
                        std::string_view cluster_name,
                        std::string_view cluster_uuid,
                        bool with_read_from_replica,
                        std::optional<std::uint16_t> mgmt_port = std::nullopt,
                        std::optional<std::string_view> app_telemetry_path = std::nullopt)
  -> std::string
{
  std::string services = fmt::format(R"("kv":{},"n1ql":{})", kv_port, query_port);
  if (mgmt_port.has_value()) {
    services += fmt::format(R"(,"mgmt":{})", *mgmt_port);
  }
  std::string extra_node_fields{};
  if (app_telemetry_path.has_value()) {
    extra_node_fields = fmt::format(R"(,"appTelemetryPath":"{}")", *app_telemetry_path);
  }
  const std::string caps_json =
    with_read_from_replica ? R"(,"clusterCapabilities":{"n1ql":["readFromReplica"]})" : "";
  return fmt::format(
    R"({{"revEpoch":1,"rev":{},"name":"{}","uuid":"uuid-{}","nodeLocator":"vbucket","clusterName":"{}","clusterUUID":"{}","nodesExt":[{{"hostname":"127.0.0.1","nodeUUID":"node-1","services":{{{}}},"thisNode":true{}}}],"vBucketServerMap":{{"numReplicas":0,"vBucketMap":[[0]]}}{}}})",
    rev,
    bucket_name,
    bucket_name,
    cluster_name,
    cluster_uuid,
    services,
    extra_node_fields,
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

auto
decode_known_version_extras(const std::vector<std::uint8_t>& extras)
  -> std::optional<std::pair<std::int64_t, std::int64_t>>
{
  if (extras.size() != 16) {
    return std::nullopt;
  }
  const auto read_i64 = [&](std::size_t off) -> std::int64_t {
    std::uint64_t v = 0;
    for (std::size_t i = 0; i < 8; ++i) {
      v = (v << 8U) | extras[off + i];
    }
    return static_cast<std::int64_t>(v);
  };
  return std::pair{ read_i64(0), read_i64(8) };
}

// Loopback TCP listener that counts app telemetry upgrade requests and holds sockets open until
// drop_connections() closes them.
class telemetry_loopback_server
{
public:
  telemetry_loopback_server()
    : acceptor_{ io_, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 } }
    , port_{ acceptor_.local_endpoint().port() }
  {
  }

  ~telemetry_loopback_server()
  {
    stop();
  }

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  [[nodiscard]] auto request_count() const -> std::size_t
  {
    return requests_.load(std::memory_order_acquire);
  }

  void drop_connections()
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

  void start()
  {
    do_accept();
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
      io_.stop();
    });
    if (thread_.joinable()) {
      thread_.join();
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
      sockets_.push_back(sock);
      auto buf = std::make_shared<std::array<char, 1024>>();
      sock->async_read_some(asio::buffer(*buf),
                            [this, sock, buf](std::error_code rec, std::size_t n) {
                              if (rec || n == 0 || stopped_.load(std::memory_order_acquire)) {
                                return;
                              }
                              requests_.fetch_add(1, std::memory_order_acq_rel);
                            });
      do_accept();
    });
  }

  asio::io_context io_{};
  asio::ip::tcp::acceptor acceptor_;
  std::uint16_t port_;
  std::atomic_bool stopped_{ false };
  std::atomic<std::size_t> requests_{ 0 };
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> sockets_{};
  std::thread thread_{};
};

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

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  void set_supported_hello_features(std::vector<std::uint16_t> features)
  {
    const std::scoped_lock lock(mutex_);
    supported_hello_features_ = std::move(features);
  }

  void set_non_gcccp_mode(bool enabled)
  {
    const std::scoped_lock lock(mutex_);
    non_gcccp_mode_ = enabled;
  }

  void set_gcccp_bootstrap_config(std::string json)
  {
    const std::scoped_lock lock(mutex_);
    gcccp_bootstrap_json_ = std::move(json);
  }

  void set_gcccp_poll_config(std::string json)
  {
    const std::scoped_lock lock(mutex_);
    gcccp_poll_rev_.reset();
    gcccp_poll_json_ = std::move(json);
  }

  void set_gcccp_poll_config_rev(std::int64_t rev, std::string json)
  {
    const std::scoped_lock lock(mutex_);
    gcccp_poll_rev_ = rev;
    gcccp_poll_json_ = std::move(json);
  }

  void set_bucket_bootstrap_config(std::string bucket_name, std::string json)
  {
    const std::scoped_lock lock(mutex_);
    bucket_bootstrap_json_[std::move(bucket_name)] = std::move(json);
  }

  void set_bucket_poll_config(std::string bucket_name, std::string json)
  {
    const std::scoped_lock lock(mutex_);
    bucket_poll_json_[std::move(bucket_name)] = std::move(json);
  }

  void set_fail_gcccp_bootstraps(bool fail)
  {
    const std::scoped_lock lock(mutex_);
    fail_gcccp_bootstraps_ = fail;
  }

  void set_hold_bucket_bootstrap(std::string bucket_name, bool hold)
  {
    const std::scoped_lock lock(mutex_);
    if (hold) {
      held_buckets_.insert(std::move(bucket_name));
    } else {
      held_buckets_.erase(bucket_name);
    }
  }

  void release_bucket_bootstraps(const std::string& bucket_name = {})
  {
    asio::post(io_, [this, bucket_name]() {
      std::vector<pending_bootstrap> to_release{};
      std::map<std::string, std::string> bucket_jsons{};
      {
        const std::scoped_lock lock(mutex_);
        if (bucket_name.empty()) {
          held_buckets_.clear();
          to_release.swap(held_bucket_bootstraps_);
        } else {
          held_buckets_.erase(bucket_name);
          auto it = held_bucket_bootstraps_.begin();
          while (it != held_bucket_bootstraps_.end()) {
            if (it->conn->bucket_name == bucket_name) {
              to_release.push_back(std::move(*it));
              it = held_bucket_bootstraps_.erase(it);
            } else {
              ++it;
            }
          }
        }
        bucket_jsons = bucket_bootstrap_json_;
      }
      for (auto& item : to_release) {
        if (!stopped_.load(std::memory_order_acquire) && item.sock->is_open()) {
          const auto it = bucket_jsons.find(item.conn->bucket_name);
          const std::string& json = it != bucket_jsons.end() ? it->second : std::string{};
          send_mcbp_resp(*item.sock, 0xb5, 0, item.opaque, json, 0x01);
          read_header(item.sock, std::move(item.conn));
        }
      }
    });
  }

  void push_brief_gcccp(std::int64_t epoch, std::int64_t rev)
  {
    asio::post(io_, [this, epoch, rev]() {
      if (stopped_.load(std::memory_order_acquire)) {
        return;
      }
      constexpr std::uint8_t extlen{ 16 };
      std::vector<std::uint8_t> pkt(24 + extlen, 0);
      pkt[0] = 0x82; // server_request
      pkt[1] = 0x01; // cluster_map_change_notification
      pkt[4] = extlen;
      pkt[11] = extlen;
      const auto write_u64 = [&](std::size_t off, std::uint64_t v) {
        for (std::size_t i = 0; i < 8; ++i) {
          pkt[off + i] = static_cast<std::uint8_t>((v >> (56U - i * 8U)) & 0xffU);
        }
      };
      write_u64(24, static_cast<std::uint64_t>(epoch));
      write_u64(32, static_cast<std::uint64_t>(rev));
      for (const auto& [sock, conn] : conn_sockets_) {
        if (sock != nullptr && sock->is_open() && !conn->bucket_selected) {
          std::error_code ec;
          asio::write(*sock, asio::buffer(pkt), ec);
        }
      }
    });
  }

  void set_silent(bool silent)
  {
    silent_.store(silent, std::memory_order_release);
  }

  // New connections get no answer until release_connections(). Call it before start().
  void hold_connections()
  {
    hold_connections_ = true;
  }

  void release_connections()
  {
    asio::post(io_, [this]() {
      hold_connections_ = false;
      for (auto& [sock, conn] : std::exchange(held_connections_, {})) {
        read_header(sock, std::move(conn));
      }
    });
  }

  void drop_active_connections()
  {
    asio::post(io_, [this]() {
      for (const auto& [sock, conn] : conn_sockets_) {
        static_cast<void>(conn);
        if (sock != nullptr) {
          std::error_code ec;
          sock->shutdown(asio::ip::tcp::socket::shutdown_both, ec);
          sock->close(ec);
        }
      }
      conn_sockets_.clear();
    });
  }

  void drop_gcccp_connections()
  {
    asio::post(io_, [this]() {
      for (auto it = conn_sockets_.begin(); it != conn_sockets_.end();) {
        if (it->second != nullptr && !it->second->bucket_selected) {
          if (it->first != nullptr) {
            std::error_code ec;
            it->first->shutdown(asio::ip::tcp::socket::shutdown_both, ec);
            it->first->close(ec);
          }
          it = conn_sockets_.erase(it);
        } else {
          ++it;
        }
      }
    });
  }

  [[nodiscard]] auto accepted_count() const -> std::size_t
  {
    return accepted_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto bucket_bootstrap_waiting() const -> std::size_t
  {
    return bucket_bootstrap_waiting_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto bucket_poll_count(const std::string& bucket_name) const -> std::size_t
  {
    const std::scoped_lock lock(mutex_);
    const auto it = bucket_poll_counts_.find(bucket_name);
    return it != bucket_poll_counts_.end() ? it->second : 0;
  }

  [[nodiscard]] auto failed_gcccp_bootstraps() const -> std::size_t
  {
    return failed_gcccp_bootstraps_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto gcccp_poll_extras() const -> std::vector<std::vector<std::uint8_t>>
  {
    const std::scoped_lock lock(mutex_);
    return recorded_gcccp_poll_extras_;
  }

  [[nodiscard]] auto gcccp_bootstraps_succeeded() const -> std::size_t
  {
    return gcccp_bootstraps_succeeded_.load(std::memory_order_acquire);
  }

  void start()
  {
    do_accept();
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
      for (const auto& [sock, conn] : conn_sockets_) {
        static_cast<void>(conn);
        if (sock != nullptr) {
          sock->close(ec);
        }
      }
      conn_sockets_.clear();
      io_.stop();
    });
    if (thread_.joinable()) {
      thread_.join();
    }
  }

private:
  struct conn_flags {
    bool first_config_sent{ false };
    bool bucket_selected{ false };
    std::string bucket_name{};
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
      // Read before the count: a test can call set_silent() as soon as it sees the connection.
      const bool silent = silent_.load(std::memory_order_acquire);
      accepted_.fetch_add(1, std::memory_order_acq_rel);
      auto flags = std::make_shared<conn_flags>();
      conn_sockets_.emplace_back(sock, flags);
      if (hold_connections_) {
        held_connections_.emplace_back(sock, std::move(flags));
      } else if (!silent) {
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
      const auto keylen =
        static_cast<std::uint16_t>((static_cast<std::uint16_t>(hdr[2]) << 8U) | hdr[3]);
      conn->bucket_selected = true;
      if (keylen > 0 && body.size() >= keylen) {
        conn->bucket_name.assign(reinterpret_cast<const char*>(body.data()), keylen);
      }
      send_mcbp_resp(*sock, opcode, 0, opaque);
    } else if (opcode == 0x0a) { // noop
      send_mcbp_resp(*sock, opcode, 0, opaque);
    } else if (opcode == 0xb5) { // get_cluster_config
      if (!conn->first_config_sent) {
        conn->first_config_sent = true;
        std::string json{};
        {
          const std::scoped_lock lock(mutex_);
          if (!conn->bucket_selected && non_gcccp_mode_) {
            send_mcbp_resp(
              *sock,
              opcode,
              static_cast<std::uint16_t>(couchbase::core::key_value_status_code::no_bucket),
              opaque);
            return false;
          }
          if (!conn->bucket_selected && fail_gcccp_bootstraps_) {
            failed_gcccp_bootstraps_.fetch_add(1, std::memory_order_acq_rel);
            send_mcbp_resp(*sock,
                           opcode,
                           static_cast<std::uint16_t>(
                             couchbase::core::key_value_status_code::rate_limited_max_commands),
                           opaque);
            return false;
          }
          if (conn->bucket_selected && held_buckets_.count(conn->bucket_name) > 0) {
            held_bucket_bootstraps_.push_back(pending_bootstrap{ sock, conn, opaque });
            bucket_bootstrap_waiting_.fetch_add(1, std::memory_order_acq_rel);
            return true;
          }
          if (conn->bucket_selected) {
            const auto it = bucket_bootstrap_json_.find(conn->bucket_name);
            json = it != bucket_bootstrap_json_.end() ? it->second : gcccp_bootstrap_json_;
          } else {
            json = gcccp_bootstrap_json_;
            gcccp_bootstraps_succeeded_.fetch_add(1, std::memory_order_acq_rel);
          }
        }
        send_mcbp_resp(*sock, opcode, 0, opaque, json, 0x01);
      } else {
        const std::uint8_t extlen = hdr[4];
        std::vector<std::uint8_t> extras{};
        if (extlen > 0 && body.size() >= extlen) {
          extras.assign(body.begin(), body.begin() + extlen);
        }
        std::string json{};
        bool empty_unchanged{ false };
        {
          const std::scoped_lock lock(mutex_);
          if (!conn->bucket_selected) {
            recorded_gcccp_poll_extras_.push_back(extras);
            json = gcccp_poll_json_.empty() ? gcccp_bootstrap_json_ : gcccp_poll_json_;
            if (gcccp_poll_rev_.has_value()) {
              if (const auto known = decode_known_version_extras(extras); known.has_value()) {
                if (known->first > 1 || (known->first == 1 && known->second >= *gcccp_poll_rev_)) {
                  empty_unchanged = true;
                }
              }
            }
          } else {
            ++bucket_poll_counts_[conn->bucket_name];
            if (const auto pit = bucket_poll_json_.find(conn->bucket_name);
                pit != bucket_poll_json_.end()) {
              json = pit->second;
            } else if (const auto bit = bucket_bootstrap_json_.find(conn->bucket_name);
                       bit != bucket_bootstrap_json_.end()) {
              json = bit->second;
            } else {
              json = gcccp_bootstrap_json_;
            }
          }
        }
        if (empty_unchanged) {
          send_mcbp_resp(*sock, opcode, 0, opaque, {}, 0x00);
        } else {
          send_mcbp_resp(*sock, opcode, 0, opaque, json, 0x01);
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
  // After start() only the thread of the node uses these two.
  bool hold_connections_{ false };
  std::vector<std::pair<std::shared_ptr<asio::ip::tcp::socket>, std::shared_ptr<conn_flags>>>
    held_connections_{};
  std::atomic<std::size_t> accepted_{ 0 };
  std::atomic<std::size_t> bucket_bootstrap_waiting_{ 0 };
  std::atomic<std::size_t> failed_gcccp_bootstraps_{ 0 };
  std::atomic<std::size_t> gcccp_bootstraps_succeeded_{ 0 };
  mutable std::mutex mutex_{};
  std::vector<std::uint16_t> supported_hello_features_{};
  bool non_gcccp_mode_{ false };
  std::string gcccp_bootstrap_json_{};
  std::string gcccp_poll_json_{};
  std::optional<std::int64_t> gcccp_poll_rev_{};
  std::map<std::string, std::string> bucket_bootstrap_json_{};
  std::map<std::string, std::string> bucket_poll_json_{};
  std::map<std::string, std::size_t> bucket_poll_counts_{};
  bool fail_gcccp_bootstraps_{ false };
  std::set<std::string> held_buckets_{};
  std::vector<pending_bootstrap> held_bucket_bootstraps_{};
  std::vector<std::vector<std::uint8_t>> recorded_gcccp_poll_extras_{};
  std::vector<std::pair<std::shared_ptr<asio::ip::tcp::socket>, std::shared_ptr<conn_flags>>>
    conn_sockets_{};
  std::thread thread_{};
};

struct cluster_io_guard {
  couchbase::core::cluster& cluster;
  std::vector<std::thread> io_threads{};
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
    for (auto& t : io_threads) {
      if (t.joinable()) {
        t.join();
      }
    }
  }

  ~cluster_io_guard()
  {
    close_now();
  }
};

void
delayed_forced_bucket_rebootstrap_does_not_roll_back_consumers_past_gcccp(
  [[maybe_unused]] context& ctx)
{
  telemetry_loopback_server telemetry_rev1{};
  telemetry_loopback_server telemetry_rev5{};
  telemetry_rev1.start();
  telemetry_rev5.start();

  loopback_kv_node old_node{};
  loopback_kv_node new_node{};

  old_node.set_gcccp_bootstrap_config(
    make_gcccp_config_json(50, old_node.port(), 8093, "old-cluster", "uuid-old", false));
  old_node.set_bucket_bootstrap_config(
    "default",
    make_bucket_config_json(
      50, old_node.port(), 8093, "default", "old-cluster", "uuid-old", false));

  new_node.set_gcccp_bootstrap_config(make_gcccp_config_json(1,
                                                             new_node.port(),
                                                             18093,
                                                             "new-rev1",
                                                             "uuid-rev1",
                                                             false,
                                                             telemetry_rev1.port(),
                                                             "/telemetry-rev1"));
  new_node.set_gcccp_poll_config(make_gcccp_config_json(5,
                                                        new_node.port(),
                                                        28093,
                                                        "new-rev5",
                                                        "uuid-rev5",
                                                        true,
                                                        telemetry_rev5.port(),
                                                        "/telemetry-rev5"));
  new_node.set_bucket_bootstrap_config("default",
                                       make_bucket_config_json(1,
                                                               new_node.port(),
                                                               18093,
                                                               "default",
                                                               "new-rev1",
                                                               "uuid-rev1",
                                                               false,
                                                               telemetry_rev1.port(),
                                                               "/telemetry-rev1"));
  new_node.set_bucket_poll_config("default",
                                  make_bucket_config_json(1,
                                                          new_node.port(),
                                                          18093,
                                                          "default",
                                                          "new-rev1",
                                                          "uuid-rev1",
                                                          false,
                                                          telemetry_rev1.port(),
                                                          "/telemetry-rev1"));

  old_node.start();
  new_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", old_node.port() };
  dns.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  cluster_io_guard io_guard{ cluster };
  io_guard.io_threads.emplace_back([&io]() {
    io.run();
  });

  const auto boot_timeout = scaled_budget(500ms);
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = true;
  options.enable_app_telemetry = true;
  options.app_telemetry_backoff_interval = 100ms;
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
  assert_success(open_promise.get_future().get(), "cluster opens via DNS SRV");

  std::promise<std::error_code> bucket_promise;
  cluster.open_bucket("default", [&](std::error_code ec) {
    bucket_promise.set_value(ec);
  });
  assert_success(bucket_promise.get_future().get(), "bucket opens against old_node");

  const auto mgr = cluster.http_session_manager().second;
  const auto labels = cluster.cluster_label_listener();
  const auto bucket = cluster.find_bucket_by_name("default");
  assert_true(bucket != nullptr, "open bucket handle is available");

  // Hold bucket rebootstrap on new_node so GCCCP attaches at (1, 1) and advances to (1, 5) first.
  new_node.set_hold_bucket_bootstrap("default", true);
  dns.set_target("127.0.0.1", new_node.port());
  old_node.set_silent(true);
  old_node.drop_active_connections();

  assert_true(wait_until([&]() {
                return new_node.bucket_bootstrap_waiting() >= 1 &&
                       mgr->configuration().config.rev.value_or(0) == 5 &&
                       labels->cluster_labels().cluster_name == "new-rev5";
              }),
              "GCCCP rebootstrap advanced cluster consumers to rev 5 while bucket is held");

  // Drop telemetry_rev1 connection so app_telemetry_reporter reconnects to rev 5's endpoint.
  telemetry_rev1.drop_connections();
  assert_true(wait_until([&]() {
                return telemetry_rev5.request_count() >= 1;
              }),
              "app_telemetry_reporter switched to rev 5 telemetry endpoint");

  const auto rev1_requests_before = telemetry_rev1.request_count();
  const auto rev5_requests_before = telemetry_rev5.request_count();

  // Release the delayed forced bucket rebootstrap at (1, 1) and wait for its first post-apply poll,
  // confirming bucket::apply_config() finished notifying all listeners.
  new_node.release_bucket_bootstraps("default");
  assert_true(wait_until([&]() {
                return new_node.bucket_poll_count("default") >= 1;
              }),
              "bucket completed forced rebootstrap listener fan-out and started polling");

  assert_eq(mgr->configuration().config.rev.value_or(0),
            std::int64_t{ 5 },
            "http_session_manager stays at rev 5 after delayed forced bucket rev 1");
  assert_eq(mgr->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 28093 },
            "http_session_manager query endpoint stays at rev 5");
  assert_true(mgr->configuration_capabilities().supports_read_from_replica(),
              "http_session_manager capabilities stay at rev 5");
  assert_eq(labels->cluster_labels().cluster_name.value_or(""),
            std::string{ "new-rev5" },
            "cluster_label_listener cluster_name stays at rev 5");
  assert_eq(labels->cluster_labels().cluster_uuid.value_or(""),
            std::string{ "uuid-rev5" },
            "cluster_label_listener cluster_uuid stays at rev 5");

  telemetry_rev5.drop_connections();
  assert_true(wait_until([&]() {
                return telemetry_rev5.request_count() > rev5_requests_before;
              }),
              "app_telemetry_reporter reconnects to rev 5 endpoint");
  assert_eq(telemetry_rev1.request_count(),
            rev1_requests_before,
            "app_telemetry_reporter did not roll back to rev 1 telemetry endpoint");

  io_guard.close_now();
  dns.stop();
  old_node.stop();
  new_node.stop();
  telemetry_rev1.stop();
  telemetry_rev5.stop();
}

void
failed_gcccp_rebootstrap_resets_stale_watermarks_on_forced_bucket_commit(
  [[maybe_unused]] context& ctx)
{
  telemetry_loopback_server telemetry_new{};
  telemetry_new.start();

  loopback_kv_node old_node{};
  loopback_kv_node new_node{};
  const std::vector<std::uint16_t> modern_features{ 0x001d, 0x001f };
  old_node.set_supported_hello_features(modern_features);
  new_node.set_supported_hello_features(modern_features);

  old_node.set_gcccp_bootstrap_config(
    make_gcccp_config_json(50, old_node.port(), 8093, "old-cluster", "uuid-old", false));
  old_node.set_gcccp_poll_config_rev(
    50, make_gcccp_config_json(50, old_node.port(), 8093, "old-cluster", "uuid-old", false));
  old_node.set_bucket_bootstrap_config(
    "default",
    make_bucket_config_json(
      50, old_node.port(), 8093, "default", "old-cluster", "uuid-old", false));

  // Keep GCCCP failing on new_node until after the forced bucket commit at rev 3 is verified, so
  // GCCCP reconnect cannot mask forced-bucket recovery. Bucket rev 3 exceeds GCCCP's initial rev 1
  // and rev 2 to prove applied_revision::clear() resets stale rev 50 without pinning GCCCP to 3.
  new_node.set_fail_gcccp_bootstraps(true);
  new_node.set_gcccp_bootstrap_config(make_gcccp_config_json(1,
                                                             new_node.port(),
                                                             18093,
                                                             "gcccp-rev1",
                                                             "uuid-gcccp1",
                                                             false,
                                                             telemetry_new.port(),
                                                             "/telemetry-new"));
  new_node.set_gcccp_poll_config_rev(2,
                                     make_gcccp_config_json(2,
                                                            new_node.port(),
                                                            18094,
                                                            "gcccp-rev2",
                                                            "uuid-gcccp2",
                                                            false,
                                                            telemetry_new.port(),
                                                            "/telemetry-new"));
  new_node.set_bucket_bootstrap_config("default",
                                       make_bucket_config_json(3,
                                                               new_node.port(),
                                                               18093,
                                                               "default",
                                                               "bucket-rev3",
                                                               "uuid-bucket3",
                                                               false,
                                                               telemetry_new.port(),
                                                               "/telemetry-new"));
  new_node.set_bucket_poll_config("default",
                                  make_bucket_config_json(3,
                                                          new_node.port(),
                                                          18093,
                                                          "default",
                                                          "bucket-rev3",
                                                          "uuid-bucket3",
                                                          false,
                                                          telemetry_new.port(),
                                                          "/telemetry-new"));

  old_node.start();
  new_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", old_node.port() };
  dns.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  cluster_io_guard io_guard{ cluster };
  io_guard.io_threads.emplace_back([&io]() {
    io.run();
  });

  const auto boot_timeout = scaled_budget(500ms);
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = true;
  options.enable_app_telemetry = true;
  options.app_telemetry_backoff_interval = 100ms;
  options.dns_config =
    couchbase::core::io::dns::dns_config{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
  options.bootstrap_timeout = boot_timeout;
  options.connect_timeout = boot_timeout;
  options.config_poll_interval = 10s;
  options.config_poll_floor = 50ms;

  std::promise<std::error_code> open_promise;
  cluster.open(
    couchbase::core::origin{ make_credentials(), "cluster.test.local", "11210", options },
    [&](std::error_code ec) {
      open_promise.set_value(ec);
    });
  assert_success(open_promise.get_future().get(), "cluster opens via DNS SRV");

  std::promise<std::error_code> bucket_promise;
  cluster.open_bucket("default", [&](std::error_code ec) {
    bucket_promise.set_value(ec);
  });
  assert_success(bucket_promise.get_future().get(), "bucket opens against old_node");

  const auto mgr = cluster.http_session_manager().second;
  const auto labels = cluster.cluster_label_listener();
  assert_eq(
    mgr->configuration().config.rev.value_or(0), std::int64_t{ 50 }, "initial watermark is rev 50");

  dns.set_target("127.0.0.1", new_node.port());
  old_node.set_silent(true);
  old_node.drop_active_connections();

  assert_true(wait_until([&]() {
                return new_node.failed_gcccp_bootstraps() >= 1 &&
                       mgr->configuration().config.rev.value_or(0) == 3 &&
                       labels->cluster_labels().cluster_name == "bucket-rev3";
              }),
              "forced bucket commit reset stale rev 50 watermark to rev 3 while GCCCP is blocked");
  assert_eq(new_node.gcccp_bootstraps_succeeded(),
            std::size_t{ 0 },
            "no GCCCP session succeeded on new_node before forced bucket commit");
  assert_true(wait_until([&]() {
                return telemetry_new.request_count() >= 1;
              }),
              "app_telemetry_reporter dialed new cluster endpoint after forced bucket commit");

  // Unblock GCCCP reconnect at rev 1. Consumers must stay at bucket rev 3 while GCCCP records its
  // own applied revision at rev 1 (not stale rev 50 and not bucket rev 3).
  new_node.set_fail_gcccp_bootstraps(false);
  assert_true(wait_until([&]() {
                return new_node.gcccp_bootstraps_succeeded() >= 1;
              }),
              "ordinary GCCCP reconnect established session on new_node at rev 1");
  assert_eq(mgr->configuration().config.rev.value_or(0),
            std::int64_t{ 3 },
            "GCCCP reconnect at rev 1 does not roll consumers back from bucket rev 3");

  // Brief push (1, 2) triggers a 0x1d fetch with known_version=(1, 1) because clear() dropped
  // stale rev 50 without pinning cluster_applied_revision_ to bucket rev 3.
  new_node.push_brief_gcccp(1, 2);
  assert_true(wait_until([&]() {
                return !new_node.gcccp_poll_extras().empty();
              }),
              "GCCCP fetched rev 2 on brief push instead of suppressing it behind rev 3 or 50");
  const auto first_known = decode_known_version_extras(new_node.gcccp_poll_extras().front());
  assert_true(first_known.has_value(), "0x1d poll carried 16-byte known-version extras");
  assert_eq(first_known->first, std::int64_t{ 1 }, "0x1d poll epoch is 1");
  assert_eq(first_known->second, std::int64_t{ 1 }, "0x1d poll known_version is rev 1");
  assert_eq(mgr->configuration().config.rev.value_or(0),
            std::int64_t{ 3 },
            "GCCCP rev 2 leaves cluster consumers at higher bucket rev 3");

  // Brief push (1, 4) advances both GCCCP and all cluster consumers past bucket rev 3.
  new_node.set_gcccp_poll_config_rev(4,
                                     make_gcccp_config_json(4,
                                                            new_node.port(),
                                                            28093,
                                                            "gcccp-rev4",
                                                            "uuid-gcccp4",
                                                            true,
                                                            telemetry_new.port(),
                                                            "/telemetry-new"));
  new_node.push_brief_gcccp(1, 4);
  assert_true(wait_until([&]() {
                return mgr->configuration().config.rev.value_or(0) == 4 &&
                       mgr->configuration().config.nodes.at(0).services_plain.query.value_or(0) ==
                         28093 &&
                       labels->cluster_labels().cluster_name == "gcccp-rev4";
              }),
              "GCCCP brief push (1, 4) advanced all cluster consumers to rev 4");

  io_guard.close_now();
  dns.stop();
  old_node.stop();
  new_node.stop();
  telemetry_new.stop();
}

void
failed_gcccp_rebootstrap_resets_stale_watermarks_on_next_gcccp_reconnect(
  [[maybe_unused]] context& ctx)
{
  telemetry_loopback_server telemetry_new{};
  telemetry_new.start();

  loopback_kv_node old_node{};
  loopback_kv_node new_node{};
  const std::vector<std::uint16_t> modern_features{ 0x001d, 0x001f };
  old_node.set_supported_hello_features(modern_features);
  new_node.set_supported_hello_features(modern_features);

  old_node.set_gcccp_bootstrap_config(
    make_gcccp_config_json(50, old_node.port(), 8093, "old-cluster", "uuid-old", false));
  old_node.set_gcccp_poll_config_rev(
    50, make_gcccp_config_json(50, old_node.port(), 8093, "old-cluster", "uuid-old", false));

  new_node.set_fail_gcccp_bootstraps(true);
  new_node.set_gcccp_bootstrap_config(make_gcccp_config_json(1,
                                                             new_node.port(),
                                                             18093,
                                                             "new-rev1",
                                                             "uuid-rev1",
                                                             false,
                                                             telemetry_new.port(),
                                                             "/telemetry-new"));
  new_node.set_gcccp_poll_config_rev(2,
                                     make_gcccp_config_json(2,
                                                            new_node.port(),
                                                            28093,
                                                            "new-rev2",
                                                            "uuid-rev2",
                                                            true,
                                                            telemetry_new.port(),
                                                            "/telemetry-new"));

  old_node.start();
  new_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", old_node.port() };
  dns.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  cluster_io_guard io_guard{ cluster };
  io_guard.io_threads.emplace_back([&io]() {
    io.run();
  });

  const auto boot_timeout = scaled_budget(500ms);
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = true;
  options.enable_app_telemetry = true;
  options.app_telemetry_backoff_interval = 100ms;
  options.dns_config =
    couchbase::core::io::dns::dns_config{ "127.0.0.1", dns.port(), scaled_budget(500ms) };
  options.bootstrap_timeout = boot_timeout;
  options.connect_timeout = boot_timeout;
  options.config_poll_interval = 10s;
  options.config_poll_floor = 50ms;

  std::promise<std::error_code> open_promise;
  cluster.open(
    couchbase::core::origin{ make_credentials(), "cluster.test.local", "11210", options },
    [&](std::error_code ec) {
      open_promise.set_value(ec);
    });
  assert_success(open_promise.get_future().get(), "bucket-less cluster opens via DNS SRV");

  const auto mgr = cluster.http_session_manager().second;
  const auto labels = cluster.cluster_label_listener();
  assert_eq(
    mgr->configuration().config.rev.value_or(0), std::int64_t{ 50 }, "initial watermark is rev 50");

  dns.set_target("127.0.0.1", new_node.port());
  old_node.set_silent(true);
  old_node.drop_active_connections();

  assert_true(wait_until([&]() {
                return new_node.failed_gcccp_bootstraps() >= 1;
              }),
              "rebootstrap_from_seeds failed GCCCP bootstrap against new_node");

  // Re-enable old_node while new_node is in reconnect backoff. ensure_gcccp_session() must dial
  // only the refreshed origin seeds while a forced reset is pending, never old_node.
  const auto old_accepts_after_failure = old_node.accepted_count();
  old_node.set_silent(false);
  new_node.set_fail_gcccp_bootstraps(false);

  assert_true(wait_until([&]() {
                return new_node.gcccp_bootstraps_succeeded() >= 1 &&
                       mgr->configuration().config.rev.value_or(0) == 1 &&
                       labels->cluster_labels().cluster_name == "new-rev1";
              }),
              "ordinary GCCCP reconnect reset stale rev 50 watermark to rev 1 on new_node");
  assert_eq(old_node.accepted_count(),
            old_accepts_after_failure,
            "ensure_gcccp_session did not fall back to stale old_node while new_node backed off");

  assert_true(wait_until([&]() {
                return telemetry_new.request_count() >= 1;
              }),
              "app_telemetry_reporter dialed new cluster endpoint after ordinary GCCCP reconnect");

  // Periodic polling is 10s, so only brief push (1, 2) triggers this advance.
  new_node.push_brief_gcccp(1, 2);
  assert_true(wait_until([&]() {
                return mgr->configuration().config.rev.value_or(0) == 2 &&
                       mgr->configuration().config.nodes.at(0).services_plain.query.value_or(0) ==
                         28093 &&
                       mgr->configuration_capabilities().supports_read_from_replica() &&
                       labels->cluster_labels().cluster_name == "new-rev2" &&
                       labels->cluster_labels().cluster_uuid == "uuid-rev2";
              }),
              "0x1f brief push advanced consumers to rev 2 after ordinary GCCCP reconnect");

  io_guard.close_now();
  dns.stop();
  old_node.stop();
  new_node.stop();
  telemetry_new.stop();
}

void
two_buckets_after_failed_gcccp_keep_highest_revision([[maybe_unused]] context& ctx)
{
  loopback_kv_node old_node{};
  loopback_kv_node new_node{};

  old_node.set_gcccp_bootstrap_config(
    make_gcccp_config_json(50, old_node.port(), 8093, "old-cluster", "uuid-old", false));
  old_node.set_bucket_bootstrap_config(
    "bucket_a",
    make_bucket_config_json(
      50, old_node.port(), 8093, "bucket_a", "old-cluster", "uuid-old", false));
  old_node.set_bucket_bootstrap_config(
    "bucket_b",
    make_bucket_config_json(
      50, old_node.port(), 8093, "bucket_b", "old-cluster", "uuid-old", false));

  new_node.set_fail_gcccp_bootstraps(true);
  new_node.set_hold_bucket_bootstrap("bucket_b", true);
  new_node.set_bucket_bootstrap_config(
    "bucket_a",
    make_bucket_config_json(1, new_node.port(), 18093, "bucket_a", "new-rev1", "uuid-rev1", false));
  new_node.set_bucket_poll_config(
    "bucket_a",
    make_bucket_config_json(5, new_node.port(), 28093, "bucket_a", "new-rev5", "uuid-rev5", true));
  new_node.set_bucket_bootstrap_config(
    "bucket_b",
    make_bucket_config_json(1, new_node.port(), 18093, "bucket_b", "new-rev1", "uuid-rev1", false));
  new_node.set_bucket_poll_config(
    "bucket_b",
    make_bucket_config_json(1, new_node.port(), 18093, "bucket_b", "new-rev1", "uuid-rev1", false));

  old_node.start();
  new_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", old_node.port() };
  dns.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  cluster_io_guard io_guard{ cluster };
  io_guard.io_threads.emplace_back([&io]() {
    io.run();
  });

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
  assert_success(open_promise.get_future().get(), "cluster opens");

  for (const auto& name : { std::string{ "bucket_a" }, std::string{ "bucket_b" } }) {
    std::promise<std::error_code> bp;
    cluster.open_bucket(name, [&](std::error_code ec) {
      bp.set_value(ec);
    });
    assert_success(bp.get_future().get(), "bucket opens");
  }

  const auto mgr = cluster.http_session_manager().second;
  const auto labels = cluster.cluster_label_listener();

  dns.set_target("127.0.0.1", new_node.port());
  old_node.set_silent(true);
  old_node.drop_active_connections();

  assert_true(wait_until([&]() {
                return new_node.bucket_bootstrap_waiting() >= 1 &&
                       mgr->configuration().config.rev.value_or(0) == 5 &&
                       labels->cluster_labels().cluster_name == "new-rev5";
              }),
              "bucket_a committed forced reset and advanced cluster consumers to rev 5");

  new_node.release_bucket_bootstraps("bucket_b");
  assert_true(wait_until([&]() {
                return new_node.bucket_poll_count("bucket_b") >= 1;
              }),
              "delayed bucket_b finished forced rebootstrap and started polling");

  assert_eq(mgr->configuration().config.rev.value_or(0),
            std::int64_t{ 5 },
            "delayed bucket_b forced rev 1 did not roll http_session_manager back from rev 5");
  assert_eq(labels->cluster_labels().cluster_name.value_or(""),
            std::string{ "new-rev5" },
            "delayed bucket_b forced rev 1 did not roll cluster_label_listener back from rev 5");

  io_guard.close_now();
  dns.stop();
  old_node.stop();
  new_node.stop();
}

void
non_gcccp_rebootstrap_with_no_open_buckets_resets_on_next_open_bucket([[maybe_unused]] context& ctx)
{
  loopback_kv_node old_node{};
  loopback_kv_node new_node{};
  old_node.set_non_gcccp_mode(true);
  new_node.set_non_gcccp_mode(true);

  old_node.set_bucket_bootstrap_config(
    "bucket_a",
    make_bucket_config_json(
      50, old_node.port(), 8093, "bucket_a", "old-cluster", "uuid-old", false));
  new_node.set_bucket_bootstrap_config(
    "bucket_b",
    make_bucket_config_json(1, new_node.port(), 18093, "bucket_b", "new-rev1", "uuid-rev1", true));

  old_node.start();
  new_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", old_node.port() };
  dns.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  cluster_io_guard io_guard{ cluster };
  io_guard.io_threads.emplace_back([&io]() {
    io.run();
  });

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
  assert_success(open_promise.get_future().get(), "non-GCCCP cluster opens via DNS SRV");

  std::promise<std::error_code> open_a;
  cluster.open_bucket("bucket_a", [&](std::error_code ec) {
    open_a.set_value(ec);
  });
  assert_success(open_a.get_future().get(), "bucket_a opens at rev 50");

  const auto mgr = cluster.http_session_manager().second;
  const auto labels = cluster.cluster_label_listener();
  assert_eq(
    mgr->configuration().config.rev.value_or(0), std::int64_t{ 50 }, "watermark starts at rev 50");

  // Close bucket_a so zero buckets are open when DNS SRV rebootstrap runs.
  std::promise<std::error_code> close_a;
  cluster.close_bucket("bucket_a", [&](std::error_code ec) {
    close_a.set_value(ec);
  });
  assert_success(close_a.get_future().get(), "bucket_a closes cleanly");

  // Point SRV to new_node and force a bootstrap error on old_node via a missing bucket open so
  // dns_srv_tracker triggers rebootstrap_from_seeds({new_node}) while zero buckets are open.
  dns.set_target("127.0.0.1", new_node.port());
  old_node.set_silent(true);
  old_node.drop_active_connections();

  std::promise<std::error_code> trigger_fail;
  cluster.open_bucket("trigger_srv", [&](std::error_code ec) {
    trigger_fail.set_value(ec);
  });
  static_cast<void>(trigger_fail.get_future().get());

  assert_true(wait_until([&]() {
                const auto [ec, orig] = cluster.origin();
                if (ec) {
                  return false;
                }
                const auto addrs = orig.get_node_addresses();
                return std::find(addrs.begin(),
                                 addrs.end(),
                                 fmt::format("127.0.0.1:{}", new_node.port())) != addrs.end();
              }),
              "non-GCCCP rebootstrap_from_seeds updated cluster origin to new_node");

  // Opening bucket_b now must dial refreshed new_node and reset stale rev 50 watermarks to rev 1.
  std::promise<std::error_code> open_b;
  cluster.open_bucket("bucket_b", [&](std::error_code ec) {
    open_b.set_value(ec);
  });
  assert_success(open_b.get_future().get(), "bucket_b opens against refreshed new_node");

  assert_eq(mgr->configuration().config.rev.value_or(0),
            std::int64_t{ 1 },
            "open_bucket after 0-bucket non-GCCCP rebootstrap reset http_session_manager to rev 1");
  assert_eq(mgr->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 18093 },
            "http_session_manager query endpoint updated to new_node");
  assert_eq(labels->cluster_labels().cluster_name.value_or(""),
            std::string{ "new-rev1" },
            "cluster_label_listener reset to new-rev1");

  io_guard.close_now();
  dns.stop();
  old_node.stop();
  new_node.stop();
}

void
concurrent_rebootstrap_and_credential_updates_are_race_and_deadlock_free(
  [[maybe_unused]] context& ctx)
{
  loopback_kv_node old_node{};
  loopback_kv_node new_node{};
  const std::vector<std::uint16_t> modern_features{ 0x001d, 0x001f };
  old_node.set_supported_hello_features(modern_features);
  new_node.set_supported_hello_features(modern_features);

  old_node.set_gcccp_bootstrap_config(
    make_gcccp_config_json(50, old_node.port(), 8093, "old-cluster", "uuid-old", false));
  old_node.set_bucket_bootstrap_config(
    "bucket_a",
    make_bucket_config_json(
      50, old_node.port(), 8093, "bucket_a", "old-cluster", "uuid-old", false));
  old_node.set_bucket_bootstrap_config(
    "bucket_b",
    make_bucket_config_json(
      50, old_node.port(), 8093, "bucket_b", "old-cluster", "uuid-old", false));

  new_node.set_gcccp_bootstrap_config(
    make_gcccp_config_json(1, new_node.port(), 18093, "new-rev1", "uuid-rev1", false));
  new_node.set_gcccp_poll_config_rev(
    5, make_gcccp_config_json(5, new_node.port(), 28093, "new-rev5", "uuid-rev5", true));
  new_node.set_bucket_bootstrap_config(
    "bucket_a",
    make_bucket_config_json(1, new_node.port(), 18093, "bucket_a", "new-rev1", "uuid-rev1", false));
  new_node.set_bucket_bootstrap_config(
    "bucket_b",
    make_bucket_config_json(1, new_node.port(), 18093, "bucket_b", "new-rev1", "uuid-rev1", false));

  old_node.start();
  new_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", old_node.port() };
  dns.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  cluster_io_guard io_guard{ cluster };
  for (int i = 0; i < 4; ++i) {
    io_guard.io_threads.emplace_back([&io]() {
      io.run();
    });
  }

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
  assert_success(open_promise.get_future().get(), "cluster opens on 4-thread io_context");

  for (const auto& name : { std::string{ "bucket_a" }, std::string{ "bucket_b" } }) {
    std::promise<std::error_code> bp;
    cluster.open_bucket(name, [&](std::error_code ec) {
      bp.set_value(ec);
    });
    assert_success(bp.get_future().get(), "bucket opens");
  }

  const auto mgr = cluster.http_session_manager().second;
  const auto labels = cluster.cluster_label_listener();

  struct cred_worker_guard {
    std::atomic_bool stop{ false };
    std::thread worker{};

    void stop_and_join()
    {
      stop.store(true, std::memory_order_release);
      if (worker.joinable()) {
        worker.join();
      }
    }

    ~cred_worker_guard()
    {
      stop_and_join();
    }
  } cred_guard{};

  cred_guard.worker = std::thread([&]() {
    int iter = 0;
    while (!cred_guard.stop.load(std::memory_order_acquire)) {
      static_cast<void>(
        cluster.update_credentials(make_credentials(fmt::format("pass-{}", ++iter))));
      // Without a pause, this loop can starve the I/O threads under valgrind. Config fetches and
      // bootstraps then time out.
      std::this_thread::sleep_for(1ms);
    }
  });

  dns.set_target("127.0.0.1", new_node.port());
  old_node.set_silent(true);
  old_node.drop_active_connections();

  assert_true(wait_until([&]() {
                return mgr->configuration().config.rev.value_or(0) == 5 &&
                       labels->cluster_labels().cluster_name == "new-rev5";
              }),
              "cluster advanced to rev 5 under multi-threaded rebootstrap and credential updates");

  // Drive deterministic brief pushes from rev 6 through rev 20 across both GCCCP and buckets.
  for (std::int64_t rev = 6; rev <= 20; ++rev) {
    new_node.set_gcccp_poll_config_rev(
      rev,
      make_gcccp_config_json(rev,
                             new_node.port(),
                             static_cast<std::uint16_t>(28090 + rev),
                             fmt::format("new-rev{}", rev),
                             fmt::format("uuid-rev{}", rev),
                             (rev % 2) == 0));
    new_node.push_brief_gcccp(1, rev);
    const bool reached = wait_until([&]() {
      return mgr->configuration().config.rev.value_or(0) == rev &&
             labels->cluster_labels().cluster_name == fmt::format("new-rev{}", rev);
    });
    assert_true(reached,
                fmt::format("consumers advanced monotonically to pushed revision {} (HTTP session "
                            "manager at {}, cluster labels at \"{}\")",
                            rev,
                            mgr->configuration().config.rev.value_or(0),
                            labels->cluster_labels().cluster_name.value_or("")));
  }

  cred_guard.stop_and_join();

  io_guard.close_now();
  dns.stop();
  old_node.stop();
  new_node.stop();
}

void
stale_open_bucket_bootstrap_does_not_consume_pending_reset([[maybe_unused]] context& ctx)
{
  loopback_kv_node old_node{};
  loopback_kv_node new_node{};
  const std::vector<std::uint16_t> modern_features{ 0x001d, 0x001f };
  old_node.set_supported_hello_features(modern_features);
  new_node.set_supported_hello_features(modern_features);

  old_node.set_gcccp_bootstrap_config(
    make_gcccp_config_json(50, old_node.port(), 8093, "old-cluster", "uuid-old", false));
  old_node.set_gcccp_poll_config_rev(
    50, make_gcccp_config_json(50, old_node.port(), 8093, "old-cluster", "uuid-old", false));
  old_node.set_bucket_bootstrap_config(
    "default",
    make_bucket_config_json(
      50, old_node.port(), 8093, "default", "old-cluster", "uuid-old", false));
  old_node.set_hold_bucket_bootstrap("default", true);

  new_node.set_gcccp_bootstrap_config(
    make_gcccp_config_json(1, new_node.port(), 18093, "new-rev1", "uuid-new1", false));
  new_node.set_gcccp_poll_config_rev(
    1, make_gcccp_config_json(1, new_node.port(), 18093, "new-rev1", "uuid-new1", false));
  new_node.set_fail_gcccp_bootstraps(true);

  old_node.start();
  new_node.start();

  loopback_dns_srv_server dns{ "127.0.0.1", old_node.port() };
  dns.start();

  asio::io_context io{};
  couchbase::core::cluster cluster{ io };
  cluster_io_guard io_guard{ cluster };
  io_guard.io_threads.emplace_back([&io]() {
    io.run();
  });

  const auto boot_timeout = scaled_budget(2000ms);
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_dns_srv = true;
  options.dns_config =
    couchbase::core::io::dns::dns_config{ "127.0.0.1", dns.port(), scaled_budget(400ms) };
  options.bootstrap_timeout = boot_timeout;
  options.connect_timeout = boot_timeout;
  options.config_poll_interval = 10s;
  options.config_poll_floor = 50ms;

  std::promise<std::error_code> open_promise;
  cluster.open(
    couchbase::core::origin{ make_credentials(), "cluster.test.local", "11210", options },
    [&](std::error_code ec) {
      open_promise.set_value(ec);
    });
  assert_success(open_promise.get_future().get(), "cluster opens on old node");

  const auto mgr = cluster.http_session_manager().second;
  const auto labels = cluster.cluster_label_listener();
  assert_eq(labels->cluster_labels().cluster_name.value_or(""),
            std::string{ "old-cluster" },
            "initial label reflects old cluster");

  // Start open_bucket against old_node and hold its rev-50 bootstrap reply.
  std::promise<std::error_code> bucket_promise;
  auto bucket_future = bucket_promise.get_future();
  cluster.open_bucket("default", [&](std::error_code ec) {
    bucket_promise.set_value(ec);
  });
  assert_true(wait_until([&]() {
                return old_node.bucket_bootstrap_waiting() >= 1;
              }),
              "old-cluster open_bucket bootstrap is held");

  // Trigger DNS SRV rebootstrap to new_node while new_node fails GCCCP, arming pending reset.
  dns.set_target("127.0.0.1", new_node.port());
  old_node.set_fail_gcccp_bootstraps(true);
  old_node.drop_gcccp_connections();
  assert_true(wait_until([&]() {
                return new_node.failed_gcccp_bootstraps() >= 1;
              }),
              "refreshed GCCCP rebootstrap attempted and failed");
  assert_true(wait_until([&]() {
                const auto addrs = cluster.origin().second.get_node_addresses();
                const auto target = fmt::format("127.0.0.1:{}", new_node.port());
                return std::find(addrs.begin(), addrs.end(), target) != addrs.end();
              }),
              "cluster origin switched to refreshed seeds");

  // Release the stale old-cluster rev-50 bucket bootstrap reply.
  old_node.release_bucket_bootstraps("default");
  assert_success(bucket_future.get(), "held old-cluster open_bucket completes");

  // Allow new_node GCCCP reconnect at rev 1; pending reset must still advance all consumers.
  new_node.set_fail_gcccp_bootstraps(false);
  assert_true(wait_until([&]() {
                return mgr->configuration().config.rev.value_or(0) == 1 &&
                       !mgr->configuration().config.nodes.empty() &&
                       mgr->configuration().config.nodes.at(0).services_plain.query.value_or(0) ==
                         18093 &&
                       labels->cluster_labels().cluster_name == "new-rev1" &&
                       labels->cluster_labels().cluster_uuid == "uuid-new1";
              }),
              "new-cluster rev-1 reconnect reset watermarks after stale open_bucket reply");

  io_guard.close_now();
  dns.stop();
  old_node.stop();
  new_node.stop();
}

// Counts the DNS SRV refreshes that left a running rebootstrap alone.
class kept_rebootstrap_counter
{
public:
  kept_rebootstrap_counter()
  {
    couchbase::core::logger::register_log_callback(
      [count = count_](std::string_view msg,
                       couchbase::core::logger::level /* lvl */,
                       const couchbase::core::logger::log_location& /* loc */) {
        if (msg.find("DNS SRV returned the nodes of the running rebootstrap") !=
            std::string_view::npos) {
          count->fetch_add(1, std::memory_order_acq_rel);
        }
      });
  }

  ~kept_rebootstrap_counter()
  {
    couchbase::core::logger::unregister_log_callback();
  }

  kept_rebootstrap_counter(const kept_rebootstrap_counter&) = delete;
  kept_rebootstrap_counter(kept_rebootstrap_counter&&) = delete;
  auto operator=(const kept_rebootstrap_counter&) -> kept_rebootstrap_counter& = delete;
  auto operator=(kept_rebootstrap_counter&&) -> kept_rebootstrap_counter& = delete;

  [[nodiscard]] auto count() const -> std::size_t
  {
    return count_->load(std::memory_order_acquire);
  }

private:
  std::shared_ptr<std::atomic<std::size_t>> count_{ std::make_shared<std::atomic<std::size_t>>(0) };
};

// A cluster opened at an old node, which then goes away while DNS SRV returns other nodes.
class moved_cluster
{
public:
  explicit moved_cluster(couchbase::core::cluster_options options,
                         bool with_open_bucket = false,
                         bool with_gcccp = true)
  {
    old_node_.set_non_gcccp_mode(!with_gcccp);
    new_node.set_non_gcccp_mode(!with_gcccp);
    const std::vector<std::uint16_t> modern_features{ 0x001d, 0x001f };
    old_node_.set_supported_hello_features(modern_features);
    old_node_.set_gcccp_bootstrap_config(
      make_gcccp_config_json(50, old_node_.port(), 8093, "old-cluster", "uuid-old", false));
    old_node_.set_bucket_bootstrap_config(
      "default",
      make_bucket_config_json(
        50, old_node_.port(), 8093, "default", "old-cluster", "uuid-old", false));
    new_node.set_supported_hello_features(modern_features);
    new_node.set_gcccp_bootstrap_config(
      make_gcccp_config_json(1, new_node.port(), 18093, "new-cluster", "uuid-new", false));
    new_node.set_bucket_bootstrap_config(
      "default",
      make_bucket_config_json(
        1, new_node.port(), 18093, "default", "new-cluster", "uuid-new", false));
    old_node_.start();
    dns_.start();
    io_guard_.io_threads.emplace_back([this]() {
      io_.run();
    });

    options.enable_tls = false;
    options.enable_dns_srv = true;
    options.preserve_bootstrap_nodes_order = true;
    options.connect_timeout = scaled_budget(2s);
    options.config_poll_interval = 50ms;
    options.config_poll_floor = 50ms;
    options.dns_config =
      couchbase::core::io::dns::dns_config{ "127.0.0.1", dns_.port(), scaled_budget(500ms) };
    std::promise<std::error_code> open_promise;
    cluster_.open(
      couchbase::core::origin{ make_credentials(), "cluster.test.local", "11210", options },
      [&](std::error_code ec) {
        open_promise.set_value(ec);
      });
    assert_success(open_promise.get_future().get(), "cluster opens at the old node");
    if (with_open_bucket) {
      std::promise<std::error_code> bucket_promise;
      cluster_.open_bucket("default", [&](std::error_code ec) {
        bucket_promise.set_value(ec);
      });
      assert_success(bucket_promise.get_future().get(), "bucket opens at the old node");
    }
  }

  void set_srv_ports(const std::vector<std::uint16_t>& ports)
  {
    std::vector<std::pair<std::string, std::uint16_t>> targets{};
    targets.reserve(ports.size());
    for (const auto port : ports) {
      targets.emplace_back("127.0.0.1", port);
    }
    dns_.set_targets(std::move(targets));
  }

  void stop_old_node()
  {
    old_node_.stop();
  }

  [[nodiscard]] auto recovered() const -> bool
  {
    return cluster_.cluster_label_listener()->cluster_labels().cluster_name == "new-cluster";
  }

  [[nodiscard]] auto close() -> std::future<void>
  {
    auto closed = std::make_shared<std::promise<void>>();
    auto result = closed->get_future();
    cluster_.close([closed]() {
      closed->set_value();
    });
    return result;
  }

  // The node that works. The caller starts it.
  loopback_kv_node new_node{};

private:
  loopback_kv_node old_node_{};
  loopback_dns_srv_server dns_{ "127.0.0.1", old_node_.port() };
  asio::io_context io_{};
  couchbase::core::cluster cluster_{ io_ };
  cluster_io_guard io_guard_{ cluster_ };
};

// A port that refuses connections. The socket is bound and does not listen, so nothing else gets
// the port.
class refusing_port
{
public:
  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return socket_.local_endpoint().port();
  }

private:
  asio::io_context io_{};
  asio::ip::tcp::socket socket_{
    io_,
    asio::ip::tcp::endpoint{ asio::ip::address_v4::loopback(), 0 },
  };
};

// The SDK queries DNS SRV again after 10 s at the earliest. The login limit keeps a rebootstrap at
// a silent node for longer than that, so an error at the node after it triggers a refresh.
auto
options_for_refresh_during_rebootstrap() -> couchbase::core::cluster_options
{
  couchbase::core::cluster_options options{};
  options.key_value_timeout = 11s;
  options.bootstrap_timeout = scaled_budget(60s);
  return options;
}

void
check_refresh_with_the_same_nodes(bool with_open_bucket)
{
  const kept_rebootstrap_counter kept{};
  loopback_kv_node silent_node{};
  silent_node.set_silent(true);
  silent_node.start();
  const refusing_port refusing{};
  moved_cluster cluster{ options_for_refresh_during_rebootstrap(), with_open_bucket };
  // The rebootstrap must not complete before the SDK has handled the refresh.
  cluster.new_node.hold_connections();
  cluster.new_node.start();

  cluster.set_srv_ports({ silent_node.port(), refusing.port(), cluster.new_node.port() });
  cluster.stop_old_node();
  assert_true(wait_until(
                [&]() {
                  return silent_node.accepted_count() >= 1;
                },
                5s),
              "the rebootstrap starts at the silent node");
  cluster.set_srv_ports({ silent_node.port(), cluster.new_node.port(), refusing.port() });

  static_cast<void>(wait_until(
    [&]() {
      return kept.count() >= 1 || silent_node.accepted_count() > 1;
    },
    20s));
  assert_eq(silent_node.accepted_count(), std::size_t{ 1 }, "connections to the silent node");
  assert_true(kept.count() >= 1, "a refresh during the rebootstrap leaves it alone");

  cluster.new_node.release_connections();
  assert_true(wait_until(
                [&]() {
                  return cluster.recovered();
                },
                5s),
              "the cluster applies the config of the new node");
  assert_eq(silent_node.accepted_count(), std::size_t{ 1 }, "connections after the recovery");
  if (with_open_bucket) {
    assert_true(wait_until(
                  [&]() {
                    return cluster.new_node.bucket_poll_count("default") >= 1;
                  },
                  5s),
                "the bucket applies the config of the new node");
  }
}

void
srv_refresh_with_the_same_nodes_keeps_the_running_rebootstrap([[maybe_unused]] context& ctx)
{
  check_refresh_with_the_same_nodes(/* with_open_bucket */ true);
}

// Only the node that refuses the connection can trigger the refresh.
void
srv_refresh_with_the_same_nodes_keeps_the_rebootstrap_without_open_buckets(
  [[maybe_unused]] context& ctx)
{
  check_refresh_with_the_same_nodes(/* with_open_bucket */ false);
}

void
check_refresh_with_other_nodes(bool keep_previous_nodes)
{
  loopback_kv_node silent_node{};
  silent_node.set_silent(true);
  silent_node.start();
  const refusing_port refusing{};
  moved_cluster cluster{ options_for_refresh_during_rebootstrap() };
  cluster.new_node.start();

  cluster.set_srv_ports({ silent_node.port(), refusing.port() });
  cluster.stop_old_node();
  assert_true(wait_until(
                [&]() {
                  return silent_node.accepted_count() >= 1;
                },
                5s),
              "the rebootstrap starts at the silent node");
  std::vector<std::uint16_t> ports{ cluster.new_node.port() };
  if (keep_previous_nodes) {
    ports.insert(ports.end(), { silent_node.port(), refusing.port() });
  }
  cluster.set_srv_ports(ports);

  assert_true(wait_until(
                [&]() {
                  return cluster.recovered();
                },
                20s),
              "the cluster applies the config of the new node");
}

void
srv_refresh_with_an_added_node_replaces_the_running_rebootstrap([[maybe_unused]] context& ctx)
{
  check_refresh_with_other_nodes(/* keep_previous_nodes */ true);
}

void
srv_refresh_with_none_of_the_nodes_replaces_the_running_rebootstrap([[maybe_unused]] context& ctx)
{
  check_refresh_with_other_nodes(/* keep_previous_nodes */ false);
}

// Without GCCCP the cluster does not connect again by itself after a failed rebootstrap. The bucket
// dials only the old node, and its errors trigger the next refresh.
void
srv_refresh_with_the_same_nodes_replaces_a_failed_rebootstrap([[maybe_unused]] context& ctx)
{
  couchbase::core::cluster_options options{};
  options.bootstrap_timeout = scaled_budget(500ms);
  options.key_value_timeout = scaled_budget(1s); // one connection for each bootstrap
  moved_cluster cluster{ options, /* with_open_bucket */ true, /* with_gcccp */ false };
  cluster.new_node.set_silent(true);
  cluster.new_node.start();

  cluster.set_srv_ports({ cluster.new_node.port() });
  cluster.stop_old_node();
  assert_true(wait_until(
                [&]() {
                  return cluster.new_node.accepted_count() >= 2;
                },
                10s),
              "the rebootstrap fails, then the bucket connects to the new node");
  cluster.new_node.set_silent(false);

  assert_true(wait_until(
                [&]() {
                  return cluster.new_node.bucket_poll_count("default") >= 1;
                },
                30s),
              "the bucket applies the config of the new node");
}

void
closing_the_cluster_during_a_rebootstrap_completes([[maybe_unused]] context& ctx)
{
  loopback_kv_node silent_node{};
  silent_node.set_silent(true);
  silent_node.start();
  moved_cluster cluster{ options_for_refresh_during_rebootstrap() };

  cluster.set_srv_ports({ silent_node.port() });
  cluster.stop_old_node();
  assert_true(wait_until(
                [&]() {
                  return silent_node.accepted_count() >= 1;
                },
                5s),
              "the rebootstrap starts at the silent node");

  assert_true(cluster.close().wait_for(scaled_budget(2s)) == std::future_status::ready,
              "the cluster closes before the rebootstrap ends");
  assert_eq(silent_node.accepted_count(), std::size_t{ 1 }, "connections to the silent node");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(delayed_forced_bucket_rebootstrap_does_not_roll_back_consumers_past_gcccp),
        {},
        timeout::network },
      { CASE(failed_gcccp_rebootstrap_resets_stale_watermarks_on_forced_bucket_commit),
        {},
        timeout::network },
      { CASE(failed_gcccp_rebootstrap_resets_stale_watermarks_on_next_gcccp_reconnect),
        {},
        timeout::network },
      { CASE(two_buckets_after_failed_gcccp_keep_highest_revision), {}, timeout::network },
      { CASE(non_gcccp_rebootstrap_with_no_open_buckets_resets_on_next_open_bucket),
        {},
        timeout::network },
      { CASE(stale_open_bucket_bootstrap_does_not_consume_pending_reset), {}, timeout::network },
      { CASE(srv_refresh_with_the_same_nodes_keeps_the_running_rebootstrap), {}, 40s },
      { CASE(srv_refresh_with_the_same_nodes_keeps_the_rebootstrap_without_open_buckets), {}, 40s },
      { CASE(srv_refresh_with_an_added_node_replaces_the_running_rebootstrap), {}, 40s },
      { CASE(srv_refresh_with_none_of_the_nodes_replaces_the_running_rebootstrap), {}, 40s },
      { CASE(srv_refresh_with_the_same_nodes_replaces_a_failed_rebootstrap), {}, 50s },
      { CASE(closing_the_cluster_during_a_rebootstrap_completes), {}, 10s },
      { CASE(concurrent_rebootstrap_and_credential_updates_are_race_and_deadlock_free),
        {},
        timeout::network },
    },
  };
}
} // namespace couchbase::test
