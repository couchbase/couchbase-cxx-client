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

#pragma once

#include <asio/buffer.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/address.hpp>
#include <asio/ip/udp.hpp>
#include <asio/post.hpp>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test::utils
{
inline auto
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

// Loopback UDP DNS responder that answers every SRV query with its targets.
class loopback_dns_srv_server
{
public:
  loopback_dns_srv_server(std::string target_host, std::uint16_t target_port)
    : socket_{ io_, asio::ip::udp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 } }
    , port_{ socket_.local_endpoint().port() }
    , targets_{ { std::move(target_host), target_port } }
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
    targets_ = { { std::move(target_host), target_port } };
  }

  void set_targets(std::vector<std::pair<std::string, std::uint16_t>> targets)
  {
    const std::scoped_lock lock(target_mutex_);
    targets_ = std::move(targets);
  }

  void add_target(std::string target_host, std::uint16_t target_port)
  {
    const std::scoped_lock lock(target_mutex_);
    targets_.emplace_back(std::move(target_host), target_port);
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

        std::vector<std::pair<std::string, std::uint16_t>> targets;
        {
          const std::scoped_lock lock(target_mutex_);
          targets = targets_;
        }

        // Build minimal DNS response copying the header transaction ID and question section.
        std::vector<std::uint8_t> resp(buf_.begin(),
                                       buf_.begin() + static_cast<std::ptrdiff_t>(len));
        resp[2] = 0x81; // QR=1, RD=1
        resp[3] = 0x80; // RA=1, RCODE=0
        resp[6] = 0x00;
        resp[7] = static_cast<std::uint8_t>(targets.size()); // ANCOUNT
        resp[8] = 0x00;
        resp[9] = 0x00;
        resp[10] = 0x00;
        resp[11] = 0x00;

        // Answer: pointer to QNAME at offset 12 (0xc00c), TYPE=SRV (33), CLASS=IN (1), TTL=60.
        for (const auto& [host, port] : targets) {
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
        }

        std::error_code send_ec;
        socket_.send_to(asio::buffer(resp), remote_, 0, send_ec);
        do_receive();
      });
  }

  asio::io_context io_{};
  asio::ip::udp::socket socket_;
  std::uint16_t port_;
  std::mutex target_mutex_{};
  std::vector<std::pair<std::string, std::uint16_t>> targets_;
  asio::ip::udp::endpoint remote_{};
  std::array<std::uint8_t, 512> buf_{};
  std::atomic_bool stopped_{ false };
  std::atomic<std::size_t> queries_{ 0 };
  std::thread thread_{};
};

} // namespace couchbase::test::utils
