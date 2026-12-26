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

#include <asio/error.hpp>
#include <asio/ip/address_v4.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ip/udp.hpp>

#include <chrono>
#include <cstdint>
#include <functional>
#include <random>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <utility>

namespace couchbase::test::utils
{

struct loopback_udp_tcp_pair {
  asio::ip::udp::socket udp;
  asio::ip::tcp::acceptor tcp;
  std::uint16_t port;
};

// Binds both sockets to the same loopback port by probing random ports in the dynamic range,
// avoiding contiguous OS-excluded port blocks on either protocol.
inline auto
bind_loopback_udp_tcp_pair(asio::ip::udp::socket& udp, asio::ip::tcp::acceptor& tcp)
  -> std::uint16_t
{
  if (udp.is_open() || tcp.is_open()) {
    throw std::invalid_argument("bind_loopback_udp_tcp_pair requires closed sockets");
  }

  constexpr int max_attempts = 128;
  constexpr std::uint32_t min_port = 49152;
  constexpr std::uint32_t max_port = 65535;
  thread_local std::mt19937 rng = [] {
    std::random_device rd;
    const auto now =
      static_cast<std::uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count());
    const std::uint64_t tid = std::hash<std::thread::id>{}(std::this_thread::get_id());
    std::seed_seq seed{
      rd(),
      rd(),
      static_cast<std::uint32_t>(now),
      static_cast<std::uint32_t>(now >> 32U),
      static_cast<std::uint32_t>(tid),
      static_cast<std::uint32_t>(tid >> 32U),
    };
    return std::mt19937{ seed };
  }();
  std::uniform_int_distribution<std::uint32_t> dist{ min_port, max_port };

  const auto loopback = asio::ip::address_v4::loopback();
  std::uint16_t last_port = 0;
  std::error_code last_ec{};
  const char* last_step = "unknown";
  int attempts = 0;

  for (int attempt = 1; attempt <= max_attempts; ++attempt) {
    attempts = attempt;
    const auto port = static_cast<std::uint16_t>(dist(rng));
    last_port = port;
    last_ec.clear();

    std::error_code ec;
    const char* step = "tcp.open";
    tcp.open(asio::ip::tcp::v4(), ec);
    if (!ec) {
      step = "tcp.bind";
      tcp.bind({ loopback, port }, ec);
    }
    if (!ec) {
      step = "tcp.listen";
      tcp.listen(asio::socket_base::max_listen_connections, ec);
    }
    if (!ec) {
      step = "udp.open";
      udp.open(asio::ip::udp::v4(), ec);
    }
    if (!ec) {
      step = "udp.bind";
      udp.bind({ loopback, port }, ec);
    }
    if (!ec) {
      return port;
    }

    last_ec = ec;
    last_step = step;
    std::error_code ignored;
    udp.close(ignored);
    tcp.close(ignored);

    if (ec != asio::error::address_in_use && ec != asio::error::access_denied &&
        ec != std::errc::address_in_use && ec != std::errc::permission_denied) {
      break;
    }
  }

  throw std::runtime_error("no free loopback UDP/TCP port after " + std::to_string(attempts) +
                           " attempts (last step=" + last_step +
                           ", port=" + std::to_string(last_port) +
                           ", error=" + std::to_string(last_ec.value()) + " [" +
                           last_ec.category().name() + "]: " + last_ec.message() + ")");
}

template<typename ExecutionContextOrExecutor>
inline auto
bind_loopback_udp_tcp_pair(ExecutionContextOrExecutor&& ex) -> loopback_udp_tcp_pair
{
  asio::ip::udp::socket udp(ex);
  asio::ip::tcp::acceptor tcp(ex);
  const auto port = bind_loopback_udp_tcp_pair(udp, tcp);
  return { std::move(udp), std::move(tcp), port };
}

} // namespace couchbase::test::utils
