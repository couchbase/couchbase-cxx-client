/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2026. Couchbase, Inc.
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
#include <asio/ip/tcp.hpp>
#include <asio/ssl/context.hpp>
#include <asio/ssl/stream.hpp>
#include <asio/write.hpp>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>

namespace couchbase::test::utils
{
// Terminates TLS on a loopback port and passes the plain bytes to and from another loopback port.
class tls_relay
{
public:
  // Self-signed for 127.0.0.1, valid 2000-2099. The key belongs to no real host.
  static constexpr std::string_view certificate{ R"(-----BEGIN CERTIFICATE-----
MIIBcDCCARWgAwIBAgIUNmqS0hqL9k3Gbvgx0kQcUVrdbt0wCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJMTI3LjAuMC4xMCAXDTAwMDEwMTAwMDAwMFoYDzIwOTkxMjMx
MjM1OTU5WjAUMRIwEAYDVQQDDAkxMjcuMC4wLjEwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAATTS7CkDyqyJmeCLsPjwysXYxfzU1izq6lWS2WzPKf2oTGDqYmB2wiS
4zli9qwa/gtPzCW84K7iJ6X1M0cqr+qCo0MwQTAdBgNVHQ4EFgQUP625qyjH1QA4
RXfo5MfeeaGB3yQwDwYDVR0TAQH/BAUwAwEB/zAPBgNVHREECDAGhwR/AAABMAoG
CCqGSM49BAMCA0kAMEYCIQDQfz5n2KEV2E0uGbkr3iivJuuWZNsX7LN6Bvg7Wljp
8wIhAPt59K4jHEmjVXiBAEZ3rZ/4JSr6Hzj3DSPk7SqUMR2T
-----END CERTIFICATE-----
)" };
  static constexpr std::string_view private_key{ R"(-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgvngbtQBqLy3U+7mn
PZyNVpw6E3bWWWdqtXcirhIbsjKhRANCAATTS7CkDyqyJmeCLsPjwysXYxfzU1iz
q6lWS2WzPKf2oTGDqYmB2wiS4zli9qwa/gtPzCW84K7iJ6X1M0cqr+qC
-----END PRIVATE KEY-----
)" };

  // `configure` adjusts the TLS context before the first connection is accepted. It can replace the
  // certificate.
  explicit tls_relay(std::uint16_t target_port,
                     const std::function<void(asio::ssl::context&)>& configure = {})
    : target_{ asio::ip::make_address("127.0.0.1"), target_port }
  {
    ssl_.use_certificate(asio::buffer(certificate), asio::ssl::context::pem);
    ssl_.use_private_key(asio::buffer(private_key), asio::ssl::context::pem);
    if (configure) {
      configure(ssl_);
    }
    accept();
    thread_ = std::thread([this]() {
      io_.run();
    });
  }

  tls_relay(const tls_relay&) = delete;
  tls_relay(tls_relay&&) = delete;
  auto operator=(const tls_relay&) -> tls_relay& = delete;
  auto operator=(tls_relay&&) -> tls_relay& = delete;

  ~tls_relay()
  {
    io_.stop();
    thread_.join();
  }

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  // TLS handshakes with a client that ended with an error.
  [[nodiscard]] auto failed_handshakes() const -> std::size_t
  {
    return failed_handshakes_;
  }

private:
  struct link {
    link(asio::ip::tcp::socket socket, asio::ssl::context& ssl)
      : client{ std::move(socket), ssl }
      , server{ client.get_executor() }
    {
    }

    asio::ssl::stream<asio::ip::tcp::socket> client;
    asio::ip::tcp::socket server;
    std::array<char, 16'384> from_client{};
    std::array<char, 16'384> from_server{};
  };

  void accept()
  {
    acceptor_.async_accept([this](std::error_code ec, asio::ip::tcp::socket socket) {
      if (ec) {
        return;
      }
      auto pair = std::make_shared<link>(std::move(socket), ssl_);
      pair->client.async_handshake(
        asio::ssl::stream_base::server, [this, pair](std::error_code handshake_ec) {
          if (handshake_ec) {
            ++failed_handshakes_;
            return;
          }
          pair->server.async_connect(target_, [pair](std::error_code connect_ec) {
            if (connect_ec) {
              return;
            }
            pump(pair, pair->client, pair->server, pair->from_client);
            pump(pair, pair->server, pair->client, pair->from_server);
          });
        });
      accept();
    });
  }

  // Copies until either side fails, then closes both.
  template<typename From, typename To, typename Buffer>
  static void pump(const std::shared_ptr<link>& pair, From& from, To& to, Buffer& buffer)
  {
    from.async_read_some(
      asio::buffer(buffer), [pair, &from, &to, &buffer](std::error_code ec, std::size_t size) {
        if (ec) {
          return close(*pair);
        }
        asio::async_write(to,
                          asio::buffer(buffer.data(), size),
                          [pair, &from, &to, &buffer](std::error_code write_ec, std::size_t) {
                            if (write_ec) {
                              return close(*pair);
                            }
                            pump(pair, from, to, buffer);
                          });
      });
  }

  static void close(link& pair)
  {
    std::error_code ignored;
    pair.client.next_layer().close(ignored);
    pair.server.close(ignored);
  }

  asio::io_context io_{ 1 };
  asio::ssl::context ssl_{ asio::ssl::context::tls_server };
  asio::ip::tcp::endpoint target_;
  asio::ip::tcp::acceptor acceptor_{ io_, { asio::ip::make_address("127.0.0.1"), 0 } };
  std::uint16_t port_{ acceptor_.local_endpoint().port() };
  std::atomic_size_t failed_handshakes_{ 0 };
  std::thread thread_{};
};

} // namespace couchbase::test::utils
