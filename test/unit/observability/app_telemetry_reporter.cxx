/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 * Copyright 2026-Present Couchbase, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
 * except in compliance with the License. You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under
 * the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF
 * ANY KIND, either express or implied. See the License for the specific language governing
 * permissions and limitations under the License.
 */

#include "framework/test_registry.hxx"

#include "core/app_telemetry_meter.hxx"
#include "core/app_telemetry_reporter.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_options.hxx"
#include "core/crypto/cbcrypto.h"
#include "core/logger/logger.hxx"
#include "core/logger/redaction.hxx"
#include "core/origin.hxx"
#include "core/platform/base64.h"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/utils/connection_string.hxx"

#include <asio/buffer.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/read.hpp>
#include <asio/read_until.hpp>
#include <asio/steady_timer.hpp>
#include <asio/streambuf.hpp>
#include <asio/write.hpp>
#include <spdlog/fmt/fmt.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
template<typename T>
struct operand_printer<std::optional<T>, std::enable_if_t<operand_printer<T>::available>> {
  static constexpr bool available = true;
  [[nodiscard]] static auto to_text(const std::optional<T>& value) -> std::string
  {
    if (!value.has_value()) {
      return "none";
    }
    return operand_printer<T>::to_text(*value);
  }
};

namespace
{
using namespace std::chrono_literals;

struct captured_exchange {
  std::string request_line{};
  std::map<std::string, std::string> headers{};
  std::optional<std::uint8_t> telemetry_status{};
  std::optional<std::string> telemetry_report{};
};

auto
lowercase_ascii(std::string_view input) -> std::string
{
  std::string out;
  out.reserve(input.size());
  for (const char ch : input) {
    out.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
  }
  return out;
}

auto
trim_http_whitespace(std::string_view input) -> std::string
{
  while (!input.empty() && (input.front() == ' ' || input.front() == '\t')) {
    input.remove_prefix(1);
  }
  while (!input.empty() && (input.back() == ' ' || input.back() == '\t')) {
    input.remove_suffix(1);
  }
  return std::string{ input };
}

auto
websocket_accept_key(std::string_view session_key) -> std::string
{
  std::string salted{ session_key };
  salted.append("258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
  return couchbase::core::base64::encode(
    couchbase::core::crypto::digest(couchbase::core::crypto::Algorithm::ALG_SHA1, salted), false);
}

// Loopback WebSocket telemetry collector that records the upgrade request, completes the RFC 6455
// handshake, sends a GET_TELEMETRY command once the client session is ready, and records the binary
// telemetry report returned by app_telemetry_reporter.
class telemetry_collector
{
public:
  telemetry_collector(asio::io_context& io,
                      captured_exchange& result,
                      std::function<void()> on_complete,
                      std::uint16_t port = 0)
    : acceptor_{ io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), port } }
    , socket_{ io }
    , result_{ result }
    , on_complete_{ std::move(on_complete) }
  {
  }

  void accept()
  {
    acceptor_.async_accept(socket_, [this](std::error_code ec) {
      if (ec) {
        return;
      }
      read_handshake();
    });
  }

  // Accepts a connection already in the listen backlog, without waiting for one. Returns whether
  // there was one; serve() then answers it.
  [[nodiscard]] auto try_accept() -> bool
  {
    std::error_code ec;
    acceptor_.non_blocking(true, ec);
    acceptor_.accept(socket_, ec);
    return !ec;
  }

  void serve()
  {
    read_handshake();
  }

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return acceptor_.local_endpoint().port();
  }

  void close()
  {
    std::error_code ignored;
    acceptor_.close(ignored);
    socket_.close(ignored);
  }

private:
  void finish()
  {
    if (const auto cb = std::exchange(on_complete_, nullptr); cb) {
      cb();
    }
  }

  void read_handshake()
  {
    asio::async_read_until(
      socket_, handshake_buffer_, "\r\n\r\n", [this](std::error_code ec, std::size_t) {
        if (ec) {
          finish();
          return;
        }
        const auto data = handshake_buffer_.data();
        const std::string raw{ static_cast<const char*>(data.data()), data.size() };
        const auto header_end = raw.find("\r\n\r\n");
        if (header_end == std::string::npos) {
          finish();
          return;
        }

        parse_request(std::string_view{ raw }.substr(0, header_end));
        const auto consumed = header_end + 4;
        for (std::size_t i = consumed; i < raw.size(); ++i) {
          frame_buffer_.push_back(static_cast<std::uint8_t>(raw[i]));
        }
        handshake_buffer_.consume(raw.size());

        const auto key_it = result_.headers.find("sec-websocket-key");
        if (key_it == result_.headers.end()) {
          finish();
          return;
        }

        handshake_response_ = fmt::format("HTTP/1.1 101 Switching Protocols\r\n"
                                          "Upgrade: websocket\r\n"
                                          "Connection: Upgrade\r\n"
                                          "Sec-WebSocket-Accept: {}\r\n"
                                          "\r\n",
                                          websocket_accept_key(key_it->second));
        asio::async_write(socket_,
                          asio::buffer(handshake_response_),
                          [this](std::error_code write_ec, std::size_t) {
                            if (write_ec) {
                              finish();
                              return;
                            }
                            process_frames();
                          });
      });
  }

  void parse_request(std::string_view header_block)
  {
    const auto first_eol = header_block.find("\r\n");
    result_.request_line = std::string{ header_block.substr(0, first_eol) };
    if (first_eol == std::string_view::npos) {
      return;
    }

    auto rest = header_block.substr(first_eol + 2);
    while (!rest.empty()) {
      const auto eol = rest.find("\r\n");
      const auto line = eol == std::string_view::npos ? rest : rest.substr(0, eol);
      if (const auto colon = line.find(':'); colon != std::string_view::npos) {
        result_.headers[lowercase_ascii(line.substr(0, colon))] =
          trim_http_whitespace(line.substr(colon + 1));
      }
      if (eol == std::string_view::npos) {
        break;
      }
      rest.remove_prefix(eol + 2);
    }
  }

  void read_more_frames()
  {
    socket_.async_read_some(
      asio::buffer(read_chunk_), [this](std::error_code ec, std::size_t bytes_transferred) {
        if (ec) {
          finish();
          return;
        }
        frame_buffer_.insert(frame_buffer_.end(),
                             read_chunk_.begin(),
                             read_chunk_.begin() + static_cast<std::ptrdiff_t>(bytes_transferred));
        process_frames();
      });
  }

  void process_frames()
  {
    while (frame_buffer_.size() >= 2) {
      const std::uint8_t opcode = frame_buffer_[0] & 0x0fU;
      const bool masked = (frame_buffer_[1] & 0x80U) != 0;
      const std::uint8_t len7 = frame_buffer_[1] & 0x7fU;

      std::size_t header_len = 2;
      std::size_t payload_len = len7;
      if (len7 == 126) {
        if (frame_buffer_.size() < 4) {
          break;
        }
        header_len = 4;
        payload_len = (static_cast<std::size_t>(frame_buffer_[2]) << 8U) |
                      static_cast<std::size_t>(frame_buffer_[3]);
      } else if (len7 == 127) {
        if (frame_buffer_.size() < 10) {
          break;
        }
        header_len = 10;
        payload_len = 0;
        for (std::size_t i = 2; i < 10; ++i) {
          payload_len = (payload_len << 8U) | static_cast<std::size_t>(frame_buffer_[i]);
        }
      }

      const std::size_t mask_len = masked ? 4 : 0;
      const std::size_t total_len = header_len + mask_len + payload_len;
      if (frame_buffer_.size() < total_len) {
        break;
      }

      std::vector<std::uint8_t> payload(
        frame_buffer_.begin() + static_cast<std::ptrdiff_t>(header_len + mask_len),
        frame_buffer_.begin() + static_cast<std::ptrdiff_t>(total_len));
      if (masked) {
        for (std::size_t i = 0; i < payload.size(); ++i) {
          payload[i] ^= frame_buffer_[header_len + (i % 4)];
        }
      }
      frame_buffer_.erase(frame_buffer_.begin(),
                          frame_buffer_.begin() + static_cast<std::ptrdiff_t>(total_len));

      if (opcode == 0x09U && !telemetry_requested_) {
        telemetry_requested_ = true;
        // Unmasked server-to-client binary frame (0x82, len=1) carrying GET_TELEMETRY (0x00).
        static constexpr std::array<std::uint8_t, 3> get_telemetry_frame{
          0x82U,
          0x01U,
          0x00U,
        };
        asio::async_write(socket_,
                          asio::buffer(get_telemetry_frame),
                          [this](std::error_code write_ec, std::size_t) {
                            if (write_ec) {
                              finish();
                              return;
                            }
                            process_frames();
                          });
        return;
      }

      if (opcode == 0x02U) {
        if (!payload.empty()) {
          result_.telemetry_status = payload[0];
          result_.telemetry_report.emplace(reinterpret_cast<const char*>(payload.data() + 1),
                                           payload.size() - 1);
        }
        finish();
        return;
      }
    }
    read_more_frames();
  }

  asio::ip::tcp::acceptor acceptor_;
  asio::ip::tcp::socket socket_;
  asio::streambuf handshake_buffer_{};
  std::string handshake_response_{};
  std::array<std::uint8_t, 512> read_chunk_{};
  std::vector<std::uint8_t> frame_buffer_{};
  bool telemetry_requested_{ false };
  captured_exchange& result_;
  std::function<void()> on_complete_;
};

auto
header_value(const captured_exchange& exchange, const std::string& lower_name)
  -> std::optional<std::string>
{
  const auto it = exchange.headers.find(lower_name);
  if (it == exchange.headers.end()) {
    return std::nullopt;
  }
  return it->second;
}

void
assert_report_contains(const std::optional<std::string>& report,
                       std::string_view needle,
                       std::string_view message,
                       source_location loc = source_location::current())
{
  if (!report.has_value()) {
    fail("a telemetry report payload is delivered", loc);
  }
  assert_contains(*report, needle, message, loc);
}

auto
cluster_config_with_collector(std::uint16_t management_port, std::string path)
  -> couchbase::core::topology::configuration
{
  couchbase::core::topology::configuration config{};
  couchbase::core::topology::configuration::node node{};
  node.hostname = "127.0.0.1";
  node.node_uuid = "node-1";
  node.services_plain.management = management_port;
  node.app_telemetry_path = std::move(path);
  config.nodes.push_back(std::move(node));
  return config;
}

auto
collect_telemetry(
  const std::function<couchbase::core::origin(std::uint16_t)>& make_origin,
  const std::function<couchbase::core::topology::configuration(std::uint16_t)>& make_config)
  -> captured_exchange
{
  captured_exchange result{};
  asio::io_context io{};
  asio::steady_timer give_up{ io };
  const auto meter = std::make_shared<couchbase::core::app_telemetry_meter>();
  couchbase::core::tls_context_provider tls{};

  std::unique_ptr<couchbase::core::app_telemetry_reporter> reporter{};
  telemetry_collector collector{ io, result, [&]() {
                                  give_up.cancel();
                                  if (reporter) {
                                    reporter->stop();
                                  }
                                  collector.close();
                                } };
  collector.accept();

  auto origin = make_origin(collector.port());
  reporter = std::make_unique<couchbase::core::app_telemetry_reporter>(meter, origin, io, tls);
  reporter->update_config(make_config(collector.port()));
  meter->value_recorder("node-1", "default")
    ->update_counter(couchbase::core::app_telemetry_counter::kv_r_total);

  give_up.expires_after(4s);
  give_up.async_wait([&](std::error_code ec) {
    if (ec != asio::error::operation_aborted) {
      if (reporter) {
        reporter->stop();
      }
      collector.close();
      io.stop();
    }
  });
  io.run();

  reporter->stop();
  collector.close();
  give_up.cancel();
  io.restart();
  io.run_for(1s);
  return result;
}

auto
password_credentials() -> couchbase::core::cluster_credentials
{
  couchbase::core::cluster_credentials creds{};
  creds.username = "alice";
  creds.password = "secret";
  return creds;
}

auto
jwt_credentials() -> couchbase::core::cluster_credentials
{
  couchbase::core::cluster_credentials creds{};
  creds.jwt_token = "eyJhbGciOiJFUzI1NiJ9.payload.signature";
  return creds;
}

void
user_set_endpoint_with_password_credentials_omits_authorization_and_delivers_telemetry(
  context& /* ctx */)
{
  const auto result = collect_telemetry(
    [](std::uint16_t port) {
      couchbase::core::cluster_options options{};
      options.enable_app_telemetry = true;
      options.app_telemetry_endpoint = fmt::format("ws://127.0.0.1:{}/collect", port);
      return couchbase::core::origin{ password_credentials(), "127.0.0.1", 11210, options };
    },
    [](std::uint16_t /* port */) {
      return cluster_config_with_collector(18091, "/_p/appTelemetry");
    });

  assert_eq(result.request_line,
            std::string{ "GET /collect HTTP/1.1" },
            "the client connects to the user-set path");
  assert_eq(header_value(result, "authorization"),
            std::optional<std::string>{},
            "no Authorization header is sent to a user-set endpoint for password credentials");
  assert_eq(result.telemetry_status,
            std::optional<std::uint8_t>{ 0 },
            "GET_TELEMETRY succeeds on the unauthenticated user-set endpoint");
  assert_report_contains(result.telemetry_report,
                         "sdk_kv_r_total{",
                         "recorded metrics reach the unauthenticated user-set endpoint");
}

void
user_set_endpoint_with_jwt_credentials_omits_authorization_and_delivers_telemetry(
  context& /* ctx */)
{
  const auto result = collect_telemetry(
    [](std::uint16_t port) {
      couchbase::core::cluster_options options{};
      options.enable_app_telemetry = true;
      options.app_telemetry_endpoint = fmt::format("ws://127.0.0.1:{}/collect", port);
      return couchbase::core::origin{ jwt_credentials(), "127.0.0.1", 11210, options };
    },
    [](std::uint16_t /* port */) {
      return cluster_config_with_collector(18091, "/_p/appTelemetry");
    });

  assert_eq(result.request_line,
            std::string{ "GET /collect HTTP/1.1" },
            "the client connects to the user-set path");
  assert_eq(header_value(result, "authorization"),
            std::optional<std::string>{},
            "no Authorization header is sent to a user-set endpoint for JWT credentials");
  assert_eq(result.telemetry_status,
            std::optional<std::uint8_t>{ 0 },
            "GET_TELEMETRY succeeds on the unauthenticated user-set endpoint");
  assert_report_contains(result.telemetry_report,
                         "sdk_kv_r_total{",
                         "recorded metrics reach the unauthenticated user-set endpoint");
}

void
connection_string_endpoint_omits_authorization_and_delivers_telemetry(context& /* ctx */)
{
  const auto result = collect_telemetry(
    [](std::uint16_t port) {
      const auto connstr = couchbase::core::utils::parse_connection_string(fmt::format(
        "couchbase://127.0.0.1?app_telemetry_endpoint=ws://127.0.0.1:{}/collect", port));
      return couchbase::core::origin{ password_credentials(), connstr };
    },
    [](std::uint16_t /* port */) {
      return cluster_config_with_collector(18091, "/_p/appTelemetry");
    });

  assert_eq(result.request_line,
            std::string{ "GET /collect HTTP/1.1" },
            "the client connects to the connection-string endpoint");
  assert_eq(header_value(result, "authorization"),
            std::optional<std::string>{},
            "no Authorization header is sent to a connection-string app_telemetry_endpoint");
  assert_eq(result.telemetry_status,
            std::optional<std::uint8_t>{ 0 },
            "GET_TELEMETRY succeeds on the unauthenticated connection-string endpoint");
  assert_report_contains(result.telemetry_report,
                         "sdk_kv_r_total{",
                         "recorded metrics reach the connection-string endpoint");
}

void
cluster_config_endpoint_with_password_credentials_sends_basic_authorization(context& /* ctx */)
{
  const auto result = collect_telemetry(
    [](std::uint16_t /* port */) {
      couchbase::core::cluster_options options{};
      options.enable_app_telemetry = true;
      return couchbase::core::origin{ password_credentials(), "127.0.0.1", 11210, options };
    },
    [](std::uint16_t port) {
      return cluster_config_with_collector(port, "/_p/appTelemetry");
    });

  assert_eq(result.request_line,
            std::string{ "GET /_p/appTelemetry HTTP/1.1" },
            "the client connects to the cluster-configured path");
  assert_eq(header_value(result, "authorization"),
            std::optional<std::string>{ "Basic YWxpY2U6c2VjcmV0" },
            "a cluster-configured endpoint receives Basic authorization");
  assert_eq(result.telemetry_status,
            std::optional<std::uint8_t>{ 0 },
            "GET_TELEMETRY succeeds on the cluster-configured endpoint");
  assert_report_contains(result.telemetry_report,
                         "sdk_kv_r_total{",
                         "recorded metrics reach the cluster-configured endpoint");
}

void
cluster_config_endpoint_with_jwt_credentials_sends_bearer_authorization(context& /* ctx */)
{
  const auto result = collect_telemetry(
    [](std::uint16_t /* port */) {
      couchbase::core::cluster_options options{};
      options.enable_app_telemetry = true;
      return couchbase::core::origin{ jwt_credentials(), "127.0.0.1", 11210, options };
    },
    [](std::uint16_t port) {
      return cluster_config_with_collector(port, "/_p/appTelemetry");
    });

  assert_eq(result.request_line,
            std::string{ "GET /_p/appTelemetry HTTP/1.1" },
            "the client connects to the cluster-configured path");
  assert_eq(header_value(result, "authorization"),
            std::optional<std::string>{ "Bearer eyJhbGciOiJFUzI1NiJ9.payload.signature" },
            "a cluster-configured endpoint receives Bearer authorization");
  assert_eq(result.telemetry_status,
            std::optional<std::uint8_t>{ 0 },
            "GET_TELEMETRY succeeds on the cluster-configured endpoint");
  assert_report_contains(result.telemetry_report,
                         "sdk_kv_r_total{",
                         "recorded metrics reach the cluster-configured endpoint");
}

#ifndef _WIN32
// IOCP gives no order between a completed connect and an expired timer, and the case needs the
// connect handled first.
void
a_connect_deadline_expiring_with_the_connect_does_not_end_the_session(context& /* ctx */)
{
  constexpr auto connect_timeout = 50ms;
  captured_exchange result{};
  asio::io_context io{};
  asio::steady_timer give_up{ io };
  const auto meter = std::make_shared<couchbase::core::app_telemetry_meter>();
  couchbase::core::tls_context_provider tls{};

  std::unique_ptr<couchbase::core::app_telemetry_reporter> reporter{};
  telemetry_collector collector{ io, result, [&]() {
                                  give_up.cancel();
                                  if (reporter) {
                                    reporter->stop();
                                  }
                                  collector.close();
                                } };

  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  options.connect_timeout = connect_timeout;
  options.app_telemetry_endpoint = fmt::format("ws://127.0.0.1:{}/collect", collector.port());
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  reporter = std::make_unique<couchbase::core::app_telemetry_reporter>(meter, origin, io, tls);
  reporter->update_config(cluster_config_with_collector(18091, "/_p/appTelemetry"));
  meter->value_recorder("node-1", "default")
    ->update_counter(couchbase::core::app_telemetry_counter::kv_r_total);

  give_up.expires_after(4s);
  give_up.async_wait([&](std::error_code ec) {
    if (ec != asio::error::operation_aborted) {
      reporter->stop();
      collector.close();
      io.stop();
    }
  });

  // One handler at a time until the dialer's connection reaches the backlog: the handler that
  // issued it has armed the connect deadline. Waiting past the deadline before the io_context runs
  // again makes the connect completion and the expired deadline wait together. The epoll and kqueue
  // reactors then run the connect handler first, and the deadline must not reconnect a dialer that
  // has handed its stream to the session.
  bool connected = false;
  while (!(connected = collector.try_accept()) && io.run_one_for(1s) > 0) {
  }
  std::this_thread::sleep_for(4 * connect_timeout);
  if (connected) {
    collector.serve();
  }
  io.run();

  reporter->stop();
  collector.close();
  give_up.cancel();
  io.restart();
  io.run_for(1s);

  assert_true(connected, "the dialer connected to the collector");
  assert_eq(result.telemetry_status,
            std::optional<std::uint8_t>{ 0 },
            "the session that the connect handed its stream to answers GET_TELEMETRY");
  assert_report_contains(
    result.telemetry_report, "sdk_kv_r_total{", "recorded metrics reach the collector");
}
#endif
void
rejected_external_network_config_leaves_telemetry_meter_enabled(context& /* ctx */)
{
  asio::io_context io{};
  const auto meter = std::make_shared<couchbase::core::app_telemetry_meter>();
  couchbase::core::tls_context_provider tls{};

  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  options.network = "external";
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  couchbase::core::app_telemetry_reporter reporter(meter, origin, io, tls);

  couchbase::core::topology::configuration no_external{};
  no_external.epoch = 1;
  no_external.rev = 1;
  couchbase::core::topology::configuration::node node{};
  node.hostname = "internal-0.example.com";
  node.app_telemetry_path = "/_appTelemetry";
  node.services_plain.management = 8091;
  no_external.nodes.push_back(std::move(node));

  const auto generation = meter->generation();
  reporter.update_config(std::move(no_external));
  assert_eq(meter->generation(), generation, "a rejected configuration leaves the meter enabled");
  reporter.stop();
  io.run();
}

class log_redaction_guard
{
public:
  explicit log_redaction_guard(bool enabled)
  {
    couchbase::core::logger::set_log_redaction(enabled);
  }
  log_redaction_guard(const log_redaction_guard&) = delete;
  log_redaction_guard(log_redaction_guard&&) = delete;
  auto operator=(const log_redaction_guard&) -> log_redaction_guard& = delete;
  auto operator=(log_redaction_guard&&) -> log_redaction_guard& = delete;
  ~log_redaction_guard()
  {
    couchbase::core::logger::set_log_redaction(previous_);
  }

private:
  bool previous_{ couchbase::core::logger::is_log_redaction_enabled() };
};

// Records the SDK log lines of one test, and passes each to `on_line` on the thread that logs it.
class log_capture
{
public:
  explicit log_capture(std::function<void(std::string_view)> on_line = {})
  {
    couchbase::core::logger::register_log_callback(
      [state = state_,
       on_line = std::move(on_line)](std::string_view message,
                                     couchbase::core::logger::level level,
                                     const couchbase::core::logger::log_location& /* location */) {
        {
          const std::scoped_lock lock(state->mutex);
          state->lines.emplace_back(level, std::string{ message });
        }
        if (on_line) {
          on_line(message);
        }
      });
  }
  log_capture(const log_capture&) = delete;
  log_capture(log_capture&&) = delete;
  auto operator=(const log_capture&) -> log_capture& = delete;
  auto operator=(log_capture&&) -> log_capture& = delete;
  ~log_capture()
  {
    couchbase::core::logger::unregister_log_callback();
  }

  // The lines at `level` that contain `needle`.
  [[nodiscard]] auto at(couchbase::core::logger::level level, std::string_view needle) const
    -> std::vector<std::string>
  {
    const std::scoped_lock lock(state_->mutex);
    std::vector<std::string> out;
    for (const auto& [line_level, text] : state_->lines) {
      if (line_level == level && text.find(needle) != std::string::npos) {
        out.push_back(text);
      }
    }
    return out;
  }

  // Every line above DEBUG.
  [[nodiscard]] auto above_debug() const -> std::vector<std::string>
  {
    const std::scoped_lock lock(state_->mutex);
    std::vector<std::string> out;
    for (const auto& [line_level, text] : state_->lines) {
      if (line_level >= couchbase::core::logger::level::info) {
        out.push_back(text);
      }
    }
    return out;
  }

  [[nodiscard]] auto contains(std::string_view needle) const -> bool
  {
    const std::scoped_lock lock(state_->mutex);
    return std::any_of(state_->lines.begin(), state_->lines.end(), [needle](const auto& line) {
      return line.second.find(needle) != std::string::npos;
    });
  }

private:
  // Shared with the callback: unregistering it does not wait for a call on another thread.
  struct state {
    std::mutex mutex{};
    std::vector<std::pair<couchbase::core::logger::level, std::string>> lines{};
  };
  std::shared_ptr<state> state_{ std::make_shared<state>() };
};

// Runs `io` until `done` holds. Returns whether it did within the budget.
auto
run_until(asio::io_context& io, const std::function<bool()>& done, std::chrono::milliseconds budget)
  -> bool
{
  const auto give_up = std::chrono::steady_clock::now() + scaled_budget(budget);
  while (!done()) {
    if (std::chrono::steady_clock::now() >= give_up) {
      return false;
    }
    io.restart();
    io.run_one_for(10ms);
  }
  return true;
}

// A port that was listening a moment ago and is not any more.
auto
closed_port(asio::io_context& io) -> std::uint16_t
{
  const asio::ip::tcp::acceptor probe{
    io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
  };
  return probe.local_endpoint().port();
}

auto
user_endpoint_origin(std::uint16_t port) -> couchbase::core::origin
{
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  options.app_telemetry_endpoint = fmt::format("ws://127.0.0.1:{}/collect", port);
  return couchbase::core::origin{ password_credentials(), "127.0.0.1", 11210, options };
}

void
app_telemetry_disabled_by_the_user_is_logged_once(context& /* ctx */)
{
  const log_capture logs;
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = false;
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };

  auto config = cluster_config_with_collector(18091, "/_p/appTelemetry");
  config.rev = 1;
  reporter.update_config(config);
  config.rev = 2;
  reporter.update_config(config);
  reporter.stop();

  const auto lines = logs.at(couchbase::core::logger::level::info, "App telemetry is off");
  assert_eq(lines.size(), std::size_t{ 1 }, "the reason is logged once at INFO");
  assert_eq(logs.above_debug().size(), std::size_t{ 1 }, "nothing else above DEBUG");
  assert_contains(lines[0], "disabled by the user", "the line gives the reason");
}

void
app_telemetry_without_an_advertised_endpoint_is_logged_once(context& /* ctx */)
{
  const log_capture logs;
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };

  auto config = cluster_config_with_collector(18091, "/_p/appTelemetry");
  config.nodes[0].app_telemetry_path.reset();
  config.rev = 1;
  reporter.update_config(config);
  config.rev = 2;
  reporter.update_config(config);
  reporter.stop();

  const auto lines = logs.at(couchbase::core::logger::level::info, "App telemetry is off");
  assert_eq(lines.size(), std::size_t{ 1 }, "the reason is logged once across two configs");
  assert_eq(logs.above_debug().size(), std::size_t{ 1 }, "nothing else above DEBUG");
  assert_contains(lines[0], "does not advertise a telemetry endpoint", "the line gives the reason");
}

void
connecting_to_a_user_set_endpoint_is_logged_with_its_source(context& /* ctx */)
{
  const log_capture logs;
  const auto result = collect_telemetry(user_endpoint_origin, [](std::uint16_t /* port */) {
    return cluster_config_with_collector(18091, "/_p/appTelemetry");
  });

  assert_eq(result.telemetry_status, std::optional<std::uint8_t>{ 0 }, "the session was served");
  const auto lines = logs.at(couchbase::core::logger::level::info, "Connected to app telemetry");
  assert_eq(lines.size(), std::size_t{ 1 }, "one line at INFO");
  assert_contains(lines[0], "ws://127.0.0.1:", "the line names the endpoint");
  assert_contains(lines[0], "/collect", "the line names the endpoint path");
  assert_contains(lines[0], "(from app_telemetry_endpoint setting)", "the line names the source");
}

void
stopping_the_reporter_logs_one_disconnect(context& /* ctx */)
{
  const log_capture logs;
  const auto result = collect_telemetry(user_endpoint_origin, [](std::uint16_t /* port */) {
    return cluster_config_with_collector(18091, "/_p/appTelemetry");
  });

  assert_eq(result.telemetry_status, std::optional<std::uint8_t>{ 0 }, "the session was served");
  const auto lines =
    logs.at(couchbase::core::logger::level::info, "Disconnected from app telemetry");
  assert_eq(lines.size(), std::size_t{ 1 }, "one connection, one line at INFO");
  assert_contains(lines[0], "ws://127.0.0.1:", "the endpoint");
  assert_contains(lines[0], " after ", "the uptime");
  assert_contains(lines[0], "reporter stopped; not reconnecting", "the reason");
}

void
connecting_to_a_cluster_advertised_endpoint_is_logged_with_its_source(context& /* ctx */)
{
  const log_capture logs;
  const auto result = collect_telemetry(
    [](std::uint16_t /* port */) {
      couchbase::core::cluster_options options{};
      options.enable_app_telemetry = true;
      return couchbase::core::origin{ password_credentials(), "127.0.0.1", 11210, options };
    },
    [](std::uint16_t port) {
      return cluster_config_with_collector(port, "/_p/appTelemetry");
    });

  assert_eq(result.telemetry_status, std::optional<std::uint8_t>{ 0 }, "the session was served");
  const auto lines = logs.at(couchbase::core::logger::level::info, "Connected to app telemetry");
  assert_eq(lines.size(), std::size_t{ 1 }, "one line at INFO");
  assert_contains(lines[0], "/_p/appTelemetry", "the line names the endpoint path");
  assert_contains(lines[0], "(from cluster config)", "the line names the source");
}

#ifdef __linux__
// Linux drops a SYN to a listener whose accept queue is full, so a connect to it stays pending
// until the connect deadline ends it.
void
an_expired_connect_deadline_is_logged_as_a_timeout(context& /* ctx */)
{
  const log_capture logs;
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  asio::ip::tcp::acceptor full{ io };
  full.open(asio::ip::tcp::v4());
  full.bind(asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 });
  full.listen(0);
  const auto port = full.local_endpoint().port();

  // Queue connections until one stays pending: the queue is then full.
  std::vector<std::unique_ptr<asio::ip::tcp::socket>> queued{};
  bool pending = false;
  while (!pending && queued.size() < 16) {
    auto& socket = queued.emplace_back(std::make_unique<asio::ip::tcp::socket>(io));
    auto done = std::make_shared<bool>(false);
    socket->async_connect(full.local_endpoint(), [done](std::error_code) {
      *done = true;
    });
    io.restart();
    io.run_for(scaled_budget(200ms));
    pending = !*done;
  }
  assert_true(pending, "a connect to the listener stays pending");

  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  options.app_telemetry_endpoint = fmt::format("ws://127.0.0.1:{}/collect", port);
  options.connect_timeout = 100ms;
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };
  reporter.update_config(cluster_config_with_collector(18091, "/_p/appTelemetry"));
  io.restart();
  const auto give_up = std::chrono::steady_clock::now() + scaled_budget(5s);
  while (
    logs.at(couchbase::core::logger::level::warn, "Failed to connect to app telemetry").empty() &&
    std::chrono::steady_clock::now() < give_up) {
    io.run_one_for(10ms);
  }
  reporter.stop();

  const auto lines =
    logs.at(couchbase::core::logger::level::warn, "Failed to connect to app telemetry");
  assert_eq(lines.size(), std::size_t{ 1 }, "one failed attempt, one line at WARN");
  assert_contains(lines[0], ": connect deadline: unambiguous_timeout", "the reason and the error");
}
#endif

void
a_refused_connection_is_logged_as_a_warning_with_the_retry_delay(context& /* ctx */)
{
  const log_capture logs;
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto port = closed_port(io);
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  options.app_telemetry_endpoint = fmt::format("ws://127.0.0.1:{}/collect", port);
  // Windows reports a refused loopback connect only after about 2 s, the default connect timeout,
  // so the connect deadline must not be able to end the attempt first.
  options.connect_timeout = 20s;
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };
  reporter.update_config(cluster_config_with_collector(18091, "/_p/appTelemetry"));
  // The first retry is at least 50 ms after the failure, so stopping at the first WARN sees one.
  const auto give_up = std::chrono::steady_clock::now() + 15s;
  while (
    logs.at(couchbase::core::logger::level::warn, "Failed to connect to app telemetry").empty() &&
    std::chrono::steady_clock::now() < give_up) {
    io.run_one_for(10ms);
  }
  reporter.stop();

  const auto lines =
    logs.at(couchbase::core::logger::level::warn, "Failed to connect to app telemetry");
  assert_eq(lines.size(), std::size_t{ 1 }, "one failed attempt, one line at WARN");
  assert_contains(lines[0], fmt::format("ws://127.0.0.1:{}/collect", port), "the endpoint");
  assert_contains(lines[0], ": connection failure: ", "the reason");
  assert_contains(lines[0], "refused", "the underlying error");
  assert_eq(logs.above_debug().size(), std::size_t{ 1 }, "nothing else above DEBUG");
  assert_contains(lines[0], "; retrying in ", "the delay to the next attempt");
  assert_eq(logs.at(couchbase::core::logger::level::info, "Disconnected from app telemetry").size(),
            std::size_t{ 0 },
            "a connection that never came up has no disconnect line");
}

void
a_dropped_connection_is_logged_with_its_uptime_and_reason(context& /* ctx */)
{
  const log_capture logs;
  captured_exchange result{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  // The collector drops the connection once it has the report, and the reporter is left running.
  telemetry_collector collector{ io, result, [&]() {
                                  collector.close();
                                } };
  collector.accept();
  const auto port = collector.port();
  auto origin = user_endpoint_origin(port);
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };
  reporter.update_config(cluster_config_with_collector(18091, "/_p/appTelemetry"));
  const auto disconnected = [&]() {
    return logs.at(couchbase::core::logger::level::info, "Disconnected from app telemetry");
  };
  run_until(
    io,
    [&]() {
      return !disconnected().empty();
    },
    4s);
  reporter.stop();

  assert_eq(result.telemetry_status, std::optional<std::uint8_t>{ 0 }, "the session was served");
  const auto lines = disconnected();
  assert_eq(lines.size(), std::size_t{ 1 }, "one connection, one line at INFO");
  assert_contains(lines[0], fmt::format("ws://127.0.0.1:{}/collect", port), "endpoint");
  assert_contains(lines[0], " after ", "the uptime");
  assert_contains(lines[0], "unable to read from the app telemetry socket: ", "the reason");
  assert_contains(lines[0], "; reconnecting in ", "the delay to the next attempt");
  assert_eq(logs.above_debug().size(), std::size_t{ 2 }, "Connected and Disconnected only");
}

void
an_unusable_endpoint_setting_turns_telemetry_off_without_logging_it(context& /* ctx */)
{
  for (const std::string endpoint : {
         "ws://alice:endpoint-secret@collector.example.com:8091/collect",
         "ws://endpoint-secret@collector.example.com:8091/collect",
         "ws://collector.example.com:8091/collect?token=endpoint-secret",
         "ws://collector.example.com?token=endpoint-secret",
         "ws://collector.example.com#endpoint-secret",
         "ws://alice%3Aendpoint-secret%40collector.example.com",
         "collector.example.com:8091/endpoint-secret",
         "ws://collector.example.com:99999999999999999999/endpoint-secret",
         "ws://collector.example.com:65536/endpoint-secret",
         "ws://collector\n.example.com/endpoint-secret",
         "ws://collector.example.com/collect\r\nX-Header: endpoint-secret",
         "wss://collector.example.com:8091/endpoint-secret",
       }) {
    const log_capture logs;
    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    couchbase::core::cluster_options options{};
    options.enable_app_telemetry = true;
    options.app_telemetry_endpoint = endpoint;
    couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
    couchbase::core::app_telemetry_reporter reporter{
      std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
    };

    const auto lines = logs.above_debug();
    assert_eq(lines.size(), std::size_t{ 1 }, "logged before any config, for " + endpoint);
    assert_contains(lines[0], "App telemetry is off: ", "the event");
    assert_contains(lines[0], "not a usable endpoint", "the reason");

    auto config = cluster_config_with_collector(18091, "/_p/appTelemetry");
    config.rev = 1;
    reporter.update_config(config);
    config.rev = 2;
    reporter.update_config(config);
    reporter.stop();
    assert_eq(logs.above_debug().size(), std::size_t{ 1 }, "logged once, for " + endpoint);
    assert_true(!logs.contains("endpoint-secret"), "the value is not logged, for " + endpoint);
  }
}

void
an_immediate_attempt_on_the_next_node_is_logged_as_immediate(context& /* ctx */)
{
  const log_capture logs;
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  options.connect_timeout = 20s;
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };
  auto config = cluster_config_with_collector(closed_port(io), "/first");
  config.nodes.push_back(cluster_config_with_collector(closed_port(io), "/second").nodes[0]);
  config.nodes[1].node_uuid = "node-2";
  reporter.update_config(config);
  const auto failed = [&]() {
    return logs.at(couchbase::core::logger::level::warn, "Failed to connect to app telemetry");
  };
  run_until(
    io,
    [&]() {
      return failed().size() >= 2;
    },
    15s);
  reporter.stop();

  const auto lines = failed();
  assert_eq(lines.size(), std::size_t{ 2 }, "one line for each node");
  assert_contains(lines[0], "; retrying immediately", "the other node is next, with no delay");
  assert_contains(lines[1], "; retrying in ", "every node has failed, so the next one waits");
}

// The nodes are tried in random order, so only the rounds that start with the closed port reach the
// retry under test.
void
a_config_that_arrives_during_a_retry_does_not_start_a_second_connection(context& /* ctx */)
{
  int retries = 0;
  for (int round = 0; round < 24 && retries < 6; ++round) {
    const log_capture logs;
    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    asio::ip::tcp::acceptor open_node{
      io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
    };
    couchbase::core::cluster_options options{};
    options.enable_app_telemetry = true;
    options.connect_timeout = 20s;
    couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
    couchbase::core::app_telemetry_reporter reporter{
      std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
    };
    auto config = cluster_config_with_collector(open_node.local_endpoint().port(), "/open");
    config.nodes.push_back(cluster_config_with_collector(closed_port(io), "/closed").nodes[0]);
    config.nodes[1].node_uuid = "node-2";
    config.rev = 1;
    reporter.update_config(config);
    assert_true(run_until(
                  io,
                  [&]() {
                    return logs.contains("connected app telemetry endpoint") ||
                           logs.contains("Failed to connect to app telemetry");
                  },
                  15s),
                "the first attempt ended");
    if (logs.contains("Failed to connect to app telemetry")) {
      ++retries;
      config.rev = 2;
      reporter.update_config(config);
      run_until(
        io,
        [&]() {
          return logs.contains("connected app telemetry endpoint");
        },
        15s);
      io.restart();
      io.run_for(20ms);
    }

    int connections = 0;
    std::error_code ec{};
    open_node.non_blocking(true, ec);
    while (!ec) {
      asio::ip::tcp::socket socket{ io };
      open_node.accept(socket, ec);
      connections += ec ? 0 : 1;
    }
    reporter.stop();
    assert_eq(connections, 1, "one connection to the open node");
    assert_true(logs.at(couchbase::core::logger::level::warn, "Failed to connect").size() <= 1,
                "one attempt on the closed port");
  }
  assert_true(retries > 0, "a round reached the retry");
}

void
telemetry_is_logged_as_off_only_after_the_open_connection_ends(context& /* ctx */)
{
  const log_capture logs;
  captured_exchange result{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  bool served = false;
  telemetry_collector collector{ io, result, [&]() {
                                  served = true;
                                } };
  collector.accept();
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };
  auto config = cluster_config_with_collector(collector.port(), "/_p/appTelemetry");
  config.rev = 1;
  reporter.update_config(config);
  assert_true(run_until(
                io,
                [&]() {
                  return served;
                },
                4s),
              "the session was served");

  config.nodes[0].app_telemetry_path.reset();
  config.rev = 2;
  reporter.update_config(config);
  const auto off = [&]() {
    return logs.at(couchbase::core::logger::level::info, "App telemetry is off");
  };
  assert_eq(off().size(), std::size_t{ 0 }, "the connection is still open");

  collector.close();
  run_until(
    io,
    [&]() {
      return !off().empty();
    },
    4s);
  reporter.stop();

  const auto lines = logs.above_debug();
  assert_eq(lines.size(), std::size_t{ 3 }, "connected, disconnected, off");
  assert_contains(lines[1], "; not reconnecting", "no node is left to connect to");
  assert_contains(lines[2], "does not advertise a telemetry endpoint", "the reason");
}

void
a_config_without_endpoints_drops_the_scheduled_retry(context& /* ctx */)
{
  const log_capture logs;
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  options.connect_timeout = 20s;
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };
  auto config = cluster_config_with_collector(closed_port(io), "/_p/appTelemetry");
  config.rev = 1;
  reporter.update_config(config);
  run_until(
    io,
    [&]() {
      return logs.contains("Failed to connect to app telemetry");
    },
    15s);
  config.nodes[0].app_telemetry_path.reset();
  config.rev = 2;
  reporter.update_config(config);
  // Without a dial the io_context runs out of work once the retry timer has expired.
  io.restart();
  io.run_for(scaled_budget(5s));
  assert_true(io.stopped(), "the retry timer has expired");
  reporter.stop();

  const auto lines = logs.above_debug();
  assert_eq(lines.size(), std::size_t{ 2 }, "one failed attempt, then off");
  assert_contains(lines[0], "; retrying in ", "a retry was scheduled");
  assert_contains(lines[1], "App telemetry is off: ", "no attempt follows");
}

void
a_throwing_log_callback_does_not_stop_the_retries(context& /* ctx */)
{
  auto attempts = std::make_shared<std::atomic<int>>(0);
  bool threw = false;
  {
    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    couchbase::core::cluster_options options{};
    options.enable_app_telemetry = true;
    options.connect_timeout = 20s;
    couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
    couchbase::core::app_telemetry_reporter reporter{
      std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
    };
    couchbase::core::logger::register_log_callback(
      [attempts](std::string_view message,
                 couchbase::core::logger::level /* level */,
                 const couchbase::core::logger::log_location& /* location */) {
        if (message.find("Failed to connect to app telemetry") != std::string_view::npos) {
          ++*attempts;
        }
        throw std::runtime_error("log callback");
      });
    try {
      // The first config turns the meter off and the second one turns it on: both log.
      auto config = cluster_config_with_collector(closed_port(io), "/_p/appTelemetry");
      config.rev = 1;
      config.nodes[0].app_telemetry_path.reset();
      reporter.update_config(config);
      config.rev = 2;
      config.nodes[0].app_telemetry_path = "/_p/appTelemetry";
      reporter.update_config(config);
      run_until(
        io,
        [&]() {
          return *attempts >= 2;
        },
        15s);
    } catch (const std::runtime_error&) {
      threw = true;
    }
    couchbase::core::logger::unregister_log_callback();
    reporter.stop();
  }
  assert_true(!threw, "the exception does not leave the reporter");
  assert_true(*attempts >= 2, "a second attempt follows the first failure");
}

void
the_endpoint_is_tagged_as_system_data(context& /* ctx */)
{
  const log_capture logs;
  const log_redaction_guard redaction{ true };
  collect_telemetry(user_endpoint_origin, [](std::uint16_t /* port */) {
    return cluster_config_with_collector(18091, "/_p/appTelemetry");
  });
  {
    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    auto origin = user_endpoint_origin(closed_port(io));
    couchbase::core::app_telemetry_reporter reporter{
      std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
    };
    reporter.update_config(cluster_config_with_collector(18091, "/_p/appTelemetry"));
    run_until(
      io,
      [&]() {
        return logs.contains("Failed to connect");
      },
      15s);
    reporter.stop();
  }

  for (const auto* event : { "Connected to", "Disconnected from", "Failed to connect to" }) {
    const auto needle = fmt::format("{} app telemetry endpoint <sd>ws://127.0.0.1:", event);
    assert_true(logs.contains(needle), "tagged: " + needle);
  }
}

// Runs `io` on another thread, holds that thread in the first log line that contains `needle`, and
// stops the reporter there. Returns the lines above DEBUG.
auto
stop_while_logging(const std::string& needle,
                   asio::io_context& io,
                   couchbase::core::origin& origin,
                   couchbase::core::topology::configuration config) -> std::vector<std::string>
{
  struct gate {
    std::atomic<bool> reached{ false };
    std::promise<void> held{};
    std::promise<void> stopped{};
  };
  const auto at_line = std::make_shared<gate>();
  auto held = at_line->held.get_future();
  const log_capture logs{ [at_line, needle](std::string_view message) {
    if (message.find(needle) != std::string_view::npos && !at_line->reached.exchange(true)) {
      at_line->held.set_value();
      at_line->stopped.get_future().wait_for(scaled_budget(10s));
    }
  } };
  couchbase::core::tls_context_provider tls{};
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };
  reporter.update_config(std::move(config));
  std::thread io_thread{ [&io]() {
    io.run();
  } };
  const auto status = held.wait_for(scaled_budget(10s));
  reporter.stop();
  at_line->stopped.set_value();
  io_thread.join();
  assert_eq(status, std::future_status::ready, "the line was logged: " + needle);
  return logs.above_debug();
}

void
a_stop_before_the_error_of_a_dropped_connection_leaves_one_disconnect(context& /* ctx */)
{
  captured_exchange result{};
  asio::io_context io{};
  telemetry_collector collector{ io, result, [&]() {
                                  collector.close();
                                } };
  collector.accept();
  auto origin = user_endpoint_origin(collector.port());
  const auto lines = stop_while_logging("unable to read from app telemetry socket",
                                        io,
                                        origin,
                                        cluster_config_with_collector(18091, "/_p/appTelemetry"));

  assert_eq(lines.size(), std::size_t{ 2 }, "connected and disconnected only");
  assert_contains(lines[1], "reporter stopped; not reconnecting", "stop() logs the disconnect");
}

void
a_stop_while_a_failed_attempt_is_logged_prevents_the_next_one(context& /* ctx */)
{
  asio::io_context io{};
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  options.connect_timeout = 20s;
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  // With a second node the next attempt has no delay, so it does not depend on a timer.
  auto config = cluster_config_with_collector(closed_port(io), "/first");
  config.nodes.push_back(cluster_config_with_collector(closed_port(io), "/second").nodes[0]);
  config.nodes[1].node_uuid = "node-2";
  const auto lines =
    stop_while_logging("error from app telemetry endpoint", io, origin, std::move(config));

  assert_eq(lines.size(), std::size_t{ 1 }, "one failed attempt");
  assert_contains(lines[0], "; retrying immediately", "the next one was due at once");
}

void
a_failure_logged_late_does_not_bypass_the_backoff_of_a_later_attempt(context& /* ctx */)
{
  struct failure_times {
    std::mutex mutex{};
    std::condition_variable changed{};
    std::vector<std::chrono::steady_clock::time_point> seen{};
    std::optional<std::chrono::steady_clock::time_point> connected{};
    asio::io_context acceptor_io{};
    std::optional<asio::ip::tcp::acceptor> acceptor{};
  };
  const auto failures = std::make_shared<failure_times>();
  asio::io_context io{};
  const auto port = closed_port(io);
  // Holds the first failure in its log line until the third one is logged. The port opens at the
  // third failure: Windows takes about 2 s to refuse a connection, which would hide a missing
  // backoff, but an open port accepts one at once.
  const log_capture logs{ [failures, port](std::string_view message) {
    if (message.find("connected app telemetry endpoint") != std::string_view::npos) {
      const std::scoped_lock lock(failures->mutex);
      failures->connected = std::chrono::steady_clock::now();
      failures->changed.notify_all();
      return;
    }
    if (message.find("error from app telemetry endpoint") == std::string_view::npos) {
      return;
    }
    std::unique_lock lock(failures->mutex);
    failures->seen.push_back(std::chrono::steady_clock::now());
    if (failures->seen.size() == 3) {
      failures->acceptor.emplace(
        failures->acceptor_io,
        asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), port });
    }
    failures->changed.notify_all();
    if (failures->seen.size() == 1) {
      failures->changed.wait_for(lock, scaled_budget(10s), [&]() {
        return failures->seen.size() >= 3;
      });
    }
  } };
  const auto wait_until_holds = [failures](const std::function<bool()>& holds) {
    std::unique_lock lock(failures->mutex);
    return failures->changed.wait_for(lock, scaled_budget(10s), holds);
  };

  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  options.connect_timeout = 20s;
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  // With two nodes the first failure asks for an immediate attempt.
  auto config = cluster_config_with_collector(port, "/first");
  config.nodes.push_back(cluster_config_with_collector(port, "/second").nodes[0]);
  config.nodes[1].node_uuid = "node-2";
  config.rev = 1;
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };
  reporter.update_config(config);
  std::vector<std::thread> threads{};
  for (int t = 0; t < 2; ++t) {
    threads.emplace_back([&io]() {
      io.run();
    });
  }
  const bool held = wait_until_holds([&]() {
    return !failures->seen.empty();
  });
  // Starts the second attempt, on the last node. Its failure schedules the first backoff for the
  // third attempt, so the fourth has the second one: 200 ms, less at most 50% jitter.
  config.rev = 2;
  reporter.update_config(config);
  const bool connected = wait_until_holds([&]() {
    return failures->connected.has_value();
  });
  reporter.stop();
  for (auto& thread : threads) {
    thread.join();
  }

  assert_true(held, "the first attempt failed");
  assert_true(connected, "the fourth attempt connected");
  assert_eq(failures->seen.size(), std::size_t{ 3 }, "three attempts failed");
  assert_true(*failures->connected - failures->seen[2] >= 100ms, "the fourth attempt was delayed");
}

enum class race : std::uint8_t {
  stop_with_drop,
  stop_with_upgrade,
};

// Stops the reporter on this thread while two others run its io_context, at the moment the
// collector drops the connection or answers the upgrade. Every Connected line must have its
// Disconnected line, and the end of a connection must not be logged as a failed connect.
void
race_stop_with(race kind)
{
  for (int i = 0; i < 100; ++i) {
    const log_capture logs;
    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    asio::ip::tcp::acceptor acceptor{
      io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
    };
    auto origin = user_endpoint_origin(acceptor.local_endpoint().port());
    couchbase::core::app_telemetry_reporter reporter{
      std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
    };
    reporter.update_config(cluster_config_with_collector(18091, "/_p/appTelemetry"));

    std::vector<std::thread> threads{};
    for (int t = 0; t < 2; ++t) {
      threads.emplace_back([&io]() {
        io.run();
      });
    }
    // The collector is blocking and has its own io_context, so only the reporter runs on `io`.
    asio::io_context collector_io{};
    asio::ip::tcp::socket socket{ collector_io };
    acceptor.accept(socket);
    asio::streambuf request{};
    asio::read_until(socket, request, "\r\n\r\n");
    const std::string text{ static_cast<const char*>(request.data().data()), request.size() };
    constexpr std::string_view key_header{ "Sec-WebSocket-Key: " };
    const auto key_at = text.find(key_header) + key_header.size();
    const auto key = text.substr(key_at, text.find("\r\n", key_at) - key_at);
    const auto response = fmt::format("HTTP/1.1 101 Switching Protocols\r\n"
                                      "Upgrade: websocket\r\n"
                                      "Connection: Upgrade\r\n"
                                      "Sec-WebSocket-Accept: {}\r\n"
                                      "\r\n",
                                      websocket_accept_key(key));
    asio::write(socket, asio::buffer(response));
    std::error_code ignored{};
    if (kind == race::stop_with_drop) {
      // The first ping follows the Connected line.
      std::array<std::uint8_t, 2> ping{};
      asio::read(socket, asio::buffer(ping), ignored);
      socket.close(ignored);
    }
    // Moves the stop across the window in which the reporter handles the event.
    std::this_thread::sleep_for(std::chrono::microseconds(i * 5));
    reporter.stop();
    acceptor.close(ignored);
    for (auto& thread : threads) {
      thread.join();
    }

    const auto connected =
      logs.at(couchbase::core::logger::level::info, "Connected to app telemetry").size();
    assert_eq(
      logs.at(couchbase::core::logger::level::info, "Disconnected from app telemetry").size(),
      connected,
      "each connection has one disconnect");
    if (kind == race::stop_with_drop) {
      assert_eq(connected, std::size_t{ 1 }, "the connection was up");
    }
    // A reconnect after the drop can fail, but only after the Disconnected line.
    const auto lines = logs.above_debug();
    if (kind == race::stop_with_drop) {
      assert_contains(lines[1], "Disconnected from", "the connection does not end as a failure");
      if (lines[1].find("reporter stopped") != std::string::npos) {
        assert_eq(lines.size(), std::size_t{ 2 }, "nothing follows the stop");
      }
    } else {
      assert_eq(lines.size(), 2 * connected, "no other line above DEBUG");
    }
  }
}

void
a_stop_racing_with_a_dropped_connection_logs_one_disconnect(context& /* ctx */)
{
  race_stop_with(race::stop_with_drop);
}

void
a_stop_racing_with_the_upgrade_leaves_no_connection_without_a_disconnect(context& /* ctx */)
{
  race_stop_with(race::stop_with_upgrade);
}

// Checks the delay that follows `marker` in a logged line.
void
assert_logged_delay(const std::string& line,
                    std::string_view marker,
                    std::chrono::milliseconds::rep min_ms,
                    std::chrono::milliseconds::rep max_ms,
                    const std::string& what,
                    source_location loc = source_location::current())
{
  const auto pos = line.find(marker);
  assert_true(pos != std::string::npos, "backoff schedules a timer: " + line, loc);
  const auto ms_start = pos + marker.size();
  const auto ms_end = line.find("ms", ms_start);
  assert_true(ms_end != std::string::npos, "delay logged in milliseconds: " + line, loc);
  std::chrono::milliseconds::rep delay_ms{};
  const auto* const digits_end = line.data() + ms_end;
  const auto parsed = std::from_chars(line.data() + ms_start, digits_end, delay_ms);
  assert_true(parsed.ec == std::errc{} && parsed.ptr == digits_end,
              "the delay is a whole number of milliseconds: " + line,
              loc);
  assert_true(delay_ms >= min_ms && delay_ms <= max_ms,
              fmt::format("{}: delay={}ms stays within [{}, {}]ms", what, delay_ms, min_ms, max_ms),
              loc);
}

void
a_backoff_interval_below_100ms_retries_without_overflow(context& /* ctx */)
{
  struct interval_expectation {
    std::chrono::milliseconds interval;
    std::size_t expected_attempts;
    std::chrono::milliseconds::rep min_delay_ms;
    std::chrono::milliseconds::rep max_delay_ms;
  };
  const std::vector<interval_expectation> cases{
    { -5ms, 1U, 50, 99 }, { 0ms, 1U, 50, 99 },   { 1ms, 2U, 1, 1 },
    { 20ms, 1U, 10, 19 }, { 500ms, 1U, 50, 99 },
  };

  for (const auto& entry : cases) {
    const log_capture logs;
    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    const auto port = closed_port(io);
    couchbase::core::cluster_options options{};
    options.enable_app_telemetry = true;
    options.app_telemetry_endpoint = fmt::format("ws://127.0.0.1:{}/collect", port);
    options.app_telemetry_backoff_interval = entry.interval;
    options.connect_timeout = 20s;
    couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
    couchbase::core::app_telemetry_reporter reporter{
      std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
    };
    reporter.update_config(cluster_config_with_collector(18091, "/_p/appTelemetry"));

    const auto failed = [&]() {
      return logs.at(couchbase::core::logger::level::warn, "Failed to connect to app telemetry");
    };
    assert_true(
      run_until(
        io,
        [&]() {
          return failed().size() >= entry.expected_attempts;
        },
        15s),
      fmt::format("attempts completed for backoff_interval={}ms", entry.interval.count()));
    reporter.stop();
    io.restart();
    io.run_for(1s);

    const auto lines = failed();
    for (std::size_t i = 0; i < entry.expected_attempts; ++i) {
      assert_logged_delay(lines[i],
                          "; retrying in ",
                          entry.min_delay_ms,
                          entry.max_delay_ms,
                          fmt::format("interval={}ms attempt={}", entry.interval.count(), i + 1));
    }
  }
}

void
a_connection_that_drops_before_the_upgrade_restores_only_the_immediate_pass(context& /* ctx */)
{
  const log_capture logs;
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  options.connect_timeout = 20s;
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };
  // All three nodes share one port, so the shuffle does not change which dial connects.
  const auto port = closed_port(io);
  auto config = cluster_config_with_collector(port, "/first");
  for (const std::string path : { "/second", "/third" }) {
    config.nodes.push_back(cluster_config_with_collector(port, path).nodes[0]);
    config.nodes.back().node_uuid = "node" + path;
  }
  reporter.update_config(config);
  const auto failed = [&]() {
    return logs.at(couchbase::core::logger::level::warn, "Failed to connect to app telemetry");
  };
  const auto failures_reach = [&](std::size_t count) {
    return run_until(
      io,
      [&]() {
        return failed().size() >= count;
      },
      15s);
  };
  assert_true(failures_reach(3), "every node refused once");
  asio::ip::tcp::acceptor acceptor{
    io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), port }
  };
  acceptor.async_accept([&acceptor](std::error_code /* ec */, asio::ip::tcp::socket socket) {
    acceptor.close();
    socket.close();
  });
  assert_true(failures_reach(6), "the accepted connection dropped, and the other nodes refused");
  reporter.stop();

  const auto lines = failed();
  assert_logged_delay(
    lines[2], "; retrying in ", 50, 99, "the first pass ended, so the next dial waits");
  assert_contains(lines[3], "; retrying immediately", "a connection restarts the immediate pass");
  assert_contains(lines[4], "; retrying immediately", "the last node is untried");
  assert_logged_delay(lines[5], "; retrying in ", 100, 199, "the backoff keeps growing");
}

// Every node shares one port, and the paths tell them apart.
auto
nodes_on_one_port(std::uint16_t port, std::size_t count) -> couchbase::core::topology::configuration
{
  auto config = cluster_config_with_collector(port, "/node-1");
  for (std::size_t i = 2; i <= count; ++i) {
    config.nodes.push_back(
      cluster_config_with_collector(port, fmt::format("/node-{}", i)).nodes[0]);
    config.nodes.back().node_uuid = fmt::format("node-{}", i);
  }
  return config;
}

// Without jitter the first two backoffs are 100 and 200 ms. The jitter takes off up to half, so
// their ranges do not overlap.
void
the_first_backoff_does_not_depend_on_the_number_of_nodes(context& /* ctx */)
{
  for (const std::size_t nodes : { std::size_t{ 1 }, std::size_t{ 3 } }) {
    const log_capture logs;
    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    couchbase::core::cluster_options options{};
    options.enable_app_telemetry = true;
    options.connect_timeout = 20s;
    couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
    couchbase::core::app_telemetry_reporter reporter{
      std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
    };
    reporter.update_config(nodes_on_one_port(closed_port(io), nodes));
    const auto failed = [&]() {
      return logs.at(couchbase::core::logger::level::warn, "Failed to connect to app telemetry");
    };
    assert_true(run_until(
                  io,
                  [&]() {
                    return failed().size() > nodes;
                  },
                  20s),
                "every node refused, and then one more attempt did");
    reporter.stop();

    const auto lines = failed();
    const auto what = fmt::format("nodes={}", nodes);
    for (std::size_t i = 0; i + 1 < nodes; ++i) {
      assert_contains(lines[i], "; retrying immediately", "no backoff in the first pass, " + what);
    }
    assert_logged_delay(lines[nodes - 1], "; retrying in ", 50, 99, "first backoff, " + what);
    assert_logged_delay(lines[nodes], "; retrying in ", 100, 199, "second backoff, " + what);
  }
}

void
a_completed_upgrade_restarts_the_backoff(context& /* ctx */)
{
  const log_capture logs;
  captured_exchange result{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto port = closed_port(io);
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  options.app_telemetry_endpoint = fmt::format("ws://127.0.0.1:{}/collect", port);
  options.connect_timeout = 20s;
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };
  reporter.update_config(cluster_config_with_collector(18091, "/_p/appTelemetry"));
  assert_true(run_until(
                io,
                [&]() {
                  return logs.contains("Failed to connect to app telemetry");
                },
                15s),
              "the first attempt was refused, so the first backoff is used");

  telemetry_collector collector{ io,
                                 result,
                                 [&]() {
                                   collector.close();
                                 },
                                 port };
  collector.accept();
  const auto disconnected = [&]() {
    return logs.at(couchbase::core::logger::level::info, "Disconnected from app telemetry");
  };
  assert_true(run_until(
                io,
                [&]() {
                  return !disconnected().empty();
                },
                10s),
              "the collector dropped the connection after the upgrade");
  reporter.stop();

  assert_logged_delay(
    disconnected()[0], "; reconnecting in ", 50, 99, "the backoff after a completed upgrade");
}

// The distinct paths of nodes_on_one_port() in the first `count` lines.
auto
nodes_tried(const std::vector<std::string>& lines, std::size_t count) -> std::set<std::string>
{
  constexpr std::string_view path{ "/node-" };
  std::set<std::string> tried{};
  for (std::size_t i = 0; i < count; ++i) {
    const auto& line = lines.at(i);
    if (const auto pos = line.find(path); pos != std::string::npos) {
      tried.insert(line.substr(pos, path.size() + 1));
    }
  }
  return tried;
}

void
a_connection_that_drops_before_the_upgrade_does_not_skip_a_node(context& /* ctx */)
{
  for (const std::size_t nodes : { std::size_t{ 2 }, std::size_t{ 3 } }) {
    const log_capture logs;
    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    couchbase::core::cluster_options options{};
    options.enable_app_telemetry = true;
    couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
    couchbase::core::app_telemetry_reporter reporter{
      std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
    };
    asio::ip::tcp::acceptor acceptor{
      io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
    };
    std::function<void()> accept = [&]() {
      acceptor.async_accept([&](std::error_code ec, asio::ip::tcp::socket socket) {
        if (!ec) {
          socket.close();
          accept();
        }
      });
    };
    accept();
    reporter.update_config(nodes_on_one_port(acceptor.local_endpoint().port(), nodes));
    const auto failed = [&]() {
      return logs.at(couchbase::core::logger::level::warn, "Failed to connect to app telemetry");
    };
    assert_true(run_until(
                  io,
                  [&]() {
                    return failed().size() >= nodes;
                  },
                  15s),
                "as many connections dropped as there are nodes");
    reporter.stop();

    const auto lines = failed();
    const auto what = fmt::format("nodes={}", nodes);
    assert_eq(nodes_tried(lines, nodes).size(), nodes, "every node is dialled once, " + what);
    for (std::size_t i = 0; i + 1 < nodes; ++i) {
      assert_contains(lines[i], "; retrying immediately", "a node is untried, " + what);
    }
    assert_contains(lines[nodes - 1], "; retrying in ", "every node was tried, " + what);
  }
}

void
a_dropped_session_does_not_skip_a_node(context& /* ctx */)
{
  for (const std::size_t nodes : { std::size_t{ 2 }, std::size_t{ 3 } }) {
    const log_capture logs;
    asio::io_context io{};
    couchbase::core::tls_context_provider tls{};
    std::vector<captured_exchange> results(nodes);
    std::vector<std::unique_ptr<telemetry_collector>> collectors{};
    collectors.reserve(nodes);
    couchbase::core::topology::configuration config{};
    for (std::size_t i = 0; i < nodes; ++i) {
      auto collector = std::make_unique<telemetry_collector>(io, results[i], [&collectors, i]() {
        collectors[i]->close();
      });
      collector->accept();
      auto node =
        cluster_config_with_collector(collector->port(), fmt::format("/node-{}", i + 1)).nodes[0];
      node.node_uuid = fmt::format("node-{}", i + 1);
      config.nodes.push_back(std::move(node));
      collectors.push_back(std::move(collector));
    }
    couchbase::core::cluster_options options{};
    options.enable_app_telemetry = true;
    couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
    couchbase::core::app_telemetry_reporter reporter{
      std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
    };
    reporter.update_config(std::move(config));
    const auto disconnected = [&]() {
      return logs.at(couchbase::core::logger::level::info, "Disconnected from app telemetry");
    };
    assert_true(run_until(
                  io,
                  [&]() {
                    return disconnected().size() >= nodes;
                  },
                  10s),
                "every session dropped");
    reporter.stop();

    const auto lines = disconnected();
    const auto what = fmt::format("nodes={}", nodes);
    assert_eq(nodes_tried(lines, nodes).size(), nodes, "every node is dialled once, " + what);
    for (std::size_t i = 0; i + 1 < nodes; ++i) {
      assert_contains(lines[i], "; reconnecting immediately", "a node is untried, " + what);
    }
    assert_logged_delay(
      lines[nodes - 1], "; reconnecting in ", 50, 99, "every node was tried, " + what);
  }
}

void
a_new_configuration_restarts_the_immediate_pass(context& /* ctx */)
{
  const log_capture logs;
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  options.connect_timeout = 20s;
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };
  const auto failed = [&]() {
    return logs.at(couchbase::core::logger::level::warn, "Failed to connect to app telemetry");
  };
  const auto failures_reach = [&](std::size_t count) {
    return run_until(
      io,
      [&]() {
        return failed().size() >= count;
      },
      15s);
  };
  const auto port = closed_port(io);
  auto config = nodes_on_one_port(port, 1);
  config.rev = 1;
  reporter.update_config(config);
  assert_true(failures_reach(4), "the only node keeps refusing");
  config = nodes_on_one_port(port, 3);
  for (auto& node : config.nodes) {
    node.app_telemetry_path = "/new" + node.app_telemetry_path.value();
    node.node_uuid = "new-" + node.node_uuid;
  }
  config.rev = 2;
  reporter.update_config(config);
  assert_true(failures_reach(7), "every new node refused once");
  reporter.stop();

  const std::vector<std::string> lines{ failed().at(4), failed().at(5), failed().at(6) };
  assert_eq(nodes_tried(lines, 3).size(), std::size_t{ 3 }, "every new node is dialled once");
  for (const auto& line : lines) {
    assert_contains(line, "/new/node-", "a node of the new configuration");
  }
  assert_contains(lines[0], "; retrying immediately", "two new nodes are untried");
  assert_contains(lines[1], "; retrying immediately", "one new node is untried");
  assert_logged_delay(lines[2], "; retrying in ", 50, 99, "the backoff starts again");
}

void
a_new_configuration_during_a_dial_does_not_skip_its_first_node(context& /* ctx */)
{
  const log_capture logs;
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  options.connect_timeout = 20s;
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };
  asio::ip::tcp::acceptor acceptor{
    io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
  };
  std::vector<asio::ip::tcp::socket> connections{};
  std::function<void()> accept = [&]() {
    acceptor.async_accept([&](std::error_code ec, asio::ip::tcp::socket socket) {
      if (!ec) {
        connections.push_back(std::move(socket));
        accept();
      }
    });
  };
  accept();
  auto config = cluster_config_with_collector(closed_port(io), "/old");
  config.rev = 1;
  reporter.update_config(config);
  config = cluster_config_with_collector(acceptor.local_endpoint().port(), "/new");
  config.nodes[0].node_uuid = "node-2";
  config.rev = 2;
  reporter.update_config(config);
  const auto failed = [&]() {
    return logs.at(couchbase::core::logger::level::warn, "Failed to connect to app telemetry");
  };
  assert_true(run_until(
                io,
                [&]() {
                  return !connections.empty();
                },
                15s),
              "the new node accepted a connection");
  // A second connection would follow at once.
  io.restart();
  io.run_for(50ms);
  reporter.stop();
  assert_eq(failed().size(), std::size_t{ 1 }, "only the old node refused");
  assert_contains(failed()[0], "/old", "the dial that was in progress");
  assert_contains(failed()[0], "; retrying immediately", "the new node is untried");
  assert_eq(connections.size(), std::size_t{ 1 }, "one connection to the new node");
}

void
a_new_configuration_on_an_open_connection_does_not_skip_its_first_node(context& /* ctx */)
{
  const log_capture logs;
  captured_exchange old_result{};
  captured_exchange new_result{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  bool old_served = false;
  bool new_served = false;
  telemetry_collector old_collector{ io, old_result, [&]() {
                                      old_served = true;
                                    } };
  old_collector.accept();
  telemetry_collector new_collector{ io, new_result, [&]() {
                                      new_served = true;
                                    } };
  new_collector.accept();
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  // The old collector does not answer the ping, so a slow host must not reach this timeout.
  options.app_telemetry_ping_timeout = scaled_budget(20s);
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };
  auto config = cluster_config_with_collector(old_collector.port(), "/old");
  config.rev = 1;
  reporter.update_config(config);
  assert_true(run_until(
                io,
                [&]() {
                  return old_served;
                },
                4s),
              "the session was served");
  config = cluster_config_with_collector(new_collector.port(), "/new");
  config.nodes[0].node_uuid = "node-2";
  config.rev = 2;
  reporter.update_config(config);
  io.restart();
  io.run_for(50ms);
  assert_false(new_served, "no second connection while the first is open");
  old_collector.close();
  const auto disconnected = [&]() {
    return logs.at(couchbase::core::logger::level::info, "Disconnected from app telemetry");
  };
  assert_true(run_until(
                io,
                [&]() {
                  return new_served && !disconnected().empty();
                },
                4s),
              "the new node served the reconnect");
  reporter.stop();
  assert_contains(disconnected()[0], "/old", "the session that was open");
  assert_contains(disconnected()[0], "; reconnecting immediately", "the new node is untried");
  assert_contains(new_result.request_line, "GET /new HTTP/1.1", "the reconnect is to the new node");
}

void
a_timer_of_an_earlier_backoff_does_not_end_a_later_one(context& /* ctx */)
{
  struct failure_state {
    std::mutex mutex{};
    std::condition_variable changed{};
    std::size_t new_failures{ 0 };
    std::optional<std::size_t> failures_during_hold{};
  };
  const auto state = std::make_shared<failure_state>();
  // Holds the first failure of the new node in its log line for longer than the pending timer of
  // the old node, which is at most 399 ms.
  const log_capture logs{ [state](std::string_view message) {
    if (message.find("Failed to connect to app telemetry") == std::string_view::npos ||
        message.find("/new") == std::string_view::npos) {
      return;
    }
    std::unique_lock lock(state->mutex);
    ++state->new_failures;
    state->changed.notify_all();
    if (state->new_failures == 1) {
      state->changed.wait_for(lock, scaled_budget(600ms), [&]() {
        return state->new_failures > 1;
      });
      state->failures_during_hold = state->new_failures - 1;
      state->changed.notify_all();
    }
  } };
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };
  asio::ip::tcp::acceptor acceptor{
    io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
  };
  std::function<void()> accept = [&]() {
    acceptor.async_accept([&](std::error_code ec, asio::ip::tcp::socket socket) {
      if (!ec) {
        socket.close();
        accept();
      }
    });
  };
  accept();
  const auto port = acceptor.local_endpoint().port();
  auto config = cluster_config_with_collector(port, "/old");
  config.rev = 1;
  reporter.update_config(config);
  assert_true(
    run_until(
      io,
      [&]() {
        return logs.at(couchbase::core::logger::level::warn, "Failed to connect to app telemetry")
                 .size() >= 3;
      },
      15s),
    "the third backoff, of 200 to 399 ms, is pending");
  config = cluster_config_with_collector(port, "/new");
  config.nodes[0].node_uuid = "node-2";
  config.rev = 2;
  reporter.update_config(config);

  io.restart();
  std::vector<std::thread> threads{};
  for (int t = 0; t < 2; ++t) {
    threads.emplace_back([&io]() {
      io.run();
    });
  }
  std::optional<std::size_t> failures_during_hold{};
  {
    std::unique_lock lock(state->mutex);
    state->changed.wait_for(lock, scaled_budget(10s), [&]() {
      return state->failures_during_hold.has_value();
    });
    failures_during_hold = state->failures_during_hold;
  }
  io.stop();
  for (auto& thread : threads) {
    thread.join();
  }
  reporter.stop();
  assert_true(failures_during_hold.has_value(), "the new node refused");
  assert_eq(*failures_during_hold, std::size_t{ 0 }, "the timer of the old node started no dial");
}

void
a_new_revision_with_the_same_endpoints_does_not_restart_the_pass(context& /* ctx */)
{
  const log_capture logs;
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  options.connect_timeout = 20s;
  couchbase::core::origin origin{ password_credentials(), "127.0.0.1", 11210, options };
  couchbase::core::app_telemetry_reporter reporter{
    std::make_shared<couchbase::core::app_telemetry_meter>(), origin, io, tls
  };
  const auto failed = [&]() {
    return logs.at(couchbase::core::logger::level::warn, "Failed to connect to app telemetry");
  };
  const auto failures_reach = [&](std::size_t count) {
    return run_until(
      io,
      [&]() {
        return failed().size() >= count;
      },
      15s);
  };
  auto config = nodes_on_one_port(closed_port(io), 3);
  config.rev = 1;
  reporter.update_config(config);
  // The first dial is in progress.
  config.rev = 2;
  reporter.update_config(config);
  assert_true(failures_reach(3), "every node refused once");
  // The first backoff is in progress.
  config.rev = 3;
  reporter.update_config(config);
  assert_true(failures_reach(4), "one more attempt was refused");
  reporter.stop();

  const auto lines = failed();
  assert_eq(nodes_tried(lines, 3).size(), std::size_t{ 3 }, "the pass skips no node");
  assert_logged_delay(lines[2], "; retrying in ", 50, 99, "one pass, then the first backoff");
  assert_logged_delay(lines[3], "; retrying in ", 100, 199, "the backoff keeps growing");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(
        user_set_endpoint_with_password_credentials_omits_authorization_and_delivers_telemetry) },
      { CASE(user_set_endpoint_with_jwt_credentials_omits_authorization_and_delivers_telemetry) },
      { CASE(connection_string_endpoint_omits_authorization_and_delivers_telemetry) },
      { CASE(cluster_config_endpoint_with_password_credentials_sends_basic_authorization) },
      { CASE(cluster_config_endpoint_with_jwt_credentials_sends_bearer_authorization) },
#ifndef _WIN32
      { CASE(a_connect_deadline_expiring_with_the_connect_does_not_end_the_session) },
#endif
      { CASE(rejected_external_network_config_leaves_telemetry_meter_enabled) },
      { CASE(app_telemetry_disabled_by_the_user_is_logged_once) },
      { CASE(app_telemetry_without_an_advertised_endpoint_is_logged_once) },
      { CASE(connecting_to_a_user_set_endpoint_is_logged_with_its_source) },
      { CASE(stopping_the_reporter_logs_one_disconnect) },
      { CASE(connecting_to_a_cluster_advertised_endpoint_is_logged_with_its_source) },
      // Both wait longer for the WARN than the default budget allows.
      { CASE(a_refused_connection_is_logged_as_a_warning_with_the_retry_delay), {}, timeout::slow },
#ifdef __linux__
      { CASE(an_expired_connect_deadline_is_logged_as_a_timeout), {}, timeout::slow },
#endif
      { CASE(a_dropped_connection_is_logged_with_its_uptime_and_reason) },
      { CASE(an_unusable_endpoint_setting_turns_telemetry_off_without_logging_it) },
      { CASE(an_immediate_attempt_on_the_next_node_is_logged_as_immediate), {}, timeout::slow },
      { CASE(a_config_that_arrives_during_a_retry_does_not_start_a_second_connection),
        {},
        timeout::slow },
      { CASE(telemetry_is_logged_as_off_only_after_the_open_connection_ends) },
      { CASE(a_config_without_endpoints_drops_the_scheduled_retry), {}, timeout::slow },
      { CASE(a_throwing_log_callback_does_not_stop_the_retries), {}, timeout::slow },
      { CASE(the_endpoint_is_tagged_as_system_data), {}, timeout::slow },
      { CASE(a_stop_before_the_error_of_a_dropped_connection_leaves_one_disconnect),
        {},
        timeout::slow },
      { CASE(a_stop_while_a_failed_attempt_is_logged_prevents_the_next_one), {}, timeout::slow },
      { CASE(a_failure_logged_late_does_not_bypass_the_backoff_of_a_later_attempt),
        {},
        timeout::slow },
      { CASE(a_stop_racing_with_a_dropped_connection_logs_one_disconnect), {}, timeout::slow },
      { CASE(a_stop_racing_with_the_upgrade_leaves_no_connection_without_a_disconnect),
        {},
        timeout::slow },
      { CASE(a_backoff_interval_below_100ms_retries_without_overflow), {}, timeout::slow },
      { CASE(a_connection_that_drops_before_the_upgrade_restores_only_the_immediate_pass),
        {},
        timeout::slow },
      { CASE(the_first_backoff_does_not_depend_on_the_number_of_nodes), {}, timeout::slow },
      { CASE(a_completed_upgrade_restarts_the_backoff), {}, timeout::slow },
      { CASE(a_connection_that_drops_before_the_upgrade_does_not_skip_a_node), {}, timeout::slow },
      { CASE(a_dropped_session_does_not_skip_a_node), {}, timeout::slow },
      { CASE(a_new_configuration_restarts_the_immediate_pass), {}, timeout::slow },
      { CASE(a_new_configuration_during_a_dial_does_not_skip_its_first_node), {}, timeout::slow },
      { CASE(a_new_configuration_on_an_open_connection_does_not_skip_its_first_node),
        {},
        timeout::slow },
      { CASE(a_new_revision_with_the_same_endpoints_does_not_restart_the_pass), {}, timeout::slow },
      { CASE(a_timer_of_an_earlier_backoff_does_not_end_a_later_one), {}, timeout::slow },
    },
  };
}

} // namespace couchbase::test
