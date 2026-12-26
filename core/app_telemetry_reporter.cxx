/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 * Copyright 2024-Present Couchbase, Inc.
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

#include "app_telemetry_reporter.hxx"

#include "app_telemetry_address.hxx"
#include "app_telemetry_meter.hxx"
#include "cluster_credentials.hxx"
#include "cluster_options.hxx"
#include "io/streams.hxx"
#include "logger/logger.hxx"
#include "logger/redaction.hxx"
#include "platform/base64.h"
#include "utils/url_codec.hxx"
#include "websocket_codec.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ssl/context.hpp>
#include <asio/steady_timer.hpp>
#include <llhttp.h>
#include <spdlog/fmt/bin_to_hex.h>
#include <spdlog/fmt/chrono.h>
#include <spdlog/fmt/fmt.h>
#include <tao/json/to_string.hpp>
#include <tao/json/value.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <random>
#include <string>
#include <string_view>
#include <utility>

namespace couchbase::core
{

namespace
{
enum class connection_state : std::uint8_t {
  disconnected,
  connecting,
  connected,
  stopped,
};

// A logging failure must not reach the connection or the reporter.
template<typename Log>
void
log_quietly(const Log& log) noexcept
{
  try {
    log();
  } catch (...) { // NOLINT(bugprone-empty-catch)
  }
}

class connection_state_listener
{
public:
  connection_state_listener() = default;
  connection_state_listener(const connection_state_listener&) = default;
  connection_state_listener(connection_state_listener&&) = default;
  auto operator=(connection_state_listener&&) -> connection_state_listener& = default;
  auto operator=(const connection_state_listener&) -> connection_state_listener& = default;
  virtual ~connection_state_listener() = default;

  virtual void on_connected(const app_telemetry_address& address,
                            std::unique_ptr<io::stream_impl>&& stream) = 0;
  virtual void on_websocket_ready(const app_telemetry_address& address) = 0;
  virtual void on_error(const app_telemetry_address& address,
                        std::error_code ec,
                        const std::string& message) = 0;
};

class telemetry_dialer : public std::enable_shared_from_this<telemetry_dialer>
{
public:
  static auto dial(app_telemetry_address address,
                   cluster_options options,
                   asio::io_context& ctx,
                   tls_context_provider& tls,
                   std::shared_ptr<connection_state_listener>&& handler)
    -> std::shared_ptr<telemetry_dialer>
  {
    auto dialer = std::make_shared<telemetry_dialer>(
      std::move(address), std::move(options), ctx, tls, std::move(handler));
    dialer->resolve_address();
    return dialer;
  }

  telemetry_dialer(app_telemetry_address address,
                   cluster_options options,
                   asio::io_context& ctx,
                   tls_context_provider& tls,
                   std::shared_ptr<connection_state_listener>&& handler)
    : address_{ std::move(address) }
    , options_{ std::move(options) }
    , ctx_(ctx)
    , tls_(tls)
    , resolve_deadline_(ctx_)
    , connect_deadline_(ctx_)
    , resolver_(ctx_)
    , handler_{ std::move(handler) }
  {
  }

  void stop()
  {
    resolver_.cancel();
    connect_deadline_.cancel();
    resolve_deadline_.cancel();
    if (stream_) {
      stream_->close([](auto /* ec */) {
      });
    }
    complete_with_error(asio::error::operation_aborted, "stop dialer");
  }

private:
  void complete_with_error(std::error_code ec, const std::string& message)
  {
    connect_deadline_.cancel();
    resolve_deadline_.cancel();
    if (auto handler = std::move(handler_); handler) {
      handler->on_error(address_, ec, message);
    }
  }

  void complete_with_success()
  {
    connect_deadline_.cancel();
    resolve_deadline_.cancel();
    if (auto handler = std::move(handler_); handler) {
      handler->on_connected(address_, std::move(stream_));
    }
  }

  // A handler acts only for the step it was started in, and only until the dialer completes. A
  // cancel does not reach an operation that has already completed, and its handler still runs, so
  // the deadline and the operation of one step can both run, and either can run after the dialer
  // completed or stopped.
  [[nodiscard]] auto is_current(std::uint64_t step) const -> bool
  {
    return handler_ != nullptr && step == step_;
  }

  void reconnect_socket(std::error_code reconnect_reason, const std::string& message)
  {
    last_error_ = reconnect_reason;
    last_message_ = message;
    const auto step = ++step_;
    stream_->close(
      [self = shared_from_this(), message, reconnect_reason, step](std::error_code ec) {
        if (!self->is_current(step)) {
          return;
        }
        if (ec) {
          log_quietly([&] {
            CB_LOG_DEBUG(
              "unable to close app telemetry socket, but continue reconnecting anyway.  {}",
              tao::json::to_string(tao::json::value{
                { "message", message },
                { "reconnect_reason",
                  fmt::format("{}, {}", reconnect_reason.value(), reconnect_reason.message()) },
                { "ec", fmt::format("{}, {}", ec.value(), ec.message()) },
              }));
          });
        }
        self->connect_socket();
      });
  }

  void connect_socket()
  {
    if (next_endpoint_ == endpoints_.end()) {
      if (!last_error_) {
        last_error_ = errc::network::no_endpoints_left;
        last_message_ = "no endpoints resolved";
      }
      return complete_with_error(last_error_, last_message_);
    }
    auto endpoint = next_endpoint_++;
    const auto step = ++step_;

    connect_deadline_.expires_after(options_.connect_timeout);
    connect_deadline_.async_wait([self = shared_from_this(), step](auto ec) {
      if (ec == asio::error::operation_aborted || !self->is_current(step)) {
        return;
      }
      return self->reconnect_socket(errc::common::unambiguous_timeout, "connect deadline");
    });

    const auto sock_opts = io::make_tcp_socket_options(options_);
    if (options_.enable_tls) {
      stream_ = std::make_unique<io::tls_stream_impl>(ctx_, tls_, sock_opts);
    } else {
      stream_ = std::make_unique<io::plain_stream_impl>(ctx_, sock_opts);
    }
    stream_->async_connect(
      endpoint->endpoint(), address_.hostname, [self = shared_from_this(), step](auto ec) {
        if (!self->is_current(step)) {
          return;
        }
        if (ec) {
          return self->reconnect_socket(ec, "connection failure");
        }
        self->complete_with_success();
      });
  }

  void resolve_address()
  {
    const auto step = step_;
    resolve_deadline_.expires_after(options_.resolve_timeout);
    resolve_deadline_.async_wait([self = shared_from_this(), step](auto ec) {
      if (ec == asio::error::operation_aborted || !self->is_current(step)) {
        return;
      }
      return self->complete_with_error(errc::common::unambiguous_timeout, "timeout on resolve");
    });
    io::async_resolve(options_.use_ip_protocol,
                      resolver_,
                      address_.hostname,
                      address_.service,
                      [self = shared_from_this(), step](auto ec, const auto& endpoints) {
                        if (!self->is_current(step)) {
                          return;
                        }
                        self->resolve_deadline_.cancel();
                        if (ec) {
                          log_quietly([&] {
                            CB_LOG_DEBUG("failed to resolve address for app telemetry socket.  {}",
                                         tao::json::to_string(tao::json::value{
                                           { "message", ec.message() },
                                           { "hostname", self->address_.hostname },
                                         }));
                          });
                          return self->complete_with_error(
                            ec, "failed to resolve app telemetry socket");
                        }

                        self->endpoints_ = endpoints;
                        self->next_endpoint_ = self->endpoints_.begin();
                        self->connect_socket();
                      });
  }

  app_telemetry_address address_;
  cluster_options options_;
  asio::io_context& ctx_;
  tls_context_provider& tls_;
  asio::steady_timer resolve_deadline_;
  asio::steady_timer connect_deadline_;
  asio::ip::tcp::resolver resolver_;
  // Null once the dialer has completed: is_current() is false for every step from then on.
  std::shared_ptr<connection_state_listener> handler_;
  // Resolution, then one step per connect attempt and per close before a reconnect.
  std::uint64_t step_{ 0 };
  std::error_code last_error_{};
  std::string last_message_{};
  std::unique_ptr<io::stream_impl> stream_{};
  asio::ip::tcp::resolver::results_type endpoints_{};
  asio::ip::tcp::resolver::results_type::iterator next_endpoint_{};
};

enum class app_telemetry_opcode : std::uint8_t {
  GET_TELEMETRY = 0x00,
};

constexpr auto
is_valid_app_telemetry_opcode(std::byte opcode) -> bool
{
  return opcode == static_cast<std::byte>(app_telemetry_opcode::GET_TELEMETRY);
}

enum class app_telemetry_status : std::uint8_t {
  SUCCESS = 0x00,
  UNKNOWN_COMMAND = 0x01,
};

class websocket_session
  : public websocket_callbacks
  , public std::enable_shared_from_this<websocket_session>
{
public:
  static auto start(asio::io_context& ctx,
                    app_telemetry_address address,
                    std::optional<cluster_credentials> credentials,
                    std::unique_ptr<io::stream_impl>&& stream,
                    std::shared_ptr<app_telemetry_meter> meter,
                    std::shared_ptr<connection_state_listener> reporter,
                    std::chrono::milliseconds ping_interval,
                    std::chrono::milliseconds ping_timeout) -> std::shared_ptr<websocket_session>
  {
    auto handler = std::make_shared<websocket_session>(ctx,
                                                       std::move(address),
                                                       std::move(credentials),
                                                       std::move(stream),
                                                       std::move(meter),
                                                       std::move(reporter),
                                                       ping_interval,
                                                       ping_timeout);
    handler->start();
    return handler;
  }

  websocket_session(asio::io_context& ctx,
                    app_telemetry_address address,
                    std::optional<cluster_credentials> credentials,
                    std::unique_ptr<io::stream_impl>&& stream,
                    std::shared_ptr<app_telemetry_meter> meter,
                    std::shared_ptr<connection_state_listener> reporter,
                    std::chrono::milliseconds ping_interval,
                    std::chrono::milliseconds ping_timeout)
    : ctx_{ ctx }
    , address_{ std::move(address) }
    , credentials_{ std::move(credentials) }
    , stream_{ std::move(stream) }
    , meter_{ std::move(meter) }
    , reporter_{ std::move(reporter) }
    , codec_{ this }
    , ping_interval_timer_{ ctx_ }
    , ping_timeout_timer_{ ctx_ }
    , ping_interval_{ ping_interval }
    , ping_timeout_{ ping_timeout }
  {
  }

  void stop()
  {
    {
      const std::scoped_lock lock(mutex_);
      // The reporter and an error can stop the session at the same time. Only one closes the
      // stream.
      if (!is_running_.exchange(false)) {
        return;
      }
      ping_interval_timer_.cancel();
      ping_timeout_timer_.cancel();
    }
    stream_->close([](auto /* ec */) {
    });
  }

  [[nodiscard]] auto address() const -> const app_telemetry_address&
  {
    return address_;
  }

  void stop_and_error(std::error_code ec, const std::string& message)
  {
    stop();
    std::shared_ptr<connection_state_listener> reporter{};
    {
      const std::scoped_lock lock(mutex_);
      reporter = std::move(reporter_);
    }
    if (reporter) {
      reporter->on_error(address_, ec, message);
    }
  }

  void send_ping(const websocket_codec& ws)
  {
    write_buffer(ws.ping());
    start_write();

    const std::scoped_lock lock(mutex_);
    // stop() cancels the timers under this mutex. A timer armed after that would keep the session
    // alive until it expires.
    if (!is_running_) {
      return;
    }
    ping_timeout_timer_.expires_after(ping_timeout_);
    ping_timeout_timer_.async_wait([self = shared_from_this()](auto ec) {
      if (ec == asio::error::operation_aborted) {
        return;
      }
      log_quietly([&] {
        CB_LOG_DEBUG("app telemetry websocket did not respond in time for ping request.  {}",
                     tao::json::to_string(tao::json::value{
                       { "ping_interval", fmt::format("{}", self->ping_interval_) },
                       { "ping_timeout", fmt::format("{}", self->ping_timeout_) },
                       { "hostname", self->address_.hostname },
                     }));
      });
      self->stop_and_error(errc::common::unambiguous_timeout, "server did not respond in time");
    });

    ping_interval_timer_.expires_after(ping_interval_);
    ping_interval_timer_.async_wait([self = shared_from_this(), &ws](auto ec) {
      if (ec == asio::error::operation_aborted) {
        return;
      }
      self->send_ping(ws);
    });
  }

  void on_ready(const websocket_codec& ws) override
  {
    std::shared_ptr<connection_state_listener> reporter{};
    {
      const std::scoped_lock lock(mutex_);
      reporter = reporter_;
    }
    if (reporter) {
      reporter->on_websocket_ready(address_);
    }
    send_ping(ws);
  }

  void on_text(const websocket_codec& /* ws */, gsl::span<std::byte> payload) override
  {
    log_quietly([&] {
      CB_LOG_DEBUG("text messages are not supported.  {}",
                   tao::json::to_string(tao::json::value{
                     { "payload", base64::encode(payload) },
                     { "hostname", address_.hostname },
                   }));
    });
    return stop_and_error(errc::network::protocol_error, "unsupported frame: text");
  }

  void on_binary(const websocket_codec& ws, gsl::span<std::byte> payload) override
  {
    if (payload.empty()) {
      log_quietly([&] {
        CB_LOG_DEBUG("binary message has to be at least a byte.  {}",
                     tao::json::to_string(tao::json::value{
                       { "payload", base64::encode(payload) },
                       { "hostname", address_.hostname },
                     }));
      });
      return stop_and_error(errc::network::protocol_error, "the payload is too small");
    }
    if (!is_valid_app_telemetry_opcode(payload[0])) {
      log_quietly([&] {
        CB_LOG_DEBUG("binary message has unknown opcode.  {}",
                     tao::json::to_string(tao::json::value{
                       { "payload", base64::encode(payload) },
                       { "hostname", address_.hostname },
                     }));
      });
      return stop_and_error(errc::network::protocol_error,
                            fmt::format("invalid opcode: {}", payload[0]));
    }

    auto opcode = static_cast<app_telemetry_opcode>(payload[0]);
    switch (opcode) {
      case app_telemetry_opcode::GET_TELEMETRY: {
        std::vector<std::byte> response{};
        response.emplace_back(static_cast<std::byte>(app_telemetry_status::SUCCESS));
        meter_->generate_report(response);
        write_buffer(ws.binary({ response.data(), response.size() }));
        start_write();
      } break;
    }
  }

  void on_ping(const websocket_codec& ws, gsl::span<std::byte> payload) override
  {
    write_buffer(ws.pong(payload));
    start_write();
  }

  void on_pong(const websocket_codec& /* ws */, gsl::span<std::byte> /* payload */) override
  {
    const std::scoped_lock lock(mutex_);
    ping_timeout_timer_.cancel();
  }

  void on_close(const websocket_codec& /* ws */, gsl::span<std::byte> payload) override
  {
    log_quietly([&] {
      CB_LOG_DEBUG("remote peer closed WebSocket.  {}",
                   tao::json::to_string(tao::json::value{
                     { "payload", base64::encode(payload) },
                     { "hostname", address_.hostname },
                   }));
    });
    return stop_and_error({}, "server sent close message");
  }

  void on_error(const websocket_codec& /* ws */, const std::string& message) override
  {
    log_quietly([&] {
      CB_LOG_DEBUG("error from WebSocket codec.  {}",
                   tao::json::to_string(tao::json::value{
                     { "message", message },
                     { "hostname", address_.hostname },
                   }));
    });

    return stop_and_error(errc::network::protocol_error,
                          fmt::format("websocket error: {}", message));
  }

private:
  auto build_handshake_message() -> std::vector<std::byte>
  {
    std::string authorization_header{};
    if (auto credentials = credentials_; credentials.has_value()) {
      std::string auth{};
      if (credentials->uses_jwt()) {
        auth = fmt::format("Bearer {}", credentials->jwt_token);
      } else {
        auto username_and_password =
          fmt::format("{}:{}", credentials->username, credentials->password);
        auth = fmt::format("Basic {}",
                           base64::encode(gsl::as_bytes(gsl::span{
                             username_and_password.data(), username_and_password.size() })));
      }
      authorization_header = fmt::format("Authorization: {}\r\n", auth);
    }
    auto message = fmt::format("GET {} HTTP/1.1\r\n"
                               "{}"
                               "Upgrade: websocket\r\n"
                               "Connection: Upgrade\r\n"
                               "Host: {}:{}\r\n"
                               "Sec-WebSocket-Version: 13\r\n"
                               "Sec-WebSocket-Key: {}\r\n"
                               "\r\n",
                               address_.path,
                               authorization_header,
                               address_.hostname,
                               address_.service,
                               codec_.session_key());
    return {
      reinterpret_cast<const std::byte*>(message.data()),
      reinterpret_cast<const std::byte*>(message.data()) + message.size(),
    };
  }

  void write_buffer(std::vector<std::byte>&& buffer)
  {
    const std::scoped_lock lock(mutex_);
    buffers_.emplace(std::move(buffer));
  }

  void start()
  {
    is_running_ = true;
    write_buffer(build_handshake_message());
    start_write();
  }

  void start_write()
  {
    if (!is_running_) {
      return;
    }

    bool should_post = false;
    {
      const std::scoped_lock lock(mutex_);
      if (!is_writing_) {
        is_writing_ = true;
        should_post = true;
      }
    }
    if (should_post) {
      asio::post(stream_->get_executor(), [self = shared_from_this()]() {
        self->do_write();
      });
    }
  }

  void do_write()
  {
    write_buffers_.clear();
    std::vector<std::vector<std::byte>> active_buffers;

    {
      const std::scoped_lock lock(mutex_);
      if (buffers_.empty()) {
        is_writing_ = false;
        return;
      }
      active_buffers.reserve(buffers_.size());
      write_buffers_.reserve(buffers_.size());

      while (!buffers_.empty()) {
        active_buffers.emplace_back(std::move(buffers_.front()));
        buffers_.pop();
        write_buffers_.emplace_back(asio::buffer(active_buffers.back()));
      }
    }

    stream_->async_write(io::const_buffer_span{ write_buffers_.data(), write_buffers_.size() },
                         [self = shared_from_this(), active_buffers = std::move(active_buffers)](
                           auto ec, auto bytes_transferred) mutable {
                           if (ec == asio::error::operation_aborted) {
                             return;
                           }
                           self->handle_write(ec, bytes_transferred);
                         });
    start_read();
  }

  void handle_write(std::error_code ec, std::size_t /* bytes_transferred */)
  {
    if (!is_running_) {
      const std::scoped_lock lock(mutex_);
      is_writing_ = false;
      return;
    }
    if (ec) {
      {
        const std::scoped_lock lock(mutex_);
        is_writing_ = false;
      }
      log_quietly([&] {
        CB_LOG_DEBUG("unable to write to app telemetry socket.  {}",
                     tao::json::to_string(tao::json::value{
                       { "message", ec.message() },
                       { "hostname", address_.hostname },
                     }));
      });
      return stop_and_error(ec, "failed to write to app telemetry socket");
    }

    bool has_more = false;
    {
      const std::scoped_lock lock(mutex_);
      if (buffers_.empty()) {
        is_writing_ = false;
      } else {
        has_more = true;
      }
    }
    if (has_more) {
      asio::post(stream_->get_executor(), [self = shared_from_this()]() {
        self->do_write();
      });
    }
  }

  void start_read()
  {
    if (!is_running_) {
      return;
    }

    if (!is_reading_) {
      is_reading_ = true;
      do_read();
    }
  }

  void do_read()
  {
    stream_->async_read_some(asio::buffer(read_buffer_),
                             [self = shared_from_this()](auto ec, auto bytes_transferred) {
                               if (ec == asio::error::operation_aborted) {
                                 return;
                               }
                               self->handle_read(ec, bytes_transferred);
                             });
  }

  void handle_read(std::error_code ec, std::size_t bytes_transferred)
  {
    if (!is_running_) {
      return;
    }
    if (ec) {
      is_reading_ = false;
      log_quietly([&] {
        CB_LOG_DEBUG("unable to read from app telemetry socket.  {}",
                     tao::json::to_string(tao::json::value{
                       { "message", ec.message() },
                       { "hostname", address_.hostname },
                     }));
      });
      return stop_and_error(ec, "unable to read from the app telemetry socket");
    }
    codec_.feed(gsl::span(read_buffer_.data(), bytes_transferred));
    do_read();
  }

  asio::io_context& ctx_;
  app_telemetry_address address_;
  std::optional<cluster_credentials> credentials_;
  std::unique_ptr<io::stream_impl> stream_;
  std::shared_ptr<app_telemetry_meter> meter_;
  std::shared_ptr<connection_state_listener> reporter_;
  websocket_codec codec_;

  asio::steady_timer ping_interval_timer_;
  asio::steady_timer ping_timeout_timer_;
  std::chrono::milliseconds ping_interval_;
  std::chrono::milliseconds ping_timeout_;

  std::atomic<bool> is_running_{ false };
  std::queue<std::vector<std::byte>> buffers_;
  std::vector<asio::const_buffer> write_buffers_{};
  // Guards the write queue, the ping timers and reporter_.
  std::mutex mutex_;
  bool is_writing_{ false };
  std::array<std::byte, 1024> read_buffer_{};
  std::atomic<bool> is_reading_{ false };
};

class backoff_calculator
{
public:
  backoff_calculator() = default;
  backoff_calculator(const backoff_calculator&) = default;
  backoff_calculator(backoff_calculator&&) = default;
  auto operator=(backoff_calculator&&) -> backoff_calculator& = default;
  auto operator=(const backoff_calculator&) -> backoff_calculator& = default;
  virtual ~backoff_calculator() = default;

  [[nodiscard]] virtual auto retry_after(std::size_t retry_attempts) const
    -> std::chrono::milliseconds = 0;
};

class no_backoff : public backoff_calculator
{
public:
  [[nodiscard]] auto retry_after(std::size_t /* retry_attempts */) const
    -> std::chrono::milliseconds override
  {
    return std::chrono::milliseconds::zero();
  }
};

class exponential_backoff_with_jitter : public backoff_calculator
{
public:
  exponential_backoff_with_jitter(std::chrono::milliseconds min,
                                  std::chrono::milliseconds max,
                                  double factor,
                                  double jitter_factor)
    : min_{ static_cast<double>(min.count()) }
    , max_{ static_cast<double>(max.count()) }
    , factor_{ factor }
    , jitter_factor_{ jitter_factor }
  {
  }

  [[nodiscard]] auto retry_after(std::size_t retry_attempts) const
    -> std::chrono::milliseconds override
  {
    double backoff = min_ * std::pow(factor_, static_cast<double>(retry_attempts));
    backoff = std::max(std::min(backoff, max_), min_);

    const double jitter = calculate_jitter(backoff);
    backoff += jitter;

    return std::chrono::milliseconds(static_cast<std::uint64_t>(backoff));
  }

private:
  [[nodiscard]] auto calculate_jitter(double backoff) const -> double
  {
    if (backoff == 0) {
      return 0;
    }

    static thread_local std::default_random_engine gen{ std::random_device{}() };

    const double jitter_offset = (backoff * 100.0 * jitter_factor_) / 100.0;
    auto low_bound = static_cast<std::int64_t>(std::max(min_ - backoff, -jitter_offset));
    auto high_bound = static_cast<std::int64_t>(std::min(max_ - backoff, jitter_offset));

    std::uniform_int_distribution<std::int64_t> dis(low_bound, high_bound);
    return static_cast<double>(dis(gen));
  }

  double min_;
  double max_;
  double factor_;
  double jitter_factor_;
};

} // namespace

class app_telemetry_reporter_impl
  : public std::enable_shared_from_this<app_telemetry_reporter_impl>
  , public connection_state_listener
{
public:
  app_telemetry_reporter_impl(std::shared_ptr<app_telemetry_meter> meter,
                              origin& origin,
                              asio::io_context& ctx,
                              tls_context_provider& tls)
    : meter_{ std::move(meter) }
    , origin_{ origin }
    , ctx_{ ctx }
    , tls_{ tls }
    , backoff_{ std::in_place, ctx }
    , exponential_backoff_calculator_{
      std::chrono::milliseconds{ 100 },
      origin_.options().app_telemetry_backoff_interval,
      2 /* backoff factor */,
      0.5 /* jitter factor */,
    }
  {
    if (!origin_.options().enable_app_telemetry) {
      meter_->disable();
      log_off("disabled by the user");
      return;
    }
    if (origin_.options().app_telemetry_endpoint.empty()) {
      return;
    }
    const auto url =
      couchbase::core::utils::string_codec::url_parse(origin_.options().app_telemetry_endpoint);
    if (url.host.empty() || url.scheme != "ws") {
      meter_->disable();
      // The value is not logged: it can hold credentials.
      log_off("the app_telemetry_endpoint setting is not a usable endpoint "
              "(expected ws://host[:port][/path])");
      return;
    }
    addresses_.push_back({
      url.host,
      std::to_string(url.port),
      url.path,
      {},
    });
  }

  void stop()
  {
    std::shared_ptr<telemetry_dialer> dialer{};
    std::shared_ptr<websocket_session> session{};
    std::optional<std::chrono::milliseconds> uptime{};
    {
      const std::scoped_lock lock(config_mutex_);
      websocket_state_ = connection_state::stopped;
      dialer = std::move(dialer_);
      backoff_.reset();
      session = std::move(websocket_session_);
      uptime = take_uptime();
    }

    meter_->disable();
    if (dialer) {
      dialer->stop();
    }
    if (session) {
      session->stop();
      if (uptime.has_value()) {
        log_disconnected(session->address(), *uptime, {}, "reporter stopped", std::nullopt);
      }
    }
  }

  void on_connected(const app_telemetry_address& address,
                    std::unique_ptr<io::stream_impl>&& stream) override
  {
    const std::string stream_id{ stream->id() };
    {
      const std::scoped_lock lock(config_mutex_);
      if (websocket_state_ == connection_state::stopped) {
        return;
      }
      dialer_ = nullptr;
      ready_since_.reset();
      if (backoff_) {
        backoff_->cancel();
      }
      websocket_state_ = connection_state::connected;
      // SDK-RFC 84: a user-set app_telemetry_endpoint is unauthenticated; cluster-configured
      // management endpoints authenticate with the cluster credentials.
      std::optional<cluster_credentials> credentials{};
      if (origin_.options().app_telemetry_endpoint.empty()) {
        credentials = origin_.credentials();
      }
      websocket_session_ = websocket_session::start(ctx_,
                                                    address,
                                                    std::move(credentials),
                                                    std::move(stream),
                                                    meter_,
                                                    shared_from_this(),
                                                    origin_.options().app_telemetry_ping_interval,
                                                    origin_.options().app_telemetry_ping_timeout);
      retry_backoff_calculator_ = &no_backoff_calculator_;
      ++next_address_index_;
    }
    log_quietly([&] {
      CB_LOG_DEBUG("connected app telemetry endpoint.  {}",
                   tao::json::to_string(tao::json::value{
                     { "stream", stream_id },
                     { "hostname", address.hostname },
                   }));
    });
  }

  void on_websocket_ready(const app_telemetry_address& address) override
  {
    {
      const std::scoped_lock lock(config_mutex_);
      if (websocket_state_ == connection_state::stopped) {
        return;
      }
      connection_attempt_ = 0;
      ready_since_ = std::chrono::steady_clock::now();
    }
    log_quietly([&] {
      CB_LOG_INFO("Connected to app telemetry endpoint {} (from {})",
                  logger::system_data(endpoint_url(address)),
                  origin_.options().app_telemetry_endpoint.empty()
                    ? "cluster config"
                    : "app_telemetry_endpoint setting");
    });
  }

  void on_error(const app_telemetry_address& address,
                std::error_code ec,
                const std::string& message) override
  {
    if (ec == asio::error::operation_aborted) {
      return;
    }
    std::optional<std::chrono::milliseconds> uptime{};
    std::optional<app_telemetry_address> next_address{};
    std::chrono::milliseconds backoff{};
    std::size_t attempt{};
    std::uint64_t dial_count{};
    {
      const std::scoped_lock lock(config_mutex_);
      if (websocket_state_ == connection_state::stopped) {
        return;
      }
      websocket_state_ = connection_state::disconnected;
      websocket_session_ = nullptr;
      uptime = take_uptime();
      dial_count = dial_count_;
      if (!addresses_.empty()) {
        attempt = ++connection_attempt_;
        ++next_address_index_;
        if (next_address_index_ >= addresses_.size()) {
          static thread_local std::default_random_engine gen{ std::random_device{}() };
          std::shuffle(addresses_.begin(), addresses_.end(), gen);
          next_address_index_ = 0;
          retry_backoff_calculator_ = &exponential_backoff_calculator_;
        }
        next_address = addresses_[next_address_index_];
        backoff = retry_backoff_calculator_->retry_after(attempt);
      }
    }

    if (!next_address.has_value()) {
      log_end(address, uptime, ec, message, std::nullopt);
      return log_off(not_advertised);
    }
    log_end(address, uptime, ec, message, backoff);
    log_quietly([&] {
      CB_LOG_DEBUG("error from app telemetry endpoint, reconnecting in {}.  {}",
                   backoff,
                   tao::json::to_string(tao::json::value{
                     { "message", message },
                     { "ec", fmt::format("{}, {}", ec.value(), ec.message()) },
                     { "connection_attempt", attempt },
                     { "hostname", address.hostname },
                     { "next_hostname", next_address->hostname },
                   }));
    });

    const std::scoped_lock lock(config_mutex_);
    // stop() or update_config() can have run while the lines above were logged. A dial that
    // ran since then handles its own failure.
    if (websocket_state_ != connection_state::disconnected || !backoff_ || addresses_.empty() ||
        dial_count_ != dial_count) {
      return;
    }
    if (backoff == std::chrono::milliseconds::zero()) {
      return dial(*next_address);
    }
    backoff_->expires_after(backoff);
    backoff_->async_wait([self = shared_from_this(), address = *next_address](auto ec) {
      if (ec == asio::error::operation_aborted) {
        return;
      }
      const std::scoped_lock lock(self->config_mutex_);
      // A config can have removed every endpoint during the wait.
      if (self->websocket_state_ == connection_state::disconnected && !self->addresses_.empty()) {
        self->dial(address);
      }
    });
  }

  void update_config(topology::configuration&& config)
  {
    if (!origin_.options().enable_app_telemetry) {
      meter_->disable();
      return;
    }
    bool is_off{ false };
    {
      const std::scoped_lock lock(config_mutex_);
      if (websocket_state_ == connection_state::stopped) {
        return;
      }
      if (!config.has_address_for(origin_.options().network)) {
        CB_LOG_ERROR(
          R"(ignoring app telemetry configuration rev={} because no node has an address on network "{}")",
          config.rev_str(),
          origin_.options().network);
        return;
      }
      if (!revision_tracker_.accept(config)) {
        return;
      }
      meter_->update_config(config);

      if (origin_.options().app_telemetry_endpoint.empty()) {
        addresses_ = get_app_telemetry_addresses(
          config, origin_.options().enable_tls, origin_.options().network);
        next_address_index_ = 0;
      }

      if (addresses_.empty()) {
        meter_->disable();
        // An open connection stays up until it ends, and on_error() logs the line then.
        is_off = websocket_state_ == connection_state::disconnected;
      } else {
        meter_->enable();
        if (websocket_state_ == connection_state::disconnected) {
          dial(addresses_[next_address_index_]);
        }
      }
    }
    if (is_off) {
      log_off(not_advertised);
    }
  }

private:
  static constexpr std::string_view not_advertised{
    "the cluster does not advertise a telemetry endpoint"
  };

  // Called with config_mutex_ held. The dialer calls back only from the io_context, never from
  // dial().
  void dial(const app_telemetry_address& address)
  {
    websocket_state_ = connection_state::connecting;
    ++dial_count_;
    dialer_ = telemetry_dialer::dial(address, origin_.options(), ctx_, tls_, shared_from_this());
  }

  [[nodiscard]] auto endpoint_url(const app_telemetry_address& address) const -> std::string
  {
    return fmt::format("{}://{}:{}{}",
                       origin_.options().enable_tls ? "wss" : "ws",
                       address.hostname,
                       address.service,
                       address.path);
  }

  // Logs once per reporter, so a later config that still advertises nothing stays silent.
  void log_off(std::string_view reason)
  {
    if (off_logged_.exchange(true)) {
      return;
    }
    log_quietly([&] {
      CB_LOG_INFO("App telemetry is off: {}", reason);
    });
  }

  // Called with config_mutex_ held. Empty when no WebSocket session has completed its upgrade since
  // the last call. Clearing it makes the disconnect of a session log once, whichever of on_error()
  // and stop() sees it first.
  auto take_uptime() -> std::optional<std::chrono::milliseconds>
  {
    const auto since = std::exchange(ready_since_, std::nullopt);
    if (!since.has_value()) {
      return std::nullopt;
    }
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() -
                                                                 *since);
  }

  static auto describe_reason(const std::string& reason, std::error_code ec) -> std::string
  {
    return ec ? fmt::format("{}: {}", reason, ec.message()) : reason;
  }

  static auto describe_next_attempt(std::string_view action,
                                    std::optional<std::chrono::milliseconds> delay) -> std::string
  {
    if (!delay.has_value()) {
      return fmt::format("not {}", action);
    }
    if (*delay == std::chrono::milliseconds::zero()) {
      return fmt::format("{} immediately", action);
    }
    return fmt::format("{} in {}", action, *delay);
  }

  void log_disconnected(const app_telemetry_address& address,
                        std::chrono::milliseconds uptime,
                        std::error_code ec,
                        const std::string& reason,
                        std::optional<std::chrono::milliseconds> retry_after)
  {
    log_quietly([&] {
      CB_LOG_INFO("Disconnected from app telemetry endpoint {} after {:.1f}s: {}; {}",
                  logger::system_data(endpoint_url(address)),
                  std::chrono::duration<double>(uptime).count(),
                  describe_reason(reason, ec),
                  describe_next_attempt("reconnecting", retry_after));
    });
  }

  // A session that completed its upgrade has an uptime and ends with a disconnect. Anything
  // earlier, from name resolution to the upgrade, is a failed connect.
  void log_end(const app_telemetry_address& address,
               std::optional<std::chrono::milliseconds> uptime,
               std::error_code ec,
               const std::string& message,
               std::optional<std::chrono::milliseconds> retry_after)
  {
    if (uptime.has_value()) {
      return log_disconnected(address, *uptime, ec, message, retry_after);
    }
    log_quietly([&] {
      CB_LOG_WARNING("Failed to connect to app telemetry endpoint {}: {}; {}",
                     logger::system_data(endpoint_url(address)),
                     describe_reason(message, ec),
                     describe_next_attempt("retrying", retry_after));
    });
  }

  std::shared_ptr<app_telemetry_meter> meter_;
  origin& origin_;
  asio::io_context& ctx_;
  tls_context_provider& tls_;
  // Released by stop(). A closed cluster keeps the reporter but not its io_context.
  std::optional<asio::steady_timer> backoff_;
  const exponential_backoff_with_jitter exponential_backoff_calculator_;

  std::shared_ptr<telemetry_dialer> dialer_{ nullptr };

  connection_state websocket_state_{ connection_state::disconnected };
  std::shared_ptr<websocket_session> websocket_session_{};
  std::vector<app_telemetry_address> addresses_{};
  std::size_t next_address_index_{ 0 };

  const no_backoff no_backoff_calculator_{};
  const backoff_calculator* retry_backoff_calculator_{ &no_backoff_calculator_ };
  std::size_t connection_attempt_{ 0 };
  // Never reset, unlike connection_attempt_, so a late on_error() can tell that a later dial ran.
  std::uint64_t dial_count_{ 0 };
  std::optional<std::chrono::steady_clock::time_point> ready_since_{};
  std::atomic<bool> off_logged_{ false };
  // Guards the connection state above, from backoff_ to ready_since_, and revision_tracker_. Not
  // held while logging the lines for connection events.
  std::mutex config_mutex_{};
  topology::configuration::revision_tracker revision_tracker_{};
};

app_telemetry_reporter::app_telemetry_reporter(std::shared_ptr<app_telemetry_meter> meter,
                                               origin& origin,
                                               asio::io_context& ctx,
                                               tls_context_provider& tls)
  : impl_{ std::make_shared<app_telemetry_reporter_impl>(std::move(meter), origin, ctx, tls) }
{
}

app_telemetry_reporter::~app_telemetry_reporter() = default;

void
app_telemetry_reporter::update_config(topology::configuration config)
{
  return impl_->update_config(std::move(config));
}

void
app_telemetry_reporter::stop()
{
  return impl_->stop();
}

} // namespace couchbase::core
