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

// The log lines of HTTP connections, as RFC 0087 defines them, from a session manager that talks to
// a server in this process.

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "core/app_telemetry_meter.hxx"
#include "core/cluster_label_listener.hxx"
#include "core/io/http_session_manager.hxx"
#include "core/logger/logger.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/operations/http_noop.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/read_until.hpp>
#include <asio/ssl/context.hpp>
#include <asio/streambuf.hpp>
#include <asio/write.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

using core::logger::level;

// A session manager, the server of its only node, and their log lines, all on the test's thread.
struct connection_fixture {
  explicit connection_fixture(core::cluster_options opts = default_options(),
                              std::string hostname = "127.0.0.1")
    : address{ hostname + ":" + std::to_string(port) }
    , options{ std::move(opts) }
  {
    core::cluster_credentials credentials{};
    credentials.password = "s3cret";
    options.network = "default";
    origin = { std::move(credentials), hostname, port, options };
    manager = std::make_shared<core::io::http_session_manager>("client-id", io, tls, origin);
    const auto labels = std::make_shared<core::cluster_label_listener>();
    manager->set_tracer(core::tracing::tracer_wrapper::create(
      std::make_shared<core::tracing::noop_tracer>(), labels));
    manager->set_meter(
      core::metrics::meter_wrapper::create(std::make_shared<core::metrics::noop_meter>(), labels));
    manager->set_app_telemetry_meter(std::make_shared<core::app_telemetry_meter>());
    manager->set_configuration(configuration(1, port, std::move(hostname)), options);
    serve();
    // The lines that a user sees by default, and the connection lines of every level.
    core::logger::register_log_callback(
      [this](std::string_view message, level severity, const core::logger::log_location&) {
        if (severity >= level::info || message.find(" query ") != std::string_view::npos) {
          lines.emplace_back(severity, message);
        }
      });
  }

  ~connection_fixture()
  {
    manager->close();
    acceptor.close();
    drop_connections();
    io.restart();
    io.run_for(scaled_budget(1s));
    core::logger::unregister_log_callback();
  }

  static auto default_options() -> core::cluster_options
  {
    core::cluster_options options{};
    // Windows retries a refused connection for about two seconds.
    options.connect_timeout = 10s;
    options.idle_http_connection_timeout = scaled_budget(1s);
    return options;
  }

  static auto configuration(std::int64_t rev,
                            std::uint16_t query_port,
                            std::string hostname = "127.0.0.1") -> core::topology::configuration
  {
    core::topology::configuration config{};
    config.epoch = 1;
    config.rev = rev;
    auto& node = config.nodes.emplace_back();
    node.hostname = std::move(hostname);
    node.services_plain.query = query_port;
    node.services_tls.query = query_port;
    return config;
  }

  // Replaces the node with one that refuses connections: no server listens on port 1.
  void remove_node()
  {
    manager->update_config(configuration(2, 1));
  }

  // Answers the first request of each connection.
  void serve()
  {
    const auto socket = std::make_shared<asio::ip::tcp::socket>(io);
    acceptor.async_accept(*socket, [this, socket](std::error_code accept_ec) {
      if (accept_ec) {
        return;
      }
      sockets.push_back(socket);
      const auto received = std::make_shared<asio::streambuf>();
      asio::async_read_until(
        *socket, *received, "\r\n\r\n", [this, socket, received](std::error_code ec, std::size_t) {
          if (!ec) {
            on_request(*socket);
          }
        });
      serve();
    });
  }

  void drop_connections()
  {
    for (const auto& socket : std::exchange(sockets, {})) {
      socket->close();
    }
  }

  void request(std::chrono::milliseconds timeout = scaled_budget(10s))
  {
    core::operations::http_noop_request req{};
    req.type = core::service_type::query;
    req.timeout = timeout;
    manager->execute(req, [this](core::operations::http_noop_response&&) {
      completed = true;
    });
  }

  // Returns right after the handler that logs the line.
  void run_until_lines(std::size_t count)
  {
    const auto deadline = std::chrono::steady_clock::now() + scaled_budget(3s);
    while (lines.size() < count && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_one_for(5ms);
    }
    assert_true(lines.size() >= count, "the expected number of lines is logged");
  }

  void expect_lines(std::size_t count)
  {
    run_until_lines(count);
    io.restart();
    io.run_for(20ms);
    assert_eq(lines.size(), count, "no further line is logged for the same event");
  }

  // The connection is logged before its request ends, so the two lines do not show that it is idle.
  void expect_idle()
  {
    const auto deadline = std::chrono::steady_clock::now() + scaled_budget(3s);
    while (!completed && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_one_for(5ms);
    }
    assert_true(completed, "the request completes");
    expect_lines(2);
  }

  void expect(std::size_t index, level severity, const std::vector<std::string>& facts) const
  {
    const auto& [actual, text] = lines.at(index);
    for (const auto& fact : facts) {
      assert_contains(text, fact, "the line has the fact");
    }
    assert_true(actual == severity, "the level of the line: " + text);
    assert_true(text.find("s3cret") == std::string::npos, "the line has no password");
  }

  std::vector<std::pair<level, std::string>> lines{};
  bool completed{ false };
  asio::io_context io{};
  asio::ip::tcp::acceptor acceptor{ io, { asio::ip::make_address("127.0.0.1"), 0 } };
  std::uint16_t port{ acceptor.local_endpoint().port() };
  std::string address{ "127.0.0.1:" + std::to_string(port) };
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> sockets{};
  std::function<void(asio::ip::tcp::socket&)> on_request{ [](auto& socket) {
    asio::write(socket, asio::buffer("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n", 38));
  } };
  core::tls_context_provider tls{ std::make_shared<asio::ssl::context>(
    asio::ssl::context::tls_client) };
  core::cluster_options options{};
  core::origin origin{};
  std::shared_ptr<core::io::http_session_manager> manager{};
};

void
a_connection_is_logged_at_debug_until_its_idle_timeout([[maybe_unused]] context& ctx)
{
  core::cluster_options options{};
  options.idle_http_connection_timeout = 20ms;
  connection_fixture f{ options };
  f.request();
  f.expect_lines(3);
  const auto connection = f.address + " (no TLS), local 127.0.0.1:";
  f.expect(0,
           level::debug,
           { "Connecting to query " + f.address + " (no TLS), id client-id/", ", attempt 1, " });
  f.expect(1,
           level::debug,
           { "Connected to query " + connection, ", id client-id/", ", attempt 1 in ", "ms" });
  f.expect(2,
           level::debug,
           { "Closed query connection to " + connection, ", id client-id/", "s: idle timeout" });
}

void
a_replacement_session_continues_the_attempt_number([[maybe_unused]] context& ctx)
{
  for (const bool node_left : { false, true }) {
    connection_fixture f{};
    f.acceptor.close();
    f.request();
    if (node_left) {
      f.remove_node();
    }
    f.run_until_lines(4);
    f.expect(1,
             node_left ? level::info : level::warn,
             { "Failed to connect to query " + f.address + " (no TLS), id client-id/",
               ", attempt 1 after ",
               "ms, at stage tcp: ConnectionRefused (" });
    f.expect(3, level::warn, { "Failed to connect to query ", ", attempt 2 after " });
  }
}

void
a_failed_attempt_is_logged_with_its_stage([[maybe_unused]] context& ctx)
{
  core::cluster_options options{};
  options.connect_timeout = scaled_budget(100ms);
  options.enable_tls = true;
  connection_fixture silent{ options };
  silent.request();
  silent.expect_lines(2);
  silent.expect(1,
                level::warn,
                { "Failed to connect to query " + silent.address + " (TLS), local 127.0.0.1:",
                  "ms, at stage tls: ConnectTimeout (connect timed out)" });

  // An IPv6 literal has no IPv4 address, which the resolver finds without a DNS query. An IPv4
  // literal would not do: macOS maps it to an IPv6 address even without AI_V4MAPPED.
  options.use_ip_protocol = core::io::ip_protocol::force_ipv4;
  connection_fixture unresolved{ options, "::1" };
  unresolved.request();
  unresolved.expect_lines(1);
  unresolved.expect(0,
                    level::warn,
                    { "Failed to connect to query " + unresolved.address + " (TLS), id client-id/",
                      ", attempt 1 after ",
                      "ms, at stage tcp: Other (" });
}

void
check_disconnect(level severity,
                 const std::string& reason,
                 const std::function<void(connection_fixture&, asio::ip::tcp::socket&)>& answer)
{
  connection_fixture f{};
  f.on_request = [&](auto& socket) {
    answer(f, socket);
  };
  f.request();
  f.expect_lines(3);
  f.expect(2,
           severity,
           { "HTTP query connection to " + f.address + " (no TLS), local 127.0.0.1:",
             ", disconnected unexpectedly after ",
             "s with a request in flight: " + reason });
}

void
a_connection_lost_during_a_request_is_unexpected([[maybe_unused]] context& ctx)
{
  check_disconnect(level::warn, "closed by server", [](auto& f, auto&) {
    f.drop_connections();
  });
  check_disconnect(level::info, "closed by server", [](auto& f, auto&) {
    f.remove_node();
    f.drop_connections();
  });
  check_disconnect(level::warn, "malformed response", [](auto&, auto& socket) {
    asio::write(socket, asio::buffer("malformed", 9));
  });
}

void
an_idle_connection_closed_by_the_server_is_logged_at_debug([[maybe_unused]] context& ctx)
{
  connection_fixture f{};
  f.request();
  f.expect_idle();
  f.drop_connections();

  f.expect_lines(3);
  f.expect(2,
           level::debug,
           { "Idle query connection to " + f.address, ", closed after ", "s: closed by server" });
}

void
a_connection_closed_by_the_sdk_is_logged_with_the_reason([[maybe_unused]] context& ctx)
{
  connection_fixture f{};
  f.request();
  f.expect_idle();
  f.remove_node();
  f.expect_lines(3);
  f.expect(2, level::debug, { "Closed query connection to ", "s: node removed in revision 1.2" });

  connection_fixture busy{};
  busy.on_request = [&busy, answer = busy.on_request](auto& socket) {
    busy.remove_node();
    answer(socket);
  };
  busy.request();
  busy.expect_lines(3);
  busy.expect(2, level::debug, { "Closed query connection to ", "s: node not in revision 1.2" });

  connection_fixture silent{};
  silent.on_request = [](auto&) {
  };
  silent.request(scaled_budget(100ms));
  silent.expect_lines(3);
  silent.expect(2, level::debug, { "Closed query connection to ", "s: ambiguous_timeout" });
}

// The free-form requests of http_component connect through this function.
void
a_free_form_request_that_expires_during_the_connect_is_the_close_reason(
  [[maybe_unused]] context& ctx)
{
  connection_fixture f{};
  const auto [ec, session] = f.manager->check_out(core::service_type::query, {});
  assert_success(ec, "a session is checked out");
  f.manager->connect_then_send_pending_op(
    session, {}, std::chrono::steady_clock::now(), [](std::error_code, const auto&) {
    });

  f.expect_lines(3);
  f.expect(1, level::debug, { "Connected to query " });
  f.expect(2, level::debug, { "Closed query connection to ", "s: request deadline expired" });
}

void
an_attempt_abandoned_at_shutdown_has_no_outcome([[maybe_unused]] context& ctx)
{
  connection_fixture f{};
  f.request();
  f.run_until_lines(1);
  f.manager->close();

  f.expect_lines(1);
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_connection_is_logged_at_debug_until_its_idle_timeout), {}, timeout::network },
      { CASE(a_replacement_session_continues_the_attempt_number), {}, timeout::network },
      { CASE(a_failed_attempt_is_logged_with_its_stage), {}, timeout::network },
      { CASE(a_connection_lost_during_a_request_is_unexpected), {}, timeout::network },
      { CASE(an_idle_connection_closed_by_the_server_is_logged_at_debug), {}, timeout::network },
      { CASE(a_connection_closed_by_the_sdk_is_logged_with_the_reason), {}, timeout::network },
      { CASE(a_free_form_request_that_expires_during_the_connect_is_the_close_reason),
        {},
        timeout::network },
      { CASE(an_attempt_abandoned_at_shutdown_has_no_outcome), {}, timeout::network },
    },
  };
}

} // namespace couchbase::test
