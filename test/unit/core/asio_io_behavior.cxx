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

#include "core/cluster_credentials.hxx"
#include "core/cluster_options.hxx"
#include "core/impl/bootstrap_state_listener.hxx"
#include "core/io/http_context.hxx"
#include "core/io/http_message.hxx"
#include "core/io/http_session.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/io/query_cache.hxx"
#include "core/io/streams.hxx"
#include "core/meta/version.hxx"
#include "core/origin.hxx"
#include "core/service_type.hxx"
#include "core/topology/configuration.hxx"

#include <asio/buffer.hpp>
#include <asio/error.hpp>
#include <asio/experimental/concurrent_channel.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ip/udp.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/steady_timer.hpp>
#include <asio/version.hpp>
#include <asio/write.hpp>
#include <spdlog/fmt/bundled/core.h>

#include <array>
#include <chrono>
#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>

#if !defined(_WIN32)
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

void
sdk_build_info_reports_upgraded_asio_version([[maybe_unused]] context& ctx)
{
  const auto info = couchbase::core::meta::sdk_build_info();
  const auto expected =
    fmt::format("{}.{}.{}", ASIO_VERSION / 100'000, ASIO_VERSION / 100 % 1000, ASIO_VERSION % 100);
  assert_true(ASIO_VERSION >= 103802, "bundled Asio is at least 1.38.2");
  assert_eq(info.at("asio"), expected, "sdk_build_info matches ASIO_VERSION");
}

#if !defined(_WIN32)
void
socket_release_deregisters_and_cancels_pending_read_after_io([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  asio::ip::tcp::acceptor acceptor{
    io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
  };
  const auto endpoint = acceptor.local_endpoint();

  asio::ip::tcp::socket server{ io };
  asio::ip::tcp::socket client{ io };
  bool accepted{ false };
  bool connected{ false };

  acceptor.async_accept(server, [&](std::error_code ec) {
    assert_success(ec, "loopback accept");
    accepted = true;
  });
  client.async_connect(endpoint, [&](std::error_code ec) {
    assert_success(ec, "loopback connect");
    connected = true;
  });
  io.run();
  assert_true(accepted && connected, "loopback connection established");
  io.restart();

  // Exercise the reactor send/receive path (MSG_DONTWAIT in Asio 1.38.2) before releasing.
  const std::string ping = "ping";
  std::array<char, 16> recv_buf{};
  std::size_t received{ 0 };
  asio::async_write(server, asio::buffer(ping), [&](std::error_code ec, std::size_t bytes) {
    assert_success(ec, "initial server write");
    assert_eq(bytes, ping.size(), "initial write byte count");
  });
  asio::async_read(
    client, asio::buffer(recv_buf.data(), ping.size()), [&](std::error_code ec, std::size_t bytes) {
      assert_success(ec, "initial client read");
      received = bytes;
    });
  io.run();
  assert_eq(std::string_view(recv_buf.data(), received), ping, "initial payload received");
  io.restart();

  std::optional<std::error_code> pending_ec{};
  client.async_read_some(asio::buffer(recv_buf), [&](std::error_code ec, std::size_t) {
    pending_ec = ec;
  });

  std::error_code release_ec{};
  const auto handle = client.release(release_ec);
  assert_success(release_ec, "socket.release() succeeds after async I/O");
  assert_false(client.is_open(), "released socket is no longer open");
  ::close(handle);

  io.run();
  assert_true(pending_ec.has_value(), "pending read callback ran after release()");
  assert_eq(
    *pending_ec, asio::error::operation_aborted, "pending read aborted when descriptor released");
}
#endif

void
explicit_non_blocking_mode_reports_would_block_after_async_io([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  asio::ip::tcp::acceptor acceptor{
    io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
  };
  const auto endpoint = acceptor.local_endpoint();

  asio::ip::tcp::socket server{ io };
  asio::ip::tcp::socket client{ io };
  acceptor.async_accept(server, [&](std::error_code ec) {
    assert_success(ec, "loopback accept");
  });
  client.async_connect(endpoint, [&](std::error_code ec) {
    assert_success(ec, "loopback connect");
  });
  io.run();
  io.restart();

  const std::string payload = "hello";
  std::array<char, 16> recv_buf{};
  asio::async_write(server, asio::buffer(payload), [&](std::error_code ec, std::size_t) {
    assert_success(ec, "server write");
  });
  asio::async_read(client,
                   asio::buffer(recv_buf.data(), payload.size()),
                   [&](std::error_code ec, std::size_t bytes) {
                     assert_success(ec, "client async read");
                     assert_eq(bytes, payload.size(), "received payload size");
                   });
  io.run();

  std::error_code ec{};
  client.non_blocking(true, ec);
  assert_success(ec, "non_blocking(true) succeeds");
  assert_true(client.non_blocking(), "non_blocking() reflects enabled state");

  const auto bytes = client.read_some(asio::buffer(recv_buf), ec);
  assert_eq(bytes, std::size_t{ 0 }, "no bytes available on idle socket");
  assert_true(ec == asio::error::would_block || ec == asio::error::try_again,
              "synchronous read reports would_block or try_again in non-blocking mode");
}

#if !defined(_WIN32)
void
detach_inherited_sockets_releases_child_socket_without_closing_parent([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  asio::ip::tcp::acceptor acceptor{
    io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
  };
  const auto endpoint = acceptor.local_endpoint();

  asio::ip::tcp::socket server{ io };
  bool accepted{ false };
  acceptor.async_accept(server, [&](std::error_code ec) {
    assert_success(ec, "loopback accept");
    accepted = true;
  });

  couchbase::core::io::plain_stream_impl stream{ io };
  bool connected{ false };
  stream.async_connect(endpoint, "127.0.0.1", [&](std::error_code ec) {
    assert_success(ec, "plain_stream_impl connect");
    connected = true;
  });

  auto udp = std::make_shared<asio::ip::udp::socket>(io);
  udp->open(asio::ip::udp::v4());
  couchbase::core::io::register_inherited_socket(io, udp);

  io.run();
  assert_true(accepted && connected, "loopback stream connected before fork");
  io.restart();

  const std::string reply = "parent-alive";
  std::array<char, 32> recv_buf{};
  std::optional<std::error_code> read_ec{};
  std::size_t read_bytes{ 0 };
  stream.async_read_some(asio::buffer(recv_buf.data(), reply.size()),
                         [&](std::error_code ec, std::size_t bytes) {
                           read_ec = ec;
                           read_bytes = bytes;
                         });

  // Single-threaded fork: no background threads exist while notify_fork(fork_prepare) runs.
  io.notify_fork(asio::execution_context::fork_prepare);

  const pid_t pid = ::fork();
  assert_true(pid >= 0, "fork() succeeded");

  if (pid == 0) {
    try {
      io.notify_fork(asio::execution_context::fork_child);
      couchbase::core::io::detach_inherited_sockets(io);
      io.run_for(1s);
      const bool ok = !stream.is_open() && !udp->is_open() && read_ec.has_value() &&
                      *read_ec == asio::error::operation_aborted;
      ::_exit(ok ? 0 : 1);
    } catch (...) {
      ::_exit(2);
    }
  }

  io.notify_fork(asio::execution_context::fork_parent);

  int status{ 0 };
  const pid_t waited = ::waitpid(pid, &status, 0);
  assert_eq(waited, pid, "waitpid reaped child");
  assert_true(WIFEXITED(status) && WEXITSTATUS(status) == 0,
              "child detached inherited TCP and UDP sockets and aborted pending read");

  asio::async_write(server, asio::buffer(reply), [&](std::error_code ec, std::size_t bytes) {
    assert_success(ec, "server write to parent after child detach");
    assert_eq(bytes, reply.size(), "server wrote full payload");
  });

  asio::steady_timer deadline{ io };
  deadline.expires_after(3s);
  deadline.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });

  while ((!read_ec.has_value() || (!*read_ec && read_bytes < reply.size())) && !io.stopped()) {
    if (read_ec.has_value() && !*read_ec && read_bytes < reply.size()) {
      read_ec.reset();
      stream.async_read_some(asio::buffer(recv_buf.data() + read_bytes, reply.size() - read_bytes),
                             [&](std::error_code ec, std::size_t bytes) {
                               read_ec = ec;
                               read_bytes += bytes;
                             });
    }
    io.run_one();
  }
  deadline.cancel();

  assert_true(read_ec.has_value(), "parent pending read completed");
  assert_success(*read_ec, "parent socket stayed open after child detached");
  assert_eq(std::string_view(recv_buf.data(), read_bytes), reply, "parent received intact payload");
}
#endif

void
stopping_and_destroying_io_context_releases_in_flight_stream_timer_and_channel(
  [[maybe_unused]] context& ctx)
{
  std::weak_ptr<int> read_sentinel{};
  std::weak_ptr<int> timer_sentinel{};
  std::weak_ptr<int> send_sentinel{};
  std::weak_ptr<int> recv_sentinel{};
  std::weak_ptr<int> post_sentinel{};

  {
    asio::io_context io;
    asio::ip::tcp::acceptor acceptor{
      io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
    };
    const auto endpoint = acceptor.local_endpoint();

    asio::ip::tcp::socket server{ io };
    acceptor.async_accept(server, [&](std::error_code ec) {
      assert_success(ec, "loopback accept");
    });

    couchbase::core::io::plain_stream_impl stream{ io };
    stream.async_connect(endpoint, "127.0.0.1", [&](std::error_code ec) {
      assert_success(ec, "stream connect");
    });
    io.run();
    io.restart();

    std::array<char, 16> recv_buf{};
    auto read_guard = std::make_shared<int>(1);
    read_sentinel = read_guard;
    stream.async_read_some(asio::buffer(recv_buf),
                           [guard = std::move(read_guard)](std::error_code, std::size_t) {
                           });

    asio::steady_timer timer{ io };
    timer.expires_after(60s);
    auto timer_guard = std::make_shared<int>(2);
    timer_sentinel = timer_guard;
    timer.async_wait([guard = std::move(timer_guard)](std::error_code) {
    });

    asio::experimental::concurrent_channel<void(std::error_code, int)> full_channel{ io, 1 };
    assert_true(full_channel.try_send(std::error_code{}, 42), "fill channel capacity");
    auto send_guard = std::make_shared<int>(3);
    send_sentinel = send_guard;
    full_channel.async_send(
      std::error_code{}, 99, [guard = std::move(send_guard)](std::error_code) {
      });

    asio::experimental::concurrent_channel<void(std::error_code, int)> empty_channel{ io, 1 };
    auto recv_guard = std::make_shared<int>(4);
    recv_sentinel = recv_guard;
    empty_channel.async_receive([guard = std::move(recv_guard)](std::error_code, int) {
    });

    auto post_guard = std::make_shared<int>(5);
    post_sentinel = post_guard;
    asio::post(io, [guard = std::move(post_guard)]() {
    });

    assert_false(read_sentinel.expired(), "stream read handler is alive before teardown");
    assert_false(timer_sentinel.expired(), "timer handler is alive before teardown");
    assert_false(send_sentinel.expired(), "channel send handler is alive before teardown");
    assert_false(recv_sentinel.expired(), "channel receive handler is alive before teardown");
    assert_false(post_sentinel.expired(), "post handler is alive before teardown");

    io.stop();
  }

  assert_true(read_sentinel.expired(), "in-flight stream read handler released on io_context exit");
  assert_true(timer_sentinel.expired(), "in-flight timer handler released on io_context exit");
  assert_true(send_sentinel.expired(),
              "in-flight channel send handler released on io_context exit");
  assert_true(recv_sentinel.expired(),
              "in-flight channel receive handler released on io_context exit");
  assert_true(post_sentinel.expired(), "queued post handler released on io_context exit");
}

struct noop_bootstrap_listener : couchbase::core::impl::bootstrap_state_listener {
  void report_bootstrap_error(const std::string& /* endpoint */, std::error_code /* ec */) override
  {
  }
  void report_bootstrap_success(const std::vector<std::string>& /* endpoints */) override
  {
  }
  void register_config_listener(
    std::shared_ptr<couchbase::core::config_listener> /* listener */) override
  {
  }
  void unregister_config_listener(
    std::shared_ptr<couchbase::core::config_listener> /* listener */) override
  {
  }
};

void
tearing_down_io_context_releases_in_flight_http_and_stopped_mcbp_sessions(
  [[maybe_unused]] context& ctx)
{
  std::weak_ptr<couchbase::core::io::http_session> http_session_weak{};
  std::weak_ptr<int> http_handler_sentinel{};
  std::weak_ptr<int> mcbp_handler_sentinel{};
  std::weak_ptr<noop_bootstrap_listener> mcbp_listener_weak{};

  {
    asio::io_context io;

    asio::ip::tcp::acceptor http_acceptor{
      io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
    };
    const auto http_port = http_acceptor.local_endpoint().port();
    asio::ip::tcp::socket http_server{ io };
    bool http_accepted{ false };
    http_acceptor.async_accept(http_server, [&](std::error_code ec) {
      assert_success(ec, "HTTP loopback accept");
      http_accepted = true;
    });

    asio::ip::tcp::acceptor mcbp_acceptor{
      io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
    };
    const auto mcbp_port = mcbp_acceptor.local_endpoint().port();
    asio::ip::tcp::socket mcbp_server{ io };
    bool mcbp_accepted{ false };
    mcbp_acceptor.async_accept(mcbp_server, [&](std::error_code ec) {
      assert_success(ec, "MCBP loopback accept");
      mcbp_accepted = true;
    });

    couchbase::core::cluster_credentials creds{};
    creds.username = "user";
    creds.password = "pass";
    couchbase::core::cluster_options options{};
    couchbase::core::origin http_origin{ creds, "127.0.0.1", http_port, options };
    couchbase::core::topology::configuration config{};
    couchbase::core::query_cache cache{};
    couchbase::core::http_context http_ctx{ config,    options,     cache,    "127.0.0.1",
                                            http_port, "127.0.0.1", http_port };

    auto http_session =
      std::make_shared<couchbase::core::io::http_session>(couchbase::core::service_type::management,
                                                          "client-id",
                                                          "node-uuid",
                                                          io,
                                                          http_origin,
                                                          "127.0.0.1",
                                                          std::to_string(http_port),
                                                          http_ctx,
                                                          /* pool_generation */ 0);
    http_session_weak = http_session;

    bool http_sent{ false };
    http_session->connect([&]() {
      couchbase::core::io::http_request req{};
      req.method = "GET";
      req.path = "/pools";
      auto guard = std::make_shared<int>(10);
      http_handler_sentinel = guard;
      http_session->write_and_subscribe(
        req, [guard = std::move(guard)](std::error_code, couchbase::core::io::http_response&&) {
        });
      http_sent = true;
    });

    couchbase::core::origin mcbp_origin{ creds, "127.0.0.1", mcbp_port, options };
    auto mcbp_listener = std::make_shared<noop_bootstrap_listener>();
    mcbp_listener_weak = mcbp_listener;
    std::optional<couchbase::core::io::mcbp_session> mcbp_session{
      std::in_place, "client-id", "node-uuid", io, mcbp_origin, std::move(mcbp_listener)
    };
    {
      auto guard = std::make_shared<int>(20);
      mcbp_handler_sentinel = guard;
      mcbp_session->bootstrap([guard = std::move(guard)](
                                std::error_code, const couchbase::core::topology::configuration&) {
      });
    }

    asio::steady_timer deadline{ io };
    deadline.expires_after(3s);
    deadline.async_wait([&](std::error_code ec) {
      if (!ec) {
        io.stop();
      }
    });

    while (!(http_accepted && http_sent && mcbp_accepted) && !io.stopped()) {
      io.run_one();
    }
    deadline.cancel();

    assert_true(http_accepted && http_sent, "HTTP session connected and wrote request");
    assert_true(mcbp_accepted, "MCBP session connected and started bootstrap");
    assert_false(mcbp_handler_sentinel.expired(), "MCBP bootstrap handler is alive before stop");
    assert_false(mcbp_listener_weak.expired(), "MCBP session impl is alive before stop");

    // Break mcbp_session_impl's bootstrap_handler_ cycle on its strand before tearing down io.
    mcbp_session->stop(couchbase::retry_reason::do_not_retry);
    io.poll();
    io.stop();
    http_session.reset();
    mcbp_session.reset();

    assert_false(http_session_weak.expired(), "http_session stays held by io_context until exit");
    assert_false(http_handler_sentinel.expired(),
                 "HTTP request handler stays held by io_context until exit");
  }

  assert_true(http_session_weak.expired(), "http_session released on io_context destruction");
  assert_true(http_handler_sentinel.expired(),
              "in-flight HTTP handler released on io_context destruction");
  assert_true(mcbp_handler_sentinel.expired(), "MCBP bootstrap handler released after teardown");
  assert_true(mcbp_listener_weak.expired(), "MCBP session impl released after teardown");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(sdk_build_info_reports_upgraded_asio_version), {}, timeout::instant },
#if !defined(_WIN32)
      { CASE(socket_release_deregisters_and_cancels_pending_read_after_io), {}, timeout::network },
#endif
      { CASE(explicit_non_blocking_mode_reports_would_block_after_async_io), {}, timeout::network },
#if !defined(_WIN32)
      { CASE(detach_inherited_sockets_releases_child_socket_without_closing_parent),
        {},
        timeout::network },
#endif
      { CASE(stopping_and_destroying_io_context_releases_in_flight_stream_timer_and_channel),
        {},
        timeout::network },
      { CASE(tearing_down_io_context_releases_in_flight_http_and_stopped_mcbp_sessions),
        {},
        timeout::network },
    },
  };
}

} // namespace couchbase::test
