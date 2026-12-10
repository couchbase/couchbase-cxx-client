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

#include <couchbase/cluster.hxx>
#include <couchbase/cluster_options.hxx>

#include <asio/buffer.hpp>
#include <asio/error.hpp>
#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/address_v4.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/steady_timer.hpp>
#include <asio/write.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>

#if defined(ASIO_VERSION_NAMESPACE)
#error "Consumer translation unit must compile against unversioned Asio"
#endif

namespace couchbase::test
{
namespace
{

// Verifies that an application linking couchbase_cxx_client alongside its own unversioned
// standalone Asio build links cleanly and runs both io_context instances concurrently.
void
external_unversioned_asio_coexists_with_sdk_versioned_asio([[maybe_unused]] context& ctx)
{
  const std::error_code eof_ec = asio::error::eof;
  assert_true(eof_ec.category() == asio::error::get_misc_category(),
              "unversioned asio::error::eof must use unversioned misc_category");

  asio::io_context external_io{ 1 };
  auto work_guard = asio::make_work_guard(external_io);

  // Listener driven by the consumer's unversioned Asio accepts and closes SDK probe connections.
  asio::ip::tcp::acceptor sdk_acceptor(
    external_io, asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
  const auto sdk_port = sdk_acceptor.local_endpoint().port();

  std::atomic<int> sdk_accepts{ 0 };
  std::function<void()> accept_sdk;
  accept_sdk = [&sdk_acceptor, &sdk_accepts, &accept_sdk]() {
    auto peer = std::make_shared<asio::ip::tcp::socket>(sdk_acceptor.get_executor());
    sdk_acceptor.async_accept(*peer, [peer, &sdk_accepts, &accept_sdk](const std::error_code& ec) {
      if (ec) {
        return;
      }
      sdk_accepts.fetch_add(1, std::memory_order_relaxed);
      std::error_code close_ec;
      peer->close(close_ec);
      accept_sdk();
    });
  };
  accept_sdk();

  // Second listener driven by the consumer's unversioned Asio serves an echo round-trip.
  asio::ip::tcp::acceptor echo_acceptor(
    external_io, asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
  const auto echo_port = echo_acceptor.local_endpoint().port();

  constexpr std::string_view payload = "external-asio-ping";
  auto server_socket = std::make_shared<asio::ip::tcp::socket>(external_io);
  auto server_buf = std::make_shared<std::array<char, 32>>();
  echo_acceptor.async_accept(
    *server_socket, [server_socket, server_buf, payload](const std::error_code& ec) {
      if (ec) {
        return;
      }
      asio::async_read(
        *server_socket,
        asio::buffer(server_buf->data(), payload.size()),
        [server_socket, server_buf, payload](const std::error_code& read_ec, std::size_t n) {
          if (read_ec || n != payload.size()) {
            return;
          }
          asio::async_write(*server_socket,
                            asio::buffer(server_buf->data(), n),
                            [server_socket, server_buf](const std::error_code&, std::size_t) {
                            });
        });
    });

  std::thread external_thread([&external_io]() {
    external_io.run();
  });

  // Exercise the SDK's embedded versioned Asio concurrently against the unversioned acceptor.
  couchbase::cluster_options options("Administrator", "password");
  options.security().enabled(false);
  options.timeouts()
    .connect_timeout(std::chrono::milliseconds{ 300 })
    .bootstrap_timeout(std::chrono::milliseconds{ 300 });
  auto connect_future =
    couchbase::cluster::connect("couchbase://127.0.0.1:" + std::to_string(sdk_port), options);

  // Concurrently drive a TCP echo and steady_timer on the consumer's unversioned Asio.
  asio::io_context client_io{ 1 };
  asio::ip::tcp::socket client_socket(client_io);
  client_socket.connect(asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), echo_port));
  asio::write(client_socket, asio::buffer(payload.data(), payload.size()));

  std::array<char, 32> reply{};
  const auto bytes_read = asio::read(client_socket, asio::buffer(reply.data(), payload.size()));
  assert_eq(bytes_read, payload.size(), "expected full echo payload");
  assert_eq(std::string_view(reply.data(), bytes_read), payload, "echo payload mismatch");

  bool timer_fired = false;
  asio::steady_timer timer(client_io, std::chrono::milliseconds{ 5 });
  timer.async_wait([&timer_fired](const std::error_code& ec) {
    timer_fired = !ec;
  });
  client_io.run();
  assert_true(timer_fired, "unversioned steady_timer must fire");

  auto [err, cluster] = connect_future.get();
  assert_true(static_cast<bool>(err.ec()),
              "SDK connect against immediate-close loopback listener must report an error");
  assert_true(sdk_accepts.load(std::memory_order_relaxed) >= 1,
              "SDK embedded Asio must connect to the consumer's unversioned acceptor");

  asio::post(external_io, [&sdk_acceptor, &echo_acceptor, &work_guard]() {
    std::error_code ignore_ec;
    sdk_acceptor.close(ignore_ec);
    echo_acceptor.close(ignore_ec);
    work_guard.reset();
  });
  external_thread.join();
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(external_unversioned_asio_coexists_with_sdk_versioned_asio), {}, timeout::network },
    },
  };
}

} // namespace couchbase::test
