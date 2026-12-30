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

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "core/cluster_credentials.hxx"
#include "core/cluster_options.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/io/streams.hxx"
#include "core/origin.hxx"
#include "core/tls_context_provider.hxx"

#include <couchbase/retry_reason.hxx>

#include <asio/error.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/strand.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;
using couchbase::core::io::compute_staggered_attempt_limit;
using couchbase::core::io::plain_stream_impl;
using couchbase::core::io::staggered_connect_options;
using couchbase::core::io::start_staggered_tcp_connect;

auto
make_credentials() -> couchbase::core::cluster_credentials
{
  couchbase::core::cluster_credentials auth{};
  auth.username = "user";
  auth.password = "pass";
  auth.allowed_sasl_mechanisms = { "PLAIN" };
  return auth;
}

void
attempt_limit_caps_against_connect_timeout([[maybe_unused]] context& ctx)
{
  assert_eq(compute_staggered_attempt_limit(5, 1000ms, 10000ms),
            std::size_t{ 5 },
            "10s timeout allows full 5 attempts");
  assert_eq(compute_staggered_attempt_limit(5, 1000ms, 5000ms),
            std::size_t{ 5 },
            "5s timeout allows 5 attempts at 0..4s");
  assert_eq(compute_staggered_attempt_limit(5, 1000ms, 4000ms),
            std::size_t{ 4 },
            "4s timeout caps attempts at 4 (no attempt at 4s deadline)");
  assert_eq(compute_staggered_attempt_limit(5, 1000ms, 2500ms),
            std::size_t{ 3 },
            "2.5s timeout allows 3 attempts at 0s, 1s, 2s");
  assert_eq(compute_staggered_attempt_limit(5, 1000ms, 2000ms),
            std::size_t{ 2 },
            "2s timeout caps attempts at 2 (no attempt at 2s deadline)");
  assert_eq(compute_staggered_attempt_limit(5, 1000ms, 1001ms),
            std::size_t{ 2 },
            "1001ms timeout allows 2 attempts");
  assert_eq(compute_staggered_attempt_limit(5, 1000ms, 1000ms),
            std::size_t{ 1 },
            "1s timeout allows only initial attempt");
  assert_eq(compute_staggered_attempt_limit(5, 1000ms, 500ms),
            std::size_t{ 1 },
            "500ms timeout allows only initial attempt");
  assert_eq(compute_staggered_attempt_limit(5, 1000ms, 0ms),
            std::size_t{ 1 },
            "0ms timeout allows only initial attempt");
  assert_eq(compute_staggered_attempt_limit(1, 1000ms, 10000ms),
            std::size_t{ 1 },
            "max_attempts=1 yields 1");
}

void
silent_syn_drop_recovers_on_second_staggered_attempt_and_closes_loser([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  asio::ip::tcp::acceptor acceptor{
    io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
  };
  const auto endpoint = acceptor.local_endpoint();

  asio::ip::tcp::socket accepted_peer{ io };
  acceptor.async_accept(accepted_peer, [](std::error_code) {
  });

  std::atomic_size_t attempts_started{ 0 };
  std::atomic_size_t callbacks_invoked{ 0 };
  std::shared_ptr<asio::ip::tcp::socket> loser_socket{};
  couchbase::core::utils::movable_function<void(std::error_code)> stalled_cb{};

  std::error_code result_ec{};
  std::shared_ptr<asio::ip::tcp::socket> winner_socket{};
  std::chrono::steady_clock::time_point done_at{};

  const auto start_at = std::chrono::steady_clock::now();
  auto handle = start_staggered_tcp_connect(
    io,
    asio::make_strand(io),
    endpoint,
    staggered_connect_options{ 5, 1000ms, 10000ms },
    [&](std::error_code ec, std::shared_ptr<asio::ip::tcp::socket> winner) {
      callbacks_invoked.fetch_add(1, std::memory_order_acq_rel);
      result_ec = ec;
      winner_socket = std::move(winner);
      done_at = std::chrono::steady_clock::now();
    },
    [&](std::shared_ptr<asio::ip::tcp::socket> sock,
        const asio::ip::tcp::endpoint& ep,
        std::size_t attempt_idx,
        couchbase::core::utils::movable_function<void(std::error_code)> cb) mutable {
      attempts_started.fetch_add(1, std::memory_order_acq_rel);
      if (attempt_idx == 0) {
        // Open a real socket descriptor and hold it pending without answering (silent SYN drop).
        std::error_code open_ec{};
        sock->open(ep.protocol(), open_ec);
        loser_socket = std::move(sock);
        stalled_cb = std::move(cb);
        return;
      }
      sock->async_connect(ep, std::move(cb));
    });

  io.run();

  const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(done_at - start_at);
  assert_success(result_ec, "second staggered attempt connected");
  assert_true(winner_socket != nullptr && winner_socket->is_open(), "winner socket is open");
  assert_eq(attempts_started.load(std::memory_order_acquire),
            std::size_t{ 2 },
            "exactly 2 attempts started");
  assert_eq(callbacks_invoked.load(std::memory_order_acquire),
            std::size_t{ 1 },
            "completion callback invoked exactly once");
  assert_true(
    elapsed >= 850ms && elapsed < 3000ms,
    "connect recovered around 1s stagger interval instead of waiting 10s connect_timeout");
  assert_true(loser_socket != nullptr && !loser_socket->is_open(),
              "losing socket closed immediately when winner connected");

  // Triggering the loser's late completion must be a safe no-op with no extra callback.
  if (stalled_cb) {
    io.restart();
    stalled_cb({});
    io.run();
  }
  assert_eq(callbacks_invoked.load(std::memory_order_acquire),
            std::size_t{ 1 },
            "late loser completion does not invoke completion handler again");

  std::error_code ec{};
  winner_socket->close(ec);
  accepted_peer.close(ec);
  acceptor.close(ec);
}

void
econnrefused_fails_immediately_without_staggered_attempts([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto strand = asio::make_strand(io);
  const auto dummy_endpoint = asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 11210 };

  std::atomic<std::size_t> attempts_started{ 0 };
  std::error_code dialer_ec{};
  std::chrono::steady_clock::time_point dialer_done_at{};

  const auto dialer_start_at = std::chrono::steady_clock::now();
  auto handle = start_staggered_tcp_connect(
    io,
    strand,
    dummy_endpoint,
    staggered_connect_options{ 5, 1000ms, 10000ms },
    [&](std::error_code ec, std::shared_ptr<asio::ip::tcp::socket> winner) {
      dialer_ec = ec;
      dialer_done_at = std::chrono::steady_clock::now();
      assert_true(winner == nullptr, "failed connect delivers no socket");
    },
    [&](const std::shared_ptr<asio::ip::tcp::socket>&,
        const asio::ip::tcp::endpoint&,
        std::size_t,
        couchbase::core::utils::movable_function<void(std::error_code)> on_done) {
      attempts_started.fetch_add(1, std::memory_order_acq_rel);
      asio::post(strand, [on_done = std::move(on_done)]() mutable {
        on_done(asio::error::connection_refused);
      });
    });

  io.run();
  handle.reset();

  const auto dialer_elapsed =
    std::chrono::duration_cast<std::chrono::milliseconds>(dialer_done_at - dialer_start_at);
  assert_eq(attempts_started.load(std::memory_order_acquire),
            std::size_t{ 1 },
            "ECONNREFUSED stops immediately without starting staggered attempts");
  assert_eq(
    dialer_ec, asio::error::connection_refused, "hard connect error propagates connection_refused");
  assert_true(dialer_elapsed < 500ms,
              "ECONNREFUSED fails immediately without waiting for 1s stagger interval");

  // Also exercise a real closed loopback port through plain_stream_impl. Windows retransmits
  // loopback SYNs for ~1-2s before surfacing WSAECONNREFUSED, so bound only against the 10s
  // timeout.
  io.restart();
  asio::ip::tcp::endpoint refused_endpoint{};
  {
    asio::ip::tcp::acceptor probe{
      io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
    };
    refused_endpoint = probe.local_endpoint();
  }

  plain_stream_impl stream{ io };
  std::error_code result_ec{};
  std::chrono::steady_clock::time_point done_at{};

  const auto start_at = std::chrono::steady_clock::now();
  stream.async_connect_staggered(refused_endpoint,
                                 "127.0.0.1",
                                 staggered_connect_options{ 5, 1000ms, 10000ms },
                                 [&](std::error_code ec) {
                                   result_ec = ec;
                                   done_at = std::chrono::steady_clock::now();
                                 });

  io.run();

  const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(done_at - start_at);
  assert_true(static_cast<bool>(result_ec), "refused port returns connect error");
  assert_true(elapsed < 5000ms, "refused port fails before the 10s connect timeout");
  assert_true(!stream.is_open(), "stream marked closed after failed connect");
}

void
single_connect_timeout_bounds_staggered_tcp_and_tls_handshake([[maybe_unused]] context& ctx)
{
  // Loopback server that accepts TCP immediately but never sends TLS ServerHello.
  asio::io_context server_io{};
  asio::ip::tcp::acceptor acceptor{
    server_io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
  };
  const auto port = acceptor.local_endpoint().port();

  std::atomic_size_t accepted_count{ 0 };
  std::mutex sockets_mutex{};
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> accepted_sockets{};

  std::function<void()> accept_next;
  accept_next = [&]() {
    auto sock = std::make_shared<asio::ip::tcp::socket>(server_io);
    acceptor.async_accept(*sock, [&, sock](std::error_code ec) {
      if (ec) {
        return;
      }
      {
        const std::scoped_lock lock(sockets_mutex);
        accepted_sockets.push_back(sock);
      }
      accepted_count.fetch_add(1, std::memory_order_acq_rel);
      accept_next();
    });
  };
  accept_next();
  std::thread server_thread([&server_io]() {
    server_io.run();
  });

  asio::io_context client_io{};
  couchbase::core::tls_context_provider tls{};
  auto work = asio::make_work_guard(client_io);
  std::thread client_thread([&client_io]() {
    client_io.run();
  });

  couchbase::core::cluster_options options{};
  options.enable_tls = true;
  options.connect_timeout = 200ms;
  options.bootstrap_timeout = 5s;

  couchbase::core::io::mcbp_session session{
    "client-id",
    "node-uuid",
    client_io,
    tls,
    couchbase::core::origin{ make_credentials(), "127.0.0.1", port, options },
    nullptr,
  };

  std::promise<std::error_code> bootstrap_promise;
  session.bootstrap([&](std::error_code ec, const couchbase::core::topology::configuration&) {
    bootstrap_promise.set_value(ec);
  });

  // Wait until at least 2 connections were accepted: the first timed out during the stalled TLS
  // handshake at connect_timeout (~200ms), proving connect_timeout bounds TCP + TLS together.
  const auto wait_deadline = std::chrono::steady_clock::now() + 5s;
  while (accepted_count.load(std::memory_order_acquire) < 2 &&
         std::chrono::steady_clock::now() < wait_deadline) {
    std::this_thread::sleep_for(10ms);
  }
  const auto seen_accepts = accepted_count.load(std::memory_order_acquire);

  session.stop(couchbase::retry_reason::do_not_retry);
  (void)bootstrap_promise.get_future().get();

  work.reset();
  client_thread.join();

  asio::post(server_io, [&]() {
    std::error_code ec{};
    acceptor.close(ec);
    const std::scoped_lock lock(sockets_mutex);
    for (const auto& s : accepted_sockets) {
      s->close(ec);
    }
    accepted_sockets.clear();
  });
  server_thread.join();

  assert_true(seen_accepts >= 2,
              "connect_timeout aborted stalled TLS handshake and retried within single timeout");
}

void
stop_during_staggered_connect_cancels_all_timers_and_sockets_cleanly([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto work = asio::make_work_guard(io);
  std::thread io_thread1([&io]() {
    io.run();
  });
  std::thread io_thread2([&io]() {
    io.run();
  });

  std::mutex sockets_mutex{};
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> opened_sockets{};
  std::vector<couchbase::core::utils::movable_function<void(std::error_code)>> stalled_cbs{};
  std::atomic_size_t attempts_started{ 0 };
  std::promise<std::error_code> done_promise;
  std::atomic_size_t completion_count{ 0 };

  const asio::ip::tcp::endpoint dummy_ep{ asio::ip::make_address("127.0.0.1"), 11210 };
  auto handle = start_staggered_tcp_connect(
    io,
    asio::make_strand(io),
    dummy_ep,
    staggered_connect_options{ 5, 40ms, 5000ms },
    [&](std::error_code ec, std::shared_ptr<asio::ip::tcp::socket>) {
      if (completion_count.fetch_add(1, std::memory_order_acq_rel) == 0) {
        done_promise.set_value(ec);
      }
    },
    [&](std::shared_ptr<asio::ip::tcp::socket> sock,
        const asio::ip::tcp::endpoint& ep,
        std::size_t,
        couchbase::core::utils::movable_function<void(std::error_code)> cb) mutable {
      std::error_code open_ec{};
      sock->open(ep.protocol(), open_ec);
      {
        const std::scoped_lock lock(sockets_mutex);
        opened_sockets.push_back(std::move(sock));
        stalled_cbs.push_back(std::move(cb));
      }
      attempts_started.fetch_add(1, std::memory_order_acq_rel);
    });

  // Wait until 3 staggered attempts have started, then cancel from the main thread.
  const auto deadline = std::chrono::steady_clock::now() + 2s;
  while (attempts_started.load(std::memory_order_acquire) < 3 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(5ms);
  }
  handle->cancel();

  const auto cancel_ec = done_promise.get_future().get();
  const auto attempts_at_cancel = attempts_started.load(std::memory_order_acquire);

  // Wait past two stagger intervals to confirm no further attempts fire after cancel().
  std::this_thread::sleep_for(120ms);
  const auto attempts_after_cancel = attempts_started.load(std::memory_order_acquire);

  work.reset();
  io_thread1.join();
  io_thread2.join();

  assert_eq(cancel_ec, asio::error::operation_aborted, "cancel() completes with operation_aborted");
  assert_eq(completion_count.load(std::memory_order_acquire),
            std::size_t{ 1 },
            "completion handler invoked once");
  assert_true(attempts_at_cancel >= 3, "at least 3 staggered attempts started before cancel()");
  assert_eq(attempts_after_cancel,
            attempts_at_cancel,
            "stagger timer started no additional attempts after cancel()");
  for (const auto& s : opened_sockets) {
    assert_true(!s->is_open(), "provisional socket closed on cancel()");
  }
}

void
soft_error_on_first_attempt_allows_second_staggered_attempt_to_win([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  asio::ip::tcp::acceptor acceptor{
    io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
  };
  const auto endpoint = acceptor.local_endpoint();

  asio::ip::tcp::socket accepted_peer{ io };
  acceptor.async_accept(accepted_peer, [](std::error_code) {
  });

  std::atomic_size_t attempts_started{ 0 };
  std::error_code result_ec{};
  std::shared_ptr<asio::ip::tcp::socket> winner_socket{};

  auto handle = start_staggered_tcp_connect(
    io,
    asio::make_strand(io),
    endpoint,
    staggered_connect_options{ 5, 50ms, 5000ms },
    [&](std::error_code ec, std::shared_ptr<asio::ip::tcp::socket> winner) {
      result_ec = ec;
      winner_socket = std::move(winner);
    },
    [&](std::shared_ptr<asio::ip::tcp::socket> sock,
        const asio::ip::tcp::endpoint& ep,
        std::size_t attempt_idx,
        couchbase::core::utils::movable_function<void(std::error_code)> cb) mutable {
      attempts_started.fetch_add(1, std::memory_order_acq_rel);
      if (attempt_idx == 0) {
        std::error_code open_ec{};
        sock->open(ep.protocol(), open_ec);
        cb(asio::error::timed_out);
        return;
      }
      sock->async_connect(ep, std::move(cb));
    });

  io.run();

  assert_success(result_ec, "second staggered attempt succeeded after soft timed_out on first");
  assert_true(winner_socket != nullptr && winner_socket->is_open(), "winner socket is open");
  assert_eq(attempts_started.load(std::memory_order_acquire),
            std::size_t{ 2 },
            "second staggered attempt launched after first attempt soft-failed");

  std::error_code ec{};
  winner_socket->close(ec);
  accepted_peer.close(ec);
  acceptor.close(ec);
}

void
tls_staggered_connect_reports_tls_stage_and_closed_stream_posts_async([[maybe_unused]] context& ctx)
{
  // Closed plain_stream_impl must deliver bad_descriptor asynchronously on its strand, never
  // synchronously inline inside async_read_some / async_write.
  {
    asio::io_context io{};
    plain_stream_impl closed_stream{ io };
    std::array<std::byte, 8> buf{};
    bool read_ran_inline = false;
    bool write_ran_inline = false;
    std::error_code read_ec{};
    std::error_code write_ec{};
    bool in_call = true;

    closed_stream.async_read_some(asio::buffer(buf), [&](std::error_code ec, std::size_t) {
      read_ran_inline = in_call;
      read_ec = ec;
    });
    const asio::const_buffer cbuf = asio::buffer(buf);
    closed_stream.async_write(couchbase::core::io::const_buffer_span{ &cbuf, 1 },
                              [&](std::error_code ec, std::size_t) {
                                write_ran_inline = in_call;
                                write_ec = ec;
                              });
    in_call = false;
    io.run();

    assert_false(read_ran_inline, "closed async_read_some posts asynchronously");
    assert_false(write_ran_inline, "closed async_write posts asynchronously");
    assert_eq(
      read_ec, asio::error::bad_descriptor, "closed async_read_some reports bad_descriptor");
    assert_eq(write_ec, asio::error::bad_descriptor, "closed async_write reports bad_descriptor");
  }

  // Loopback peer accepts TCP and immediately sends non-TLS bytes so TLS handshake fails.
  asio::io_context server_io{};
  asio::ip::tcp::acceptor acceptor{
    server_io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
  };
  const auto port = acceptor.local_endpoint().port();
  std::thread server_thread([&]() {
    asio::ip::tcp::socket peer{ server_io };
    std::error_code accept_ec{};
    acceptor.accept(peer, accept_ec);
    if (!accept_ec) {
      const std::string garbage = "NOT_A_TLS_SERVER_HELLO\r\n";
      std::error_code write_ec{};
      asio::write(peer, asio::buffer(garbage), write_ec);
      peer.shutdown(asio::ip::tcp::socket::shutdown_both, write_ec);
      peer.close(write_ec);
    }
  });

  asio::io_context client_io{};
  couchbase::core::tls_context_provider tls{};
  auto tls_ctx = std::make_shared<asio::ssl::context>(asio::ssl::context::tls_client);
  tls_ctx->set_verify_mode(asio::ssl::verify_none);
  tls.set_ctx(std::move(tls_ctx));

  couchbase::core::io::tls_stream_impl stream{ client_io, tls };
  std::error_code connect_ec{};
  bool reached_tls = false;
  stream.async_connect_staggered(
    asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), port },
    "127.0.0.1",
    staggered_connect_options{ 2, 50ms, 5000ms },
    [&](std::error_code ec) {
      connect_ec = ec;
      reached_tls = stream.reached_tls();
    });
  client_io.run();
  if (server_thread.joinable()) {
    server_thread.join();
  }

  assert_true(static_cast<bool>(connect_ec), "garbage server reply fails TLS handshake");
  assert_true(reached_tls, "staggered TLS connect records reached_tls before handshake");
  const auto desc = couchbase::core::io::describe_connect_failure(connect_ec, reached_tls);
  assert_true(desc.find("tls") != std::string::npos,
              "describe_connect_failure reports tls stage when reached_tls is true");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(attempt_limit_caps_against_connect_timeout) },
      { CASE(silent_syn_drop_recovers_on_second_staggered_attempt_and_closes_loser),
        {},
        timeout::network },
      { CASE(econnrefused_fails_immediately_without_staggered_attempts), {}, timeout::network },
      { CASE(single_connect_timeout_bounds_staggered_tcp_and_tls_handshake), {}, timeout::network },
      { CASE(stop_during_staggered_connect_cancels_all_timers_and_sockets_cleanly),
        {},
        timeout::network },
      { CASE(soft_error_on_first_attempt_allows_second_staggered_attempt_to_win),
        {},
        timeout::network },
      { CASE(tls_staggered_connect_reports_tls_stage_and_closed_stream_posts_async),
        {},
        timeout::network },
    },
  };
}

} // namespace couchbase::test
