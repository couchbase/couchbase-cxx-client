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

#include "framework/test_registry.hxx"

#include "core/impl/public_cluster.hxx"
#include "core/io/streams.hxx"
#include "core/logger/logger.hxx"
#include "core/tls_context_provider.hxx"
#include "core/utils/json.hxx"

#include <couchbase/cluster_options.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ssl/context.hpp>

#include <atomic>
#include <chrono>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;
namespace io = couchbase::core::io;

struct loopback_acceptor {
  asio::ip::tcp::acceptor acceptor;
  asio::ip::tcp::endpoint endpoint;
  std::optional<asio::ip::tcp::socket> peer;

  explicit loopback_acceptor(asio::io_context& ctx)
    : acceptor(ctx, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 })
    , endpoint(acceptor.local_endpoint())
  {
    acceptor.async_accept([this](std::error_code ec, asio::ip::tcp::socket sock) {
      if (!ec) {
        peer.emplace(std::move(sock));
      }
    });
  }

  void close()
  {
    std::error_code ec{};
    acceptor.close(ec);
    if (peer) {
      peer->close(ec);
    }
  }
};

class scoped_log_callback
{
public:
  explicit scoped_log_callback(couchbase::core::logger::log_callback cb)
  {
    couchbase::core::logger::register_log_callback(std::move(cb));
  }

  ~scoped_log_callback()
  {
    couchbase::core::logger::unregister_log_callback();
  }

  scoped_log_callback(const scoped_log_callback&) = delete;
  auto operator=(const scoped_log_callback&) -> scoped_log_callback& = delete;
  scoped_log_callback(scoped_log_callback&&) = delete;
  auto operator=(scoped_log_callback&&) -> scoped_log_callback& = delete;
};

void
connect_plain_stream(asio::io_context& ctx,
                     io::plain_stream_impl& stream,
                     const asio::ip::tcp::endpoint& ep)
{
  std::error_code connect_ec{};
  bool done = false;
  stream.async_connect(ep, "127.0.0.1", [&](std::error_code ec) {
    connect_ec = ec;
    done = true;
  });
  ctx.run();
  assert_true(done, "connect handler ran");
  assert_eq(connect_ec.value(), 0, "plain loopback connect succeeded");
}

void
close_stream(asio::io_context& ctx, io::stream_impl& stream)
{
  ctx.restart();
  bool closed = false;
  stream.close([&](std::error_code) {
    closed = true;
  });
  ctx.run();
  assert_true(closed, "stream close handler ran");
}

void
effective_tcp_user_timeout_derivation_and_overrides([[maybe_unused]] context& ctx)
{
  io::tcp_socket_options defaults{};
  assert_eq(io::effective_tcp_user_timeout(defaults).count(),
            30'000,
            "default auto-derives 15s + 5s * 3 = 30s");

  io::tcp_socket_options custom_idle{};
  custom_idle.tcp_keep_alive_idle = 60s;
  assert_eq(io::effective_tcp_user_timeout(custom_idle).count(),
            75'000,
            "custom 60s idle auto-derives 60s + 5s * 3 = 75s");

  io::tcp_socket_options keep_alive_off{};
  keep_alive_off.enable_tcp_keep_alive = false;
  assert_eq(io::effective_tcp_user_timeout(keep_alive_off).count(),
            0,
            "unset tcp_user_timeout leaves OS default when keep-alive is disabled");

  keep_alive_off.tcp_user_timeout = 12s;
  assert_eq(io::effective_tcp_user_timeout(keep_alive_off).count(),
            12'000,
            "explicit tcp_user_timeout applies even when keep-alive is disabled");

  io::tcp_socket_options zero_idle{};
  zero_idle.tcp_keep_alive_idle = 0ms;
  assert_eq(io::effective_tcp_user_timeout(zero_idle).count(),
            0,
            "zero idle prevents auto-derivation to avoid Linux 1-probe abort");

  io::tcp_socket_options zero_probe{};
  zero_probe.tcp_keep_alive_probe_interval = 0ms;
  assert_eq(io::effective_tcp_user_timeout(zero_probe).count(),
            0,
            "zero probe interval prevents auto-derivation");

  io::tcp_socket_options zero_count{};
  zero_count.tcp_keep_alive_count = 0;
  assert_eq(io::effective_tcp_user_timeout(zero_count).count(),
            0,
            "zero probe count prevents auto-derivation");

  io::tcp_socket_options explicit_zero{};
  explicit_zero.tcp_user_timeout = 0ms;
  assert_eq(io::effective_tcp_user_timeout(explicit_zero).count(),
            0,
            "explicit 0ms disables tcp_user_timeout");

  io::tcp_socket_options huge{};
  huge.tcp_keep_alive_idle =
    std::chrono::milliseconds{ std::numeric_limits<std::chrono::milliseconds::rep>::max() - 10 };
  huge.tcp_keep_alive_probe_interval = 100ms;
  huge.tcp_keep_alive_count = 5;
  assert_eq(io::effective_tcp_user_timeout(huge).count(),
            std::numeric_limits<std::chrono::milliseconds::rep>::max(),
            "overflow clamps to max milliseconds");
}

void
plain_stream_applies_default_tcp_socket_options([[maybe_unused]] context& ctx)
{
  asio::io_context io_ctx{};
  loopback_acceptor server{ io_ctx };
  io::plain_stream_impl stream{ io_ctx };

  connect_plain_stream(io_ctx, stream, server.endpoint);

  const auto applied = stream.inspect_tcp_socket_options();
  assert_true(applied.has_value(), "open socket reports applied options");
  assert_true(applied->no_delay.has_value() && *applied->no_delay, "TCP_NODELAY is enabled");
  assert_true(applied->keep_alive.has_value() && *applied->keep_alive, "SO_KEEPALIVE is enabled");

  if (applied->keep_alive_idle_seconds.has_value()) {
    assert_eq(*applied->keep_alive_idle_seconds, 15, "default idle is 15s");
  }
  if (applied->keep_alive_probe_interval_seconds.has_value()) {
    assert_eq(*applied->keep_alive_probe_interval_seconds, 5, "default probe interval is 5s");
  }
  if (applied->keep_alive_count.has_value()) {
    assert_eq(*applied->keep_alive_count, 3, "default probe count is 3");
  }
#if defined(__linux__)
  assert_true(applied->tcp_user_timeout_ms.has_value(), "Linux reports TCP_USER_TIMEOUT");
  assert_eq(*applied->tcp_user_timeout_ms, 30'000, "Linux default auto-derived TCP_USER_TIMEOUT");
#elif defined(__APPLE__)
  assert_true(applied->tcp_rxt_conndroptime_seconds.has_value(),
              "macOS reports TCP_RXT_CONNDROPTIME");
  assert_eq(
    *applied->tcp_rxt_conndroptime_seconds, 30, "macOS default TCP_RXT_CONNDROPTIME is 30s");
  assert_true(applied->tcp_persist_timeout_seconds.has_value(), "macOS reports PERSIST_TIMEOUT");
  assert_eq(*applied->tcp_persist_timeout_seconds, 30, "macOS default PERSIST_TIMEOUT is 30s");
#endif

  close_stream(io_ctx, stream);
  server.close();
}

void
plain_stream_respects_disabled_keep_alive_and_explicit_user_timeout([[maybe_unused]] context& ctx)
{
  asio::io_context io_ctx{};
  loopback_acceptor server{ io_ctx };

  io::tcp_socket_options opts{};
  opts.enable_tcp_keep_alive = false;
  opts.tcp_user_timeout = 14s;
  io::plain_stream_impl stream{ io_ctx, opts };

  connect_plain_stream(io_ctx, stream, server.endpoint);

  const auto applied = stream.inspect_tcp_socket_options();
  assert_true(applied.has_value(), "open socket reports applied options");
  assert_true(applied->no_delay.has_value() && *applied->no_delay, "TCP_NODELAY stays enabled");
  assert_true(applied->keep_alive.has_value() && !*applied->keep_alive, "SO_KEEPALIVE is disabled");
#if defined(__linux__)
  assert_true(applied->tcp_user_timeout_ms.has_value(), "Linux reports TCP_USER_TIMEOUT");
  assert_eq(*applied->tcp_user_timeout_ms, 14'000, "explicit TCP_USER_TIMEOUT still applies");
#elif defined(__APPLE__)
  assert_true(applied->tcp_rxt_conndroptime_seconds.has_value(),
              "macOS reports TCP_RXT_CONNDROPTIME");
  assert_eq(*applied->tcp_rxt_conndroptime_seconds,
            14,
            "explicit tcp_user_timeout still sets TCP_RXT_CONNDROPTIME");
#endif

  close_stream(io_ctx, stream);
  server.close();
}

void
plain_stream_zero_timings_preserve_kernel_defaults([[maybe_unused]] context& ctx)
{
  asio::io_context io_ctx{};
  asio::ip::tcp::acceptor acceptor(
    io_ctx, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 });
  const auto ep = acceptor.local_endpoint();

  // Bare control socket with SO_KEEPALIVE enabled and no custom timings.
  asio::ip::tcp::socket control_client{ io_ctx };
  asio::ip::tcp::socket control_server{ io_ctx };
  std::error_code accept_ec{};
  acceptor.async_accept(control_server, [&](std::error_code ec) {
    accept_ec = ec;
  });
  control_client.connect(ep);
  io_ctx.run();
  assert_eq(accept_ec.value(), 0, "control accept succeeded");
  control_client.set_option(asio::socket_base::keep_alive{ true });
  const auto kernel_defaults = io::inspect_tcp_socket_options(control_client);
  assert_true(kernel_defaults.has_value(), "control socket options readable");

  // Configured stream with all timing options set to 0ms / 0.
  io_ctx.restart();
  asio::ip::tcp::socket peer{ io_ctx };
  acceptor.async_accept(peer, [&](std::error_code ec) {
    accept_ec = ec;
  });
  io::tcp_socket_options zero_opts{};
  zero_opts.enable_tcp_keep_alive = true;
  zero_opts.tcp_keep_alive_idle = 0ms;
  zero_opts.tcp_keep_alive_probe_interval = 0ms;
  zero_opts.tcp_keep_alive_count = 0;
  zero_opts.tcp_user_timeout = 0ms;
  io::plain_stream_impl stream{ io_ctx, zero_opts };

  connect_plain_stream(io_ctx, stream, ep);
  const auto applied = stream.inspect_tcp_socket_options();
  assert_true(applied.has_value(), "stream socket options readable");
  assert_true(applied->keep_alive_idle_seconds == kernel_defaults->keep_alive_idle_seconds,
              "0ms idle preserves kernel default");
  assert_true(applied->keep_alive_probe_interval_seconds ==
                kernel_defaults->keep_alive_probe_interval_seconds,
              "0ms probe interval preserves kernel default");
  assert_true(applied->keep_alive_count == kernel_defaults->keep_alive_count,
              "0 count preserves kernel default");
  assert_true(applied->tcp_user_timeout_ms == kernel_defaults->tcp_user_timeout_ms,
              "0ms tcp_user_timeout preserves kernel default");
  assert_true(applied->tcp_rxt_conndroptime_seconds ==
                kernel_defaults->tcp_rxt_conndroptime_seconds,
              "0ms preserves macOS TCP_RXT_CONNDROPTIME kernel default");

  close_stream(io_ctx, stream);
  std::error_code ignored{};
  control_client.close(ignored);
  control_server.close(ignored);
  peer.close(ignored);
  acceptor.close(ignored);
}

void
plain_stream_subsecond_timings_round_up_and_custom_timings_apply([[maybe_unused]] context& ctx)
{
  asio::io_context io_ctx{};
  loopback_acceptor server{ io_ctx };

  io::tcp_socket_options opts{};
  opts.enable_tcp_keep_alive = true;
  opts.tcp_keep_alive_idle = 500ms;
  opts.tcp_keep_alive_probe_interval = 1001ms;
  opts.tcp_keep_alive_count = 4;
  opts.tcp_user_timeout = 1500ms;
  io::plain_stream_impl stream{ io_ctx, opts };

  connect_plain_stream(io_ctx, stream, server.endpoint);
  const auto applied = stream.inspect_tcp_socket_options();
  assert_true(applied.has_value(), "applied options readable");

  if (applied->keep_alive_idle_seconds.has_value()) {
    assert_eq(*applied->keep_alive_idle_seconds, 1, "500ms idle rounds up to 1s");
  }
  if (applied->keep_alive_probe_interval_seconds.has_value()) {
    assert_eq(*applied->keep_alive_probe_interval_seconds, 2, "1001ms probe rounds up to 2s");
  }
  if (applied->keep_alive_count.has_value()) {
    assert_eq(*applied->keep_alive_count, 4, "custom probe count 4 applied");
  }
#if defined(__linux__)
  assert_true(applied->tcp_user_timeout_ms.has_value(), "Linux reports TCP_USER_TIMEOUT");
  assert_eq(*applied->tcp_user_timeout_ms, 1'500, "Linux preserves exact 1500ms");
#elif defined(__APPLE__)
  assert_true(applied->tcp_rxt_conndroptime_seconds.has_value(),
              "macOS reports TCP_RXT_CONNDROPTIME");
  assert_eq(*applied->tcp_rxt_conndroptime_seconds, 2, "macOS rounds 1500ms up to 2s");
#endif

  close_stream(io_ctx, stream);
  server.close();
}

void
plain_stream_staggered_connect_applies_socket_options_to_winner([[maybe_unused]] context& ctx)
{
  asio::io_context io_ctx{};
  loopback_acceptor server{ io_ctx };

  io::tcp_socket_options opts{};
  opts.tcp_keep_alive_idle = 17s;
  opts.tcp_keep_alive_probe_interval = 4s;
  opts.tcp_keep_alive_count = 5;
  io::plain_stream_impl stream{ io_ctx, opts };

  std::error_code connect_ec{};
  bool done = false;
  stream.async_connect_staggered(
    server.endpoint, "127.0.0.1", io::staggered_connect_options{}, [&](std::error_code ec) {
      connect_ec = ec;
      done = true;
    });
  io_ctx.run();
  assert_true(done, "staggered connect handler ran");
  assert_eq(connect_ec.value(), 0, "staggered loopback connect succeeded");

  const auto applied = stream.inspect_tcp_socket_options();
  assert_true(applied.has_value(), "winning staggered socket reports applied options");
  assert_true(applied->no_delay.has_value() && *applied->no_delay, "TCP_NODELAY set on winner");
  assert_true(applied->keep_alive.has_value() && *applied->keep_alive,
              "SO_KEEPALIVE set on winner");
  if (applied->keep_alive_idle_seconds.has_value()) {
    assert_eq(*applied->keep_alive_idle_seconds, 17, "idle 17s set on winner");
  }
  if (applied->keep_alive_probe_interval_seconds.has_value()) {
    assert_eq(*applied->keep_alive_probe_interval_seconds, 4, "probe interval 4s set on winner");
  }
  if (applied->keep_alive_count.has_value()) {
    assert_eq(*applied->keep_alive_count, 5, "probe count 5 set on winner");
  }

  close_stream(io_ctx, stream);
  server.close();
}

void
tls_stream_applies_socket_options_before_tls_handshake_completes([[maybe_unused]] context& ctx)
{
  asio::io_context io_ctx{};
  asio::ip::tcp::acceptor acceptor(
    io_ctx, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 });
  const auto ep = acceptor.local_endpoint();

  // Accept TCP and stay silent so TLS async_handshake remains in flight.
  std::optional<asio::ip::tcp::socket> peer{};
  std::atomic<bool> accepted{ false };
  acceptor.async_accept([&](std::error_code ec, asio::ip::tcp::socket sock) {
    if (!ec) {
      peer.emplace(std::move(sock));
      accepted.store(true, std::memory_order_release);
    }
  });

  auto ssl_ctx = std::make_shared<asio::ssl::context>(asio::ssl::context::tls_client);
  couchbase::core::tls_context_provider tls_provider{ ssl_ctx };

  io::tcp_socket_options opts{};
  opts.tcp_keep_alive_idle = 19s;
  opts.tcp_keep_alive_probe_interval = 6s;
  opts.tcp_keep_alive_count = 4;
  io::tls_stream_impl stream{ io_ctx, tls_provider, opts };

  std::atomic<bool> connect_completed{ false };
  stream.async_connect(ep, "localhost", [&](std::error_code) {
    connect_completed.store(true, std::memory_order_release);
  });

  std::thread runner([&]() {
    io_ctx.run();
  });

  const auto deadline = std::chrono::steady_clock::now() + 2s;
  std::optional<io::applied_tcp_socket_options> observed{};
  while (std::chrono::steady_clock::now() < deadline) {
    if (accepted.load(std::memory_order_acquire)) {
      auto snap = stream.inspect_tcp_socket_options();
      if (snap.has_value() && snap->keep_alive.has_value() && *snap->keep_alive) {
        observed = snap;
        break;
      }
    }
    std::this_thread::sleep_for(5ms);
  }

  assert_true(observed.has_value(), "socket options applied while TLS handshake is in flight");
  assert_false(connect_completed.load(std::memory_order_acquire),
               "TLS async_connect has not completed yet");
  assert_true(observed->no_delay.has_value() && *observed->no_delay,
              "TCP_NODELAY active during TLS handshake");
  if (observed->keep_alive_idle_seconds.has_value()) {
    assert_eq(*observed->keep_alive_idle_seconds, 19, "idle 19s active during TLS handshake");
  }
  if (observed->keep_alive_probe_interval_seconds.has_value()) {
    assert_eq(*observed->keep_alive_probe_interval_seconds, 6, "probe 6s active during handshake");
  }
  if (observed->keep_alive_count.has_value()) {
    assert_eq(*observed->keep_alive_count, 4, "count 4 active during TLS handshake");
  }

  std::atomic<bool> closed{ false };
  stream.close([&](std::error_code) {
    closed.store(true, std::memory_order_release);
  });
  if (peer) {
    std::error_code ec{};
    peer->close(ec);
  }
  {
    std::error_code ec{};
    acceptor.close(ec);
  }
  runner.join();
  assert_true(closed.load(std::memory_order_acquire), "TLS stream closed cleanly");
}

void
warn_on_user_timeout_shorter_than_keep_alive_idle([[maybe_unused]] context& ctx)
{
  std::mutex mtx{};
  std::vector<std::string> warnings{};
  const scoped_log_callback guard{ [&](std::string_view msg,
                                       couchbase::core::logger::level lvl,
                                       const couchbase::core::logger::log_location&) {
    if (lvl == couchbase::core::logger::level::warn) {
      const std::scoped_lock lock(mtx);
      warnings.emplace_back(msg);
    }
  } };

  io::tcp_socket_options aligned{};
  io::warn_if_tcp_user_timeout_mismatches_keep_alive(aligned);
  {
    const std::scoped_lock lock(mtx);
    assert_true(warnings.empty(), "auto-derived default emits no warning");
  }

  io::tcp_socket_options mismatch{};
  mismatch.tcp_keep_alive_idle = 60s;
  mismatch.tcp_user_timeout = 11s;
  io::warn_if_tcp_user_timeout_mismatches_keep_alive(mismatch);
  {
    const std::scoped_lock lock(mtx);
    assert_eq(
      warnings.size(), std::size_t{ 1 }, "tcp_user_timeout shorter than idle emits one warning");
  }
}

void
network_options_to_origin_and_json_round_trip([[maybe_unused]] context& ctx)
{
  couchbase::cluster_options opts{ "Administrator", "password" };
  opts.network()
    .enable_tcp_keep_alive(true)
    .tcp_keep_alive_idle(20s)
    .tcp_keep_alive_probe_interval(4s)
    .tcp_keep_alive_count(5)
    .tcp_user_timeout(35s);

  const auto origin =
    couchbase::core::impl::options_to_origin("couchbase://127.0.0.1", opts.build());
  assert_true(origin.options().enable_tcp_keep_alive, "enable_tcp_keep_alive forwarded");
  assert_eq(origin.options().tcp_keep_alive_interval.count(), 20'000, "idle forwarded");
  assert_eq(origin.options().tcp_keep_alive_probe_interval.count(), 4'000, "probe forwarded");
  assert_eq(origin.options().tcp_keep_alive_count, std::uint32_t{ 5 }, "count forwarded");
  assert_true(origin.options().tcp_user_timeout.has_value(), "tcp_user_timeout forwarded");
  assert_eq(origin.options().tcp_user_timeout->count(), 35'000, "tcp_user_timeout value matches");

  const auto origin_json = origin.to_json();
  const auto parsed = couchbase::core::utils::json::parse(std::string_view{ origin_json });
  const auto& json_opts = parsed.at("options");
  assert_eq(json_opts.at("tcp_keep_alive_count").as<std::uint32_t>(),
            std::uint32_t{ 5 },
            "origin::to_json includes tcp_keep_alive_count");
  assert_eq(json_opts.at("tcp_keep_alive_probe_interval").as<std::string>(),
            std::string{ "4000ms" },
            "origin::to_json includes tcp_keep_alive_probe_interval");
  assert_eq(json_opts.at("tcp_user_timeout").as<std::string>(),
            std::string{ "35000ms" },
            "origin::to_json includes tcp_user_timeout");

  // Connection string overrides builder values.
  const auto overridden = couchbase::core::impl::options_to_origin(
    "couchbase://127.0.0.1?tcp_keep_alive_interval=10s&tcp_user_timeout=0", opts.build());
  assert_eq(overridden.options().tcp_keep_alive_interval.count(),
            10'000,
            "connection string overrides builder idle");
  assert_true(overridden.options().tcp_user_timeout.has_value() &&
                overridden.options().tcp_user_timeout->count() == 0,
              "connection string overrides builder tcp_user_timeout with 0ms");

  // Resetting tcp_user_timeout via std::nullopt restores auto-derivation (20s + 4s * 5 = 40s).
  opts.network().tcp_user_timeout(std::nullopt);
  const auto reset_origin =
    couchbase::core::impl::options_to_origin("couchbase://127.0.0.1", opts.build());
  assert_false(reset_origin.options().tcp_user_timeout.has_value(),
               "tcp_user_timeout(std::nullopt) clears explicit override");
  const auto reset_json_str = reset_origin.to_json();
  const auto reset_json = couchbase::core::utils::json::parse(std::string_view{ reset_json_str });
  assert_eq(reset_json.at("options").at("tcp_user_timeout").as<std::string>(),
            std::string{ "40000ms" },
            "unset tcp_user_timeout serializes its effective derived duration");

  // With keep-alive disabled and tcp_user_timeout unset, effective value is 0ms (OS default).
  opts.network().enable_tcp_keep_alive(false);
  const auto disabled_origin =
    couchbase::core::impl::options_to_origin("couchbase://127.0.0.1", opts.build());
  const auto disabled_json_str = disabled_origin.to_json();
  const auto disabled_json =
    couchbase::core::utils::json::parse(std::string_view{ disabled_json_str });
  assert_eq(disabled_json.at("options").at("tcp_user_timeout").as<std::string>(),
            std::string{ "0ms" },
            "disabled keep-alive with unset tcp_user_timeout serializes 0ms (OS default)");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    "unit/connection/tcp_socket_options",
    {
      { CASE(effective_tcp_user_timeout_derivation_and_overrides), {}, timeout::instant },
      { CASE(plain_stream_applies_default_tcp_socket_options), {}, timeout::network },
      { CASE(plain_stream_respects_disabled_keep_alive_and_explicit_user_timeout),
        {},
        timeout::network },
      { CASE(plain_stream_zero_timings_preserve_kernel_defaults), {}, timeout::network },
      { CASE(plain_stream_subsecond_timings_round_up_and_custom_timings_apply),
        {},
        timeout::network },
      { CASE(plain_stream_staggered_connect_applies_socket_options_to_winner),
        {},
        timeout::network },
      { CASE(tls_stream_applies_socket_options_before_tls_handshake_completes),
        {},
        timeout::network },
      { CASE(warn_on_user_timeout_shorter_than_keep_alive_idle), {}, timeout::instant },
      { CASE(network_options_to_origin_and_json_round_trip), {}, timeout::instant },
    },
  };
}
} // namespace couchbase::test
