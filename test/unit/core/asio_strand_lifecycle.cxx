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
#include "core/io/dns_client.hxx"
#include "core/io/dns_config.hxx"
#include "core/io/http_context.hxx"
#include "core/io/http_message.hxx"
#include "core/io/http_session.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/io/query_cache.hxx"
#include "core/io/streams.hxx"
#include "core/origin.hxx"
#include "core/ping_reporter.hxx"
#include "core/service_type.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"

#include <couchbase/error_codes.hxx>
#include <couchbase/retry_reason.hxx>

#include <asio/buffer.hpp>
#include <asio/error.hpp>
#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/address_v4.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ip/udp.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>
#include <asio/write.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <optional>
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

auto
make_test_origin(std::uint16_t port) -> couchbase::core::origin
{
  couchbase::core::cluster_credentials auth{};
  auth.username = "Administrator";
  auth.password = "password";
  couchbase::core::cluster_options opts{};
  opts.enable_tls = false;
  opts.connect_timeout = 200ms;
  opts.bootstrap_timeout = 200ms;
  opts.resolve_timeout = 200ms;
  opts.key_value_timeout = 200ms;
  return couchbase::core::origin(std::move(auth), "127.0.0.1", std::to_string(port), opts);
}

// Encodes a minimal DNS response with the requested ID, optional TC=1 truncation bit, and an
// optional SRV answer pointing to `target_host:target_port`.
auto
encode_dns_srv_response(std::uint16_t id,
                        bool truncated,
                        const std::optional<std::pair<std::string, std::uint16_t>>& srv_answer)
  -> std::vector<std::uint8_t>
{
  std::vector<std::uint8_t> out;
  auto push_u16 = [&out](std::uint16_t v) {
    out.push_back(static_cast<std::uint8_t>((v >> 8U) & 0xffU));
    out.push_back(static_cast<std::uint8_t>(v & 0xffU));
  };
  auto push_u32 = [&out](std::uint32_t v) {
    out.push_back(static_cast<std::uint8_t>((v >> 24U) & 0xffU));
    out.push_back(static_cast<std::uint8_t>((v >> 16U) & 0xffU));
    out.push_back(static_cast<std::uint8_t>((v >> 8U) & 0xffU));
    out.push_back(static_cast<std::uint8_t>(v & 0xffU));
  };
  auto push_name = [&out](const std::string& host) {
    std::size_t start = 0;
    while (start < host.size()) {
      auto dot = host.find('.', start);
      if (dot == std::string::npos) {
        dot = host.size();
      }
      const auto len = dot - start;
      out.push_back(static_cast<std::uint8_t>(len));
      for (std::size_t i = start; i < dot; ++i) {
        out.push_back(static_cast<std::uint8_t>(host[i]));
      }
      start = dot + 1;
    }
    out.push_back(0);
  };

  push_u16(id);
  // QR=1 (0x8000), optional TC=1 (0x0200), RCODE=0.
  push_u16(static_cast<std::uint16_t>(0x8000U | (truncated ? 0x0200U : 0x0000U)));
  push_u16(1); // QDCOUNT
  push_u16(srv_answer.has_value() ? 1 : 0);
  push_u16(0); // NSCOUNT
  push_u16(0); // ARCOUNT

  push_name("_couchbase._tcp.example.test");
  push_u16(33); // QTYPE = SRV
  push_u16(1);  // QCLASS = IN

  if (srv_answer.has_value()) {
    push_name("_couchbase._tcp.example.test");
    push_u16(33); // TYPE = SRV
    push_u16(1);  // CLASS = IN
    push_u32(60); // TTL

    std::vector<std::uint8_t> rdata;
    auto push_rdata_u16 = [&rdata](std::uint16_t v) {
      rdata.push_back(static_cast<std::uint8_t>((v >> 8U) & 0xffU));
      rdata.push_back(static_cast<std::uint8_t>(v & 0xffU));
    };
    push_rdata_u16(0); // priority
    push_rdata_u16(0); // weight
    push_rdata_u16(srv_answer->second);
    std::size_t start = 0;
    const auto& host = srv_answer->first;
    while (start < host.size()) {
      auto dot = host.find('.', start);
      if (dot == std::string::npos) {
        dot = host.size();
      }
      const auto len = dot - start;
      rdata.push_back(static_cast<std::uint8_t>(len));
      for (std::size_t i = start; i < dot; ++i) {
        rdata.push_back(static_cast<std::uint8_t>(host[i]));
      }
      start = dot + 1;
    }
    rdata.push_back(0);

    push_u16(static_cast<std::uint16_t>(rdata.size()));
    out.insert(out.end(), rdata.begin(), rdata.end());
  }
  return out;
}

void
tls_stream_abort_connect_invokes_handler_with_operation_aborted([[maybe_unused]] context& ctx)
{
  asio::io_context io{ 1 };
  asio::ip::tcp::acceptor acceptor(io,
                                   asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
  const auto endpoint = acceptor.local_endpoint();

  // Accept TCP and stay silent so tls_stream_impl enters async_handshake and waits.
  asio::ip::tcp::socket accepted_peer(io);
  bool accepted{ false };
  acceptor.async_accept(accepted_peer, [&](std::error_code ec) {
    assert_success(ec, "silent TLS peer accepts TCP connection");
    accepted = true;
  });

  couchbase::core::tls_context_provider tls_provider(
    std::make_shared<asio::ssl::context>(asio::ssl::context::tls_client));
  couchbase::core::io::tls_stream_impl stream(io, tls_provider);

  std::optional<std::error_code> connect_ec{};
  bool close_invoked{ false };

  asio::post(stream.get_executor(), [&]() {
    stream.async_connect(endpoint, "localhost", [&](std::error_code ec) {
      connect_ec = ec;
    });
  });

  // Abort the in-flight TLS handshake after TCP accept completes.
  asio::steady_timer abort_timer(io, 20ms);
  abort_timer.async_wait([&](std::error_code ec) {
    if (ec) {
      return;
    }
    stream.close([&](std::error_code) {
      close_invoked = true;
    });
  });

  io.run_for(2s);
  assert_true(accepted, "silent peer accepted TCP connection");
  assert_true(close_invoked, "stream.close() completed");
  assert_true(connect_ec.has_value(),
              "tls_stream_impl::async_connect() must invoke handler on abort");
  assert_eq(*connect_ec,
            asio::error::operation_aborted,
            "aborted tls_stream_impl::async_connect() must deliver operation_aborted");
}

void
plain_stream_concurrent_close_and_read_on_multithreaded_io([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  auto server_strand = asio::make_strand(io);

  asio::ip::tcp::acceptor acceptor(server_strand,
                                   asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
  const auto endpoint = acceptor.local_endpoint();

  std::vector<std::shared_ptr<asio::ip::tcp::socket>> peers;
  std::function<void()> accept_loop;
  accept_loop = [&]() {
    auto peer = std::make_shared<asio::ip::tcp::socket>(server_strand);
    acceptor.async_accept(*peer, [&, peer](std::error_code ec) {
      if (ec) {
        return;
      }
      peers.push_back(peer);
      accept_loop();
    });
  };
  asio::post(server_strand, [&]() {
    accept_loop();
  });

  std::vector<std::thread> threads;
  threads.reserve(4);
  for (int i = 0; i < 4; ++i) {
    threads.emplace_back([&io]() {
      io.run();
    });
  }

  for (int iter = 0; iter < 30; ++iter) {
    auto stream = std::make_shared<couchbase::core::io::plain_stream_impl>(io);
    auto read_buf = std::make_shared<std::array<char, 64>>();
    std::promise<std::error_code> connected_promise;
    auto connected_future = connected_promise.get_future();

    asio::post(stream->get_executor(), [stream, endpoint, &connected_promise]() {
      stream->async_connect(endpoint, "localhost", [&connected_promise](std::error_code ec) {
        connected_promise.set_value(ec);
      });
    });
    assert_success(connected_future.get(), "plain_stream_impl connected");

    // Start async_read_some on the strand, then race close() and is_open() from the caller thread
    // and drop the caller's reference to plain_stream_impl before the read handler finishes.
    std::promise<std::error_code> read_promise;
    auto read_future = read_promise.get_future();
    asio::post(stream->get_executor(), [stream, read_buf, &read_promise]() {
      stream->async_read_some(asio::buffer(*read_buf),
                              [read_buf, &read_promise](std::error_code ec, std::size_t) {
                                read_promise.set_value(ec);
                              });
    });

    static_cast<void>(stream->is_open());
    stream->close([](std::error_code) {
    });
    static_cast<void>(stream->is_open());
    // Release stream immediately so plain_stream_impl can be destroyed while close/read settle.
    stream.reset();

    const auto read_ec = read_future.get();
    assert_true(static_cast<bool>(read_ec),
                "closed plain_stream_impl read must complete with error");
  }

  asio::post(server_strand, [&]() {
    std::error_code ignore_ec;
    acceptor.close(ignore_ec);
    for (const auto& peer : peers) {
      peer->close(ignore_ec);
    }
    peers.clear();
    guard.reset();
  });
  for (auto& t : threads) {
    t.join();
  }
}

void
mcbp_session_multithreaded_bootstrap_ping_write_reauth_and_stop([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  auto server_strand = asio::make_strand(io);

  asio::ip::tcp::acceptor acceptor(server_strand,
                                   asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
  const auto port = acceptor.local_endpoint().port();

  std::vector<std::shared_ptr<asio::ip::tcp::socket>> peers;
  std::function<void()> accept_loop;
  accept_loop = [&]() {
    auto peer = std::make_shared<asio::ip::tcp::socket>(server_strand);
    acceptor.async_accept(*peer, [&, peer](std::error_code ec) {
      if (ec) {
        return;
      }
      peers.push_back(peer);
      accept_loop();
    });
  };
  asio::post(server_strand, [&]() {
    accept_loop();
  });

  std::vector<std::thread> threads;
  threads.reserve(4);
  for (int i = 0; i < 4; ++i) {
    threads.emplace_back([&io]() {
      io.run();
    });
  }

  for (int iter = 0; iter < 25; ++iter) {
    auto origin = make_test_origin(port);
    auto session = std::make_shared<couchbase::core::io::mcbp_session>(
      "client-id", "node-uuid", io, std::move(origin), nullptr);

    std::atomic<int> bootstrap_calls{ 0 };
    std::promise<void> bootstrap_done;
    auto bootstrap_future = bootstrap_done.get_future();

    session->bootstrap([&bootstrap_calls, &bootstrap_done](
                         std::error_code, const couchbase::core::topology::configuration&) {
      if (bootstrap_calls.fetch_add(1, std::memory_order_acq_rel) == 0) {
        bootstrap_done.set_value();
      }
    });

    // Race writes, reauthenticate(), and stop() from caller threads while the 4 io_context threads
    // run resolve, connect, timers, and strand handlers.
    std::thread stopper([session]() {
      std::this_thread::sleep_for(2ms);
      session->stop(couchbase::retry_reason::do_not_retry);
    });
    session->write_and_flush({ std::byte{ 0x80 }, std::byte{ 0x00 } });
    session->reauthenticate();
    stopper.join();
    session->stop(couchbase::retry_reason::do_not_retry);

    assert_true(bootstrap_future.wait_for(2s) == std::future_status::ready,
                "mcbp_session bootstrap callback must complete on stop");
    assert_eq(bootstrap_calls.load(std::memory_order_acquire),
              1,
              "mcbp_session bootstrap callback must run exactly once");
  }

  asio::post(server_strand, [&]() {
    std::error_code ignore_ec;
    acceptor.close(ignore_ec);
    for (const auto& peer : peers) {
      peer->close(ignore_ec);
    }
    peers.clear();
    guard.reset();
  });
  for (auto& t : threads) {
    t.join();
  }
}

void
http_session_multithreaded_connect_write_and_stop([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  auto server_strand = asio::make_strand(io);

  asio::ip::tcp::acceptor acceptor(server_strand,
                                   asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
  const auto port = acceptor.local_endpoint().port();

  std::vector<std::shared_ptr<asio::ip::tcp::socket>> peers;
  std::function<void()> accept_loop;
  accept_loop = [&]() {
    auto peer = std::make_shared<asio::ip::tcp::socket>(server_strand);
    acceptor.async_accept(*peer, [&, peer](std::error_code ec) {
      if (ec) {
        return;
      }
      peers.push_back(peer);
      accept_loop();
    });
  };
  asio::post(server_strand, [&]() {
    accept_loop();
  });

  auto origin = make_test_origin(port);
  couchbase::core::topology::configuration config{};
  couchbase::core::cluster_options opts{};
  opts.enable_tls = false;
  opts.connect_timeout = 200ms;
  couchbase::core::query_cache qcache{};
  couchbase::core::http_context http_ctx{
    config, opts, qcache, "127.0.0.1", port, "127.0.0.1", port
  };

  std::vector<std::thread> threads;
  threads.reserve(4);
  for (int i = 0; i < 4; ++i) {
    threads.emplace_back([&io]() {
      io.run();
    });
  }

  for (int iter = 0; iter < 25; ++iter) {
    auto session =
      std::make_shared<couchbase::core::io::http_session>(couchbase::core::service_type::query,
                                                          "client-id",
                                                          "node-uuid",
                                                          io,
                                                          origin,
                                                          "127.0.0.1",
                                                          std::to_string(port),
                                                          http_ctx,
                                                          /* pool_generation */ 0);

    std::promise<void> connected_promise;
    auto connected_future = connected_promise.get_future();
    session->connect([session, &connected_promise]() {
      couchbase::core::io::http_request req{};
      req.method = "GET";
      req.path = "/query/service";
      session->write_and_subscribe(req, [](std::error_code, couchbase::core::io::http_response&&) {
      });
      connected_promise.set_value();
    });

    std::thread stopper([session]() {
      std::this_thread::sleep_for(2ms);
      session->stop();
    });
    session->set_idle(50ms);
    stopper.join();
    session->stop();
    assert_true(connected_future.wait_for(2s) == std::future_status::ready,
                "http_session connect callback must complete on stop");
  }

  asio::post(server_strand, [&]() {
    std::error_code ignore_ec;
    acceptor.close(ignore_ec);
    for (const auto& peer : peers) {
      peer->close(ignore_ec);
    }
    peers.clear();
    guard.reset();
  });
  for (auto& t : threads) {
    t.join();
  }
}

auto
bind_matched_tcp_and_udp_loopback(asio::strand<asio::io_context::executor_type>& strand)
  -> std::pair<asio::ip::tcp::acceptor, asio::ip::udp::socket>
{
  // Keep rejected TCP acceptors open across attempts so each iteration receives a distinct
  // ephemeral port when TCP and UDP port tables diverge (e.g. Windows excluded UDP ranges).
  std::vector<asio::ip::tcp::acceptor> rejected_acceptors;
  std::error_code last_ec;
  constexpr int max_attempts = 32;

  for (int attempt = 0; attempt < max_attempts; ++attempt) {
    asio::ip::tcp::acceptor tcp_acceptor(
      strand, asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto port = tcp_acceptor.local_endpoint().port();

    asio::ip::udp::socket udp_server(strand);
    std::error_code ec;
    udp_server.open(asio::ip::udp::v4(), ec);
    if (!ec) {
      udp_server.bind(asio::ip::udp::endpoint(asio::ip::address_v4::loopback(), port), ec);
    }
    if (!ec) {
      return { std::move(tcp_acceptor), std::move(udp_server) };
    }
    last_ec = ec;
    if (ec != asio::error::address_in_use && ec != asio::error::access_denied) {
      break;
    }
    rejected_acceptors.push_back(std::move(tcp_acceptor));
  }

  throw std::system_error(last_ec, "bind matched TCP/UDP loopback port");
}

void
dns_srv_command_multithreaded_timeout_and_tcp_fallback_single_callback(
  [[maybe_unused]] context& ctx)
{
  // Part 1: Truncated UDP response triggers TCP fallback on the same port and invokes callback
  // once.
  {
    asio::io_context io;
    auto guard = asio::make_work_guard(io);
    auto server_strand = asio::make_strand(io);

    auto matched_sockets = bind_matched_tcp_and_udp_loopback(server_strand);
    auto tcp_acceptor = std::move(matched_sockets.first);
    auto udp_server = std::move(matched_sockets.second);
    const auto port = tcp_acceptor.local_endpoint().port();
    std::array<std::uint8_t, 512> udp_req{};
    asio::ip::udp::endpoint udp_peer{};
    udp_server.async_receive_from(
      asio::buffer(udp_req), udp_peer, [&](std::error_code ec, std::size_t n) {
        if (ec || n < 2) {
          return;
        }
        const auto id =
          static_cast<std::uint16_t>((static_cast<std::uint16_t>(udp_req[0]) << 8U) | udp_req[1]);
        auto resp = std::make_shared<std::vector<std::uint8_t>>(
          encode_dns_srv_response(id, /*truncated=*/true, std::nullopt));
        udp_server.async_send_to(
          asio::buffer(*resp), udp_peer, [resp](std::error_code, std::size_t) {
          });
      });

    auto tcp_peer = std::make_shared<asio::ip::tcp::socket>(server_strand);
    tcp_acceptor.async_accept(*tcp_peer, [tcp_peer](std::error_code ec) {
      if (ec) {
        return;
      }
      auto len_buf = std::make_shared<std::array<std::uint8_t, 2>>();
      asio::async_read(
        *tcp_peer, asio::buffer(*len_buf), [tcp_peer, len_buf](std::error_code ec2, std::size_t) {
          if (ec2) {
            return;
          }
          const auto req_len = static_cast<std::size_t>(
            (static_cast<std::uint16_t>((*len_buf)[0]) << 8U) | (*len_buf)[1]);
          auto req_body = std::make_shared<std::vector<std::uint8_t>>(req_len);
          asio::async_read(
            *tcp_peer,
            asio::buffer(*req_body),
            [tcp_peer, req_body](std::error_code ec3, std::size_t n) {
              if (ec3 || n < 2) {
                return;
              }
              const auto id = static_cast<std::uint16_t>(
                (static_cast<std::uint16_t>((*req_body)[0]) << 8U) | (*req_body)[1]);
              auto body = encode_dns_srv_response(
                id,
                /*truncated=*/false,
                std::make_pair(std::string("node1.example.test"), std::uint16_t{ 11210 }));
              auto framed = std::make_shared<std::vector<std::uint8_t>>();
              framed->reserve(2 + body.size());
              framed->push_back(static_cast<std::uint8_t>((body.size() >> 8U) & 0xffU));
              framed->push_back(static_cast<std::uint8_t>(body.size() & 0xffU));
              framed->insert(framed->end(), body.begin(), body.end());
              asio::async_write(
                *tcp_peer, asio::buffer(*framed), [tcp_peer, framed](std::error_code, std::size_t) {
                });
            });
        });
    });

    std::vector<std::thread> threads;
    for (int i = 0; i < 4; ++i) {
      threads.emplace_back([&io]() {
        io.run();
      });
    }

    couchbase::core::io::dns::dns_client client(io);
    couchbase::core::io::dns::dns_config config("127.0.0.1", port, 2s);
    std::atomic<int> callbacks{ 0 };
    std::promise<couchbase::core::io::dns::dns_srv_response> resp_promise;
    auto resp_future = resp_promise.get_future();
    client.query_srv(
      "example.test",
      "_couchbase",
      config,
      [&callbacks, &resp_promise](couchbase::core::io::dns::dns_srv_response&& resp) {
        if (callbacks.fetch_add(1, std::memory_order_acq_rel) == 0) {
          resp_promise.set_value(std::move(resp));
        }
      });

    auto resp = resp_future.get();
    assert_success(resp.ec, "DNS SRV TCP fallback must succeed");
    assert_eq(resp.targets.size(), std::size_t{ 1 }, "DNS SRV TCP fallback must return one target");
    assert_eq(resp.targets.front().hostname,
              std::string("node1.example.test"),
              "DNS SRV TCP fallback hostname matches");
    assert_eq(
      resp.targets.front().port, std::uint16_t{ 11210 }, "DNS SRV TCP fallback port matches");

    asio::post(server_strand, [&]() {
      std::error_code ignore_ec;
      udp_server.close(ignore_ec);
      tcp_acceptor.close(ignore_ec);
      tcp_peer->close(ignore_ec);
      guard.reset();
    });
    for (auto& t : threads) {
      t.join();
    }
    assert_eq(callbacks.load(std::memory_order_acquire),
              1,
              "DNS SRV completion handler must run exactly once on TCP fallback");
  }

  // Part 2: Race total_timeout against delayed UDP replies on a 4-thread io_context.
  {
    asio::io_context io;
    auto guard = asio::make_work_guard(io);
    auto server_strand = asio::make_strand(io);

    asio::ip::udp::socket udp_server(server_strand,
                                     asio::ip::udp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto port = udp_server.local_endpoint().port();

    bool server_stopped = false;
    std::function<void()> recv_loop;
    recv_loop = [&]() {
      auto buf = std::make_shared<std::array<std::uint8_t, 512>>();
      auto peer = std::make_shared<asio::ip::udp::endpoint>();
      udp_server.async_receive_from(
        asio::buffer(*buf), *peer, [&, buf, peer](std::error_code ec, std::size_t n) {
          if (ec || server_stopped) {
            return;
          }
          if (n >= 2) {
            const auto id =
              static_cast<std::uint16_t>((static_cast<std::uint16_t>((*buf)[0]) << 8U) | (*buf)[1]);
            auto delay = std::make_shared<asio::steady_timer>(server_strand, 15ms);
            delay->async_wait(
              [&udp_server, &server_stopped, delay, peer, id](std::error_code timer_ec) {
                if (timer_ec || server_stopped) {
                  return;
                }
                auto resp = std::make_shared<std::vector<std::uint8_t>>(encode_dns_srv_response(
                  id,
                  /*truncated=*/false,
                  std::make_pair(std::string("node2.example.test"), std::uint16_t{ 11210 })));
                udp_server.async_send_to(
                  asio::buffer(*resp), *peer, [resp](std::error_code, std::size_t) {
                  });
              });
          }
          recv_loop();
        });
    };
    asio::post(server_strand, [&]() {
      recv_loop();
    });

    std::vector<std::thread> threads;
    for (int i = 0; i < 4; ++i) {
      threads.emplace_back([&io]() {
        io.run();
      });
    }

    constexpr int iterations = 25;
    std::vector<std::shared_ptr<std::atomic<int>>> counts;
    counts.reserve(iterations);
    std::atomic<int> remaining{ iterations };
    std::promise<void> all_done;
    auto all_done_future = all_done.get_future();

    couchbase::core::io::dns::dns_client client(io);
    couchbase::core::io::dns::dns_config config("127.0.0.1", port, 30ms);
    for (int i = 0; i < iterations; ++i) {
      auto count = std::make_shared<std::atomic<int>>(0);
      counts.push_back(count);
      client.query_srv(
        "example.test",
        "_couchbase",
        config,
        [count, &remaining, &all_done](couchbase::core::io::dns::dns_srv_response&&) {
          if (count->fetch_add(1, std::memory_order_acq_rel) == 0) {
            if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
              all_done.set_value();
            }
          }
        });
    }

    assert_true(all_done_future.wait_for(5s) == std::future_status::ready,
                "all racing DNS queries must complete");
    // Wait briefly for any stray duplicate callbacks to surface if the one-shot guard failed.
    std::this_thread::sleep_for(40ms);

    asio::post(server_strand, [&]() {
      server_stopped = true;
      std::error_code ignore_ec;
      udp_server.close(ignore_ec);
      guard.reset();
    });
    for (auto& t : threads) {
      t.join();
    }

    for (const auto& c : counts) {
      assert_eq(c->load(std::memory_order_acquire),
                1,
                "every racing DNS SRV query must invoke its handler exactly once");
    }
  }
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(tls_stream_abort_connect_invokes_handler_with_operation_aborted),
        {},
        timeout::network },
      { CASE(plain_stream_concurrent_close_and_read_on_multithreaded_io), {}, timeout::network },
      { CASE(mcbp_session_multithreaded_bootstrap_ping_write_reauth_and_stop),
        {},
        timeout::network },
      { CASE(http_session_multithreaded_connect_write_and_stop), {}, timeout::network },
      { CASE(dns_srv_command_multithreaded_timeout_and_tcp_fallback_single_callback),
        {},
        timeout::network },
    },
  };
}

} // namespace couchbase::test
