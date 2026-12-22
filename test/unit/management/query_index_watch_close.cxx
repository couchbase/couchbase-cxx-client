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

// Regression tests for query_index_manager::watch_indexes() across cluster::close() on classic
// couchbase:// clusters (CXXCBC-1343).

#include "framework/test_registry.hxx"
#include "utils/fake_kv_node.hxx"
#include "utils/watch_close_test_helpers.hxx"

#include "core/cluster.hxx"
#include "core/impl/watch_query_indexes.hxx"
#include "core/origin.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/cluster_options.hxx>
#include <couchbase/error_codes.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/read_until.hpp>
#include <asio/streambuf.hpp>
#include <asio/write.hpp>
#include <spdlog/fmt/fmt.h>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <istream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;
using utils::assert_post_close_watches_fail_closed;
using utils::drainable_core_cluster;
using utils::fake_kv_node;
using utils::one_shot_signal;
using utils::verify_core_watch_backoff_close;
using utils::verify_public_watch_backoff_close;
using utils::watch_probe;
using utils::watch_spec;
using utils::watch_spy_tracer;

auto
make_http_json_response(std::string_view status_line, std::string_view body) -> std::string
{
  return fmt::format("HTTP/1.1 {}\r\n"
                     "Content-Type: application/json\r\n"
                     "Content-Length: {}\r\n"
                     "Connection: close\r\n\r\n{}",
                     status_line,
                     body.size(),
                     body);
}

auto
building_indexes_response() -> std::string
{
  return make_http_json_response(
    "200 OK",
    R"({"status":"success","results":[)"
    R"({"using":"gsi","name":"idx_a","state":"building","is_primary":false,"index_key":["`a`"],"keyspace_id":"default"},)"
    R"({"using":"gsi","name":"#primary","state":"building","is_primary":true,"index_key":[],"keyspace_id":"default"}]})");
}

auto
auth_error_response() -> std::string
{
  return make_http_json_response(
    "401 Unauthorized",
    R"({"status":"fatal","errors":[{"code":10500,"msg":"insufficient user permissions"}]})");
}

// Minimal loopback HTTP/1.1 responder; std::nullopt holds each request open until stop().
class fake_query_http_server
{
public:
  explicit fake_query_http_server(std::optional<std::string> response)
    : response_{ std::move(response) }
    , acceptor_{ io_, asio::ip::tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0) }
    , port_{ acceptor_.local_endpoint().port() }
  {
    accept();
    io_thread_ = std::thread([this]() {
      io_.run();
    });
  }

  fake_query_http_server(const fake_query_http_server&) = delete;
  fake_query_http_server(fake_query_http_server&&) = delete;
  auto operator=(const fake_query_http_server&) -> fake_query_http_server& = delete;
  auto operator=(fake_query_http_server&&) -> fake_query_http_server& = delete;

  ~fake_query_http_server()
  {
    stop();
  }

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  [[nodiscard]] auto wait_for_request(std::chrono::milliseconds budget) const -> bool
  {
    return arrived_.wait_for(budget);
  }

  [[nodiscard]] auto requests_served() const -> int
  {
    return requests_.load(std::memory_order_acquire);
  }

  void stop()
  {
    if (stopped_.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    asio::post(io_, [this]() {
      std::error_code ec;
      acceptor_.close(ec);
      for (const auto& s : sockets_) {
        if (s != nullptr) {
          s->close(ec);
        }
      }
      sockets_.clear();
      io_.stop();
    });
    if (io_thread_.joinable()) {
      io_thread_.join();
    }
  }

private:
  static auto parse_content_length(const std::string& headers) -> std::size_t
  {
    std::string lower(headers.size(), '\0');
    std::transform(headers.begin(), headers.end(), lower.begin(), [](char ch) {
      return (ch >= 'A' && ch <= 'Z') ? static_cast<char>(ch - 'A' + 'a') : ch;
    });
    constexpr std::string_view needle = "\r\ncontent-length:";
    const auto pos = lower.find(needle);
    if (pos == std::string::npos) {
      return 0;
    }
    const auto line_end = lower.find("\r\n", pos + needle.size());
    const auto end_pos = (line_end == std::string::npos) ? lower.size() : line_end;
    auto val_start = pos + needle.size();
    while (val_start < end_pos && (lower[val_start] == ' ' || lower[val_start] == '\t')) {
      ++val_start;
    }
    std::size_t parsed = 0;
    if (std::from_chars(lower.data() + val_start, lower.data() + end_pos, parsed).ec ==
        std::errc{}) {
      return parsed;
    }
    return 0;
  }

  void accept()
  {
    auto sock = std::make_shared<asio::ip::tcp::socket>(io_);
    acceptor_.async_accept(*sock, [this, sock](std::error_code ec) {
      if (ec || stopped_.load(std::memory_order_acquire)) {
        return;
      }
      sockets_.push_back(sock);
      handle_connection(sock);
      accept();
    });
  }

  void handle_connection(const std::shared_ptr<asio::ip::tcp::socket>& sock)
  {
    auto buf = std::make_shared<asio::streambuf>();
    auto& stream_buf = *buf;
    asio::async_read_until(
      *sock,
      stream_buf,
      "\r\n\r\n",
      [this, sock, buf = std::move(buf)](std::error_code ec, std::size_t hdr_bytes) mutable {
        if (ec || stopped_.load(std::memory_order_acquire)) {
          return;
        }
        std::string headers(hdr_bytes, '\0');
        std::istream is(buf.get());
        is.read(headers.data(), static_cast<std::streamsize>(hdr_bytes));
        const std::size_t content_length = parse_content_length(headers);

        auto on_full_request = [this, sock]() {
          requests_.fetch_add(1, std::memory_order_acq_rel);
          arrived_.signal();
          if (!response_.has_value()) {
            return;
          }
          auto payload = std::make_shared<std::string>(*response_);
          asio::async_write(
            *sock, asio::buffer(*payload), [sock, payload](std::error_code, std::size_t) {
              std::error_code ignored;
              sock->shutdown(asio::ip::tcp::socket::shutdown_both, ignored);
              sock->close(ignored);
            });
        };

        if (buf->size() >= content_length) {
          buf->consume(content_length);
          on_full_request();
        } else {
          const std::size_t remaining = content_length - buf->size();
          asio::async_read(*sock,
                           *buf,
                           asio::transfer_exactly(remaining),
                           [buf, content_length, on_full_request = std::move(on_full_request)](
                             std::error_code bec, std::size_t) mutable {
                             if (!bec) {
                               buf->consume(content_length);
                               on_full_request();
                             }
                           });
        }
      });
  }

  std::optional<std::string> response_;
  asio::io_context io_{};
  asio::ip::tcp::acceptor acceptor_;
  std::uint16_t port_;
  std::atomic_bool stopped_{ false };
  std::atomic<int> requests_{ 0 };
  one_shot_signal arrived_{};
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> sockets_{};
  std::thread io_thread_{};
};

// Composes fake_kv_node (MCBP bootstrap) with fake_query_http_server (N1QL HTTP endpoint).
struct fake_query_cluster {
  fake_query_http_server http;
  fake_kv_node kv;

  explicit fake_query_cluster(std::optional<std::string> response)
    : http{ std::move(response) }
    , kv{ http.port() }
  {
  }

  [[nodiscard]] auto connection_string() const -> std::string
  {
    return kv.connection_string();
  }
};

auto
connect_public_cluster(const fake_query_cluster& env,
                       std::shared_ptr<watch_spy_tracer> tracer = nullptr) -> couchbase::cluster
{
  couchbase::cluster_options options{ couchbase::password_authenticator::ldap_compatible(
    "Administrator", "password") };
  options.timeouts().bootstrap_timeout(scaled_budget(5s));
  options.timeouts().connect_timeout(scaled_budget(5s));
  options.network().config_poll_interval(60s);
  options.transactions().cleanup_config().cleanup_lost_attempts(false);
  options.transactions().cleanup_config().cleanup_client_attempts(false);
  if (tracer != nullptr) {
    options.tracing().tracer(std::move(tracer));
  }
  auto [err, cluster] = couchbase::cluster::connect(env.connection_string(), options).get();
  assert_false(static_cast<bool>(err.ec()),
               "connect(couchbase://) succeeds: " + err.ec().message());
  return cluster;
}

auto
make_core_origin(const fake_query_cluster& env, std::shared_ptr<watch_spy_tracer> tracer)
  -> couchbase::core::origin
{
  couchbase::core::cluster_credentials creds{ "Administrator", "password" };
  creds.allowed_sasl_mechanisms = { "PLAIN" };
  auto parsed = couchbase::core::utils::parse_connection_string(env.connection_string());
  couchbase::core::origin origin{ creds, parsed };
  origin.options().config_poll_interval = 60s;
  origin.options().enable_metrics = false;
  origin.options().enable_orphan_reporting = false;
  origin.options().enable_app_telemetry = false;
  origin.options().tracer = std::move(tracer);
  return origin;
}

void
verify_core_in_flight_close(const watch_spec& spec)
{
  fake_query_cluster env{ std::nullopt };
  auto tracer = std::make_shared<watch_spy_tracer>();
  drainable_core_cluster session;
  session.open(make_core_origin(env, tracer), spec.label);

  watch_probe probe;
  couchbase::core::impl::watch_query_indexes(session.core(),
                                             "default",
                                             {},
                                             {},
                                             spec.index_names,
                                             couchbase::watch_query_indexes_options{}
                                               .watch_primary(spec.watch_primary)
                                               .timeout(scaled_budget(60s))
                                               .polling_interval(scaled_budget(30s))
                                               .build(),
                                             probe.make_handler());

  assert_true(env.http.wait_for_request(scaled_budget(5s)),
              spec.label + ": get_all_indexes request reached HTTP server");
  assert_true(probe.is_pending(), spec.label + ": watch is pending before close");

  const bool drained = session.close_and_drain(scaled_budget(5s), spec.label);

  assert_true(drained, spec.label + ": io.run() drains promptly without re-arming polling timer");
  probe.assert_closed(spec.label, *tracer);
  assert_eq(env.http.requests_served(), 1, spec.label + ": no second poll after close");
}

void
named_watch_in_flight_at_close_is_cluster_closed([[maybe_unused]] context& ctx)
{
  verify_core_in_flight_close(watch_spec{ { "idx_a" }, false, "named in-flight" });
}

void
primary_only_watch_in_flight_at_close_is_cluster_closed([[maybe_unused]] context& ctx)
{
  verify_core_in_flight_close(watch_spec{ {}, true, "watch_primary in-flight" });
}

void
watch_in_backoff_completes_on_public_cluster_close([[maybe_unused]] context& ctx)
{
  fake_query_cluster env{ building_indexes_response() };
  auto tracer = std::make_shared<watch_spy_tracer>();
  auto cluster = connect_public_cluster(env, tracer);

  verify_public_watch_backoff_close(cluster, *tracer, watch_spec{ { "idx_a" }, false, "named" });
  assert_eq(env.http.requests_served(), 1, "no second poll after public cluster close");
}

void
watch_in_backoff_drains_core_io_context_on_close([[maybe_unused]] context& ctx)
{
  fake_query_cluster env{ building_indexes_response() };
  auto tracer = std::make_shared<watch_spy_tracer>();
  drainable_core_cluster session;
  session.open(make_core_origin(env, tracer), "backoff drain");

  verify_core_watch_backoff_close(
    session, *tracer, watch_spec{ {}, true, "watch_primary backoff" });
  assert_eq(env.http.requests_served(), 1, "no second poll after core close");
}

void
watch_after_close_completes_with_cluster_closed([[maybe_unused]] context& ctx)
{
  fake_query_cluster env{ building_indexes_response() };
  auto cluster = connect_public_cluster(env);
  cluster.close().get();

  assert_post_close_watches_fail_closed(cluster);
  assert_eq(env.http.requests_served(), 0, "no HTTP requests issued after close");
}

void
watch_propagates_non_timeout_errors_instead_of_index_not_found([[maybe_unused]] context& ctx)
{
  fake_query_cluster env{ auth_error_response() };
  auto cluster = connect_public_cluster(env);

  auto named_err =
    cluster.query_indexes()
      .watch_indexes("default",
                     { "idx_a" },
                     couchbase::watch_query_indexes_options{}.timeout(scaled_budget(10s)))
      .get();
  auto primary_err = cluster.query_indexes()
                       .watch_indexes("default",
                                      {},
                                      couchbase::watch_query_indexes_options{}
                                        .watch_primary(true)
                                        .timeout(scaled_budget(10s))
                                        .polling_interval(scaled_budget(5s)))
                       .get();
  cluster.close().get();

  assert_true(named_err.ec() == couchbase::errc::common::authentication_failure,
              "named watch surfaces authentication_failure: " + named_err.ec().message());
  assert_true(primary_err.ec() == couchbase::errc::common::authentication_failure,
              "watch_primary surfaces authentication_failure: " + primary_err.ec().message());
  assert_eq(env.http.requests_served(), 2, "each watch fails fast on the first response");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(named_watch_in_flight_at_close_is_cluster_closed), {}, timeout::slow },
      { CASE(primary_only_watch_in_flight_at_close_is_cluster_closed), {}, timeout::slow },
      { CASE(watch_in_backoff_completes_on_public_cluster_close), {}, timeout::slow },
      { CASE(watch_in_backoff_drains_core_io_context_on_close), {}, timeout::slow },
      { CASE(watch_after_close_completes_with_cluster_closed), {}, timeout::slow },
      { CASE(watch_propagates_non_timeout_errors_instead_of_index_not_found), {}, timeout::slow },
    },
  };
}
} // namespace couchbase::test
