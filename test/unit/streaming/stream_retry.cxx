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

#include "core/analytics_stream_component.hxx"
#include "core/app_telemetry_meter.hxx"
#include "core/cluster.hxx"
#include "core/cluster_label_listener.hxx"
#include "core/cluster_options.hxx"
#include "core/conversational_query/component.hxx"
#include "core/conversational_query/stream.hxx"
#include "core/conversational_query/types.hxx"
#include "core/core_sdk_shim.hxx"
#include "core/diagnostics.hxx"
#include "core/free_form_http_request.hxx"
#include "core/http_component.hxx"
#include "core/io/http_session_manager.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/operations/document_analytics.hxx"
#include "core/operations/document_query.hxx"
#include "core/query_stream_component.hxx"
#include "core/service_type.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/json.hxx"

#include <couchbase/best_effort_retry_strategy.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/fail_fast_retry_strategy.hxx>
#include <couchbase/retry_action.hxx>
#include <couchbase/retry_reason.hxx>
#include <couchbase/retry_request.hxx>
#include <couchbase/retry_strategy.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/read_until.hpp>
#include <asio/streambuf.hpp>
#include <asio/write.hpp>

#include <spdlog/fmt/fmt.h>

#include <atomic>
#include <cctype>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <istream>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;
namespace cq = couchbase::core::conversational_query;

auto
patience() -> std::chrono::milliseconds
{
  static const auto scaled = scaled_budget(4s);
  return scaled;
}

struct recorded_retry_call {
  std::string identifier{};
  bool idempotent{ false };
  std::size_t attempts{ 0 };
  couchbase::retry_reason reason{ couchbase::retry_reason::do_not_retry };
};

class recording_retry_strategy : public couchbase::retry_strategy
{
public:
  explicit recording_retry_strategy(
    std::function<couchbase::retry_action(const couchbase::retry_request&, couchbase::retry_reason)>
      action_fn)
    : action_fn_(std::move(action_fn))
  {
  }

  auto retry_after(const couchbase::retry_request& request, couchbase::retry_reason reason)
    -> couchbase::retry_action override
  {
    {
      const std::scoped_lock lock(mutex_);
      calls_.push_back({
        request.identifier(),
        request.idempotent(),
        request.retry_attempts(),
        reason,
      });
    }
    return action_fn_(request, reason);
  }

  [[nodiscard]] auto to_string() const -> std::string override
  {
    return "recording_retry_strategy";
  }

  [[nodiscard]] auto calls() const -> std::vector<recorded_retry_call>
  {
    const std::scoped_lock lock(mutex_);
    return calls_;
  }

private:
  std::function<couchbase::retry_action(const couchbase::retry_request&, couchbase::retry_reason)>
    action_fn_;
  mutable std::mutex mutex_{};
  std::vector<recorded_retry_call> calls_{};
};

struct scripted_reply {
  int status{ 200 };
  std::string reason{ "OK" };
  std::string body{};
  bool drop_after_request{ false };
  bool keep_alive{ true };
  bool stall_after_headers{ false };
};

class scripted_http_server
{
public:
  explicit scripted_http_server(std::vector<scripted_reply> replies)
    : replies_(std::move(replies))
    , acceptor_(io_, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 })
    , sock_(io_)
    , port_(acceptor_.local_endpoint().port())
  {
    start_io();
  }

  explicit scripted_http_server(std::function<scripted_reply(std::size_t, const std::string&)> fn)
    : reply_fn_(std::move(fn))
    , acceptor_(io_, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 })
    , sock_(io_)
    , port_(acceptor_.local_endpoint().port())
  {
    start_io();
  }

  ~scripted_http_server()
  {
    stop();
  }

  void stop()
  {
    if (stopping_.exchange(true)) {
      return;
    }
    asio::post(io_, [this]() {
      std::error_code ec;
      acceptor_.close(ec);
      sock_.close(ec);
    });
    if (thread_.joinable()) {
      thread_.join();
    }
    std::error_code ec;
    acceptor_.close(ec);
    sock_.close(ec);
  }

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  [[nodiscard]] auto received_bodies() const -> std::vector<std::string>
  {
    const std::scoped_lock lock(bodies_mutex_);
    return received_bodies_;
  }

private:
  void start_io()
  {
    asio::post(io_, [this]() {
      next_step();
    });
    thread_ = std::thread([this]() {
      io_.run();
    });
  }

  [[nodiscard]] auto has_more_replies() const -> bool
  {
    return reply_fn_ || reply_index_ < replies_.size();
  }

  void next_step()
  {
    if (stopping_.load() || !has_more_replies()) {
      return;
    }
    if (!connected_) {
      start_accept();
    } else {
      start_read_headers();
    }
  }

  void start_accept()
  {
    std::error_code ec;
    sock_.close(ec);
    buf_.consume(buf_.size());
    acceptor_.async_accept(sock_, [this](std::error_code accept_ec) {
      if (accept_ec || stopping_.load()) {
        return;
      }
      connected_ = true;
      start_read_headers();
    });
  }

  void start_read_headers()
  {
    asio::async_read_until(
      sock_, buf_, "\r\n\r\n", [this](std::error_code read_ec, std::size_t /*bytes*/) {
        if (stopping_.load()) {
          return;
        }
        if (read_ec) {
          connected_ = false;
          next_step();
          return;
        }

        std::istream is(&buf_);
        std::string line;
        std::size_t content_length = 0;
        while (std::getline(is, line) && line != "\r") {
          std::string lower = line;
          for (auto& ch : lower) {
            ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
          }
          constexpr std::string_view prefix = "content-length:";
          if (lower.rfind(prefix, 0) == 0) {
            content_length = std::stoull(lower.substr(prefix.size()));
          }
        }

        if (buf_.size() < content_length) {
          const auto remaining = content_length - buf_.size();
          asio::async_read(sock_,
                           buf_,
                           asio::transfer_exactly(remaining),
                           [this, content_length](std::error_code body_ec, std::size_t /*bytes*/) {
                             if (stopping_.load()) {
                               return;
                             }
                             if (body_ec) {
                               connected_ = false;
                               next_step();
                               return;
                             }
                             handle_request_body(content_length);
                           });
          return;
        }

        handle_request_body(content_length);
      });
  }

  void handle_request_body(std::size_t content_length)
  {
    std::string body(asio::buffers_begin(buf_.data()),
                     asio::buffers_begin(buf_.data()) +
                       static_cast<std::ptrdiff_t>(content_length));
    buf_.consume(content_length);
    {
      const std::scoped_lock lock(bodies_mutex_);
      received_bodies_.push_back(body);
    }

    const auto idx = reply_index_++;
    const scripted_reply rep = reply_fn_ ? reply_fn_(idx, body) : replies_[idx];
    if (rep.drop_after_request) {
      std::error_code ec;
      sock_.close(ec);
      connected_ = false;
      next_step();
      return;
    }

    if (rep.stall_after_headers) {
      auto raw = std::make_shared<std::string>(fmt::format("HTTP/1.1 {} {}\r\n"
                                                           "Content-Type: application/json\r\n"
                                                           "Connection: close\r\n"
                                                           "Content-Length: 1024\r\n\r\n{{",
                                                           rep.status,
                                                           rep.reason));
      asio::async_write(sock_, asio::buffer(*raw), [raw](std::error_code, std::size_t) {
      });
      return;
    }

    auto raw = std::make_shared<std::string>(fmt::format("HTTP/1.1 {} {}\r\n"
                                                         "Content-Type: application/json\r\n"
                                                         "Connection: {}\r\n"
                                                         "Content-Length: {}\r\n\r\n{}",
                                                         rep.status,
                                                         rep.reason,
                                                         rep.keep_alive ? "keep-alive" : "close",
                                                         rep.body.size(),
                                                         rep.body));
    const bool close_after = !rep.keep_alive;
    asio::async_write(
      sock_, asio::buffer(*raw), [this, raw, close_after](std::error_code write_ec, std::size_t) {
        if (stopping_.load()) {
          return;
        }
        if (write_ec || close_after) {
          std::error_code ec;
          sock_.close(ec);
          connected_ = false;
        }
        next_step();
      });
  }

  std::vector<scripted_reply> replies_{};
  std::function<scripted_reply(std::size_t, const std::string&)> reply_fn_{};
  std::size_t reply_index_{ 0 };
  bool connected_{ false };
  asio::io_context io_;
  asio::ip::tcp::acceptor acceptor_;
  asio::ip::tcp::socket sock_;
  asio::streambuf buf_{};
  std::uint16_t port_;
  std::atomic<bool> stopping_{ false };
  mutable std::mutex bodies_mutex_;
  std::vector<std::string> received_bodies_;
  std::thread thread_;
};

struct stream_fixture {
  asio::io_context io{};
  asio::executor_work_guard<asio::io_context::executor_type> work{ asio::make_work_guard(io) };
  std::vector<std::thread> io_threads{};
  couchbase::core::cluster cluster{ io };
  std::shared_ptr<couchbase::core::io::http_session_manager> manager;
  couchbase::core::cluster_options options{};
  bool closed_{ false };

  stream_fixture(std::vector<std::pair<std::string, std::uint16_t>> nodes,
                 std::shared_ptr<couchbase::retry_strategy> default_strategy =
                   couchbase::make_best_effort_retry_strategy(),
                 std::size_t thread_count = 1)
  {
    options.enable_tls = false;
    options.network = "default";
    options.idle_http_connection_timeout = 30s;
    options.default_retry_strategy_ = std::move(default_strategy);

    manager = cluster.http_session_manager().second;
    auto labels = std::make_shared<couchbase::core::cluster_label_listener>();
    manager->set_tracer(couchbase::core::tracing::tracer_wrapper::create(
      std::make_shared<couchbase::core::tracing::noop_tracer>(), labels));
    manager->set_meter(couchbase::core::metrics::meter_wrapper::create(
      std::make_shared<couchbase::core::metrics::noop_meter>(), labels));
    manager->set_app_telemetry_meter(std::make_shared<couchbase::core::app_telemetry_meter>());

    couchbase::core::topology::configuration config{};
    config.rev = 1;
    config.capabilities.cluster.insert(
      couchbase::core::cluster_capability::n1ql_conversational_query);
    for (const auto& [uuid, port] : nodes) {
      couchbase::core::topology::configuration::node node{};
      node.hostname = "127.0.0.1";
      node.node_uuid = uuid;
      node.services_plain.query = port;
      node.services_plain.analytics = port;
      config.nodes.push_back(std::move(node));
    }
    manager->set_configuration(config, options);

    for (std::size_t i = 0; i < thread_count; ++i) {
      io_threads.emplace_back([this]() {
        io.run();
      });
    }
  }

  void close_manager()
  {
    if (closed_) {
      return;
    }
    closed_ = true;
    std::promise<void> closed;
    auto fut = closed.get_future();
    manager->close([&closed]() {
      closed.set_value();
    });
    assert_true(fut.wait_for(patience()) == std::future_status::ready,
                "manager close completes promptly");
  }

  ~stream_fixture()
  {
    if (!closed_) {
      std::promise<void> closed;
      auto fut = closed.get_future();
      manager->close([&closed]() {
        closed.set_value();
      });
      fut.wait_for(patience());
    }
    std::promise<void> cluster_closed;
    auto cfut = cluster_closed.get_future();
    cluster.close([&cluster_closed]() {
      cluster_closed.set_value();
    });
    cfut.wait_for(patience());
    work.reset();
    for (auto& t : io_threads) {
      if (t.joinable()) {
        t.join();
      }
    }
  }

  auto make_http() -> couchbase::core::http_component
  {
    return { io, couchbase::core::core_sdk_shim{ cluster }, options.default_retry_strategy_ };
  }
};

template<typename Stream>
auto
drain_rows(Stream& stream) -> std::pair<std::vector<std::string>, std::error_code>
{
  std::vector<std::string> rows{};
  for (;;) {
    std::promise<std::pair<std::optional<std::string>, std::error_code>> step;
    auto fut = step.get_future();
    stream.next_row([&step](std::optional<std::string> row, std::error_code ec) {
      step.set_value({ std::move(row), ec });
    });
    assert_true(fut.wait_for(patience()) == std::future_status::ready, "stream pull completes");
    auto [row, ec] = fut.get();
    if (!row.has_value()) {
      return { std::move(rows), ec };
    }
    rows.push_back(std::move(*row));
  }
}

void
query_stream_preamble_retry_and_per_op_precedence([[maybe_unused]] context& ctx)
{
  const std::string retryable_503 =
    R"({"requestID":"r1","clientContextID":"q-stream-1","status":"errors","errors":[{"code":1080,"msg":"timeout","retry":true}]})";
  const std::string ok_stream =
    R"({"requestID":"r2","clientContextID":"q-stream-1","signature":{"n":"number"},"results":[{"n":1},{"n":2}],"status":"success"})";

  // 1. Custom per-op strategy overrides cluster fail_fast default and shrinks timeout.
  {
    scripted_http_server server({
      { 503, "Service Unavailable", retryable_503 },
      { 200, "OK", ok_stream },
    });
    stream_fixture fix{ { { "node-1", server.port() } },
                        couchbase::make_fail_fast_retry_strategy() };

    auto custom = std::make_shared<recording_retry_strategy>(
      [](const couchbase::retry_request&, couchbase::retry_reason) {
        return couchbase::retry_action{ 60ms };
      });

    couchbase::core::query_stream_component comp{ fix.io, fix.make_http(), scaled_budget(2s) };
    couchbase::core::operations::query_request req{};
    req.statement = "SELECT 1";
    req.readonly = true;
    req.client_context_id = "q-stream-1";
    req.retry_strategy = custom;
    req.timeout = scaled_budget(2s);

    std::promise<std::pair<couchbase::core::query_stream, couchbase::core::error_context::query>>
      done;
    auto fut = done.get_future();
    comp.execute(std::move(req), [&done](auto stream, auto err_ctx) mutable {
      done.set_value({ std::move(stream), std::move(err_ctx) });
    });

    assert_true(fut.wait_for(patience()) == std::future_status::ready, "query stream completes");
    auto [stream, err_ctx] = fut.get();
    assert_success(err_ctx.ec, "query stream retries preamble error and succeeds");
    assert_eq(err_ctx.retry_attempts, std::size_t{ 1 }, "one retry recorded in stream context");
    assert_true(
      err_ctx.retry_reasons.count(couchbase::retry_reason::service_response_code_indicated) == 1,
      "stream context records service_response_code_indicated");

    auto [rows, term_ec] = drain_rows(stream);
    assert_success(term_ec, "stream drains cleanly");
    assert_eq(rows.size(), std::size_t{ 2 }, "stream delivered both rows");

    const auto calls = custom->calls();
    assert_eq(calls.size(), std::size_t{ 1 }, "custom strategy invoked once");
    assert_true(calls[0].idempotent, "readonly=true propagates idempotent()=true");
    assert_eq(calls[0].identifier, std::string{ "q-stream-1" }, "identifier matches context id");

    const auto bodies = server.received_bodies();
    assert_eq(bodies.size(), std::size_t{ 2 }, "server received two requests");
    const auto parse_timeout_ms = [](const std::string& body) -> long long {
      const auto json = couchbase::core::utils::json::parse(body);
      const auto& t = json.at("timeout").get_string();
      return std::stoll(t.substr(0, t.size() - 2));
    };
    assert_true(parse_timeout_ms(bodies[1]) < parse_timeout_ms(bodies[0]),
                "streaming query timeout shrinks on retry attempt");
    server.stop();
  }

  // 2. Per-op fail_fast overrides best_effort; empty HTTP 503 retries under best_effort.
  {
    scripted_http_server server({
      { 503, "Service Unavailable", retryable_503 },
      { 503, "Service Unavailable", "" },
      { 200, "OK", ok_stream },
    });
    stream_fixture fix{ { { "node-1", server.port() } },
                        couchbase::make_best_effort_retry_strategy() };
    couchbase::core::query_stream_component comp{ fix.io, fix.make_http(), 2s };

    {
      couchbase::core::operations::query_request ff{};
      ff.statement = "SELECT 1";
      ff.retry_strategy = couchbase::make_fail_fast_retry_strategy();
      ff.timeout = 2s;
      std::promise<couchbase::core::error_context::query> done;
      auto fut = done.get_future();
      comp.execute(std::move(ff), [&done](auto, auto err_ctx) {
        done.set_value(std::move(err_ctx));
      });
      assert_true(fut.wait_for(patience()) == std::future_status::ready, "fail_fast completes");
      const auto err_ctx = fut.get();
      assert_true(static_cast<bool>(err_ctx.ec), "fail_fast declines preamble retry");
      assert_eq(err_ctx.retry_attempts, std::size_t{ 0 }, "fail_fast records 0 retries");
    }

    {
      couchbase::core::operations::query_request empty503{};
      empty503.statement = "SELECT 2";
      empty503.timeout = 2s;
      std::promise<std::pair<couchbase::core::query_stream, couchbase::core::error_context::query>>
        done;
      auto fut = done.get_future();
      comp.execute(std::move(empty503), [&done](auto stream, auto err_ctx) mutable {
        done.set_value({ std::move(stream), std::move(err_ctx) });
      });
      assert_true(fut.wait_for(patience()) == std::future_status::ready, "empty 503 completes");
      auto [stream, err_ctx] = fut.get();
      assert_success(err_ctx.ec, "empty HTTP 503 retries and succeeds");
      assert_eq(err_ctx.retry_attempts, std::size_t{ 1 }, "empty 503 records 1 retry");
      assert_true(err_ctx.retry_reasons.count(couchbase::retry_reason::service_not_available) == 1,
                  "empty 503 uses service_not_available");
      auto [rows, term_ec] = drain_rows(stream);
      assert_success(term_ec, "stream drains cleanly");
      assert_eq(rows.size(), std::size_t{ 2 }, "stream delivered both rows");
    }
    server.stop();
  }
}

void
query_stream_l1_plus_l2_share_single_retry_counter([[maybe_unused]] context& ctx)
{
  const std::string retryable_503 =
    R"({"requestID":"r1","clientContextID":"shared-1","status":"errors","errors":[{"code":5000,"msg":"transient","retry":true}]})";
  const std::string ok_stream =
    R"({"requestID":"r2","clientContextID":"shared-1","signature":{"n":"number"},"results":[{"n":7}],"status":"success"})";

  scripted_http_server server({
    // Attempt 1 (L1): socket dropped pre-header after write -> socket_closed_while_in_flight.
    { 200, "OK", "", /* drop_after_request */ true },
    // Attempt 2 (L2): preamble error -> service_response_code_indicated.
    { 503, "Service Unavailable", retryable_503 },
    // Attempt 3: clean stream.
    { 200, "OK", ok_stream },
  });

  stream_fixture fix{ { { "node-1", server.port() } },
                      couchbase::make_best_effort_retry_strategy() };
  auto custom = std::make_shared<recording_retry_strategy>(
    [](const couchbase::retry_request&, couchbase::retry_reason) {
      return couchbase::retry_action{ 1ms };
    });

  couchbase::core::query_stream_component comp{ fix.io, fix.make_http(), 2s };
  couchbase::core::operations::query_request req{};
  req.statement = "SELECT 7";
  req.readonly = true;
  req.client_context_id = "shared-1";
  req.retry_strategy = custom;
  req.timeout = 2s;

  std::promise<std::pair<couchbase::core::query_stream, couchbase::core::error_context::query>>
    done;
  auto fut = done.get_future();
  comp.execute(std::move(req), [&done](auto stream, auto err_ctx) mutable {
    done.set_value({ std::move(stream), std::move(err_ctx) });
  });

  assert_true(fut.wait_for(patience()) == std::future_status::ready, "L1+L2 stream completes");
  auto [stream, err_ctx] = fut.get();
  assert_success(err_ctx.ec, "L1 transport + L2 preamble retries succeed");
  assert_eq(err_ctx.retry_attempts, std::size_t{ 2 }, "single shared counter equals 2");
  assert_true(err_ctx.retry_reasons.count(couchbase::retry_reason::socket_closed_while_in_flight) ==
                1,
              "L1 reason preserved");
  assert_true(
    err_ctx.retry_reasons.count(couchbase::retry_reason::service_response_code_indicated) == 1,
    "L2 reason preserved");

  const auto calls = custom->calls();
  assert_eq(calls.size(), std::size_t{ 2 }, "strategy called once by L1 and once by L2");
  assert_eq(calls[0].attempts, std::size_t{ 0 }, "L1 observes attempt 0");
  assert_eq(calls[0].reason,
            couchbase::retry_reason::socket_closed_while_in_flight,
            "L1 passes socket_closed_while_in_flight");
  assert_eq(calls[1].attempts, std::size_t{ 1 }, "L2 observes shared attempt count 1");
  assert_eq(calls[1].reason,
            couchbase::retry_reason::service_response_code_indicated,
            "L2 passes service_response_code_indicated");

  auto [rows, term_ec] = drain_rows(stream);
  assert_success(term_ec, "stream drains cleanly");
  assert_eq(rows.size(), std::size_t{ 1 }, "stream delivered row");
  server.stop();
}

void
query_stream_mid_stream_error_never_retries([[maybe_unused]] context& ctx)
{
  const std::string mid_stream_fail =
    R"({"requestID":"r1","clientContextID":"mid-1","signature":{"n":"number"},"results":[{"n":1}],"status":"errors","errors":[{"code":5000,"msg":"transient","retry":true}]})";
  scripted_http_server server({
    { 200, "OK", mid_stream_fail },
  });

  stream_fixture fix{ { { "node-1", server.port() } },
                      couchbase::make_best_effort_retry_strategy() };
  auto custom = std::make_shared<recording_retry_strategy>(
    [](const couchbase::retry_request&, couchbase::retry_reason) {
      return couchbase::retry_action{ 1ms };
    });

  couchbase::core::query_stream_component comp{ fix.io, fix.make_http(), 2s };
  couchbase::core::operations::query_request req{};
  req.statement = "SELECT 1";
  req.readonly = true;
  req.client_context_id = "mid-1";
  req.retry_strategy = custom;
  req.timeout = 2s;

  std::promise<std::pair<couchbase::core::query_stream, couchbase::core::error_context::query>>
    done;
  auto fut = done.get_future();
  comp.execute(std::move(req), [&done](auto stream, auto err_ctx) mutable {
    done.set_value({ std::move(stream), std::move(err_ctx) });
  });

  assert_true(fut.wait_for(patience()) == std::future_status::ready, "stream opens");
  auto [stream, err_ctx] = fut.get();
  assert_success(err_ctx.ec, "clean preamble delivers stream");
  auto [rows, term_ec] = drain_rows(stream);
  assert_eq(rows.size(), std::size_t{ 1 }, "first row delivered before trailer error");
  assert_true(static_cast<bool>(term_ec), "trailer error surfaced at terminal");
  assert_true(custom->calls().empty(), "mid-stream error never consults retry_strategy");
  assert_eq(server.received_bodies().size(), std::size_t{ 1 }, "only one HTTP request dispatched");
  server.stop();
}

void
analytics_stream_preamble_retry_empty_503_and_mid_stream_no_retry([[maybe_unused]] context& ctx)
{
  const std::string transient_23000 =
    R"({"requestID":"r1","clientContextID":"an-1","status":"fatal","errors":[{"code":23000,"msg":"temp"}]})";
  const std::string ok_analytics =
    R"({"requestID":"r2","clientContextID":"an-1","signature":"*","results":[{"x":1}],"status":"success"})";
  const std::string mid_stream_23000 =
    R"({"requestID":"r3","clientContextID":"an-mid","signature":"*","results":[{"x":1}],"status":"fatal","errors":[{"code":23000,"msg":"late temp"}]})";

  scripted_http_server server({
    { 500, "Internal Server Error", transient_23000 },
    { 503, "Service Unavailable", "" },
    { 200, "OK", ok_analytics },
    { 500, "Internal Server Error", transient_23000 },
    { 200, "OK", mid_stream_23000 },
  });

  stream_fixture fix{ { { "node-1", server.port() } },
                      couchbase::make_best_effort_retry_strategy() };
  couchbase::core::analytics_stream_component comp{ fix.io, fix.make_http(), 2s };

  // 1. Retries 23000 then empty 503 and succeeds.
  {
    auto custom = std::make_shared<recording_retry_strategy>(
      [](const couchbase::retry_request&, couchbase::retry_reason) {
        return couchbase::retry_action{ 1ms };
      });
    couchbase::core::operations::analytics_request req{};
    req.statement = "SELECT 1";
    req.readonly = true;
    req.client_context_id = "an-1";
    req.retry_strategy = custom;
    req.timeout = 2s;

    std::promise<
      std::pair<couchbase::core::analytics_stream, couchbase::core::error_context::analytics>>
      done;
    auto fut = done.get_future();
    comp.execute(std::move(req), [&done](auto stream, auto err_ctx) mutable {
      done.set_value({ std::move(stream), std::move(err_ctx) });
    });
    assert_true(fut.wait_for(patience()) == std::future_status::ready,
                "analytics stream completes");
    auto [stream, err_ctx] = fut.get();
    assert_success(err_ctx.ec, "analytics stream retries 23000 + empty 503 and succeeds");
    assert_eq(err_ctx.retry_attempts, std::size_t{ 2 }, "two retries recorded");
    assert_true(err_ctx.retry_reasons.count(couchbase::retry_reason::analytics_temporary_failure) ==
                  1,
                "analytics_temporary_failure recorded");
    assert_true(err_ctx.retry_reasons.count(couchbase::retry_reason::service_not_available) == 1,
                "service_not_available recorded");
    auto [rows, term_ec] = drain_rows(stream);
    assert_success(term_ec, "analytics stream drains cleanly");
    assert_eq(rows.size(), std::size_t{ 1 }, "analytics row delivered");
  }

  // 2. Per-op fail_fast declines 23000 immediately.
  {
    couchbase::core::operations::analytics_request req{};
    req.statement = "SELECT 2";
    req.retry_strategy = couchbase::make_fail_fast_retry_strategy();
    req.timeout = 2s;
    std::promise<couchbase::core::error_context::analytics> done;
    auto fut = done.get_future();
    comp.execute(std::move(req), [&done](auto, auto err_ctx) {
      done.set_value(std::move(err_ctx));
    });
    assert_true(fut.wait_for(patience()) == std::future_status::ready,
                "fail_fast analytics completes");
    const auto err_ctx = fut.get();
    assert_eq(err_ctx.ec,
              couchbase::errc::common::temporary_failure,
              "fail_fast surfaces temporary_failure");
    assert_eq(err_ctx.retry_attempts, std::size_t{ 0 }, "fail_fast records 0 retries");
  }

  // 3. Mid-stream trailer 23000 never retries.
  {
    couchbase::core::operations::analytics_request req{};
    req.statement = "SELECT 3";
    req.client_context_id = "an-mid";
    req.timeout = 2s;
    std::promise<
      std::pair<couchbase::core::analytics_stream, couchbase::core::error_context::analytics>>
      done;
    auto fut = done.get_future();
    comp.execute(std::move(req), [&done](auto stream, auto err_ctx) mutable {
      done.set_value({ std::move(stream), std::move(err_ctx) });
    });
    assert_true(fut.wait_for(patience()) == std::future_status::ready, "mid-stream opens");
    auto [stream, err_ctx] = fut.get();
    assert_success(err_ctx.ec, "clean preamble delivers stream");
    auto [rows, term_ec] = drain_rows(stream);
    assert_eq(rows.size(), std::size_t{ 1 }, "row delivered before trailer error");
    assert_eq(term_ec,
              couchbase::errc::common::temporary_failure,
              "mid-stream trailer 23000 surfaces temporary_failure without retrying");
  }

  assert_eq(server.received_bodies().size(),
            std::size_t{ 5 },
            "exact request count with zero mid-stream retries");
  server.stop();
}

void
conversational_query_retries_one_shot_and_pinned_chat_with_exclusions([[maybe_unused]] context& ctx)
{
  const std::string retryable_1080 =
    R"({"requestID":"r1","clientContextID":"cq-1","status":"errors","errors":[{"code":1080,"msg":"timeout","retry":true}]})";
  const std::string nl_waiters_err =
    R"({"requestID":"r2","clientContextID":"cq-2","status":"errors","errors":[{"code":19220,"msg":"too many waiters","retry":true}]})";
  const std::string ok_cq =
    R"({"requestID":"r3","clientContextID":"cq-1","signature":{"name":"string"},"results":[{"name":"Paris"}],"status":"success","generated_statement":"SELECT 1","generated_statement_executed":true})";

  // Node A serves one-shot requests; Node B serves pinned chat ask.
  scripted_http_server server_a({
    { 503, "Service Unavailable", retryable_1080 },
    { 200, "OK", ok_cq },
    { 503, "Service Unavailable", nl_waiters_err },
  });
  scripted_http_server server_b({
    { 503,
      "Service Unavailable",
      R"({"requestID":"rb1","clientContextID":"ask-1","status":"errors","errors":[{"code":1080,"msg":"timeout","retry":true}]})" },
    { 200, "OK", ok_cq },
  });

  stream_fixture fix{ { { "uuid-a", server_a.port() }, { "uuid-b", server_b.port() } },
                      couchbase::make_best_effort_retry_strategy() };
  // Keep round-robin starting at uuid-a (single-node set_configuration then update_config).
  {
    couchbase::core::topology::configuration one_node{};
    one_node.rev = 2;
    one_node.capabilities.cluster.insert(
      couchbase::core::cluster_capability::n1ql_conversational_query);
    couchbase::core::topology::configuration::node na{};
    na.hostname = "127.0.0.1";
    na.node_uuid = "uuid-a";
    na.services_plain.query = server_a.port();
    one_node.nodes.push_back(na);
    fix.manager->set_configuration(one_node, fix.options);
    couchbase::core::topology::configuration two_nodes = one_node;
    two_nodes.rev = 3;
    couchbase::core::topology::configuration::node nb{};
    nb.hostname = "127.0.0.1";
    nb.node_uuid = "uuid-b";
    nb.services_plain.query = server_b.port();
    two_nodes.nodes.push_back(nb);
    fix.manager->update_config(two_nodes);
  }

  cq::component comp{ fix.io, fix.cluster, 2s };

  // 1. One-shot retries 1080 with retry:true and idempotent()=true.
  {
    auto custom = std::make_shared<recording_retry_strategy>(
      [](const couchbase::retry_request&, couchbase::retry_reason) {
        return couchbase::retry_action{ 1ms };
      });
    // Use a dedicated single-node fixture for one-shot so avoid_node doesn't route to server_b.
    stream_fixture one_fix{ { { "uuid-a", server_a.port() } },
                            couchbase::make_fail_fast_retry_strategy() };
    cq::component one_comp{ one_fix.io, one_fix.cluster, 2s };

    cq::one_shot_request req{};
    req.prompt = "hotels";
    req.keyspaces.push_back({ "travel-sample", "inventory", "hotel" });
    req.model.credential = cq::api_key_credential{ "k" };
    req.controls.client_context_id = "cq-1";
    req.controls.timeout = 2s;
    req.controls.retry_strategy = custom;

    std::promise<std::pair<cq::stream, couchbase::core::error_context::conversational_query>> done;
    auto fut = done.get_future();
    one_comp.execute(std::move(req), [&done](auto s, auto c) mutable {
      done.set_value({ std::move(s), std::move(c) });
    });
    assert_true(fut.wait_for(patience()) == std::future_status::ready, "one-shot completes");
    auto [s, c] = fut.get();
    assert_success(c.base.ec, "one-shot retries 1080 with retry:true and succeeds");
    assert_eq(c.base.retry_attempts, std::size_t{ 1 }, "one-shot recorded 1 retry");
    const auto calls = custom->calls();
    assert_eq(calls.size(), std::size_t{ 1 }, "custom strategy invoked once");
    assert_true(calls[0].idempotent, "one-shot is idempotent");
    s.cancel();

    // 2. One-shot 19220 (nl_too_many_waiters) with retry:true does NOT retry.
    cq::one_shot_request req2{};
    req2.prompt = "hotels";
    req2.keyspaces.push_back({ "travel-sample", "inventory", "hotel" });
    req2.model.credential = cq::api_key_credential{ "k" };
    req2.controls.client_context_id = "cq-2";
    req2.controls.timeout = 2s;
    req2.controls.retry_strategy = couchbase::make_best_effort_retry_strategy();

    std::promise<couchbase::core::error_context::conversational_query> done2;
    auto fut2 = done2.get_future();
    one_comp.execute(std::move(req2), [&done2](auto, auto c2) {
      done2.set_value(std::move(c2));
    });
    assert_true(fut2.wait_for(patience()) == std::future_status::ready, "19220 completes");
    const auto c2 = fut2.get();
    assert_eq(c2.base.ec,
              couchbase::errc::common::rate_limited,
              "19220 maps to rate_limited without retry");
    assert_eq(c2.base.retry_attempts, std::size_t{ 0 }, "19220 records 0 retries");
  }

  // 3. Chat ask pinned to uuid-b retries strictly on uuid-b (server_a receives 0 new requests).
  {
    const auto a_before = server_a.received_bodies().size();
    auto custom = std::make_shared<recording_retry_strategy>(
      [](const couchbase::retry_request&, couchbase::retry_reason) {
        return couchbase::retry_action{ 1ms };
      });
    cq::ask_request ask{};
    ask.handle.chat_id = "chat-123";
    ask.handle.owner = "uuid-b";
    ask.model.credential = cq::api_key_credential{ "k" };
    ask.prompt = "next";
    ask.controls.client_context_id = "ask-1";
    ask.controls.timeout = 2s;
    ask.controls.retry_strategy = custom;

    std::promise<std::pair<cq::stream, couchbase::core::error_context::conversational_query>> done;
    auto fut = done.get_future();
    comp.execute(std::move(ask), [&done](auto s, auto c) mutable {
      done.set_value({ std::move(s), std::move(c) });
    });
    assert_true(fut.wait_for(patience()) == std::future_status::ready, "pinned ask completes");
    auto [s, c] = fut.get();
    assert_success(c.base.ec, "pinned ask retries on uuid-b and succeeds");
    assert_eq(c.base.retry_attempts, std::size_t{ 1 }, "pinned ask recorded 1 retry");
    const auto calls = custom->calls();
    assert_eq(calls.size(), std::size_t{ 1 }, "ask invoked strategy once");
    assert_false(calls[0].idempotent, "chat ask is non-idempotent");
    assert_eq(
      server_a.received_bodies().size(), a_before, "pinned ask never failed over to uuid-a");
    assert_eq(server_b.received_bodies().size(),
              std::size_t{ 2 },
              "uuid-b served both attempts of pinned ask");
    s.cancel();
  }

  server_a.stop();
  server_b.stop();
}

void
streaming_close_during_long_backoff_and_concurrent_cancel_under_multithreaded_io(
  [[maybe_unused]] context& ctx)
{
  const std::string retryable_503 =
    R"({"requestID":"r1","clientContextID":"c-close","status":"errors","errors":[{"code":5000,"msg":"transient","retry":true}]})";

  // 1. close() cancels a 10s L2 streaming preamble backoff promptly on a 4-thread io_context.
  {
    scripted_http_server server({
      { 503, "Service Unavailable", retryable_503 },
    });
    stream_fixture fix{ { { "node-1", server.port() } },
                        couchbase::make_best_effort_retry_strategy(),
                        /* thread_count */ 4 };

    auto entered = std::make_shared<std::promise<void>>();
    auto entered_fut = entered->get_future();
    auto long_wait = std::make_shared<recording_retry_strategy>(
      [entered](const couchbase::retry_request& r, couchbase::retry_reason) {
        if (r.retry_attempts() == 0) {
          entered->set_value();
        }
        return couchbase::retry_action{ 10s };
      });

    couchbase::core::query_stream_component comp{ fix.io, fix.make_http(), 20s };
    couchbase::core::operations::query_request req{};
    req.statement = "SELECT 1";
    req.retry_strategy = long_wait;
    req.timeout = 20s;

    std::promise<couchbase::core::error_context::query> done;
    auto done_fut = done.get_future();
    comp.execute(std::move(req), [&done](auto, auto err_ctx) {
      done.set_value(std::move(err_ctx));
    });

    assert_true(entered_fut.wait_for(patience()) == std::future_status::ready,
                "streaming query entered 10s preamble backoff");
    std::this_thread::sleep_for(20ms);

    const auto start = std::chrono::steady_clock::now();
    fix.close_manager();
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - start);
    assert_true(elapsed < scaled_budget(2s),
                "close() completed promptly without waiting for 10s streaming backoff");
    assert_true(done_fut.wait_for(patience()) == std::future_status::ready,
                "streaming query completed on close");
    const auto err_ctx = done_fut.get();
    assert_eq(err_ctx.ec,
              couchbase::errc::common::request_canceled,
              "closed streaming backoff reports request_canceled");

    couchbase::core::diag::diagnostics_result diag{};
    fix.manager->export_diag_info(diag);
    assert_true(diag.services[couchbase::core::service_type::query].empty(),
                "zero leaked sessions after streaming close()");
    server.stop();
  }

  // 2. Concurrent op->cancel() vs response completion on pending_http_operation and
  // pending_buffered_http_operation (validates single-owner deadline_.cancel() under TSan).
  {
    scripted_http_server server([](std::size_t, const std::string&) {
      return scripted_reply{ 200, "OK", R"({"ok":true})" };
    });
    stream_fixture fix{ { { "node-1", server.port() } },
                        couchbase::make_best_effort_retry_strategy(),
                        /* thread_count */ 4 };
    auto http = fix.make_http();

    for (int i = 0; i < 20; ++i) {
      couchbase::core::http_request req{ couchbase::core::service_type::query, "POST" };
      req.path = "/query/service";
      req.body = R"({"statement":"SELECT 1"})";
      req.timeout = 2s;
      req.client_context_id = fmt::format("race-{}", i);
      req.is_read_only = true;
      req.headers["connection"] = "keep-alive";
      req.headers["content-type"] = "application/json";

      if (i % 2 == 0) {
        auto done = std::make_shared<std::promise<void>>();
        auto fut = done->get_future();
        auto op = http.do_http_request(
          req, [done](couchbase::core::http_response resp, std::error_code ec) {
            if (!ec) {
              resp.close();
            }
            done->set_value();
          });
        assert_true(op.has_value(), "streamed race request dispatched");
        op.value()->cancel();
        assert_true(fut.wait_for(patience()) == std::future_status::ready,
                    "streamed race request completed once");
      } else {
        auto done = std::make_shared<std::promise<void>>();
        auto fut = done->get_future();
        auto op = http.do_http_request_buffered(
          req, [done](couchbase::core::buffered_http_response, std::error_code) {
            done->set_value();
          });
        assert_true(op.has_value(), "buffered race request dispatched");
        op.value()->cancel();
        assert_true(fut.wait_for(patience()) == std::future_status::ready,
                    "buffered race request completed once");
      }
    }
    server.stop();
  }
}

void
pinned_chat_l2_retry_after_node_eviction_clears_stale_endpoints([[maybe_unused]] context& ctx)
{
  scripted_http_server server_a({
    { 503, "Service Unavailable", "" },
  });
  scripted_http_server server_b({
    { 200, "OK", R"({"requestID":"rb","status":"success","results":[]})" },
  });

  stream_fixture fix{ { { "uuid-a", server_a.port() }, { "uuid-b", server_b.port() } },
                      couchbase::make_best_effort_retry_strategy() };
  cq::component comp{ fix.io, fix.cluster, scaled_budget(2s) };

  auto evict_on_retry = std::make_shared<recording_retry_strategy>(
    [&fix, b_port = server_b.port()](const couchbase::retry_request&, couchbase::retry_reason) {
      couchbase::core::topology::configuration cfg{};
      cfg.rev = 10;
      cfg.capabilities.cluster.insert(
        couchbase::core::cluster_capability::n1ql_conversational_query);
      couchbase::core::topology::configuration::node nb{};
      nb.hostname = "127.0.0.1";
      nb.node_uuid = "uuid-b";
      nb.services_plain.query = b_port;
      cfg.nodes.push_back(nb);
      fix.manager->update_config(cfg);
      return couchbase::retry_action{ 5ms };
    });

  cq::ask_request ask{};
  ask.handle.chat_id = "chat-evict-1";
  ask.handle.owner = "uuid-a";
  ask.model.credential = cq::api_key_credential{ "k" };
  ask.prompt = "status";
  ask.controls.client_context_id = "ask-evict-1";
  ask.controls.timeout = scaled_budget(2s);
  ask.controls.retry_strategy = evict_on_retry;

  std::promise<couchbase::core::error_context::conversational_query> done;
  auto fut = done.get_future();
  comp.execute(std::move(ask), [&done](auto, auto c) {
    done.set_value(std::move(c));
  });
  assert_true(fut.wait_for(patience()) == std::future_status::ready,
              "pinned ask after node eviction completes");
  const auto err_ctx = fut.get();
  assert_eq(err_ctx.base.ec,
            couchbase::errc::query::conversational_chat_currently_unavailable,
            "evicted pinned node on L2 retry maps to conversational_chat_currently_unavailable");
  assert_eq(err_ctx.base.retry_attempts, std::size_t{ 1 }, "one L2 retry was scheduled");
  assert_false(err_ctx.base.last_dispatched_to.has_value(),
               "stale last_dispatched_to cleared before failed L2 checkout");
  assert_true(err_ctx.base.hostname.empty(), "stale hostname cleared before failed L2 checkout");
  assert_eq(err_ctx.base.port, std::uint16_t{ 0 }, "stale port cleared before failed L2 checkout");
  assert_eq(
    server_b.received_bodies().size(), std::size_t{ 0 }, "pinned ask never failed over to uuid-b");

  server_a.stop();
  server_b.stop();
}

void
streaming_preamble_stall_bounded_by_operation_deadline([[maybe_unused]] context& ctx)
{
  const std::string retryable_503 =
    R"({"requestID":"r1","clientContextID":"q-stall","status":"errors","errors":[{"code":5000,"msg":"transient","retry":true}]})";

  scripted_http_server server({
    { 503, "Service Unavailable", retryable_503 },
    { 200, "OK", "", /* drop_after_request */ false, /* keep_alive */ false, /* stall */ true },
  });
  stream_fixture fix{ { { "node-1", server.port() } },
                      couchbase::make_best_effort_retry_strategy() };

  const auto budget = scaled_budget(300ms);
  const auto backoff = scaled_budget(180ms);
  auto custom = std::make_shared<recording_retry_strategy>(
    [backoff](const couchbase::retry_request&, couchbase::retry_reason) {
      return couchbase::retry_action{ backoff };
    });

  couchbase::core::query_stream_component comp{ fix.io, fix.make_http(), budget };
  couchbase::core::operations::query_request req{};
  req.statement = "SELECT 1";
  req.readonly = true;
  req.client_context_id = "q-stall";
  req.retry_strategy = custom;
  req.timeout = budget;

  const auto started = std::chrono::steady_clock::now();
  std::promise<couchbase::core::error_context::query> done;
  auto fut = done.get_future();
  comp.execute(std::move(req), [&done](auto, auto err_ctx) {
    done.set_value(std::move(err_ctx));
  });

  assert_true(fut.wait_for(patience()) == std::future_status::ready,
              "stalled preamble completes on deadline");
  const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
    std::chrono::steady_clock::now() - started);
  const auto err_ctx = fut.get();
  assert_eq(err_ctx.ec,
            couchbase::errc::common::unambiguous_timeout,
            "stalled readonly preamble expires with unambiguous_timeout");
  assert_eq(err_ctx.retry_attempts, std::size_t{ 1 }, "one retry preceded stalled preamble");
  assert_true(elapsed < budget + (backoff / 2) + scaled_budget(80ms),
              "preamble read bounded by operation deadline rather than full original timeout");
  server.stop();
}

void
http_component_l1_eof_idempotency_and_stale_pool_generation([[maybe_unused]] context& ctx)
{
  scripted_http_server server({
    // 1. Streamed non-idempotent EOF -> must not retry.
    { 200, "OK", "", /* drop_after_request */ true },
    // 2. Streamed idempotent EOF -> retries once and succeeds.
    { 200, "OK", "", /* drop_after_request */ true },
    { 200, "OK", R"({"ok":"stream"})" },
    // 3. Buffered non-idempotent EOF -> must not retry.
    { 200, "OK", "", /* drop_after_request */ true },
    // 4. Buffered idempotent EOF -> retries once and succeeds.
    { 200, "OK", "", /* drop_after_request */ true },
    { 200, "OK", R"({"ok":"buffered"})" },
  });
  stream_fixture fix{ { { "node-1", server.port() } },
                      couchbase::make_best_effort_retry_strategy() };
  auto http = fix.make_http();

  auto make_req = [](const std::string& id, bool readonly) {
    couchbase::core::http_request req{ couchbase::core::service_type::query, "POST" };
    req.path = "/query/service";
    req.body = R"({"statement":"SELECT 1"})";
    req.timeout = scaled_budget(2s);
    req.client_context_id = id;
    req.is_read_only = readonly;
    req.headers["connection"] = "keep-alive";
    req.headers["content-type"] = "application/json";
    return req;
  };

  // 1. Streamed non-idempotent EOF.
  {
    std::promise<std::error_code> done;
    auto fut = done.get_future();
    auto op = http.do_http_request(
      make_req("s-mut", false), [&done](couchbase::core::http_response resp, std::error_code ec) {
        if (!ec) {
          resp.close();
        }
        done.set_value(ec);
      });
    assert_true(op.has_value(), "streamed mutating dispatched");
    assert_true(fut.wait_for(patience()) == std::future_status::ready, "streamed mutating done");
    assert_true(static_cast<bool>(fut.get()), "streamed mutating EOF does not retry");
  }

  // 2. Streamed idempotent EOF.
  {
    std::promise<std::error_code> done;
    auto fut = done.get_future();
    auto op = http.do_http_request(
      make_req("s-ro", true), [&done](couchbase::core::http_response resp, std::error_code ec) {
        if (!ec) {
          resp.close();
        }
        done.set_value(ec);
      });
    assert_true(op.has_value(), "streamed readonly dispatched");
    assert_true(fut.wait_for(patience()) == std::future_status::ready, "streamed readonly done");
    assert_success(fut.get(), "streamed readonly EOF retries and succeeds");
  }

  // 3. Buffered non-idempotent EOF.
  {
    std::promise<std::error_code> done;
    auto fut = done.get_future();
    auto op = http.do_http_request_buffered(
      make_req("b-mut", false),
      [&done](couchbase::core::buffered_http_response, std::error_code ec) {
        done.set_value(ec);
      });
    assert_true(op.has_value(), "buffered mutating dispatched");
    assert_true(fut.wait_for(patience()) == std::future_status::ready, "buffered mutating done");
    assert_true(static_cast<bool>(fut.get()), "buffered mutating EOF does not retry");
  }

  // 4. Buffered idempotent EOF.
  {
    std::promise<std::error_code> done;
    auto fut = done.get_future();
    auto op = http.do_http_request_buffered(
      make_req("b-ro", true), [&done](couchbase::core::buffered_http_response, std::error_code ec) {
        done.set_value(ec);
      });
    assert_true(op.has_value(), "buffered readonly dispatched");
    assert_true(fut.wait_for(patience()) == std::future_status::ready, "buffered readonly done");
    assert_success(fut.get(), "buffered readonly EOF retries and succeeds");
  }

  // 5. Stale pool_generation fails immediately with request_canceled.
  {
    auto stale = make_req("stale-gen", true);
    stale.internal.pool_generation = fix.manager->current_generation() + 1;
    std::promise<std::error_code> done;
    auto fut = done.get_future();
    auto op =
      http.do_http_request(stale, [&done](couchbase::core::http_response, std::error_code ec) {
        done.set_value(ec);
      });
    assert_true(op.has_value(), "stale generation request accepted");
    assert_true(fut.wait_for(patience()) == std::future_status::ready, "stale generation done");
    assert_eq(fut.get(),
              couchbase::errc::common::request_canceled,
              "stale pool_generation returns request_canceled without dispatching");
  }

  assert_eq(server.received_bodies().size(),
            std::size_t{ 6 },
            "exact server request count across EOF idempotency and stale generation checks");
  server.stop();

  // 6. Layer 2 preamble retry pins initial pool generation 0 across close() during encode_body.
  {
    const std::string retryable_503 =
      R"({"requestID":"r1","clientContextID":"gen0-close","status":"errors","errors":[{"code":5000,"msg":"transient","retry":true}]})";
    scripted_http_server gen0_server({
      { 503, "Service Unavailable", retryable_503 },
      { 200, "OK", R"({"requestID":"r2","status":"success","results":[]})" },
    });
    stream_fixture gen0_fix{ { { "node-1", gen0_server.port() } },
                             couchbase::make_best_effort_retry_strategy(),
                             /* thread_count */ 2 };
    assert_eq(gen0_fix.manager->current_generation(),
              std::uint64_t{ 0 },
              "freshly opened session manager starts at generation 0");

    auto entered_encode = std::make_shared<std::promise<void>>();
    auto entered_fut = entered_encode->get_future();
    auto release_encode = std::make_shared<std::promise<void>>();
    auto release_fut = release_encode->get_future().share();

    couchbase::core::query_stream_component comp{ gen0_fix.io,
                                                  gen0_fix.make_http(),
                                                  scaled_budget(5s) };
    couchbase::core::http_request req{ couchbase::core::service_type::query, "POST" };
    req.path = "/query/service";
    req.body = R"({"statement":"SELECT 1"})";
    req.timeout = scaled_budget(5s);
    req.client_context_id = "gen0-close";
    req.is_read_only = true;
    req.retry_strategy = std::make_shared<recording_retry_strategy>(
      [](const couchbase::retry_request&, couchbase::retry_reason) {
        return couchbase::retry_action{ 1ms };
      });
    req.headers["connection"] = "keep-alive";
    req.headers["content-type"] = "application/json";

    couchbase::core::query_stream_retry_policy policy{};
    policy.encode_body = [entered_encode, release_fut](
                           std::chrono::milliseconds) -> std::pair<std::error_code, std::string> {
      entered_encode->set_value();
      release_fut.wait();
      return { {}, R"({"statement":"SELECT 1"})" };
    };

    std::promise<couchbase::core::error_context::query> done;
    auto done_fut = done.get_future();
    comp.execute(
      std::move(req),
      "{}",
      [&done](auto, auto err_ctx) {
        done.set_value(std::move(err_ctx));
      },
      std::move(policy));

    assert_true(entered_fut.wait_for(patience()) == std::future_status::ready,
                "L2 retry entered encode_body before close()");
    std::promise<void> close_done;
    auto close_done_fut = close_done.get_future();
    gen0_fix.manager->close([&close_done]() {
      close_done.set_value();
    });
    assert_eq(gen0_fix.manager->current_generation(),
              std::uint64_t{ 1 },
              "close() synchronously advanced generation from 0 to 1");
    release_encode->set_value();

    assert_true(done_fut.wait_for(patience()) == std::future_status::ready,
                "L2 retry after generation-0 close completed");
    assert_true(close_done_fut.wait_for(patience()) == std::future_status::ready,
                "manager close() drained after encode_body returned");
    gen0_fix.closed_ = true;
    const auto err_ctx = done_fut.get();
    assert_eq(err_ctx.ec,
              couchbase::errc::common::request_canceled,
              "generation-0 pin cancels L2 retry after close()");
    assert_eq(gen0_server.received_bodies().size(),
              std::size_t{ 1 },
              "no second HTTP request dispatched on retired generation 0");
    couchbase::core::diag::diagnostics_result diag{};
    gen0_fix.manager->export_diag_info(diag);
    assert_true(diag.services[couchbase::core::service_type::query].empty(),
                "zero remaining sessions after generation-0 close()");
    gen0_server.stop();
  }
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(query_stream_preamble_retry_and_per_op_precedence), {}, timeout::network },
      { CASE(query_stream_l1_plus_l2_share_single_retry_counter), {}, timeout::network },
      { CASE(query_stream_mid_stream_error_never_retries), {}, timeout::network },
      { CASE(analytics_stream_preamble_retry_empty_503_and_mid_stream_no_retry),
        {},
        timeout::network },
      { CASE(conversational_query_retries_one_shot_and_pinned_chat_with_exclusions),
        {},
        timeout::network },
      { CASE(streaming_close_during_long_backoff_and_concurrent_cancel_under_multithreaded_io),
        {},
        timeout::network },
      { CASE(pinned_chat_l2_retry_after_node_eviction_clears_stale_endpoints),
        {},
        timeout::network },
      { CASE(streaming_preamble_stall_bounded_by_operation_deadline), {}, timeout::network },
      { CASE(http_component_l1_eof_idempotency_and_stale_pool_generation), {}, timeout::network },
    },
  };
}

} // namespace couchbase::test
