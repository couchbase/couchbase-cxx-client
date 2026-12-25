/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2026. Couchbase, Inc.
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

#include "core/app_telemetry_meter.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_label_listener.hxx"
#include "core/cluster_options.hxx"
#include "core/error_context/http.hxx"
#include "core/io/http_command.hxx"
#include "core/io/http_context.hxx"
#include "core/io/http_message.hxx"
#include "core/io/http_session.hxx"
#include "core/io/http_session_manager.hxx"
#include "core/io/query_cache.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/operations/document_query.hxx"
#include "core/origin.hxx"
#include "core/service_type.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/read_until.hpp>
#include <asio/ssl.hpp>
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
#include <sstream>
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
patience() -> std::chrono::milliseconds
{
  static const auto scaled = scaled_budget(2s);
  return scaled;
}

auto
generate_report_text(couchbase::core::app_telemetry_meter& meter) -> std::string
{
  std::vector<std::byte> buffer{};
  meter.generate_report(buffer);
  return { reinterpret_cast<const char*>(buffer.data()), buffer.size() };
}

auto
series_value(const std::string& report, const std::string& series) -> std::optional<std::uint64_t>
{
  std::istringstream lines{ report };
  for (std::string line; std::getline(lines, line);) {
    if (line.rfind(series + "{", 0) == 0) {
      const auto pos = line.find("} ");
      if (pos != std::string::npos) {
        return std::stoull(line.substr(pos + 2));
      }
    }
  }
  return {};
}

struct scripted_reply {
  int status{ 200 };
  std::string reason{ "OK" };
  std::string body{};
  bool stall{ false };
};

// Keep-alive HTTP/1.1 loopback server driven by a script of replies. All socket I/O runs
// asynchronously on io_, so stop() cancels pending accepts and reads on the server executor.
class scripted_http_server
{
public:
  explicit scripted_http_server(std::vector<scripted_reply> replies)
    : replies_(std::move(replies))
    , acceptor_(io_, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 })
    , sock_(io_)
    , port_(acceptor_.local_endpoint().port())
  {
    asio::post(io_, [this]() {
      next_step();
    });
    thread_ = std::thread([this]() {
      io_.run();
    });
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

  [[nodiscard]] auto accepted_connections() const -> std::size_t
  {
    return accepted_connections_.load();
  }

  [[nodiscard]] auto received_bodies() const -> std::vector<std::string>
  {
    const std::scoped_lock lock(bodies_mutex_);
    return received_bodies_;
  }

private:
  void next_step()
  {
    if (stopping_.load() || reply_index_ >= replies_.size()) {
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
      accepted_connections_.fetch_add(1);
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
      received_bodies_.push_back(std::move(body));
    }

    const auto& rep = replies_[reply_index_++];
    if (rep.stall) {
      // Hold the connection open until the client closes it on timeout or stop() closes it.
      sock_.async_read_some(asio::buffer(drain_),
                            [this](std::error_code /*ec*/, std::size_t /*bytes*/) {
                              connected_ = false;
                              next_step();
                            });
      return;
    }

    auto raw = std::make_shared<std::string>(fmt::format("HTTP/1.1 {} {}\r\n"
                                                         "Content-Type: application/json\r\n"
                                                         "Connection: keep-alive\r\n"
                                                         "Content-Length: {}\r\n\r\n{}",
                                                         rep.status,
                                                         rep.reason,
                                                         rep.body.size(),
                                                         rep.body));
    asio::async_write(
      sock_, asio::buffer(*raw), [this, raw](std::error_code write_ec, std::size_t) {
        if (stopping_.load()) {
          return;
        }
        if (write_ec) {
          connected_ = false;
        }
        next_step();
      });
  }

  std::vector<scripted_reply> replies_;
  std::size_t reply_index_{ 0 };
  bool connected_{ false };
  asio::io_context io_;
  asio::ip::tcp::acceptor acceptor_;
  asio::ip::tcp::socket sock_;
  asio::streambuf buf_{};
  std::array<char, 64> drain_{};
  std::uint16_t port_;
  std::atomic<bool> stopping_{ false };
  std::atomic<std::size_t> accepted_connections_{ 0 };
  mutable std::mutex bodies_mutex_;
  std::vector<std::string> received_bodies_;
  std::thread thread_;
};

struct manager_fixture {
  asio::io_context io{};
  asio::executor_work_guard<asio::io_context::executor_type> work{ asio::make_work_guard(io) };
  std::thread io_thread;
  std::shared_ptr<asio::ssl::context> ssl_ctx{ std::make_shared<asio::ssl::context>(
    asio::ssl::context::tls_client) };
  couchbase::core::tls_context_provider tls{ ssl_ctx };
  std::shared_ptr<couchbase::core::app_telemetry_meter> app_telemetry{
    std::make_shared<couchbase::core::app_telemetry_meter>()
  };
  couchbase::core::origin origin;
  std::shared_ptr<couchbase::core::io::http_session_manager> manager;

  static auto make_origin(std::uint16_t port) -> couchbase::core::origin
  {
    couchbase::core::cluster_credentials creds{};
    creds.username = "user";
    creds.password = "pass";
    couchbase::core::cluster_options options{};
    options.enable_tls = false;
    options.network = "default";
    options.idle_http_connection_timeout = 30s;
    return { creds, "127.0.0.1", port, options };
  }

  manager_fixture(std::uint16_t port, bool enhanced_prepared)
    : origin(make_origin(port))
  {
    io_thread = std::thread([this]() {
      io.run();
    });

    couchbase::core::cluster_options options{};
    options.enable_tls = false;
    options.network = "default";
    options.idle_http_connection_timeout = 30s;

    manager =
      std::make_shared<couchbase::core::io::http_session_manager>("client-id", io, tls, origin);
    auto labels = std::make_shared<couchbase::core::cluster_label_listener>();
    manager->set_tracer(couchbase::core::tracing::tracer_wrapper::create(
      std::make_shared<couchbase::core::tracing::noop_tracer>(), labels));
    manager->set_meter(couchbase::core::metrics::meter_wrapper::create(
      std::make_shared<couchbase::core::metrics::noop_meter>(), labels));
    manager->set_app_telemetry_meter(app_telemetry);

    couchbase::core::topology::configuration config{};
    if (enhanced_prepared) {
      config.capabilities.cluster.insert(
        couchbase::core::cluster_capability::n1ql_enhanced_prepared_statements);
    }
    couchbase::core::topology::configuration::node node{};
    node.hostname = "127.0.0.1";
    node.node_uuid = "node-1";
    node.services_plain.query = port;
    config.nodes.push_back(node);
    manager->set_configuration(config, options);
  }

  ~manager_fixture()
  {
    std::promise<void> closed;
    auto closed_fut = closed.get_future();
    manager->close([&closed]() {
      closed.set_value();
    });
    closed_fut.wait_for(patience());
    work.reset();
    if (io_thread.joinable()) {
      io_thread.join();
    }
  }

  auto execute_query(couchbase::core::operations::query_request req)
    -> std::optional<couchbase::core::operations::query_response>
  {
    auto done = std::make_shared<std::promise<couchbase::core::operations::query_response>>();
    auto fut = done->get_future();
    asio::post(io, [this, req = std::move(req), done]() mutable {
      manager->execute(std::move(req),
                       [this, done](couchbase::core::operations::query_response resp) {
                         // Post fulfillment onto the single I/O executor so check_in() runs
                         // immediately after this callback before the next query executes.
                         asio::post(io, [done, resp = std::move(resp)]() mutable {
                           done->set_value(std::move(resp));
                         });
                       });
    });
    if (fut.wait_for(patience()) != std::future_status::ready) {
      return std::nullopt;
    }
    return fut.get();
  }
};

void
prepared_query_retries_on_eviction_codes([[maybe_unused]] context& ctx)
{
  for (const int code : { 4040, 4050, 4070 }) {
    const std::string err_body = fmt::format(
      R"({{"requestID":"r-err","clientContextID":"c1","status":"errors","errors":[{{"code":{},"msg":"stale plan"}}]}})",
      code);
    scripted_http_server server({
      // Query 1: populates the query cache and leaves the session pooled as idle.
      { 200,
        "OK",
        R"({"requestID":"r1","clientContextID":"c1","prepared":"plan_1","status":"success","results":[1]})" },
      // Query 2 attempt 1: returns 4040/4050/4070 to evict the cached plan and trigger retry.
      { 200, "OK", err_body },
      // Query 2 attempt 2 (retry): re-prepares with auto_execute and returns row 42.
      { 200,
        "OK",
        R"({"requestID":"r2","clientContextID":"c2","prepared":"plan_2","status":"success","results":[42]})" },
      // Query 3: verifies the session was checked back into the idle pool after the retry.
      { 200,
        "OK",
        R"({"requestID":"r3","clientContextID":"c3","status":"success","results":[99]})" },
    });

    manager_fixture fix{ server.port(), true };

    couchbase::core::operations::query_request seed{};
    seed.statement = "SELECT 1";
    seed.adhoc = false;
    seed.timeout = 2s;
    auto seed_resp = fix.execute_query(std::move(seed));
    assert_true(seed_resp.has_value(), "seed prepared query completes");
    assert_success(seed_resp->ctx.ec, "seed prepared query succeeds");

    // Reset app telemetry so the report below isolates the retried query.
    static_cast<void>(generate_report_text(*fix.app_telemetry));

    couchbase::core::operations::query_request retried{};
    retried.statement = "SELECT 1";
    retried.adhoc = false;
    retried.timeout = 2s;
    auto retried_resp = fix.execute_query(std::move(retried));
    assert_true(retried_resp.has_value(),
                fmt::format("prepared query retried on {} completes", code));
    assert_success(retried_resp->ctx.ec, fmt::format("retried query on {} succeeds", code));
    assert_eq(retried_resp->rows.size(), std::size_t{ 1 }, "retried query delivers its row");
    assert_eq(retried_resp->rows[0], std::string{ "42" }, "retried query row matches retry reply");

    const auto report = generate_report_text(*fix.app_telemetry);
    assert_eq(series_value(report, "sdk_query_r_total"),
              std::optional<std::uint64_t>{ 1 },
              fmt::format("app telemetry counts one total query across {} retry", code));

    couchbase::core::operations::query_request follow_up{};
    follow_up.statement = "SELECT 1";
    follow_up.adhoc = false;
    follow_up.timeout = 2s;
    auto follow_up_resp = fix.execute_query(std::move(follow_up));
    assert_true(follow_up_resp.has_value(), "follow-up query completes");
    assert_success(follow_up_resp->ctx.ec, "follow-up query succeeds");

    assert_eq(server.accepted_connections(),
              std::size_t{ 1 },
              fmt::format("session returns to idle pool after {} retry", code));

    const auto bodies = server.received_bodies();
    assert_eq(bodies.size(), std::size_t{ 4 }, "server received all four HTTP requests");
    assert_true(bodies[1].find(R"("prepared":"plan_1")") != std::string::npos,
                "first attempt of retried query uses cached plan");
    assert_true(bodies[2].find(R"("statement":"PREPARE SELECT 1")") != std::string::npos,
                "retry re-prepares the statement");
    assert_true(bodies[2].find(R"("auto_execute":true)") != std::string::npos,
                "enhanced retry sets auto_execute");

    server.stop();
  }
}

void
non_enhanced_prepared_query_retries_after_encoded_plan([[maybe_unused]] context& ctx)
{
  scripted_http_server server({
    // Attempt 1: PREPARE returns encoded_plan row, triggering retry_http_request.
    { 200,
      "OK",
      R"({"requestID":"r1","clientContextID":"c1","status":"success","results":[{"name":"plan_a","encoded_plan":"enc_a"}]})" },
    // Attempt 2: execution using extracted name and encoded_plan.
    { 200,
      "OK",
      R"({"requestID":"r2","clientContextID":"c1","status":"success","results":[{"ok":true}]})" },
    // Follow-up query: proves the session returned to the idle pool.
    { 200,
      "OK",
      R"({"requestID":"r3","clientContextID":"c2","status":"success","results":[{"ok":true}]})" },
  });

  manager_fixture fix{ server.port(), false };

  couchbase::core::operations::query_request req{};
  req.statement = "SELECT 2";
  req.adhoc = false;
  req.timeout = 2s;
  auto resp = fix.execute_query(std::move(req));
  assert_true(resp.has_value(), "non-enhanced prepared query completes after retry");
  assert_success(resp->ctx.ec, "non-enhanced prepared query succeeds");
  assert_eq(resp->rows.size(), std::size_t{ 1 }, "execution response delivers its row");
  assert_eq(resp->rows[0], std::string{ R"({"ok":true})" }, "row comes from retried execution");

  const auto report = generate_report_text(*fix.app_telemetry);
  assert_eq(series_value(report, "sdk_query_r_total"),
            std::optional<std::uint64_t>{ 1 },
            "app telemetry counts one total query across encoded_plan retry");

  couchbase::core::operations::query_request follow_up{};
  follow_up.statement = "SELECT 2";
  follow_up.adhoc = false;
  follow_up.timeout = 2s;
  auto follow_up_resp = fix.execute_query(std::move(follow_up));
  assert_true(follow_up_resp.has_value(), "follow-up query completes");
  assert_success(follow_up_resp->ctx.ec, "follow-up query succeeds");

  assert_eq(server.accepted_connections(),
            std::size_t{ 1 },
            "session returns to idle pool after encoded_plan retry");

  const auto bodies = server.received_bodies();
  assert_eq(bodies.size(), std::size_t{ 3 }, "server received prepare, execute, and follow-up");
  assert_true(bodies[0].find(R"("statement":"PREPARE SELECT 2")") != std::string::npos,
              "first request sends PREPARE");
  assert_true(bodies[1].find(R"("prepared":"plan_a")") != std::string::npos,
              "retried request uses extracted plan name");
  assert_true(bodies[1].find(R"("encoded_plan":"enc_a")") != std::string::npos,
              "retried request uses extracted encoded_plan");

  server.stop();
}

void
stalled_retry_times_out_at_original_deadline([[maybe_unused]] context& ctx)
{
  for (const bool readonly : { true, false }) {
    scripted_http_server server({
      // Attempt 1: PREPARE returns encoded_plan row, triggering retry.
      { 200,
        "OK",
        R"({"requestID":"r1","clientContextID":"c1","status":"success","results":[{"name":"plan_b","encoded_plan":"enc_b"}]})" },
      // Attempt 2: stalls until the original operation deadline fires and stops the session.
      { 200, "OK", "", true },
      // Follow-up query: must open a new TCP connection because the timed-out session stopped.
      { 200,
        "OK",
        R"({"requestID":"r3","clientContextID":"c2","status":"success","results":[7]})" },
    });

    manager_fixture fix{ server.port(), false };

    couchbase::core::operations::query_request req{};
    req.statement = "SELECT 3";
    req.adhoc = false;
    req.readonly = readonly;
    req.timeout = scaled_budget(150ms);
    auto resp = fix.execute_query(std::move(req));
    assert_true(resp.has_value(), "stalled retry completes via original deadline");
    const auto expected_ec = readonly ? couchbase::errc::common::unambiguous_timeout
                                      : couchbase::errc::common::ambiguous_timeout;
    assert_eq(resp->ctx.ec, expected_ec, "stalled retry reports expected timeout error");

    const auto report = generate_report_text(*fix.app_telemetry);
    assert_eq(series_value(report, "sdk_query_r_total"),
              std::optional<std::uint64_t>{ 1 },
              "app telemetry counts one total query on timed-out retry");
    assert_eq(series_value(report, "sdk_query_r_timedout"),
              std::optional<std::uint64_t>{ 1 },
              "app telemetry counts one timed-out query on stalled retry");

    couchbase::core::operations::query_request follow_up{};
    follow_up.statement = "SELECT 3";
    follow_up.adhoc = true;
    follow_up.timeout = 2s;
    auto follow_up_resp = fix.execute_query(std::move(follow_up));
    assert_true(follow_up_resp.has_value(), "follow-up query completes on fresh connection");
    assert_success(follow_up_resp->ctx.ec, "follow-up query succeeds");
    assert_eq(server.accepted_connections(),
              std::size_t{ 2 },
              "timed-out retry stopped its session so the follow-up opened a new connection");

    server.stop();
  }
}

struct cancel_probe_response {
  couchbase::core::error_context::http ctx{};
};

struct cancel_probe_request {
  using response_type = cancel_probe_response;
  using encoded_request_type = couchbase::core::io::http_request;
  using encoded_response_type = couchbase::core::io::http_response;
  using error_context_type = couchbase::core::error_context::http;

  static inline constexpr couchbase::core::service_type type = couchbase::core::service_type::query;
  [[maybe_unused]] static inline const std::string observability_identifier = "query";

  std::optional<std::chrono::milliseconds> timeout{};
  std::optional<std::string> client_context_id{};
  std::shared_ptr<couchbase::tracing::request_span> parent_span{ nullptr };

  std::shared_ptr<std::atomic<int>> encode_calls{ std::make_shared<std::atomic<int>>(0) };
  std::shared_ptr<std::function<void(int)>> on_encode{
    std::make_shared<std::function<void(int)>>()
  };
  std::shared_ptr<std::function<void(const error_context_type&)>> on_make_response{
    std::make_shared<std::function<void(const error_context_type&)>>()
  };
  bool throw_retry_on_success{ false };

  auto encode_to(encoded_request_type& encoded, couchbase::core::http_context& /*ctx*/)
    -> std::error_code
  {
    const int attempt = encode_calls->fetch_add(1) + 1;
    if (on_encode && *on_encode) {
      (*on_encode)(attempt);
    }
    encoded.type = type;
    encoded.method = "POST";
    encoded.path = "/query/service";
    encoded.headers["connection"] = "keep-alive";
    encoded.body = R"({"probe":1})";
    return {};
  }

  auto make_response(error_context_type&& ctx, const encoded_response_type& /*encoded*/)
    -> response_type
  {
    if (!ctx.ec && on_make_response && *on_make_response) {
      (*on_make_response)(ctx);
      if (throw_retry_on_success) {
        throw couchbase::core::priv::retry_http_request{};
      }
    }
    return response_type{ std::move(ctx) };
  }
};

void
cancel_during_decode_respects_retry_vs_final_response([[maybe_unused]] context& ctx)
{
  for (const bool throw_retry : { true, false }) {
    scripted_http_server server({
      { 200, "OK", R"({"ok":true})" },
    });

    asio::io_context io;
    auto work = asio::make_work_guard(io);
    std::thread io_thread([&io]() {
      io.run();
    });

    couchbase::core::cluster_credentials creds{};
    creds.username = "user";
    creds.password = "pass";
    couchbase::core::cluster_options options{};
    options.enable_tls = false;
    couchbase::core::origin origin{ creds, "127.0.0.1", server.port(), options };
    couchbase::core::topology::configuration config{};
    couchbase::core::query_cache qcache{};
    couchbase::core::http_context http_ctx{ config,        options,     qcache,       "127.0.0.1",
                                            server.port(), "127.0.0.1", server.port() };

    auto session =
      std::make_shared<couchbase::core::io::http_session>(couchbase::core::service_type::query,
                                                          "client-id",
                                                          "node-1",
                                                          io,
                                                          origin,
                                                          "127.0.0.1",
                                                          std::to_string(server.port()),
                                                          http_ctx,
                                                          0);

    auto labels = std::make_shared<couchbase::core::cluster_label_listener>();
    auto tracer = couchbase::core::tracing::tracer_wrapper::create(
      std::make_shared<couchbase::core::tracing::noop_tracer>(), labels);
    auto meter = couchbase::core::metrics::meter_wrapper::create(
      std::make_shared<couchbase::core::metrics::noop_meter>(), labels);
    auto app_telemetry = std::make_shared<couchbase::core::app_telemetry_meter>();

    cancel_probe_request req{};
    req.timeout = 2s;
    req.throw_retry_on_success = throw_retry;

    auto cmd = std::make_shared<couchbase::core::operations::http_command<cancel_probe_request>>(
      io, req, tracer, meter, app_telemetry, 2s);

    std::atomic<bool> cancel_returned{ true };
    *cmd->request.on_make_response = [&cmd, &cancel_returned](const auto&) {
      cancel_returned.store(cmd->cancel(couchbase::errc::common::ambiguous_timeout));
    };

    std::atomic<int> completions{ 0 };
    std::promise<std::error_code> done;
    auto fut = done.get_future();

    cmd->set_command_session(session);
    cmd->start([&completions, &done](cancel_probe_response resp) {
      if (completions.fetch_add(1) == 0) {
        done.set_value(resp.ctx.ec);
      }
    });
    session->connect([cmd]() {
      cmd->send_to();
    });

    const auto status = fut.wait_for(patience());
    const bool stopped_before_teardown = session->is_stopped();

    session->stop();
    work.reset();
    io_thread.join();
    server.stop();

    assert_true(status == std::future_status::ready, "probe command completes");
    const auto ec = fut.get();

    assert_false(cancel_returned.load(), "cancel during decode defers instead of winning inline");
    assert_eq(completions.load(), 1, "completion handler runs exactly once");
    assert_eq(cmd->request.encode_calls->load(), 1, "no second encode occurs");

    const auto report = generate_report_text(*app_telemetry);
    assert_eq(series_value(report, "sdk_query_r_total"),
              std::optional<std::uint64_t>{ 1 },
              "app telemetry counts one total query");

    if (throw_retry) {
      assert_eq(ec,
                couchbase::errc::common::ambiguous_timeout,
                "deferred cancel completes the request when decode triggers retry");
      assert_true(stopped_before_teardown, "deferred cancel stops the session");
      assert_eq(series_value(report, "sdk_query_r_timedout"),
                std::optional<std::uint64_t>{ 1 },
                "app telemetry records one timeout");
    } else {
      assert_success(ec, "final response wins over cancel arriving during decode");
      assert_false(stopped_before_teardown,
                   "session stays open when final response beats concurrent cancel");
      assert_false(series_value(report, "sdk_query_r_timedout").has_value(),
                   "winning final response records no timeout");
    }
  }
}

void
retry_preserves_original_deadline_expiry([[maybe_unused]] context& ctx)
{
  scripted_http_server server({
    { 200, "OK", R"({"retry":true})" },
    { 200, "OK", "", true },
  });

  asio::io_context io;
  auto work = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });

  couchbase::core::cluster_credentials creds{};
  creds.username = "user";
  creds.password = "pass";
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  couchbase::core::origin origin{ creds, "127.0.0.1", server.port(), options };
  couchbase::core::topology::configuration config{};
  couchbase::core::query_cache qcache{};
  couchbase::core::http_context http_ctx{ config,        options,     qcache,       "127.0.0.1",
                                          server.port(), "127.0.0.1", server.port() };

  auto session =
    std::make_shared<couchbase::core::io::http_session>(couchbase::core::service_type::query,
                                                        "client-id",
                                                        "node-1",
                                                        io,
                                                        origin,
                                                        "127.0.0.1",
                                                        std::to_string(server.port()),
                                                        http_ctx,
                                                        0);

  auto labels = std::make_shared<couchbase::core::cluster_label_listener>();
  auto tracer = couchbase::core::tracing::tracer_wrapper::create(
    std::make_shared<couchbase::core::tracing::noop_tracer>(), labels);
  auto meter = couchbase::core::metrics::meter_wrapper::create(
    std::make_shared<couchbase::core::metrics::noop_meter>(), labels);
  auto app_telemetry = std::make_shared<couchbase::core::app_telemetry_meter>();

  cancel_probe_request req{};
  req.timeout = scaled_budget(150ms);
  req.throw_retry_on_success = true;

  auto cmd = std::make_shared<couchbase::core::operations::http_command<cancel_probe_request>>(
    io, req, tracer, meter, app_telemetry, scaled_budget(150ms));

  std::chrono::steady_clock::time_point initial_expiry{};
  std::chrono::steady_clock::time_point retry_expiry{};
  *cmd->request.on_encode = [&cmd, &retry_expiry](int attempt) {
    if (attempt == 2) {
      retry_expiry = cmd->deadline_expiry();
    }
  };
  *cmd->request.on_make_response = [](const auto&) {
  };

  std::atomic<int> completions{ 0 };
  std::promise<std::error_code> done;
  auto fut = done.get_future();

  asio::post(io, [&]() {
    cmd->set_command_session(session);
    cmd->start([&completions, &done](cancel_probe_response resp) {
      if (completions.fetch_add(1) == 0) {
        done.set_value(resp.ctx.ec);
      }
    });
    initial_expiry = cmd->deadline_expiry();
    session->connect([cmd]() {
      cmd->send_to();
    });
  });

  const auto status = fut.wait_for(patience());
  const bool stopped_before_teardown = session->is_stopped();

  session->stop();
  work.reset();
  io_thread.join();
  server.stop();

  assert_true(status == std::future_status::ready, "stalled retry command completes on timeout");
  assert_eq(fut.get(),
            couchbase::errc::common::ambiguous_timeout,
            "stalled retry reports ambiguous_timeout");
  assert_eq(completions.load(), 1, "completion handler runs once");
  assert_eq(cmd->request.encode_calls->load(), 2, "command encoded initial request and retry");
  assert_true(retry_expiry == initial_expiry,
              "retry keeps the original deadline_expiry without restarting the timer");
  assert_true(stopped_before_teardown, "timeout stops the session");

  const auto report = generate_report_text(*app_telemetry);
  assert_eq(series_value(report, "sdk_query_r_total"),
            std::optional<std::uint64_t>{ 1 },
            "app telemetry counts one total query");
  assert_eq(series_value(report, "sdk_query_r_timedout"),
            std::optional<std::uint64_t>{ 1 },
            "app telemetry counts one timed-out query");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(prepared_query_retries_on_eviction_codes), {}, timeout::network },
      { CASE(non_enhanced_prepared_query_retries_after_encoded_plan), {}, timeout::network },
      { CASE(stalled_retry_times_out_at_original_deadline), {}, timeout::network },
      { CASE(retry_preserves_original_deadline_expiry), {}, timeout::network },
      { CASE(cancel_during_decode_respects_retry_vs_final_response), {}, timeout::network },
    },
  };
}

} // namespace couchbase::test
