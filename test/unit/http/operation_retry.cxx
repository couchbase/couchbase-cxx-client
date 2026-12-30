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

#include "core/app_telemetry_meter.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_label_listener.hxx"
#include "core/cluster_options.hxx"
#include "core/diagnostics.hxx"
#include "core/io/http_session_manager.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/operations/document_analytics.hxx"
#include "core/operations/document_query.hxx"
#include "core/operations/document_search.hxx"
#include "core/origin.hxx"
#include "core/service_type.hxx"
#include "core/stats/periodic_stats_collector.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/json.hxx"

#include <couchbase/best_effort_retry_strategy.hxx>
#include <couchbase/build_config.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/fail_fast_retry_strategy.hxx>
#include <couchbase/metrics/meter.hxx>
#include <couchbase/retry_action.hxx>
#include <couchbase/retry_reason.hxx>
#include <couchbase/retry_request.hxx>
#include <couchbase/retry_strategy.hxx>
#include <couchbase/tracing/request_span.hxx>
#include <couchbase/tracing/request_tracer.hxx>
#include <gsl/util>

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
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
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

auto
patience() -> std::chrono::milliseconds
{
  static const auto scaled = scaled_budget(4s);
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

class counting_value_recorder : public couchbase::metrics::value_recorder
{
public:
  explicit counting_value_recorder(std::shared_ptr<std::atomic<std::size_t>> counter)
    : counter_(std::move(counter))
  {
  }

  void record_value(std::int64_t /* value */) override
  {
    counter_->fetch_add(1, std::memory_order_relaxed);
  }

private:
  std::shared_ptr<std::atomic<std::size_t>> counter_;
};

class counting_meter : public couchbase::metrics::meter
{
public:
  auto get_value_recorder(const std::string& /* name */,
                          const std::map<std::string, std::string>& /* tags */)
    -> std::shared_ptr<couchbase::metrics::value_recorder> override
  {
    return std::make_shared<counting_value_recorder>(records_);
  }

  [[nodiscard]] auto record_count() const -> std::size_t
  {
    return records_->load(std::memory_order_relaxed);
  }

private:
  std::shared_ptr<std::atomic<std::size_t>> records_{ std::make_shared<std::atomic<std::size_t>>(
    0) };
};

class recording_span : public couchbase::tracing::request_span
{
public:
  recording_span(std::string name, std::shared_ptr<couchbase::tracing::request_span> parent)
    : couchbase::tracing::request_span(std::move(name), std::move(parent))
  {
  }

  void add_tag(const std::string& name, std::uint64_t value) override
  {
    const std::scoped_lock lock(mutex_);
    uint_tags_[name] = value;
  }

  void add_tag(const std::string& name, const std::string& value) override
  {
    const std::scoped_lock lock(mutex_);
    str_tags_[name] = value;
  }

  void end() override
  {
    ended_.fetch_add(1, std::memory_order_relaxed);
  }

  [[nodiscard]] auto uint_tag(const std::string& name) const -> std::optional<std::uint64_t>
  {
    const std::scoped_lock lock(mutex_);
    if (const auto it = uint_tags_.find(name); it != uint_tags_.end()) {
      return it->second;
    }
    return std::nullopt;
  }

  [[nodiscard]] auto end_count() const -> std::size_t
  {
    return ended_.load(std::memory_order_relaxed);
  }

private:
  mutable std::mutex mutex_{};
  std::map<std::string, std::uint64_t> uint_tags_{};
  std::map<std::string, std::string> str_tags_{};
  std::atomic<std::size_t> ended_{ 0 };
};

class recording_tracer : public couchbase::tracing::request_tracer
{
public:
  auto start_span(std::string name, std::shared_ptr<couchbase::tracing::request_span> parent)
    -> std::shared_ptr<couchbase::tracing::request_span> override
  {
    auto span = std::make_shared<recording_span>(std::move(name), std::move(parent));
    const std::scoped_lock lock(mutex_);
    spans_.push_back(span);
    return span;
  }

  [[nodiscard]] auto spans() const -> std::vector<std::shared_ptr<recording_span>>
  {
    const std::scoped_lock lock(mutex_);
    return spans_;
  }

private:
  mutable std::mutex mutex_{};
  std::vector<std::shared_ptr<recording_span>> spans_{};
};

struct scripted_reply {
  int status{ 200 };
  std::string reason{ "OK" };
  std::string body{};
  std::string content_type{ "application/json" };
  bool stall{ false };
  bool drop_after_request{ false };
  std::optional<std::size_t> declared_content_length{};
  bool keep_alive{ true };
};

// Keep-alive HTTP/1.1 loopback server driven by a script of replies (or a dynamic generator).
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
    if (rep.stall) {
      sock_.async_read_some(asio::buffer(drain_),
                            [this](std::error_code /*ec*/, std::size_t /*bytes*/) {
                              connected_ = false;
                              next_step();
                            });
      return;
    }

    const bool close_after = rep.declared_content_length.has_value() || !rep.keep_alive;
    const auto reply_content_length = rep.declared_content_length.value_or(rep.body.size());
    auto raw = std::make_shared<std::string>(fmt::format("HTTP/1.1 {} {}\r\n"
                                                         "Content-Type: {}\r\n"
                                                         "Connection: {}\r\n"
                                                         "Content-Length: {}\r\n\r\n{}",
                                                         rep.status,
                                                         rep.reason,
                                                         rep.content_type,
                                                         rep.keep_alive ? "keep-alive" : "close",
                                                         reply_content_length,
                                                         rep.body));
    asio::async_write(
      sock_, asio::buffer(*raw), [this, raw, close_after](std::error_code write_ec, std::size_t) {
        if (stopping_.load()) {
          return;
        }
        if (write_ec || close_after) {
          std::error_code close_ec;
          sock_.shutdown(asio::ip::tcp::socket::shutdown_both, close_ec);
          sock_.close(close_ec);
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
  std::array<char, 64> drain_{};
  std::uint16_t port_;
  std::atomic<bool> stopping_{ false };
  std::atomic<std::size_t> accepted_connections_{ 0 };
  mutable std::mutex bodies_mutex_;
  std::vector<std::string> received_bodies_;
  std::thread thread_;
};

struct retry_fixture {
  asio::io_context io{};
  asio::executor_work_guard<asio::io_context::executor_type> work{ asio::make_work_guard(io) };
  std::vector<std::thread> io_threads{};
  std::shared_ptr<asio::ssl::context> ssl_ctx{ std::make_shared<asio::ssl::context>(
    asio::ssl::context::tls_client) };
  couchbase::core::tls_context_provider tls{ ssl_ctx };
  std::shared_ptr<couchbase::core::app_telemetry_meter> app_telemetry{
    std::make_shared<couchbase::core::app_telemetry_meter>()
  };
  std::shared_ptr<recording_tracer> tracer{ std::make_shared<recording_tracer>() };
  std::shared_ptr<counting_meter> meter{ std::make_shared<counting_meter>() };
  couchbase::core::origin origin;
  std::shared_ptr<couchbase::core::io::http_session_manager> manager;
  bool closed_{ false };

  static auto make_origin(std::uint16_t port, const couchbase::core::cluster_options& options)
    -> couchbase::core::origin
  {
    couchbase::core::cluster_credentials creds{};
    creds.username = "user";
    creds.password = "pass";
    return { creds, "127.0.0.1", port, options };
  }

  static auto make_options(std::shared_ptr<couchbase::retry_strategy> default_strategy =
                             couchbase::make_best_effort_retry_strategy())
    -> couchbase::core::cluster_options
  {
    couchbase::core::cluster_options options{};
    options.enable_tls = false;
    options.network = "default";
    options.connect_timeout = 10s;
    options.idle_http_connection_timeout = 30s;
    options.default_retry_strategy_ = std::move(default_strategy);
    return options;
  }

  retry_fixture(std::vector<std::uint16_t> ports,
                std::shared_ptr<couchbase::retry_strategy> default_strategy =
                  couchbase::make_best_effort_retry_strategy(),
                bool enhanced_prepared = true,
                std::size_t thread_count = 1)
    : origin(make_origin(ports.front(), make_options(default_strategy)))
  {
    for (std::size_t i = 0; i < thread_count; ++i) {
      io_threads.emplace_back([this]() {
        io.run();
      });
    }

    auto options = make_options(std::move(default_strategy));
    manager =
      std::make_shared<couchbase::core::io::http_session_manager>("client-id", io, tls, origin);
    auto labels = std::make_shared<couchbase::core::cluster_label_listener>();
    manager->set_tracer(couchbase::core::tracing::tracer_wrapper::create(tracer, labels));
    manager->set_meter(couchbase::core::metrics::meter_wrapper::create(meter, labels));
    manager->set_app_telemetry_meter(app_telemetry);

    couchbase::core::topology::configuration config{};
    if (enhanced_prepared) {
      config.capabilities.cluster.insert(
        couchbase::core::cluster_capability::n1ql_enhanced_prepared_statements);
    }
    for (std::size_t i = 0; i < ports.size(); ++i) {
      couchbase::core::topology::configuration::node node{};
      node.hostname = "127.0.0.1";
      node.node_uuid = fmt::format("node-{}", i + 1);
      node.services_plain.query = ports[i];
      node.services_plain.analytics = ports[i];
      node.services_plain.search = ports[i];
      config.nodes.push_back(std::move(node));
    }
    manager->set_configuration(config, options);
  }

  void update_ports(const std::vector<std::uint16_t>& ports, std::int64_t rev)
  {
    couchbase::core::topology::configuration config{};
    config.rev = rev;
    config.capabilities.cluster.insert(
      couchbase::core::cluster_capability::n1ql_enhanced_prepared_statements);
    for (std::size_t i = 0; i < ports.size(); ++i) {
      couchbase::core::topology::configuration::node node{};
      node.hostname = "127.0.0.1";
      node.node_uuid = fmt::format("node-{}", i + 1);
      node.services_plain.query = ports[i];
      node.services_plain.analytics = ports[i];
      node.services_plain.search = ports[i];
      config.nodes.push_back(std::move(node));
    }
    manager->update_config(config);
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
                "http_session_manager::close completes promptly");
  }

  ~retry_fixture()
  {
    if (!closed_) {
      std::promise<void> closed;
      auto fut = closed.get_future();
      manager->close([&closed]() {
        closed.set_value();
      });
      fut.wait_for(patience());
    }
    work.reset();
    for (auto& t : io_threads) {
      if (t.joinable()) {
        t.join();
      }
    }
  }

  template<typename Request>
  auto execute(Request req) -> std::optional<typename Request::response_type>
  {
    using response_type = typename Request::response_type;
    auto done = std::make_shared<std::promise<response_type>>();
    auto fut = done->get_future();
    asio::post(io, [this, req = std::move(req), done]() mutable {
      manager->execute(std::move(req), [this, done](response_type resp) {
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
per_operation_strategy_precedence_for_query([[maybe_unused]] context& ctx)
{
  // 1. Per-op custom strategy overrides cluster fail_fast default.
  for (const bool readonly : { true, false }) {
    const std::string retryable_503 =
      R"({"requestID":"r1","clientContextID":"cid-prec","status":"errors","errors":[{"code":1080,"msg":"timeout","retry":true}]})";
    scripted_http_server server({
      { 503, "Service Unavailable", retryable_503 },
      { 503, "Service Unavailable", retryable_503 },
      { 200,
        "OK",
        R"({"requestID":"r2","clientContextID":"cid-prec","status":"success","results":[1]})" },
    });

    retry_fixture fix{ { server.port() }, couchbase::make_fail_fast_retry_strategy() };
    auto custom = std::make_shared<recording_retry_strategy>(
      [](const couchbase::retry_request&, couchbase::retry_reason) {
        return couchbase::retry_action{ 1ms };
      });

    couchbase::core::operations::query_request req{};
    req.statement = "SELECT 1";
    req.readonly = readonly;
    req.client_context_id = "cid-prec";
    req.retry_strategy = custom;
    req.timeout = 2s;

    auto resp = fix.execute(std::move(req));
    assert_true(resp.has_value(), "custom per-op strategy query completes");
    assert_success(resp->ctx.ec, "custom per-op strategy overrides fail_fast cluster default");
    assert_eq(resp->ctx.retry_attempts, std::size_t{ 2 }, "two retries recorded in error context");
    assert_true(
      resp->ctx.retry_reasons.count(couchbase::retry_reason::service_response_code_indicated) == 1,
      "retry_reasons carries service_response_code_indicated");

    const auto calls = custom->calls();
    assert_eq(calls.size(), std::size_t{ 2 }, "custom strategy invoked twice");
    for (std::size_t i = 0; i < calls.size(); ++i) {
      assert_eq(calls[i].identifier, std::string{ "cid-prec" }, "identifier matches context id");
      assert_eq(calls[i].idempotent, readonly, "idempotent reflects readonly flag");
      assert_eq(calls[i].attempts, i, "attempt counter increments monotonically");
      assert_eq(calls[i].reason,
                couchbase::retry_reason::service_response_code_indicated,
                "reason is service_response_code_indicated");
    }
    server.stop();
  }

  // 2. Per-op fail_fast overrides cluster best_effort default; nullptr falls back to cluster
  // default.
  {
    const std::string retryable_503 =
      R"({"requestID":"r1","clientContextID":"cid-ff","status":"errors","errors":[{"code":5000,"msg":"transient","retry":true}]})";
    scripted_http_server server({
      { 503, "Service Unavailable", retryable_503 },
      { 503, "Service Unavailable", retryable_503 },
      { 200,
        "OK",
        R"({"requestID":"r2","clientContextID":"cid-null","status":"success","results":[2]})" },
    });

    retry_fixture fix{ { server.port() }, couchbase::make_best_effort_retry_strategy() };

    couchbase::core::operations::query_request ff_req{};
    ff_req.statement = "SELECT 1";
    ff_req.client_context_id = "cid-ff";
    ff_req.retry_strategy = couchbase::make_fail_fast_retry_strategy();
    ff_req.timeout = 2s;
    auto ff_resp = fix.execute(std::move(ff_req));
    assert_true(ff_resp.has_value(), "fail_fast query completes");
    assert_true(static_cast<bool>(ff_resp->ctx.ec), "fail_fast declines retry and returns error");
    assert_eq(ff_resp->ctx.retry_attempts, std::size_t{ 0 }, "declined retry records 0 attempts");
    assert_true(ff_resp->ctx.retry_reasons.empty(), "declined retry records no reasons");

    couchbase::core::operations::query_request default_req{};
    default_req.statement = "SELECT 2";
    default_req.client_context_id = "cid-null";
    default_req.retry_strategy = nullptr;
    default_req.timeout = 2s;
    auto default_resp = fix.execute(std::move(default_req));
    assert_true(default_resp.has_value(), "nullptr per-op strategy query completes");
    assert_success(default_resp->ctx.ec, "nullptr per-op falls back to best_effort default");
    assert_eq(default_resp->ctx.retry_attempts, std::size_t{ 1 }, "fallback recorded one retry");

    server.stop();
  }
}

void
query_retry_and_exclusion_codes([[maybe_unused]] context& ctx)
{
  // Retryable: 5000 + queryport.indexNotFound, and non-retryable exclusions: 12016 and 1191 even
  // when "retry": true is present.
  scripted_http_server server({
    { 500,
      "Internal Server Error",
      R"({"requestID":"r1","clientContextID":"c1","status":"errors","errors":[{"code":5000,"msg":"queryport.indexNotFound: idx"}]})" },
    { 200, "OK", R"({"requestID":"r2","clientContextID":"c1","status":"success","results":[7]})" },
    { 404,
      "Not Found",
      R"({"requestID":"r3","clientContextID":"c2","status":"errors","errors":[{"code":12016,"msg":"Index Not Found","retry":true}]})" },
    { 429,
      "Too Many Requests",
      R"({"requestID":"r4","clientContextID":"c3","status":"errors","errors":[{"code":1191,"msg":"rate limited","retry":true}]})" },
  });

  retry_fixture fix{ { server.port() }, couchbase::make_best_effort_retry_strategy() };

  couchbase::core::operations::query_request idx_req{};
  idx_req.statement = "SELECT 1";
  idx_req.client_context_id = "c1";
  idx_req.timeout = 2s;
  auto idx_resp = fix.execute(std::move(idx_req));
  assert_true(idx_resp.has_value(), "indexNotFound query completes");
  assert_success(idx_resp->ctx.ec, "queryport.indexNotFound retries and succeeds");
  assert_eq(idx_resp->ctx.retry_attempts, std::size_t{ 1 }, "one retry on query_index_not_found");
  assert_true(idx_resp->ctx.retry_reasons.count(couchbase::retry_reason::query_index_not_found) ==
                1,
              "reason is query_index_not_found");

  couchbase::core::operations::query_request excl_12016{};
  excl_12016.statement = "SELECT 2";
  excl_12016.client_context_id = "c2";
  excl_12016.timeout = 2s;
  auto resp_12016 = fix.execute(std::move(excl_12016));
  assert_true(resp_12016.has_value(), "12016 query completes");
  assert_eq(resp_12016->ctx.ec,
            couchbase::errc::common::index_not_found,
            "12016 returns index_not_found without retrying");
  assert_eq(resp_12016->ctx.retry_attempts, std::size_t{ 0 }, "12016 records 0 retries");

  couchbase::core::operations::query_request excl_1191{};
  excl_1191.statement = "SELECT 3";
  excl_1191.client_context_id = "c3";
  excl_1191.timeout = 2s;
  auto resp_1191 = fix.execute(std::move(excl_1191));
  assert_true(resp_1191.has_value(), "1191 query completes");
  assert_eq(resp_1191->ctx.ec,
            couchbase::errc::common::rate_limited,
            "1191 returns rate_limited without retrying");
  assert_eq(resp_1191->ctx.retry_attempts, std::size_t{ 0 }, "1191 records 0 retries");

  assert_eq(server.received_bodies().size(),
            std::size_t{ 4 },
            "server received exactly 2 requests for indexNotFound and 1 each for 12016 and 1191");
  server.stop();
}

void
prepared_query_eviction_respects_strategy_while_prepare_continuation_bypasses(
  [[maybe_unused]] context& ctx)
{
  // Part A: 4040 with fail_fast evicts the cache and does not retry.
  {
    scripted_http_server server({
      { 200,
        "OK",
        R"({"requestID":"r1","clientContextID":"c1","prepared":"plan_1","status":"success","results":[1]})" },
      { 200,
        "OK",
        R"({"requestID":"r2","clientContextID":"c2","status":"errors","errors":[{"code":4040,"msg":"no such prepared"}]})" },
      { 200,
        "OK",
        R"({"requestID":"r3","clientContextID":"c3","prepared":"plan_2","status":"success","results":[2]})" },
    });

    retry_fixture fix{ { server.port() }, couchbase::make_best_effort_retry_strategy(), true };

    couchbase::core::operations::query_request seed{};
    seed.statement = "SELECT 1";
    seed.adhoc = false;
    seed.timeout = 2s;
    auto seed_resp = fix.execute(std::move(seed));
    assert_true(seed_resp.has_value(), "seed query completes");
    assert_success(seed_resp->ctx.ec, "seed query populates cache");

    couchbase::core::operations::query_request ff{};
    ff.statement = "SELECT 1";
    ff.adhoc = false;
    ff.retry_strategy = couchbase::make_fail_fast_retry_strategy();
    ff.timeout = 2s;
    auto ff_resp = fix.execute(std::move(ff));
    assert_true(ff_resp.has_value(), "4040 fail_fast query completes");
    assert_eq(ff_resp->ctx.ec,
              couchbase::errc::query::prepared_statement_failure,
              "fail_fast returns prepared_statement_failure on 4040");
    assert_eq(ff_resp->ctx.retry_attempts, std::size_t{ 0 }, "fail_fast records 0 retries on 4040");

    couchbase::core::operations::query_request next{};
    next.statement = "SELECT 1";
    next.adhoc = false;
    next.timeout = 2s;
    auto next_resp = fix.execute(std::move(next));
    assert_true(next_resp.has_value(), "follow-up query completes");
    assert_success(next_resp->ctx.ec, "follow-up query succeeds");

    const auto bodies = server.received_bodies();
    assert_eq(bodies.size(), std::size_t{ 3 }, "server saw seed, failed 4040, and re-prepare");
    assert_true(bodies[1].find(R"("prepared":"plan_1")") != std::string::npos,
                "second query used cached plan_1");
    assert_true(bodies[2].find(R"("statement":"PREPARE SELECT 1")") != std::string::npos,
                "4040 evicted cached plan even though fail_fast declined retry");
    server.stop();
  }

  // Part B: Non-enhanced PREPARE protocol continuation succeeds under fail_fast with 0 retries.
  {
    scripted_http_server server({
      { 200,
        "OK",
        R"({"requestID":"r1","clientContextID":"c1","status":"success","results":[{"name":"plan_a","encoded_plan":"enc_a"}]})" },
      { 200,
        "OK",
        R"({"requestID":"r2","clientContextID":"c1","status":"success","results":[99]})" },
    });

    retry_fixture fix{ { server.port() }, couchbase::make_fail_fast_retry_strategy(), false };
    couchbase::core::operations::query_request req{};
    req.statement = "SELECT 99";
    req.adhoc = false;
    req.retry_strategy = couchbase::make_fail_fast_retry_strategy();
    req.timeout = 2s;
    auto resp = fix.execute(std::move(req));
    assert_true(resp.has_value(), "non-enhanced prepared query completes under fail_fast");
    assert_success(resp->ctx.ec, "non-enhanced PREPARE continuation bypasses fail_fast");
    assert_eq(resp->ctx.retry_attempts, std::size_t{ 0 }, "protocol continuation counts 0 retries");
    assert_true(resp->ctx.retry_reasons.empty(), "protocol continuation records no retry reasons");
    assert_eq(resp->rows.size(), std::size_t{ 1 }, "execution row delivered");
    server.stop();
  }
}

void
analytics_retries_transient_codes_and_empty_503([[maybe_unused]] context& ctx)
{
  for (const int code : { 23000, 23003, 23007 }) {
    const std::string err_body = fmt::format(
      R"({{"requestID":"r1","clientContextID":"ac1","status":"fatal","errors":[{{"code":{},"msg":"temporary"}}]}})",
      code);
    scripted_http_server server({
      { 500, "Internal Server Error", err_body },
      { 200,
        "OK",
        R"({"requestID":"r2","clientContextID":"ac1","status":"success","results":[1]})" },
      { 500, "Internal Server Error", err_body },
    });

    retry_fixture fix{ { server.port() }, couchbase::make_best_effort_retry_strategy() };
    auto custom = std::make_shared<recording_retry_strategy>(
      [](const couchbase::retry_request&, couchbase::retry_reason) {
        return couchbase::retry_action{ 1ms };
      });

    couchbase::core::operations::analytics_request req{};
    req.statement = "SELECT 1";
    req.readonly = true;
    req.client_context_id = "ac1";
    req.retry_strategy = custom;
    req.timeout = 2s;
    auto resp = fix.execute(std::move(req));
    assert_true(resp.has_value(), fmt::format("analytics {} query completes", code));
    assert_success(resp->ctx.ec, fmt::format("analytics {} retries and succeeds", code));
    assert_eq(resp->ctx.retry_attempts, std::size_t{ 1 }, "one retry recorded");
    assert_true(
      resp->ctx.retry_reasons.count(couchbase::retry_reason::analytics_temporary_failure) == 1,
      "retry_reasons carries analytics_temporary_failure");
    const auto calls = custom->calls();
    assert_eq(calls.size(), std::size_t{ 1 }, "custom strategy invoked once");
    assert_true(calls[0].idempotent, "analytics readonly=true propagates idempotent()=true");

    couchbase::core::operations::analytics_request ff_req{};
    ff_req.statement = "SELECT 1";
    ff_req.retry_strategy = couchbase::make_fail_fast_retry_strategy();
    ff_req.timeout = 2s;
    auto ff_resp = fix.execute(std::move(ff_req));
    assert_true(ff_resp.has_value(), "fail_fast analytics completes");
    assert_true(static_cast<bool>(ff_resp->ctx.ec), "fail_fast declines analytics retry");
    assert_eq(ff_resp->ctx.retry_attempts, std::size_t{ 0 }, "fail_fast records 0 retries");

    server.stop();
  }

  // Empty HTTP 503 retries with service_not_available; 21002 does not retry.
  {
    scripted_http_server server({
      { 503, "Service Unavailable", "" },
      { 200,
        "OK",
        R"({"requestID":"r2","clientContextID":"ac2","status":"success","results":[2]})" },
      { 500,
        "Internal Server Error",
        R"({"requestID":"r3","clientContextID":"ac3","status":"fatal","errors":[{"code":21002,"msg":"timeout"}]})" },
    });
    retry_fixture fix{ { server.port() }, couchbase::make_best_effort_retry_strategy() };

    couchbase::core::operations::analytics_request req503{};
    req503.statement = "SELECT 2";
    req503.client_context_id = "ac2";
    req503.timeout = 2s;
    auto resp503 = fix.execute(std::move(req503));
    assert_true(resp503.has_value(), "empty 503 analytics completes");
    assert_success(resp503->ctx.ec, "empty 503 analytics retries and succeeds");
    assert_eq(resp503->ctx.retry_attempts, std::size_t{ 1 }, "empty 503 records one retry");
    assert_true(resp503->ctx.retry_reasons.count(couchbase::retry_reason::service_not_available) ==
                  1,
                "empty 503 uses service_not_available");

    couchbase::core::operations::analytics_request req21002{};
    req21002.statement = "SELECT 3";
    req21002.client_context_id = "ac3";
    req21002.timeout = 2s;
    auto resp21002 = fix.execute(std::move(req21002));
    assert_true(resp21002.has_value(), "21002 analytics completes");
    assert_eq(resp21002->ctx.ec,
              couchbase::errc::common::unambiguous_timeout,
              "21002 maps to unambiguous_timeout without retrying");
    assert_eq(resp21002->ctx.retry_attempts, std::size_t{ 0 }, "21002 records 0 retries");

    server.stop();
  }
}

void
search_retries_http_429_and_reports_unambiguous_timeout([[maybe_unused]] context& ctx)
{
  // Plain-text 429 and JSON 429 retry with search_too_many_requests; rate_limited 429 does not.
  const std::string ok_search =
    R"({"status":{"total":1,"failed":0,"successful":1},"hits":[],"total_hits":0,"max_score":0.0,"took":1000})";
  scripted_http_server server({
    { 429, "Too Many Requests", "too many requests", "text/plain" },
    { 429, "Too Many Requests", R"({"error":"too many requests","status":"fail"})" },
    { 200, "OK", ok_search },
    { 429, "Too Many Requests", R"({"error":"num_concurrent_requests exceeded"})" },
    { 200, "OK", "", "application/json", /* stall */ true },
  });

  retry_fixture fix{ { server.port() }, couchbase::make_best_effort_retry_strategy() };
  auto custom = std::make_shared<recording_retry_strategy>(
    [](const couchbase::retry_request&, couchbase::retry_reason) {
      return couchbase::retry_action{ 1ms };
    });

  couchbase::core::operations::search_request req{};
  req.index_name = "test-index";
  req.query = couchbase::core::json_string{ R"({"match_all":{}})" };
  req.client_context_id = "sc-1";
  req.retry_strategy = custom;
  req.timeout = 2s;
  auto resp = fix.execute(std::move(req));
  assert_true(resp.has_value(), "retried search completes");
  assert_success(resp->ctx.ec, "plain-text and JSON 429 search retries and succeeds");
  assert_eq(resp->ctx.retry_attempts, std::size_t{ 2 }, "two retries recorded for search 429");
  assert_true(resp->ctx.retry_reasons.count(couchbase::retry_reason::search_too_many_requests) == 1,
              "search 429 uses search_too_many_requests");
  const auto calls = custom->calls();
  assert_eq(calls.size(), std::size_t{ 2 }, "custom strategy invoked twice for search");
  assert_true(calls[0].idempotent, "search is always idempotent");
  assert_eq(calls[0].identifier, std::string{ "sc-1" }, "search identifier matches context id");

  couchbase::core::operations::search_request rl_req{};
  rl_req.index_name = "test-index";
  rl_req.query = couchbase::core::json_string{ R"({"match_all":{}})" };
  rl_req.timeout = 2s;
  auto rl_resp = fix.execute(std::move(rl_req));
  assert_true(rl_resp.has_value(), "rate-limited search completes");
  assert_eq(rl_resp->ctx.ec,
            couchbase::errc::common::rate_limited,
            "rate-limited search 429 returns rate_limited");
  assert_eq(rl_resp->ctx.retry_attempts, std::size_t{ 0 }, "rate-limited search does not retry");

  couchbase::core::operations::search_request stall_req{};
  stall_req.index_name = "test-index";
  stall_req.query = couchbase::core::json_string{ R"({"match_all":{}})" };
  stall_req.timeout = scaled_budget(120ms);
  auto stall_resp = fix.execute(std::move(stall_req));
  assert_true(stall_resp.has_value(), "stalled search completes on timeout");
  assert_eq(stall_resp->ctx.ec,
            couchbase::errc::common::unambiguous_timeout,
            "search timeout reports unambiguous_timeout");

  server.stop();
}

void
transport_connect_refused_and_eof_in_flight_retry_semantics([[maybe_unused]] context& ctx)
{
  // Part A: Connect refused on node 1 fails over to node 2 under best_effort, fails fast under
  // fail_fast.
  {
    // Grab an ephemeral port and close the acceptor so connections to it are refused immediately.
    asio::io_context probe_io;
    asio::ip::tcp::acceptor closed_acceptor(
      probe_io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 });
    const auto dead_port = closed_acceptor.local_endpoint().port();
    closed_acceptor.close();

    scripted_http_server live_server({
      { 200,
        "OK",
        R"({"requestID":"r1","clientContextID":"c1","status":"success","results":[1]})" },
    });

    retry_fixture fix{ { dead_port }, couchbase::make_best_effort_retry_strategy() };

    // Sticky to dead_port with fail_fast must fail on connect refusal without retrying or timing
    // out.
    couchbase::core::operations::query_request ff_req{};
    ff_req.statement = "SELECT 1";
    ff_req.send_to_node = fmt::format("127.0.0.1:{}", dead_port);
    ff_req.retry_strategy = couchbase::make_fail_fast_retry_strategy();
    ff_req.timeout = 10s;
    auto ff_resp = fix.execute(std::move(ff_req));
    assert_true(ff_resp.has_value(), "fail_fast refused connect completes");
    assert_true(static_cast<bool>(ff_resp->ctx.ec), "fail_fast returns connect error");
    assert_ne(ff_resp->ctx.ec,
              std::error_code{ couchbase::errc::common::ambiguous_timeout },
              "fail_fast refused connect does not report ambiguous_timeout");
    assert_ne(ff_resp->ctx.ec,
              std::error_code{ couchbase::errc::common::unambiguous_timeout },
              "fail_fast refused connect does not report unambiguous_timeout");
    assert_eq(ff_resp->ctx.retry_attempts, std::size_t{ 0 }, "fail_fast records 0 connect retries");

    // Unpinned request starts on dead_port (sole node in initial config); on the first retry
    // decision, live_server joins the topology so failover is deterministic on every run.
    auto failover_strategy = std::make_shared<recording_retry_strategy>(
      [&fix, dead_port, live_port = live_server.port()](const couchbase::retry_request& r,
                                                        couchbase::retry_reason) {
        if (r.retry_attempts() == 0) {
          fix.update_ports({ dead_port, live_port }, 2);
        }
        return couchbase::retry_action{ 1ms };
      });
    couchbase::core::operations::query_request be_req{};
    be_req.statement = "SELECT 1";
    be_req.client_context_id = "c1";
    be_req.retry_strategy = failover_strategy;
    be_req.timeout = 10s;
    auto be_resp = fix.execute(std::move(be_req));
    assert_true(be_resp.has_value(), "best_effort connect failover completes");
    assert_success(be_resp->ctx.ec, "best_effort reaches live node");
    assert_true(be_resp->ctx.retry_attempts >= 1,
                "unpinned request retried at least once after dead_port connect refusal");
    assert_true(be_resp->ctx.retry_reasons.count(couchbase::retry_reason::socket_not_available) ==
                  1,
                "connect failover records socket_not_available");
    live_server.stop();
  }

  // Part B: EOF after request written -> retries idempotent (readonly=true), fails non-idempotent
  // (readonly=false).
  {
    scripted_http_server server({
      { 200, "OK", "", "application/json", /* stall */ false, /* drop_after_request */ true },
      { 200,
        "OK",
        R"({"requestID":"r2","clientContextID":"ro-1","status":"success","results":[42]})" },
      { 200, "OK", "", "application/json", /* stall */ false, /* drop_after_request */ true },
    });

    retry_fixture fix{ { server.port() }, couchbase::make_best_effort_retry_strategy() };

    couchbase::core::operations::query_request ro_req{};
    ro_req.statement = "SELECT 42";
    ro_req.readonly = true;
    ro_req.client_context_id = "ro-1";
    ro_req.timeout = 2s;
    auto ro_resp = fix.execute(std::move(ro_req));
    assert_true(ro_resp.has_value(), "readonly EOF query completes");
    assert_success(ro_resp->ctx.ec, "readonly query retries socket_closed_while_in_flight");
    assert_eq(ro_resp->ctx.retry_attempts, std::size_t{ 1 }, "readonly EOF records 1 retry");
    assert_true(
      ro_resp->ctx.retry_reasons.count(couchbase::retry_reason::socket_closed_while_in_flight) == 1,
      "readonly EOF records socket_closed_while_in_flight");

    couchbase::core::operations::query_request rw_req{};
    rw_req.statement = "UPDATE default SET a = 1";
    rw_req.readonly = false;
    rw_req.client_context_id = "rw-1";
    rw_req.timeout = 2s;
    auto rw_resp = fix.execute(std::move(rw_req));
    assert_true(rw_resp.has_value(), "non-readonly EOF query completes");
    assert_true(static_cast<bool>(rw_resp->ctx.ec),
                "non-readonly query does not retry socket_closed_while_in_flight");
    assert_eq(rw_resp->ctx.retry_attempts, std::size_t{ 0 }, "non-readonly EOF records 0 retries");
    assert_eq(server.received_bodies().size(),
              std::size_t{ 3 },
              "server received 2 requests for readonly and only 1 for non-readonly");

    server.stop();
  }

  // Part C: Reused keep-alive session stopped before write resets current_request_written() so
  // non-idempotent callers classify it as socket_not_available.
  {
    scripted_http_server server({
      { 200,
        "OK",
        R"({"requestID":"r1","clientContextID":"ka-1","status":"success","results":[1]})" },
    });
    retry_fixture fix{ { server.port() }, couchbase::make_best_effort_retry_strategy() };

    couchbase::core::operations::query_request first_req{};
    first_req.statement = "SELECT 1";
    first_req.client_context_id = "ka-1";
    first_req.timeout = 2s;
    auto first_resp = fix.execute(std::move(first_req));
    assert_true(first_resp.has_value(), "first keep-alive query completes");
    assert_success(first_resp->ctx.ec, "first keep-alive query succeeds");

    auto [ec, session] = fix.manager->check_out(couchbase::core::service_type::query, {});
    assert_success(ec, "idle keep-alive session checked out");
    assert_true(session != nullptr, "reused session is non-null");
    assert_true(session->current_request_written(), "session recorded previous write");

    session->stop("simulated peer close");
    couchbase::core::io::http_request second_http_req{};
    second_http_req.type = couchbase::core::service_type::query;
    second_http_req.method = "POST";
    second_http_req.path = "/query/service";
    std::error_code second_ec{};
    session->write_and_subscribe(second_http_req,
                                 [&](std::error_code write_ec, couchbase::core::io::http_response) {
                                   second_ec = write_ec;
                                 });
    assert_eq(second_ec,
              couchbase::errc::common::request_canceled,
              "stopped session rejects new write immediately");
    assert_false(session->current_request_written(),
                 "stopped reused session clears stale current_request_written flag");

    server.stop();
  }
}

void
backoff_capping_deadline_shrinking_and_session_release([[maybe_unused]] context& ctx)
{
  const std::string retryable_503 =
    R"({"requestID":"r1","clientContextID":"c1","status":"errors","errors":[{"code":5000,"msg":"transient","retry":true}]})";

  // 1. milliseconds::max() backoff caps to deadline without overflow.
  {
    scripted_http_server server({
      { 503, "Service Unavailable", retryable_503 },
    });
    retry_fixture fix{ { server.port() } };
    auto max_delay = std::make_shared<recording_retry_strategy>(
      [](const couchbase::retry_request&, couchbase::retry_reason) {
        return couchbase::retry_action{ std::chrono::milliseconds::max() };
      });

    couchbase::core::operations::query_request req{};
    req.statement = "SELECT 1";
    req.readonly = true;
    req.retry_strategy = max_delay;
    req.timeout = scaled_budget(120ms);
    auto resp = fix.execute(std::move(req));
    assert_true(resp.has_value(), "max-delay backoff completes at deadline");
    assert_eq(resp->ctx.ec,
              couchbase::errc::common::unambiguous_timeout,
              "max-delay backoff times out cleanly");
    assert_eq(resp->ctx.retry_attempts, std::size_t{ 1 }, "capped wait recorded 1 attempt");
    server.stop();
  }

  // 2. Negative duration (clamped to 0ms) retries immediately via asio::defer and succeeds.
  {
    scripted_http_server server({
      { 503, "Service Unavailable", retryable_503 },
      { 200,
        "OK",
        R"({"requestID":"r2","clientContextID":"c1","status":"success","results":[1]})" },
    });
    retry_fixture fix{ { server.port() } };
    auto zero_delay = std::make_shared<recording_retry_strategy>(
      [](const couchbase::retry_request&, couchbase::retry_reason) {
        return couchbase::retry_action{ -1ms };
      });

    couchbase::core::operations::query_request req{};
    req.statement = "SELECT 1";
    req.retry_strategy = zero_delay;
    req.timeout = 2s;
    auto resp = fix.execute(std::move(req));
    assert_true(resp.has_value(), "clamped zero-delay backoff completes");
    assert_success(resp->ctx.ec, "clamped zero-delay backoff retries via defer and succeeds");
    assert_eq(resp->ctx.retry_attempts, std::size_t{ 1 }, "clamped zero-delay recorded 1 retry");
    server.stop();
  }

  // 3. Server JSON timeout shrinks on attempt 2, AND keep-alive session is released during backoff
  // sleep so another query reuses the same single TCP connection.
  {
    scripted_http_server server({
      // Query A attempt 1 -> 503 triggers 200ms backoff.
      { 503, "Service Unavailable", retryable_503 },
      // Query B arrives while Query A sleeps in backoff, reusing Query A's idle connection.
      { 200,
        "OK",
        R"({"requestID":"rb","clientContextID":"cb","status":"success","results":[2]})" },
      // Query A attempt 2 -> succeeds on the same connection with a smaller "timeout" field.
      { 200,
        "OK",
        R"({"requestID":"ra","clientContextID":"ca","status":"success","results":[1]})" },
    });
    retry_fixture fix{ { server.port() } };

    const auto backoff = std::min(scaled_budget(200ms), std::chrono::milliseconds{ 1500 });
    auto backoff_started = std::make_shared<std::promise<void>>();
    auto backoff_started_fut = backoff_started->get_future();
    auto slow_strategy = std::make_shared<recording_retry_strategy>(
      [backoff_started, backoff](const couchbase::retry_request& r, couchbase::retry_reason) {
        if (r.retry_attempts() == 0) {
          backoff_started->set_value();
        }
        return couchbase::retry_action{ backoff };
      });

    auto a_done = std::make_shared<std::promise<couchbase::core::operations::query_response>>();
    auto a_fut = a_done->get_future();
    couchbase::core::operations::query_request req_a{};
    req_a.statement = "SELECT 'a'";
    req_a.client_context_id = "ca";
    req_a.retry_strategy = slow_strategy;
    req_a.timeout = scaled_budget(5s);
    asio::post(fix.io, [&fix, req_a = std::move(req_a), a_done]() mutable {
      fix.manager->execute(std::move(req_a),
                           [a_done](couchbase::core::operations::query_response resp) {
                             a_done->set_value(std::move(resp));
                           });
    });

    assert_true(backoff_started_fut.wait_for(patience()) == std::future_status::ready,
                "Query A entered retry backoff");
    // Drain one turn on the single-threaded io_context so release_session_for_retry() finishes
    // checking the session back into idle_sessions_ before Query B checks out.
    std::promise<void> released;
    auto released_fut = released.get_future();
    asio::post(fix.io, [&released]() {
      released.set_value();
    });
    assert_true(released_fut.wait_for(patience()) == std::future_status::ready,
                "Query A returned its keep-alive session to the idle pool");

    couchbase::core::operations::query_request req_b{};
    req_b.statement = "SELECT 'b'";
    req_b.client_context_id = "cb";
    req_b.timeout = scaled_budget(5s);
    auto resp_b = fix.execute(std::move(req_b));
    assert_true(resp_b.has_value(), "Query B completed while Query A slept in backoff");
    assert_success(resp_b->ctx.ec, "Query B succeeded");

    assert_true(a_fut.wait_for(patience()) == std::future_status::ready, "Query A completed");
    auto resp_a = a_fut.get();
    assert_success(resp_a.ctx.ec, "Query A succeeded on attempt 2");

    assert_eq(server.accepted_connections(),
              std::size_t{ 1 },
              "keep-alive session returned to idle during backoff and served Query B + retry");

    const auto bodies = server.received_bodies();
    assert_eq(bodies.size(),
              std::size_t{ 3 },
              "server saw Query A attempt 1, Query B, and Query A attempt 2");
    const auto parse_timeout_ms = [](const std::string& body) -> long long {
      const auto json = couchbase::core::utils::json::parse(body);
      const auto& t = json.at("timeout").get_string();
      return std::stoll(t.substr(0, t.size() - 2));
    };
    const auto t1 = parse_timeout_ms(bodies[0]);
    const auto t2 = parse_timeout_ms(bodies[2]);
    assert_true(t2 < t1,
                fmt::format("retry timeout shrank from {}ms to {}ms after backoff", t1, t2));

    server.stop();
  }
}

void
close_cancels_long_backoff_and_drains_concurrent_wakeups_on_multithreaded_io(
  [[maybe_unused]] context& ctx)
{
  const std::string retryable_503 =
    R"({"requestID":"r1","clientContextID":"c1","status":"errors","errors":[{"code":5000,"msg":"transient","retry":true}]})";

  // 1. close() cancels a 10s backoff immediately.
  {
    scripted_http_server server({
      { 503, "Service Unavailable", retryable_503 },
    });
    retry_fixture fix{ { server.port() },
                       couchbase::make_best_effort_retry_strategy(),
                       true,
                       /* thread_count */ 4 };

    auto backoff_entered = std::make_shared<std::promise<void>>();
    auto backoff_fut = backoff_entered->get_future();
    auto long_backoff = std::make_shared<recording_retry_strategy>(
      [backoff_entered](const couchbase::retry_request& r, couchbase::retry_reason) {
        if (r.retry_attempts() == 0) {
          backoff_entered->set_value();
        }
        return couchbase::retry_action{ 10s };
      });

    auto done = std::make_shared<std::promise<couchbase::core::operations::query_response>>();
    auto done_fut = done->get_future();
    couchbase::core::operations::query_request req{};
    req.statement = "SELECT 1";
    req.retry_strategy = long_backoff;
    req.timeout = 20s;
    asio::post(fix.io, [&fix, req = std::move(req), done]() mutable {
      fix.manager->execute(std::move(req),
                           [done](couchbase::core::operations::query_response resp) {
                             done->set_value(std::move(resp));
                           });
    });

    assert_true(backoff_fut.wait_for(patience()) == std::future_status::ready,
                "query entered 10s backoff");
    std::this_thread::sleep_for(20ms);

    const auto close_start = std::chrono::steady_clock::now();
    fix.close_manager();
    const auto close_elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - close_start);

    assert_true(close_elapsed < scaled_budget(2s),
                "close() completed promptly without waiting for 10s backoff");
    assert_true(done_fut.wait_for(patience()) == std::future_status::ready,
                "waiting query completed on close");
    const auto resp = done_fut.get();
    assert_eq(resp.ctx.ec,
              couchbase::errc::common::request_canceled,
              "closed backoff reports request_canceled");

    couchbase::core::diag::diagnostics_result diag{};
    fix.manager->export_diag_info(diag);
    assert_true(diag.services[couchbase::core::service_type::query].empty(),
                "zero sessions remain after close()");
    server.stop();
  }

  // 2. Multi-threaded race between rapid 0ms/1ms retry wakeups and close(): zero leaked sessions.
  {
    scripted_http_server server([retryable_503](std::size_t, const std::string&) {
      return scripted_reply{ 503, "Service Unavailable", retryable_503 };
    });

    for (int iter = 0; iter < 15; ++iter) {
      retry_fixture fix{ { server.port() },
                         couchbase::make_best_effort_retry_strategy(),
                         true,
                         /* thread_count */ 4 };
      constexpr int ops = 4;
      auto remaining = std::make_shared<std::atomic<int>>(ops);
      auto all_done = std::make_shared<std::promise<void>>();
      auto all_done_fut = all_done->get_future();
      auto first_retry = std::make_shared<std::atomic<bool>>(false);
      auto first_retry_p = std::make_shared<std::promise<void>>();
      auto first_retry_fut = first_retry_p->get_future();
      auto rapid = std::make_shared<recording_retry_strategy>(
        [iter, first_retry, first_retry_p](const couchbase::retry_request&,
                                           couchbase::retry_reason) {
          if (!first_retry->exchange(true, std::memory_order_acq_rel)) {
            first_retry_p->set_value();
          }
          return couchbase::retry_action{ (iter % 2 == 0) ? -1ms : 1ms };
        });

      for (int j = 0; j < ops; ++j) {
        couchbase::core::operations::query_request req{};
        req.statement = "SELECT 1";
        req.retry_strategy = rapid;
        req.timeout = scaled_budget(5s);
        fix.manager->execute(std::move(req),
                             [remaining, all_done](couchbase::core::operations::query_response) {
                               if (remaining->fetch_sub(1) == 1) {
                                 all_done->set_value();
                               }
                             });
      }

      assert_true(first_retry_fut.wait_for(patience()) == std::future_status::ready,
                  "retry loop started before close()");
      fix.close_manager();
      assert_true(all_done_fut.wait_for(patience()) == std::future_status::ready,
                  "all racing retry operations completed on close()");

      couchbase::core::diag::diagnostics_result diag{};
      fix.manager->export_diag_info(diag);
      assert_true(diag.services[couchbase::core::service_type::query].empty(),
                  "close() left zero leaked sessions after concurrent retry wakeups");
    }
    server.stop();
  }
}

void
observability_stats_collector_and_single_meter_recording([[maybe_unused]] context& ctx)
{
  const std::string retryable_503 =
    R"({"requestID":"r1","clientContextID":"obs-1","status":"errors","errors":[{"code":5000,"msg":"transient","retry":true}]})";
  scripted_http_server server({
    { 503, "Service Unavailable", retryable_503 },
    { 503, "Service Unavailable", retryable_503 },
    { 200,
      "OK",
      R"({"requestID":"r2","clientContextID":"obs-1","status":"success","results":[1]})" },
  });

  retry_fixture fix{ { server.port() }, couchbase::make_best_effort_retry_strategy() };

  std::mutex stats_mutex{};
  std::vector<couchbase::core::stats::interval_stats> emitted{};
  couchbase::periodic_stats_options::built stats_opts{};
  stats_opts.mode = couchbase::periodic_stats_mode::log;
  stats_opts.interval = 60s;
  stats_opts.sub_windows = 1;
  couchbase::core::stats::collector_hooks hooks{};
  hooks.emit = [&stats_mutex, &emitted](const couchbase::core::stats::interval_stats& interval) {
    const std::scoped_lock lock(stats_mutex);
    emitted.push_back(interval);
  };
  auto collector = std::make_shared<couchbase::core::stats::periodic_stats_collector>(
    fix.io, "client-id", stats_opts, std::move(hooks));
  collector->start();
  const auto stop_collector = gsl::finally([collector]() {
    collector->stop();
  });
  fix.manager->set_stats_collector(collector);

  auto custom = std::make_shared<recording_retry_strategy>(
    [](const couchbase::retry_request&, couchbase::retry_reason) {
      return couchbase::retry_action{ 1ms };
    });

  couchbase::core::operations::query_request req{};
  req.statement = "SELECT 1";
  req.client_context_id = "obs-1";
  req.retry_strategy = custom;
  req.timeout = 2s;
  auto resp = fix.execute(std::move(req));
  assert_true(resp.has_value(), "observed query completes");
  assert_success(resp->ctx.ec, "observed query succeeds after two retries");

  collector->stop();

  // Periodic stats collector recorded exactly 2 retries under service_response_code_indicated.
  {
    const std::scoped_lock lock(stats_mutex);
    assert_false(emitted.empty(), "stats collector emitted final interval on stop");
    std::uint64_t total_retries = 0;
    const auto expected_name = couchbase::core::stats::retry_reason_name(
      couchbase::retry_reason::service_response_code_indicated);
    for (const auto& interval : emitted) {
      if (const auto it = interval.total.retries.find(expected_name);
          it != interval.total.retries.end()) {
        total_retries += it->second;
      }
    }
    assert_eq(total_retries,
              std::uint64_t{ 2 },
              "stats collector counted both HTTP retries under service_response_code_indicated");
  }

  // App telemetry counts one total operation across all 3 HTTP dispatches.
  const auto report = generate_report_text(*fix.app_telemetry);
  assert_eq(series_value(report, "sdk_query_r_total"),
            std::optional<std::uint64_t>{ 1 },
            "app telemetry counts one total query across retries");

  // Dispatch spans: 3 (initial + 2 retries).
  const auto spans = fix.tracer->spans();
  std::size_t dispatch_spans = 0;
  std::size_t op_spans = 0;
  for (const auto& span : spans) {
    if (span->name() == "dispatch_to_server") {
      ++dispatch_spans;
      assert_eq(span->end_count(), std::size_t{ 1 }, "each dispatch span ends once");
    } else if (span->name() == "query") {
      ++op_spans;
      assert_eq(span->end_count(), std::size_t{ 1 }, "operation span ends once");
      assert_eq(span->uint_tag("couchbase.retries"),
                std::optional<std::uint64_t>{ 2 },
                "operation span tags couchbase.retries=2");
    }
  }
  assert_eq(dispatch_spans, std::size_t{ 3 }, "three dispatch spans emitted for 2 retries");
#ifdef COUCHBASE_CXX_CLIENT_CREATE_OPERATION_SPAN_IN_CORE
  assert_eq(op_spans, std::size_t{ 1 }, "one core operation span emitted");
  assert_eq(fix.meter->record_count(),
            std::size_t{ 1 },
            "core meter records exactly one value across retries");
#else
  (void)op_spans;
#endif

  server.stop();
}

void
row_callback_mid_body_disconnect_and_retry_preservation([[maybe_unused]] context& ctx)
{
  const std::string retryable_503 =
    R"({"requestID":"r1","clientContextID":"rc-1","status":"errors","errors":[{"code":5000,"msg":"temp","retry":true}]})";

  // 1. Mid-body TCP close after row_callback receives a row must not retry or duplicate rows.
  {
    const std::string partial_body = R"({"requestID":"r1","results":[{"n":1},)";
    scripted_http_server server({
      { 200, "OK", partial_body, "application/json", false, false, partial_body.size() + 64 },
      { 200, "OK", R"({"requestID":"r2","status":"success","results":[{"n":1},{"n":2}]})" },
    });
    retry_fixture fix{ { server.port() }, couchbase::make_best_effort_retry_strategy() };

    std::vector<std::string> rows{};
    couchbase::core::operations::query_request req{};
    req.statement = "SELECT 1";
    req.readonly = true;
    req.client_context_id = "rc-mid-eof";
    req.timeout = scaled_budget(2s);
    req.row_callback = [&rows](std::string&& row) {
      rows.push_back(std::move(row));
      return couchbase::core::utils::json::stream_control::next_row;
    };
    auto resp = fix.execute(std::move(req));
    assert_true(resp.has_value(), "truncated row_callback query completes");
    assert_true(static_cast<bool>(resp->ctx.ec), "truncated row_callback query fails");
    assert_eq(resp->ctx.retry_attempts, std::size_t{ 0 }, "truncated response does not retry");
    assert_eq(rows.size(), std::size_t{ 1 }, "row_callback received row once without replay");
    assert_eq(server.received_bodies().size(), std::size_t{ 1 }, "server saw only one attempt");
    server.stop();
  }

  // 2. HTTP 200 malformed JSON with row_callback (0 rows parsed) reports parsing_failure and does
  // not retry as socket_closed_while_in_flight.
  {
    scripted_http_server server({
      { 200, "OK", "{invalid" },
      { 200, "OK", R"({"requestID":"r2","status":"success","results":[{"n":1}]})" },
    });
    retry_fixture fix{ { server.port() }, couchbase::make_best_effort_retry_strategy() };

    std::size_t delivered = 0;
    couchbase::core::operations::query_request req{};
    req.statement = "SELECT 1";
    req.readonly = true;
    req.timeout = scaled_budget(2s);
    req.row_callback = [&delivered](std::string&&) {
      ++delivered;
      return couchbase::core::utils::json::stream_control::next_row;
    };
    auto resp = fix.execute(std::move(req));
    assert_true(resp.has_value(), "malformed 200 row_callback query completes");
    assert_true(static_cast<bool>(resp->ctx.ec), "malformed 200 fails");
    assert_eq(resp->ctx.retry_attempts, std::size_t{ 0 }, "malformed 200 does not retry");
    assert_eq(delivered, std::size_t{ 0 }, "no rows delivered from malformed JSON");
    assert_eq(server.received_bodies().size(), std::size_t{ 1 }, "server saw only one attempt");
    server.stop();
  }

  // 3. Retryable 503 with 0 rows preserves row_callback on Query and Analytics retries.
  {
    scripted_http_server server({
      { 503, "Service Unavailable", retryable_503 },
      { 200,
        "OK",
        R"({"requestID":"r2","status":"success","results":[{"n":1},{"n":2}]})",
        "application/json",
        false,
        false,
        std::nullopt,
        /* keep_alive */ false },
      { 503,
        "Service Unavailable",
        R"({"requestID":"a1","status":"errors","errors":[{"code":23000,"msg":"temp"}]})" },
      { 200, "OK", R"({"requestID":"a2","status":"success","results":[{"a":1},{"a":2}]})" },
    });
    retry_fixture fix{ { server.port() }, couchbase::make_best_effort_retry_strategy() };
    auto fast = std::make_shared<recording_retry_strategy>(
      [](const couchbase::retry_request&, couchbase::retry_reason) {
        return couchbase::retry_action{ 1ms };
      });

    std::vector<std::string> q_rows{};
    couchbase::core::operations::query_request q_req{};
    q_req.statement = "SELECT 1";
    q_req.retry_strategy = fast;
    q_req.timeout = scaled_budget(2s);
    q_req.row_callback = [&q_rows](std::string&& row) {
      q_rows.push_back(std::move(row));
      return couchbase::core::utils::json::stream_control::next_row;
    };
    auto q_resp = fix.execute(std::move(q_req));
    assert_true(q_resp.has_value(), "query with row_callback completes");
    assert_success(q_resp->ctx.ec, "query with row_callback succeeds on retry");
    assert_eq(q_resp->ctx.retry_attempts, std::size_t{ 1 }, "query retried once");
    assert_eq(q_rows.size(), std::size_t{ 2 }, "query row_callback received both rows on retry");

    std::vector<std::string> a_rows{};
    couchbase::core::operations::analytics_request a_req{};
    a_req.statement = "SELECT 1";
    a_req.retry_strategy = fast;
    a_req.timeout = scaled_budget(2s);
    a_req.row_callback = [&a_rows](std::string&& row) {
      a_rows.push_back(std::move(row));
      return couchbase::core::utils::json::stream_control::next_row;
    };
    auto a_resp = fix.execute(std::move(a_req));
    assert_true(a_resp.has_value(), "analytics with row_callback completes");
    assert_success(a_resp->ctx.ec, "analytics with row_callback succeeds on retry");
    assert_eq(a_resp->ctx.retry_attempts, std::size_t{ 1 }, "analytics retried once");
    assert_eq(
      a_rows.size(), std::size_t{ 2 }, "analytics row_callback received both rows on retry");
    server.stop();
  }
}

void
adhoc_4040_unpinned_service_not_available_and_multithreaded_zero_ms_retry(
  [[maybe_unused]] context& ctx)
{
  // 1. adhoc=true query receiving 4040 does not retry under best_effort.
  {
    scripted_http_server server({
      { 500,
        "Internal Server Error",
        R"({"requestID":"r1","status":"errors","errors":[{"code":4040,"msg":"missing plan"}]})" },
    });
    retry_fixture fix{ { server.port() }, couchbase::make_best_effort_retry_strategy() };

    couchbase::core::operations::query_request req{};
    req.statement = "EXECUTE missing_plan";
    req.adhoc = true;
    req.timeout = scaled_budget(2s);
    auto resp = fix.execute(std::move(req));
    assert_true(resp.has_value(), "adhoc 4040 query completes");
    assert_eq(resp->ctx.ec,
              couchbase::errc::query::prepared_statement_failure,
              "adhoc 4040 maps to prepared_statement_failure");
    assert_eq(resp->ctx.retry_attempts, std::size_t{ 0 }, "adhoc 4040 does not retry");
    server.stop();
  }

  // 2. Unpinned retry wakeup seeing service_not_available consults retry_strategy and succeeds
  // once a query node returns to the topology.
  {
    scripted_http_server server({
      { 503,
        "Service Unavailable",
        R"({"requestID":"r1","status":"errors","errors":[{"code":5000,"msg":"temp","retry":true}]})" },
      { 200, "OK", R"({"requestID":"r2","status":"success","results":[1]})" },
    });
    retry_fixture fix{ { server.port() }, couchbase::make_best_effort_retry_strategy() };

    auto strategy = std::make_shared<recording_retry_strategy>(
      [&fix, port = server.port()](const couchbase::retry_request&,
                                   couchbase::retry_reason reason) {
        if (reason == couchbase::retry_reason::service_response_code_indicated) {
          // Temporarily remove all query nodes before attempt 2 checks out.
          fix.update_ports({}, 2);
        } else if (reason == couchbase::retry_reason::service_not_available) {
          // Restore the query node before attempt 3 checks out.
          fix.update_ports({ port }, 3);
        }
        return couchbase::retry_action{ 1ms };
      });

    couchbase::core::operations::query_request req{};
    req.statement = "SELECT 1";
    req.retry_strategy = strategy;
    req.timeout = scaled_budget(2s);
    auto resp = fix.execute(std::move(req));
    assert_true(resp.has_value(), "transient service_not_available query completes");
    assert_success(resp->ctx.ec, "query succeeds once node returns");
    assert_eq(resp->ctx.retry_attempts, std::size_t{ 2 }, "recorded response + checkout retries");
    assert_true(resp->ctx.retry_reasons.count(couchbase::retry_reason::service_not_available) == 1,
                "recorded service_not_available retry reason");
    server.stop();
  }

  // 3. Multi-threaded 0ms defer retries on immediate peer drop exercise encoded copy safety and
  // lock-free cancel_current_response callbacks under TSan.
  {
    scripted_http_server server([](std::size_t n, const std::string&) {
      if (n % 2 == 0) {
        return scripted_reply{ 200, "OK", "", "application/json", false, true };
      }
      return scripted_reply{
        200,
        "OK",
        R"({"requestID":"r","status":"success","results":[1]})",
        "application/json",
        false,
        false,
        std::nullopt,
        /* keep_alive */ false,
      };
    });
    retry_fixture fix{ { server.port() },
                       couchbase::make_best_effort_retry_strategy(),
                       true,
                       /* thread_count */ 4 };
    auto zero_delay = std::make_shared<recording_retry_strategy>(
      [](const couchbase::retry_request&, couchbase::retry_reason) {
        return couchbase::retry_action{ -1ms };
      });

    constexpr int ops = 8;
    std::vector<std::future<couchbase::core::operations::query_response>> futs{};
    futs.reserve(ops);
    for (int i = 0; i < ops; ++i) {
      auto p = std::make_shared<std::promise<couchbase::core::operations::query_response>>();
      futs.push_back(p->get_future());
      couchbase::core::operations::query_request req{};
      req.statement = "SELECT 1";
      req.readonly = true;
      req.client_context_id = fmt::format("mt-{}", i);
      req.retry_strategy = zero_delay;
      req.timeout = scaled_budget(5s);
      fix.manager->execute(std::move(req), [p](couchbase::core::operations::query_response resp) {
        p->set_value(std::move(resp));
      });
    }
    for (auto& fut : futs) {
      assert_true(fut.wait_for(patience()) == std::future_status::ready,
                  "multi-threaded 0ms retry query completed");
      const auto resp = fut.get();
      assert_success(resp.ctx.ec, "multi-threaded 0ms retry query succeeded");
    }
    server.stop();
  }
}

void
non_idempotent_timeout_ambiguity_and_zero_retry_span_tag([[maybe_unused]] context& ctx)
{
  // 1. Non-idempotent query expiring before any bytes are written reports unambiguous_timeout.
  {
    asio::io_context tmp_io;
    asio::ip::tcp::acceptor closed_acceptor(
      tmp_io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 });
    const auto dead_port = closed_acceptor.local_endpoint().port();
    closed_acceptor.close();
    retry_fixture fix{ { dead_port }, couchbase::make_best_effort_retry_strategy() };
    auto long_delay = std::make_shared<recording_retry_strategy>(
      [](const couchbase::retry_request&, couchbase::retry_reason) {
        return couchbase::retry_action{ 5s };
      });
    couchbase::core::operations::query_request req{};
    req.statement = "INSERT INTO b VALUES ('k', {})";
    req.readonly = false;
    req.retry_strategy = long_delay;
    req.timeout = scaled_budget(150ms);
    auto resp = fix.execute(std::move(req));
    assert_true(resp.has_value(), "pre-dispatch mutating timeout completes");
    assert_eq(resp->ctx.ec,
              couchbase::errc::common::unambiguous_timeout,
              "mutating query expiring before dispatch reports unambiguous_timeout");
  }

  // 2. Non-idempotent query expiring after dispatch reports ambiguous_timeout; clean zero-retry
  // query tags couchbase.retries=0 on core operation spans.
  {
    scripted_http_server server({
      { 200, "OK", "", "application/json", /* stall */ true },
      { 200, "OK", R"({"requestID":"r0","status":"success","results":[1]})" },
    });
    retry_fixture fix{ { server.port() }, couchbase::make_fail_fast_retry_strategy() };

    couchbase::core::operations::query_request stalled{};
    stalled.statement = "INSERT INTO b VALUES ('k2', {})";
    stalled.readonly = false;
    stalled.timeout = scaled_budget(150ms);
    auto stalled_resp = fix.execute(std::move(stalled));
    assert_true(stalled_resp.has_value(), "post-dispatch mutating timeout completes");
    assert_eq(stalled_resp->ctx.ec,
              couchbase::errc::common::ambiguous_timeout,
              "mutating query expiring after dispatch reports ambiguous_timeout");

    couchbase::core::operations::query_request clean{};
    clean.statement = "SELECT 1";
    clean.timeout = scaled_budget(2s);
    auto clean_resp = fix.execute(std::move(clean));
    assert_true(clean_resp.has_value(), "zero-retry query completes");
    assert_success(clean_resp->ctx.ec, "zero-retry query succeeds");
#ifdef COUCHBASE_CXX_CLIENT_CREATE_OPERATION_SPAN_IN_CORE
    bool saw_zero_retry_span = false;
    for (const auto& span : fix.tracer->spans()) {
      if (span->name() == "query" &&
          span->uint_tag("couchbase.retries") == std::optional<std::uint64_t>{ 0 }) {
        saw_zero_retry_span = true;
      }
    }
    assert_true(saw_zero_retry_span, "core operation span emits couchbase.retries=0");
#endif
    server.stop();
  }
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(per_operation_strategy_precedence_for_query), {}, timeout::network },
      { CASE(query_retry_and_exclusion_codes), {}, timeout::network },
      { CASE(prepared_query_eviction_respects_strategy_while_prepare_continuation_bypasses),
        {},
        timeout::network },
      { CASE(analytics_retries_transient_codes_and_empty_503), {}, timeout::network },
      { CASE(search_retries_http_429_and_reports_unambiguous_timeout), {}, timeout::network },
      { CASE(transport_connect_refused_and_eof_in_flight_retry_semantics), {}, timeout::network },
      { CASE(backoff_capping_deadline_shrinking_and_session_release), {}, timeout::network },
      { CASE(close_cancels_long_backoff_and_drains_concurrent_wakeups_on_multithreaded_io),
        {},
        timeout::network },
      { CASE(observability_stats_collector_and_single_meter_recording), {}, timeout::network },
      { CASE(row_callback_mid_body_disconnect_and_retry_preservation), {}, timeout::network },
      { CASE(adhoc_4040_unpinned_service_not_available_and_multithreaded_zero_ms_retry),
        {},
        timeout::network },
      { CASE(non_idempotent_timeout_ambiguity_and_zero_retry_span_tag), {}, timeout::network },
    },
  };
}

} // namespace couchbase::test
