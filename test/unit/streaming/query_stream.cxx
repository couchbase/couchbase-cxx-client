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

#include "framework/context.hxx"
#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "core/app_telemetry_meter.hxx"
#include "core/cluster.hxx"
#include "core/cluster_label_listener.hxx"
#include "core/cluster_options.hxx"
#include "core/core_sdk_shim.hxx"
#include "core/free_form_http_request.hxx"
#include "core/http_component.hxx"
#include "core/impl/internal_query_stream_result.hxx"
#include "core/impl/observability_recorder.hxx"
#include "core/io/http_session_manager.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/query_stream.hxx"
#include "core/query_stream_component.hxx"
#include "core/service_type.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "test_helper_streaming.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/steady_timer.hpp>
#include <tao/json/from_string.hpp>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
namespace utils = ::test::utils;

void
yields_rows_then_exposes_late_metadata([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  std::string doc = R"({"requestID":"r1","signature":{"a":"number"},)"
                    R"("results":[{"a":1},{"a":2}],"status":"success",)"
                    R"("metrics":{"resultCount":2,"resultSize":10,)"
                    R"("elapsedTime":"1ms","executionTime":"1ms"}})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::query_stream stream{ io, std::move(body) };

  std::vector<std::string> rows;
  std::error_code end_ec{ make_error_code(std::errc::operation_in_progress) };
  std::function<void()> pump = [&]() {
    stream.next_row([&](std::optional<std::string> row, std::error_code ec) {
      if (!row.has_value()) {
        end_ec = ec;
        return;
      }
      rows.push_back(*row);
      pump();
    });
  };
  std::error_code early{};
  stream.start([&](std::error_code e) {
    early = e;
    pump();
  });
  io.run();

  assert_eq(early, std::error_code{}, "starting the stream succeeds");
  assert_eq(rows.size(), std::size_t{ 2 }, "every row in the result set is delivered");
  assert_eq(end_ec, std::error_code{}, "the stream ends cleanly");
  assert_true(stream.signature().has_value(),
              "the signature is available once the body is drained");
  assert_true(stream.meta_data().has_value(), "the metadata is available once the body is drained");
  assert_eq(stream.meta_data()->status, "success", "the reported status");
}

void
surfaces_a_trailing_query_error_after_rows([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  std::string doc = R"({"requestID":"r2","results":[{"a":1}],)"
                    R"("status":"fatal","errors":[{"code":5000,"msg":"boom"}]})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::query_stream stream{ io, std::move(body) };

  int row_count = 0;
  std::error_code end_ec{};
  std::function<void()> pump = [&]() {
    stream.next_row([&](std::optional<std::string> row, std::error_code ec) {
      if (!row.has_value()) {
        end_ec = ec;
        return;
      }
      ++row_count;
      pump();
    });
  };
  stream.start([&](std::error_code) {
    pump();
  });
  io.run();

  assert_eq(row_count, 1, "the row delivered ahead of the trailer is still seen");
  assert_ne(end_ec, std::error_code{}, "the trailing error is the terminal next_row result");
}

void
cluster_exposes_a_core_query_stream_entry_point([[maybe_unused]] context& ctx)
{
  // Compile-only: the initialisation below resolves &cluster::query_stream against exactly `fn`
  // and does not compile if no overload matches. The handler receives an error context rather than
  // a bare error_code, so a streaming failure carries the same diagnostics (statement, service
  // error, endpoint) the buffered path reports.
  using fn = void (couchbase::core::cluster::*)(
    couchbase::core::operations::query_request,
    couchbase::core::utils::movable_function<void(couchbase::core::query_stream,
                                                  couchbase::core::error_context::query)>&&) const;
  [[maybe_unused]] constexpr fn entry_point = &couchbase::core::cluster::query_stream;
}

void
buffered_replay_yields_rows_and_exposes_metadata_immediately([[maybe_unused]] context& ctx)
{
  // The buffered (prepared-statement, adhoc=false) path replays already-parsed rows + metadata
  // without touching the JSON lexer. Unlike the streaming path, signature()/meta_data() are
  // available before draining.
  asio::io_context io;
  couchbase::core::operations::query_response::query_meta_data meta{};
  meta.request_id = "r-buffered";
  meta.status = "success";
  meta.signature = R"({"a":"number"})";
  const std::vector<std::string> rows{ R"({"a":1})", R"({"a":2})", R"({"a":3})" };
  couchbase::core::query_stream stream{ io, rows, meta };

  assert_true(stream.signature().has_value(), "the signature is available before draining");
  assert_true(stream.meta_data().has_value(), "the metadata is available before draining");
  assert_eq(stream.meta_data()->status, "success", "the reported status");

  std::vector<std::string> drained;
  std::error_code end_ec{ make_error_code(std::errc::operation_in_progress) };
  std::function<void()> pump = [&]() {
    stream.next_row([&](std::optional<std::string> row, std::error_code ec) {
      if (!row.has_value()) {
        end_ec = ec;
        return;
      }
      drained.push_back(*row);
      pump();
    });
  };
  pump();
  io.run();

  assert_true(drained == rows, "the buffered rows are replayed in order and verbatim");
  assert_eq(end_ec, std::error_code{}, "success metadata ends the replay cleanly");
}

void
buffered_replay_reports_request_canceled_after_cancel([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  couchbase::core::operations::query_response::query_meta_data meta{};
  meta.status = "success";
  const std::vector<std::string> rows{ R"({"a":1})", R"({"a":2})" };
  couchbase::core::query_stream stream{ io, rows, meta };

  stream.cancel();
  bool got_row = false;
  std::error_code seen{};
  stream.next_row([&](std::optional<std::string> row, std::error_code ec) {
    got_row = row.has_value();
    seen = ec;
  });
  io.run();

  assert_false(got_row, "a cancelled replay hands out no further rows");
  assert_eq(seen, couchbase::errc::common::request_canceled, "the reported terminal");
}

void
reports_a_clean_end_for_an_empty_result_set([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  std::string doc = R"({"requestID":"r3","signature":{"a":"number"},)"
                    R"("results":[],"status":"success",)"
                    R"("metrics":{"resultCount":0,"resultSize":0,)"
                    R"("elapsedTime":"1ms","executionTime":"1ms"}})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::query_stream stream{ io, std::move(body) };

  int row_count = 0;
  std::error_code end_ec{ make_error_code(std::errc::operation_in_progress) };
  bool ended = false;
  std::function<void()> pump = [&]() {
    stream.next_row([&](std::optional<std::string> row, std::error_code ec) {
      if (!row.has_value()) {
        end_ec = ec;
        ended = true;
        return;
      }
      ++row_count;
      pump();
    });
  };
  stream.start([&](std::error_code) {
    pump();
  });
  io.run();

  assert_true(ended, "the stream terminates rather than parking the consumer");
  assert_eq(row_count, 0, "an empty result set yields no rows");
  assert_eq(end_ec, std::error_code{}, "the stream ends cleanly");
  assert_true(stream.meta_data().has_value(), "the metadata is available once the body is drained");
  assert_eq(stream.meta_data()->status, "success", "the reported status");
}

void
surfaces_a_trailing_error_with_zero_rows([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  std::string doc = R"({"requestID":"r4","results":[],)"
                    R"("status":"fatal","errors":[{"code":5000,"msg":"boom"}]})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::query_stream stream{ io, std::move(body) };

  int row_count = 0;
  std::error_code end_ec{};
  std::function<void()> pump = [&]() {
    stream.next_row([&](std::optional<std::string> row, std::error_code ec) {
      if (!row.has_value()) {
        end_ec = ec;
        return;
      }
      ++row_count;
      pump();
    });
  };
  stream.start([&](std::error_code) {
    pump();
  });
  io.run();

  assert_eq(row_count, 0, "the failing statement yields no rows");
  assert_ne(end_ec, std::error_code{}, "the error trailer is surfaced with no rows to carry it");
}

void
normalizes_a_malformed_body_to_parsing_failure([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  // A valid preamble and one row, then a bare unquoted token where a value is expected: the
  // streaming lexer aborts with a streaming_json_lexer::* code. query_stream must normalize that to
  // errc::common::parsing_failure so it matches the buffered query() contract (which reports
  // parsing_failure for any body-parse failure) instead of leaking the internal lexer code.
  std::string doc = R"({"requestID":"r","results":[{"a":1},xxx],"status":"success"})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::query_stream stream{ io, std::move(body) };

  std::error_code end_ec{};
  bool ended = false;
  std::function<void()> pump = [&]() {
    stream.next_row([&](std::optional<std::string> row, std::error_code ec) {
      if (!row.has_value()) {
        end_ec = ec;
        ended = true;
        return;
      }
      pump();
    });
  };
  stream.start([&](std::error_code) {
    pump();
  });
  io.run();

  assert_true(ended, "the stream terminates rather than parking the consumer");
  assert_eq(end_ec, couchbase::errc::common::parsing_failure, "the reported terminal");
}

void
normalizes_an_oversized_row_to_parsing_failure([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  // A single row larger than the max_row_bytes ceiling trips the lexer's max_buffer abort. That
  // abort must also be normalized to parsing_failure rather than surfacing the raw
  // streaming_json_lexer code.
  std::string big(std::size_t{ 64 } * 1024, 'X');
  std::string doc = R"({"results":[{"p":")" + big + R"("}],"status":"success"})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::row_streamer_options opts{};
  opts.max_row_bytes = std::size_t{ 4 } * 1024; // tiny ceiling so the row overflows it
  couchbase::core::query_stream stream{ io, std::move(body), opts };

  std::error_code end_ec{};
  bool ended = false;
  std::function<void()> pump = [&]() {
    stream.next_row([&](std::optional<std::string> row, std::error_code ec) {
      if (!row.has_value()) {
        end_ec = ec;
        ended = true;
        return;
      }
      pump();
    });
  };
  stream.start([&](std::error_code) {
    pump();
  });
  io.run();

  assert_true(ended, "the stream terminates rather than parking the consumer");
  assert_eq(end_ec, couchbase::errc::common::parsing_failure, "the reported terminal");
}

void
re_delivers_the_terminal_on_pulls_after_the_end([[maybe_unused]] context& ctx)
{
  // Terminal-sticky contract: once the stream has ended, every later next_row must re-deliver the
  // same terminal instead of parking forever on the drained channel.
  asio::io_context io;
  std::string doc = R"({"requestID":"r","results":[{"a":1}],"status":"success"})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::query_stream stream{ io, std::move(body) };

  int terminals = 0;
  std::function<void()> pump = [&]() {
    stream.next_row([&](std::optional<std::string> row, std::error_code) {
      if (!row.has_value()) {
        // Pull three more times after the terminal; each must resolve (not hang).
        if (++terminals < 4) {
          pump();
        }
        return;
      }
      pump();
    });
  };
  stream.start([&](std::error_code) {
    pump();
  });
  io.run();

  assert_eq(terminals, 4, "every pull after the end resolves with the terminal");
}

void
reports_no_signature_when_absent([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  std::string doc = R"({"requestID":"r5","results":[{"a":1}],"status":"success"})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::query_stream stream{ io, std::move(body) };

  bool resolved = false;
  std::function<void()> pump = [&]() {
    stream.next_row([&](std::optional<std::string> row, std::error_code) {
      if (row.has_value()) {
        pump();
      }
    });
  };
  stream.start([&](std::error_code) {
    resolved = true;
    pump();
  });
  io.run();

  assert_true(resolved, "the start handler is resolved");
  assert_false(stream.signature().has_value(), "a response with no signature key reports none");
}

void
a_mid_stream_query_terminal_error_is_reported_with_the_request_context(
  [[maybe_unused]] context& ctx)
{
  // Rows followed by a trailing error, so the terminal arrives from the stream itself. That is the
  // path which hands the failure to the caller's first observing next(), and it is the only one
  // that exercises it: cancel() publishes the terminal before next() runs, so a cancelled stream is
  // served by the idempotent re-delivery guard instead.
  asio::io_context io;
  const std::string doc = R"({"requestID":"r-ctx","results":[{"a":1}],)"
                          R"("status":"fatal","errors":[{"code":5000,"msg":"boom"}]})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::query_stream stream{ io, std::move(body) };

  std::error_code start_ec{ make_error_code(std::errc::operation_in_progress) };
  stream.start([&start_ec](std::error_code ec) {
    start_ec = ec;
  });
  io.run();
  assert_eq(start_ec, std::error_code{}, "the error is in the trailer, so starting succeeds");

  couchbase::core::error_context::query error_ctx{};
  error_ctx.statement = "SELECT a FROM x";
  error_ctx.client_context_id = "cid-1";
  error_ctx.method = "POST";
  error_ctx.path = "/query/service";
  error_ctx.hostname = "node.example";
  error_ctx.port = 8093;
  auto internal = std::make_shared<couchbase::internal_query_stream_result>(
    std::move(stream), nullptr, std::move(error_ctx));

  io.restart();
  int rows = 0;
  std::optional<couchbase::error> terminal;
  std::function<void()> pump = [&]() {
    internal->next([&](couchbase::error err, std::optional<couchbase::query_row> row) {
      if (!row.has_value()) {
        terminal = std::move(err);
        return;
      }
      ++rows;
      pump();
    });
  };
  pump();
  io.run();

  assert_eq(rows, 1, "the row delivered ahead of the trailer is still seen");
  assert_true(terminal.has_value(), "the consumer observes a terminal");
  assert_ne(terminal->ec(), std::error_code{}, "the terminal carries an error");
  // The request-side fields come from the context the handle was built with, and the service-side
  // ones from the trailer. A bare error built at the delivery site would carry neither.
  const auto reported = tao::json::from_string(terminal->ctx().to_json());
  assert_eq(reported.at("statement").as<std::string>(), "SELECT a FROM x", "the statement");
  assert_eq(reported.at("client_context_id").as<std::string>(), "cid-1", "the context id");
  assert_eq(reported.at("hostname").as<std::string>(), "node.example", "the endpoint hostname");
  assert_eq(reported.at("port").as<std::uint16_t>(), std::uint16_t{ 8093 }, "the endpoint port");
  assert_eq(reported.at("first_error_code").as<std::uint64_t>(),
            std::uint64_t{ 5000 },
            "the service error code");
  assert_eq(
    reported.at("first_error_message").as<std::string>(), "boom", "the service error message");
}

void
a_mid_stream_query_terminal_error_carries_the_nested_reason([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  const std::string doc = R"({"requestID":"r-ctx","results":[{"a":1}],"status":"fatal",)"
                          R"("errors":[{"code":19243,"msg":"Resume failed","reason":)"
                          R"({"code":19240,"message":"cache is full"}}]})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::query_stream stream{ io, std::move(body) };
  stream.start([](std::error_code) {
  });
  io.run();

  auto internal = std::make_shared<couchbase::internal_query_stream_result>(
    std::move(stream), nullptr, couchbase::core::error_context::query{});
  io.restart();
  std::optional<couchbase::error> terminal;
  std::function<void()> pump = [&]() {
    internal->next([&](couchbase::error err, std::optional<couchbase::query_row> row) {
      if (!row.has_value()) {
        terminal = std::move(err);
        return;
      }
      pump();
    });
  };
  pump();
  io.run();

  assert_true(terminal.has_value(), "the consumer observes a terminal");
  const auto reported = tao::json::from_string(terminal->ctx().to_json());
  const auto& reason = reported.at("first_error_reason");
  assert_eq(reason.at("code").as<std::uint64_t>(), std::uint64_t{ 19240 }, "the nested code");
  assert_eq(reason.at("message").as<std::string>(), std::string{ "cache is full" }, "the message");
}

// The error the stream reports for doc, from the preamble (first) and at the terminal (second).
auto
stream_errors(const std::string& doc, std::uint32_t http_status)
  -> std::pair<std::error_code, std::error_code>
{
  asio::io_context io;
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::query_stream stream{ io, std::move(body), {}, http_status };
  std::error_code early_ec{};
  std::error_code end_ec{};
  std::function<void()> pump = [&]() {
    stream.next_row([&](std::optional<std::string> row, std::error_code ec) {
      if (!row.has_value()) {
        end_ec = ec;
        return;
      }
      pump();
    });
  };
  stream.start([&](std::error_code ec) {
    early_ec = ec;
    if (!ec) {
      pump();
    }
  });
  io.run();
  return { early_ec, end_ec };
}

void
an_unrecognised_400_is_reported_as_invalid_argument([[maybe_unused]] context& ctx)
{
  const std::string trailer = R"({"requestID":"r","results":[{"a":1}],)"
                              R"("status":"fatal","errors":[{"code":1050,"msg":"boom"}]})";
  assert_eq(stream_errors(trailer, 400).second,
            std::error_code{ couchbase::errc::common::invalid_argument },
            "a trailer error with no specific mapping on a 400");
  assert_eq(stream_errors(trailer, 500).second,
            std::error_code{ couchbase::errc::common::internal_server_failure },
            "only a 400 is the caller's error");

  const std::string preamble = R"({"requestID":"r","errors":[{"code":1050,"msg":"boom"}],)"
                               R"("results":[],"status":"fatal"})";
  assert_eq(stream_errors(preamble, 400).first,
            std::error_code{ couchbase::errc::common::invalid_argument },
            "a preamble error with no specific mapping on a 400");

  assert_eq(
    stream_errors(R"({"requestID":"r","results":[{"a":1}],"status":"success"})", 400).second,
    std::error_code{ couchbase::errc::common::invalid_argument },
    "a 400 whose trailer reports success");

  assert_eq(stream_errors("<html>Bad Request</html>", 400).first,
            std::error_code{ couchbase::errc::common::invalid_argument },
            "a 400 whose body is not JSON");
  assert_eq(stream_errors("<html>Bad Gateway</html>", 502).first,
            std::error_code{ couchbase::errc::common::parsing_failure },
            "a body that is not JSON is still a parsing failure for another status");

  const std::string syntax_trailer = R"({"requestID":"r","results":[{"a":1}],)"
                                     R"("status":"fatal","errors":[{"code":3000,"msg":"syntax"}]})";
  assert_eq(stream_errors(syntax_trailer, 400).second,
            std::error_code{ couchbase::errc::common::parsing_failure },
            "a query syntax error in the trailer of a 400 keeps its mapping");
  const std::string syntax_preamble = R"({"requestID":"r","errors":[{"code":3000,"msg":"syntax"}],)"
                                      R"("results":[],"status":"fatal"})";
  assert_eq(stream_errors(syntax_preamble, 400).first,
            std::error_code{ couchbase::errc::common::parsing_failure },
            "a query syntax error in the preamble of a 400 keeps its mapping");
}

// A Query node on loopback that reads one request in full, then closes the connection without a
// reply. `requests` counts the requests read.
struct closing_query_node {
  explicit closing_query_node(asio::io_context& io)
    : acceptor{ io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 } }
    , port{ acceptor.local_endpoint().port() }
  {
    accept();
  }

  void accept()
  {
    auto socket = std::make_shared<asio::ip::tcp::socket>(acceptor.get_executor());
    acceptor.async_accept(*socket, [this, socket](std::error_code ec) {
      if (ec) {
        return;
      }
      read(socket, std::make_shared<std::string>());
      accept();
    });
  }

  void read(const std::shared_ptr<asio::ip::tcp::socket>& socket,
            const std::shared_ptr<std::string>& received)
  {
    auto buffer = std::make_shared<std::array<char, 4096>>();
    socket->async_read_some(
      asio::buffer(*buffer),
      [this, socket, received, buffer](std::error_code ec, std::size_t bytes) {
        if (ec) {
          return;
        }
        received->append(buffer->data(), bytes);
        const auto end_of_headers = received->find("\r\n\r\n");
        auto length_at = received->find("content-length: ");
        if (length_at == std::string::npos) {
          length_at = received->find("Content-Length: ");
        }
        if (end_of_headers == std::string::npos || length_at == std::string::npos ||
            received->size() < end_of_headers + 4 + std::stoul(received->substr(length_at + 16))) {
          return read(socket, received);
        }
        ++requests;
        std::error_code ignored;
        socket->shutdown(asio::ip::tcp::socket::shutdown_both, ignored);
        socket->close(ignored);
      });
  }

  void close()
  {
    std::error_code ignored;
    acceptor.close(ignored);
  }

  asio::ip::tcp::acceptor acceptor;
  std::uint16_t port;
  std::size_t requests{};
};

// One loopback Query node behind the session manager of a cluster that is never opened.
// `configured` false leaves the manager without a configuration.
struct loopback_query {
  explicit loopback_query(bool configured = true)
  {
    couchbase::core::cluster_options options{};
    options.enable_tls = false;
    options.network = "default";
    manager = cluster.http_session_manager().second;
    auto labels = std::make_shared<couchbase::core::cluster_label_listener>();
    manager->set_tracer(couchbase::core::tracing::tracer_wrapper::create(
      std::make_shared<couchbase::core::tracing::noop_tracer>(), labels));
    manager->set_meter(couchbase::core::metrics::meter_wrapper::create(
      std::make_shared<couchbase::core::metrics::noop_meter>(), labels));
    manager->set_app_telemetry_meter(std::make_shared<couchbase::core::app_telemetry_meter>());
    if (configured) {
      couchbase::core::topology::configuration config{};
      config.rev = 1;
      couchbase::core::topology::configuration::node node{};
      node.hostname = "127.0.0.1";
      node.services_plain.query = node_a.port;
      config.nodes.push_back(node);
      manager->set_configuration(config, options);
    }
  }

  // Runs one plain streaming query to completion and returns its error context.
  auto query(std::chrono::milliseconds timeout)
    -> std::optional<couchbase::core::error_context::query>
  {
    std::optional<couchbase::core::error_context::query> result{};
    couchbase::core::operations::query_request request{};
    request.statement = "SELECT 1";
    request.timeout = timeout;
    asio::steady_timer bound{ io };
    bound.expires_after(scaled_budget(std::chrono::seconds(4)));
    bound.async_wait([this](std::error_code ec) {
      if (!ec) {
        finish();
      }
    });
    asio::post(io, [&]() {
      cluster.query_stream(
        std::move(request),
        [&](couchbase::core::query_stream, couchbase::core::error_context::query c) {
          ++deliveries;
          result = std::move(c);
          finish();
        });
    });
    io.run();
    return result;
  }

  void finish()
  {
    node_a.close();
    manager->close([this]() {
      cluster.close([this]() {
        io.stop();
      });
    });
  }

  asio::io_context io{};
  closing_query_node node_a{ io };
  couchbase::core::cluster cluster{ io };
  std::shared_ptr<couchbase::core::io::http_session_manager> manager{};
  std::size_t deliveries{};
};

// Drains a stream and returns its terminal error.
auto
drain(asio::io_context& io, couchbase::core::query_stream& stream) -> std::error_code
{
  std::error_code end_ec{ make_error_code(std::errc::operation_in_progress) };
  std::function<void()> pump = [&]() {
    stream.next_row([&](std::optional<std::string> row, std::error_code ec) {
      if (!row.has_value()) {
        end_ec = ec;
        return;
      }
      pump();
    });
  };
  stream.start([&](std::error_code) {
    pump();
  });
  io.run();
  return end_ec;
}

const std::string raw_sections_doc = R"({"requestID":"r-raw","signature":{"a":"number"},)"
                                     R"("results":[{"a":1}],"status":"success"})";

// Catches every plain stream holding a copy of its preamble and trailer for its whole lifetime.
void
a_plain_stream_keeps_no_raw_sections([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  couchbase::core::query_stream stream{ io,
                                        utils::make_cached_response_body(io, raw_sections_doc) };
  assert_success(drain(io, stream), "the stream ends cleanly");
  assert_true(stream.raw_preamble().empty(), "no preamble text is kept");
  assert_false(stream.raw_metadata().has_value(), "no trailer text is kept");
}

void
a_stream_asked_to_keep_raw_sections_exposes_them([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  couchbase::core::query_stream stream{ io,
                                        utils::make_cached_response_body(io, raw_sections_doc),
                                        {},
                                        0,
                                        /* keep_raw_sections */ true };
  assert_success(drain(io, stream), "the stream ends cleanly");
  assert_true(stream.raw_preamble().find(R"("requestID":"r-raw")") != std::string::npos,
              "the preamble text is kept");
  assert_true(stream.raw_metadata().has_value() &&
                stream.raw_metadata()->find(R"("status":"success")") != std::string::npos,
              "the trailer text is kept");
}

void
a_failure_after_the_request_was_written_names_the_endpoint([[maybe_unused]] context& ctx)
{
  loopback_query f{};
  const auto result = f.query(scaled_budget(std::chrono::seconds(2)));
  assert_true(result.has_value(), "the query completes");
  assert_eq(f.node_a.requests, std::size_t{ 1 }, "the node reads the request");
  assert_true(static_cast<bool>(result->ec), "a closed connection is an error");
  assert_true(result->last_dispatched_to.has_value(), "the endpoint written to is reported");
}

void
a_refused_connection_names_no_endpoint([[maybe_unused]] context& ctx)
{
  loopback_query f{};
  f.node_a.close();
  const auto result = f.query(scaled_budget(std::chrono::milliseconds(1200)));
  assert_true(result.has_value(), "the query completes");
  assert_true(static_cast<bool>(result->ec), "a refused connection is an error");
  assert_false(result->last_dispatched_to.has_value(), "nothing was written, so no endpoint");
}

// The check-out fails inside do_http_request(), so the failure is delivered before it returns.
void
a_failure_before_dispatch_returns_is_delivered_once([[maybe_unused]] context& ctx)
{
  loopback_query f{ /* configured */ false };
  const auto result = f.query(scaled_budget(std::chrono::seconds(2)));
  assert_true(result.has_value(), "the query completes");
  assert_error(result->ec, errc::common::service_not_available);
  assert_eq(f.deliveries, std::size_t{ 1 }, "the handler runs exactly once");
  assert_false(result->last_dispatched_to.has_value(), "nothing was written, so no endpoint");
}

// Catches a prepared request's body, which can carry credentials, reaching the error context.
void
a_prepared_request_reports_the_parameters_it_is_given([[maybe_unused]] context& ctx)
{
  loopback_query f{ /* configured */ false };
  std::optional<couchbase::core::error_context::query> result{};
  couchbase::core::http_request request{ couchbase::core::service_type::query, "POST" };
  request.path = "/query/service";
  request.body = R"({"statement":"SELECT 1","natural_cred":"user:secret"})";
  request.timeout = scaled_budget(std::chrono::seconds(2));
  asio::post(f.io, [&]() {
    const couchbase::core::query_stream_component component{
      f.io,
      couchbase::core::http_component{ f.io, couchbase::core::core_sdk_shim{ f.cluster } },
      std::chrono::seconds(2),
    };
    component.execute(std::move(request),
                      R"({"statement":"SELECT 1"})",
                      [&](couchbase::core::query_stream, couchbase::core::error_context::query c) {
                        result = std::move(c);
                        f.finish();
                      });
  });
  f.io.run();

  assert_true(result.has_value(), "the request completes");
  assert_true(static_cast<bool>(result->ec), "an unconfigured manager fails the request");
  assert_eq(result->parameters,
            std::optional<std::string>{ R"({"statement":"SELECT 1"})" },
            "the context reports the parameters it was given, not the body");
}

void
next_rows_yields_batches_then_exposes_late_metadata([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  std::string doc = R"({"requestID":"r-batch","signature":{"a":"number"},"results":[)";
  for (int i = 0; i < 40; ++i) {
    if (i != 0) {
      doc += ',';
    }
    doc += R"({"a":)" + std::to_string(i) + "}";
  }
  doc += R"(],"status":"success","metrics":{"resultCount":40,"resultSize":200,)"
         R"("elapsedTime":"1ms","executionTime":"1ms"}})";

  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::query_stream stream{ io, std::move(body) };

  std::vector<std::string> rows;
  std::size_t max_batch = 0;
  std::error_code zero_ec{};
  std::error_code overlap_ec{};
  std::error_code end_ec{ make_error_code(std::errc::operation_in_progress) };
  std::error_code sticky_batch_ec{ make_error_code(std::errc::operation_in_progress) };
  std::error_code sticky_single_ec{ make_error_code(std::errc::operation_in_progress) };

  std::function<void()> pump = [&]() {
    stream.next_rows(16, [&](std::vector<std::string> batch, std::error_code ec) {
      if (batch.empty()) {
        end_ec = ec;
        stream.next_rows(16, [&](std::vector<std::string> b2, std::error_code ec2) {
          assert_true(b2.empty(), "sticky next_rows yields no rows");
          sticky_batch_ec = ec2;
        });
        stream.next_row([&](std::optional<std::string> r2, std::error_code ec2) {
          assert_false(r2.has_value(), "sticky next_row yields nullopt");
          sticky_single_ec = ec2;
        });
        return;
      }
      assert_eq(ec, std::error_code{}, "data batch has falsy error");
      if (batch.size() > max_batch) {
        max_batch = batch.size();
      }
      for (auto& row : batch) {
        rows.push_back(std::move(row));
      }
      pump();
    });
  };

  stream.start([&](std::error_code e) {
    assert_eq(e, std::error_code{}, "start succeeds");
    stream.next_rows(0, [&](std::vector<std::string> batch, std::error_code ec) {
      assert_true(batch.empty(), "zero max_rows yields no rows");
      zero_ec = ec;
    });
    pump();
    stream.next_rows(8, [&](std::vector<std::string> batch, std::error_code ec) {
      assert_true(batch.empty(), "concurrent next_rows yields no rows");
      overlap_ec = ec;
    });
  });
  io.run();

  assert_eq(zero_ec,
            std::error_code{ couchbase::errc::common::invalid_argument },
            "max_rows == 0 reports invalid_argument");
  assert_eq(overlap_ec,
            std::error_code{ couchbase::errc::common::invalid_argument },
            "concurrent next_rows reports invalid_argument without poisoning the stream");
  assert_eq(rows.size(), std::size_t{ 40 }, "every row is delivered once");
  assert_true(max_batch > 1, "rows are coalesced into multi-row batches");
  assert_eq(end_ec, std::error_code{}, "the stream ends cleanly");
  assert_eq(sticky_batch_ec, std::error_code{}, "subsequent next_rows re-delivers clean terminal");
  assert_eq(sticky_single_ec, std::error_code{}, "subsequent next_row re-delivers clean terminal");
  assert_true(stream.meta_data().has_value(), "late metadata is populated");
  assert_eq(stream.meta_data()->status, "success", "status matches");
}

void
next_rows_surfaces_a_trailing_query_error_after_rows([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  const std::string doc = R"({"requestID":"r-err","results":[{"a":1},{"a":2}],)"
                          R"("status":"fatal","errors":[{"code":5000,"msg":"boom"}]})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::query_stream stream{ io, std::move(body) };

  std::vector<std::string> rows;
  std::error_code end_ec{};
  std::error_code sticky_ec{};
  std::function<void()> pump = [&]() {
    stream.next_rows(16, [&](std::vector<std::string> batch, std::error_code ec) {
      if (batch.empty()) {
        end_ec = ec;
        stream.next_rows(16, [&](std::vector<std::string> b2, std::error_code ec2) {
          assert_true(b2.empty(), "sticky terminal yields no rows");
          sticky_ec = ec2;
        });
        return;
      }
      assert_eq(ec, std::error_code{}, "rows before trailing error carry falsy error");
      for (auto& row : batch) {
        rows.push_back(std::move(row));
      }
      pump();
    });
  };
  stream.start([&](std::error_code) {
    pump();
  });
  io.run();

  assert_eq(rows.size(), std::size_t{ 2 }, "rows preceding the trailer are still delivered");
  assert_ne(end_ec, std::error_code{}, "trailing query error is reported at terminal");
  assert_eq(sticky_ec, end_ec, "subsequent next_rows re-delivers the terminal error");
}

void
buffered_replay_next_rows_yields_batches_and_honors_cancel([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  couchbase::core::operations::query_response::query_meta_data meta{};
  meta.request_id = "r-buf";
  meta.status = "success";

  // Full drain in batches of 2 over 5 rows.
  {
    std::vector<std::string> input{
      R"({"i":0})", R"({"i":1})", R"({"i":2})", R"({"i":3})", R"({"i":4})"
    };
    couchbase::core::query_stream stream{ io, input, meta };

    std::vector<std::string> out;
    std::vector<std::size_t> batch_sizes;
    std::error_code zero_ec{};
    std::error_code overlap_ec{};
    std::error_code end_ec{ make_error_code(std::errc::operation_in_progress) };

    std::function<void()> pump = [&]() {
      stream.next_rows(2, [&](std::vector<std::string> batch, std::error_code ec) {
        if (batch.empty()) {
          end_ec = ec;
          return;
        }
        assert_eq(ec, std::error_code{}, "buffered data batch has falsy error");
        batch_sizes.push_back(batch.size());
        for (auto& row : batch) {
          out.push_back(std::move(row));
        }
        pump();
      });
    };

    stream.start([&](std::error_code ec) {
      assert_eq(ec, std::error_code{}, "buffered start succeeds");
      stream.next_rows(0, [&](std::vector<std::string> batch, std::error_code ec0) {
        assert_true(batch.empty(), "zero max_rows yields no rows");
        zero_ec = ec0;
      });
      pump();
      stream.next_rows(2, [&](std::vector<std::string> batch, std::error_code ec_ov) {
        assert_true(batch.empty(), "concurrent next_rows yields no rows");
        overlap_ec = ec_ov;
      });
    });
    io.run();

    assert_eq(zero_ec,
              std::error_code{ couchbase::errc::common::invalid_argument },
              "max_rows == 0 reports invalid_argument");
    assert_eq(overlap_ec,
              std::error_code{ couchbase::errc::common::invalid_argument },
              "concurrent next_rows on buffered replay reports invalid_argument");
    assert_eq(out, input, "buffered replay delivers every row in order");
    assert_eq(batch_sizes,
              (std::vector<std::size_t>{ 2, 2, 1 }),
              "batches slice the buffered rows by max_rows");
    assert_eq(end_ec, std::error_code{}, "buffered replay ends cleanly");
  }

  // Cancel stops subsequent buffered batches.
  {
    io.restart();
    couchbase::core::query_stream stream{ io, { R"({"i":0})", R"({"i":1})", R"({"i":2})" }, meta };
    std::error_code seen{ make_error_code(std::errc::operation_in_progress) };
    stream.start([&](std::error_code) {
      stream.cancel();
      stream.next_rows(2, [&](std::vector<std::string> batch, std::error_code ec) {
        assert_true(batch.empty(), "cancelled buffered stream yields no rows");
        seen = ec;
      });
    });
    io.run();
    assert_eq(seen,
              std::error_code{ couchbase::errc::common::request_canceled },
              "cancelled buffered stream reports request_canceled");
  }
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(yields_rows_then_exposes_late_metadata) },
      { CASE(surfaces_a_trailing_query_error_after_rows) },
      { CASE(cluster_exposes_a_core_query_stream_entry_point) },
      { CASE(buffered_replay_yields_rows_and_exposes_metadata_immediately) },
      { CASE(buffered_replay_reports_request_canceled_after_cancel) },
      { CASE(reports_a_clean_end_for_an_empty_result_set) },
      { CASE(surfaces_a_trailing_error_with_zero_rows) },
      { CASE(an_unrecognised_400_is_reported_as_invalid_argument) },
      { CASE(normalizes_a_malformed_body_to_parsing_failure) },
      { CASE(normalizes_an_oversized_row_to_parsing_failure) },
      { CASE(re_delivers_the_terminal_on_pulls_after_the_end) },
      { CASE(reports_no_signature_when_absent) },
      { CASE(a_mid_stream_query_terminal_error_is_reported_with_the_request_context) },
      { CASE(a_mid_stream_query_terminal_error_carries_the_nested_reason) },
      { CASE(a_plain_stream_keeps_no_raw_sections) },
      { CASE(a_stream_asked_to_keep_raw_sections_exposes_them) },
      // Loopback connects, bounded inside the case.
      { CASE(a_failure_after_the_request_was_written_names_the_endpoint), {}, timeout::network },
      { CASE(a_refused_connection_names_no_endpoint), {}, timeout::network },
      { CASE(a_failure_before_dispatch_returns_is_delivered_once), {}, timeout::network },
      { CASE(a_prepared_request_reports_the_parameters_it_is_given), {}, timeout::network },
      { CASE(next_rows_yields_batches_then_exposes_late_metadata) },
      { CASE(next_rows_surfaces_a_trailing_query_error_after_rows) },
      { CASE(buffered_replay_next_rows_yields_batches_and_honors_cancel) },
    },
  };
}

} // namespace couchbase::test
