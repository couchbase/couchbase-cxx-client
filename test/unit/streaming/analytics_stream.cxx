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

// The counterpart of the query cases in the sibling query_stream.cxx. The state machine is driven
// over in-memory bodies, so neither a server nor an analytics service takes part.

#include "framework/test_registry.hxx"

#include "core/analytics_stream.hxx"
#include "core/impl/internal_analytics_stream_result.hxx"
#include "core/impl/observability_recorder.hxx"
#include "core/operations/document_analytics.hxx"
#include "test_helper_streaming.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/io_context.hpp>
#include <tao/json/from_string.hpp>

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

using analytics_status = couchbase::core::operations::analytics_response::analytics_status;

void
yields_rows_then_exposes_late_metadata([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  std::string doc = R"({"requestID":"r1","signature":{"a":"number"},)"
                    R"("results":[{"a":1},{"a":2}],"status":"success"})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::analytics_stream stream{ io, std::move(body) };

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
  assert_eq(stream.meta_data()->status, analytics_status::success, "the reported status");
}

void
surfaces_a_trailing_analytics_error_after_rows([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  std::string doc = R"({"requestID":"r2","results":[{"a":1}],)"
                    R"("status":"fatal","errors":[{"code":24000,"msg":"boom"}]})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::analytics_stream stream{ io, std::move(body) };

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
reports_a_clean_end_for_an_empty_result_set([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  std::string doc = R"({"requestID":"r3","signature":{"a":"number"},)"
                    R"("results":[],"status":"success"})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::analytics_stream stream{ io, std::move(body) };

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
  assert_eq(stream.meta_data()->status, analytics_status::success, "the reported status");
}

void
normalizes_a_malformed_body_to_parsing_failure([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  // A bare unquoted token where a value is expected makes the streaming lexer abort with a
  // streaming_json_lexer::* code; analytics_stream must normalize it to parsing_failure to match
  // the buffered analytics_query() contract.
  std::string doc = R"({"requestID":"r","results":[{"a":1},xxx],"status":"success"})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::analytics_stream stream{ io, std::move(body) };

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
  std::string big(std::size_t{ 64 } * 1024, 'X');
  std::string doc = R"({"results":[{"p":")" + big + R"("}],"status":"success"})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::row_streamer_options opts{};
  opts.max_row_bytes = std::size_t{ 4 } * 1024; // tiny ceiling so the row overflows it
  couchbase::core::analytics_stream stream{ io, std::move(body), opts };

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
  // Terminal-sticky contract: once the stream has ended, every later next_row re-delivers the
  // terminal instead of parking forever on the drained channel.
  asio::io_context io;
  std::string doc = R"({"requestID":"r","results":[{"a":1}],"status":"success"})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::analytics_stream stream{ io, std::move(body) };

  int terminals = 0;
  std::function<void()> pump = [&]() {
    stream.next_row([&](std::optional<std::string> row, std::error_code) {
      if (!row.has_value()) {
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
reports_request_canceled_after_cancel([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  std::string doc = R"({"results":[{"a":1},{"a":2}],"status":"success"})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::analytics_stream stream{ io, std::move(body) };

  stream.start([](std::error_code) {
  });
  stream.cancel();

  std::error_code seen{ make_error_code(std::errc::operation_in_progress) };
  stream.next_row([&](std::optional<std::string> /* row */, std::error_code ec) {
    seen = ec;
  });
  io.run();

  assert_eq(seen, couchbase::errc::common::request_canceled, "the reported terminal");
}

void
reports_no_signature_when_absent([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  std::string doc = R"({"requestID":"r5","results":[{"a":1}],"status":"success"})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::analytics_stream stream{ io, std::move(body) };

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
a_mid_stream_analytics_terminal_error_is_reported_with_the_request_context(
  [[maybe_unused]] context& ctx)
{
  // Rows followed by a trailing error, so the terminal arrives from the stream and reaches the
  // first observing next().
  asio::io_context io;
  const std::string doc = R"({"requestID":"r-ctx","results":[{"a":1}],)"
                          R"("status":"fatal","errors":[{"code":24000,"msg":"boom"}]})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::analytics_stream stream{ io, std::move(body) };

  std::error_code start_ec{ make_error_code(std::errc::operation_in_progress) };
  stream.start([&start_ec](std::error_code ec) {
    start_ec = ec;
  });
  io.run();
  assert_eq(start_ec, std::error_code{}, "the error is in the trailer, so starting succeeds");

  couchbase::core::error_context::analytics error_ctx{};
  error_ctx.statement = "SELECT a FROM x";
  error_ctx.client_context_id = "cid-1";
  error_ctx.method = "POST";
  error_ctx.path = "/analytics/service";
  error_ctx.hostname = "node.example";
  error_ctx.port = 8095;
  auto internal = std::make_shared<couchbase::internal_analytics_stream_result>(
    std::move(stream), nullptr, std::move(error_ctx));

  io.restart();
  int rows = 0;
  std::optional<couchbase::error> terminal;
  std::function<void()> pump = [&]() {
    internal->next([&](couchbase::error err, std::optional<couchbase::analytics_row> row) {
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
  assert_eq(reported.at("port").as<std::uint16_t>(), std::uint16_t{ 8095 }, "the endpoint port");
  assert_eq(reported.at("first_error_code").as<std::uint64_t>(),
            std::uint64_t{ 24000 },
            "the service error code");
  assert_eq(
    reported.at("first_error_message").as<std::string>(), "boom", "the service error message");
}
// The error the stream reports for doc, from the preamble (first) and at the terminal (second).
auto
stream_errors(const std::string& doc, std::uint32_t http_status)
  -> std::pair<std::error_code, std::error_code>
{
  asio::io_context io;
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::analytics_stream stream{ io, std::move(body), {}, http_status };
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
                              R"("status":"fatal","errors":[{"code":22001,"msg":"boom"}]})";
  assert_eq(stream_errors(trailer, 400).second,
            std::error_code{ couchbase::errc::common::invalid_argument },
            "a trailer error with no specific mapping on a 400");
  assert_eq(stream_errors(trailer, 500).second,
            std::error_code{ couchbase::errc::common::internal_server_failure },
            "only a 400 is the caller's error");

  const std::string preamble = R"({"requestID":"r","errors":[{"code":22001,"msg":"boom"}],)"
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
}

void
next_rows_yields_batches_then_exposes_late_metadata([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  std::string doc = R"({"requestID":"a-batch","signature":{"a":"number"},"results":[)";
  for (int i = 0; i < 40; ++i) {
    if (i != 0) {
      doc += ',';
    }
    doc += R"({"a":)" + std::to_string(i) + "}";
  }
  doc += R"(],"status":"success"})";

  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::analytics_stream stream{ io, std::move(body) };

  std::vector<std::string> rows;
  std::size_t max_batch = 0;
  std::error_code zero_ec{};
  std::error_code overlap_ec{};
  std::error_code end_ec{ make_error_code(std::errc::operation_in_progress) };
  std::error_code sticky_ec{ make_error_code(std::errc::operation_in_progress) };

  std::function<void()> pump = [&]() {
    stream.next_rows(16, [&](std::vector<std::string> batch, std::error_code ec) {
      if (batch.empty()) {
        end_ec = ec;
        stream.next_rows(16, [&](std::vector<std::string> b2, std::error_code ec2) {
          assert_true(b2.empty(), "sticky next_rows yields no rows");
          sticky_ec = ec2;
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
  assert_eq(sticky_ec, std::error_code{}, "subsequent next_rows re-delivers clean terminal");
  assert_true(stream.meta_data().has_value(), "late metadata is populated");
  assert_eq(stream.meta_data()->status, analytics_status::success, "status matches");
}

void
next_rows_surfaces_a_trailing_analytics_error_after_rows([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  const std::string doc = R"({"requestID":"a-err","results":[{"a":1},{"a":2}],)"
                          R"("status":"fatal","errors":[{"code":24000,"msg":"boom"}]})";
  auto body = utils::make_cached_response_body(io, doc);
  couchbase::core::analytics_stream stream{ io, std::move(body) };

  std::vector<std::string> rows;
  std::error_code end_ec{};
  std::function<void()> pump = [&]() {
    stream.next_rows(16, [&](std::vector<std::string> batch, std::error_code ec) {
      if (batch.empty()) {
        end_ec = ec;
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

  assert_eq(rows.size(), std::size_t{ 2 }, "rows ahead of the trailer are still seen");
  assert_ne(end_ec, std::error_code{}, "trailing error is reported at terminal");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(yields_rows_then_exposes_late_metadata) },
      { CASE(surfaces_a_trailing_analytics_error_after_rows) },
      { CASE(an_unrecognised_400_is_reported_as_invalid_argument) },
      { CASE(reports_a_clean_end_for_an_empty_result_set) },
      { CASE(normalizes_a_malformed_body_to_parsing_failure) },
      { CASE(normalizes_an_oversized_row_to_parsing_failure) },
      { CASE(re_delivers_the_terminal_on_pulls_after_the_end) },
      { CASE(reports_request_canceled_after_cancel) },
      { CASE(reports_no_signature_when_absent) },
      { CASE(a_mid_stream_analytics_terminal_error_is_reported_with_the_request_context) },
      { CASE(next_rows_yields_batches_then_exposes_late_metadata) },
      { CASE(next_rows_surfaces_a_trailing_analytics_error_after_rows) },
    },
  };
}

} // namespace couchbase::test
