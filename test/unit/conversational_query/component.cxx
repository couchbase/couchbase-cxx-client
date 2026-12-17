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
#include "framework/test_registry.hxx"

#include "framework/errors.hxx"
#include "utils/test_data.hxx"

#include "core/app_telemetry_meter.hxx"
#include "core/cluster.hxx"
#include "core/cluster_label_listener.hxx"
#include "core/cluster_options.hxx"
#include "core/conversational_query/stream.hxx"
#include "core/conversational_query/types.hxx"
#include "core/error_context/conversational_query.hxx"
#include "core/io/http_session_manager.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/operations/document_query.hxx"
#include "core/origin.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/steady_timer.hpp>
#include <asio/write.hpp>

#include <spdlog/fmt/bundled/core.h>

#include <algorithm>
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
namespace cq = couchbase::core::conversational_query;
using config_t = couchbase::core::topology::configuration;
using couchbase::core::io::http_session_manager;
using ctx_t = couchbase::core::error_context::conversational_query;

const std::string chat_id = "95272400-bfbe-433a-9f2b-0e518aa714b5";
const std::string statement =
  R"(SELECT h.name FROM `travel-sample`.inventory.hotel h WHERE h.city = "Paris" LIMIT 2)";

auto
fixture_body(const std::string& name) -> std::string
{
  return ::test::utils::read_test_data("conversational_query/" + name + ".json");
}

auto
fixture_status(const std::string& name) -> int
{
  return std::stoi(::test::utils::read_test_data("conversational_query/" + name + ".status"));
}

auto
http_response(int status, const std::string& body) -> std::string
{
  return fmt::format("HTTP/1.1 {} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\n"
                     "Connection: close\r\n\r\n{}",
                     status,
                     body.size(),
                     body);
}

auto
fixture_response(const std::string& name) -> std::string
{
  return http_response(fixture_status(name), fixture_body(name));
}

// A Query node on loopback. Each connection carries one request, read in full before `mode`
// decides the reply. `requests` keeps every request received.
struct fake_query_node {
  enum class mode {
    // Writes `response` and closes.
    respond,
    // Writes the first `hold_after` bytes of `response` and keeps the connection open.
    hold,
    // Closes the connection without a reply.
    close_after_read,
    // Keeps the connection open without a reply.
    silent,
  };

  explicit fake_query_node(asio::io_context& io)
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
      ++accepted;
      sockets.push_back(socket);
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
        if (end_of_headers == std::string::npos) {
          return read(socket, received);
        }
        std::size_t content_length = 0;
        if (auto at = received->find("Content-Length: "); at != std::string::npos) {
          content_length = std::stoul(received->substr(at + 16));
        } else if (auto lower = received->find("content-length: "); lower != std::string::npos) {
          content_length = std::stoul(received->substr(lower + 16));
        }
        if (received->size() < end_of_headers + 4 + content_length) {
          return read(socket, received);
        }
        requests.push_back(*received);
        reply(socket);
      });
  }

  void reply(const std::shared_ptr<asio::ip::tcp::socket>& socket)
  {
    std::error_code ignored;
    switch (behaviour) {
      case mode::respond:
        asio::async_write(*socket, asio::buffer(response), [socket](std::error_code, std::size_t) {
          std::error_code shutdown_ignored;
          socket->shutdown(asio::ip::tcp::socket::shutdown_both, shutdown_ignored);
        });
        return;
      case mode::hold:
        asio::async_write(*socket,
                          asio::buffer(response.data(), hold_after),
                          [socket](std::error_code, std::size_t) {
                          });
        return;
      case mode::close_after_read:
        socket->shutdown(asio::ip::tcp::socket::shutdown_both, ignored);
        socket->close(ignored);
        return;
      case mode::silent:
        return;
    }
  }

  void close()
  {
    std::error_code ignored;
    acceptor.close(ignored);
    for (const auto& socket : sockets) {
      socket->close(ignored);
    }
  }

  asio::ip::tcp::acceptor acceptor;
  std::uint16_t port;
  mode behaviour{ mode::respond };
  std::string response{};
  std::size_t hold_after{};
  std::size_t accepted{};
  std::vector<std::string> requests{};
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> sockets{};
};

auto
query_node(std::string uuid, std::uint16_t port) -> config_t::node
{
  config_t::node node{};
  node.hostname = "127.0.0.1";
  node.node_uuid = std::move(uuid);
  node.services_plain.query = port;
  return node;
}

auto
chat_config(std::vector<config_t::node> nodes) -> config_t
{
  static std::atomic<std::int64_t> next_rev{ 1 };
  config_t config{};
  config.rev = next_rev.fetch_add(1, std::memory_order_relaxed);
  config.nodes = std::move(nodes);
  config.capabilities.cluster.insert(
    couchbase::core::cluster_capability::n1ql_conversational_query);
  return config;
}

// Two loopback Query nodes, uuid-a and uuid-b, behind the session manager of a cluster that is
// never opened. The cluster entry points dispatch through that manager.
struct fixture {
  fixture()
  {
    options.enable_tls = false;
    options.network = "default";
    manager = cluster.http_session_manager().second;
    auto labels = std::make_shared<couchbase::core::cluster_label_listener>();
    manager->set_tracer(couchbase::core::tracing::tracer_wrapper::create(
      std::make_shared<couchbase::core::tracing::noop_tracer>(), labels));
    manager->set_meter(couchbase::core::metrics::meter_wrapper::create(
      std::make_shared<couchbase::core::metrics::noop_meter>(), labels));
    manager->set_app_telemetry_meter(std::make_shared<couchbase::core::app_telemetry_meter>());
  }

  // Configures uuid-a alone, or uuid-a then uuid-b. An unpinned request starts at uuid-a:
  // set_configuration() with one node leaves the index at zero, and update_config() keeps it.
  void configure(bool with_b = false)
  {
    manager->set_configuration(chat_config({ query_node("uuid-a", a.port) }), options);
    if (with_b) {
      manager->update_config(
        chat_config({ query_node("uuid-a", a.port), query_node("uuid-b", b.port) }));
    }
  }

  void run(const std::function<void()>& body,
           std::chrono::milliseconds budget = scaled_budget(std::chrono::seconds(4)))
  {
    asio::steady_timer bound{ io };
    bound.expires_after(std::min<std::chrono::milliseconds>(budget, std::chrono::hours(1)));
    bound.async_wait([this](std::error_code ec) {
      if (!ec) {
        timed_out = true;
        finish();
      }
    });
    asio::post(io, body);
    io.run();
  }

  void finish()
  {
    a.close();
    b.close();
    manager->close([this]() {
      cluster.close([this]() {
        io.stop();
      });
    });
  }

  // Completes when `remaining` calls have been made.
  auto countdown(std::size_t remaining) -> std::function<void()>
  {
    auto left = std::make_shared<std::size_t>(remaining);
    return [this, left]() {
      if (--*left == 0) {
        finish();
      }
    };
  }

  asio::io_context io{};
  fake_query_node a{ io };
  fake_query_node b{ io };
  couchbase::core::cluster_options options{};
  couchbase::core::cluster cluster{ io };
  std::shared_ptr<http_session_manager> manager{};
  std::chrono::milliseconds timeout{ scaled_budget(std::chrono::seconds(2)) };
  bool timed_out{ false };
};

auto
one_shot(std::chrono::milliseconds timeout) -> cq::one_shot_request
{
  cq::one_shot_request request{};
  request.prompt = "hotels in Paris";
  request.keyspaces.push_back({ "travel-sample", "inventory", "hotel" });
  request.controls.timeout = timeout;
  return request;
}

auto
handle(std::optional<std::string> owner) -> cq::chat_handle
{
  return { chat_id, std::move(owner) };
}

template<typename Request>
auto
chat(cq::chat_handle h, std::chrono::milliseconds timeout) -> Request
{
  Request request{};
  request.handle = std::move(h);
  request.controls.timeout = timeout;
  return request;
}

auto
ask(cq::chat_handle h, std::chrono::milliseconds timeout) -> cq::ask_request
{
  auto request = chat<cq::ask_request>(std::move(h), timeout);
  request.prompt = "and in Lyon?";
  return request;
}

auto
begin(std::chrono::milliseconds timeout) -> cq::begin_chat_request
{
  cq::begin_chat_request request{};
  request.keyspaces.push_back({ "travel-sample", "inventory", "hotel" });
  request.controls.timeout = timeout;
  return request;
}

void
assert_same_tokens(const std::optional<cq::token_usage>& lhs,
                   const std::optional<cq::token_usage>& rhs)
{
  assert_eq(lhs.has_value(), rhs.has_value(), "token objects agree on presence");
  if (lhs && rhs) {
    assert_eq(lhs->prompt_tokens, rhs->prompt_tokens);
    assert_eq(lhs->completion_tokens, rhs->completion_tokens);
    assert_eq(lhs->total_tokens, rhs->total_tokens);
  }
}

void
assert_same_fields(const cq::response_fields& lhs, const cq::response_fields& rhs)
{
  assert_eq(lhs.generated_statement, rhs.generated_statement);
  assert_same_tokens(lhs.request_tokens, rhs.request_tokens);
  assert_same_tokens(lhs.chat_tokens, rhs.chat_tokens);
  assert_eq(lhs.chat_id, rhs.chat_id);
  assert_eq(lhs.natural_language_processing_time.has_value(),
            rhs.natural_language_processing_time.has_value());
  assert_eq(lhs.generated_statement_executed, rhs.generated_statement_executed);
}

struct pulled {
  std::vector<std::string> rows{};
  std::error_code ec{};
};

// Pulls every row of `s` one at a time.
void
pull_all(cq::stream s,
         std::shared_ptr<pulled> into,
         std::function<void(cq::stream, std::shared_ptr<pulled>)> done)
{
  auto next = s;
  next.next_row([s = std::move(s), into, done = std::move(done)](std::optional<std::string> row,
                                                                 std::error_code ec) mutable {
    if (!row) {
      into->ec = ec;
      return done(std::move(s), into);
    }
    into->rows.push_back(std::move(*row));
    pull_all(std::move(s), into, std::move(done));
  });
}

void
buffered_equals_drained_stream([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure();
  f.a.response = fixture_response("oneshot_executed");
  std::optional<pulled> streamed{};
  cq::response_fields streamed_fields{};
  std::optional<couchbase::core::operations::query_response::query_meta_data> streamed_meta{};
  std::optional<cq::buffered_result> buffered{};
  f.run([&]() {
    auto done = f.countdown(2);
    f.cluster.conversational_query(one_shot(f.timeout), [&, done](cq::stream s, ctx_t start_ctx) {
      if (start_ctx.base.ec) {
        streamed = pulled{ {}, start_ctx.base.ec };
        return done();
      }
      pull_all(std::move(s),
               std::make_shared<pulled>(),
               [&, done](cq::stream ended, std::shared_ptr<pulled> result) {
                 streamed = *result;
                 streamed_fields = ended.fields();
                 streamed_meta = ended.meta_data();
                 done();
               });
    });
    f.cluster.conversational_query(one_shot(f.timeout), [&, done](cq::stream s, ctx_t start_ctx) {
      if (start_ctx.base.ec) {
        buffered = cq::buffered_result{};
        buffered->ctx = std::move(start_ctx);
        return done();
      }
      cq::drain(std::move(s), [&, done](cq::buffered_result r) {
        buffered = std::move(r);
        done();
      });
    });
  });

  assert_false(f.timed_out, "both requests complete within the case bound");
  assert_true(streamed.has_value() && buffered.has_value(), "both requests complete");
  assert_success(streamed->ec, "the streamed one-shot succeeds");
  assert_success(buffered->ctx.base.ec, "the drained one-shot succeeds");
  assert_eq(streamed->rows.size(), std::size_t{ 2 }, "the fixture has two rows");
  assert_eq(buffered->rows, streamed->rows, "drain returns the rows next_row returns");
  assert_eq(streamed_fields.generated_statement, std::optional{ statement });
  assert_eq(streamed_fields.generated_statement_executed, std::optional{ true });
  assert_same_fields(buffered->fields, streamed_fields);
  assert_true(streamed_meta.has_value(), "the streamed trailer is parsed");
  assert_eq(buffered->meta.request_id, streamed_meta->request_id);
  assert_eq(buffered->meta.status, streamed_meta->status);
  assert_eq(buffered->meta.status, std::string{ "success" });
  assert_true(buffered->meta.metrics.has_value() && streamed_meta->metrics.has_value(),
              "both carry metrics");
  assert_eq(buffered->meta.metrics->result_count, streamed_meta->metrics->result_count);
}

void
stream_exposes_generated_statement_before_first_row([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure();
  f.a.behaviour = fake_query_node::mode::hold;
  f.a.response = fixture_response("oneshot_executed");
  // The lexer ends the preamble when the first row opens, so the body is held inside that row.
  const std::string marker = R"("results": [)";
  f.a.hold_after = f.a.response.find('{', f.a.response.find(marker)) + 1;
  std::optional<std::error_code> started{};
  cq::response_fields fields{};
  f.run([&]() {
    f.cluster.conversational_query(one_shot(f.timeout), [&](cq::stream s, ctx_t start_ctx) {
      started = start_ctx.base.ec;
      if (!start_ctx.base.ec) {
        s.start([&, s](std::error_code ec) mutable {
          started = ec;
          fields = s.fields();
          s.cancel();
          f.finish();
        });
        return;
      }
      f.finish();
    });
  });

  assert_false(f.timed_out, "the stream starts while the body is held");
  assert_true(started.has_value(), "the stream starts");
  assert_success(*started, "the held response starts cleanly");
  assert_eq(fields.generated_statement, std::optional{ statement });
}

void
no_results_response_drains_cleanly([[maybe_unused]] context& ctx)
{
  for (const auto* name : { "begin", "pause" }) {
    fixture f{};
    f.configure();
    f.a.response = fixture_response(name);
    std::optional<cq::lifecycle_result> result{};
    f.run([&]() {
      auto done = [&](cq::lifecycle_result r) {
        result = std::move(r);
        f.finish();
      };
      if (std::string{ name } == "begin") {
        f.cluster.conversational_query_begin_chat(begin(f.timeout), done);
      } else {
        f.cluster.conversational_query_pause(chat<cq::pause_request>(handle("uuid-a"), f.timeout),
                                             done);
      }
    });

    assert_false(f.timed_out, "the request completes within the case bound");
    assert_true(result.has_value(), "the request completes");
    assert_success(result->ctx.base.ec, "a response without results drains cleanly");
    assert_eq(result->fields.chat_id, std::optional{ chat_id });
    assert_eq(result->meta.status, std::string{ "success" });
  }
}

void
begin_records_dispatched_owner_and_chat_id([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure(/* with_b */ true);
  f.a.response = fixture_response("begin");
  f.b.response = fixture_response("begin");
  std::optional<cq::lifecycle_result> result{};
  f.run([&]() {
    f.cluster.conversational_query_begin_chat(begin(f.timeout), [&](cq::lifecycle_result r) {
      result = std::move(r);
      f.finish();
    });
  });

  assert_false(f.timed_out, "begin completes within the case bound");
  assert_true(result.has_value(), "begin completes");
  assert_success(result->ctx.base.ec, "begin succeeds");
  assert_eq(f.a.accepted + f.b.accepted, std::size_t{ 1 }, "one node receives begin");
  assert_eq(result->next_handle.chat_id, chat_id, "the chat id comes from the response");
  assert_eq(result->next_handle.owner,
            std::optional<std::string>{ f.a.accepted == 1 ? "uuid-a" : "uuid-b" },
            "the owner is the node that served begin");
}

void
begin_without_chat_id_is_parsing_failure([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure();
  f.a.response = http_response(200, R"({"requestID":"r","status":"success"})");
  std::optional<cq::lifecycle_result> result{};
  f.run([&]() {
    f.cluster.conversational_query_begin_chat(begin(f.timeout), [&](cq::lifecycle_result r) {
      result = std::move(r);
      f.finish();
    });
  });

  assert_false(f.timed_out, "begin completes within the case bound");
  assert_true(result.has_value(), "begin completes");
  assert_error(result->ctx.base.ec, errc::common::parsing_failure);
  assert_true(result->next_handle.chat_id.empty(), "no chat id, no handle");
}

// The chat is pinned: with uuid-a first in round-robin order, an unpinned ask would reach it.
void
ask_reaches_the_owner([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure(/* with_b */ true);
  f.a.response = fixture_response("ask_executed");
  f.b.response = fixture_response("ask_executed");
  std::optional<pulled> result{};
  std::string operation{};
  f.run([&]() {
    f.cluster.conversational_query_ask(ask(handle("uuid-b"), f.timeout),
                                       [&](cq::stream s, ctx_t start_ctx) {
                                         operation = start_ctx.operation;
                                         if (start_ctx.base.ec) {
                                           result = pulled{ {}, start_ctx.base.ec };
                                           return f.finish();
                                         }
                                         cq::drain(std::move(s), [&](cq::buffered_result r) {
                                           result = pulled{ r.rows, r.ctx.base.ec };
                                           f.finish();
                                         });
                                       });
  });

  assert_false(f.timed_out, "ask completes within the case bound");
  assert_true(result.has_value(), "ask completes");
  assert_success(result->ec, "ask succeeds");
  assert_eq(operation, std::string{ "ask" });
  assert_eq(result->rows.size(), std::size_t{ 2 });
  assert_eq(f.b.accepted, std::size_t{ 1 }, "the owner receives ask");
  assert_eq(f.a.accepted, std::size_t{ 0 }, "no other node receives ask");
}

// The handle names an owner absent from the configuration, so resume selects uuid-a.
void
resume_19255_sets_owner([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure();
  f.a.response = fixture_response("resume_live");
  std::optional<cq::lifecycle_result> result{};
  f.run([&]() {
    f.cluster.conversational_query_resume(chat<cq::resume_request>(handle("uuid-gone"), f.timeout),
                                          [&](cq::lifecycle_result r) {
                                            result = std::move(r);
                                            f.finish();
                                          });
  });

  assert_false(f.timed_out, "resume completes within the case bound");
  assert_true(result.has_value(), "resume completes");
  assert_true(static_cast<bool>(result->ctx.base.ec), "19255 is an error");
  assert_eq(result->ctx.base.first_error_code, std::uint64_t{ 19255 });
  assert_eq(result->next_handle.chat_id, chat_id);
  assert_eq(result->next_handle.owner,
            std::optional<std::string>{ "uuid-a" },
            "the chat is live on the node that answered 19255");
}

// Catches the error context dropping the nested reason of 19243, so only one of the two codes
// reaches the application.
void
resume_cache_full_keeps_both_codes([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure();
  f.a.response = http_response(500, fixture_body("resume_cache_full"));
  std::optional<cq::lifecycle_result> result{};
  f.run([&]() {
    f.cluster.conversational_query_resume(chat<cq::resume_request>(handle("uuid-a"), f.timeout),
                                          [&](cq::lifecycle_result r) {
                                            result = std::move(r);
                                            f.finish();
                                          });
  });

  assert_false(f.timed_out, "resume completes within the case bound");
  assert_true(result.has_value(), "resume completes");
  assert_error(result->ctx.base.ec, errc::common::rate_limited, "19243 nested 19240");
  assert_eq(result->ctx.base.first_error_code, std::uint64_t{ 19243 });
  assert_eq(result->ctx.base.first_error_reason_code, std::optional<std::uint64_t>{ 19240 });
}

void
pause_success_clears_owner([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure();
  f.a.response = fixture_response("pause");
  std::optional<cq::lifecycle_result> result{};
  f.run([&]() {
    f.cluster.conversational_query_pause(chat<cq::pause_request>(handle("uuid-a"), f.timeout),
                                         [&](cq::lifecycle_result r) {
                                           result = std::move(r);
                                           f.finish();
                                         });
  });

  assert_false(f.timed_out, "pause completes within the case bound");
  assert_true(result.has_value(), "pause completes");
  assert_success(result->ctx.base.ec, "pause succeeds");
  assert_eq(result->next_handle.chat_id, chat_id);
  assert_false(result->next_handle.owner.has_value(), "a paused chat has no owner");
}

void
resume_unknown_outcome_sets_owner([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure();
  f.a.behaviour = fake_query_node::mode::close_after_read;
  std::optional<cq::lifecycle_result> result{};
  f.run([&]() {
    f.cluster.conversational_query_resume(chat<cq::resume_request>(handle("uuid-gone"), f.timeout),
                                          [&](cq::lifecycle_result r) {
                                            result = std::move(r);
                                            f.finish();
                                          });
  });

  assert_false(f.timed_out, "resume completes within the case bound");
  assert_true(result.has_value(), "resume completes");
  assert_eq(f.a.requests.size(), std::size_t{ 1 }, "uuid-a reads the request");
  assert_true(static_cast<bool>(result->ctx.base.ec), "a closed connection is an error");
  assert_eq(result->next_handle.owner,
            std::optional<std::string>{ "uuid-a" },
            "the request was written, so the chat may be live on uuid-a");
}

// Nothing listens on uuid-a, so the request never reaches a connection.
void
refused_connection_keeps_the_handle([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure();
  f.timeout = scaled_budget(std::chrono::milliseconds(1200));
  std::optional<cq::lifecycle_result> result{};
  f.run([&]() {
    f.a.close();
    f.cluster.conversational_query_resume(chat<cq::resume_request>(handle("uuid-gone"), f.timeout),
                                          [&](cq::lifecycle_result r) {
                                            result = std::move(r);
                                            f.finish();
                                          });
  });

  assert_false(f.timed_out, "resume completes within the case bound");
  assert_true(result.has_value(), "resume completes");
  assert_error(result->ctx.base.ec, errc::common::unambiguous_timeout);
  assert_eq(result->next_handle.chat_id, chat_id);
  assert_eq(result->next_handle.owner,
            std::optional<std::string>{ "uuid-gone" },
            "a request never written leaves the handle unchanged");
}

// uuid-a refuses the first connect and leaves the configuration before the reconnect.
void
begin_node_leaving_before_reconnect_is_service_not_available([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure();
  std::optional<cq::lifecycle_result> result{};
  f.run([&]() {
    f.a.close();
    f.cluster.conversational_query_begin_chat(begin(f.timeout), [&](cq::lifecycle_result r) {
      result = std::move(r);
      f.finish();
    });
    f.manager->update_config(chat_config({ query_node("uuid-b", f.b.port) }));
  });

  assert_false(f.timed_out, "begin completes within the case bound");
  assert_true(result.has_value(), "begin completes");
  assert_error(result->ctx.base.ec, errc::common::service_not_available);
  assert_true(result->next_handle.chat_id.empty(), "no chat was created");
  assert_eq(f.b.accepted, std::size_t{ 0 }, "begin is not re-routed");
}

// uuid-a, the owner, refuses the first connect and leaves the configuration before the reconnect.
void
owner_leaving_before_reconnect_is_chat_currently_unavailable([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure();
  std::optional<cq::lifecycle_result> result{};
  f.run([&]() {
    f.a.close();
    f.cluster.conversational_query_pause(chat<cq::pause_request>(handle("uuid-a"), f.timeout),
                                         [&](cq::lifecycle_result r) {
                                           result = std::move(r);
                                           f.finish();
                                         });
    f.manager->update_config(chat_config({ query_node("uuid-b", f.b.port) }));
  });

  assert_false(f.timed_out, "pause completes within the case bound");
  assert_true(result.has_value(), "pause completes");
  assert_error(result->ctx.base.ec, errc::query::conversational_chat_currently_unavailable);
  assert_eq(result->next_handle.owner,
            std::optional<std::string>{ "uuid-a" },
            "a request never written leaves the handle unchanged");
  assert_eq(f.b.accepted, std::size_t{ 0 }, "pause is not re-routed");
}

// uuid-a, the owner, refuses the first connect and leaves the configuration before the reconnect.
// Catches resume reporting conversational_chat_currently_unavailable, which RFC 86 limits to ask,
// pause and end.
void
resume_owner_leaving_before_reconnect_is_service_not_available([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure();
  std::optional<cq::lifecycle_result> result{};
  f.run([&]() {
    f.a.close();
    f.cluster.conversational_query_resume(chat<cq::resume_request>(handle("uuid-a"), f.timeout),
                                          [&](cq::lifecycle_result r) {
                                            result = std::move(r);
                                            f.finish();
                                          });
    f.manager->update_config(chat_config({ query_node("uuid-b", f.b.port) }));
  });

  assert_false(f.timed_out, "resume completes within the case bound");
  assert_true(result.has_value(), "resume completes");
  assert_error(result->ctx.base.ec, errc::common::service_not_available);
  assert_eq(result->next_handle.owner,
            std::optional<std::string>{ "uuid-a" },
            "a request never written leaves the handle unchanged");
  assert_eq(f.b.accepted, std::size_t{ 0 }, "resume is not re-routed");
}

// Catches a member of the empty stream that a failed request delivers dereferencing a null impl.
void
empty_stream_members_are_safe([[maybe_unused]] context& ctx)
{
  cq::stream empty{};
  empty.cancel();
  assert_false(empty.meta_data().has_value(), "no meta-data");
  assert_false(empty.fields().generated_statement.has_value(), "no fields");
  assert_success(empty.context().base.ec, "default context");
  bool completed = false;
  empty.next_row([&completed](std::optional<std::string> row, std::error_code ec) {
    assert_false(row.has_value(), "no rows");
    assert_success(ec, "end of rows");
    completed = true;
  });
  assert_true(completed, "next_row completes at once");

  bool batch_completed = false;
  empty.next_rows(16, [&batch_completed](std::vector<std::string> rows, std::error_code ec) {
    assert_true(rows.empty(), "no rows");
    assert_success(ec, "end of rows");
    batch_completed = true;
  });
  assert_true(batch_completed, "next_rows completes at once");

  std::error_code zero_ec{};
  empty.next_rows(0, [&zero_ec](std::vector<std::string> rows, std::error_code ec) {
    assert_true(rows.empty(), "no rows");
    zero_ec = ec;
  });
  assert_error(zero_ec, errc::common::invalid_argument, "max_rows == 0 is invalid_argument");
}

// The only node has no Query endpoint, so the unpinned check-out fails before anything is written.
void
one_shot_without_a_query_node_is_service_not_available([[maybe_unused]] context& ctx)
{
  fixture f{};
  auto node = query_node("uuid-a", 0);
  node.services_plain.query.reset();
  f.manager->set_configuration(chat_config({ node }), f.options);
  std::optional<ctx_t> result{};
  f.run([&]() {
    f.cluster.conversational_query(one_shot(f.timeout), [&](cq::stream, ctx_t c) {
      result = std::move(c);
      f.finish();
    });
  });

  assert_false(f.timed_out, "the one-shot completes within the case bound");
  assert_true(result.has_value(), "the one-shot completes");
  assert_error(result->base.ec,
               errc::common::service_not_available,
               "an unpinned request is not reported as an unavailable chat");
  assert_eq(f.a.accepted + f.b.accepted, std::size_t{ 0 }, "no node receives a connection");
}

void
no_configuration_sends_nothing([[maybe_unused]] context& ctx)
{
  fixture f{};
  std::vector<cq::lifecycle_result> results{};
  std::optional<ctx_t> ask_ctx{};
  auto done = f.countdown(5);
  f.run([&]() {
    auto record = [&](cq::lifecycle_result r) {
      results.push_back(std::move(r));
      done();
    };
    f.cluster.conversational_query_begin_chat(begin(f.timeout), record);
    f.cluster.conversational_query_pause(chat<cq::pause_request>(handle("uuid-a"), f.timeout),
                                         record);
    f.cluster.conversational_query_resume(chat<cq::resume_request>(handle("uuid-a"), f.timeout),
                                          record);
    f.cluster.conversational_query_end(chat<cq::end_request>(handle("uuid-a"), f.timeout), record);
    f.cluster.conversational_query_ask(ask(handle("uuid-a"), f.timeout), [&](cq::stream, ctx_t c) {
      ask_ctx = std::move(c);
      done();
    });
  });

  assert_false(f.timed_out, "every operation completes within the case bound");
  assert_eq(results.size(), std::size_t{ 4 });
  for (const auto& r : results) {
    assert_error(r.ctx.base.ec, errc::common::service_not_available, r.ctx.operation);
    if (r.ctx.operation != "begin_chat") {
      assert_eq(r.next_handle.owner, std::optional<std::string>{ "uuid-a" }, r.ctx.operation);
    }
  }
  assert_true(ask_ctx.has_value(), "ask completes");
  assert_error(ask_ctx->base.ec, errc::common::service_not_available);
  assert_eq(f.a.accepted + f.b.accepted, std::size_t{ 0 }, "no node receives a connection");
}

void
one_shot_timeout_is_unambiguous_chat_timeout_is_ambiguous([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure();
  f.a.behaviour = fake_query_node::mode::silent;
  f.timeout = scaled_budget(std::chrono::milliseconds(500));
  std::optional<ctx_t> one_shot_ctx{};
  std::optional<ctx_t> ask_ctx{};
  std::optional<cq::lifecycle_result> pause_result{};
  f.run([&]() {
    auto done = f.countdown(3);
    f.cluster.conversational_query(one_shot(f.timeout), [&, done](cq::stream, ctx_t c) {
      one_shot_ctx = std::move(c);
      done();
    });
    f.cluster.conversational_query_ask(ask(handle("uuid-a"), f.timeout),
                                       [&, done](cq::stream, ctx_t c) {
                                         ask_ctx = std::move(c);
                                         done();
                                       });
    f.cluster.conversational_query_pause(chat<cq::pause_request>(handle("uuid-a"), f.timeout),
                                         [&, done](cq::lifecycle_result r) {
                                           pause_result = std::move(r);
                                           done();
                                         });
  });

  assert_false(f.timed_out, "every operation completes within the case bound");
  assert_true(one_shot_ctx && ask_ctx && pause_result, "every operation completes");
  assert_eq(f.a.requests.size(), std::size_t{ 3 }, "uuid-a reads every request");
  assert_error(one_shot_ctx->base.ec, errc::common::unambiguous_timeout, "one-shot is read-only");
  assert_error(ask_ctx->base.ec, errc::common::ambiguous_timeout, "ask is not read-only");
  assert_error(
    pause_result->ctx.base.ec, errc::common::ambiguous_timeout, "pause is not read-only");
  assert_eq(pause_result->next_handle.owner,
            std::optional<std::string>{ "uuid-a" },
            "an unknown pause outcome keeps the owner");
}

// Catches a request issued during open() being dispatched, or failed with service_not_available,
// before the bootstrap ends. uuid-b is the bootstrap node and never answers. Its bootstrap timeout
// is a multiple of the request deadline: a failed bootstrap drains held requests with
// cluster_closed, and the default bootstrap_timeout is not scaled with the case.
void
requests_during_open_wait_until_their_deadline([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure();
  f.a.behaviour = fake_query_node::mode::silent;
  f.b.behaviour = fake_query_node::mode::silent;
  f.timeout = scaled_budget(std::chrono::milliseconds(300));
  const auto origin = couchbase::core::origin{
    couchbase::core::cluster_credentials{ "u", "p" },
    couchbase::core::utils::parse_connection_string(fmt::format(
      "couchbase://127.0.0.1:{}=mcd?bootstrap_timeout={}ms", f.b.port, 4 * f.timeout.count())),
  };
  std::chrono::steady_clock::time_point deadline{};
  std::optional<cq::lifecycle_result> begin_result{};
  std::optional<ctx_t> one_shot_ctx{};
  std::optional<couchbase::core::operations::query_response> query_resp{};
  std::array<std::chrono::steady_clock::time_point, 3> completed_at{};
  f.run([&]() {
    auto done = f.countdown(3);
    f.cluster.open(origin, [](std::error_code) {
    });
    deadline = std::chrono::steady_clock::now() + f.timeout;
    f.cluster.conversational_query_begin_chat(begin(f.timeout), [&, done](cq::lifecycle_result r) {
      completed_at[0] = std::chrono::steady_clock::now();
      begin_result = std::move(r);
      done();
    });
    f.cluster.conversational_query(one_shot(f.timeout), [&, done](cq::stream, ctx_t c) {
      completed_at[1] = std::chrono::steady_clock::now();
      one_shot_ctx = std::move(c);
      done();
    });
    couchbase::core::operations::query_request query{};
    query.statement = "SELECT 1";
    query.timeout = f.timeout;
    f.cluster.execute(std::move(query),
                      [&, done](couchbase::core::operations::query_response resp) {
                        completed_at[2] = std::chrono::steady_clock::now();
                        query_resp = std::move(resp);
                        done();
                      });
  });

  assert_false(f.timed_out, "every request completes within the case bound");
  assert_true(begin_result && one_shot_ctx && query_resp, "every request completes");
  assert_error(begin_result->ctx.base.ec, errc::common::unambiguous_timeout, "begin_chat");
  assert_error(one_shot_ctx->base.ec, errc::common::unambiguous_timeout, "one-shot");
  assert_error(query_resp->ctx.ec, errc::common::unambiguous_timeout, "query_request");
  for (const auto& at : completed_at) {
    assert_true(at >= deadline, "a held request completes no earlier than its deadline");
  }
  assert_eq(f.a.accepted, std::size_t{ 0 }, "the Query node receives no connection");
}

// A success, and a captured server error (nl_chat_wrong_user, HTTP 401) whose context comes
// through the failed-dispatch branch with the response body.
void
error_context_redacts_credentials([[maybe_unused]] context& ctx)
{
  const std::string password = "pw-0d1f5e";
  const std::string api_key = "api-key-7c2a9b";
  for (const std::string response : { "oneshot_executed", "ask_as_other_user" }) {
    const bool server_error = response == "ask_as_other_user";
    fixture f{};
    f.configure();
    f.a.response = fixture_response(response);
    std::vector<ctx_t> contexts{};
    f.run([&]() {
      auto done = f.countdown(2);
      auto capella = one_shot(f.timeout);
      capella.model.credential = cq::capella_credential{ "user@example.com", password, "org-1" };
      auto direct = one_shot(f.timeout);
      direct.model.model = cq::model_options{};
      direct.model.model->provider = "openai";
      direct.model.model->name = "gpt-4o";
      direct.model.credential = cq::api_key_credential{ api_key };
      for (auto* request : { &capella, &direct }) {
        f.cluster.conversational_query(std::move(*request),
                                       [&, done](cq::stream s, ctx_t start_ctx) {
                                         if (start_ctx.base.ec) {
                                           contexts.push_back(std::move(start_ctx));
                                           return done();
                                         }
                                         cq::drain(std::move(s), [&, done](cq::buffered_result r) {
                                           contexts.push_back(std::move(r.ctx));
                                           done();
                                         });
                                       });
      }
    });

    assert_false(f.timed_out, "both requests complete within the case bound");
    assert_eq(contexts.size(), std::size_t{ 2 });
    std::string sent{};
    for (const auto& request : f.a.requests) {
      sent += request;
    }
    assert_true(sent.find(password) != std::string::npos, "the password is sent");
    assert_true(sent.find(api_key) != std::string::npos, "the api key is sent");
    for (const auto& c : contexts) {
      if (server_error) {
        assert_error(c.base.ec, errc::common::authentication_failure, response);
        assert_true(c.base.http_body.find("19241") != std::string::npos,
                    "the context carries the response body");
      } else {
        assert_success(c.base.ec, "the one-shot succeeds");
      }
      assert_true(c.base.parameters.has_value(), "the parameters are reported");
      const auto& parameters = c.base.parameters.value();
      assert_true(parameters.find("USING AI") != std::string::npos, "the statement is kept");
      for (const auto& forbidden :
           { password, api_key, std::string{ "natural_cred" }, std::string{ "natural_config" } }) {
        assert_true(parameters.find(forbidden) == std::string::npos, forbidden);
      }
      const auto formatted = fmt::format("{}", c);
      assert_true(formatted.find(password) == std::string::npos, "no password in fmt output");
      assert_true(formatted.find(api_key) == std::string::npos, "no api key in fmt output");
      assert_true(formatted.find(R"("operation":"query")") != std::string::npos,
                  "fmt output names the operation");
    }
  }
}

void
chat_currently_unavailable_context_carries_chat_id_owner_operation([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure();
  std::optional<ctx_t> ask_ctx{};
  std::vector<cq::lifecycle_result> results{};
  auto done = f.countdown(3);
  f.run([&]() {
    f.cluster.conversational_query_ask(ask(handle("uuid-gone"), f.timeout),
                                       [&](cq::stream, ctx_t c) {
                                         ask_ctx = std::move(c);
                                         done();
                                       });
    auto record = [&](cq::lifecycle_result r) {
      results.push_back(std::move(r));
      done();
    };
    f.cluster.conversational_query_pause(chat<cq::pause_request>(handle("uuid-gone"), f.timeout),
                                         record);
    f.cluster.conversational_query_end(chat<cq::end_request>(handle("uuid-gone"), f.timeout),
                                       record);
  });

  assert_false(f.timed_out, "every operation completes within the case bound");
  assert_true(ask_ctx.has_value(), "ask completes");
  assert_error(ask_ctx->base.ec, errc::query::conversational_chat_currently_unavailable);
  assert_eq(ask_ctx->chat_id, std::optional{ chat_id });
  assert_eq(ask_ctx->owner, std::optional<std::string>{ "uuid-gone" });
  assert_eq(ask_ctx->operation, std::string{ "ask" });
  assert_eq(results.size(), std::size_t{ 2 });
  std::vector<std::string> operations{};
  for (const auto& r : results) {
    assert_error(r.ctx.base.ec, errc::query::conversational_chat_currently_unavailable);
    assert_eq(r.ctx.chat_id, std::optional{ chat_id });
    assert_eq(r.ctx.owner, std::optional<std::string>{ "uuid-gone" });
    assert_eq(r.next_handle.owner, std::optional<std::string>{ "uuid-gone" });
    operations.push_back(r.ctx.operation);
  }
  std::sort(operations.begin(), operations.end());
  assert_eq(operations, std::vector<std::string>{ "end", "pause" });
  assert_eq(f.a.accepted, std::size_t{ 0 }, "no node receives a connection");
}

void
protostellar_cluster_refuses_every_entry_point([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  // A listener on the couchbase2 endpoint, so a connection attempt would be counted.
  asio::ip::tcp::acceptor listener{
    io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
  };
  const auto port = listener.local_endpoint().port();
  std::size_t accepted = 0;
  asio::ip::tcp::socket peer{ io };
  listener.async_accept(peer, [&accepted](std::error_code ec) {
    if (!ec) {
      ++accepted;
    }
  });
  couchbase::core::cluster cluster{ io };
  cluster.open(couchbase::core::origin{ couchbase::core::cluster_credentials{},
                                        couchbase::core::utils::parse_connection_string(
                                          fmt::format("couchbase2://127.0.0.1:{}", port)) },
               [](std::error_code) {
               });

  std::vector<std::error_code> errors{};
  auto record = [&errors](cq::lifecycle_result r) {
    errors.push_back(r.ctx.base.ec);
  };
  cluster.conversational_query(one_shot(std::chrono::seconds(1)), [&errors](cq::stream, ctx_t c) {
    errors.push_back(c.base.ec);
  });
  cluster.conversational_query_ask(ask(handle("uuid-a"), std::chrono::seconds(1)),
                                   [&errors](cq::stream, ctx_t c) {
                                     errors.push_back(c.base.ec);
                                   });
  cluster.conversational_query_begin_chat(begin(std::chrono::seconds(1)), record);
  cluster.conversational_query_pause(
    chat<cq::pause_request>(handle("uuid-a"), std::chrono::seconds(1)), record);
  cluster.conversational_query_resume(
    chat<cq::resume_request>(handle("uuid-a"), std::chrono::seconds(1)), record);
  cluster.conversational_query_end(chat<cq::end_request>(handle("uuid-a"), std::chrono::seconds(1)),
                                   record);

  assert_eq(errors.size(), std::size_t{ 6 }, "every entry point completes before returning");
  for (const auto& ec : errors) {
    assert_error(ec, errc::common::feature_not_available);
  }

  io.run_for(scaled_budget(std::chrono::milliseconds(500)));
  assert_eq(accepted, std::size_t{ 0 }, "no entry point connects to the endpoint");

  cluster.close([&io]() {
    io.stop();
  });
  io.restart();
  io.run_for(scaled_budget(std::chrono::seconds(2)));
}

void
pull_all_batches(cq::stream s,
                 std::shared_ptr<pulled> into,
                 std::function<void(cq::stream, std::shared_ptr<pulled>)> done)
{
  auto next = s;
  next.next_rows(16,
                 [s = std::move(s), into, done = std::move(done)](std::vector<std::string> batch,
                                                                  std::error_code ec) mutable {
                   if (batch.empty()) {
                     into->ec = ec;
                     return done(std::move(s), into);
                   }
                   for (auto& row : batch) {
                     into->rows.push_back(std::move(row));
                   }
                   pull_all_batches(std::move(s), into, std::move(done));
                 });
}

void
next_rows_rejects_concurrent_pull_without_corrupting_context([[maybe_unused]] context& ctx)
{
  fixture f{};
  f.configure();
  f.a.response = fixture_response("oneshot_executed");
  std::error_code overlap_ec{};
  std::optional<pulled> result{};
  std::optional<ctx_t> final_ctx{};

  f.run([&]() {
    auto done = f.countdown(1);
    f.cluster.conversational_query(one_shot(f.timeout), [&, done](cq::stream s, ctx_t start_ctx) {
      assert_success(start_ctx.base.ec, "one-shot starts cleanly");
      pull_all_batches(s,
                       std::make_shared<pulled>(),
                       [&, done](cq::stream ended, std::shared_ptr<pulled> drained) {
                         result = std::move(*drained);
                         final_ctx = ended.context();
                         done();
                       });
      s.next_rows(16, [&overlap_ec](std::vector<std::string> batch, std::error_code ec) {
        assert_true(batch.empty(), "overlapping next_rows yields no rows");
        overlap_ec = ec;
      });
    });
  });

  assert_false(f.timed_out, "the stream completes within the case bound");
  assert_error(overlap_ec, errc::common::invalid_argument, "concurrent pull is invalid_argument");
  assert_true(result.has_value(), "in-flight pull finishes");
  assert_success(result->ec, "in-flight pull finishes cleanly");
  assert_eq(result->rows.size(), std::size_t{ 2 }, "all rows are delivered");
  assert_true(final_ctx.has_value(), "context is captured");
  assert_success(final_ctx->base.ec, "rejected concurrent pull does not corrupt context().base.ec");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      // Loopback connects; each case is bounded at four scaled seconds inside the case.
      { CASE(buffered_equals_drained_stream), {}, timeout::network },
      { CASE(stream_exposes_generated_statement_before_first_row), {}, timeout::network },
      { CASE(begin_records_dispatched_owner_and_chat_id), {}, timeout::network },
      { CASE(begin_without_chat_id_is_parsing_failure), {}, timeout::network },
      { CASE(ask_reaches_the_owner), {}, timeout::network },
      { CASE(resume_19255_sets_owner), {}, timeout::network },
      { CASE(resume_cache_full_keeps_both_codes), {}, timeout::network },
      { CASE(pause_success_clears_owner), {}, timeout::network },
      { CASE(resume_unknown_outcome_sets_owner), {}, timeout::network },
      { CASE(refused_connection_keeps_the_handle), {}, timeout::network },
      { CASE(begin_node_leaving_before_reconnect_is_service_not_available), {}, timeout::network },
      { CASE(owner_leaving_before_reconnect_is_chat_currently_unavailable), {}, timeout::network },
      { CASE(resume_owner_leaving_before_reconnect_is_service_not_available),
        {},
        timeout::network },
      { CASE(one_shot_without_a_query_node_is_service_not_available), {}, timeout::network },
      { CASE(empty_stream_members_are_safe) },
      { CASE(no_configuration_sends_nothing), {}, timeout::network },
      { CASE(one_shot_timeout_is_unambiguous_chat_timeout_is_ambiguous), {}, timeout::network },
      { CASE(requests_during_open_wait_until_their_deadline), {}, timeout::network },
      { CASE(error_context_redacts_credentials), {}, timeout::network },
      { CASE(chat_currently_unavailable_context_carries_chat_id_owner_operation),
        {},
        timeout::network },
      { CASE(protostellar_cluster_refuses_every_entry_point), {}, timeout::network },
      // Two fixtures, each bounded at four scaled seconds.
      { CASE(no_results_response_drains_cleanly), {}, timeout::slow },
      { CASE(next_rows_rejects_concurrent_pull_without_corrupting_context), {}, timeout::network },
    },
  };
}

} // namespace couchbase::test
