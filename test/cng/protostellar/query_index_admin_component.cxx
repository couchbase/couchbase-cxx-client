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

// Component-level query-index-admin tests (CXXCBC-901, CXXCBC-1250):
//   - Pre-dispatch refusal of a conditional secondary index completes on the io_context rather than
//     inline out of execute(), so callers always hold pending_call before their handler runs.
//   - Secondary CreateIndex sends backtick-quoted keys by default (1 RPC on verbatim gateways) and
//     falls back once to unquoted plain ASCII identifiers when an auto-quoting gateway rejects the
//     quoted form with a N1QL 3000 double-backtick syntax error.

#include "framework/test_registry.hxx"

#include "callback_queue_keepalive.hxx"
#include "core/cluster_credentials.hxx"
#include "core/operations/management/query_index_create.hxx"
#include "core/protostellar/component.hxx"

#include <couchbase/error_codes.hxx>

#include <couchbase/admin/query/v1/query.grpc.pb.h>

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>

#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/server_builder.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
namespace om = ::couchbase::core::operations::management;
using ::couchbase::core::cluster_credentials;
using ::couchbase::core::protostellar::component;
using ::couchbase::core::protostellar::component_config;
using namespace std::chrono_literals;

[[nodiscard]] auto
conditional_secondary_index() -> om::query_index_create_request
{
  om::query_index_create_request request{};
  request.bucket_name = "travel";
  request.index_name = "ix";
  request.keys = { "country" };
  request.condition = R"(country = "US")";
  request.client_context_id = "ctx-42";
  return request;
}

void
a_refused_index_completes_on_the_io_context([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  component comp{
    io,
    component_config{
      grpc::CreateChannel("127.0.0.1:1", grpc::InsecureChannelCredentials()),
      cluster_credentials{},
      { 5000ms },
    },
  };

  int completions = 0;
  std::optional<om::query_index_create_response> outcome{};
  const auto call =
    comp.execute(conditional_secondary_index(), [&completions, &outcome](auto response) {
      ++completions;
      outcome = std::move(response);
    });

  assert_false(outcome.has_value(), "the refusal is not delivered inline out of execute()");

  // A call refused before dispatch has no gRPC context to cancel, and the queued completion is
  // owed to the caller either way.
  call.cancel();

  assert_true(io.poll() > 0, "the refusal is queued on the io context");
  assert_eq(completions, 1, "and delivered exactly once, cancelled or not");
  assert_true(outcome->ctx.ec == errc::common::feature_not_available,
              "a conditional secondary index has no couchbase2 encoding");
  assert_eq(outcome->ctx.client_context_id,
            std::string{ "ctx-42" },
            "a response that never reached the server still correlates to the request");
}

class fake_query_admin_service final
  : public ::couchbase::admin::query::v1::QueryAdminService::Service
{
public:
  using create_handler =
    std::function<grpc::Status(grpc::ServerContext*,
                               const ::couchbase::admin::query::v1::CreateIndexRequest&)>;

  explicit fake_query_admin_service(create_handler handler)
    : handler_{ std::move(handler) }
  {
  }

  auto CreateIndex(grpc::ServerContext* context,
                   const ::couchbase::admin::query::v1::CreateIndexRequest* request,
                   ::couchbase::admin::query::v1::CreateIndexResponse* /* response */)
    -> grpc::Status override
  {
    {
      const std::scoped_lock lock{ mutex_ };
      received_fields_.emplace_back(request->fields().begin(), request->fields().end());
    }
    return handler_(context, *request);
  }

  [[nodiscard]] auto received_fields() const -> std::vector<std::vector<std::string>>
  {
    const std::scoped_lock lock{ mutex_ };
    return received_fields_;
  }

private:
  create_handler handler_;
  mutable std::mutex mutex_{};
  std::vector<std::vector<std::string>> received_fields_{};
};

auto
run_create(fake_query_admin_service::create_handler server_handler,
           std::vector<std::string> keys,
           bool cancel_immediately = false)
  -> std::pair<om::query_index_create_response, std::vector<std::vector<std::string>>>
{
  pin_callback_queue();
  fake_query_admin_service service{ std::move(server_handler) };
  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  auto server = builder.BuildAndStart();

  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{
    io,
    component_config{
      server->InProcessChannel(grpc::ChannelArguments{}),
      cluster_credentials{},
      { 5000ms },
    },
  };

  om::query_index_create_request request{};
  request.bucket_name = "travel";
  request.index_name = "ix_fields";
  request.keys = std::move(keys);
  request.client_context_id = "ctx-create";

  std::optional<om::query_index_create_response> outcome{};
  const auto call = comp.execute(request, [&outcome, &work](auto response) {
    outcome = std::move(response);
    work.reset();
  });
  if (cancel_immediately) {
    call.cancel();
  }
  io.run();
  comp.close();
  server->Shutdown(std::chrono::system_clock::now());
  server->Wait();

  assert_true(outcome.has_value(), "create_index completed");
  assert_eq(outcome->ctx.client_context_id,
            std::string{ "ctx-create" },
            "client_context_id preserved on completion");
  return { std::move(*outcome), service.received_fields() };
}

void
verbatim_gateway_succeeds_in_one_quoted_rpc([[maybe_unused]] context& ctx)
{
  auto [resp, attempts] = run_create(
    [](grpc::ServerContext*, const auto&) {
      return grpc::Status::OK;
    },
    { "fieldA", "select", "two words" });

  assert_false(static_cast<bool>(resp.ctx.ec), "create_index succeeded");
  assert_eq(attempts.size(), std::size_t{ 1 }, "verbatim gateway uses a single RPC");
  assert_true(attempts[0] == std::vector<std::string>{ "`fieldA`", "`select`", "`two words`" },
              "first attempt sends backtick-quoted keys");
}

void
auto_quoting_gateway_falls_back_once_for_plain_identifiers([[maybe_unused]] context& ctx)
{
  auto [resp, attempts] = run_create(
    [](grpc::ServerContext*, const auto& req) -> grpc::Status {
      for (const auto& f : req.fields()) {
        if (!f.empty() && f.front() == '`') {
          return { grpc::StatusCode::UNKNOWN,
                   "An unknown query error occurred (descs: 3000 - syntax error - line 1, column "
                   "3, near '``', at: " +
                     f.substr(1, f.size() - 2) + ")." };
        }
      }
      return grpc::Status::OK;
    },
    { "fieldA", "select", "filter", "user" });

  assert_false(static_cast<bool>(resp.ctx.ec), "unquoted fallback succeeded");
  assert_eq(attempts.size(), std::size_t{ 2 }, "two RPCs: quoted attempt then unquoted fallback");
  assert_true(attempts[0] ==
                std::vector<std::string>{ "`fieldA`", "`select`", "`filter`", "`user`" },
              "attempt 1 sends backtick-quoted keys");
  assert_true(attempts[1] == std::vector<std::string>{ "fieldA", "select", "filter", "user" },
              "attempt 2 retries with unquoted plain identifiers including SQL++ keywords");
}

void
non_plain_and_hostile_keys_never_retry_unquoted([[maybe_unused]] context& ctx)
{
  const auto double_backtick_err = [](grpc::ServerContext*, const auto&) -> grpc::Status {
    return { grpc::StatusCode::INTERNAL,
             "3000 - syntax error - line 1, column 3, near '``', at: key" };
  };

  for (const auto& keys : std::vector<std::vector<std::string>>{
         { "a`,`b" },
         { "two words" },
         { "`already`" },
         { "fieldA", "a`,`b" },
       }) {
    auto [resp, attempts] = run_create(double_backtick_err, keys);
    assert_true(resp.ctx.ec == errc::common::internal_server_failure,
                "original gateway error is surfaced");
    assert_eq(attempts.size(), std::size_t{ 1 }, "non-plain keys never issue an unquoted retry");
  }
}

void
non_syntax_errors_never_retry_unquoted([[maybe_unused]] context& ctx)
{
  {
    auto [resp, attempts] = run_create(
      [](grpc::ServerContext*, const auto&) -> grpc::Status {
        return { grpc::StatusCode::ALREADY_EXISTS, "index already exists" };
      },
      { "fieldA" });
    assert_true(static_cast<bool>(resp.ctx.ec), "already-exists error surfaced");
    assert_eq(attempts.size(), std::size_t{ 1 }, "ALREADY_EXISTS does not trigger fallback");
  }
  {
    auto [resp, attempts] = run_create(
      [](grpc::ServerContext*, const auto&) -> grpc::Status {
        return { grpc::StatusCode::INTERNAL, "internal backend error" };
      },
      { "fieldA" });
    assert_true(resp.ctx.ec == errc::common::internal_server_failure, "internal error surfaced");
    assert_eq(attempts.size(),
              std::size_t{ 1 },
              "generic INTERNAL error without N1QL 3000 double-backtick text does not retry");
  }
}

void
cancelled_create_index_does_not_launch_unquoted_fallback([[maybe_unused]] context& ctx)
{
  auto [resp, attempts] = run_create(
    [](grpc::ServerContext*, const auto&) -> grpc::Status {
      return { grpc::StatusCode::UNKNOWN,
               "3000 - syntax error - line 1, column 3, near '``', at: fieldA" };
    },
    { "fieldA" },
    /* cancel_immediately */ true);

  assert_true(static_cast<bool>(resp.ctx.ec), "cancelled create_index failed");
  assert_true(attempts.size() <= std::size_t{ 1 }, "cancellation suppresses fallback attempt");
}

void
cancelling_during_unquoted_fallback_cancels_second_rpc([[maybe_unused]] context& ctx)
{
  pin_callback_queue();
  std::promise<void> second_entered{};
  auto second_entered_future = second_entered.get_future();
  std::atomic<bool> second_cancelled{ false };
  std::atomic<int> call_count{ 0 };

  fake_query_admin_service service{
    [&second_entered, &second_cancelled, &call_count](
      grpc::ServerContext* server_ctx,
      const ::couchbase::admin::query::v1::CreateIndexRequest&) -> grpc::Status {
      if (call_count.fetch_add(1) == 0) {
        return { grpc::StatusCode::UNKNOWN,
                 "3000 - syntax error - line 1, column 3, near '``', at: fieldA" };
      }
      second_entered.set_value();
      const auto stop_at = std::chrono::steady_clock::now() + 3000ms;
      while (!server_ctx->IsCancelled() && std::chrono::steady_clock::now() < stop_at) {
        std::this_thread::sleep_for(5ms);
      }
      if (server_ctx->IsCancelled()) {
        second_cancelled.store(true);
        return { grpc::StatusCode::CANCELLED, "cancelled" };
      }
      return grpc::Status::OK;
    },
  };
  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  auto server = builder.BuildAndStart();

  asio::io_context io;
  auto work = asio::make_work_guard(io);
  component comp{
    io,
    component_config{
      server->InProcessChannel(grpc::ChannelArguments{}),
      cluster_credentials{},
      { 5000ms },
    },
  };

  std::thread io_thread{ [&io]() {
    io.run();
  } };

  om::query_index_create_request request{};
  request.bucket_name = "travel";
  request.index_name = "ix_fields";
  request.keys = { "fieldA" };
  request.client_context_id = "ctx-cancel-second";

  std::atomic<int> completions{ 0 };
  std::optional<om::query_index_create_response> outcome{};
  std::promise<void> completed{};
  auto completed_future = completed.get_future();

  const auto start = std::chrono::steady_clock::now();
  const auto call = comp.execute(request, [&completions, &outcome, &completed](auto response) {
    if (completions.fetch_add(1) == 0) {
      outcome = std::move(response);
      completed.set_value();
    }
  });

  const bool second_arrived = second_entered_future.wait_for(2000ms) == std::future_status::ready;
  call.cancel();
  const bool completed_in_time = completed_future.wait_for(2000ms) == std::future_status::ready;
  const auto elapsed = std::chrono::steady_clock::now() - start;

  work.reset();
  io_thread.join();
  comp.close();
  server->Shutdown(std::chrono::system_clock::now());
  server->Wait();

  assert_true(second_arrived, "unquoted fallback attempt reached server");
  assert_true(completed_in_time, "cancelled fallback completed before its timeout");

  assert_eq(completions.load(), 1, "handler completed exactly once");
  assert_true(second_cancelled.load(), "second RPC server context observed cancellation");
  assert_eq(service.received_fields().size(), std::size_t{ 2 }, "both attempts reached server");
  assert_true(outcome.has_value(), "completion outcome recorded");
  assert_true(outcome->ctx.ec == errc::common::request_canceled,
              "cancelled fallback reports request_canceled");
  assert_eq(outcome->ctx.client_context_id,
            std::string{ "ctx-cancel-second" },
            "client_context_id preserved on fallback cancellation");
  assert_true(elapsed < 4000ms, "cancellation finished well before the 5000ms RPC deadline");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_refused_index_completes_on_the_io_context) },
      { CASE(verbatim_gateway_succeeds_in_one_quoted_rpc) },
      { CASE(auto_quoting_gateway_falls_back_once_for_plain_identifiers) },
      { CASE(non_plain_and_hostile_keys_never_retry_unquoted) },
      { CASE(non_syntax_errors_never_retry_unquoted) },
      { CASE(cancelled_create_index_does_not_launch_unquoted_fallback) },
      { CASE(cancelling_during_unquoted_fallback_cancels_second_rpc) },
    },
  };
}

} // namespace couchbase::test
