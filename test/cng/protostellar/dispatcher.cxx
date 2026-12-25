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

// Tests for the gRPC<->asio bridge (CXXCBC-889). Drives a real unary RPC against an
// in-process gRPC server and asserts: the completion handler runs on the io_context thread; a
// client deadline surfaces as DEADLINE_EXCEEDED; pending_call::cancel() surfaces as CANCELLED; and
// destroying the dispatcher with a call still in flight cancels and drains it rather than blocking.
// Env-agnostic (no external server).

#include "framework/test_registry.hxx"

#include "callback_queue_keepalive.hxx"

#include "core/protostellar/dispatcher.hxx"

#include <couchbase/kv/v1/kv.grpc.pb.h>

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>

#include <grpcpp/server_builder.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <thread>

namespace couchbase::test
{
namespace
{
namespace kv = ::couchbase::kv::v1;
using ::couchbase::core::protostellar::dispatcher;
using namespace std::chrono_literals;

// Minimal KvService server. Get echoes the key into the value; an optional delay lets the
// deadline/cancellation paths be exercised (the delay loop honours server-side cancellation so
// server shutdown does not block).
class test_kv_service final : public kv::KvService::Service
{
public:
  explicit test_kv_service(std::chrono::milliseconds delay,
                           grpc::Status reply_status = grpc::Status::OK)
    : delay_{ delay }
    , reply_status_{ std::move(reply_status) }
  {
  }

  auto Get(grpc::ServerContext* context, const kv::GetRequest* request, kv::GetResponse* response)
    -> grpc::Status override
  {
    if (delay_.count() > 0) {
      const auto deadline = std::chrono::steady_clock::now() + delay_;
      while (std::chrono::steady_clock::now() < deadline) {
        if (context->IsCancelled()) {
          return { grpc::StatusCode::CANCELLED, "cancelled" };
        }
        std::this_thread::sleep_for(10ms);
      }
    }
    if (!reply_status_.ok()) {
      return reply_status_;
    }
    response->set_content_uncompressed("value:" + request->key());
    response->set_cas(0xdead'beefULL);
    return grpc::Status::OK;
  }

private:
  std::chrono::milliseconds delay_;
  grpc::Status reply_status_;
};

// Owns an in-process gRPC server and hands out channels to it.
class in_process_server : private pins_callback_queue
{
public:
  explicit in_process_server(std::chrono::milliseconds delay,
                             grpc::Status reply_status = grpc::Status::OK)
    : service_{ delay, std::move(reply_status) }
  {
    grpc::ServerBuilder builder;
    builder.RegisterService(&service_);
    server_ = builder.BuildAndStart();
  }

  in_process_server(const in_process_server&) = delete;
  in_process_server(in_process_server&&) = delete;
  auto operator=(const in_process_server&) -> in_process_server& = delete;
  auto operator=(in_process_server&&) -> in_process_server& = delete;

  ~in_process_server()
  {
    // Immediate deadline: cancels the in-flight (possibly sleeping) call rather than waiting it
    // out.
    server_->Shutdown(std::chrono::system_clock::now());
    server_->Wait();
  }

  [[nodiscard]] auto channel() -> std::shared_ptr<grpc::Channel>
  {
    return server_->InProcessChannel(grpc::ChannelArguments{});
  }

private:
  test_kv_service service_;
  std::unique_ptr<grpc::Server> server_;
};

// Issue a single Get through the dispatcher and pump the io_context (via a work guard, so there
// is no run()-before-post race) until the handler fires. Returns the status, the response, and
// the thread the handler ran on.
struct call_outcome {
  grpc::Status status{};
  kv::GetResponse response{};
  std::thread::id handler_thread{};
};

auto
run_get(std::chrono::milliseconds timeout, in_process_server& server, bool cancel_immediately)
  -> call_outcome
{
  asio::io_context io;
  auto work = asio::make_work_guard(io);
  dispatcher disp{ io, server.channel() };
  auto stub = kv::KvService::NewStub(disp.channel());

  kv::GetRequest request;
  request.set_key("k1");

  call_outcome outcome;
  const auto pending = disp.unary<kv::GetResponse>(
    timeout,
    [&](grpc::ClientContext& ctx,
        kv::GetResponse& response,
        std::function<void(grpc::Status)> callback) {
      stub->async()->Get(&ctx, &request, &response, std::move(callback));
    },
    [&](grpc::Status status, kv::GetResponse response) {
      outcome.status = std::move(status);
      outcome.response = std::move(response);
      outcome.handler_thread = std::this_thread::get_id();
      work.reset(); // let io.run() return
    });

  if (cancel_immediately) {
    pending.cancel();
  }

  io.run();
  return outcome;
}

void
delivers_response_on_io_thread([[maybe_unused]] context& ctx)
{
  in_process_server server{ 0ms };
  const auto run_thread = std::this_thread::get_id();
  const auto outcome = run_get(timeout::network, server, /*cancel_immediately=*/false);

  assert_true(outcome.status.ok(), "unary call succeeds");
  assert_eq(outcome.response.content_uncompressed(),
            std::string{ "value:k1" },
            "response body round-trips");
  assert_eq(outcome.response.cas(), 0xdead'beefULL, "cas round-trips");
  assert_true(outcome.handler_thread == run_thread, "handler ran on the io_context thread");
}

void
deadline_surfaces_as_deadline_exceeded([[maybe_unused]] context& ctx)
{
  in_process_server server{ 2000ms }; // server delays well beyond the client deadline
  const auto outcome = run_get(100ms, server, /*cancel_immediately=*/false);
  assert_true(outcome.status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED,
              "short deadline yields DEADLINE_EXCEEDED");
}

// Regression test for the review finding on this PR: unary() used to set a deadline only when the
// timeout was positive, so a caller whose budget was already spent got a call with *no* deadline --
// one that runs until the channel breaks, and that cluster::close() then blocks on. The server here
// delays well past any deadline, so without the clamp the call would wait the delay out and come
// back OK; the elapsed check is what separates "the deadline fired" from "something else failed".
//
// Every caller in component.cxx already rejects a non-positive timeout before dispatch, so this
// covers the primitive's own guarantee rather than a reachable production path.
void
a_non_positive_timeout_expires_the_call_rather_than_removing_the_deadline(
  [[maybe_unused]] context& ctx)
{
  in_process_server server{ 2000ms };
  for (const auto timeout : { 0ms, -1ms, -30'000ms }) {
    const auto started = std::chrono::steady_clock::now();
    const auto outcome = run_get(timeout, server, /*cancel_immediately=*/false);
    const auto elapsed = std::chrono::steady_clock::now() - started;
    assert_true(outcome.status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED,
                "a non-positive timeout expires the call instead of leaving it unbounded");
    assert_true(elapsed < 1500ms, "it expires at once rather than waiting the server out");
  }
}

void
cancellation_surfaces_as_cancelled([[maybe_unused]] context& ctx)
{
  in_process_server server{ 2000ms };
  const auto outcome = run_get(timeout::network, server, /*cancel_immediately=*/true);
  assert_true(outcome.status.error_code() == grpc::StatusCode::CANCELLED,
              "cancelled call yields CANCELLED");
}

// The three cases above never reach ~dispatcher() with a call outstanding: each pumps io.run() to
// completion, so the handler has fired and the call has deregistered itself before the dispatcher
// is destroyed, leaving cancel_and_drain() nothing to cancel or wait for. This case destroys the
// dispatcher while the call is still on gRPC's threadpool -- by never running the io_context at all
// -- so the destructor has to TryCancel the call and block until its completion callback has run.
// The channel, stub and request are declared outside the inner block deliberately: the call is
// still in flight when the block ends, so they have to outlive the dispatcher whose destructor
// drains it.
void
destructor_cancels_and_drains_an_in_flight_call([[maybe_unused]] context& ctx)
{
  in_process_server server{ 2000ms }; // the server outlasts the drain unless the call is cancelled
  const auto channel = server.channel();
  auto stub = kv::KvService::NewStub(channel);

  kv::GetRequest request;
  request.set_key("k1");

  auto handler_ran = false;
  const auto started = std::chrono::steady_clock::now();
  asio::io_context io;
  {
    dispatcher disp{ io, channel };
    disp.unary<kv::GetResponse>(
      timeout::network,
      [&](grpc::ClientContext& ctx,
          kv::GetResponse& response,
          std::function<void(grpc::Status)> callback) {
        stub->async()->Get(&ctx, &request, &response, std::move(callback));
      },
      [&](grpc::Status, kv::GetResponse) {
        handler_ran = true;
      });
    // No io.run() here, which is the point: the completion is posted but never executed, so the
    // call is genuinely in flight when ~dispatcher() runs.
  }
  const auto elapsed = std::chrono::steady_clock::now() - started;

  assert_false(handler_ran, "the completion is queued on an io_context that is never run");
  assert_true(elapsed < 1500ms,
              "the destructor cancels the call rather than waiting out the server delay");
}

void
close_drains_in_flight_calls_and_rejects_subsequent_dispatches_inline([[maybe_unused]] context& ctx)
{
  in_process_server server{ 2000ms };
  const auto channel = server.channel();
  auto stub = kv::KvService::NewStub(channel);

  kv::GetRequest request;
  request.set_key("k1");

  asio::io_context io;
  dispatcher disp{ io, channel };

  bool drained_handler_ran = false;
  disp.unary<kv::GetResponse>(
    timeout::network,
    [&](grpc::ClientContext& call_ctx,
        kv::GetResponse& response,
        std::function<void(grpc::Status)> callback) {
      stub->async()->Get(&call_ctx, &request, &response, std::move(callback));
    },
    [&](grpc::Status, kv::GetResponse) {
      drained_handler_ran = true;
    });

  const auto started = std::chrono::steady_clock::now();
  disp.close();
  const auto elapsed = std::chrono::steady_clock::now() - started;

  assert_false(drained_handler_ran,
               "in-flight completion is posted onto io rather than run inline");
  assert_true(elapsed < 1500ms, "close() cancels and drains in-flight calls immediately");

  // Subsequent dispatches and post_or_invoke() calls run inline on the calling thread without
  // touching io or launching gRPC calls.
  bool late_unary_ran = false;
  grpc::Status late_status{};
  std::thread::id late_thread{};
  disp.unary<kv::GetResponse>(
    timeout::network,
    [&](grpc::ClientContext& call_ctx,
        kv::GetResponse& response,
        std::function<void(grpc::Status)> callback) {
      stub->async()->Get(&call_ctx, &request, &response, std::move(callback));
    },
    [&](grpc::Status status, kv::GetResponse) {
      late_unary_ran = true;
      late_status = std::move(status);
      late_thread = std::this_thread::get_id();
    });

  bool post_ran_inline = false;
  disp.post_or_invoke([&]() {
    post_ran_inline = true;
  });

  // close() is idempotent.
  disp.close();

  assert_true(late_unary_ran, "unary() after close() completes inline without running io");
  assert_true(late_status.error_code() == grpc::StatusCode::CANCELLED,
              "unary() after close() reports CANCELLED");
  assert_true(late_thread == std::this_thread::get_id(),
              "unary() after close() invokes handler on the calling thread");
  assert_true(post_ran_inline, "post_or_invoke() after close() invokes inline without touching io");
}

void
normalize_completion_status_reclassifies_expired_server_cancel([[maybe_unused]] context& ctx)
{
  using ::couchbase::core::protostellar::call_deadline;
  using ::couchbase::core::protostellar::normalize_completion_status;

  const auto now = gpr_now(GPR_CLOCK_MONOTONIC);
  const auto past = gpr_time_sub(now, gpr_time_from_millis(1, GPR_TIMESPAN));
  const auto future = gpr_time_add(now, gpr_time_from_seconds(60, GPR_TIMESPAN));
  const std::atomic<bool> not_canceled{ false };
  const std::atomic<bool> client_canceled{ true };

  // Non-local CANCELLED at or past the deadline becomes DEADLINE_EXCEEDED with its message intact.
  const auto expired_rst = normalize_completion_status(
    grpc::Status{ grpc::StatusCode::CANCELLED, "Received RST_STREAM with error code 8" },
    &not_canceled,
    past);
  assert_true(expired_rst.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED,
              "expired non-client CANCELLED becomes DEADLINE_EXCEEDED");
  assert_eq(expired_rst.error_message(),
            std::string{ "Received RST_STREAM with error code 8" },
            "error message is preserved");

  const auto empty_msg = normalize_completion_status(
    grpc::Status{ grpc::StatusCode::CANCELLED, "" }, &not_canceled, past);
  assert_true(empty_msg.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED,
              "expired empty-message CANCELLED becomes DEADLINE_EXCEEDED");
  assert_eq(empty_msg.error_message(),
            std::string{ "Deadline Exceeded" },
            "empty message falls back to Deadline Exceeded");

  // Null client_canceled flag is treated as not client-canceled.
  const auto null_flag = normalize_completion_status(
    grpc::Status{ grpc::StatusCode::CANCELLED, "expired" }, nullptr, past);
  assert_true(null_flag.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED,
              "null client_canceled flag reclassifies expired CANCELLED");

  // Server CANCELLED before the deadline stays CANCELLED.
  const auto early_cancel = normalize_completion_status(
    grpc::Status{ grpc::StatusCode::CANCELLED, "server cancelled" }, &not_canceled, future);
  assert_true(early_cancel.error_code() == grpc::StatusCode::CANCELLED,
              "server CANCELLED before deadline stays CANCELLED");

  // Saturated max timeout stays in the future without signed overflow.
  const auto max_deadline = call_deadline(std::chrono::milliseconds::max());
  const auto max_cancel = normalize_completion_status(
    grpc::Status{ grpc::StatusCode::CANCELLED, "server cancelled" }, &not_canceled, max_deadline);
  assert_true(max_cancel.error_code() == grpc::StatusCode::CANCELLED,
              "max timeout deadline does not wrap into the past");

  // Local client cancellation stays CANCELLED even after the deadline has passed.
  const auto local_cancel = normalize_completion_status(
    grpc::Status{ grpc::StatusCode::CANCELLED, "Cancelled" }, &client_canceled, past);
  assert_true(local_cancel.error_code() == grpc::StatusCode::CANCELLED,
              "client-initiated cancellation stays CANCELLED past deadline");

  // Non-CANCELLED statuses are untouched even past the deadline.
  const auto not_found = normalize_completion_status(
    grpc::Status{ grpc::StatusCode::NOT_FOUND, "missing" }, &not_canceled, past);
  assert_true(not_found.error_code() == grpc::StatusCode::NOT_FOUND,
              "non-CANCELLED status is never rewritten");
}

void
server_cancel_before_deadline_stays_cancelled([[maybe_unused]] context& ctx)
{
  in_process_server server{ 0ms, grpc::Status{ grpc::StatusCode::CANCELLED, "server cancelled" } };
  const auto outcome = run_get(timeout::network, server, /*cancel_immediately=*/false);
  assert_true(outcome.status.error_code() == grpc::StatusCode::CANCELLED,
              "immediate server CANCELLED before deadline stays CANCELLED");
}

void
server_cancel_at_deadline_surfaces_as_deadline_exceeded([[maybe_unused]] context& ctx)
{
  using ::couchbase::core::protostellar::call_tracker;

  asio::io_context io;
  auto work = asio::make_work_guard(io);
  auto tracker = std::make_shared<call_tracker>();

  grpc::Status outcome_status{};
  dispatcher::unary_on<kv::GetResponse>(
    io,
    tracker,
    1ms,
    [](grpc::ClientContext&, kv::GetResponse&, std::function<void(grpc::Status)> callback) {
      std::this_thread::sleep_for(5ms);
      callback(grpc::Status{
        grpc::StatusCode::CANCELLED,
        "Received RST_STREAM with error code 8",
        "rst-details",
      });
    },
    [&](grpc::Status status, kv::GetResponse) {
      outcome_status = std::move(status);
      work.reset();
    });

  io.run();

  assert_true(outcome_status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED,
              "post-deadline CANCELLED in unary_on() surfaces as DEADLINE_EXCEEDED");
  assert_eq(outcome_status.error_message(),
            std::string{ "Received RST_STREAM with error code 8" },
            "unary_on() preserves peer error message");
  assert_eq(outcome_status.error_details(),
            std::string{ "rst-details" },
            "unary_on() preserves peer error details");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(delivers_response_on_io_thread), {}, timeout::network },
      { CASE(deadline_surfaces_as_deadline_exceeded), {}, timeout::network },
      { CASE(a_non_positive_timeout_expires_the_call_rather_than_removing_the_deadline),
        {},
        timeout::network },
      { CASE(cancellation_surfaces_as_cancelled), {}, timeout::network },
      { CASE(destructor_cancels_and_drains_an_in_flight_call), {}, timeout::network },
      { CASE(close_drains_in_flight_calls_and_rejects_subsequent_dispatches_inline),
        {},
        timeout::network },
      { CASE(normalize_completion_status_reclassifies_expired_server_cancel), {}, timeout::fast },
      { CASE(server_cancel_before_deadline_stays_cancelled), {}, timeout::network },
      { CASE(server_cancel_at_deadline_surfaces_as_deadline_exceeded), {}, timeout::fast },
    },
  };
}

} // namespace couchbase::test
