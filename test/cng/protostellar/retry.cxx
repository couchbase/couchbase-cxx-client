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

// Transport-level retry for non-KV couchbase2 operations (CXXCBC-906). Query/analytics/search/
// view/management requests carry no retry_context, so cluster_impl::execute_protostellar_http
// drives the retry. Drives a real core::cluster (plaintext couchbase2:// to a localhost
// QueryService) so the routing + re-dispatch is exercised end to end: a UNAVAILABLE
// (service_not_available) query is retried and then succeeds, while an INVALID_ARGUMENT query is
// delivered without a retry. The two ways the loop ends are covered as well -- an exhausted budget
// and a cluster closed mid-backoff -- since both decide what the caller is finally told.
// Env-agnostic: a local in-process-style server, no external gateway.

#define COUCHBASE_CXX_CLIENT_IGNORE_CORE_DEPRECATIONS

#include "framework/test_registry.hxx"

#include "callback_queue_keepalive.hxx"

#include "core/operations.hxx"

#include "core/analytics_stream.hxx"
#include "core/cluster.hxx"
#include "core/impl/observability_recorder.hxx"
#include "core/impl/query.hxx"
#include "core/query_stream.hxx"

#include "core/cluster_credentials.hxx"
#include "core/origin.hxx"
#include "core/protostellar/component.hxx"
#include "core/protostellar/query_proto.hxx"
#include "core/utils/connection_string.hxx"
#include "core/utils/json_stream_control.hxx"

#include <couchbase/admin/bucket/v1/bucket.grpc.pb.h>
#include <couchbase/best_effort_retry_strategy.hxx>
#include <couchbase/fail_fast_retry_strategy.hxx>

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>

#include <grpcpp/create_channel.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server_builder.h>

#include <atomic>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <system_error>
#include <thread>

namespace couchbase::test
{
namespace
{
namespace ops = ::couchbase::core::operations;
namespace bucket_admin_v1 = ::couchbase::admin::bucket::v1;
namespace query_v1 = ::couchbase::query::v1;
namespace ps = ::couchbase::core::protostellar;
using ::couchbase::core::cluster_credentials;
using ::couchbase::core::origin;
using ::couchbase::core::utils::parse_connection_string;
using ::couchbase::core::utils::json::stream_control;
using namespace std::chrono_literals;

// Statements steer the server's behavior so the test can assert exact dispatch counts:
//  "retry"           - UNAVAILABLE (-> service_not_available) once, then a success. Retryable.
//  "fatal"           - always INVALID_ARGUMENT. Non-retryable.
//  "stream-then-fail" - streams one row, then fails with UNAVAILABLE. A row_callback consumer marks
//                       the op delivered, so CXXCBC-910 rewrites the error to request_canceled,
//                       which is NOT retryable -- a partially-delivered stream must never be
//                       replayed.
//  "stall-on-retry"  - UNAVAILABLE on the first call, then stalls until cancelled on the second
//                       so the in-flight RPC deterministically hits DEADLINE_EXCEEDED.
class retry_query_service final : public query_v1::QueryService::Service
{
public:
  std::atomic<int> retry_calls{ 0 };
  std::atomic<int> retry_with_row_calls{ 0 };
  std::atomic<int> fatal_calls{ 0 };
  std::atomic<int> stream_calls{ 0 };
  std::atomic<int> always_fail_calls{ 0 };
  std::atomic<int> stall_calls{ 0 };
  std::atomic<bool> stopping{ false };
  std::promise<void> stall_entered{};
  std::atomic<bool> stall_signaled{ false };

  auto Query(grpc::ServerContext* context,
             const query_v1::QueryRequest* request,
             grpc::ServerWriter<query_v1::QueryResponse>* writer) -> grpc::Status override
  {
    if (request->statement() == "always-fail") {
      ++always_fail_calls;
      return { grpc::StatusCode::UNAVAILABLE, "temporary failure" };
    }
    if (request->statement() == "stall-immediately") {
      if (!stall_signaled.exchange(true)) {
        stall_entered.set_value();
      }
      const auto give_up_by = std::chrono::steady_clock::now() + 30s;
      while (!context->IsCancelled() && !stopping.load() &&
             std::chrono::steady_clock::now() < give_up_by) {
        std::this_thread::sleep_for(5ms);
      }
      return { grpc::StatusCode::UNAVAILABLE, "still stalled" };
    }
    if (request->statement() == "stall-on-retry") {
      if (++stall_calls == 1) {
        return { grpc::StatusCode::UNAVAILABLE, "try again" };
      }
      const auto give_up_by = std::chrono::steady_clock::now() + 5s;
      while (!context->IsCancelled() && !stopping.load() &&
             std::chrono::steady_clock::now() < give_up_by) {
        std::this_thread::sleep_for(5ms);
      }
      return { grpc::StatusCode::UNAVAILABLE, "still unavailable" };
    }
    if (request->statement() == "fatal") {
      ++fatal_calls;
      return { grpc::StatusCode::INVALID_ARGUMENT, "permanent failure" };
    }
    if (request->statement() == "stream-then-fail") {
      ++stream_calls;
      query_v1::QueryResponse batch;
      batch.add_rows("{\"row\":1}");
      writer->Write(batch);
      return { grpc::StatusCode::UNAVAILABLE, "dropped mid-stream" };
    }
    if (request->statement() == "retry-with-row") {
      if (++retry_with_row_calls == 1) {
        return { grpc::StatusCode::UNAVAILABLE, "try again" };
      }
      query_v1::QueryResponse batch;
      batch.add_rows("{\"row\":42}");
      auto* meta = batch.mutable_meta_data();
      meta->set_request_id("req-row");
      meta->set_status(query_v1::QueryResponse_MetaData_Status_STATUS_SUCCESS);
      writer->Write(batch);
      return grpc::Status::OK;
    }
    if (++retry_calls == 1) {
      return { grpc::StatusCode::UNAVAILABLE, "try again" };
    }
    query_v1::QueryResponse tail;
    auto* meta = tail.mutable_meta_data();
    meta->set_request_id("req-1");
    meta->set_status(query_v1::QueryResponse_MetaData_Status_STATUS_SUCCESS);
    writer->Write(tail);
    return grpc::Status::OK;
  }
};

class unavailable_bucket_admin_service final : public bucket_admin_v1::BucketAdminService::Service
{
public:
  std::atomic<int> list_calls{ 0 };
  std::atomic<int> delete_calls{ 0 };

  auto ListBuckets(grpc::ServerContext* /* context */,
                   const bucket_admin_v1::ListBucketsRequest* /* request */,
                   bucket_admin_v1::ListBucketsResponse* /* response */) -> grpc::Status override
  {
    ++list_calls;
    return { grpc::StatusCode::UNAVAILABLE, "temporary failure" };
  }

  auto DeleteBucket(grpc::ServerContext* /* context */,
                    const bucket_admin_v1::DeleteBucketRequest* /* request */,
                    bucket_admin_v1::DeleteBucketResponse* /* response */) -> grpc::Status override
  {
    ++delete_calls;
    return { grpc::StatusCode::UNAVAILABLE, "temporary failure" };
  }
};

void
non_kv_retry_dispatch_semantics([[maybe_unused]] context& ctx)
{
  int port = 0;
  retry_query_service service;
  pin_callback_queue(); // CXXCBC-919: a channel per case cycles gRPC's callback queue

  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
  origin cluster_origin{ cluster_credentials{}, parsed }; // no credentials -> plaintext allowed
  cluster_origin.options().enable_tls = false;
  // Deterministic, fast backoff so the retry does not stretch the test.
  cluster_origin.options().default_retry_strategy_ =
    couchbase::make_best_effort_retry_strategy([](std::size_t) {
      return 1ms;
    });

  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });
  couchbase::core::cluster cluster{ io };

  std::promise<std::error_code> opened;
  cluster.open(cluster_origin, [&opened](std::error_code ec) {
    opened.set_value(ec);
  });
  const auto open_ec = opened.get_future().get();

  // Retryable: UNAVAILABLE on the first dispatch, success on the retry.
  ops::query_request retryable;
  retryable.statement = "retry";
  retryable.timeout = 10s;
  std::promise<ops::query_response> retried;
  cluster.execute(std::move(retryable), [&retried](ops::query_response r) {
    retried.set_value(std::move(r));
  });
  const auto retried_result = retried.get_future().get();

  // Non-retryable: INVALID_ARGUMENT must be delivered as-is, with no retry.
  ops::query_request terminal;
  terminal.statement = "fatal";
  terminal.timeout = 10s;
  std::promise<ops::query_response> failed;
  cluster.execute(std::move(terminal), [&failed](ops::query_response r) {
    failed.set_value(std::move(r));
  });
  const auto failed_result = failed.get_future().get();

  // Partial stream: a row reaches the row_callback, then UNAVAILABLE. CXXCBC-910 turns that into
  // request_canceled (non-retryable), so the op must NOT be replayed even though UNAVAILABLE would
  // otherwise be retryable -- replaying a partially-delivered stream is unsafe.
  ops::query_request partial;
  partial.statement = "stream-then-fail";
  partial.timeout = 10s;
  partial.row_callback = [](std::string) {
    return stream_control::next_row;
  };
  std::promise<ops::query_response> partial_done;
  cluster.execute(std::move(partial), [&partial_done](ops::query_response r) {
    partial_done.set_value(std::move(r));
  });
  const auto partial_result = partial_done.get_future().get();

  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();
  guard.reset();
  io_thread.join();
  server->Shutdown();
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_false(static_cast<bool>(retried_result.ctx.ec),
               "a retryable non-KV op eventually succeeds");
  assert_eq(service.retry_calls.load(), 2, "the query was dispatched twice (one retry)");
  assert_eq(retried_result.ctx.retry_attempts,
            std::size_t{ 1 },
            "non-KV retried operation reports its retry attempts (CXXCBC-921)");
  assert_true(
    retried_result.ctx.retry_reasons.count(couchbase::retry_reason::service_not_available) > 0,
    "non-KV retried operation reports service_not_available in retry reasons (CXXCBC-921)");
  assert_true(static_cast<bool>(failed_result.ctx.ec), "a terminal non-KV op fails");
  assert_eq(service.fatal_calls.load(), 1, "a non-retryable op is not retried");
  assert_true(partial_result.ctx.ec == couchbase::errc::common::request_canceled,
              "a delivered-then-failed stream surfaces request_canceled");
  assert_eq(service.stream_calls.load(), 1, "a partially-delivered stream is not retried");
}

void
non_kv_retry_budget_exhaustion([[maybe_unused]] context& ctx)
{
  int port = 0;
  retry_query_service service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
  origin cluster_origin{ cluster_credentials{}, parsed };
  cluster_origin.options().enable_tls = false;
  cluster_origin.options().default_retry_strategy_ =
    couchbase::make_best_effort_retry_strategy([](std::size_t) {
      return 5ms;
    });

  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });
  couchbase::core::cluster cluster{ io };

  std::promise<std::error_code> opened;
  cluster.open(cluster_origin, [&opened](std::error_code ec) {
    opened.set_value(ec);
  });
  const auto open_ec = opened.get_future().get();

  ops::query_request req;
  req.statement = "always-fail";
  req.timeout = 200ms;
  std::promise<ops::query_response> done;
  cluster.execute(std::move(req), [&done](ops::query_response r) {
    done.set_value(std::move(r));
  });

  const auto res = done.get_future().get();

  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();
  guard.reset();
  io_thread.join();
  server->Shutdown();
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_eq(res.ctx.ec,
            std::error_code{ couchbase::errc::common::ambiguous_timeout },
            "always-failing mutating query fails with ambiguous_timeout when budget is exhausted");
  assert_true(service.always_fail_calls.load() > 1,
              "multiple attempts occurred before budget exhaustion");
  assert_true(res.ctx.retry_attempts > 0,
              "retry_attempts is non-zero after exhausted budget (CXXCBC-921)");
  assert_true(res.ctx.retry_reasons.count(couchbase::retry_reason::service_not_available) > 0,
              "retry_reasons records service_not_available after budget exhaustion (CXXCBC-921)");
}

// Backoff exceeds the remaining budget so the retry timer caps at the deadline and re-enters with
// a non-positive timeout (between attempts, zero second RPC).
void
non_kv_budget_exhaustion_between_attempts([[maybe_unused]] context& ctx)
{
  int port = 0;
  retry_query_service service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
  origin cluster_origin{ cluster_credentials{}, parsed };
  cluster_origin.options().enable_tls = false;
  cluster_origin.options().default_retry_strategy_ =
    couchbase::make_best_effort_retry_strategy([](std::size_t) {
      return 500ms;
    });

  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });
  couchbase::core::cluster cluster{ io };

  std::promise<std::error_code> opened;
  cluster.open(cluster_origin, [&opened](std::error_code ec) {
    opened.set_value(ec);
  });
  const auto open_ec = opened.get_future().get();

  ops::query_request mutating_req;
  mutating_req.statement = "always-fail";
  mutating_req.client_context_id = "ctx-mutating";
  mutating_req.readonly = false;
  mutating_req.timeout = 100ms;
  std::promise<ops::query_response> mutating_done;
  cluster.execute(std::move(mutating_req), [&mutating_done](ops::query_response r) {
    mutating_done.set_value(std::move(r));
  });
  const auto mutating_res = mutating_done.get_future().get();
  const auto calls_after_mutating = service.always_fail_calls.load();

  ops::query_request readonly_req;
  readonly_req.statement = "always-fail";
  readonly_req.client_context_id = "ctx-readonly";
  readonly_req.readonly = true;
  readonly_req.timeout = 100ms;
  std::promise<ops::query_response> readonly_done;
  cluster.execute(std::move(readonly_req), [&readonly_done](ops::query_response r) {
    readonly_done.set_value(std::move(r));
  });
  const auto readonly_res = readonly_done.get_future().get();
  const auto calls_after_readonly = service.always_fail_calls.load();

  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();
  guard.reset();
  io_thread.join();
  server->Shutdown();
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_eq(mutating_res.ctx.ec,
            std::error_code{ couchbase::errc::common::ambiguous_timeout },
            "mutating query expiring between attempts reports ambiguous_timeout");
  assert_eq(calls_after_mutating, 1, "only the first attempt reached the server before expiry");
  assert_eq(mutating_res.ctx.retry_attempts, std::size_t{ 1 }, "one retry was scheduled");
  assert_true(mutating_res.ctx.retry_reasons.count(couchbase::retry_reason::service_not_available) >
                0,
              "service_not_available is recorded on mutating expiry");
  assert_eq(mutating_res.ctx.statement, std::string{ "always-fail" }, "statement is preserved");
  assert_eq(mutating_res.ctx.client_context_id,
            std::string{ "ctx-mutating" },
            "client_context_id is preserved");

  assert_eq(readonly_res.ctx.ec,
            std::error_code{ couchbase::errc::common::unambiguous_timeout },
            "read-only query expiring between attempts reports unambiguous_timeout");
  assert_eq(calls_after_readonly - calls_after_mutating,
            1,
            "only the first read-only attempt reached the server before expiry");
  assert_eq(readonly_res.ctx.retry_attempts, std::size_t{ 1 }, "one read-only retry was scheduled");
}

// Attempt 1 fails with UNAVAILABLE and attempt 2 stalls until gRPC raises DEADLINE_EXCEEDED
// while the call is in flight.
void
non_kv_budget_exhaustion_in_flight([[maybe_unused]] context& ctx)
{
  int port = 0;
  retry_query_service service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
  origin cluster_origin{ cluster_credentials{}, parsed };
  cluster_origin.options().enable_tls = false;
  cluster_origin.options().default_retry_strategy_ =
    couchbase::make_best_effort_retry_strategy([](std::size_t) {
      return 5ms;
    });

  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });
  couchbase::core::cluster cluster{ io };

  std::promise<std::error_code> opened;
  cluster.open(cluster_origin, [&opened](std::error_code ec) {
    opened.set_value(ec);
  });
  const auto open_ec = opened.get_future().get();

  ops::query_request mutating_req;
  mutating_req.statement = "stall-on-retry";
  mutating_req.readonly = false;
  mutating_req.timeout = 200ms;
  std::promise<ops::query_response> mutating_done;
  cluster.execute(std::move(mutating_req), [&mutating_done](ops::query_response r) {
    mutating_done.set_value(std::move(r));
  });
  const auto mutating_res = mutating_done.get_future().get();
  const auto mutating_calls = service.stall_calls.exchange(0);

  ops::query_request readonly_req;
  readonly_req.statement = "stall-on-retry";
  readonly_req.readonly = true;
  readonly_req.timeout = 200ms;
  std::promise<ops::query_response> readonly_done;
  cluster.execute(std::move(readonly_req), [&readonly_done](ops::query_response r) {
    readonly_done.set_value(std::move(r));
  });
  const auto readonly_res = readonly_done.get_future().get();
  const auto readonly_calls = service.stall_calls.load();

  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();
  guard.reset();
  io_thread.join();
  service.stopping.store(true);
  server->Shutdown();
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_eq(mutating_res.ctx.ec,
            std::error_code{ couchbase::errc::common::ambiguous_timeout },
            "mutating query expiring in flight reports ambiguous_timeout");
  assert_eq(mutating_calls, 2, "mutating query reached the stalled second attempt");
  assert_eq(
    mutating_res.ctx.retry_attempts, std::size_t{ 1 }, "one retry preceded in-flight expiry");

  assert_eq(readonly_res.ctx.ec,
            std::error_code{ couchbase::errc::common::unambiguous_timeout },
            "read-only query expiring in flight reports unambiguous_timeout");
  assert_eq(readonly_calls, 2, "read-only query reached the stalled second attempt");
  assert_eq(readonly_res.ctx.retry_attempts,
            std::size_t{ 1 },
            "one read-only retry preceded in-flight expiry");
}

void
non_kv_pre_dispatch_expired_budget_is_unambiguous([[maybe_unused]] context& ctx)
{
  int port = 0;
  retry_query_service query_service;
  unavailable_bucket_admin_service bucket_service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&query_service);
  builder.RegisterService(&bucket_service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
  origin cluster_origin{ cluster_credentials{}, parsed };
  cluster_origin.options().enable_tls = false;

  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });
  couchbase::core::cluster cluster{ io };

  std::promise<std::error_code> opened;
  cluster.open(cluster_origin, [&opened](std::error_code ec) {
    opened.set_value(ec);
  });
  const auto open_ec = opened.get_future().get();

  ops::query_request query_req;
  query_req.statement = "always-fail";
  query_req.readonly = false;
  query_req.timeout = 0ms;
  std::promise<ops::query_response> query_done;
  cluster.execute(std::move(query_req), [&query_done](ops::query_response r) {
    query_done.set_value(std::move(r));
  });
  const auto query_res = query_done.get_future().get();

  ops::management::bucket_drop_request drop_req;
  drop_req.name = "default";
  drop_req.timeout = 0ms;
  std::promise<ops::management::bucket_drop_response> drop_done;
  cluster.execute(std::move(drop_req), [&drop_done](ops::management::bucket_drop_response r) {
    drop_done.set_value(std::move(r));
  });
  const auto drop_res = drop_done.get_future().get();

  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();
  guard.reset();
  io_thread.join();
  server->Shutdown();
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_eq(query_res.ctx.ec,
            std::error_code{ couchbase::errc::common::unambiguous_timeout },
            "mutating query with zero budget reports unambiguous_timeout");
  assert_eq(query_service.always_fail_calls.load(), 0, "zero-budget query is never dispatched");
  assert_eq(query_res.ctx.retry_attempts, std::size_t{ 0 }, "zero-budget query has 0 retries");

  assert_eq(drop_res.ctx.ec,
            std::error_code{ couchbase::errc::common::unambiguous_timeout },
            "mutating management op with zero budget reports unambiguous_timeout");
  assert_eq(bucket_service.delete_calls.load(), 0, "zero-budget drop is never dispatched");
  assert_eq(drop_res.ctx.retry_attempts, std::size_t{ 0 }, "zero-budget drop has 0 retries");
}

void
non_kv_management_budget_exhaustion([[maybe_unused]] context& ctx)
{
  int port = 0;
  unavailable_bucket_admin_service bucket_service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&bucket_service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
  origin cluster_origin{ cluster_credentials{}, parsed };
  cluster_origin.options().enable_tls = false;
  cluster_origin.options().default_retry_strategy_ =
    couchbase::make_best_effort_retry_strategy([](std::size_t) {
      return 500ms;
    });

  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });
  couchbase::core::cluster cluster{ io };

  std::promise<std::error_code> opened;
  cluster.open(cluster_origin, [&opened](std::error_code ec) {
    opened.set_value(ec);
  });
  const auto open_ec = opened.get_future().get();

  ops::management::bucket_drop_request drop_req;
  drop_req.name = "default";
  drop_req.client_context_id = "ctx-drop";
  drop_req.timeout = 100ms;
  std::promise<ops::management::bucket_drop_response> drop_done;
  cluster.execute(std::move(drop_req), [&drop_done](ops::management::bucket_drop_response r) {
    drop_done.set_value(std::move(r));
  });
  const auto drop_res = drop_done.get_future().get();

  ops::management::bucket_get_all_request list_req;
  list_req.client_context_id = "ctx-list";
  list_req.timeout = 100ms;
  std::promise<ops::management::bucket_get_all_response> list_done;
  cluster.execute(std::move(list_req), [&list_done](ops::management::bucket_get_all_response r) {
    list_done.set_value(std::move(r));
  });
  const auto list_res = list_done.get_future().get();

  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();
  guard.reset();
  io_thread.join();
  server->Shutdown();
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_eq(drop_res.ctx.ec,
            std::error_code{ couchbase::errc::common::ambiguous_timeout },
            "mutating management op expiring between attempts reports ambiguous_timeout");
  assert_eq(bucket_service.delete_calls.load(), 1, "one DeleteBucket attempt was dispatched");
  assert_eq(drop_res.ctx.retry_attempts, std::size_t{ 1 }, "one DeleteBucket retry was scheduled");
  assert_eq(drop_res.ctx.client_context_id,
            std::string{ "ctx-drop" },
            "mutating management client_context_id is preserved");

  assert_eq(list_res.ctx.ec,
            std::error_code{ couchbase::errc::common::unambiguous_timeout },
            "read-only management op expiring between attempts reports unambiguous_timeout");
  assert_eq(bucket_service.list_calls.load(), 1, "one ListBuckets attempt was dispatched");
  assert_eq(list_res.ctx.retry_attempts, std::size_t{ 1 }, "one ListBuckets retry was scheduled");
  assert_eq(list_res.ctx.client_context_id,
            std::string{ "ctx-list" },
            "read-only management client_context_id is preserved");
}

void
operation_kind_for_classifies_all_non_kv_requests([[maybe_unused]] context& ctx)
{
  ops::query_request mutating_query{};
  mutating_query.readonly = false;
  assert_true(ps::operation_kind_for(mutating_query) == ps::operation_kind::mutating,
              "non-readonly query is mutating");
  ops::query_request readonly_query{};
  readonly_query.readonly = true;
  assert_true(ps::operation_kind_for(readonly_query) == ps::operation_kind::read_only,
              "readonly query is read_only");

  ops::analytics_request mutating_analytics{};
  mutating_analytics.readonly = false;
  assert_true(ps::operation_kind_for(mutating_analytics) == ps::operation_kind::mutating,
              "non-readonly analytics is mutating");
  ops::analytics_request readonly_analytics{};
  readonly_analytics.readonly = true;
  assert_true(ps::operation_kind_for(readonly_analytics) == ps::operation_kind::read_only,
              "readonly analytics is read_only");

  assert_true(ps::operation_kind_for(ops::search_request{}) == ps::operation_kind::read_only,
              "search is read_only");
  assert_true(ps::operation_kind_for(ops::document_view_request{}) == ps::operation_kind::read_only,
              "document_view is read_only");

  assert_true(ps::operation_kind_for(ops::management::bucket_get_all_request{}) ==
                ps::operation_kind::read_only,
              "bucket_get_all is read_only");
  assert_true(ps::operation_kind_for(ops::management::bucket_get_request{}) ==
                ps::operation_kind::read_only,
              "bucket_get is read_only");
  assert_true(ps::operation_kind_for(ops::management::scope_get_all_request{}) ==
                ps::operation_kind::read_only,
              "scope_get_all is read_only");
  assert_true(ps::operation_kind_for(ops::management::query_index_get_all_request{}) ==
                ps::operation_kind::read_only,
              "query_index_get_all is read_only");
  assert_true(ps::operation_kind_for(ops::management::search_index_get_request{}) ==
                ps::operation_kind::read_only,
              "search_index_get is read_only");
  assert_true(ps::operation_kind_for(ops::management::search_index_get_all_request{}) ==
                ps::operation_kind::read_only,
              "search_index_get_all is read_only");
  assert_true(ps::operation_kind_for(ops::management::search_index_analyze_document_request{}) ==
                ps::operation_kind::read_only,
              "search_index_analyze_document is read_only");
  assert_true(ps::operation_kind_for(ops::management::search_index_get_documents_count_request{}) ==
                ps::operation_kind::read_only,
              "search_index_get_documents_count is read_only");

  assert_true(ps::operation_kind_for(ops::management::bucket_create_request{}) ==
                ps::operation_kind::mutating,
              "bucket_create is mutating");
  assert_true(ps::operation_kind_for(ops::management::bucket_update_request{}) ==
                ps::operation_kind::mutating,
              "bucket_update is mutating");
  assert_true(ps::operation_kind_for(ops::management::bucket_drop_request{}) ==
                ps::operation_kind::mutating,
              "bucket_drop is mutating");
  assert_true(ps::operation_kind_for(ops::management::bucket_flush_request{}) ==
                ps::operation_kind::mutating,
              "bucket_flush is mutating");
  assert_true(ps::operation_kind_for(ops::management::scope_create_request{}) ==
                ps::operation_kind::mutating,
              "scope_create is mutating");
  assert_true(ps::operation_kind_for(ops::management::scope_drop_request{}) ==
                ps::operation_kind::mutating,
              "scope_drop is mutating");
  assert_true(ps::operation_kind_for(ops::management::collection_create_request{}) ==
                ps::operation_kind::mutating,
              "collection_create is mutating");
  assert_true(ps::operation_kind_for(ops::management::collection_update_request{}) ==
                ps::operation_kind::mutating,
              "collection_update is mutating");
  assert_true(ps::operation_kind_for(ops::management::collection_drop_request{}) ==
                ps::operation_kind::mutating,
              "collection_drop is mutating");
  assert_true(ps::operation_kind_for(ops::management::query_index_create_request{}) ==
                ps::operation_kind::mutating,
              "query_index_create is mutating");
  assert_true(ps::operation_kind_for(ops::management::query_index_drop_request{}) ==
                ps::operation_kind::mutating,
              "query_index_drop is mutating");
  assert_true(ps::operation_kind_for(ops::management::query_index_build_deferred_request{}) ==
                ps::operation_kind::mutating,
              "query_index_build_deferred is mutating");
  assert_true(ps::operation_kind_for(ops::management::search_index_upsert_request{}) ==
                ps::operation_kind::mutating,
              "search_index_upsert is mutating");
  assert_true(ps::operation_kind_for(ops::management::search_index_drop_request{}) ==
                ps::operation_kind::mutating,
              "search_index_drop is mutating");
  assert_true(ps::operation_kind_for(ops::management::search_index_control_ingest_request{}) ==
                ps::operation_kind::mutating,
              "search_index_control_ingest is mutating");
  assert_true(ps::operation_kind_for(ops::management::search_index_control_query_request{}) ==
                ps::operation_kind::mutating,
              "search_index_control_query is mutating");
  assert_true(ps::operation_kind_for(ops::management::search_index_control_plan_freeze_request{}) ==
                ps::operation_kind::mutating,
              "search_index_control_plan_freeze is mutating");
}

// Closing the cluster while a non-KV operation sits in its backoff must answer the caller, and must
// not answer with the retryable transport error the next attempt would have replaced -- a
// temporary_failure tells a caller to try again against a cluster that is gone. The KV path pins
// the same property in kv_retry.cxx; this is the non-KV half, and it is the only observer of the
// retry state carried onto that answer.
//
// "always-fail" answers UNAVAILABLE forever, so the loop cannot end on its own and any close before
// the deadline lands inside a backoff. Two orderings are reachable and the case accepts either,
// because close() latches stopped_ on the caller's thread but only posts the teardown that clears
// the component: the attempt's completion can be processed before the close, in which case the
// timer re-enters, finds no component and answers cluster_closed, or after it, in which case the
// retry loop answers the close itself. Where the close's own drain cancelled a call already in
// flight the answer is request_canceled, terminal and equally not an invitation to retry.
//
// The wait for a second attempt is what establishes that a retry was recorded, and the bounded wait
// for the answer is what keeps a dropped completion a failing assertion rather than a hung suite.
void
closing_the_cluster_during_a_non_kv_backoff_still_answers([[maybe_unused]] context& ctx)
{
  int port = 0;
  retry_query_service service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
  origin cluster_origin{ cluster_credentials{}, parsed };
  cluster_origin.options().enable_tls = false;
  // Long enough that the close below lands inside a backoff rather than between attempts.
  cluster_origin.options().default_retry_strategy_ =
    couchbase::make_best_effort_retry_strategy([](std::size_t) {
      return 300ms;
    });

  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });
  couchbase::core::cluster cluster{ io };

  std::promise<std::error_code> opened;
  cluster.open(cluster_origin, [&opened](std::error_code ec) {
    opened.set_value(ec);
  });
  const auto open_ec = opened.get_future().get();

  ops::query_request req;
  req.statement = "always-fail";
  req.timeout = 10s; // the close, not the deadline, is what ends this operation
  std::promise<ops::query_response> done;
  auto answered = done.get_future();
  cluster.execute(std::move(req), [&done](ops::query_response r) {
    done.set_value(std::move(r));
  });

  // Wait for a SECOND attempt to reach the service. One call proves only that the service was
  // reached, which is a server-side fact: the client may not have processed that failure yet, so
  // nothing has been recorded and the assertion on retry_attempts below has no ground. A second
  // call cannot happen until the first failure came back and the retry loop acted on it, so it is
  // the earliest point at which a retry attempt is known to be recorded.
  const auto retried_by = std::chrono::steady_clock::now() + 5s;
  while (service.always_fail_calls.load() < 2 && std::chrono::steady_clock::now() < retried_by) {
    std::this_thread::sleep_for(5ms);
  }
  const auto retried = service.always_fail_calls.load() >= 2;

  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();

  const auto arrived = answered.wait_for(5s) == std::future_status::ready;
  auto res = ops::query_response{};
  if (arrived) {
    res = answered.get();
  }

  guard.reset();
  io_thread.join();
  server->Shutdown();
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_true(retried, "a second attempt reached the service, so a retry was recorded");
  assert_true(arrived, "closing the cluster mid-backoff still answers the caller");
  // Two answers are correct and both are terminal: cluster_closed when the close was observed
  // before the next attempt went out, and request_canceled when the close's own drain cancelled the
  // call already in flight. The one that must never arrive is temporary_failure -- it tells the
  // caller to try again against a cluster that is gone, and it is what this case exists to exclude.
  assert_true(res.ctx.ec == couchbase::errc::network::cluster_closed ||
                res.ctx.ec == couchbase::errc::common::request_canceled,
              "closing mid-backoff answers terminally, got: " + res.ctx.ec.message());
  // The retry state is carried onto that answer rather than dropped: an operation that retried
  // before the close must not be reported as never retried.
  assert_true(res.ctx.retry_attempts > 0,
              "the answer still reports the attempts that preceded the close");
  assert_true(res.ctx.retry_reasons.count(couchbase::retry_reason::service_not_available) > 0,
              "the answer still reports service_not_available");
}

class fail_fast_retry_strategy final : public couchbase::retry_strategy
{
public:
  auto retry_after(const couchbase::retry_request& /* request */,
                   couchbase::retry_reason /* reason */) -> couchbase::retry_action override
  {
    return couchbase::retry_action::do_not_retry();
  }
  [[nodiscard]] auto to_string() const -> std::string override
  {
    return "fail_fast";
  }
};

void
custom_retry_strategy_rejects_non_kv([[maybe_unused]] context& ctx)
{
  int port = 0;
  retry_query_service service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
  origin cluster_origin{ cluster_credentials{}, parsed };
  cluster_origin.options().enable_tls = false;
  cluster_origin.options().default_retry_strategy_ = std::make_shared<fail_fast_retry_strategy>();

  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });
  couchbase::core::cluster cluster{ io };

  std::promise<std::error_code> opened;
  cluster.open(cluster_origin, [&opened](std::error_code ec) {
    opened.set_value(ec);
  });
  const auto open_ec = opened.get_future().get();

  ops::query_request req;
  req.statement = "always-fail";
  req.timeout = 5s;
  std::promise<ops::query_response> done;
  cluster.execute(std::move(req), [&done](ops::query_response r) {
    done.set_value(std::move(r));
  });

  const auto res = done.get_future().get();

  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();
  guard.reset();
  io_thread.join();
  server->Shutdown();
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_true(static_cast<bool>(res.ctx.ec), "custom do_not_retry strategy fails immediately");
  assert_eq(service.always_fail_calls.load(), 1, "exactly 1 attempt was made");
  assert_eq(res.ctx.retry_attempts, std::size_t{ 0 }, "retry_attempts is 0 when no retry occurred");
  assert_true(res.ctx.retry_reasons.empty(),
              "retry_reasons is empty when do_not_retry prevents retrying");
}

class signaling_retry_strategy final : public couchbase::retry_strategy
{
public:
  explicit signaling_retry_strategy(std::chrono::milliseconds delay,
                                    std::size_t signal_at_call = 1,
                                    std::function<void()> on_signal = {})
    : delay_{ delay }
    , signal_at_call_{ signal_at_call }
    , on_signal_{ std::move(on_signal) }
  {
  }

  auto retry_after(const couchbase::retry_request& /* request */,
                   couchbase::retry_reason /* reason */) -> couchbase::retry_action override
  {
    if (++calls_ == signal_at_call_) {
      if (on_signal_) {
        on_signal_();
      }
      entered_.set_value();
    }
    return couchbase::retry_action{ delay_ };
  }

  [[nodiscard]] auto to_string() const -> std::string override
  {
    return "signaling_retry_strategy";
  }

  [[nodiscard]] auto entered_future() -> std::future<void>
  {
    return entered_.get_future();
  }

private:
  std::chrono::milliseconds delay_;
  std::size_t signal_at_call_;
  std::function<void()> on_signal_;
  std::atomic<std::size_t> calls_{ 0 };
  std::promise<void> entered_{};
};

// Closing the cluster while query and management operations sit in a 10s retry backoff must cancel
// their timers immediately and report cluster_closed with preserved retry metadata and
// client_context_id.
void
closing_cluster_cancels_non_kv_backoff_timer_immediately([[maybe_unused]] context& ctx)
{
  int port = 0;
  retry_query_service query_service;
  unavailable_bucket_admin_service bucket_service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&query_service);
  builder.RegisterService(&bucket_service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  auto strategy = std::make_shared<signaling_retry_strategy>(10s, 2);
  auto entered = strategy->entered_future();

  auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
  origin cluster_origin{ cluster_credentials{}, parsed };
  cluster_origin.options().enable_tls = false;
  cluster_origin.options().default_retry_strategy_ = strategy;

  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });
  couchbase::core::cluster cluster{ io };

  std::promise<std::error_code> opened;
  cluster.open(cluster_origin, [&opened](std::error_code ec) {
    opened.set_value(ec);
  });
  const auto open_ec = opened.get_future().get();

  ops::query_request query_req;
  query_req.statement = "always-fail";
  query_req.client_context_id = "ctx-query-close";
  query_req.timeout = 30s;
  auto query_done = std::make_shared<std::promise<ops::query_response>>();
  auto query_future = query_done->get_future();
  cluster.execute(std::move(query_req), [query_done](ops::query_response r) {
    query_done->set_value(std::move(r));
  });

  ops::management::bucket_get_all_request list_req;
  list_req.client_context_id = "ctx-mgmt-close";
  list_req.timeout = 30s;
  auto list_done = std::make_shared<std::promise<ops::management::bucket_get_all_response>>();
  auto list_future = list_done->get_future();
  cluster.execute(std::move(list_req), [list_done](ops::management::bucket_get_all_response r) {
    list_done->set_value(std::move(r));
  });

  const auto both_entered = entered.wait_for(5s) == std::future_status::ready;
  auto armed = std::make_shared<std::promise<void>>();
  asio::post(io, [armed]() {
    armed->set_value();
  });
  const auto timers_armed = armed->get_future().wait_for(5s) == std::future_status::ready;

  const auto close_started = std::chrono::steady_clock::now();
  auto closed = std::make_shared<std::promise<void>>();
  cluster.close([closed]() {
    closed->set_value();
  });
  closed->get_future().get();

  const auto query_arrived = query_future.wait_for(0ms) == std::future_status::ready;
  const auto list_arrived = list_future.wait_for(0ms) == std::future_status::ready;
  const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
    std::chrono::steady_clock::now() - close_started);

  ops::query_response query_res{};
  if (query_arrived) {
    query_res = query_future.get();
  }
  ops::management::bucket_get_all_response list_res{};
  if (list_arrived) {
    list_res = list_future.get();
  }

  guard.reset();
  io_thread.join();
  server->Shutdown();
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_true(both_entered && timers_armed, "both non-KV ops entered the 10s backoff");
  assert_true(query_arrived && list_arrived, "both non-KV ops completed before close returned");
  assert_true(elapsed < 5s,
              "non-KV backoff timers were cancelled immediately (elapsed=" +
                std::to_string(elapsed.count()) + "ms)");
  assert_eq(query_service.always_fail_calls.load(), 1, "no query retry dispatched after close");
  assert_eq(bucket_service.list_calls.load(), 1, "no management retry dispatched after close");
  assert_eq(query_res.ctx.ec,
            std::error_code{ couchbase::errc::network::cluster_closed },
            "query reports cluster_closed");
  assert_eq(query_res.ctx.retry_attempts, std::size_t{ 1 }, "query preserves retry_attempts");
  assert_eq(query_res.ctx.retry_reasons.count(couchbase::retry_reason::service_not_available),
            std::size_t{ 1 },
            "query preserves service_not_available");
  assert_eq(query_res.ctx.statement, std::string{ "always-fail" }, "query preserves statement");
  assert_eq(query_res.ctx.client_context_id,
            std::string{ "ctx-query-close" },
            "query preserves client_context_id");

  assert_eq(list_res.ctx.ec,
            std::error_code{ couchbase::errc::network::cluster_closed },
            "management op reports cluster_closed");
  assert_eq(list_res.ctx.retry_attempts, std::size_t{ 1 }, "management op preserves retries");
  assert_eq(list_res.ctx.retry_reasons.count(couchbase::retry_reason::service_not_available),
            std::size_t{ 1 },
            "management op preserves service_not_available");
  assert_eq(list_res.ctx.client_context_id,
            std::string{ "ctx-mgmt-close" },
            "management op preserves client_context_id");
}

// Mirrors public_cluster::do_close(): stops io_context immediately once core::cluster::close()
// invokes its handler. Both a backoff-waiting query and a drained in-flight query must already
// have completed before close() returns.
void
closing_cluster_with_immediate_io_stop_delivers_non_kv_cluster_closed([[maybe_unused]] context& ctx)
{
  int port = 0;
  retry_query_service service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  auto strategy = std::make_shared<signaling_retry_strategy>(10s, 1);
  auto backoff_entered = strategy->entered_future();
  auto stall_entered = service.stall_entered.get_future();

  auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
  origin cluster_origin{ cluster_credentials{}, parsed };
  cluster_origin.options().enable_tls = false;
  cluster_origin.options().default_retry_strategy_ = strategy;

  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });
  couchbase::core::cluster cluster{ io };

  std::promise<std::error_code> opened;
  cluster.open(cluster_origin, [&opened](std::error_code ec) {
    opened.set_value(ec);
  });
  const auto open_ec = opened.get_future().get();

  ops::query_request backoff_req;
  backoff_req.statement = "always-fail";
  backoff_req.client_context_id = "ctx-stop-backoff";
  backoff_req.timeout = 30s;
  auto backoff_done = std::make_shared<std::promise<ops::query_response>>();
  auto backoff_future = backoff_done->get_future();
  cluster.execute(std::move(backoff_req), [backoff_done](ops::query_response r) {
    backoff_done->set_value(std::move(r));
  });

  ops::query_request stall_req;
  stall_req.statement = "stall-immediately";
  stall_req.client_context_id = "ctx-stop-stall";
  stall_req.timeout = 30s;
  auto stall_done = std::make_shared<std::promise<ops::query_response>>();
  auto stall_future = stall_done->get_future();
  cluster.execute(std::move(stall_req), [stall_done](ops::query_response r) {
    stall_done->set_value(std::move(r));
  });

  const auto both_ready = backoff_entered.wait_for(5s) == std::future_status::ready &&
                          stall_entered.wait_for(5s) == std::future_status::ready;
  auto armed = std::make_shared<std::promise<void>>();
  asio::post(io, [armed]() {
    armed->set_value();
  });
  const auto timer_armed = armed->get_future().wait_for(5s) == std::future_status::ready;

  auto closed = std::make_shared<std::promise<void>>();
  cluster.close([closed]() {
    closed->set_value();
  });
  closed->get_future().get();
  io.stop();
  guard.reset();
  io_thread.join();
  service.stopping.store(true);
  server->Shutdown();
  server->Wait();

  const auto backoff_arrived = backoff_future.wait_for(0ms) == std::future_status::ready;
  const auto stall_arrived = stall_future.wait_for(0ms) == std::future_status::ready;
  ops::query_response backoff_res{};
  if (backoff_arrived) {
    backoff_res = backoff_future.get();
  }
  ops::query_response stall_res{};
  if (stall_arrived) {
    stall_res = stall_future.get();
  }

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_true(both_ready && timer_armed, "backoff timer armed and in-flight query active");
  assert_true(backoff_arrived,
              "backed-off query completed before close() returned and io.stop() ran");
  assert_eq(backoff_res.ctx.ec,
            std::error_code{ couchbase::errc::network::cluster_closed },
            "backed-off query reports cluster_closed");
  assert_eq(backoff_res.ctx.retry_attempts, std::size_t{ 1 }, "retry_attempts preserved");
  assert_eq(backoff_res.ctx.retry_reasons.count(couchbase::retry_reason::service_not_available),
            std::size_t{ 1 },
            "service_not_available preserved");
  assert_eq(backoff_res.ctx.client_context_id,
            std::string{ "ctx-stop-backoff" },
            "client_context_id preserved");
  assert_true(stall_arrived,
              "drained in-flight query completed before close() returned and io.stop() ran");
  assert_eq(stall_res.ctx.ec,
            std::error_code{ couchbase::errc::common::request_canceled },
            "drained in-flight query reports request_canceled");
}

void
non_kv_execute_after_close_preserves_client_context_id([[maybe_unused]] context& ctx)
{
  int port = 0;
  retry_query_service service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
  origin cluster_origin{ cluster_credentials{}, parsed };
  cluster_origin.options().enable_tls = false;

  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });
  couchbase::core::cluster cluster{ io };

  auto opened = std::make_shared<std::promise<std::error_code>>();
  cluster.open(cluster_origin, [opened](std::error_code ec) {
    opened->set_value(ec);
  });
  const auto open_ec = opened->get_future().get();

  auto closed = std::make_shared<std::promise<void>>();
  cluster.close([closed]() {
    closed->set_value();
  });
  closed->get_future().get();

  ops::query_request query_req;
  query_req.statement = "SELECT 1";
  query_req.client_context_id = "ctx-after-close-query";
  auto query_done = std::make_shared<std::promise<ops::query_response>>();
  auto query_future = query_done->get_future();
  cluster.execute(std::move(query_req), [query_done](ops::query_response r) {
    query_done->set_value(std::move(r));
  });

  ops::management::bucket_get_all_request list_req;
  list_req.client_context_id = "ctx-after-close-mgmt";
  auto list_done = std::make_shared<std::promise<ops::management::bucket_get_all_response>>();
  auto list_future = list_done->get_future();
  cluster.execute(std::move(list_req), [list_done](ops::management::bucket_get_all_response r) {
    list_done->set_value(std::move(r));
  });

  const auto query_res = query_future.get();
  const auto list_res = list_future.get();

  guard.reset();
  io_thread.join();
  server->Shutdown();
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_eq(query_res.ctx.ec,
            std::error_code{ couchbase::errc::network::cluster_closed },
            "post-close query reports cluster_closed");
  assert_eq(query_res.ctx.client_context_id,
            std::string{ "ctx-after-close-query" },
            "post-close query preserves client_context_id");
  assert_eq(list_res.ctx.ec,
            std::error_code{ couchbase::errc::network::cluster_closed },
            "post-close management op reports cluster_closed");
  assert_eq(list_res.ctx.client_context_id,
            std::string{ "ctx-after-close-mgmt" },
            "post-close management op preserves client_context_id");
}

void
non_kv_huge_and_negative_retry_delays_are_clamped_safely([[maybe_unused]] context& ctx)
{
  // Part A: milliseconds::min() clamps to zero without signed duration underflow and retries.
  {
    int port = 0;
    retry_query_service service;
    pin_callback_queue();

    grpc::ServerBuilder builder;
    builder.RegisterService(&service);
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    auto server = builder.BuildAndStart();

    auto strategy = std::make_shared<signaling_retry_strategy>(std::chrono::milliseconds::min(), 1);
    auto entered = strategy->entered_future();

    auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
    origin cluster_origin{ cluster_credentials{}, parsed };
    cluster_origin.options().enable_tls = false;
    cluster_origin.options().default_retry_strategy_ = strategy;

    asio::io_context io;
    auto guard = asio::make_work_guard(io);
    std::thread io_thread([&io]() {
      io.run();
    });
    couchbase::core::cluster cluster{ io };

    auto opened = std::make_shared<std::promise<std::error_code>>();
    cluster.open(cluster_origin, [opened](std::error_code ec) {
      opened->set_value(ec);
    });
    const auto open_ec = opened->get_future().get();

    ops::query_request req;
    req.statement = "retry";
    req.timeout = 5s;
    auto done = std::make_shared<std::promise<ops::query_response>>();
    auto future = done->get_future();
    cluster.execute(std::move(req), [done](ops::query_response r) {
      done->set_value(std::move(r));
    });

    const auto arrived = future.wait_for(5s) == std::future_status::ready;
    const auto strategy_called = entered.wait_for(0ms) == std::future_status::ready;
    ops::query_response res{};
    if (arrived) {
      res = future.get();
    }

    auto closed = std::make_shared<std::promise<void>>();
    cluster.close([closed]() {
      closed->set_value();
    });
    closed->get_future().get();
    guard.reset();
    io_thread.join();
    server->Shutdown();
    server->Wait();

    assert_false(static_cast<bool>(open_ec), "open succeeds for negative delay query");
    assert_true(strategy_called, "retry strategy returned milliseconds::min()");
    assert_true(arrived, "negative delay query completed");
    assert_false(static_cast<bool>(res.ctx.ec), "negative delay query succeeded on retry");
    assert_eq(service.retry_calls.load(), 2, "exactly two query attempts ran");
  }

  // Part B: milliseconds::max() caps at the deadline without overflowing steady_clock::time_point.
  {
    int port = 0;
    retry_query_service service;
    pin_callback_queue();

    grpc::ServerBuilder builder;
    builder.RegisterService(&service);
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    auto server = builder.BuildAndStart();

    auto strategy = std::make_shared<signaling_retry_strategy>(std::chrono::milliseconds::max(), 1);
    auto entered = strategy->entered_future();

    auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
    origin cluster_origin{ cluster_credentials{}, parsed };
    cluster_origin.options().enable_tls = false;
    cluster_origin.options().default_retry_strategy_ = strategy;

    asio::io_context io;
    auto guard = asio::make_work_guard(io);
    std::thread io_thread([&io]() {
      io.run();
    });
    couchbase::core::cluster cluster{ io };

    auto opened = std::make_shared<std::promise<std::error_code>>();
    cluster.open(cluster_origin, [opened](std::error_code ec) {
      opened->set_value(ec);
    });
    const auto open_ec = opened->get_future().get();

    const auto started = std::chrono::steady_clock::now();
    ops::query_request req;
    req.statement = "always-fail";
    req.readonly = true;
    req.timeout = 500ms;
    auto done = std::make_shared<std::promise<ops::query_response>>();
    auto future = done->get_future();
    cluster.execute(std::move(req), [done](ops::query_response r) {
      done->set_value(std::move(r));
    });

    const auto arrived = future.wait_for(5s) == std::future_status::ready;
    const auto elapsed = std::chrono::steady_clock::now() - started;
    const auto strategy_called = entered.wait_for(0ms) == std::future_status::ready;
    ops::query_response res{};
    if (arrived) {
      res = future.get();
    }

    auto closed = std::make_shared<std::promise<void>>();
    cluster.close([closed]() {
      closed->set_value();
    });
    closed->get_future().get();
    guard.reset();
    io_thread.join();
    server->Shutdown();
    server->Wait();

    assert_false(static_cast<bool>(open_ec), "open succeeds for max delay query");
    assert_true(strategy_called, "retry strategy returned milliseconds::max()");
    assert_true(arrived, "max-delay query timed out on deadline");
    assert_eq(res.ctx.ec,
              std::error_code{ couchbase::errc::common::unambiguous_timeout },
              "max-delay read-only query reports unambiguous_timeout");
    assert_eq(service.always_fail_calls.load(), 1, "huge delay waited until deadline without spin");
    assert_true(elapsed >= 400ms, "huge delay waited out the deadline budget");
  }
}

void
non_kv_timer_expiry_after_stopped_does_not_redispatch_rpc([[maybe_unused]] context& ctx)
{
  int port = 0;
  retry_query_service service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });

  auto gate1_entered = std::make_shared<std::promise<void>>();
  auto gate1_release = std::make_shared<std::promise<void>>();
  auto gate1_release_future = gate1_release->get_future().share();
  auto strategy = std::make_shared<signaling_retry_strategy>(
    100ms, 1, [&io, gate1_entered, gate1_release_future]() {
      asio::post(io, [gate1_entered, gate1_release_future]() {
        gate1_entered->set_value();
        gate1_release_future.wait();
      });
    });
  auto entered = strategy->entered_future();

  auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
  origin cluster_origin{ cluster_credentials{}, parsed };
  cluster_origin.options().enable_tls = false;
  cluster_origin.options().default_retry_strategy_ = strategy;

  couchbase::core::cluster cluster{ io };

  auto opened = std::make_shared<std::promise<std::error_code>>();
  cluster.open(cluster_origin, [opened](std::error_code ec) {
    opened->set_value(ec);
  });
  const auto open_ec = opened->get_future().get();

  ops::query_request req;
  req.statement = "always-fail";
  req.client_context_id = "ctx-gate-query";
  req.timeout = 30s;
  auto done = std::make_shared<std::promise<ops::query_response>>();
  auto future = done->get_future();
  cluster.execute(std::move(req), [done](ops::query_response r) {
    done->set_value(std::move(r));
  });

  const auto timer_scheduled = entered.wait_for(5s) == std::future_status::ready;
  const auto paused1 = gate1_entered->get_future().wait_for(5s) == std::future_status::ready;
  std::this_thread::sleep_for(200ms);

  auto gate2_entered = std::make_shared<std::promise<void>>();
  auto gate2_release = std::make_shared<std::promise<void>>();
  auto gate2_release_future = gate2_release->get_future().share();
  asio::post(io, [gate2_entered, gate2_release_future]() {
    gate2_entered->set_value();
    gate2_release_future.wait();
  });
  gate1_release->set_value();
  const auto paused2 = gate2_entered->get_future().wait_for(5s) == std::future_status::ready;

  auto closed = std::make_shared<std::promise<void>>();
  cluster.close([closed]() {
    closed->set_value();
  });
  gate2_release->set_value();
  closed->get_future().get();

  const auto arrived = future.wait_for(0ms) == std::future_status::ready;
  ops::query_response res{};
  if (arrived) {
    res = future.get();
  }

  guard.reset();
  io_thread.join();
  server->Shutdown();
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_true(timer_scheduled && paused1 && paused2,
              "timer armed and queued strictly ahead of finish_close()");
  assert_true(arrived, "query completed before close() returned");
  assert_eq(res.ctx.ec,
            std::error_code{ couchbase::errc::network::cluster_closed },
            "expired query timer after close() reports cluster_closed");
  assert_eq(res.ctx.client_context_id,
            std::string{ "ctx-gate-query" },
            "expired query timer after close() preserves client_context_id");
  assert_eq(service.always_fail_calls.load(),
            1,
            "expired query timer after stopped_ dispatches zero new RPCs");
}

void
per_operation_retry_strategy_and_streaming_guard_on_couchbase2([[maybe_unused]] context& ctx)
{
  class recording_strategy final : public couchbase::retry_strategy
  {
  public:
    struct call_info {
      std::string identifier{};
      bool idempotent{ false };
      std::size_t attempts{ 0 };
      couchbase::retry_reason reason{ couchbase::retry_reason::do_not_retry };
    };

    auto retry_after(const couchbase::retry_request& request, couchbase::retry_reason reason)
      -> couchbase::retry_action override
    {
      const std::scoped_lock lock(mutex_);
      calls_.push_back({
        request.identifier(),
        request.idempotent(),
        request.retry_attempts(),
        reason,
      });
      return couchbase::retry_action{ 1ms };
    }

    [[nodiscard]] auto to_string() const -> std::string override
    {
      return "recording_strategy";
    }

    [[nodiscard]] auto calls() const -> std::vector<call_info>
    {
      const std::scoped_lock lock(mutex_);
      return calls_;
    }

  private:
    mutable std::mutex mutex_{};
    std::vector<call_info> calls_{};
  };

  retry_query_service service;
  pin_callback_queue();
  grpc::ServerBuilder builder;
  int port = 0;
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  builder.RegisterService(&service);
  auto server = builder.BuildAndStart();

  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  std::thread io_thread([&io]() {
    io.run();
  });

  std::error_code open_ec_1{};
  ops::query_response res_1{};
  std::vector<recording_strategy::call_info> calls_1{};
  ops::query_response row_cb_res{};
  std::vector<std::string> delivered_rows{};
  ops::search_response search_res{};
  couchbase::core::error_context::query qctx{};
  couchbase::error prepared_qstream_err{};
  couchbase::core::error_context::analytics actx{};
  std::error_code open_ec_2{};
  ops::query_response res_2{};
  int fail_fast_calls = 0;

  // 1. Cluster default is fail_fast; per-op custom strategy overrides it and observes
  // idempotency + client_context_id.
  {
    couchbase::core::cluster cluster{ io };
    auto conn = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
    origin cluster_origin{ cluster_credentials{}, conn };
    cluster_origin.options().enable_tls = false;
    cluster_origin.options().default_retry_strategy_ = couchbase::make_fail_fast_retry_strategy();

    auto opened = std::make_shared<std::promise<std::error_code>>();
    cluster.open(cluster_origin, [opened](std::error_code ec) {
      opened->set_value(ec);
    });
    open_ec_1 = opened->get_future().get();

    auto custom = std::make_shared<recording_strategy>();
    ops::query_request req{};
    req.statement = "retry";
    req.readonly = true;
    req.client_context_id = "ps-per-op-1";
    req.retry_strategy = custom;
    req.timeout = 5s;

    auto done = std::make_shared<std::promise<ops::query_response>>();
    cluster.execute(std::move(req), [done](ops::query_response r) {
      done->set_value(std::move(r));
    });
    res_1 = done->get_future().get();
    calls_1 = custom->calls();

    // Retrying query_request with row_callback preserves the callback across attempts.
    {
      ops::query_request row_req{};
      row_req.statement = "retry-with-row";
      row_req.readonly = true;
      row_req.retry_strategy = std::make_shared<recording_strategy>();
      row_req.timeout = 5s;
      row_req.row_callback = [&delivered_rows](std::string row) {
        delivered_rows.push_back(std::move(row));
        return stream_control::next_row;
      };
      auto rdone = std::make_shared<std::promise<ops::query_response>>();
      cluster.execute(std::move(row_req), [rdone](ops::query_response r) {
        rdone->set_value(std::move(r));
      });
      row_cb_res = rdone->get_future().get();
    }

    // search_request does not transmit client_context_id over Protostellar, so
    // execute_protostellar_http must not fabricate one onto the request/error context.
    {
      ops::search_request sreq{};
      sreq.index_name = "idx";
      sreq.query = "{}";
      sreq.timeout = 5s;
      auto sdone = std::make_shared<std::promise<ops::search_response>>();
      cluster.execute(std::move(sreq), [sdone](ops::search_response r) {
        sdone->set_value(std::move(r));
      });
      search_res = sdone->get_future().get();
    }

    // Streaming query/analytics reject upfront with feature_not_available on couchbase2://,
    // including public dispatch_query_stream with adhoc(false).
    {
      ops::query_request qstream{};
      qstream.statement = "SELECT 1";
      qstream.client_context_id = "ps-qs-1";
      auto qdone = std::make_shared<std::promise<couchbase::core::error_context::query>>();
      cluster.query_stream(
        std::move(qstream),
        [qdone](couchbase::core::query_stream, couchbase::core::error_context::query err_ctx) {
          qdone->set_value(std::move(err_ctx));
        });
      qctx = qdone->get_future().get();
    }
    {
      ops::query_request qstream_prepared{};
      qstream_prepared.statement = "SELECT 1";
      qstream_prepared.adhoc = false;
      qstream_prepared.client_context_id = "ps-qs-prep";
      auto obs_rec = couchbase::core::impl::observability_recorder::create(
        "query", {}, cluster.tracer(), cluster.meter());
      auto pdone = std::make_shared<std::promise<couchbase::error>>();
      couchbase::core::impl::dispatch_query_stream(
        cluster,
        std::move(qstream_prepared),
        std::move(obs_rec),
        [pdone](couchbase::error err, couchbase::query_stream_result) {
          pdone->set_value(std::move(err));
        });
      prepared_qstream_err = pdone->get_future().get();
    }
    {
      ops::analytics_request astream{};
      astream.statement = "SELECT 1";
      astream.client_context_id = "ps-as-1";
      auto adone = std::make_shared<std::promise<couchbase::core::error_context::analytics>>();
      cluster.analytics_query_stream(std::move(astream),
                                     [adone](couchbase::core::analytics_stream,
                                             couchbase::core::error_context::analytics err_ctx) {
                                       adone->set_value(std::move(err_ctx));
                                     });
      actx = adone->get_future().get();
    }

    auto closed = std::make_shared<std::promise<void>>();
    cluster.close([closed]() {
      closed->set_value();
    });
    closed->get_future().get();
  }

  // 2. Per-op fail_fast overrides cluster best_effort default on couchbase2://.
  {
    service.always_fail_calls.store(0);
    couchbase::core::cluster cluster{ io };
    auto conn = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
    origin cluster_origin{ cluster_credentials{}, conn };
    cluster_origin.options().enable_tls = false;
    cluster_origin.options().default_retry_strategy_ = couchbase::make_best_effort_retry_strategy();

    auto opened = std::make_shared<std::promise<std::error_code>>();
    cluster.open(cluster_origin, [opened](std::error_code ec) {
      opened->set_value(ec);
    });
    open_ec_2 = opened->get_future().get();

    ops::query_request req{};
    req.statement = "always-fail";
    req.retry_strategy = couchbase::make_fail_fast_retry_strategy();
    req.timeout = 5s;

    auto done = std::make_shared<std::promise<ops::query_response>>();
    cluster.execute(std::move(req), [done](ops::query_response r) {
      done->set_value(std::move(r));
    });
    res_2 = done->get_future().get();
    fail_fast_calls = service.always_fail_calls.load();

    auto closed = std::make_shared<std::promise<void>>();
    cluster.close([closed]() {
      closed->set_value();
    });
    closed->get_future().get();
  }

  guard.reset();
  io_thread.join();
  server->Shutdown();
  server->Wait();

  assert_false(static_cast<bool>(open_ec_1), "open(couchbase2://) succeeds");
  assert_false(static_cast<bool>(res_1.ctx.ec),
               "per-op custom strategy overrides fail_fast cluster default on couchbase2://");
  assert_eq(res_1.ctx.retry_attempts, std::size_t{ 1 }, "one retry recorded");
  assert_eq(calls_1.size(), std::size_t{ 1 }, "custom strategy called once");
  assert_true(calls_1[0].idempotent, "readonly=true query propagates idempotent()=true");
  assert_eq(calls_1[0].identifier, std::string{ "ps-per-op-1" }, "identifier matches context id");
  assert_false(static_cast<bool>(row_cb_res.ctx.ec),
               "query_request with row_callback retries and succeeds on couchbase2://");
  assert_eq(row_cb_res.ctx.retry_attempts, std::size_t{ 1 }, "row_callback query recorded 1 retry");
  assert_eq(delivered_rows.size(), std::size_t{ 1 }, "row_callback delivered row on retry");
  assert_eq(delivered_rows[0], std::string{ "{\"row\":42}" }, "row_callback payload intact");
  assert_true(search_res.ctx.client_context_id.empty(),
              "search_request without client_context_id does not receive a fabricated UUID");
  assert_eq(qctx.ec,
            std::error_code{ couchbase::errc::common::feature_not_available },
            "query_stream rejects couchbase2:// upfront");
  assert_eq(qctx.client_context_id, std::string{ "ps-qs-1" }, "query_stream keeps context id");
  assert_eq(prepared_qstream_err.ec(),
            std::error_code{ couchbase::errc::common::feature_not_available },
            "public dispatch_query_stream with adhoc(false) rejects couchbase2:// upfront");
  assert_eq(actx.ec,
            std::error_code{ couchbase::errc::common::feature_not_available },
            "analytics_query_stream rejects couchbase2:// upfront");
  assert_eq(
    actx.client_context_id, std::string{ "ps-as-1" }, "analytics_query_stream keeps context id");
  assert_false(static_cast<bool>(open_ec_2), "second open(couchbase2://) succeeds");
  assert_eq(res_2.ctx.ec,
            std::error_code{ couchbase::errc::common::temporary_failure },
            "per-op fail_fast declines retry on couchbase2://");
  assert_eq(res_2.ctx.retry_attempts, std::size_t{ 0 }, "per-op fail_fast records 0 retries");
  assert_eq(fail_fast_calls, 1, "per-op fail_fast dispatches exactly one RPC");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(non_kv_retry_dispatch_semantics), {}, timeout::integration },
      { CASE(closing_the_cluster_during_a_non_kv_backoff_still_answers), {}, timeout::slow },
      { CASE(non_kv_retry_budget_exhaustion), {}, timeout::integration },
      { CASE(non_kv_budget_exhaustion_between_attempts), {}, timeout::integration },
      { CASE(non_kv_budget_exhaustion_in_flight), {}, timeout::integration },
      { CASE(non_kv_pre_dispatch_expired_budget_is_unambiguous), {}, timeout::integration },
      { CASE(non_kv_management_budget_exhaustion), {}, timeout::integration },
      { CASE(operation_kind_for_classifies_all_non_kv_requests) },
      { CASE(custom_retry_strategy_rejects_non_kv), {}, timeout::integration },
      { CASE(closing_cluster_cancels_non_kv_backoff_timer_immediately), {}, timeout::slow },
      { CASE(closing_cluster_with_immediate_io_stop_delivers_non_kv_cluster_closed),
        {},
        timeout::slow },
      { CASE(non_kv_execute_after_close_preserves_client_context_id), {}, timeout::slow },
      { CASE(non_kv_huge_and_negative_retry_delays_are_clamped_safely), {}, timeout::slow },
      { CASE(non_kv_timer_expiry_after_stopped_does_not_redispatch_rpc), {}, timeout::slow },
      { CASE(per_operation_retry_strategy_and_streaming_guard_on_couchbase2), {}, timeout::slow },
    },
  };
}

} // namespace couchbase::test
