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

// Transport-level retry for KV couchbase2 operations (CXXCBC-896), specifically the property that a
// retried operation stays inside its overall time budget. Drives a real core::cluster against a
// localhost KvService so the whole path -- routing, retry decision, backoff, re-dispatch and the
// per-attempt deadline -- is exercised together; the budget is a property of their interaction and
// is not observable from any one of them. Env-agnostic: local server, no external gateway.

#define COUCHBASE_CXX_CLIENT_IGNORE_CORE_DEPRECATIONS

#include "framework/test_registry.hxx"

#include "callback_queue_keepalive.hxx"

#include "core/operations.hxx"

#include "core/cluster.hxx"

#include "core/cluster_credentials.hxx"
#include "core/document_id.hxx"
#include "core/origin.hxx"
#include "core/utils/binary.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/best_effort_retry_strategy.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/lookup_in_specs.hxx>
#include <couchbase/mutate_in_specs.hxx>
#include <couchbase/retry_reason.hxx>

#include <couchbase/kv/v1/kv.grpc.pb.h>

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>

#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server_builder.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <future>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace couchbase::test
{
namespace
{
namespace ops = ::couchbase::core::operations;
namespace v1 = ::couchbase::kv::v1;
using ::couchbase::core::cluster_credentials;
using ::couchbase::core::document_id;
using ::couchbase::core::origin;
using ::couchbase::core::utils::parse_connection_string;
using namespace std::chrono_literals;

// Answers UNAVAILABLE (retryable: service_not_available) immediately for the first two dispatches,
// then stops answering. The pause is what exposes the budget: by the time the third attempt is
// issued most of the operation's time is already spent on backoff, so the deadline that attempt
// receives is the whole question.
class stalling_kv_service final : public v1::KvService::Service
{
public:
  std::atomic<int> calls{ 0 };

  auto Get(grpc::ServerContext* context,
           const v1::GetRequest* /* request */,
           v1::GetResponse* /* response */) -> grpc::Status override
  {
    if (++calls <= 2) {
      return { grpc::StatusCode::UNAVAILABLE, "try again" };
    }
    // Outlasts any budget this test grants, so the client's deadline is what ends the call -- but
    // polled rather than slept through, so the handler returns once the client gives up instead of
    // running on into the suite's teardown and holding the server past Shutdown().
    const auto give_up_by = std::chrono::steady_clock::now() + 5s;
    while (!context->IsCancelled() && std::chrono::steady_clock::now() < give_up_by) {
      std::this_thread::sleep_for(5ms);
    }
    return { grpc::StatusCode::UNAVAILABLE, "still unavailable" };
  }
};

// Never answers anything but UNAVAILABLE, and answers it immediately. The retry strategy always
// permits a retry for service_not_available, so nothing here ever ends the loop from below: what
// ends it is the operation's own deadline.
class unavailable_kv_service final : public v1::KvService::Service
{
public:
  std::atomic<int> calls{ 0 };

  auto Get(grpc::ServerContext* /* context */,
           const v1::GetRequest* /* request */,
           v1::GetResponse* /* response */) -> grpc::Status override
  {
    ++calls;
    return { grpc::StatusCode::UNAVAILABLE, "never available" };
  }

  // An unimplemented RPC answers UNIMPLEMENTED, which is terminal rather than retryable, so a
  // mutation against a Get-only service would end on its first attempt without ever entering the
  // loop this file exists to test -- and the dispatch counter, incremented only in Get, would sit
  // at zero.
  auto Upsert(grpc::ServerContext* /* context */,
              const v1::UpsertRequest* /* request */,
              v1::UpsertResponse* /* response */) -> grpc::Status override
  {
    ++calls;
    return { grpc::StatusCode::UNAVAILABLE, "never available" };
  }

  auto LookupIn(grpc::ServerContext* /* context */,
                const v1::LookupInRequest* /* request */,
                v1::LookupInResponse* /* response */) -> grpc::Status override
  {
    ++calls;
    return { grpc::StatusCode::UNAVAILABLE, "never available" };
  }

  auto MutateIn(grpc::ServerContext* /* context */,
                const v1::MutateInRequest* /* request */,
                v1::MutateInResponse* /* response */) -> grpc::Status override
  {
    ++calls;
    return { grpc::StatusCode::UNAVAILABLE, "never available" };
  }
};

class mixed_close_kv_service final : public v1::KvService::Service
{
public:
  std::promise<void> stall_entered{};
  std::atomic<bool> stall_signaled{ false };
  std::atomic<bool> stopping{ false };

  auto Get(grpc::ServerContext* context,
           const v1::GetRequest* request,
           v1::GetResponse* /* response */) -> grpc::Status override
  {
    if (request->key() == "stall") {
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
    return { grpc::StatusCode::UNAVAILABLE, "retry later" };
  }
};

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

// Fails a fixed number of dispatches with UNAVAILABLE and then serves the document, so the number
// of retries the operation performs is decided by the service rather than by timing.
class flaky_kv_service final : public v1::KvService::Service
{
public:
  explicit flaky_kv_service(int failures)
    : failures_{ failures }
  {
  }

  std::atomic<int> calls{ 0 };

  auto Get(grpc::ServerContext* /* context */,
           const v1::GetRequest* /* request */,
           v1::GetResponse* response) -> grpc::Status override
  {
    if (++calls <= failures_) {
      return { grpc::StatusCode::UNAVAILABLE, "not yet" };
    }
    response->set_content_uncompressed("{}");
    response->set_cas(42);
    return grpc::Status::OK;
  }

  auto LookupIn(grpc::ServerContext* /* context */,
                const v1::LookupInRequest* /* request */,
                v1::LookupInResponse* response) -> grpc::Status override
  {
    if (++calls <= failures_) {
      return { grpc::StatusCode::UNAVAILABLE, "not yet" };
    }
    response->set_cas(42);
    response->add_specs()->set_content(R"("ok")");
    return grpc::Status::OK;
  }

  auto MutateIn(grpc::ServerContext* /* context */,
                const v1::MutateInRequest* /* request */,
                v1::MutateInResponse* response) -> grpc::Status override
  {
    if (++calls <= failures_) {
      return { grpc::StatusCode::UNAVAILABLE, "not yet" };
    }
    response->set_cas(84);
    response->add_specs()->set_content("5");
    return grpc::Status::OK;
  }

private:
  const int failures_;
};

// A retried operation must finish at its deadline, not at "deadline + one more full timeout".
//
// The budget is 400ms and the backoff is a flat 150ms, so the third attempt starts around 300ms in
// with roughly 100ms of budget left, against a server that has stopped answering. Given the
// remaining budget the operation ends at ~400ms; given a fresh full-length one it ends at ~700ms.
// The assertion is placed between those two outcomes, so it fails if an attempt is ever handed more
// time than the operation has left.
void
a_retried_kv_operation_stays_within_its_budget([[maybe_unused]] context& ctx)
{
  int port = 0;
  stalling_kv_service service;
  pin_callback_queue(); // CXXCBC-919: a channel per case cycles gRPC's callback queue

  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
  origin cluster_origin{ cluster_credentials{}, parsed }; // no credentials -> plaintext allowed
  cluster_origin.options().enable_tls = false;
  cluster_origin.options().default_retry_strategy_ =
    couchbase::make_best_effort_retry_strategy([](std::size_t) {
      return 150ms;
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
  assert_false(static_cast<bool>(opened.get_future().get()), "open(couchbase2://) succeeds");

  ops::get_request request;
  request.id = document_id{ "b", "s", "c", "k" };
  request.timeout = 400ms;

  const auto started = std::chrono::steady_clock::now();
  std::promise<ops::get_response> done;
  cluster.execute(std::move(request), [&done](ops::get_response response) {
    done.set_value(std::move(response));
  });
  const auto result = done.get_future().get();
  const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
    std::chrono::steady_clock::now() - started);

  // Tear down before asserting. A failed assertion throws, and unwinding past a still-joinable
  // std::thread calls std::terminate -- which would replace the assertion's message with a bare
  // "terminate called", hiding exactly the failure this case exists to report.
  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();
  guard.reset();
  io_thread.join();
  server->Shutdown(std::chrono::system_clock::now());

  // The call count is reported, not just tested: the two ways this can fail -- the first attempt
  // never reaching the service, or a retry not being issued -- are indistinguishable from a bare
  // "expected >= 2", and this case previously failed about one run in seven on a loaded machine
  // with no way to tell which had happened.
  assert_true(service.calls.load() >= 2,
              "the operation was retried at least once (dispatches reaching the service: " +
                std::to_string(service.calls.load()) + ")");
  // A timeout, not the last attempt's transport error: the operation is entitled to its whole
  // budget, so it ends on its deadline rather than on whichever UNAVAILABLE arrived last. The read
  // is idempotent, so the timeout is the unambiguous one.
  assert_true(result.ctx.ec() == couchbase::errc::common::unambiguous_timeout,
              "the operation ends on its deadline, reported as a timeout, got: " +
                result.ctx.ec().message());
#if defined(__has_feature)
#if __has_feature(thread_sanitizer)
  assert_true(elapsed < 2000ms,
              "a retried operation finishes at its deadline, not a full timeout past it");
#else
  assert_true(elapsed < 600ms,
              "a retried operation finishes at its deadline, not a full timeout past it");
#endif
#elif defined(__SANITIZE_THREAD__)
  assert_true(elapsed < 2000ms,
              "a retried operation finishes at its deadline, not a full timeout past it");
#else
  assert_true(elapsed < 600ms,
              "a retried operation finishes at its deadline, not a full timeout past it");
#endif
}

// A request issued through the public API carries no timeout unless the caller asked for one, and
// the strategy never refuses a retry for service_not_available. The bound therefore has to come
// from the cluster's own key_value_timeout; without that fallback the loop has nothing to stop it
// and the caller's handler is never invoked -- not a timeout, not an error, no completion at all.
//
// key_value_timeout is set well below the stock default so the case both runs quickly and names
// where the bound comes from: a bound sourced from anywhere else would not honour it. The wait is
// bounded so that "never completes" fails the case rather than hanging the suite.
void
an_operation_without_a_timeout_is_bounded_by_the_cluster_default([[maybe_unused]] context& ctx)
{
  int port = 0;
  unavailable_kv_service service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
  origin cluster_origin{ cluster_credentials{}, parsed };
  cluster_origin.options().enable_tls = false;
  cluster_origin.options().key_value_timeout = 400ms;
  cluster_origin.options().default_retry_strategy_ =
    couchbase::make_best_effort_retry_strategy([](std::size_t) {
      return 50ms;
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
  assert_false(static_cast<bool>(opened.get_future().get()), "open(couchbase2://) succeeds");

  ops::get_request request;
  request.id = document_id{ "b", "s", "c", "k" };
  // No request.timeout: this is what a caller who passes no options sends.

  const auto started = std::chrono::steady_clock::now();
  std::promise<ops::get_response> done;
  auto answered = done.get_future();
  cluster.execute(std::move(request), [&done](ops::get_response response) {
    done.set_value(std::move(response));
  });
  const auto arrived = answered.wait_for(5s) == std::future_status::ready;
  const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
    std::chrono::steady_clock::now() - started);
  // Only retrieved once known ready: get() on an unfulfilled future would block here, turning a
  // dropped completion into a hung suite rather than the named failure asserted below.
  const auto terminal_ec = arrived ? answered.get().ctx.ec() : std::error_code{};

  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();
  guard.reset();
  io_thread.join();
  server->Shutdown(std::chrono::system_clock::now());

  assert_true(arrived, "an operation carrying no timeout of its own still completes");
  assert_true(elapsed < 2s, "and is bounded by the cluster's key_value_timeout");
  assert_true(service.calls.load() >= 2,
              "it did retry before giving up (dispatches reaching the service: " +
                std::to_string(service.calls.load()) + ")");
  // Which answer the bound produces, not merely that one arrives. Ending on the deadline is a
  // timeout; ending on the last attempt's response would surface the transport's temporary_failure
  // instead, which is what the classic transport would never report for this condition.
  assert_true(terminal_ec == couchbase::errc::common::unambiguous_timeout,
              "and reports the deadline as a timeout, got: " + terminal_ec.message());
}

// The loop accumulates attempts and reasons across re-issues, and RFC 77 makes both part of the
// error context. They are reported from the request the loop carries, so what the caller reads is
// what the loop actually did -- the count was previously pinned at zero in make_error_context, so
// an operation retried twenty-nine times reported none of them.
//
// The service decides the number of retries rather than the clock, which is what makes the exact
// count assertable.
void
a_retried_operation_reports_its_attempts_and_reasons([[maybe_unused]] context& ctx)
{
  int port = 0;
  flaky_kv_service service{ 2 };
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
      return 50ms;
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
  assert_false(static_cast<bool>(opened.get_future().get()), "open(couchbase2://) succeeds");

  ops::get_request request;
  request.id = document_id{ "b", "s", "c", "k" };
  request.timeout = 5s; // generous: the service, not the deadline, ends the retrying here

  std::promise<ops::get_response> done;
  cluster.execute(std::move(request), [&done](ops::get_response response) {
    done.set_value(std::move(response));
  });
  const auto result = done.get_future().get();

  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();
  guard.reset();
  io_thread.join();
  server->Shutdown(std::chrono::system_clock::now());

  assert_false(static_cast<bool>(result.ctx.ec()), "the third attempt succeeds");
  assert_eq(result.ctx.retry_attempts(), std::size_t{ 2 }, "both retries are reported");
  assert_eq(result.ctx.retry_reasons().count(couchbase::retry_reason::service_not_available),
            std::size_t{ 1 },
            "and the reason they were retried for is reported with them");
}

// A mutation that exhausted its budget after being dispatched is ambiguous, and must say so.
//
// Once the loop ends an operation on its deadline rather than on the last attempt's response, the
// path that reports it has to decide the same question the classic transport decides in
// mcbp_command::cancel(): whether the server may have applied the write. It is decided by whether
// anything was ever sent, not by whether the final attempt was -- the attempt that ends the
// operation sends nothing, but its predecessors did. A caller that declines to replay ambiguous
// mutations depends on this, and unambiguous_timeout would tell it the write provably never landed.
//
// The read in the sibling cases covers the other arm: idempotent, so unambiguous either way.
void
a_retried_mutation_that_runs_out_of_budget_is_ambiguous([[maybe_unused]] context& ctx)
{
  int port = 0;
  unavailable_kv_service service;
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
      return 50ms;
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
  assert_false(static_cast<bool>(opened.get_future().get()), "open(couchbase2://) succeeds");

  ops::upsert_request request;
  request.id = document_id{ "b", "s", "c", "k" };
  request.value = couchbase::core::utils::to_binary("{}");
  request.timeout = 400ms;

  std::promise<ops::upsert_response> done;
  auto answered = done.get_future();
  cluster.execute(std::move(request), [&done](ops::upsert_response response) {
    done.set_value(std::move(response));
  });
  const auto arrived = answered.wait_for(5s) == std::future_status::ready;
  const auto terminal_ec = arrived ? answered.get().ctx.ec() : std::error_code{};

  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();
  guard.reset();
  io_thread.join();
  server->Shutdown(std::chrono::system_clock::now());

  assert_true(arrived, "the mutation completes");
  assert_true(service.calls.load() >= 2,
              "it was dispatched more than once, so the server may have seen it (dispatches: " +
                std::to_string(service.calls.load()) + ")");
  assert_true(terminal_ec == couchbase::errc::common::ambiguous_timeout,
              "a dispatched mutation that ran out of budget is ambiguous, got: " +
                terminal_ec.message());
}

// Closing the cluster while an operation sits in its backoff must still answer the caller. Two
// properties are pinned here: that the completion is delivered and not dropped, whichever side of
// the close the attempt lands on, and that the answer is terminal rather than the last retryable
// response, which would tell the caller to try again against a cluster that is gone.
//
// Both sides are reachable. close() latches stopped_ on the caller's thread but only posts the
// teardown that clears the component, so the re-entry from the timer answers cluster_closed once
// that has run, while a completion processed after the latch is answered by the retry loop itself.
// A call the close's own drain cancelled answers request_canceled, which is terminal too.
//
// The bounded wait is what keeps a dropped completion a failing assertion rather than a hung suite.
void
closing_the_cluster_during_a_backoff_still_answers([[maybe_unused]] context& ctx)
{
  int port = 0;
  unavailable_kv_service service;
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
  assert_false(static_cast<bool>(opened.get_future().get()), "open(couchbase2://) succeeds");

  ops::get_request request;
  request.id = document_id{ "b", "s", "c", "k" };
  request.timeout = 10s; // the close, not the deadline, is what ends this operation

  std::promise<ops::get_response> done;
  auto answered = done.get_future();
  cluster.execute(std::move(request), [&done](ops::get_response response) {
    done.set_value(std::move(response));
  });

  // Wait for the first attempt to have been made and failed, so the operation is provably in a
  // backoff when the cluster closes rather than still connecting. Bounded: if the attempt never
  // reaches the service the case has not set up what it claims to test, and that should be a named
  // failure rather than a spin until the harness times the whole suite out.
  const auto first_attempt_by = std::chrono::steady_clock::now() + 5s;
  while (service.calls.load() < 1 && std::chrono::steady_clock::now() < first_attempt_by) {
    std::this_thread::sleep_for(5ms);
  }
  const auto reached_the_service = service.calls.load() >= 1;

  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();

  const auto arrived = answered.wait_for(5s) == std::future_status::ready;
  auto answer_ec = std::error_code{};
  if (arrived) {
    answer_ec = answered.get().ctx.ec();
  }

  guard.reset();
  io_thread.join();
  server->Shutdown(std::chrono::system_clock::now());

  assert_true(reached_the_service,
              "the first attempt reached the service, so a backoff was entered");
  assert_true(arrived, "closing the cluster mid-backoff still answers the caller");
  // Not merely "an answer arrived". Two codes are correct and both are terminal: cluster_closed
  // when the close was observed before the next attempt went out, and request_canceled when the
  // close's own drain cancelled the call already in flight. temporary_failure is the one that must
  // never arrive -- it tells a caller to try again against a cluster that is gone -- so naming the
  // accepted pair is what lets this case see which of the three it got.
  assert_true(answer_ec == errc::network::cluster_closed ||
                answer_ec == errc::common::request_canceled,
              "closing mid-backoff answers terminally, got: " + answer_ec.message());
}

void
lookup_in_retries_through_the_cluster_and_returns_specs([[maybe_unused]] context& ctx)
{
  int port = 0;
  flaky_kv_service service{ 1 };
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
      return 50ms;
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

  ops::lookup_in_response result{};
  if (!open_ec) {
    couchbase::lookup_in_specs specs{ couchbase::lookup_in_specs::get("a") };
    ops::lookup_in_request request;
    request.id = document_id{ "b", "s", "c", "k" };
    request.specs = specs.specs();
    request.timeout = 5s;

    std::promise<ops::lookup_in_response> done;
    cluster.execute(std::move(request), [&done](ops::lookup_in_response response) {
      done.set_value(std::move(response));
    });
    result = done.get_future().get();
  }

  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();
  guard.reset();
  io_thread.join();
  server->Shutdown(std::chrono::system_clock::now());

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_false(static_cast<bool>(result.ctx.ec()), "lookup_in succeeds on retry");
  assert_eq(result.ctx.retry_attempts(), std::size_t{ 1 }, "one retry attempt is reported");
  assert_eq(result.ctx.retry_reasons().count(couchbase::retry_reason::service_not_available),
            std::size_t{ 1 },
            "service_not_available retry reason is reported");
  assert_eq(result.cas.value(), std::uint64_t{ 42 }, "lookup_in cas is returned");
  assert_eq(result.fields.size(), std::size_t{ 1 }, "lookup_in returns 1 field");
  assert_eq(couchbase::core::utils::to_string(result.fields[0].value),
            std::string{ R"("ok")" },
            "lookup_in returns decoded spec content");
}

void
mutate_in_retries_through_the_cluster_and_returns_specs([[maybe_unused]] context& ctx)
{
  int port = 0;
  flaky_kv_service service{ 1 };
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
      return 50ms;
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

  ops::mutate_in_response result{};
  if (!open_ec) {
    couchbase::mutate_in_specs specs{ couchbase::mutate_in_specs::increment("count", 5) };
    ops::mutate_in_request request;
    request.id = document_id{ "b", "s", "c", "k" };
    request.specs = specs.specs();
    request.timeout = 5s;

    std::promise<ops::mutate_in_response> done;
    cluster.execute(std::move(request), [&done](ops::mutate_in_response response) {
      done.set_value(std::move(response));
    });
    result = done.get_future().get();
  }

  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();
  guard.reset();
  io_thread.join();
  server->Shutdown(std::chrono::system_clock::now());

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_false(static_cast<bool>(result.ctx.ec()), "mutate_in succeeds on retry");
  assert_eq(result.ctx.retry_attempts(), std::size_t{ 1 }, "one retry attempt is reported");
  assert_eq(result.ctx.retry_reasons().count(couchbase::retry_reason::service_not_available),
            std::size_t{ 1 },
            "service_not_available retry reason is reported");
  assert_eq(result.cas.value(), std::uint64_t{ 84 }, "mutate_in cas is returned");
  assert_eq(result.fields.size(), std::size_t{ 1 }, "mutate_in returns 1 field");
  assert_eq(couchbase::core::utils::to_string(result.fields[0].value),
            std::string{ "5" },
            "mutate_in returns decoded counter content");
}

// Closing the cluster while KV operations sit in a 10s retry backoff must cancel their timers
// immediately and report cluster_closed with accumulated retry metadata.
void
closing_cluster_cancels_kv_backoff_timer_immediately([[maybe_unused]] context& ctx)
{
  int port = 0;
  unavailable_kv_service service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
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

  ops::get_request get_req;
  get_req.id = document_id{ "b", "s", "c", "k-get" };
  get_req.timeout = 30s;
  auto get_done = std::make_shared<std::promise<ops::get_response>>();
  auto get_future = get_done->get_future();
  cluster.execute(std::move(get_req), [get_done](ops::get_response response) {
    get_done->set_value(std::move(response));
  });

  ops::upsert_request upsert_req;
  upsert_req.id = document_id{ "b", "s", "c", "k-upsert" };
  upsert_req.value = couchbase::core::utils::to_binary("{}");
  upsert_req.durability_level = couchbase::durability_level::majority;
  upsert_req.timeout = 30s;
  auto upsert_done = std::make_shared<std::promise<ops::upsert_response>>();
  auto upsert_future = upsert_done->get_future();
  cluster.execute(std::move(upsert_req), [upsert_done](ops::upsert_response response) {
    upsert_done->set_value(std::move(response));
  });

  const auto both_entered = entered.wait_for(5s) == std::future_status::ready;
  // Flush the single-threaded io_context so both schedule_protostellar_retry() calls finish arming
  // before close() runs.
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

  const auto get_arrived = get_future.wait_for(0ms) == std::future_status::ready;
  const auto upsert_arrived = upsert_future.wait_for(0ms) == std::future_status::ready;
  const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
    std::chrono::steady_clock::now() - close_started);

  ops::get_response get_res{};
  if (get_arrived) {
    get_res = get_future.get();
  }
  ops::upsert_response upsert_res{};
  if (upsert_arrived) {
    upsert_res = upsert_future.get();
  }

  guard.reset();
  io_thread.join();
  server->Shutdown(std::chrono::system_clock::now());
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_true(both_entered && timers_armed, "both KV operations entered the 10s backoff");
  assert_true(get_arrived && upsert_arrived,
              "both KV operations completed before close() returned");
  assert_true(elapsed < 5s,
              "backoff timers were cancelled immediately rather than waiting 10s (elapsed=" +
                std::to_string(elapsed.count()) + "ms)");
  assert_eq(service.calls.load(), 2, "no retry attempt was dispatched after close");
  assert_eq(get_res.ctx.id(), std::string{ "k-get" }, "get preserves document id");
  assert_eq(get_res.ctx.ec(),
            std::error_code{ errc::network::cluster_closed },
            "get reports cluster_closed");
  assert_eq(get_res.ctx.retry_attempts(), std::size_t{ 1 }, "get preserves retry_attempts");
  assert_eq(get_res.ctx.retry_reasons().count(couchbase::retry_reason::service_not_available),
            std::size_t{ 1 },
            "get preserves service_not_available retry reason");
  assert_eq(upsert_res.ctx.id(), std::string{ "k-upsert" }, "upsert preserves document id");
  assert_eq(upsert_res.ctx.ec(),
            std::error_code{ errc::network::cluster_closed },
            "durable upsert reports cluster_closed");
  assert_eq(upsert_res.ctx.retry_attempts(), std::size_t{ 1 }, "upsert preserves retry_attempts");
  assert_eq(upsert_res.ctx.retry_reasons().count(couchbase::retry_reason::service_not_available),
            std::size_t{ 1 },
            "upsert preserves service_not_available retry reason");
}

void
closing_cluster_cancels_subdoc_backoff_timers([[maybe_unused]] context& ctx)
{
  int port = 0;
  unavailable_kv_service service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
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

  ops::lookup_in_request lookup_req;
  lookup_req.id = document_id{ "b", "s", "c", "k-lookup" };
  lookup_req.specs = couchbase::lookup_in_specs{ couchbase::lookup_in_specs::get("a") }.specs();
  lookup_req.timeout = 30s;
  auto lookup_done = std::make_shared<std::promise<ops::lookup_in_response>>();
  auto lookup_future = lookup_done->get_future();
  cluster.execute(std::move(lookup_req), [lookup_done](ops::lookup_in_response response) {
    lookup_done->set_value(std::move(response));
  });

  ops::mutate_in_request mutate_req;
  mutate_req.id = document_id{ "b", "s", "c", "k-mutate" };
  mutate_req.specs =
    couchbase::mutate_in_specs{ couchbase::mutate_in_specs::increment("a", 1) }.specs();
  mutate_req.durability_level = couchbase::durability_level::majority;
  mutate_req.timeout = 30s;
  auto mutate_done = std::make_shared<std::promise<ops::mutate_in_response>>();
  auto mutate_future = mutate_done->get_future();
  cluster.execute(std::move(mutate_req), [mutate_done](ops::mutate_in_response response) {
    mutate_done->set_value(std::move(response));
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

  const auto lookup_arrived = lookup_future.wait_for(0ms) == std::future_status::ready;
  const auto mutate_arrived = mutate_future.wait_for(0ms) == std::future_status::ready;
  const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
    std::chrono::steady_clock::now() - close_started);

  ops::lookup_in_response lookup_res{};
  if (lookup_arrived) {
    lookup_res = lookup_future.get();
  }
  ops::mutate_in_response mutate_res{};
  if (mutate_arrived) {
    mutate_res = mutate_future.get();
  }

  guard.reset();
  io_thread.join();
  server->Shutdown(std::chrono::system_clock::now());
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_true(both_entered && timers_armed, "both subdoc ops entered the 10s backoff");
  assert_true(lookup_arrived && mutate_arrived, "both subdoc ops completed before close returned");
  assert_true(elapsed < 5s, "subdoc backoff timers cancelled immediately");
  assert_eq(service.calls.load(), 2, "no subdoc retry attempt was dispatched after close");
  assert_eq(lookup_res.ctx.id(), std::string{ "k-lookup" }, "lookup_in preserves document id");
  assert_eq(lookup_res.ctx.ec(),
            std::error_code{ errc::network::cluster_closed },
            "lookup_in reports cluster_closed");
  assert_eq(lookup_res.ctx.retry_attempts(), std::size_t{ 1 }, "lookup_in preserves retries");
  assert_eq(lookup_res.ctx.retry_reasons().count(couchbase::retry_reason::service_not_available),
            std::size_t{ 1 },
            "lookup_in preserves service_not_available");
  assert_eq(mutate_res.ctx.id(), std::string{ "k-mutate" }, "mutate_in preserves document id");
  assert_eq(mutate_res.ctx.ec(),
            std::error_code{ errc::network::cluster_closed },
            "mutate_in reports cluster_closed");
  assert_eq(mutate_res.ctx.retry_attempts(), std::size_t{ 1 }, "mutate_in preserves retries");
  assert_eq(mutate_res.ctx.retry_reasons().count(couchbase::retry_reason::service_not_available),
            std::size_t{ 1 },
            "mutate_in preserves service_not_available");
}

// Mirrors public_cluster::do_close(): stops io_context immediately once core::cluster::close()
// invokes its handler. Both a backoff-waiting operation and a drained in-flight RPC must already
// have delivered their completions before close() returns.
void
closing_cluster_with_immediate_io_stop_delivers_kv_cluster_closed([[maybe_unused]] context& ctx)
{
  int port = 0;
  mixed_close_kv_service service;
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

  ops::get_request backoff_req;
  backoff_req.id = document_id{ "b", "s", "c", "backoff" };
  backoff_req.timeout = 30s;
  auto backoff_done = std::make_shared<std::promise<ops::get_response>>();
  auto backoff_future = backoff_done->get_future();
  cluster.execute(std::move(backoff_req), [backoff_done](ops::get_response response) {
    backoff_done->set_value(std::move(response));
  });

  ops::get_request stall_req;
  stall_req.id = document_id{ "b", "s", "c", "stall" };
  stall_req.timeout = 30s;
  auto stall_done = std::make_shared<std::promise<ops::get_response>>();
  auto stall_future = stall_done->get_future();
  cluster.execute(std::move(stall_req), [stall_done](ops::get_response response) {
    stall_done->set_value(std::move(response));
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
  // Stop immediately after close()'s handler, matching public_cluster::do_close().
  io.stop();
  guard.reset();
  io_thread.join();
  service.stopping.store(true);
  server->Shutdown(std::chrono::system_clock::now());
  server->Wait();

  const auto backoff_arrived = backoff_future.wait_for(0ms) == std::future_status::ready;
  const auto stall_arrived = stall_future.wait_for(0ms) == std::future_status::ready;
  ops::get_response backoff_res{};
  if (backoff_arrived) {
    backoff_res = backoff_future.get();
  }
  ops::get_response stall_res{};
  if (stall_arrived) {
    stall_res = stall_future.get();
  }

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_true(both_ready && timer_armed, "backoff timer armed and in-flight RPC active");
  assert_true(backoff_arrived, "backed-off op completed before close() returned and io.stop() ran");
  assert_eq(backoff_res.ctx.ec(),
            std::error_code{ errc::network::cluster_closed },
            "backed-off op reports cluster_closed");
  assert_eq(backoff_res.ctx.retry_attempts(), std::size_t{ 1 }, "retry_attempts preserved");
  assert_eq(backoff_res.ctx.retry_reasons().count(couchbase::retry_reason::service_not_available),
            std::size_t{ 1 },
            "service_not_available preserved");
  assert_true(stall_arrived,
              "drained in-flight RPC completed before close() returned and io.stop() ran");
  assert_eq(stall_res.ctx.ec(),
            std::error_code{ errc::common::request_canceled },
            "drained in-flight RPC reports request_canceled");
}

void
multithreaded_io_context_close_vs_retry_expiry_race([[maybe_unused]] context& ctx)
{
  int port = 0;
  unavailable_kv_service service;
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
      return 1ms;
    });

  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  std::vector<std::thread> io_threads;
  io_threads.reserve(4);
  for (int i = 0; i < 4; ++i) {
    io_threads.emplace_back([&io]() {
      io.run();
    });
  }
  couchbase::core::cluster cluster{ io };

  std::promise<std::error_code> opened;
  cluster.open(cluster_origin, [&opened](std::error_code ec) {
    opened.set_value(ec);
  });
  const auto open_ec = opened.get_future().get();

  constexpr std::size_t num_ops = 32;
  struct race_state {
    std::vector<std::atomic<int>> completion_counts;
    std::vector<std::promise<std::error_code>> promises;
    explicit race_state(std::size_t n)
      : completion_counts(n)
      , promises(n)
    {
      for (auto& c : completion_counts) {
        c.store(0);
      }
    }
  };
  auto state = std::make_shared<race_state>(num_ops);
  std::vector<std::future<std::error_code>> futures;
  futures.reserve(num_ops);
  for (std::size_t i = 0; i < num_ops; ++i) {
    futures.push_back(state->promises[i].get_future());
    ops::get_request req;
    req.id = document_id{ "b", "s", "c", "race-" + std::to_string(i) };
    req.timeout = 30s;
    cluster.execute(std::move(req), [i, state](ops::get_response res) {
      if (state->completion_counts[i].fetch_add(1) == 0) {
        state->promises[i].set_value(res.ctx.ec());
      }
    });
  }

  const auto wait_by = std::chrono::steady_clock::now() + 5s;
  while (service.calls.load() < static_cast<int>(num_ops) &&
         std::chrono::steady_clock::now() < wait_by) {
    std::this_thread::sleep_for(1ms);
  }
  const int calls_before_close = service.calls.load();

  auto closed = std::make_shared<std::promise<void>>();
  cluster.close([closed]() {
    closed->set_value();
  });
  closed->get_future().get();

  const auto collect_by = std::chrono::steady_clock::now() + 5s;
  std::size_t arrived = 0;
  std::size_t valid_terminal = 0;
  for (auto& f : futures) {
    if (f.wait_until(collect_by) == std::future_status::ready) {
      ++arrived;
      const auto ec = f.get();
      if (ec == errc::network::cluster_closed || ec == errc::common::request_canceled) {
        ++valid_terminal;
      }
    }
  }

  guard.reset();
  for (auto& t : io_threads) {
    t.join();
  }
  server->Shutdown(std::chrono::system_clock::now());
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_true(calls_before_close >= static_cast<int>(num_ops),
              "all ops reached the server before close so retry timers were exercised");
  assert_eq(arrived, num_ops, "every concurrent op completed");
  assert_eq(valid_terminal, num_ops, "every op completed with cluster_closed or request_canceled");
  for (std::size_t i = 0; i < num_ops; ++i) {
    assert_eq(state->completion_counts[i].load(), 1, "each op handler ran exactly once");
  }
}

void
negative_and_huge_retry_delays_are_clamped_safely([[maybe_unused]] context& ctx)
{
  // Part A: milliseconds::min() clamps to zero without signed duration underflow and retries.
  {
    int port = 0;
    flaky_kv_service service{ 1 };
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

    ops::get_request req;
    req.id = document_id{ "b", "s", "c", "neg-delay" };
    req.timeout = 5s;
    auto done = std::make_shared<std::promise<ops::get_response>>();
    auto future = done->get_future();
    cluster.execute(std::move(req), [done](ops::get_response response) {
      done->set_value(std::move(response));
    });

    const auto arrived = future.wait_for(5s) == std::future_status::ready;
    const auto strategy_called = entered.wait_for(0ms) == std::future_status::ready;
    ops::get_response res{};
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
    server->Shutdown(std::chrono::system_clock::now());
    server->Wait();

    assert_false(static_cast<bool>(open_ec), "open succeeds for negative delay test");
    assert_true(strategy_called, "retry strategy returned milliseconds::min()");
    assert_true(arrived, "negative delay retry completed");
    assert_false(static_cast<bool>(res.ctx.ec()), "negative delay retry succeeded on attempt 2");
    assert_eq(service.calls.load(), 2, "exactly two RPC attempts ran");
  }

  // Part B: milliseconds::max() caps at the operation deadline without signed time_point overflow.
  {
    int port = 0;
    unavailable_kv_service service;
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
    ops::get_request req;
    req.id = document_id{ "b", "s", "c", "max-delay" };
    req.timeout = 500ms;
    auto done = std::make_shared<std::promise<ops::get_response>>();
    auto future = done->get_future();
    cluster.execute(std::move(req), [done](ops::get_response response) {
      done->set_value(std::move(response));
    });

    const auto arrived = future.wait_for(5s) == std::future_status::ready;
    const auto elapsed = std::chrono::steady_clock::now() - started;
    const auto strategy_called = entered.wait_for(0ms) == std::future_status::ready;
    ops::get_response res{};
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
    server->Shutdown(std::chrono::system_clock::now());
    server->Wait();

    assert_false(static_cast<bool>(open_ec), "open succeeds for max delay test");
    assert_true(strategy_called, "retry strategy returned milliseconds::max()");
    assert_true(arrived, "max-delay op timed out on deadline");
    assert_eq(res.ctx.ec(),
              std::error_code{ errc::common::unambiguous_timeout },
              "max-delay op reports unambiguous_timeout");
    assert_eq(service.calls.load(), 1, "huge delay waits until deadline without spinning");
    assert_true(elapsed >= 400ms, "huge delay waited out the deadline budget");
  }
}

void
timer_expiry_after_stopped_does_not_redispatch_kv_rpc([[maybe_unused]] context& ctx)
{
  int port = 0;
  unavailable_kv_service service;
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

  // Two-gate sequence on the single IO thread:
  // 1) gate1 is posted synchronously from retry_after() so it runs immediately after the 100ms
  //    timer is armed, pausing io_thread across expiry.
  // 2) gate2 is posted before releasing gate1; when gate1 exits, Asio's reactor moves the expired
  //    timer handler behind gate2 in op_queue_ ([gate2, timer_handler]).
  // 3) While io_thread blocks in gate2, cluster.close() sets stopped_ = true and queues teardown
  //    behind timer_handler ([timer_handler, close_task]). Releasing gate2 runs timer_handler with
  //    !timer_ec strictly before finish_close().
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

  ops::get_request req;
  req.id = document_id{ "b", "s", "c", "gate-key" };
  req.timeout = 30s;
  auto done = std::make_shared<std::promise<ops::get_response>>();
  auto future = done->get_future();
  cluster.execute(std::move(req), [done](ops::get_response response) {
    done->set_value(std::move(response));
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
  ops::get_response res{};
  if (arrived) {
    res = future.get();
  }

  guard.reset();
  io_thread.join();
  server->Shutdown(std::chrono::system_clock::now());
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_true(timer_scheduled && paused1 && paused2,
              "timer armed and queued strictly ahead of finish_close()");
  assert_true(arrived, "operation completed before close() returned");
  assert_eq(res.ctx.ec(),
            std::error_code{ errc::network::cluster_closed },
            "expired timer after close() delivers cluster_closed rather than request_canceled");
  assert_eq(service.calls.load(), 1, "expired timer after stopped_ dispatches zero new RPCs");
}

void
concurrent_close_and_throwing_backoff_handler_still_completes_close([[maybe_unused]] context& ctx)
{
  int port = 0;
  unavailable_kv_service service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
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
  std::atomic<int> caught_exceptions{ 0 };
  std::thread io_thread([&io, &caught_exceptions]() {
    while (true) {
      try {
        io.run();
        break;
      } catch (const std::runtime_error&) {
        ++caught_exceptions;
      }
    }
  });
  couchbase::core::cluster cluster{ io };

  auto opened = std::make_shared<std::promise<std::error_code>>();
  cluster.open(cluster_origin, [opened](std::error_code ec) {
    opened->set_value(ec);
  });
  const auto open_ec = opened->get_future().get();

  ops::get_request throw_req;
  throw_req.id = document_id{ "b", "s", "c", "throws" };
  throw_req.timeout = 30s;
  cluster.execute(std::move(throw_req), [](ops::get_response) {
    throw std::runtime_error("user handler failure");
  });

  ops::get_request sibling_req;
  sibling_req.id = document_id{ "b", "s", "c", "sibling" };
  sibling_req.timeout = 30s;
  auto sibling_done = std::make_shared<std::promise<ops::get_response>>();
  auto sibling_future = sibling_done->get_future();
  cluster.execute(std::move(sibling_req), [sibling_done](ops::get_response response) {
    sibling_done->set_value(std::move(response));
  });

  const auto both_entered = entered.wait_for(5s) == std::future_status::ready;
  auto armed = std::make_shared<std::promise<void>>();
  asio::post(io, [armed]() {
    armed->set_value();
  });
  const auto timers_armed = armed->get_future().wait_for(5s) == std::future_status::ready;

  auto close_a = std::make_shared<std::promise<void>>();
  auto close_b = std::make_shared<std::promise<void>>();
  auto close_a_future = close_a->get_future();
  auto close_b_future = close_b->get_future();
  std::thread closer([&cluster, close_b]() {
    cluster.close([close_b]() {
      close_b->set_value();
    });
  });
  cluster.close([close_a]() {
    close_a->set_value();
  });
  closer.join();

  const auto a_ok = close_a_future.wait_for(5s) == std::future_status::ready;
  const auto b_ok = close_b_future.wait_for(5s) == std::future_status::ready;
  const auto sibling_arrived = sibling_future.wait_for(5s) == std::future_status::ready;
  ops::get_response sibling_res{};
  if (sibling_arrived) {
    sibling_res = sibling_future.get();
  }

  guard.reset();
  io_thread.join();
  server->Shutdown(std::chrono::system_clock::now());
  server->Wait();

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_true(both_entered && timers_armed, "both ops entered 10s backoff");
  assert_true(a_ok && b_ok, "both concurrent close() calls completed despite throwing op handler");
  assert_eq(caught_exceptions.load(), 1, "throwing op handler ran once and was isolated");
  assert_true(sibling_arrived, "sibling backed-off op still delivered completion");
  assert_eq(sibling_res.ctx.ec(),
            std::error_code{ errc::network::cluster_closed },
            "sibling op reports cluster_closed");
}

void
concurrent_caller_execute_during_close_does_not_defer_drain([[maybe_unused]] context& ctx)
{
  int port = 0;
  mixed_close_kv_service service;
  pin_callback_queue();

  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  auto server = builder.BuildAndStart();

  auto parsed = parse_connection_string("couchbase2://127.0.0.1:" + std::to_string(port));
  origin cluster_origin{ cluster_credentials{}, parsed };
  cluster_origin.options().enable_tls = false;
  cluster_origin.options().default_retry_strategy_ =
    std::make_shared<signaling_retry_strategy>(10s, 1);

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

  auto stall_entered = service.stall_entered.get_future();
  ops::get_request stall_req;
  stall_req.id = document_id{ "b", "s", "c", "stall" };
  stall_req.timeout = 30s;
  auto stall_done = std::make_shared<std::promise<ops::get_response>>();
  auto stall_future = stall_done->get_future();
  cluster.execute(std::move(stall_req), [stall_done](ops::get_response response) {
    stall_done->set_value(std::move(response));
  });
  const auto stall_ready = stall_entered.wait_for(5s) == std::future_status::ready;

  // Hammer cluster.execute() from a caller thread across close() and immediate io.stop() to stress
  // concurrent shared_ptr<component> holders against component::close().
  std::atomic<bool> keep_issuing{ true };
  std::atomic<std::size_t> issued{ 0 };
  std::atomic<std::size_t> completed{ 0 };
  std::atomic<std::size_t> bad_status{ 0 };
  auto caller_started = std::make_shared<std::promise<void>>();
  auto caller_started_future = caller_started->get_future();
  std::thread caller([&]() {
    bool signaled = false;
    while (keep_issuing.load()) {
      // Bound in-flight count so TSan stays fast while keeping caller actively inside execute().
      if (issued.load() - completed.load() >= 64) {
        std::this_thread::yield();
        continue;
      }
      ops::get_request req;
      req.id = document_id{ "b", "s", "c", "concurrent" };
      req.timeout = 30s;
      issued.fetch_add(1);
      cluster.execute(std::move(req), [&completed, &bad_status](ops::get_response response) {
        const auto ec = response.ctx.ec();
        if (ec != errc::network::cluster_closed && ec != errc::common::request_canceled) {
          bad_status.fetch_add(1);
        }
        completed.fetch_add(1);
      });
      if (!signaled) {
        signaled = true;
        caller_started->set_value();
      }
      std::this_thread::yield();
    }
  });

  const auto caller_active = caller_started_future.wait_for(5s) == std::future_status::ready;
  auto closed = std::make_shared<std::promise<void>>();
  cluster.close([closed]() {
    closed->set_value();
  });
  closed->get_future().get();
  io.stop();
  keep_issuing.store(false);
  caller.join();

  guard.reset();
  io_thread.join();
  service.stopping.store(true);
  server->Shutdown(std::chrono::system_clock::now());
  server->Wait();

  const auto stall_arrived = stall_future.wait_for(0ms) == std::future_status::ready;
  ops::get_response stall_res{};
  if (stall_arrived) {
    stall_res = stall_future.get();
  }

  assert_false(static_cast<bool>(open_ec), "open(couchbase2://) succeeds");
  assert_true(stall_ready && caller_active, "stalled RPC and concurrent caller were active");
  assert_true(issued.load() > 0, "concurrent caller issued operations across close()");
  assert_true(stall_arrived,
              "stalled RPC was drained before close() returned despite concurrent execute()");
  assert_eq(stall_res.ctx.ec(),
            std::error_code{ errc::common::request_canceled },
            "stalled RPC reports request_canceled");
  assert_eq(completed.load(), issued.load(), "every concurrent execute() delivered a completion");
  assert_eq(bad_status.load(),
            std::size_t{ 0 },
            "every concurrent execute() reported cluster_closed or request_canceled");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_retried_kv_operation_stays_within_its_budget), {}, timeout::slow },
      { CASE(an_operation_without_a_timeout_is_bounded_by_the_cluster_default), {}, timeout::slow },
      { CASE(a_retried_operation_reports_its_attempts_and_reasons), {}, timeout::slow },
      { CASE(a_retried_mutation_that_runs_out_of_budget_is_ambiguous), {}, timeout::slow },
      { CASE(closing_the_cluster_during_a_backoff_still_answers), {}, timeout::slow },
      { CASE(lookup_in_retries_through_the_cluster_and_returns_specs), {}, timeout::slow },
      { CASE(mutate_in_retries_through_the_cluster_and_returns_specs), {}, timeout::slow },
      { CASE(closing_cluster_cancels_kv_backoff_timer_immediately), {}, timeout::slow },
      { CASE(closing_cluster_cancels_subdoc_backoff_timers), {}, timeout::slow },
      { CASE(closing_cluster_with_immediate_io_stop_delivers_kv_cluster_closed),
        {},
        timeout::slow },
      { CASE(multithreaded_io_context_close_vs_retry_expiry_race), {}, timeout::slow },
      { CASE(negative_and_huge_retry_delays_are_clamped_safely), {}, timeout::slow },
      { CASE(timer_expiry_after_stopped_does_not_redispatch_kv_rpc), {}, timeout::slow },
      { CASE(concurrent_close_and_throwing_backoff_handler_still_completes_close),
        {},
        timeout::slow },
      { CASE(concurrent_caller_execute_during_close_does_not_defer_drain), {}, timeout::slow },
    },
  };
}

} // namespace couchbase::test
