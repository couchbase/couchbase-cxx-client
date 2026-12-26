/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-Present Couchbase, Inc.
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

/*
 * A response path either completes a request or hands it to something that will. resolve_response()
 * decides that for a cancelled request, and the caller it decides against -- a session that has
 * gone away -- is not there to notice a return value, so a request it neither completes nor retries
 * is never answered at all.
 *
 * bucket_impl needs an io_context but no connection to construct, and resolve_response() performs
 * no I/O, so these tests never call io_context::run().
 */

#include "framework/test_registry.hxx"

#include "core/bucket.hxx"
#include "core/bucket_unit_test_api.hxx"
#include "core/mcbp/queue_request.hxx"
#include "core/mcbp/queue_response.hxx"
#include "core/origin.hxx"
#include "core/protocol/hello_feature.hxx"
#include "core/tls_context_provider.hxx"

#include <couchbase/best_effort_retry_strategy.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/retry_reason.hxx>
#include <couchbase/retry_strategy.hxx>

#include <asio/io_context.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <string>
#include <system_error>
#include <vector>

namespace couchbase::test
{
namespace
{
using couchbase::core::mcbp::queue_request;

// Minimal, network-free bucket: the response path only stores the observability wrappers, so
// nullptr is sufficient. Mirrors the fixture in unit/core/bucket_deferred_queue.cxx.
auto
make_detached_bucket(asio::io_context& io, couchbase::core::tls_context_provider& tls)
  -> std::shared_ptr<couchbase::core::bucket>
{
  return std::make_shared<couchbase::core::bucket>(
    "test-client-id",
    io,
    tls,
    nullptr, // tracer_wrapper
    nullptr, // meter_wrapper
    nullptr, // orphan_reporter
    nullptr, // app_telemetry_meter
    "test-bucket",
    couchbase::core::origin{},
    std::vector<couchbase::core::protocol::hello_feature>{},
    nullptr); // bootstrap_state_listener
}

class retry_everything : public couchbase::retry_strategy
{
public:
  auto retry_after(const couchbase::retry_request& /* request */,
                   couchbase::retry_reason /* reason */) -> couchbase::retry_action override
  {
    return couchbase::retry_action{ std::chrono::milliseconds{ 10 } };
  }

  [[nodiscard]] auto to_string() const -> std::string override
  {
    return "retry_everything";
  }
};

void
a_cancelled_request_whose_retry_is_refused_is_completed([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_detached_bucket(io, tls);

  std::atomic_bool invoked{ false };
  std::error_code observed{};
  auto request = std::make_shared<queue_request>(
    couchbase::core::protocol::magic::client_request,
    couchbase::core::protocol::client_opcode::get,
    [&invoked, &observed](auto /* response */, auto /* request */, std::error_code ec) {
      observed = ec;
      invoked.store(true);
    });

  // No retry strategy, so retry_orchestrator::should_retry() refuses any reason that is not
  // always-retry, and node_not_available -- what do_not_retry is mapped to below -- is not one.
  assert_true(request->retry_strategy() == nullptr, "the request carries no retry strategy");

  bucket->unit_test_api().resolve_response(request,
                                           {},
                                           couchbase::errc::common::request_canceled,
                                           couchbase::retry_reason::do_not_retry,
                                           {});

  // Before the fix the refused retry ended the function with nobody having answered the request:
  // the caller of the operation waited on its own deadline, or forever once the io_context was
  // gone.
  assert_true(invoked.load(), "the refused retry answers the caller");
  assert_eq(observed, couchbase::errc::common::request_canceled, "the cancellation is the answer");
}

void
a_cancelled_request_that_is_retried_is_not_completed([[maybe_unused]] context& ctx)
{
  // The other half of the contract: completing a request whose retry was accepted would answer the
  // caller twice, once here and once when the retry finishes.
  asio::io_context io;
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_detached_bucket(io, tls);

  std::atomic_bool invoked{ false };
  auto request = std::make_shared<queue_request>(
    couchbase::core::protocol::magic::client_request,
    couchbase::core::protocol::client_opcode::get,
    [&invoked](auto /* response */, auto /* request */, auto /* error */) {
      invoked.store(true);
    });
  request->retry_strategy_ = std::make_shared<retry_everything>();

  bucket->unit_test_api().resolve_response(request,
                                           {},
                                           couchbase::errc::common::request_canceled,
                                           couchbase::retry_reason::do_not_retry,
                                           {});

  assert_false(invoked.load(), "an accepted retry leaves the caller unanswered");

  // The retry is waiting on a timer this test never runs; cancelling releases it.
  request->cancel(couchbase::errc::common::request_canceled);
}

void
a_cancelled_non_idempotent_request_is_completed_without_consulting_a_retry(
  [[maybe_unused]] context& ctx)
{
  asio::io_context io;
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_detached_bucket(io, tls);

  std::atomic_bool invoked{ false };
  std::error_code observed{};
  auto request = std::make_shared<queue_request>(
    couchbase::core::protocol::magic::client_request,
    couchbase::core::protocol::client_opcode::upsert,
    [&invoked, &observed](auto /* response */, auto /* request */, std::error_code ec) {
      observed = ec;
      invoked.store(true);
    });
  // Says yes to everything, so a consulted strategy would park the request instead of answering it.
  request->retry_strategy_ = std::make_shared<retry_everything>();

  bucket->unit_test_api().resolve_response(request,
                                           {},
                                           couchbase::errc::common::request_canceled,
                                           couchbase::retry_reason::do_not_retry,
                                           {});

  assert_true(invoked.load(), "the caller is answered rather than parked on a retry");
  assert_eq(observed, couchbase::errc::common::request_canceled, "the cancellation is the answer");
}

auto
make_response(couchbase::core::key_value_status_code status)
  -> std::shared_ptr<couchbase::core::mcbp::queue_response>
{
  couchbase::core::mcbp::packet packet{};
  packet.status_code_ = status;
  return std::make_shared<couchbase::core::mcbp::queue_response>(std::move(packet));
}

void
get_collection_id_answered_unknown_collection_is_completed([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_detached_bucket(io, tls);

  std::atomic_bool invoked{ false };
  std::error_code observed{};
  auto request = std::make_shared<queue_request>(
    couchbase::core::protocol::magic::client_request,
    couchbase::core::protocol::client_opcode::get_collection_id,
    [&invoked, &observed](auto /* response */, auto /* request */, std::error_code ec) {
      observed = ec;
      invoked.store(true);
    });
  // Even with a strategy that accepts every retry, the GetCollectionID exclusion keeps the request
  // from being parked.
  request->retry_strategy_ = std::make_shared<retry_everything>();

  bucket->unit_test_api().resolve_response(
    request,
    make_response(couchbase::core::key_value_status_code::unknown_collection),
    couchbase::errc::common::collection_not_found,
    couchbase::retry_reason::do_not_retry,
    {});

  // Regression: a retried GetCollectionID for a missing collection ends only at its deadline, and
  // the collection id cache sends it with none.
  assert_true(invoked.load(), "GetCollectionID is answered rather than retried");
  assert_eq(observed,
            couchbase::errc::common::collection_not_found,
            "the missing collection is the answer");
}

void
data_request_answered_unknown_collection_is_retried([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_detached_bucket(io, tls);

  std::atomic_bool invoked{ false };
  auto request = std::make_shared<queue_request>(
    couchbase::core::protocol::magic::client_request,
    couchbase::core::protocol::client_opcode::range_scan_create,
    [&invoked](auto /* response */, auto /* request */, auto /* error */) {
      invoked.store(true);
    });
  request->retry_strategy_ = couchbase::make_best_effort_retry_strategy();

  bucket->unit_test_api().resolve_response(
    request,
    make_response(couchbase::core::key_value_status_code::unknown_collection),
    couchbase::errc::common::collection_not_found,
    couchbase::retry_reason::do_not_retry,
    {});

  assert_false(invoked.load(), "any other command takes the collection-outdated retry");
  assert_true(
    request->retry_reasons().count(couchbase::retry_reason::key_value_collection_outdated) > 0,
    "the retry is recorded as collection outdated");

  request->cancel(couchbase::errc::common::request_canceled);
}

class counting_declining_strategy : public couchbase::retry_strategy
{
public:
  auto retry_after(const couchbase::retry_request& /* request */,
                   couchbase::retry_reason /* reason */) -> couchbase::retry_action override
  {
    calls_.fetch_add(1, std::memory_order_relaxed);
    return couchbase::retry_action::do_not_retry();
  }

  [[nodiscard]] auto to_string() const -> std::string override
  {
    return "counting_declining_strategy";
  }

  [[nodiscard]] auto calls() const -> std::size_t
  {
    return calls_.load(std::memory_order_relaxed);
  }

private:
  std::atomic<std::size_t> calls_{ 0 };
};

void
declined_unknown_collection_hook_completes_without_reconsulting_strategy(
  [[maybe_unused]] context& ctx)
{
  asio::io_context io;
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_detached_bucket(io, tls);

  std::atomic_bool invoked{ false };
  std::error_code observed{};
  auto strategy = std::make_shared<counting_declining_strategy>();
  auto request = std::make_shared<queue_request>(
    couchbase::core::protocol::magic::client_request,
    couchbase::core::protocol::client_opcode::range_scan_create,
    [&invoked, &observed](auto /* response */, auto /* request */, std::error_code ec) {
      observed = ec;
      invoked.store(true);
    });
  request->retry_strategy_ = strategy;
  std::size_t hook_calls{ 0 };
  request->on_unknown_collection_ = [&hook_calls]() {
    ++hook_calls;
    return couchbase::core::mcbp::unknown_collection_outcome::declined;
  };

  bucket->unit_test_api().resolve_response(
    request,
    make_response(couchbase::core::key_value_status_code::unknown_collection),
    couchbase::errc::common::collection_not_found,
    couchbase::retry_reason::do_not_retry,
    {});

  assert_eq(hook_calls, std::size_t{ 1 }, "unknown_collection hook invoked once");
  assert_eq(strategy->calls(),
            std::size_t{ 0 },
            "fallback retry_orchestrator does not re-consult strategy after hook declines");
  assert_true(invoked.load(), "declined hook completes the request");
  assert_eq(observed,
            couchbase::errc::common::collection_not_found,
            "declined hook surfaces collection_not_found");
}

void
range_scan_continue_and_cancel_unknown_collection_are_fatal([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_detached_bucket(io, tls);

  for (const auto opcode : { couchbase::core::protocol::client_opcode::range_scan_continue,
                             couchbase::core::protocol::client_opcode::range_scan_cancel }) {
    std::atomic_bool invoked{ false };
    std::error_code observed{};
    auto request = std::make_shared<queue_request>(
      couchbase::core::protocol::magic::client_request,
      opcode,
      [&invoked, &observed](auto /* response */, auto /* request */, std::error_code ec) {
        observed = ec;
        invoked.store(true);
      });
    request->retry_strategy_ = std::make_shared<retry_everything>();

    bucket->unit_test_api().resolve_response(
      request,
      make_response(couchbase::core::key_value_status_code::unknown_collection),
      couchbase::errc::common::collection_not_found,
      couchbase::retry_reason::do_not_retry,
      {});

    assert_true(invoked.load(), "range_scan_continue/cancel complete on unknown_collection");
    assert_eq(observed,
              couchbase::errc::common::collection_not_found,
              "unknown_collection surfaces collection_not_found");
    assert_eq(request->retry_attempts(), std::size_t{ 0 }, "no retry recorded");
  }
}

void
unknown_collection_hook_retried_and_not_applicable_outcomes([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  couchbase::core::tls_context_provider tls{};
  auto bucket = make_detached_bucket(io, tls);

  // retried: resolve_response returns without completing or calling backoff_and_retry.
  {
    std::atomic_bool invoked{ false };
    auto strategy = std::make_shared<counting_declining_strategy>();
    auto request = std::make_shared<queue_request>(
      couchbase::core::protocol::magic::client_request,
      couchbase::core::protocol::client_opcode::range_scan_create,
      [&invoked](auto /* response */, auto /* request */, auto /* ec */) {
        invoked.store(true);
      });
    request->retry_strategy_ = strategy;
    request->on_unknown_collection_ = []() {
      return couchbase::core::mcbp::unknown_collection_outcome::retried;
    };

    bucket->unit_test_api().resolve_response(
      request,
      make_response(couchbase::core::key_value_status_code::unknown_collection),
      couchbase::errc::common::collection_not_found,
      couchbase::retry_reason::do_not_retry,
      {});

    assert_false(invoked.load(), "retried hook leaves completion to the scheduled retry");
    assert_eq(strategy->calls(), std::size_t{ 0 }, "fallback strategy is not consulted");
  }

  // not_applicable: falls back to key_value_collection_outdated retry via backoff_and_retry.
  {
    std::atomic_bool invoked{ false };
    auto request = std::make_shared<queue_request>(
      couchbase::core::protocol::magic::client_request,
      couchbase::core::protocol::client_opcode::range_scan_create,
      [&invoked](auto /* response */, auto /* request */, auto /* ec */) {
        invoked.store(true);
      });
    request->retry_strategy_ = std::make_shared<retry_everything>();
    request->on_unknown_collection_ = []() {
      return couchbase::core::mcbp::unknown_collection_outcome::not_applicable;
    };

    bucket->unit_test_api().resolve_response(
      request,
      make_response(couchbase::core::key_value_status_code::unknown_collection),
      couchbase::errc::common::collection_not_found,
      couchbase::retry_reason::do_not_retry,
      {});

    assert_false(invoked.load(), "not_applicable falls back to backoff_and_retry");
    assert_true(
      request->retry_reasons().count(couchbase::retry_reason::key_value_collection_outdated) > 0,
      "fallback retry records key_value_collection_outdated");
    request->cancel(couchbase::errc::common::request_canceled);
  }
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_cancelled_request_whose_retry_is_refused_is_completed), {}, timeout::fast },
      { CASE(a_cancelled_request_that_is_retried_is_not_completed), {}, timeout::fast },
      { CASE(a_cancelled_non_idempotent_request_is_completed_without_consulting_a_retry),
        {},
        timeout::fast },
      { CASE(get_collection_id_answered_unknown_collection_is_completed), {}, timeout::fast },
      { CASE(data_request_answered_unknown_collection_is_retried), {}, timeout::fast },
      { CASE(declined_unknown_collection_hook_completes_without_reconsulting_strategy),
        {},
        timeout::fast },
      { CASE(range_scan_continue_and_cancel_unknown_collection_are_fatal), {}, timeout::fast },
      { CASE(unknown_collection_hook_retried_and_not_applicable_outcomes), {}, timeout::fast },
    },
  };
}

} // namespace couchbase::test
