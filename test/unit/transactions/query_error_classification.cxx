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

#include "framework/test_registry.hxx"

#include "core/transactions/attempt_context_impl.hxx"

#include <couchbase/error_codes.hxx>

#include <exception>

namespace couchbase::test
{
namespace
{
using namespace couchbase::core::transactions;

auto
extract_tof(const std::exception_ptr& err) -> transaction_operation_failed
{
  assert_true(err != nullptr, "exception_ptr is populated");
  try {
    std::rethrow_exception(err);
  } catch (const transaction_operation_failed& e) {
    return e;
  } catch (...) {
    assert_true(false, "expected transaction_operation_failed");
    throw;
  }
}

void
request_canceled_on_non_commit_query_is_ambiguous_with_rollback([[maybe_unused]] context& ctx)
{
  const auto err = classify_query_transport_error(couchbase::errc::common::request_canceled);
  assert_eq(err.ec(), FAIL_AMBIGUOUS, "request_canceled classifies as FAIL_AMBIGUOUS");
  assert_eq(err.cause(),
            REQUEST_CANCELED_EXCEPTION,
            "request_canceled carries REQUEST_CANCELED_EXCEPTION cause");
  assert_true(err.should_rollback(), "non-commit query failure keeps rollback enabled");
  assert_eq(err.to_raise(), FAILED, "non-commit query does not raise COMMIT_AMBIGUOUS");
}

void
request_canceled_on_commit_query_upgrades_to_commit_ambiguous([[maybe_unused]] context& ctx)
{
  const auto raw = std::make_exception_ptr(
    classify_query_transport_error(couchbase::errc::common::request_canceled));
  const auto classified = extract_tof(classify_commit_query_exception(raw));
  assert_eq(classified.ec(), FAIL_AMBIGUOUS, "commit error keeps FAIL_AMBIGUOUS class");
  assert_eq(classified.cause(),
            REQUEST_CANCELED_EXCEPTION,
            "commit error preserves REQUEST_CANCELED_EXCEPTION cause");
  assert_false(classified.should_rollback(), "ambiguous commit disables rollback");
  assert_eq(classified.to_raise(), AMBIGUOUS, "ambiguous commit raises COMMIT_AMBIGUOUS");

  const auto closed_hard = std::make_exception_ptr(
    transaction_operation_failed(FAIL_HARD, "request_canceled").no_rollback());
  const auto closed_classified = extract_tof(
    classify_commit_query_exception(closed_hard, couchbase::errc::common::request_canceled));
  assert_eq(closed_classified.ec(), FAIL_HARD, "closed-cluster commit preserves FAIL_HARD");
  assert_false(closed_classified.should_rollback(), "closed-cluster commit disables rollback");
  assert_eq(
    closed_classified.to_raise(), AMBIGUOUS, "closed-cluster commit stays COMMIT_AMBIGUOUS");
}

void
unambiguous_transport_errors_stay_fail_other_on_commit([[maybe_unused]] context& ctx)
{
  const auto svc = classify_query_transport_error(couchbase::errc::common::service_not_available);
  assert_eq(svc.ec(), FAIL_OTHER, "service_not_available classifies as FAIL_OTHER");
  assert_eq(svc.cause(),
            SERVICE_NOT_AVAILABLE_EXCEPTION,
            "service_not_available preserves SERVICE_NOT_AVAILABLE_EXCEPTION cause");

  const auto commit_svc =
    extract_tof(classify_commit_query_exception(std::make_exception_ptr(svc)));
  assert_eq(commit_svc.ec(), FAIL_OTHER, "service_not_available stays FAIL_OTHER on commit");
  assert_eq(commit_svc.to_raise(), FAILED, "service_not_available does not become AMBIGUOUS");

  const auto generic =
    classify_query_transport_error(couchbase::errc::common::internal_server_failure);
  assert_eq(generic.ec(), FAIL_OTHER, "internal_server_failure classifies as FAIL_OTHER");
  assert_eq(generic.cause(), COUCHBASE_EXCEPTION, "generic error carries COUCHBASE_EXCEPTION");
}

void
query_attempt_expired_on_commit_stays_ambiguous_no_rollback([[maybe_unused]] context& ctx)
{
  const core::transaction_op_error_context err_ctx{ couchbase::errc::common::ambiguous_timeout };
  const auto raw = std::make_exception_ptr(query_attempt_expired(err_ctx));
  const auto classified = extract_tof(classify_commit_query_exception(raw));
  assert_eq(classified.ec(), FAIL_EXPIRY, "expired commit classifies as FAIL_EXPIRY");
  assert_false(classified.should_rollback(), "expired commit disables rollback");
  assert_eq(classified.to_raise(), AMBIGUOUS, "expired commit raises COMMIT_AMBIGUOUS");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    "unit/transactions/query_error_classification",
    {
      { CASE(request_canceled_on_non_commit_query_is_ambiguous_with_rollback),
        {},
        timeout::instant },
      { CASE(request_canceled_on_commit_query_upgrades_to_commit_ambiguous), {}, timeout::instant },
      { CASE(unambiguous_transport_errors_stay_fail_other_on_commit), {}, timeout::instant },
      { CASE(query_attempt_expired_on_commit_stays_ambiguous_no_rollback), {}, timeout::instant },
    },
  };
}
} // namespace couchbase::test
