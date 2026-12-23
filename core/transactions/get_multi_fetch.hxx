/*
 *     Copyright 2021-Present Couchbase, Inc.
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

#pragma once

#include "core/document_id.hxx"
#include "error_class.hxx"
#include "exceptions.hxx"
#include "get_multi_transaction_id.hxx"
#include "internal/doc_record.hxx"
#include "internal/exceptions_internal.hxx"

#include <couchbase/error_codes.hxx>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <system_error>
#include <vector>

// Pure decision helpers for the get_multi orchestrator, factored out of get_multi_orchestrator.cxx
// so the branching that the ExtGetMulti spec specifies can be unit-tested without a cluster. Each
// function operates on plain data and is free of I/O or orchestrator state.
namespace couchbase::core::transactions
{
enum class get_multi_fetch_outcome : std::uint8_t {
  document_absent,
  retry_after_backoff,
  bound_exceeded,
  fail_expired,
  fail_without_rollback,
  fail_with_rollback,
};

enum class get_multi_atr_error_outcome : std::uint8_t {
  retry_round,
  bound_exceeded,
  fail_retryable,
  fail_without_rollback,
};

enum class get_multi_staged_resolution : std::uint8_t {
  keep_body,
  use_staged_content,
  treat_as_absent,
};

/**
 * Maps an ATR lookup error during read-skew resolution to the action required by the ExtGetMulti
 * spec ("Read skew resolution"). A timeout retries the round under
 * prioritise_read_skew_detection and stops with a best-effort snapshot under the other modes; a
 * canceled request (e.g. connection closing) retries the round; any other error fails retryably so
 * the enclosing transaction can retry.
 */
[[nodiscard]] inline auto
classify_get_multi_atr_error(std::error_code ec,
                             bool prioritise_read_skew_detection,
                             bool cluster_closed = false) -> get_multi_atr_error_outcome
{
  if (is_cluster_closed_error(ec, cluster_closed)) {
    return get_multi_atr_error_outcome::fail_without_rollback;
  }
  if (ec == couchbase::errc::common::unambiguous_timeout ||
      ec == couchbase::errc::common::ambiguous_timeout) {
    return prioritise_read_skew_detection ? get_multi_atr_error_outcome::retry_round
                                          : get_multi_atr_error_outcome::bound_exceeded;
  }
  if (ec == couchbase::errc::common::request_canceled) {
    return get_multi_atr_error_outcome::retry_round;
  }
  return get_multi_atr_error_outcome::fail_retryable;
}

[[nodiscard]] inline auto
resolve_get_multi_committed_doc(bool is_being_removed) -> get_multi_staged_resolution
{
  return is_being_removed ? get_multi_staged_resolution::treat_as_absent
                          : get_multi_staged_resolution::use_staged_content;
}

[[nodiscard]] inline auto
resolve_get_multi_uncommitted_doc(bool is_being_inserted) -> get_multi_staged_resolution
{
  return is_being_inserted ? get_multi_staged_resolution::treat_as_absent
                           : get_multi_staged_resolution::keep_body;
}

/**
 * Maps a failed individual get_multi fetch to the action required by the ExtGetMulti spec's
 * "Fetching an individual document / Error handling" section, adapted to this SDK's error model.
 *
 * A timeout and a temporary failure have the same error class, FAIL_TRANSIENT or FAIL_AMBIGUOUS.
 * Those classes retry with exponential backoff (spec FAIL_TRANSIENT) unless bound_exceeded is set,
 * which ends the fetch (spec BoundExceeded). The caller sets it once the read-skew bound has
 * elapsed, and for a timeout outside prioritise_read_skew_detection.
 * A FAIL_EXPIRY is surfaced as fail_expired so the caller can mark the operation expired (raising
 * TRANSACTION_EXPIRED) rather than a generic failure.
 */
[[nodiscard]] inline auto
classify_get_multi_fetch_error(std::optional<error_class> ec,
                               std::optional<external_exception> cause,
                               bool bound_exceeded) -> get_multi_fetch_outcome
{
  if (!ec.has_value()) {
    return get_multi_fetch_outcome::document_absent;
  }
  if (cause == DOCUMENT_UNRETRIEVABLE_EXCEPTION || cause == DOCUMENT_NOT_FOUND_EXCEPTION ||
      ec == FAIL_DOC_NOT_FOUND) {
    return get_multi_fetch_outcome::document_absent;
  }
  if (ec == FAIL_TRANSIENT || ec == FAIL_AMBIGUOUS) {
    return bound_exceeded ? get_multi_fetch_outcome::bound_exceeded
                          : get_multi_fetch_outcome::retry_after_backoff;
  }
  if (ec == FAIL_EXPIRY) {
    return get_multi_fetch_outcome::fail_expired;
  }
  if (ec == FAIL_HARD) {
    return get_multi_fetch_outcome::fail_without_rollback;
  }
  return get_multi_fetch_outcome::fail_with_rollback;
}

/**
 * Per-document read timeout: the smaller of the time left before the operation's read-skew bound
 * and the SDK's key-value read timeout (spec "Fetching an individual document": use an operation
 * timeout of min(remaining deadline, 2.5s)). Floored at 1ms so an already-elapsed bound still
 * issues a bounded read that fails fast rather than passing a zero or negative timeout.
 */
[[nodiscard]] inline auto
get_multi_fetch_timeout(std::chrono::steady_clock::duration remaining,
                        std::chrono::milliseconds key_value_timeout) -> std::chrono::milliseconds
{
  const auto remaining_ms = std::chrono::duration_cast<std::chrono::milliseconds>(remaining);
  if (remaining_ms < std::chrono::milliseconds{ 1 }) {
    return std::chrono::milliseconds{ 1 };
  }
  return std::min(remaining_ms, key_value_timeout);
}

/**
 * True when a fetched document is a read-skew victim (spec "Read skew resolution", T1 COMMITTED): a
 * document we fetched that is NOT part of T1 -- it carries no transactional metadata, or belongs to
 * a different attempt -- yet which T1's ATR entry records as mutated (inserted/replaced/removed).
 * Such a document was read before T1 committed and must be re-fetched for a consistent snapshot.
 */
[[nodiscard]] inline auto
contains_mutation(const std::optional<std::vector<doc_record>>& mutated_ids,
                  const core::document_id& id) -> bool
{
  if (!mutated_ids) {
    return false;
  }
  return std::any_of(mutated_ids->begin(), mutated_ids->end(), [&id](const auto& mutation) {
    return mutation == id;
  });
}

[[nodiscard]] inline auto
is_read_skew_victim(bool doc_exists,
                    const std::optional<transaction_id>& doc_transaction_id,
                    const std::string& t1_attempt_id,
                    const core::document_id& id,
                    const std::optional<std::vector<doc_record>>& t1_inserted_ids,
                    const std::optional<std::vector<doc_record>>& t1_replaced_ids,
                    const std::optional<std::vector<doc_record>>& t1_removed_ids) -> bool
{
  if (!doc_exists) {
    // A document absent on the first read still suffers read skew when T1 inserted or replaced it.
    return contains_mutation(t1_inserted_ids, id) || contains_mutation(t1_replaced_ids, id);
  }
  const bool fetched_as_part_of_t1 =
    doc_transaction_id.has_value() && doc_transaction_id->attempt == t1_attempt_id;
  if (fetched_as_part_of_t1) {
    return false;
  }
  return contains_mutation(t1_inserted_ids, id) || contains_mutation(t1_replaced_ids, id) ||
         contains_mutation(t1_removed_ids, id);
}
} // namespace couchbase::core::transactions
