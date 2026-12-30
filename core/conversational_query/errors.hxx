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

#pragma once

#include "core/conversational_query/types.hxx"
#include "core/operations/document_query.hxx"

#include <couchbase/retry_reason.hxx>

#include <cstdint>
#include <optional>
#include <system_error>

namespace couchbase::core::conversational_query
{
/**
 * Maps the first top-level error of a conversational query response.
 *
 * - `nl_too_many_waiters`, `nl_timeout`, `nl_chat_cache_full`, and `nl_chat_resume_failed` with a
 *   nested `nl_chat_cache_full`: `rate_limited`.
 * - `nl_model_without_vendor`, `nl_vendor_not_supported`, `nl_invalid_chat_timeout` and
 *   `nl_vendor_model_required`, for every operation: `invalid_argument`. These rows were agreed on
 *   the RFC 86 review and are not in its error table.
 * - `nl_req_feat_disabled`: `feature_not_available`.
 * - `nl_no_such_chat` for ask, pause and end: `query::conversational_chat_currently_unavailable`.
 * - `nl_chat_wrong_user`: `authentication_failure`.
 * - Query's request timeout (1080) for every chat operation: `ambiguous_timeout`, because chat
 *   operations are not idempotent. A one-shot request keeps `unambiguous_timeout`.
 *
 * Everything else, including `nl_no_such_chat` for other operations, is decided by
 * `operations::map_query_error`. `op` is empty for a one-shot request.
 */
[[nodiscard]] auto
map_conversational_error(const operations::query_response::query_meta_data& meta,
                         std::optional<chat_operation> op,
                         std::uint32_t http_status) -> std::error_code;

/**
 * Classifies whether a conversational query preamble error is eligible for retry.
 *
 * Excludes conversational rate-limit, capability, argument, authentication, and chat-state errors
 * even when the server sets "retry": true, then delegates remaining Query errors to
 * `operations::classify_query_retry`.
 */
[[nodiscard]] auto
classify_conversational_retry(const operations::query_response::query_meta_data& meta,
                              std::uint32_t http_status,
                              bool empty_body = false) -> retry_reason;
} // namespace couchbase::core::conversational_query
