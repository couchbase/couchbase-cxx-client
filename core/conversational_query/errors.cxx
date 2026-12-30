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

#include "errors.hxx"

#include "core/conversational_query/server_errors.hxx"

#include "core/operations/query_response_parsing.hxx"

#include <couchbase/error_codes.hxx>

namespace couchbase::core::conversational_query
{
auto
map_conversational_error(const operations::query_response::query_meta_data& meta,
                         std::optional<chat_operation> op,
                         std::uint32_t http_status) -> std::error_code
{
  if (meta.errors.has_value() && !meta.errors->empty()) {
    const auto& first = meta.errors->front();
    switch (first.code) {
      case server_error::nl_too_many_waiters:
      case server_error::nl_timeout:
      case server_error::nl_chat_cache_full:
        return errc::common::rate_limited;
      case server_error::nl_chat_resume_failed:
        if (first.reason == server_error::nl_chat_cache_full) {
          return errc::common::rate_limited;
        }
        break;
      case server_error::nl_model_without_vendor:
      case server_error::nl_vendor_not_supported:
      case server_error::nl_invalid_chat_timeout:
      case server_error::nl_vendor_model_required:
        return errc::common::invalid_argument;
      case server_error::nl_req_feat_disabled:
        return errc::common::feature_not_available;
      case server_error::nl_no_such_chat:
        if (op == chat_operation::ask || op == chat_operation::pause || op == chat_operation::end) {
          return errc::query::conversational_chat_currently_unavailable;
        }
        break;
      case server_error::nl_chat_wrong_user:
        return errc::common::authentication_failure;
      case 1080: /* IKey: "timeout" */
        // Chat operations are not idempotent: Query may have applied the request before timing out.
        if (op.has_value()) {
          return errc::common::ambiguous_timeout;
        }
        break;
      default:
        break;
    }
  }
  return operations::map_query_error(meta, http_status);
}

auto
classify_conversational_retry(const operations::query_response::query_meta_data& meta,
                              std::uint32_t http_status,
                              bool empty_body) -> retry_reason
{
  if (empty_body) {
    return http_status == 503 ? retry_reason::service_not_available : retry_reason::do_not_retry;
  }
  if (meta.status == "success" && http_status != 400) {
    return retry_reason::do_not_retry;
  }
  if (!meta.errors || meta.errors->empty()) {
    return retry_reason::do_not_retry;
  }
  for (const auto& err : *meta.errors) {
    switch (err.code) {
      case server_error::nl_too_many_waiters:
      case server_error::nl_timeout:
      case server_error::nl_chat_cache_full:
      case server_error::nl_chat_resume_failed:
      case server_error::nl_model_without_vendor:
      case server_error::nl_vendor_not_supported:
      case server_error::nl_invalid_chat_timeout:
      case server_error::nl_vendor_model_required:
      case server_error::nl_req_feat_disabled:
      case server_error::nl_no_such_chat:
      case server_error::nl_chat_wrong_user:
      case server_error::nl_chat_already_active:
        return retry_reason::do_not_retry;
      default:
        break;
    }
  }
  return operations::classify_query_retry(meta, http_status, false, /* prepared */ false);
}
} // namespace couchbase::core::conversational_query
