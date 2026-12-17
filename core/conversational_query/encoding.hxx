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

#include <chrono>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

namespace couchbase::core::conversational_query
{
/**
 * Checks the model options against the credential path they select: the Capella path rejects
 * `endpoint`, `output_token_limit`, `moderation` and `raw`; the direct path rejects `cred_id` and
 * `api_key` in `raw`. A `raw` value that is not JSON is rejected on both.
 *
 * @return `errc::common::invalid_argument` or an empty code.
 */
[[nodiscard]] auto
validate(const model_inputs& inputs) -> std::error_code;

/**
 * Checks that the keyspace list is non-empty and that every bucket, scope, and collection name is
 * non-empty and free of backticks.
 *
 * @return `errc::common::invalid_argument` or an empty code.
 */
[[nodiscard]] auto
validate(const std::vector<keyspace>& keyspaces) -> std::error_code;

/**
 * Each overload returns the complete `/query/service` request body, or `invalid_argument` when
 * the model inputs or required keyspaces fail validate().
 *
 * `timeout` is the whole-operation deadline. Above a threshold, the body carries a shorter one, so
 * the server reports its own timeout before the client gives up.
 */
[[nodiscard]] auto
encode(const one_shot_request& request,
       const std::string& client_context_id,
       std::chrono::milliseconds timeout) -> std::pair<std::error_code, std::string>;

[[nodiscard]] auto
encode(const begin_chat_request& request,
       const std::string& client_context_id,
       std::chrono::milliseconds timeout) -> std::pair<std::error_code, std::string>;

[[nodiscard]] auto
encode(const ask_request& request,
       const std::string& client_context_id,
       std::chrono::milliseconds timeout) -> std::pair<std::error_code, std::string>;

[[nodiscard]] auto
encode(const pause_request& request,
       const std::string& client_context_id,
       std::chrono::milliseconds timeout) -> std::pair<std::error_code, std::string>;

[[nodiscard]] auto
encode(const resume_request& request,
       const std::string& client_context_id,
       std::chrono::milliseconds timeout) -> std::pair<std::error_code, std::string>;

[[nodiscard]] auto
encode(const end_request& request,
       const std::string& client_context_id,
       std::chrono::milliseconds timeout) -> std::pair<std::error_code, std::string>;
} // namespace couchbase::core::conversational_query
