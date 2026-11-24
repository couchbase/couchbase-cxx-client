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

#include <cstdint>
#include <optional>
#include <string>

namespace couchbase::core::conversational_query
{
enum class chat_outcome {
  success,
  server_error,
  /** The request may have been written, but no complete response arrived. */
  unknown,
};

/**
 * The owner (Query node UUID) a chat is retained on after an operation.
 *
 * `dispatched_node_uuid` is empty when the request was never sent. `first_error_code` is the code
 * of the first top-level server error, 0 when there is none.
 *
 * - begin: the dispatched node on success, otherwise the previous owner.
 * - resume: the dispatched node on success, on `nl_chat_already_active` and on an unknown outcome
 *   after dispatch; none when the dispatched node was the previous owner and the error is
 *   `nl_chat_resume_failed`; otherwise the previous owner.
 * - pause: none on success, otherwise the previous owner.
 * - ask, end: the previous owner.
 */
[[nodiscard]] auto
next_owner(chat_operation op,
           const std::optional<std::string>& previous_owner,
           const std::optional<std::string>& dispatched_node_uuid,
           chat_outcome outcome,
           std::uint64_t first_error_code) -> std::optional<std::string>;
} // namespace couchbase::core::conversational_query
