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

#include "routing.hxx"

#include "core/conversational_query/server_errors.hxx"

namespace couchbase::core::conversational_query
{
auto
next_owner(chat_operation op,
           const std::optional<std::string>& previous_owner,
           const std::optional<std::string>& dispatched_node_uuid,
           chat_outcome outcome,
           std::uint64_t first_error_code) -> std::optional<std::string>
{
  switch (op) {
    case chat_operation::begin:
      return outcome == chat_outcome::success ? dispatched_node_uuid : previous_owner;
    case chat_operation::resume:
      switch (outcome) {
        case chat_outcome::success:
          return dispatched_node_uuid;
        case chat_outcome::server_error:
          if (first_error_code == server_error::nl_chat_already_active) {
            return dispatched_node_uuid;
          }
          if (first_error_code == server_error::nl_chat_resume_failed &&
              dispatched_node_uuid.has_value() && dispatched_node_uuid == previous_owner) {
            return std::nullopt;
          }
          return previous_owner;
        case chat_outcome::unknown:
          return dispatched_node_uuid.has_value() ? dispatched_node_uuid : previous_owner;
      }
      return previous_owner;
    case chat_operation::pause:
      return outcome == chat_outcome::success ? std::nullopt : previous_owner;
    case chat_operation::ask:
    case chat_operation::end:
      break;
  }
  return previous_owner;
}
} // namespace couchbase::core::conversational_query
