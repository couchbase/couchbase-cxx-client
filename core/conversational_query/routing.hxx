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
#include "core/topology/configuration.hxx"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <system_error>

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

struct chat_route {
  std::error_code ec{};
  /** The Query node to dispatch to. Empty with no error before the first configuration. */
  std::string node_uuid{};
};

/**
 * The Query node a chat operation is sent to, decided from one configuration snapshot. The first
 * matching rule wins:
 *
 * 1. The configuration lacks `n1ql_conversational_query`: `common::feature_not_available`.
 * 2. Two different node UUIDs share one Query endpoint (host:port for `network` and `tls`):
 *    `common::feature_not_available`.
 * 3. ask, pause, end without a resolvable `owner`:
 *    `query::conversational_chat_currently_unavailable`.
 * 4. ask, pause, end, and resume with a resolvable `owner`: that owner.
 * 5. begin, and resume without a resolvable `owner`: the candidate at
 *    `selection_seed % candidates`, in configuration order, where a candidate has a node UUID and
 *    a Query endpoint. `common::service_not_available` when there is none.
 *
 * An owner is resolvable when a node with that UUID has a Query endpoint. A configuration without
 * nodes has not been received: the result is empty, with no error.
 */
[[nodiscard]] auto
plan_chat_route(const topology::configuration& config,
                const std::string& network,
                bool tls,
                chat_operation op,
                const std::optional<std::string>& owner,
                std::size_t selection_seed) -> chat_route;
} // namespace couchbase::core::conversational_query
