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

#include "core/impl/observe_seqno.hxx"

#include <couchbase/mutation_token.hxx>
#include <couchbase/persist_to.hxx>
#include <couchbase/replicate_to.hxx>

#include <cstddef>
#include <cstdint>
#include <mutex>
#include <utility>

namespace couchbase::core::impl
{
// Replicas the bucket must have for persist_to: every node but the active one.
constexpr auto
number_of_replica_nodes_required(couchbase::persist_to persist_to) -> std::uint32_t
{
  switch (persist_to) {
    case persist_to::one:
      return 1U;
    case persist_to::two:
      return 2U;
    case persist_to::three:
    case persist_to::four:
      return 3U;

    case persist_to::none:
    case persist_to::active:
      break;
  }
  return 0U;
}

constexpr auto
number_of_replica_nodes_required(couchbase::replicate_to replicate_to) -> std::uint32_t
{
  switch (replicate_to) {
    case replicate_to::one:
      return 1U;
    case replicate_to::two:
      return 2U;
    case replicate_to::three:
      return 3U;
    case replicate_to::none:
      break;
  }
  return 0U;
}

// Nodes, the active one included, that must report the mutation persisted. persist_to::active
// names a node rather than a count, so it requires none here.
constexpr auto
number_of_nodes_required(couchbase::persist_to persist_to) -> std::uint32_t
{
  switch (persist_to) {
    case persist_to::one:
      return 1U;
    case persist_to::two:
      return 2U;
    case persist_to::three:
      return 3U;
    case persist_to::four:
      return 4U;

    case persist_to::none:
    case persist_to::active:
      break;
  }
  return 0U;
}

// Counts observe_seqno replies for one mutation and decides whether they meet persist_to and
// replicate_to.
class observe_status
{
public:
  explicit observe_status(mutation_token token)
    : token_(std::move(token))
  {
  }

  [[nodiscard]] auto token() const -> const mutation_token&
  {
    return token_;
  }

  void reset()
  {
    const std::scoped_lock lock(mutex_);
    replicated_ = 0;
    persisted_ = 0;
    persisted_on_active_ = false;
  }

  void examine(const observe_seqno_response& response)
  {
    const std::scoped_lock lock(mutex_);
    const bool replicated = response.current_sequence_number >= token_.sequence_number();
    const bool persisted = response.last_persisted_sequence_number >= token_.sequence_number();

    replicated_ += (replicated && !response.active) ? 1 : 0;
    persisted_ += persisted ? 1 : 0;
    persisted_on_active_ |= (response.active && persisted);
  }

  [[nodiscard]] auto meets_condition(couchbase::persist_to persist_to,
                                     couchbase::replicate_to replicate_to) const -> bool
  {
    const auto persistence_condition = persist_to == persist_to::active
                                         ? persisted_on_active_
                                         : persisted_ >= number_of_nodes_required(persist_to);
    auto replication_condition = replicated_ >= number_of_replica_nodes_required(replicate_to);
    return persistence_condition && replication_condition;
  }

private:
  mutation_token token_;
  std::size_t replicated_{ 0 };
  std::size_t persisted_{ 0 };
  bool persisted_on_active_{ false };
  mutable std::mutex mutex_{};
};
} // namespace couchbase::core::impl
