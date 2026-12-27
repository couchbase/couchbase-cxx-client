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

#include "configuration.hxx"

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace couchbase::core::topology
{
/**
 * Formats @p revision as `epoch.rev` for the log lines. A missing part is 0.
 */
[[nodiscard]] auto
revision_text(const configuration::revision_id& revision) -> std::string;

/**
 * Logs an accepted config, which is the first one when @p previous is null: INFO for the first
 * config and for a meaningful change, DEBUG otherwise.  A forced config can have the revision of
 * @p previous or an older one; with the same revision it is not logged when it changes nothing.
 * @p bucket names the
 * bucket whose config was accepted; without it the line is about the cluster-level config and
 * reports only the categories that are not bucket categories.
 */
void
log_accepted_config(std::optional<std::string_view> bucket,
                    const configuration* previous,
                    const configuration& next) noexcept;

/**
 * Logs at DEBUG a config ignored because its revision is older than @p current.
 */
void
log_older_config(std::optional<std::string_view> bucket,
                 const configuration::revision_id& current,
                 const configuration& next) noexcept;

/**
 * Logs at INFO, in full, a config that is about to be dropped.  The line has the revisions and what
 * changed since @p previous, or only the revision of @p next when @p previous is null.  @p bucket
 * has the same meaning as in log_accepted_config().
 */
void
log_dropped_config(std::optional<std::string_view> bucket,
                   const configuration* previous,
                   const configuration& next) noexcept;

/**
 * Logs at WARN a config that could not be parsed, with at most its first 4096 bytes.
 */
void
log_unparsable_config(std::optional<std::string_view> bucket,
                      std::string_view host,
                      std::uint16_t port,
                      bool pushed,
                      std::string_view error,
                      std::string_view raw) noexcept;
} // namespace couchbase::core::topology
