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

#include "configuration_log.hxx"

#include "configuration_diff.hxx"
#include "configuration_diff_fmt.hxx"
#include "core/logger/logger.hxx"
#include "core/logger/redaction.hxx"

#include <spdlog/fmt/ranges.h>

#include <algorithm>
#include <cstddef>
#include <vector>

namespace couchbase::core::topology
{
namespace
{
// subject(), sender() and payload() return text whose parts are already tagged. Where an argument
// name would make bin/check-log-annotations ask for a tag, the result is marked not_sensitive().

// RFC 0087 caps the logged text of a config that could not be parsed.
constexpr std::size_t max_unparsable_size{ 4096 };

auto
subject(std::optional<std::string_view> bucket) -> std::string
{
  if (bucket) {
    return fmt::format("config for bucket [{}]", logger::metadata(bucket.value()));
  }
  return "cluster-level config";
}

auto
sender(std::string_view node, bool pushed) -> std::string
{
  return fmt::format(" from {} ({})", logger::system_data(node), pushed ? "push" : "response");
}

auto
sender(std::string_view host, std::uint16_t port, bool pushed) -> std::string
{
  return sender(fmt::format("{}:{}", host, port), pushed);
}

auto
sender(const configuration& config) -> std::string
{
  if (!config.source) {
    return {};
  }
  return sender(config.source->node, config.source->pushed);
}

auto
payload(std::optional<std::string_view> bucket, const configuration& config) -> std::string
{
  // A bucket config reaching the cluster-level comparison has already been logged in full by the
  // bucket; RFC 0087 allows the cluster-level line to refer to it instead.
  if (!bucket && config.bucket) {
    return fmt::format("see the line for bucket [{}]", logger::metadata(config.bucket.value()));
  }
  if (!config.source) {
    return "(no raw config)";
  }
  return fmt::format("{}", logger::system_data(config.source->raw));
}

auto
is_cluster_category(config_change change) -> bool
{
  return change == config_change::nodes || change == config_change::cluster_capabilities ||
         change == config_change::cluster_identity;
}

// Without a bucket the line is about the cluster-level config, which has no bucket categories.
auto
changed_categories(std::optional<std::string_view> bucket,
                   const configuration& previous,
                   const configuration& next) -> std::vector<config_change>
{
  auto changes = diff(previous, next);
  if (!bucket) {
    changes.erase(std::remove_if(changes.begin(),
                                 changes.end(),
                                 [](config_change change) {
                                   return !is_cluster_category(change);
                                 }),
                  changes.end());
  }
  return changes;
}
} // namespace

auto
revision_text(const configuration::revision_id& revision) -> std::string
{
  return fmt::format("{}.{}", revision.epoch.value_or(0), revision.rev.value_or(0));
}

void
log_accepted_config(std::optional<std::string_view> bucket,
                    const configuration* previous,
                    const configuration& next) noexcept
{
  try {
    if (previous == nullptr) {
      CB_LOG_INFO("Saw {} for the first time, at revision {}{}: {}",
                  logger::not_sensitive(subject(bucket)),
                  revision_text(next.revision()),
                  sender(next),
                  logger::not_sensitive(payload(bucket, next)));
      return;
    }
    const auto changes = changed_categories(bucket, *previous, next);
    if (changes.empty() && previous->revision() == next.revision()) {
      return;
    }
    if (is_meaningful(changes)) {
      CB_LOG_INFO("Change to {} (revision {} -> {}) [{}]{}: {}",
                  logger::not_sensitive(subject(bucket)),
                  revision_text(previous->revision()),
                  revision_text(next.revision()),
                  fmt::join(changes, ", "),
                  sender(next),
                  logger::not_sensitive(payload(bucket, next)));
    } else {
      CB_LOG_DEBUG("Change to {} (revision {} -> {}) [{}]{}: {}",
                   logger::not_sensitive(subject(bucket)),
                   revision_text(previous->revision()),
                   revision_text(next.revision()),
                   fmt::join(changes, ", "),
                   sender(next),
                   logger::not_sensitive(payload(bucket, next)));
    }
  } catch (...) { // NOLINT(bugprone-empty-catch)
    // A failure to log never changes how the config is handled.
  }
}

void
log_older_config(std::optional<std::string_view> bucket,
                 const configuration::revision_id& current,
                 const configuration& next) noexcept
{
  try {
    CB_LOG_DEBUG("Ignored {}{}: revision {} is older than current {}",
                 logger::not_sensitive(subject(bucket)),
                 sender(next),
                 revision_text(next.revision()),
                 revision_text(current));
  } catch (...) { // NOLINT(bugprone-empty-catch)
    // A failure to log never changes how the config is handled.
  }
}

void
log_dropped_config(std::optional<std::string_view> bucket,
                   const configuration* previous,
                   const configuration& next) noexcept
{
  try {
    if (previous == nullptr) {
      CB_LOG_INFO("Dropping {} at revision {}{}: {}",
                  logger::not_sensitive(subject(bucket)),
                  revision_text(next.revision()),
                  sender(next),
                  logger::not_sensitive(payload(next.bucket, next)));
      return;
    }
    const auto changes = changed_categories(bucket, *previous, next);
    CB_LOG_INFO("Dropping {} (revision {} -> {}) [{}]{}: {}",
                logger::not_sensitive(subject(bucket)),
                revision_text(previous->revision()),
                revision_text(next.revision()),
                fmt::join(changes, ", "),
                sender(next),
                logger::not_sensitive(payload(next.bucket, next)));
  } catch (...) { // NOLINT(bugprone-empty-catch)
    // A failure to log never changes how the config is handled.
  }
}

void
log_unparsable_config(std::optional<std::string_view> bucket,
                      std::string_view host,
                      std::uint16_t port,
                      bool pushed,
                      std::string_view error,
                      std::string_view raw) noexcept
{
  try {
    CB_LOG_WARNING("Ignored {}{}, as it could not be parsed ({}): {}",
                   logger::not_sensitive(subject(bucket)),
                   logger::not_sensitive(sender(host, port, pushed)),
                   error,
                   logger::system_data(raw.substr(0, max_unparsable_size)));
  } catch (...) { // NOLINT(bugprone-empty-catch)
    // A failure to log never changes how the config is handled.
  }
}
} // namespace couchbase::core::topology
