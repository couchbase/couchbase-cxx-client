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

#include "configuration_diff.hxx"

#include <algorithm>

namespace couchbase::core::topology
{
namespace
{
auto
same_alternate_addresses(const std::map<std::string, configuration::alternate_address>& a,
                         const std::map<std::string, configuration::alternate_address>& b) -> bool
{
  return std::equal(a.begin(), a.end(), b.begin(), b.end(), [](const auto& l, const auto& r) {
    return l.first == r.first && l.second.raw_hostname == r.second.raw_hostname &&
           l.second.services_plain == r.second.services_plain &&
           l.second.services_tls == r.second.services_tls;
  });
}

// node::operator== is not used: it ignores the ports of services other than KV and the server
// group, and compares the hostname after "$HOST" is replaced by the sender's address, which
// differs per sender.
auto
same_nodes(const std::vector<configuration::node>& a, const std::vector<configuration::node>& b)
  -> bool
{
  return std::equal(a.begin(), a.end(), b.begin(), b.end(), [](const auto& l, const auto& r) {
    return l.raw_hostname == r.raw_hostname && l.services_plain == r.services_plain &&
           l.services_tls == r.services_tls && l.server_group == r.server_group &&
           same_alternate_addresses(l.alt, r.alt);
  });
}

auto
num_partitions(const configuration& config) -> std::optional<std::size_t>
{
  if (!config.vbmap) {
    return std::nullopt;
  }
  return config.vbmap->size();
}
} // namespace

auto
diff(const configuration& previous, const configuration& next) -> std::vector<config_change>
{
  std::vector<config_change> changes;
  const auto check = [&changes](config_change category, bool changed) {
    if (changed) {
      changes.push_back(category);
    }
  };
  const bool is_bucket = previous.bucket.has_value() || next.bucket.has_value();

  check(config_change::nodes, !same_nodes(previous.nodes, next.nodes));
  check(config_change::cluster_capabilities,
        previous.capabilities.cluster != next.capabilities.cluster);
  check(config_change::cluster_identity,
        previous.cluster_uuid != next.cluster_uuid || previous.cluster_name != next.cluster_name);
  check(config_change::bucket_capabilities,
        is_bucket && previous.capabilities.bucket != next.capabilities.bucket);
  check(config_change::locator, is_bucket && previous.node_locator != next.node_locator);
  check(config_change::bucket_type, is_bucket && previous.bucket_type != next.bucket_type);
  check(config_change::bucket_uuid, is_bucket && previous.uuid != next.uuid);
  check(config_change::fast_forward_map,
        is_bucket && previous.vbmap_forward.has_value() != next.vbmap_forward.has_value());
  check(config_change::num_replicas, is_bucket && previous.num_replicas != next.num_replicas);
  check(config_change::num_partitions,
        is_bucket && num_partitions(previous) != num_partitions(next));
  check(config_change::partition_map, is_bucket && previous.vbmap != next.vbmap);
  check(config_change::collections_manifest,
        is_bucket && previous.collections_manifest_uid != next.collections_manifest_uid);
  return changes;
}

auto
is_meaningful(const std::vector<config_change>& changes) -> bool
{
  return std::any_of(changes.begin(), changes.end(), [](config_change change) {
    return change != config_change::partition_map && change != config_change::collections_manifest;
  });
}
} // namespace couchbase::core::topology
