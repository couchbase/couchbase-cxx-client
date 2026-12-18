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
// Compares what "nodesExt" advertises. The parsed ports are not used: for a node that does not host
// the bucket the parser drops its KV ports, and an alternate address without ports gets those of
// the default network.
auto
same_alternate_addresses(const std::map<std::string, configuration::alternate_address>& a,
                         const std::map<std::string, configuration::alternate_address>& b) -> bool
{
  return std::equal(a.begin(), a.end(), b.begin(), b.end(), [](const auto& l, const auto& r) {
    return l.first == r.first && l.second.raw_hostname == r.second.raw_hostname &&
           l.second.raw_ports == r.second.raw_ports;
  });
}

// A config without "nodesExt" has no raw ports, only the ones parsed from its server list.
auto
same_ports(const configuration::node& a, const configuration::node& b) -> bool
{
  if (a.raw_ports.empty() && b.raw_ports.empty()) {
    return a.services_plain == b.services_plain && a.services_tls == b.services_tls;
  }
  return a.raw_ports == b.raw_ports;
}

auto
every_node_has_uuid(const std::vector<configuration::node>& nodes) -> bool
{
  return std::all_of(nodes.begin(), nodes.end(), [](const auto& node) {
    return !node.node_uuid.empty();
  });
}

// node::operator== is not used: it ignores the server group and, for the default network, the ports
// of services other than KV. It compares the hostname after "$HOST" or a missing hostname is
// replaced by the sender's address, which differs per sender.
//
// The order is ignored: a bucket config lists the nodes of the bucket first, the cluster config
// does not. The UUID differs when a node was replaced at the same address. It is compared only when
// both configs have it, since in a cluster of mixed versions that depends on the sender.
auto
same_nodes(const std::vector<configuration::node>& a, const std::vector<configuration::node>& b)
  -> bool
{
  const bool compare_uuids = every_node_has_uuid(a) && every_node_has_uuid(b);
  return std::is_permutation(
    a.begin(), a.end(), b.begin(), b.end(), [compare_uuids](const auto& l, const auto& r) {
      return l.raw_hostname == r.raw_hostname && same_ports(l, r) &&
             l.server_group == r.server_group && same_alternate_addresses(l.alt, r.alt) &&
             (!compare_uuids || l.node_uuid == r.node_uuid);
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
