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

#include "framework/context.hxx"
#include "framework/test_registry.hxx"

#include "core/protocol/cmd_get_cluster_config.hxx"
#include "core/topology/configuration_diff.hxx"
#include "core/topology/configuration_diff_fmt.hxx"

#include <spdlog/fmt/bundled/ranges.h>

#include <string>
#include <vector>

namespace couchbase::test
{
namespace
{
using core::topology::config_change;
using changes_t = std::vector<config_change>;

struct fields {
  std::string this_node{ "true" };
  std::string hostname{ "10.0.0.1" };
  std::string kv{ "11210" };
  std::string kv_ssl{ "11207" };
  std::string services_extra{};
  std::string alt_hostname{ "ext.example.com" };
  std::string server_group{ "Group 1" };
  std::string second_node{};
  std::string cluster_uuid{ "c1" };
  std::string cluster_name{ "cluster" };
  std::string cluster_capabilities{ "\"costBasedOptimizer\"" };
  std::string bucket_capabilities{ "\"couchapi\"" };
  std::string locator{ "vbucket" };
  std::string bucket_type{ "membase" };
  std::string uuid{ "b1" };
  std::string forward{};
  std::string replicas{ "1" };
  std::string vbmap{ "[[0,1],[1,0]]" };
  std::string manifest_uid{ "1" };
  std::string bucket{ R"("name":"travel",)" };
};

auto
make(const fields& f, const std::string& endpoint = "10.0.0.1") -> core::topology::configuration
{
  const auto json = fmt::format(R"({{
    "rev": 10, "revEpoch": 1, {bucket}
    "clusterUUID": "{cluster_uuid}", "clusterName": "{cluster_name}",
    "clusterCapabilities": {{ "n1ql": [{cluster_capabilities}] }},
    "bucketCapabilities": [{bucket_capabilities}],
    "nodeLocator": "{locator}", "bucketType": "{bucket_type}", "uuid": "{uuid}",
    "collectionsManifestUid": "{manifest_uid}",
    "vBucketServerMap": {{ "numReplicas": {replicas}, "vBucketMap": {vbmap} {forward} }},
    "nodesExt": [
      {{ "thisNode": {this_node}, "hostname": "{hostname}", "serverGroup": "{server_group}",
         "services": {{ "kv": {kv}, "kvSSL": {kv_ssl}, "mgmt": 8091 {services_extra} }},
         "alternateAddresses": {{ "external": {{ "hostname": "{alt_hostname}",
           "ports": {{ "kv": 9001, "kvSSL": 9002, "mgmt": 9003, "n1ql": 9004 }} }} }} }}
      {second_node}
    ]
  }})",
                                fmt::arg("bucket", f.bucket),
                                fmt::arg("cluster_uuid", f.cluster_uuid),
                                fmt::arg("cluster_name", f.cluster_name),
                                fmt::arg("cluster_capabilities", f.cluster_capabilities),
                                fmt::arg("bucket_capabilities", f.bucket_capabilities),
                                fmt::arg("locator", f.locator),
                                fmt::arg("bucket_type", f.bucket_type),
                                fmt::arg("uuid", f.uuid),
                                fmt::arg("manifest_uid", f.manifest_uid),
                                fmt::arg("replicas", f.replicas),
                                fmt::arg("vbmap", f.vbmap),
                                fmt::arg("forward", f.forward),
                                fmt::arg("this_node", f.this_node),
                                fmt::arg("hostname", f.hostname),
                                fmt::arg("server_group", f.server_group),
                                fmt::arg("kv", f.kv),
                                fmt::arg("kv_ssl", f.kv_ssl),
                                fmt::arg("services_extra", f.services_extra),
                                fmt::arg("alt_hostname", f.alt_hostname),
                                fmt::arg("second_node", f.second_node));
  return core::protocol::parse_config(json, endpoint, 11210);
}

// Only the changed field differs, so exactly one category is expected.
void
expect_only(const fields& changed, config_change expected, const char* what)
{
  const auto got = core::topology::diff(make(fields{}), make(changed));
  assert_eq(got, changes_t{ expected }, what);
  assert_true(
    core::topology::is_meaningful(got) ==
      (expected != config_change::partition_map && expected != config_change::collections_manifest),
    what);
}

void
identical_configs_have_no_changes([[maybe_unused]] context& ctx)
{
  const auto got = core::topology::diff(make(fields{}), make(fields{}));
  assert_true(got.empty(), "no change");
  assert_false(core::topology::is_meaningful(got), "an empty diff is not meaningful");
}

void
nodes_hostname_change([[maybe_unused]] context& ctx)
{
  fields f;
  f.hostname = "10.0.0.2";
  expect_only(f, config_change::nodes, "hostname");
}

void
nodes_port_change([[maybe_unused]] context& ctx)
{
  fields f;
  f.kv = "11211";
  expect_only(f, config_change::nodes, "plain port");
  fields g;
  g.kv_ssl = "11208";
  expect_only(g, config_change::nodes, "TLS port");
}

void
nodes_service_change([[maybe_unused]] context& ctx)
{
  fields f;
  f.services_extra = ", \"n1ql\": 8093";
  expect_only(f, config_change::nodes, "service added");
}

void
nodes_alternate_address_change([[maybe_unused]] context& ctx)
{
  fields f;
  f.alt_hostname = "other.example.com";
  expect_only(f, config_change::nodes, "alternate address");
}

void
nodes_server_group_change([[maybe_unused]] context& ctx)
{
  fields f;
  f.server_group = "Group 2";
  expect_only(f, config_change::nodes, "server group");
}

void
nodes_added_or_reordered_is_a_change([[maybe_unused]] context& ctx)
{
  fields two;
  two.second_node = R"(, { "hostname": "10.0.0.3", "services": { "kv": 11210 } })";
  expect_only(two, config_change::nodes, "node added");

  fields swapped;
  swapped.this_node = "false";
  swapped.hostname = "10.0.0.3";
  swapped.second_node = R"(, { "hostname": "10.0.0.1", "services": { "kv": 11210 } })";
  fields original = swapped;
  original.hostname = "10.0.0.1";
  original.second_node = R"(, { "hostname": "10.0.0.3", "services": { "kv": 11210 } })";
  assert_eq(core::topology::diff(make(original), make(swapped)),
            changes_t{ config_change::nodes },
            "reorder");
}

void
this_node_and_host_placeholder_are_not_changes([[maybe_unused]] context& ctx)
{
  fields f;
  f.this_node = "false";
  assert_true(core::topology::diff(make(fields{}), make(f)).empty(), "thisNode");

  fields placeholder;
  placeholder.hostname = "$HOST";
  placeholder.alt_hostname = "$HOST";
  const auto from_a = make(placeholder, "10.0.0.1");
  const auto from_b = make(placeholder, "10.0.0.9");
  assert_eq(from_b.nodes[0].hostname, "10.0.0.9", "the placeholder was replaced");
  assert_true(core::topology::diff(from_a, from_b).empty(), "same config from two nodes");
}

void
cluster_capabilities_change([[maybe_unused]] context& ctx)
{
  fields f;
  f.cluster_capabilities = R"("costBasedOptimizer", "indexAdvisor")";
  expect_only(f, config_change::cluster_capabilities, "cluster capabilities");
}

void
cluster_identity_change([[maybe_unused]] context& ctx)
{
  fields f;
  f.cluster_uuid = "c2";
  expect_only(f, config_change::cluster_identity, "clusterUUID");
  fields g;
  g.cluster_name = "renamed";
  expect_only(g, config_change::cluster_identity, "clusterName");
}

void
bucket_capabilities_change([[maybe_unused]] context& ctx)
{
  fields f;
  f.bucket_capabilities = R"("couchapi", "xattr")";
  expect_only(f, config_change::bucket_capabilities, "bucket capabilities");
}

void
locator_change([[maybe_unused]] context& ctx)
{
  fields f;
  f.locator = "ketama";
  expect_only(f, config_change::locator, "nodeLocator");
}

void
bucket_type_change([[maybe_unused]] context& ctx)
{
  fields f;
  f.bucket_type = "ephemeral";
  expect_only(f, config_change::bucket_type, "bucketType");
}

void
bucket_uuid_change([[maybe_unused]] context& ctx)
{
  fields f;
  f.uuid = "b2";
  expect_only(f, config_change::bucket_uuid, "uuid");
}

void
fast_forward_map_presence_change([[maybe_unused]] context& ctx)
{
  fields f;
  f.forward = R"(, "vBucketMapForward": [[1,0],[0,1]])";
  expect_only(f, config_change::fast_forward_map, "forward map appears");
  assert_eq(core::topology::diff(make(f), make(fields{})),
            changes_t{ config_change::fast_forward_map },
            "forward map disappears");
  fields g = f;
  g.forward = R"(, "vBucketMapForward": [[0,0],[1,1]])";
  assert_true(core::topology::diff(make(f), make(g)).empty(),
              "contents of the forward map are not compared");
}

void
num_replicas_change([[maybe_unused]] context& ctx)
{
  fields f;
  f.replicas = "2";
  expect_only(f, config_change::num_replicas, "numReplicas");
}

void
num_partitions_change([[maybe_unused]] context& ctx)
{
  fields f;
  f.vbmap = "[[0,1],[1,0],[0,1]]";
  const auto got = core::topology::diff(make(fields{}), make(f));
  assert_eq(got,
            (changes_t{ config_change::num_partitions, config_change::partition_map }),
            "a longer map changes length and contents");
}

void
partition_map_change_is_not_meaningful([[maybe_unused]] context& ctx)
{
  fields f;
  f.vbmap = "[[1,0],[1,0]]";
  expect_only(f, config_change::partition_map, "vBucketMap contents");
}

void
collections_manifest_change_is_not_meaningful([[maybe_unused]] context& ctx)
{
  fields f;
  f.manifest_uid = "2";
  expect_only(f, config_change::collections_manifest, "collectionsManifestUid");
}

void
partition_map_and_manifest_together_are_not_meaningful([[maybe_unused]] context& ctx)
{
  fields f;
  f.vbmap = "[[1,0],[1,0]]";
  f.manifest_uid = "2";
  const auto got = core::topology::diff(make(fields{}), make(f));
  assert_eq(got,
            (changes_t{ config_change::partition_map, config_change::collections_manifest }),
            "both reported");
  assert_false(core::topology::is_meaningful(got), "not meaningful");
}

void
a_meaningful_category_makes_the_list_meaningful([[maybe_unused]] context& ctx)
{
  assert_true(core::topology::is_meaningful({ config_change::partition_map, config_change::nodes }),
              "nodes");
}

void
bucket_categories_are_skipped_for_cluster_configs([[maybe_unused]] context& ctx)
{
  fields a;
  a.bucket = "";
  fields b = a;
  b.uuid = "b2";
  b.vbmap = "[[1,0],[1,0]]";
  b.manifest_uid = "2";
  assert_true(core::topology::diff(make(a), make(b)).empty(), "cluster-level configs");
  assert_eq(core::topology::diff(make(fields{}), make(b)),
            (changes_t{ config_change::bucket_uuid,
                        config_change::partition_map,
                        config_change::collections_manifest }),
            "one side is a bucket config");
}

void
absent_optionals_on_both_sides_are_equal([[maybe_unused]] context& ctx)
{
  const std::string bare = R"({ "rev": 1, "name": "b", "nodesExt": [] })";
  const auto a = core::protocol::parse_config(bare, "10.0.0.1", 11210);
  const auto b = core::protocol::parse_config(bare, "10.0.0.1", 11210);
  assert_true(core::topology::diff(a, b).empty(), "nothing present");
}

void
the_formatter_prints_the_rfc_names([[maybe_unused]] context& ctx)
{
  assert_eq(fmt::format("{}",
                        changes_t{ config_change::nodes,
                                   config_change::cluster_capabilities,
                                   config_change::cluster_identity,
                                   config_change::bucket_capabilities,
                                   config_change::locator,
                                   config_change::bucket_type,
                                   config_change::bucket_uuid,
                                   config_change::fast_forward_map,
                                   config_change::num_replicas,
                                   config_change::num_partitions,
                                   config_change::partition_map,
                                   config_change::collections_manifest }),
            std::string{ "[NODES, CLUSTER_CAPABILITIES, CLUSTER_IDENTITY, BUCKET_CAPABILITIES, "
                         "LOCATOR, BUCKET_TYPE, BUCKET_UUID, FAST_FORWARD_MAP, NUM_REPLICAS, "
                         "NUM_PARTITIONS, PARTITION_MAP, COLLECTIONS_MANIFEST]" },
            "names");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(identical_configs_have_no_changes), {}, timeout::instant },
      { CASE(nodes_hostname_change), {}, timeout::instant },
      { CASE(nodes_port_change), {}, timeout::instant },
      { CASE(nodes_service_change), {}, timeout::instant },
      { CASE(nodes_alternate_address_change), {}, timeout::instant },
      { CASE(nodes_server_group_change), {}, timeout::instant },
      { CASE(nodes_added_or_reordered_is_a_change), {}, timeout::instant },
      { CASE(this_node_and_host_placeholder_are_not_changes), {}, timeout::instant },
      { CASE(cluster_capabilities_change), {}, timeout::instant },
      { CASE(cluster_identity_change), {}, timeout::instant },
      { CASE(bucket_capabilities_change), {}, timeout::instant },
      { CASE(locator_change), {}, timeout::instant },
      { CASE(bucket_type_change), {}, timeout::instant },
      { CASE(bucket_uuid_change), {}, timeout::instant },
      { CASE(fast_forward_map_presence_change), {}, timeout::instant },
      { CASE(num_replicas_change), {}, timeout::instant },
      { CASE(num_partitions_change), {}, timeout::instant },
      { CASE(partition_map_change_is_not_meaningful), {}, timeout::instant },
      { CASE(collections_manifest_change_is_not_meaningful), {}, timeout::instant },
      { CASE(partition_map_and_manifest_together_are_not_meaningful), {}, timeout::instant },
      { CASE(a_meaningful_category_makes_the_list_meaningful), {}, timeout::instant },
      { CASE(bucket_categories_are_skipped_for_cluster_configs), {}, timeout::instant },
      { CASE(absent_optionals_on_both_sides_are_equal), {}, timeout::instant },
      { CASE(the_formatter_prints_the_rfc_names), {}, timeout::instant },
    },
  };
}

} // namespace couchbase::test
