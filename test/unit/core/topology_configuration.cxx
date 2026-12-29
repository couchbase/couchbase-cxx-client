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

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"
#include "utils/topology_fixtures.hxx"

#include "core/app_telemetry_address.hxx"
#include "core/app_telemetry_meter.hxx"
#include "core/bucket.hxx"
#include "core/bucket_unit_test_api.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_options.hxx"
#include "core/config_push_tracker.hxx"
#include "core/document_id.hxx"
#include "core/impl/replica_utils.hxx"
#include "core/impl/resolve_node_id.hxx"
#include "core/logger/logger.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
#include "core/protocol/client_opcode.hxx"
#include "core/protocol/cmd_cluster_map_change_notification.hxx"
#include "core/protocol/cmd_get_cluster_config.hxx"
#include "core/protocol/magic.hxx"
#include "core/protocol/server_opcode.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/crc32.hxx"

#include <couchbase/error_codes.hxx>
#include <couchbase/read_preference.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/read.hpp>
#include <asio/write.hpp>
#include <gsl/util>

#include <array>
#include <cstddef>
#include <cstdint>
#include <future>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <vector>

namespace couchbase::test
{
namespace
{
using couchbase::read_preference;
using couchbase::core::topology::configuration;
using ::test::utils::config_with_vbmap;
using ::test::utils::vbucket_map;

void
an_absent_vbucket_map_names_no_server([[maybe_unused]] context& ctx)
{
  const auto config = config_with_vbmap(std::nullopt, 1);
  assert_false(config.server_by_vbucket(0, 0).has_value(), "there is no map to look in");
}

void
a_vbucket_beyond_the_map_names_no_server([[maybe_unused]] context& ctx)
{
  const auto config = config_with_vbmap(vbucket_map{ { 0, 1 } }, 1);
  assert_false(config.server_by_vbucket(1, 0).has_value(), "the map holds one row");
}

void
a_chain_index_equal_to_the_chain_length_names_no_server([[maybe_unused]] context& ctx)
{
  const auto config = config_with_vbmap(vbucket_map{ { 0, 1 } }, 1);
  assert_false(config.server_by_vbucket(0, 2).has_value(), "the chain holds two entries");
}

void
a_chain_index_beyond_the_chain_length_names_no_server([[maybe_unused]] context& ctx)
{
  const auto config = config_with_vbmap(vbucket_map{ { 0, 1 } }, 1);
  assert_false(config.server_by_vbucket(0, 42).has_value(), "the chain holds two entries");
}

void
an_empty_chain_names_no_server([[maybe_unused]] context& ctx)
{
  const auto config = config_with_vbmap(vbucket_map{ {} }, 0);
  assert_false(config.server_by_vbucket(0, 0).has_value(), "the row lists no node at all");
}

void
an_unassigned_chain_slot_names_no_server([[maybe_unused]] context& ctx)
{
  const auto config = config_with_vbmap(vbucket_map{ { 0, -1 } }, 1);
  assert_false(config.server_by_vbucket(0, 1).has_value(), "-1 marks the slot unassigned");
}

void
an_assigned_chain_slot_names_its_node_index([[maybe_unused]] context& ctx)
{
  const auto config = config_with_vbmap(vbucket_map{ { 3, 7 } }, 1);
  assert_true(config.server_by_vbucket(0, 0) == 3, "the active copy's node");
  assert_true(config.server_by_vbucket(0, 1) == 7, "the first replica's node");
}

void
replica_reads_stop_at_the_end_of_a_short_vbucket_row([[maybe_unused]] context& ctx)
{
  // A configuration may advertise more replicas than its vbucket-map rows
  // list: the two fields are parsed independently. Callers derive the replica
  // index from num_replicas, so the surplus indexes must not be read.
  const auto config =
    std::make_shared<configuration>(config_with_vbmap(vbucket_map{ { 0, 1 } }, 2, 3));
  const couchbase::core::document_id id{ "default", "_default", "_default", "foo" };

  const auto nodes = couchbase::core::impl::effective_nodes(
    id, config, read_preference::no_preference, /* preferred_server_group */ "");

  assert_eq(nodes.size(), std::size_t{ 2 }, "one node per entry the row actually lists");
  assert_false(nodes[0].is_replica, "the first entry is the active copy");
  assert_eq(nodes[0].index, std::size_t{ 0 }, "the active copy's node");
  assert_true(nodes[1].is_replica, "the second entry is a replica");
  assert_eq(nodes[1].index, std::size_t{ 1 }, "the first replica's node");
}

void
a_vbucket_map_without_rows_maps_no_key([[maybe_unused]] context& ctx)
{
  // The vbucket count comes from the map itself, so a map present but without
  // rows must not be asked which vbucket a key belongs to.
  const auto config = config_with_vbmap(vbucket_map{}, 1);

  const auto [vbucket, server] = config.map_key("foo", 0);
  assert_eq(vbucket, 0, "no row can be chosen");
  assert_false(server.has_value(), "no row means no server");

  const std::vector<std::byte> binary_key{ std::byte{ 'f' }, std::byte{ 'o' }, std::byte{ 'o' } };
  const auto [binary_vbucket, binary_server] = config.map_key(binary_key, 0);
  assert_eq(binary_vbucket, 0, "no row can be chosen");
  assert_false(binary_server.has_value(), "no row means no server");

  const auto [hash_vbucket, hash_server] =
    config.map_key_by_hash(couchbase::core::utils::hash_crc32("foo", 3), 0);
  assert_eq(hash_vbucket, 0, "no row can be chosen");
  assert_false(hash_server.has_value(), "no row means no server");
}

auto
bitwise_ieee8023_couchbase_crc32(const std::uint8_t* data, std::size_t len) noexcept
  -> std::uint32_t
{
  std::uint32_t crc = 0xffffffffU;
  for (std::size_t i = 0; i < len; ++i) {
    crc ^= data[i];
    for (int bit = 0; bit < 8; ++bit) {
      crc = (crc >> 1U) ^ ((crc & 1U) != 0U ? 0xedb88320U : 0U);
    }
  }
  return ((~crc) >> 16U) & 0x7fffU;
}

void
crc32_hardware_and_software_slicing_agree_across_lengths_and_alignments(
  [[maybe_unused]] context& ctx)
{
  // Standard IEEE 802.3 CRC-32 of "123456789" is 0xcbf43926; Couchbase hash is
  // (0xcbf43926 >> 16) & 0x7fff = 0x4bf4.
  assert_eq(couchbase::core::utils::hash_crc32("123456789", 9),
            std::uint32_t{ 0x4bf4U },
            "known-answer test vector for 123456789");
  assert_eq(couchbase::core::utils::hash_crc32_software("123456789", 9),
            std::uint32_t{ 0x4bf4U },
            "software known-answer test vector for 123456789");

  std::vector<std::uint8_t> raw(264);
  for (std::size_t i = 0; i < raw.size(); ++i) {
    raw[i] = static_cast<std::uint8_t>(((i * 131U) + 17U) & 0xffU);
  }

  for (std::size_t align = 0; align < 8; ++align) {
    for (std::size_t len = 0; len <= 250; ++len) {
      const auto* u8_ptr = raw.data() + align;
      const auto* char_ptr = reinterpret_cast<const char*>(u8_ptr);
      const std::uint32_t expected = bitwise_ieee8023_couchbase_crc32(u8_ptr, len);

      const auto sw = couchbase::core::utils::hash_crc32_software(char_ptr, len);
      const auto hw = couchbase::core::utils::hash_crc32(char_ptr, len);
      assert_eq(sw, expected, "software slicing-by-8 matches bitwise IEEE 802.3 reference");
      assert_eq(hw, expected, "hash_crc32 matches bitwise IEEE 802.3 reference");
    }
  }
}

void
map_key_by_hash_matches_map_key_across_vbuckets_and_replicas([[maybe_unused]] context& ctx)
{
  vbucket_map map(64);
  for (std::size_t vb = 0; vb < 64; ++vb) {
    map[vb] = {
      static_cast<std::int16_t>(vb % 3),
      static_cast<std::int16_t>((vb + 1) % 3),
    };
  }
  const auto config = config_with_vbmap(std::move(map), 1, 3);

  for (int i = 0; i < 200; ++i) {
    const std::string key = "document_key_" + std::to_string(i);
    const auto crc = couchbase::core::utils::hash_crc32(key.data(), key.size());
    const auto expected_vbucket = static_cast<std::uint16_t>(crc % 64U);
    for (const std::size_t index : { std::size_t{ 0 }, std::size_t{ 1 }, std::size_t{ 2 } }) {
      const std::optional<std::size_t> expected_server =
        index < 2 ? std::optional<std::size_t>{ (expected_vbucket + index) % 3U } : std::nullopt;
      const auto from_key = config.map_key(key, index);
      const auto from_hash = config.map_key_by_hash(crc, index);
      assert_eq(from_key.first, expected_vbucket, "map_key vbucket matches fixture formula");
      assert_true(from_key.second == expected_server,
                  "map_key server index matches fixture formula");
      assert_eq(from_hash.first, expected_vbucket, "map_key_by_hash vbucket matches fixture");
      assert_true(from_hash.second == expected_server,
                  "map_key_by_hash server index matches fixture");
    }
  }
}

auto
bytes_from_string(std::string_view text) -> std::vector<std::byte>
{
  std::vector<std::byte> out;
  out.reserve(text.size());
  for (const char ch : text) {
    out.push_back(static_cast<std::byte>(ch));
  }
  return out;
}

auto
config_with_alternates(std::string_view alternates) -> couchbase::core::topology::configuration
{
  const auto json =
    fmt::format(R"({{
    "rev": 1,
    "nodesExt": [
      {{
        "thisNode": true,
        "hostname": "10.0.0.1",
        "services": {{ "kv": 11210, "mgmt": 8091 }}{}
      }}
    ]
  }})",
                alternates.empty() ? std::string{}
                                   : fmt::format(R"(, "alternateAddresses": {{{}}})", alternates));
  return couchbase::core::protocol::parse_config(json, "10.0.0.1", 11210);
}

constexpr std::string_view external_and_custom =
  R"("external": { "hostname": "ext.example.com" }, "custom1": { "hostname": "c1.example.com" })";

// The line that log_network_selection() writes for `selection`, with the prefix "prefix".
auto
logged(const couchbase::core::topology::network_selection& selection) -> std::string
{
  std::string line;
  couchbase::core::logger::register_log_callback([&line](std::string_view message,
                                                         couchbase::core::logger::level,
                                                         couchbase::core::logger::log_location) {
    line = message;
  });
  const auto unregister = gsl::finally([] {
    couchbase::core::logger::unregister_log_callback();
  });
  couchbase::core::topology::log_network_selection("prefix", selection);
  return line;
}

void
auto_selection_reports_matched_when_a_seed_node_matches([[maybe_unused]] context& ctx)
{
  using couchbase::core::topology::endpoint;
  using couchbase::core::topology::network_selection_reason;
  const auto config = config_with_alternates(external_and_custom);

  const auto by_default = config.select_network("auto", { endpoint{ "10.0.0.1", "11210" } }, false);
  assert_eq(by_default.network, std::string{ "default" }, "primary hostname selects default");
  assert_true(by_default.reason == network_selection_reason::matched, "default is matched");

  const auto by_external =
    config.select_network("auto", { endpoint{ "ext.example.com", "11210" } }, false);
  assert_eq(by_external.network, std::string{ "external" }, "alternate hostname selects external");
  assert_true(by_external.reason == network_selection_reason::matched, "external is matched");
  assert_eq(
    logged(by_external),
    std::string{ "prefix Using the cluster's \"external\" addresses to connect (network=auto): a "
                 "seed node matched one of them.  Available: \"custom1\", \"default\", "
                 "\"external\"" },
    "the line carries network, setting, reason and available networks");
}

void
auto_selection_reports_fallback_when_no_seed_node_matches([[maybe_unused]] context& ctx)
{
  using couchbase::core::topology::endpoint;
  using couchbase::core::topology::network_selection_reason;

  const auto with_external =
    config_with_alternates(external_and_custom)
      .select_network("auto", { endpoint{ "elsewhere.example.com", "11210" } }, false);
  assert_eq(with_external.network, std::string{ "external" }, "a node has an external hostname");
  assert_true(with_external.reason == network_selection_reason::fallback, "fallback to external");

  const auto only_default =
    config_with_alternates({}).select_network("auto", { endpoint{ "elsewhere", "11210" } }, false);
  assert_eq(only_default.network, std::string{ "default" }, "no alternates selects default");
  assert_true(only_default.reason == network_selection_reason::fallback, "fallback to default");
  assert_eq(
    logged(only_default),
    std::string{ "prefix Using the cluster's \"default\" addresses to connect (network=auto): no "
                 "seed node matched any address, so using the default.  Available: "
                 "\"default\"" },
    "the fallback line says no seed node matched");
}

// Regression: the fallback line claimed the external addresses cover every node, while one node
// with an external hostname is enough for the fallback.
void
the_external_fallback_does_not_claim_to_cover_every_node([[maybe_unused]] context& ctx)
{
  using couchbase::core::topology::endpoint;
  using couchbase::core::topology::network_selection_reason;
  constexpr std::string_view json = R"({
    "rev": 1,
    "nodesExt": [
      { "thisNode": true, "hostname": "10.0.0.1", "services": { "kv": 11210, "mgmt": 8091 },
        "alternateAddresses": { "external": { "hostname": "a.example.com" } } },
      { "hostname": "10.0.0.2", "services": { "kv": 11210, "mgmt": 8091 } }
    ]
  })";
  const auto selection =
    couchbase::core::protocol::parse_config(json, "10.0.0.1", 11210)
      .select_network("auto", { endpoint{ "elsewhere.example.com", "11210" } }, false);
  assert_eq(selection.network, std::string{ "external" }, "one node with external is enough");
  assert_true(selection.reason == network_selection_reason::fallback, "fallback to external");
  assert_true(logged(selection).find("every node") == std::string::npos,
              "the line makes no claim about every node");
}

void
a_given_network_is_explicit_and_missing_names_are_flagged([[maybe_unused]] context& ctx)
{
  using couchbase::core::topology::endpoint;
  using couchbase::core::topology::network_selection_reason;
  const auto config = config_with_alternates(external_and_custom);

  const auto present = config.select_network("custom1", { endpoint{ "10.0.0.1", "11210" } }, false);
  assert_eq(present.network, std::string{ "custom1" }, "the given network is selected");
  assert_true(present.reason == network_selection_reason::explicit_name, "present is explicit");
  assert_false(present.is_warning(), "a network the config has is not a warning");

  const auto missing = config.select_network("nowhere", { endpoint{ "10.0.0.1", "11210" } }, false);
  assert_eq(missing.network, std::string{ "nowhere" }, "the given network is kept");
  assert_true(missing.reason == network_selection_reason::not_in_config, "missing is flagged");
  assert_true(missing.is_warning(), "a network the config lacks is a warning");
  assert_eq(
    logged(missing),
    std::string{ "prefix Using the cluster's \"nowhere\" addresses to connect (network=nowhere): "
                 "no addresses named \"nowhere\" are in the config.  Available: "
                 "\"custom1\", \"default\", \"external\"" },
    "the line says the config has no such addresses");

  assert_false(
    config.select_network("default", { endpoint{ "10.0.0.1", "11210" } }, false).is_warning(),
    "default is always in the config");
}

void
an_alternate_address_without_a_ports_object_parses_with_the_hostname_alone(
  [[maybe_unused]] context& ctx)
{
  constexpr std::string_view json = R"({
    "rev": 1,
    "nodesExt": [
      {
        "thisNode": true,
        "hostname": "10.0.0.1",
        "services": { "kv": 11210 },
        "alternateAddresses": {
          "external": {
            "hostname": "ext.example.com"
          }
        }
      }
    ]
  })";

  const auto config = couchbase::core::protocol::parse_config(json, "10.0.0.1", 11210);
  assert_eq(config.nodes.size(), std::size_t{ 1 }, "one node parsed");
  const auto it = config.nodes[0].alt.find("external");
  assert_true(it != config.nodes[0].alt.end(), "external alternate address is present");
  assert_eq(it->second.hostname, "ext.example.com", "external hostname parsed");
  assert_eq(it->second.services_plain.key_value.value_or(0),
            std::uint16_t{ 11210 },
            "external kv port inherits primary kv port when ports object is omitted");
  assert_eq(config.nodes[0].port_or("external", couchbase::core::service_type::key_value, false, 0),
            std::uint16_t{ 11210 },
            "port_or returns inherited primary kv port for external network");
  assert_eq(config.nodes[0]
              .endpoint("external", couchbase::core::service_type::key_value, false)
              .value_or(""),
            "ext.example.com:11210",
            "effective external endpoint uses alternate hostname and inherited kv port");

  constexpr std::string_view json_with_override_port = R"({
    "rev": 1,
    "nodesExt": [
      {
        "thisNode": true,
        "hostname": "10.0.0.1",
        "services": { "kv": 11210 },
        "alternateAddresses": {
          "external": {
            "hostname": "ext.example.com",
            "ports": { "kv": 31210 }
          }
        }
      }
    ]
  })";
  const auto override_cfg =
    couchbase::core::protocol::parse_config(json_with_override_port, "10.0.0.1", 11210);
  assert_eq(override_cfg.nodes[0]
              .endpoint("default", couchbase::core::service_type::key_value, false)
              .value_or(""),
            "10.0.0.1:11210",
            "default network endpoint uses primary hostname and primary kv port");
  assert_eq(override_cfg.nodes[0]
              .endpoint("external", couchbase::core::service_type::key_value, false)
              .value_or(""),
            "ext.example.com:31210",
            "external network endpoint uses alternate hostname and overridden alternate kv port");
}

void
get_cluster_config_rejects_malformed_or_schema_invalid_json_without_throwing(
  [[maybe_unused]] context& ctx)
{
  using couchbase::core::key_value_status_code;
  using couchbase::core::protocol::get_cluster_config_response_body;

  couchbase::core::protocol::header_buffer hdr{};
  hdr[0] = static_cast<std::byte>(couchbase::core::protocol::magic::client_response);
  hdr[1] = static_cast<std::byte>(get_cluster_config_response_body::opcode);

  get_cluster_config_response_body wrong_schema{};
  assert_false(wrong_schema.parse(key_value_status_code::success,
                                  hdr,
                                  0,
                                  0,
                                  0,
                                  bytes_from_string(R"({"nodesExt":"not-an-array"})"),
                                  {}),
               "schema-invalid cluster config returns false without throwing");

  get_cluster_config_response_body invalid_json{};
  assert_false(invalid_json.parse(
                 key_value_status_code::success, hdr, 0, 0, 0, bytes_from_string("{not-json"), {}),
               "malformed JSON cluster config returns false");

  get_cluster_config_response_body truncated_prefix{};
  assert_false(truncated_prefix.parse(
                 key_value_status_code::success, hdr, 0, 20, 0, bytes_from_string("{}"), {}),
               "header prefix exceeding body size returns false");
}

void
cluster_map_change_notification_rejects_truncated_headers_and_defers_config_json(
  [[maybe_unused]] context& ctx)
{
  using couchbase::core::protocol::cluster_map_change_notification_request_body;

  couchbase::core::protocol::header_buffer hdr{};
  hdr[0] = static_cast<std::byte>(couchbase::core::protocol::magic::server_request);
  hdr[1] = static_cast<std::byte>(cluster_map_change_notification_request_body::opcode);
  hdr[4] = std::byte{ 4 }; // ext_size = 4

  cluster_map_change_notification_request_body truncated{};
  assert_false(truncated.parse(hdr, { std::byte{ 0x00 } }, {}),
               "notification shorter than extras and key prefix is rejected");

  hdr[4] = std::byte{ 0 };
  // config() reads the body through a view, so the bytes must outlive it.
  const auto bad_json_body = bytes_from_string(R"({"nodesExt":"not-an-array"})");
  cluster_map_change_notification_request_body bad_json{};
  assert_true(bad_json.parse(hdr, bad_json_body, {}), "parse() leaves the config text unparsed");
  assert_false(bad_json.config().has_value(),
               "notification with invalid config JSON yields no config without throwing");

  const auto valid_body = bytes_from_string(R"({"name":"default","rev":42,"nodesExt":[]})");
  cluster_map_change_notification_request_body valid{};
  assert_true(valid.parse(hdr, valid_body, {}), "valid notification parses");
  const auto config = valid.config();
  assert_true(config.has_value(), "config() parses a valid deferred configuration");
  assert_eq(config->bucket.value_or(""), std::string{ "default" }, "bucket");
  assert_eq(config->rev.value_or(-1), std::int64_t{ 42 }, "rev");
}

void
cluster_map_change_notification_parses_sixteen_and_four_byte_revision_extras(
  [[maybe_unused]] context& ctx)
{
  using couchbase::core::protocol::cluster_map_change_notification_request_body;

  couchbase::core::protocol::header_buffer hdr{};
  hdr[0] = static_cast<std::byte>(couchbase::core::protocol::magic::server_request);
  hdr[1] = static_cast<std::byte>(cluster_map_change_notification_request_body::opcode);
  hdr[3] = std::byte{ 7 }; // key_size = 7
  hdr[4] = std::byte{ 16 };

  auto body = [](std::uint64_t epoch, std::uint64_t rev) {
    std::vector<std::byte> bytes{};
    for (const auto field : { epoch, rev }) {
      for (std::size_t i = 0; i < 8; ++i) {
        bytes.push_back(static_cast<std::byte>(field >> ((7U - i) * 8U)));
      }
    }
    for (const auto c : std::string_view{ "default" }) {
      bytes.push_back(static_cast<std::byte>(c));
    }
    return bytes;
  };

  cluster_map_change_notification_request_body initialised{};
  assert_true(initialised.parse(hdr, body(0x0102030405060708, 0x1112131415161718), {}),
              "16-byte extras parse");
  assert_true(initialised.revision().has_value(), "16-byte extras carry a revision");
  assert_eq(
    initialised.revision()->epoch.value_or(-1), std::int64_t{ 0x0102030405060708 }, "epoch");
  assert_eq(initialised.revision()->rev.value_or(-1), std::int64_t{ 0x1112131415161718 }, "rev");
  assert_eq(initialised.bucket(), std::string{ "default" }, "key follows the extras");

  cluster_map_change_notification_request_body uninitialised{};
  assert_true(uninitialised.parse(hdr, body(~std::uint64_t{ 0 }, 42), {}), "negative epoch parses");
  assert_false(uninitialised.revision()->epoch.has_value(),
               "a negative epoch compares as a configuration without revEpoch");
  assert_eq(uninitialised.revision()->rev.value_or(-1), std::int64_t{ 42 }, "rev");

  cluster_map_change_notification_request_body negative_rev{};
  assert_true(negative_rev.parse(hdr, body(1, static_cast<std::uint64_t>(-1)), {}),
              "negative rev parses");
  assert_false(negative_rev.revision().has_value(),
               "a negative revision represents an unknown version");

  hdr[3] = std::byte{ 0 };
  hdr[4] = std::byte{ 4 };
  cluster_map_change_notification_request_body four_byte{};
  assert_true(
    four_byte.parse(hdr, { std::byte{ 0 }, std::byte{ 0 }, std::byte{ 0 }, std::byte{ 9 } }, {}),
    "4-byte extras parse");
  assert_eq(four_byte.protocol_revision(), std::uint32_t{ 9 }, "4-byte revision");
  assert_true(four_byte.revision().has_value(), "4-byte extras carry (0, u32) revision");
  assert_eq(four_byte.revision()->epoch.value_or(-1), std::int64_t{ 0 }, "4-byte epoch is 0");
  assert_eq(four_byte.revision()->rev.value_or(-1), std::int64_t{ 9 }, "4-byte rev is u32");

  hdr[4] = std::byte{ 8 };
  cluster_map_change_notification_request_body unknown_extras{};
  assert_true(unknown_extras.parse(hdr, std::vector<std::byte>(8, std::byte{ 0 }), {}),
              "8-byte extras parse");
  assert_false(unknown_extras.revision().has_value(),
               "unknown extras length leaves revision unset");
}

void
get_cluster_config_accepts_empty_success_body_as_nothing_newer([[maybe_unused]] context& ctx)
{
  using couchbase::core::key_value_status_code;
  using couchbase::core::protocol::get_cluster_config_response_body;

  couchbase::core::protocol::header_buffer hdr{};
  hdr[0] = static_cast<std::byte>(couchbase::core::protocol::magic::client_response);
  hdr[1] = static_cast<std::byte>(get_cluster_config_response_body::opcode);

  get_cluster_config_response_body empty_reply{};
  assert_true(empty_reply.parse(key_value_status_code::success, hdr, 0, 0, 0, {}, {}),
              "empty success reply parses cleanly as nothing newer");
  assert_true(empty_reply.empty_reply(), "empty success reply sets empty_reply()");
  assert_false(empty_reply.config_text().has_value(), "empty reply leaves config_text unset");
  assert_false(empty_reply.parse_error().has_value(), "empty reply leaves parse_error unset");

  get_cluster_config_response_body truncated{};
  assert_false(truncated.parse(key_value_status_code::success, hdr, 0, 0, 16, {}, {}),
               "truncated header/body fails parse");
  assert_false(truncated.empty_reply(), "truncated response never sets empty_reply()");
  assert_false(truncated.config_text().has_value(), "truncated response leaves config_text unset");
}

void
get_cluster_config_request_encodes_known_version_extras([[maybe_unused]] context& ctx)
{
  using couchbase::core::protocol::get_cluster_config_request_body;
  using revision_id = couchbase::core::topology::configuration::revision_id;

  auto be64 = [](const std::vector<std::byte>& buf, std::size_t off) {
    std::uint64_t v = 0;
    for (std::size_t i = 0; i < 8; ++i) {
      v = (v << 8U) | std::to_integer<std::uint8_t>(buf[off + i]);
    }
    return static_cast<std::int64_t>(v);
  };

  get_cluster_config_request_body req{};
  assert_true(req.extras().empty(), "bootstrap request has 0-byte extras");
  assert_eq(req.size(), std::size_t{ 0 }, "bootstrap request size is 0");

  req.known_version(revision_id{ 2, 17 });
  assert_eq(req.extras().size(), std::size_t{ 16 }, "known version sets 16-byte extras");
  assert_eq(req.size(), std::size_t{ 16 }, "size matches extras length");
  assert_eq(be64(req.extras(), 0), std::int64_t{ 2 }, "epoch encoded big-endian");
  assert_eq(be64(req.extras(), 8), std::int64_t{ 17 }, "rev encoded big-endian");

  req.known_version(revision_id{ std::nullopt, 5 });
  assert_eq(req.extras().size(), std::size_t{ 16 }, "absent epoch encodes as -1");
  assert_eq(be64(req.extras(), 0), std::int64_t{ -1 }, "absent epoch wire value is -1");
  assert_eq(be64(req.extras(), 8), std::int64_t{ 5 }, "rev encoded big-endian");

  req.known_version(revision_id{ 1, 0 });
  assert_true(req.extras().empty(), "rev < 1 leaves extras empty");

  req.known_version(revision_id{ 0, 5 });
  assert_true(req.extras().empty(), "epoch == 0 leaves extras empty");
}

void
config_push_tracker_coalesces_retries_with_bounded_backoff_and_forgets_exhausted_target(
  [[maybe_unused]] context& ctx)
{
  using couchbase::core::config_push_retry_delay;
  using couchbase::core::config_push_tracker;
  using revision_id = couchbase::core::topology::configuration::revision_id;
  using namespace std::chrono_literals;

  // Backoff curve: 10 ms doubling to 500 ms.
  assert_eq(config_push_retry_delay(0), 10ms, "retry 0 delay is 10 ms");
  assert_eq(config_push_retry_delay(1), 20ms, "retry 1 delay is 20 ms");
  assert_eq(config_push_retry_delay(2), 40ms, "retry 2 delay is 40 ms");
  assert_eq(config_push_retry_delay(3), 80ms, "retry 3 delay is 80 ms");
  assert_eq(config_push_retry_delay(4), 160ms, "retry 4 delay is 160 ms");
  assert_eq(config_push_retry_delay(5), 320ms, "retry 5 delay is 320 ms");
  assert_eq(config_push_retry_delay(6), 500ms, "retry 6 caps at 500 ms");
  assert_eq(config_push_retry_delay(19), 500ms, "retry 19 stays capped at 500 ms");

  config_push_tracker tracker{};
  const revision_id current{ 1, 5 };

  // Non-newer pushes are skipped.
  assert_false(tracker.note_push(revision_id{ 1, 5 }, current), "equal revision skipped");
  assert_false(tracker.note_push(revision_id{ 1, 4 }, current), "older revision skipped");

  // Burst pushes coalesce to the highest version.
  assert_true(tracker.note_push(revision_id{ 1, 10 }, current), "newer push accepted");
  assert_false(tracker.note_push(revision_id{ 1, 10 }, current), "duplicate push skipped");
  assert_true(tracker.note_push(revision_id{ 1, 15 }, current), "higher burst push accepted");
  assert_false(tracker.note_push(revision_id{ 1, 12 }, current), "lower burst push skipped");

  const auto plan = tracker.begin_pass(current);
  assert_true(plan.should_run, "pass runs for coalesced target");
  assert_true(plan.target.has_value() && *plan.target == revision_id{ 1, 15 },
              "pass target is highest coalesced revision");

  // If a newer push arrives during a pass, finish_pass requests an immediate follow-up.
  assert_true(tracker.note_push(revision_id{ 1, 20 }, current), "in-flight newer push accepted");
  const auto mid_outcome = tracker.finish_pass(plan, revision_id{ 1, 15 });
  assert_true(mid_outcome.kind == config_push_tracker::completion_kind::run_now,
              "newer in-flight push triggers immediate follow-up pass");

  // Unsatisfied target backs off, resets backoff on forward progress, ignores regressions,
  // and forgets the target after max_retries failed retries.
  const auto plan20 = tracker.begin_pass(revision_id{ 1, 15 });
  assert_true(plan20.target.has_value() && *plan20.target == revision_id{ 1, 20 },
              "target is 1.20");
  const auto retry1 = tracker.finish_pass(plan20, revision_id{ 1, 15 });
  assert_true(retry1.kind == config_push_tracker::completion_kind::retry_after,
              "first miss enters backoff");
  assert_eq(retry1.delay, 10ms, "first backoff is 10 ms");
  assert_eq(retry1.retries, std::size_t{ 1 }, "retry count is 1");

  const auto retry_progress = tracker.finish_pass(plan20, revision_id{ 1, 16 });
  assert_true(retry_progress.kind == config_push_tracker::completion_kind::retry_after,
              "progress to 1.16 resets backoff");
  assert_eq(retry_progress.retries, std::size_t{ 1 }, "progress resets retry counter to 1");

  for (std::size_t i = 1; i < config_push_tracker::max_retries; ++i) {
    const auto observed = (i % 2 == 1) ? revision_id{ 1, 15 } : revision_id{ 1, 16 };
    const auto out = tracker.finish_pass(plan20, observed);
    assert_true(out.kind == config_push_tracker::completion_kind::retry_after,
                "unfulfilled pass schedules retry without resetting on regression");
    assert_eq(out.delay, config_push_retry_delay(i), "retry backoff matches schedule");
  }
  const auto exhausted = tracker.finish_pass(plan20, revision_id{ 1, 16 });
  assert_true(exhausted.kind == config_push_tracker::completion_kind::exhausted,
              "target exhausts after 20 retries");
  assert_true(exhausted.target.has_value() && *exhausted.target == revision_id{ 1, 20 },
              "exhaustion reports forgotten target");
  assert_eq(exhausted.retries, config_push_tracker::max_retries, "reports 20 exhausted retries");
  assert_false(tracker.has_pending(revision_id{ 1, 16 }), "exhausted target is forgotten");
  assert_true(tracker.note_push(revision_id{ 1, 17 }, revision_id{ 1, 16 }),
              "lower push accepted after exhausted target was forgotten");

  // Unversioned push retries on failure and idles once a pass succeeds.
  tracker.forget();
  assert_true(tracker.note_push(std::nullopt, revision_id{ 1, 16 }), "unversioned push accepted");
  const auto unv_plan = tracker.begin_pass(revision_id{ 1, 16 });
  assert_true(unv_plan.should_run && unv_plan.unversioned && !unv_plan.target.has_value(),
              "unversioned push schedules unversioned pass");
  const auto unv_retry =
    tracker.finish_pass(unv_plan, revision_id{ 1, 16 }, /*unversioned_succeeded=*/false);
  assert_true(unv_retry.kind == config_push_tracker::completion_kind::retry_after,
              "failed unversioned pass backs off");
  const auto unv_plan2 = tracker.begin_pass(revision_id{ 1, 16 });
  const auto unv_done =
    tracker.finish_pass(unv_plan2, revision_id{ 1, 16 }, /*unversioned_succeeded=*/true);
  assert_true(unv_done.kind == config_push_tracker::completion_kind::idle,
              "successful unversioned pass returns idle");

  // forget() invalidates in-flight passes from an earlier generation.
  assert_true(tracker.note_push(revision_id{ 1, 60 }, revision_id{ 1, 50 }),
              "old-generation push recorded");
  const auto stale_plan = tracker.begin_pass(revision_id{ 1, 50 });
  tracker.forget();
  assert_false(tracker.has_pending(revision_id{ 1, 1 }), "forget clears pending target");
  assert_true(tracker.note_push(revision_id{ 1, 2 }, revision_id{ 1, 1 }),
              "new cluster push accepted after forget");
  const auto stale_out = tracker.finish_pass(stale_plan, revision_id{ 1, 50 });
  assert_true(stale_out.kind == config_push_tracker::completion_kind::idle,
              "invalidated pass does not touch new-generation state");
  assert_true(tracker.has_pending(revision_id{ 1, 1 }),
              "new-generation target survives stale pass completion");
}

void
parse_config_handles_null_optional_fields_legacy_nodes_and_rejects_invalid_types(
  [[maybe_unused]] context& ctx)
{
  using couchbase::core::key_value_status_code;
  using couchbase::core::protocol::get_cluster_config_response_body;

  // 1. Null optional fields, $HOST in alternateAddresses, and hex collectionsManifestUid.
  constexpr std::string_view json_with_nulls = R"({
    "rev": 2,
    "uuid": null,
    "clusterName": null,
    "clusterUUID": null,
    "collectionsManifestUid": "1a",
    "nodesExt": [
      {
        "thisNode": true,
        "hostname": "$HOST",
        "serverGroup": null,
        "appTelemetryPath": null,
        "nodeUUID": null,
        "services": { "kv": 11210 },
        "alternateAddresses": {
          "external": {
            "hostname": "$HOST",
            "ports": null
          }
        }
      }
    ]
  })";
  const auto cfg1 = couchbase::core::protocol::parse_config(json_with_nulls, "192.0.2.10", 11210);
  assert_eq(cfg1.nodes.size(), std::size_t{ 1 }, "one node parsed");
  assert_eq(cfg1.nodes[0].hostname, "192.0.2.10", "$HOST replaced on node.hostname");
  assert_eq(cfg1.nodes[0].alt.at("external").hostname,
            "192.0.2.10",
            "$HOST replaced on alternate address hostname");
  assert_eq(cfg1.collections_manifest_uid.value_or(0),
            std::uint64_t{ 0x1a },
            "collectionsManifestUid parsed as hex");

  // 2. Legacy vBucketServerMap + nodes without couchApiBase and with port 65535.
  constexpr std::string_view legacy_json = R"({
    "rev": 3,
    "nodeLocator": "vbucket",
    "nodes": [
      {
        "thisNode": true,
        "hostname": "10.0.0.1:8091",
        "ports": {
          "httpsMgmt": 65535,
          "httpsCAPI": 18092
        }
      }
    ],
    "vBucketServerMap": {
      "numReplicas": 0,
      "serverList": ["10.0.0.1:11210"],
      "vBucketMap": [[0]]
    }
  })";
  const auto cfg2 = couchbase::core::protocol::parse_config(legacy_json, "10.0.0.1", 11210);
  assert_eq(cfg2.nodes.size(), std::size_t{ 1 }, "legacy node parsed");
  assert_eq(
    cfg2.nodes[0].services_plain.key_value.value_or(0), std::uint16_t{ 11210 }, "legacy kv port");
  assert_eq(
    cfg2.nodes[0].services_plain.management.value_or(0), std::uint16_t{ 8091 }, "legacy mgmt port");
  assert_eq(cfg2.nodes[0].services_tls.management.value_or(0),
            std::uint16_t{ 65535 },
            "legacy httpsMgmt port 65535 accepted");

  // 3. Non-object services/ports or negative collectionsManifestUid are rejected.
  couchbase::core::protocol::header_buffer hdr{};
  hdr[0] = static_cast<std::byte>(couchbase::core::protocol::magic::client_response);
  hdr[1] = static_cast<std::byte>(get_cluster_config_response_body::opcode);

  get_cluster_config_response_body bad_services{};
  assert_false(
    bad_services.parse(key_value_status_code::success,
                       hdr,
                       0,
                       0,
                       0,
                       bytes_from_string(R"({"nodesExt":[{"hostname":"h","services":"bad"}]})"),
                       {}),
    "non-object services field is rejected");

  get_cluster_config_response_body bad_uid{};
  assert_false(bad_uid.parse(key_value_status_code::success,
                             hdr,
                             0,
                             0,
                             0,
                             bytes_from_string(R"({"collectionsManifestUid":"-1","nodesExt":[]})"),
                             {}),
               "negative collectionsManifestUid is rejected");

  for (const std::string_view bad_port_json : {
         std::string_view{ R"({"nodesExt":[{"hostname":"h","services":{"kv":0}}]})" },
         std::string_view{ R"({"nodesExt":[{"hostname":"h","services":{"kv":-1}}]})" },
         std::string_view{ R"({"nodesExt":[{"hostname":"h","services":{"kv":65536}}]})" },
         std::string_view{ R"({"nodesExt":[{"hostname":"h","alternateAddresses":)"
                           R"({"external":{"hostname":"e","ports":{"kv":0}}}}]})" },
         std::string_view{ R"({"nodesExt":[{"hostname":"h","alternateAddresses":)"
                           R"({"external":{"hostname":"e","ports":{"kv":-1}}}}]})" },
         std::string_view{ R"({"nodesExt":[{"hostname":"h","alternateAddresses":)"
                           R"({"external":{"hostname":"e","ports":{"kv":65536}}}}]})" },
       }) {
    get_cluster_config_response_body bad_port{};
    assert_false(
      bad_port.parse(
        key_value_status_code::success, hdr, 0, 0, 0, bytes_from_string(bad_port_json), {}),
      "out-of-range numeric port in services or alternateAddresses.ports is rejected");
  }
}

void
bucket_bootstrap_without_this_node_stops_session_and_completes_with_error(
  [[maybe_unused]] context& ctx)
{
  asio::io_context server_io;
  asio::ip::tcp::acceptor acceptor(server_io,
                                   asio::ip::tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
  const auto port = acceptor.local_endpoint().port();

  std::atomic_bool session_closed{ false };
  std::thread server_thread([&server_io, &acceptor, &session_closed]() {
    asio::ip::tcp::socket sock(acceptor.get_executor());
    std::error_code ec;
    acceptor.accept(sock, ec);
    if (ec) {
      return;
    }
    auto send_resp = [&sock](std::uint8_t opcode,
                             std::uint16_t status,
                             std::uint32_t opaque,
                             std::string_view value = {},
                             std::uint8_t datatype = 0) {
      std::vector<std::uint8_t> pkt(24 + value.size(), 0);
      pkt[0] = 0x81;
      pkt[1] = opcode;
      pkt[5] = datatype;
      pkt[6] = static_cast<std::uint8_t>((status >> 8U) & 0xffU);
      pkt[7] = static_cast<std::uint8_t>(status & 0xffU);
      const auto blen = static_cast<std::uint32_t>(value.size());
      pkt[8] = static_cast<std::uint8_t>((blen >> 24U) & 0xffU);
      pkt[9] = static_cast<std::uint8_t>((blen >> 16U) & 0xffU);
      pkt[10] = static_cast<std::uint8_t>((blen >> 8U) & 0xffU);
      pkt[11] = static_cast<std::uint8_t>(blen & 0xffU);
      pkt[12] = static_cast<std::uint8_t>((opaque >> 24U) & 0xffU);
      pkt[13] = static_cast<std::uint8_t>((opaque >> 16U) & 0xffU);
      pkt[14] = static_cast<std::uint8_t>((opaque >> 8U) & 0xffU);
      pkt[15] = static_cast<std::uint8_t>(opaque & 0xffU);
      for (std::size_t i = 0; i < value.size(); ++i) {
        pkt[24 + i] = static_cast<std::uint8_t>(value[i]);
      }
      std::error_code write_ec;
      asio::write(sock, asio::buffer(pkt), write_ec);
    };

    while (true) {
      std::array<std::uint8_t, 24> hdr{};
      asio::read(sock, asio::buffer(hdr), ec);
      if (ec) {
        session_closed = true;
        break;
      }
      const std::uint8_t opcode = hdr[1];
      const std::uint32_t bodylen =
        (static_cast<std::uint32_t>(hdr[8]) << 24U) | (static_cast<std::uint32_t>(hdr[9]) << 16U) |
        (static_cast<std::uint32_t>(hdr[10]) << 8U) | static_cast<std::uint32_t>(hdr[11]);
      const std::uint32_t opaque = (static_cast<std::uint32_t>(hdr[12]) << 24U) |
                                   (static_cast<std::uint32_t>(hdr[13]) << 16U) |
                                   (static_cast<std::uint32_t>(hdr[14]) << 8U) |
                                   static_cast<std::uint32_t>(hdr[15]);
      if (bodylen > 0) {
        std::vector<std::uint8_t> body(bodylen);
        asio::read(sock, asio::buffer(body), ec);
        if (ec) {
          session_closed = true;
          break;
        }
      }
      if (opcode == 0x1f) { // hello
        send_resp(opcode, 0, opaque);
      } else if (opcode == 0x20) { // sasl_list_mechs
        send_resp(opcode, 0, opaque, "PLAIN");
      } else if (opcode == 0x21) { // sasl_auth
        send_resp(opcode, 0, opaque);
      } else if (opcode == 0x89) { // select_bucket
        send_resp(opcode, 0, opaque);
      } else if (opcode == 0xb5) { // get_cluster_config
        // Config has no thisNode and a different hostname, so index() will throw.
        send_resp(
          opcode,
          0,
          opaque,
          R"({"rev":1,"nodesExt":[{"hostname":"other.example.com","services":{"kv":11210}}]})",
          0x01);
        asio::steady_timer timer(acceptor.get_executor(), scaled_budget(timeout::fast / 2));
        timer.async_wait([&sock](std::error_code timer_ec) {
          if (!timer_ec) {
            std::error_code close_ec;
            sock.close(close_ec);
          }
        });
        std::array<std::uint8_t, 1> eof_buf{};
        sock.async_read_some(asio::buffer(eof_buf), [&](std::error_code read_ec, std::size_t) {
          if (read_ec == asio::error::eof || read_ec == asio::error::connection_reset) {
            session_closed = true;
          }
          timer.cancel();
        });
        server_io.run();
        break;
      }
    }
  });

  asio::io_context client_io;
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_credentials auth{};
  auth.username = "user";
  auth.password = "pass";
  auth.allowed_sasl_mechanisms = { "PLAIN" };
  couchbase::core::cluster_options opts{};
  auto b = std::make_shared<couchbase::core::bucket>(
    "client-id",
    client_io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(client_io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ auth, "127.0.0.1", port, opts },
    std::vector<couchbase::core::protocol::hello_feature>{},
    nullptr);

  std::error_code bootstrap_ec{};
  b->bootstrap([&bootstrap_ec, &b](std::error_code ec, const configuration&) {
    bootstrap_ec = ec;
    b->close();
  });

  client_io.run();
  server_thread.join();

  assert_eq(bootstrap_ec,
            couchbase::errc::network::configuration_not_available,
            "missing thisNode in bucket bootstrap config reports configuration_not_available");
  assert_true(session_closed.load(),
              "failed bootstrap session closes its socket instead of remaining alive");
}

void
parses_conversational_query_capability([[maybe_unused]] context& ctx)
{
  constexpr std::string_view with_capability = R"({
    "rev": 1,
    "nodesExt": [ { "thisNode": true, "hostname": "10.0.0.1", "services": { "kv": 11210 } } ],
    "clusterCapabilities": { "n1ql": [ "enhancedPreparedStatements", "conversationalQuery" ] }
  })";
  const auto with = couchbase::core::protocol::parse_config(with_capability, "10.0.0.1", 11210);
  assert_true(with.capabilities.supports_conversational_query(),
              "conversationalQuery entry is parsed");

  constexpr std::string_view without_capability = R"({
    "rev": 1,
    "nodesExt": [ { "thisNode": true, "hostname": "10.0.0.1", "services": { "kv": 11210 } } ],
    "clusterCapabilities": { "n1ql": [ "enhancedPreparedStatements" ] }
  })";
  const auto without =
    couchbase::core::protocol::parse_config(without_capability, "10.0.0.1", 11210);
  assert_true(!without.capabilities.supports_conversational_query(),
              "capability is absent when the config does not list it");
}

void
scan_config_revision_extracts_top_level_revision_and_stops_early([[maybe_unused]] context& ctx)
{
  using couchbase::core::protocol::scan_config_revision;
  using revision_id = configuration::revision_id;

  // Early stop once rev, revEpoch, and name are read: the truncated nodesExt is never scanned.
  const auto early = scan_config_revision(
    R"({"rev":20,"revEpoch":1,"name":"default","nodesExt":[{"hostname":)", "default");
  assert_true(early.has_value(), "standard order extracts revision");
  assert_eq(early->epoch.value_or(-1), std::int64_t{ 1 }, "epoch is 1");
  assert_eq(early->rev.value_or(-1), std::int64_t{ 20 }, "rev is 20");

  // All key orders and surrounding whitespace.
  for (const std::string_view json : {
         std::string_view{ R"({"name":"default","rev":20,"revEpoch":1})" },
         std::string_view{ R"({"name":"default","revEpoch":1,"rev":20})" },
         std::string_view{ R"({"revEpoch":1,"rev":20,"name":"default"})" },
         std::string_view{ R"({"revEpoch":1,"name":"default","rev":20})" },
         std::string_view{
           " \t\r\n{ \"rev\" : 20 , \"name\" : \"default\" , \"revEpoch\" : 1 } \n" },
       }) {
    const auto scanned = scan_config_revision(json, "default");
    assert_true(scanned.has_value(), "reordered keys extract revision");
    assert_true(*scanned == revision_id{ 1, 20 }, "revision matches (1, 20)");
  }

  // Zero values and INT64_MAX.
  const auto zero = scan_config_revision(R"({"rev":0,"revEpoch":0,"name":"default"})", "default");
  assert_true(zero.has_value() && *zero == revision_id{ 0, 0 }, "zero epoch and rev accepted");
  const auto max_rev = scan_config_revision(
    R"({"rev":9223372036854775807,"revEpoch":9223372036854775807,"name":"default"})", "default");
  assert_true(max_rev.has_value(), "INT64_MAX rev and epoch accepted");
  assert_eq(max_rev->rev.value_or(0), std::numeric_limits<std::int64_t>::max(), "INT64_MAX rev");
  assert_eq(
    max_rev->epoch.value_or(0), std::numeric_limits<std::int64_t>::max(), "INT64_MAX epoch");

  // Missing revEpoch scans through nested structures and treats epoch as absent (compares as 0).
  const auto no_epoch = scan_config_revision(
    R"({"name":"default","nodesExt":[{"services":{"kv":11210},"rev":999}],"rev":7,"uuid":"a1"})",
    "default");
  assert_true(no_epoch.has_value(), "missing revEpoch extracts rev after skipping nested array");
  assert_false(no_epoch->epoch.has_value(), "missing revEpoch leaves epoch empty");
  assert_eq(no_epoch->rev.value_or(-1), std::int64_t{ 7 }, "rev is 7");
  assert_true(*no_epoch == revision_id{ 0, 7 }, "missing revEpoch compares equal to epoch 0");
  assert_true(*no_epoch < revision_id{ 1, 0 }, "missing revEpoch is older than epoch 1");

  // Ordering matrix against current revision (1, 20).
  const revision_id current{ 1, 20 };
  assert_false(current <
                 *scan_config_revision(R"({"rev":20,"revEpoch":1,"name":"default"})", "default"),
               "equal (1, 20) is not newer");
  assert_false(current <
                 *scan_config_revision(R"({"rev":19,"revEpoch":1,"name":"default"})", "default"),
               "older rev (1, 19) is not newer");
  assert_false(current <
                 *scan_config_revision(R"({"rev":99,"revEpoch":0,"name":"default"})", "default"),
               "older epoch (0, 99) is not newer");
  assert_true(current <
                *scan_config_revision(R"({"rev":21,"revEpoch":1,"name":"default"})", "default"),
              "higher rev (1, 21) is newer");
  assert_true(current <
                *scan_config_revision(R"({"rev":1,"revEpoch":2,"name":"default"})", "default"),
              "higher epoch (2, 1) is newer");
}

void
scan_config_revision_ignores_nested_keys_and_handles_escapes_and_buckets(
  [[maybe_unused]] context& ctx)
{
  using couchbase::core::protocol::scan_config_revision;
  using revision_id = configuration::revision_id;

  // Nested rev/revEpoch/name inside objects, arrays, and strings with escaped braces/quotes.
  constexpr std::string_view nested_json =
    R"({"extra":{"rev":99,"revEpoch":9,"name":"other","map":[[0,1],[1,0]]},)"
    R"("list":[{"rev":98,"ports":{"rev":97}},[{"revEpoch":96}],"rev"],)"
    R"("escaped":"{\"rev\":55,\"name\":\"fake\"}",)"
    R"("name":"default","revEpoch":3,"rev":12})";
  const auto nested = scan_config_revision(nested_json, "default");
  assert_true(nested.has_value(), "top-level revision found after nested fields");
  assert_true(*nested == revision_id{ 3, 12 }, "nested rev/revEpoch/name keys ignored");

  // Only nested rev/name with no top-level rev returns empty.
  assert_false(
    scan_config_revision(R"({"nodesExt":[{"rev":5,"name":"default"}]})", "default").has_value(),
    "nested rev alone does not satisfy top-level scan");

  // Escaped top-level keys and escaped bucket name (including \uXXXX and UTF-16 surrogate pairs).
  const auto escaped = scan_config_revision(
    R"({"n\u0061me":"def\u0061ult","r\u0065v":4,"revEp\u006fch":1})", "default");
  assert_true(escaped.has_value() && *escaped == revision_id{ 1, 4 },
              "escaped property names and bucket name decoded");

  const auto escaped_quotes =
    scan_config_revision(R"({"name":"a\"b\\c\/d","rev":8,"revEpoch":2})", R"(a"b\c/d)");
  assert_true(escaped_quotes.has_value() && *escaped_quotes == revision_id{ 2, 8 },
              "escaped quotes, backslashes, and slashes in bucket name match");

  // UTF-16 surrogate pair for U+1F600 (UTF-8: F0 9F 98 80).
  const std::string emoji_bucket = std::string{ "b-" } + "\xf0\x9f\x98\x80";
  const auto surrogate =
    scan_config_revision(R"({"name":"b-\uD83D\uDE00","rev":9,"revEpoch":1})", emoji_bucket);
  assert_true(surrogate.has_value() && *surrogate == revision_id{ 1, 9 },
              "UTF-16 surrogate pair in bucket name decoded to UTF-8");

  // Bucket mismatch returns empty (caller falls back to parse_config).
  for (const std::string_view mismatch : {
         std::string_view{ R"({"rev":1,"revEpoch":1,"name":"other"})" },
         std::string_view{ R"({"rev":1,"revEpoch":1,"name":"Default"})" },
         std::string_view{ R"({"rev":1,"revEpoch":1,"name":"default2"})" },
         std::string_view{ R"({"rev":1,"revEpoch":1,"name":"default "})" },
         std::string_view{ R"({"rev":1,"revEpoch":1,"name":null})" },
         std::string_view{ R"({"rev":1,"revEpoch":1})" },
       }) {
    assert_false(scan_config_revision(mismatch, "default").has_value(),
                 "mismatched or absent bucket name returns empty");
  }

  // Cluster-level (bucket-less) session matches absent or null "name", rejects named bucket.
  const auto cluster_no_name = scan_config_revision(R"({"rev":5,"revEpoch":2})", std::nullopt);
  assert_true(cluster_no_name.has_value() && *cluster_no_name == revision_id{ 2, 5 },
              "cluster session matches config without name");
  const auto cluster_null_name =
    scan_config_revision(R"({"name":null,"rev":6,"revEpoch":2,"nodesExt":[]})", std::nullopt);
  assert_true(cluster_null_name.has_value() && *cluster_null_name == revision_id{ 2, 6 },
              "cluster session matches config with null name");
  assert_false(
    scan_config_revision(R"({"name":"default","rev":6,"revEpoch":2})", std::nullopt).has_value(),
    "cluster session rejects bucket-scoped config");
}

void
scan_config_revision_rejects_malformed_and_adversarial_inputs([[maybe_unused]] context& ctx)
{
  using couchbase::core::protocol::scan_config_revision;

  for (const std::string_view bad : {
         std::string_view{ "" },
         std::string_view{ "not a config" },
         std::string_view{ "[]" },
         std::string_view{ "5" },
         std::string_view{ "{}" },
         std::string_view{ R"({"name":"default"})" },
         std::string_view{ R"({"name":"default","revEpoch":1})" },
         std::string_view{ R"({"rev":1,"name":5})" },
         std::string_view{ R"({"Rev":1,"name":"default"})" },
         std::string_view{ R"({"rev":"1","name":"default"})" },
         std::string_view{ R"({"rev":null,"name":"default"})" },
         std::string_view{ R"({"rev":-1,"name":"default"})" },
         std::string_view{ R"({"rev":1.5,"name":"default"})" },
         std::string_view{ R"({"rev":1.0,"name":"default"})" },
         std::string_view{ R"({"rev":1e2,"name":"default"})" },
         std::string_view{ R"({"rev":-0,"name":"default"})" },
         std::string_view{ R"({"rev":01,"name":"default"})" },
         std::string_view{ R"({"rev":9223372036854775808,"name":"default"})" },
         std::string_view{ R"({"rev":18446744073709551616,"name":"default"})" },
         std::string_view{ R"({"rev":1,"revEpoch":"1","name":"default"})" },
         std::string_view{ R"({"rev":1,"revEpoch":null,"name":"default"})" },
         std::string_view{ R"({"rev":1,"revEpoch":-1,"name":"default"})" },
         std::string_view{ R"({"rev":{},"name":"default"})" },
         std::string_view{ R"({"rev":1,"rev":2,"revEpoch":1,"name":"default"})" },
         std::string_view{ R"({"rev":1,"revEpoch":1,"revEpoch":2,"name":"default"})" },
         std::string_view{ R"({"rev":1,"name":"default","name":"default","revEpoch":1})" },
         std::string_view{ R"({"rev":1,"name":"default","nodes":[)" },
         std::string_view{ R"({"rev":1,"name":"default","nodes":[})" },
         std::string_view{ R"({"rev":1,"name":"default")" },
         std::string_view{ R"({"rev":1,"revEpoch":1,"name":"default")" },
         std::string_view{ R"({"rev":1,"revEpoch":1,"name":"default"} trailing)" },
         std::string_view{ R"({"nodes":[1,2,],"rev":1,"revEpoch":0,"name":"default"})" },
         std::string_view{ R"({"uuid":tru,"rev":1,"revEpoch":0,"name":"default"})" },
         std::string_view{ R"({"uuid":"a1)" },
         std::string_view{ R"({"rev":1,"name":"default","uuid":)" },
         std::string_view{ R"({"rev":1,"name":"default","uuid":"a1",})" },
         std::string_view{ R"({/* comment */"rev":1,"revEpoch":0,"name":"default"})" },
         std::string_view{ R"({"name":"bad\x20","rev":1,"revEpoch":0})" },
         std::string_view{ R"({"name":"bad\uD800","rev":1,"revEpoch":0})" },
         std::string_view{ R"({"name":"bad\uDC00","rev":1,"revEpoch":0})" },
         std::string_view{ R"({"name":"bad\u123","rev":1,"revEpoch":0})" },
         std::string_view{ "{\"name\":\"bad\x01\",\"rev\":1,\"revEpoch\":0}" },
       }) {
    assert_false(scan_config_revision(bad, "default").has_value(),
                 "malformed or unsupported JSON falls back to parse_config(): " +
                   std::string{ bad });
  }

  // Adversarial deeply nested brackets hit depth bound cleanly without recursion or crash.
  std::string deep = R"({"x":)";
  deep.append(50000, '[');
  deep.append(50000, ']');
  deep.append(R"(,"rev":1,"revEpoch":1,"name":"default"})");
  assert_false(scan_config_revision(deep, "default").has_value(),
               "excessively nested brackets return empty safely");

  // Large nested array before top-level fields still scans in linear time.
  std::string large = R"({"padding":[)";
  for (int i = 0; i < 2000; ++i) {
    if (i > 0) {
      large += ',';
    }
    large += R"({"rev":999,"name":"other"})";
  }
  large += R"(],"name":"default","rev":42,"revEpoch":2})";
  const auto scanned_large = scan_config_revision(large, "default");
  assert_true(scanned_large.has_value() && *scanned_large == configuration::revision_id{ 2, 42 },
              "large nested payload before revision scans accurately");
}

void
node_without_alternate_address_returns_no_endpoint_on_non_default_network(
  [[maybe_unused]] context& ctx)
{
  constexpr std::string_view json = R"({
    "rev": 1,
    "nodesExt": [
      {
        "thisNode": true,
        "hostname": "internal-node-0.example.com",
        "nodeUUID": "uuid-0",
        "appTelemetryPath": "/_prometheusMetrics",
        "services": { "kv": 11210, "mgmt": 8091 },
        "alternateAddresses": {
          "external": {
            "hostname": "ext0.example.com",
            "ports": { "kv": 31210 }
          }
        }
      },
      {
        "hostname": "internal-node-1.example.com",
        "nodeUUID": "uuid-1",
        "appTelemetryPath": "/_prometheusMetrics",
        "services": { "kv": 11210, "mgmt": 8091 }
      }
    ]
  })";

  const auto config =
    couchbase::core::protocol::parse_config(json, "internal-node-0.example.com", 11210);
  assert_eq(config.nodes.size(), std::size_t{ 2 }, "two nodes parsed");

  // Node 0 exposes KV on "external" with explicit ports object omitting mgmt.
  assert_true(config.has_address_for("external"), "config has at least one external node");
  assert_false(config.has_address_for("custom"), "config has no custom-network nodes");
  assert_true(config.nodes[0].has_address_for("external"), "node 0 has external address");
  assert_false(config.nodes[1].has_address_for("external"), "node 1 lacks external address");
  assert_true(config.nodes[1].has_address_for("default"), "node 1 has default address");
  assert_eq(config.nodes[0].hostname_for("external"),
            std::string{ "ext0.example.com" },
            "node 0 external hostname");
  assert_eq(config.nodes[0].port_or("external", couchbase::core::service_type::key_value, false, 0),
            std::uint16_t{ 31210 },
            "node 0 external kv port");
  assert_eq(
    config.nodes[0].port_or("external", couchbase::core::service_type::management, false, 0),
    std::uint16_t{ 0 },
    "explicit external ports object omitting mgmt does not inherit default mgmt port");
  assert_eq(config.nodes[0]
              .endpoint("external", couchbase::core::service_type::key_value, false)
              .value_or(""),
            std::string{ "ext0.example.com:31210" },
            "node 0 external kv endpoint");

  // Node 1 has no "external" entry and must not fall back to its "default" address.
  assert_eq(config.nodes[1].hostname_for("external"),
            std::string{},
            "node 1 has no hostname on external network");
  assert_eq(config.nodes[1].port_or("external", couchbase::core::service_type::key_value, false, 0),
            std::uint16_t{ 0 },
            "node 1 has no kv port on external network");
  assert_eq(
    config.nodes[1].port_or("external", couchbase::core::service_type::management, false, 0),
    std::uint16_t{ 0 },
    "node 1 has no mgmt port on external network");
  assert_false(config.nodes[1]
                 .endpoint("external", couchbase::core::service_type::key_value, false)
                 .has_value(),
               "node 1 has no endpoint on external network");
  assert_false(config.has_node("external",
                               couchbase::core::service_type::key_value,
                               false,
                               "internal-node-1.example.com",
                               "11210"),
               "has_node does not match internal address on external network");

  // Default network remains intact for node 1.
  assert_eq(config.nodes[1].hostname_for("default"),
            std::string{ "internal-node-1.example.com" },
            "node 1 default hostname");
  assert_eq(config.nodes[1].port_or("default", couchbase::core::service_type::key_value, false, 0),
            std::uint16_t{ 11210 },
            "node 1 default kv port");
  assert_eq(config.nodes[1]
              .endpoint("default", couchbase::core::service_type::key_value, false)
              .value_or(""),
            std::string{ "internal-node-1.example.com:11210" },
            "node 1 default kv endpoint");

  // origin seed replacement excludes nodes lacking the active network.
  couchbase::core::cluster_options ext_opts{};
  ext_opts.network = "external";
  ext_opts.enable_tls = false;
  ext_opts.preserve_bootstrap_nodes_order = true;
  couchbase::core::origin ext_origin{ {}, "seed.example.com", std::uint16_t{ 31210 }, ext_opts };
  ext_origin.set_nodes_from_config(config);
  const auto ext_addrs = ext_origin.get_node_addresses();
  assert_eq(ext_addrs.size(), std::size_t{ 1 }, "origin includes only external-reachable node");
  assert_eq(ext_addrs[0], std::string{ "ext0.example.com:31210" }, "origin uses external address");

  // origin seed replacement keeps existing seeds when no node matches the active network.
  couchbase::core::cluster_options custom_opts{};
  custom_opts.network = "custom";
  custom_opts.enable_tls = false;
  custom_opts.preserve_bootstrap_nodes_order = true;
  couchbase::core::origin custom_origin{
    {}, "seed.example.com", std::uint16_t{ 41210 }, custom_opts
  };
  custom_origin.set_nodes_from_config(config);
  const auto kept_addrs = custom_origin.get_node_addresses();
  assert_eq(
    kept_addrs.size(), std::size_t{ 1 }, "origin preserves seeds when network has no nodes");
  assert_eq(kept_addrs[0], std::string{ "seed.example.com:41210" }, "original seed preserved");

  // App telemetry excludes nodes without a management port on the active network.
  const auto telemetry_addrs =
    couchbase::core::get_app_telemetry_addresses(config, false, "external");
  assert_eq(telemetry_addrs.size(),
            std::size_t{ 0 },
            "app telemetry excludes nodes lacking external management port");

  // has_endpoint_for distinguishes service availability from mere hostname presence.
  assert_true(config.has_endpoint_for("external", couchbase::core::service_type::key_value, false),
              "config has external kv endpoint when node 0 exposes external kv");
  assert_false(
    config.has_endpoint_for("external", couchbase::core::service_type::management, false),
    "config has no external mgmt endpoint when explicit ports omit mgmt");
  assert_eq(config.network_names(),
            (std::set<std::string>{ "default", "external" }),
            "network_names lists default and every published alternate network");

  // An empty "ports": {} object inherits the node's default service ports (matching Java SDK).
  constexpr std::string_view empty_ports_json = R"({
    "rev": 1,
    "nodesExt": [
      {
        "thisNode": true,
        "hostname": "internal-0.example.com",
        "services": { "kv": 11210, "kvSSL": 11207 },
        "alternateAddresses": {
          "external": {
            "hostname": "ext0.example.com",
            "ports": {}
          }
        }
      }
    ]
  })";
  const auto empty_ports_cfg =
    couchbase::core::protocol::parse_config(empty_ports_json, "internal-0.example.com", 11210);
  assert_eq(empty_ports_cfg.nodes[0].port_or(
              "external", couchbase::core::service_type::key_value, false, 0),
            std::uint16_t{ 11210 },
            "empty ports object inherits plain kv port");
  assert_eq(
    empty_ports_cfg.nodes[0].port_or("external", couchbase::core::service_type::key_value, true, 0),
    std::uint16_t{ 11207 },
    "empty ports object inherits tls kv port");
}

void
select_network_matches_seed_host_and_port_and_checks_alternate_ports([[maybe_unused]] context& ctx)
{
  using couchbase::core::topology::endpoint;

  // 1. Shared hostname with distinct default and external ports.
  constexpr std::string_view shared_host_json = R"({
    "rev": 1,
    "nodesExt": [
      {
        "thisNode": true,
        "hostname": "proxy.example.com",
        "services": { "kv": 11210, "kvSSL": 11207, "mgmt": 8091, "mgmtSSL": 18091 },
        "alternateAddresses": {
          "external": {
            "hostname": "proxy.example.com",
            "ports": { "kv": 31210, "kvSSL": 11210, "mgmt": 38091, "mgmtSSL": 48091 }
          }
        }
      },
      {
        "hostname": "proxy.example.com",
        "services": { "kv": 11211, "kvSSL": 11208, "mgmt": 8092, "mgmtSSL": 18092 },
        "alternateAddresses": {
          "external": {
            "hostname": "ext1.example.com",
            "ports": { "kv": 31211, "kvSSL": 11211, "mgmt": 38092, "mgmtSSL": 48092 }
          },
          "custom": {
            "hostname": "custom1.example.com",
            "ports": { "kv": 41211, "mgmt": 48092 }
          }
        }
      }
    ]
  })";
  const auto shared_cfg =
    couchbase::core::protocol::parse_config(shared_host_json, "proxy.example.com", 11210);

  assert_eq(shared_cfg.select_network({ endpoint{ "proxy.example.com", "31210" } }, false),
            std::string{ "external" },
            "shared hostname with external KV port selects external");
  assert_eq(shared_cfg.select_network({ endpoint{ "proxy.example.com", "11210" } }, false),
            std::string{ "default" },
            "shared hostname with default KV port selects default");
  assert_eq(shared_cfg.select_network({ endpoint{ "proxy.example.com", "38091" } }, false),
            std::string{ "external" },
            "shared hostname with external management port selects external");
  assert_eq(
    shared_cfg.select_network({ endpoint{ "proxy.example.com", "11210" } }, true),
    std::string{ "external" },
    "TLS seed matching external kvSSL port (same number as default plain kv) selects external");
  assert_eq(shared_cfg.select_network({ endpoint{ "dead-seed.example.com", "11210" },
                                        endpoint{ "ext1.example.com", "31211" } },
                                      false),
            std::string{ "external" },
            "matches across all seed hosts, not only the first");
  assert_eq(shared_cfg.select_network({ endpoint{ "custom1.example.com", "41211" } }, false),
            std::string{ "custom" },
            "matches custom alternate network name");
  assert_eq(shared_cfg.select_network({ endpoint{ "PROXY.Example.COM", "11210" } }, false),
            std::string{ "default" },
            "hostname match is case-insensitive");
  assert_eq(
    shared_cfg.select_network(
      { endpoint{ "ext1.example.com", "31211" }, endpoint{ "proxy.example.com", "11210" } }, false),
    std::string{ "external" },
    "earlier seed takes priority over later default seed");

  // 2. Exact hostname matching (never substring) and IPv6 bracket handling.
  constexpr std::string_view exact_and_ipv6_json = R"({
    "rev": 1,
    "nodesExt": [
      {
        "thisNode": true,
        "hostname": "sub.node.example.com",
        "services": { "kv": 11210, "mgmt": 8091 },
        "alternateAddresses": {
          "external": {
            "hostname": "ext0.example.com",
            "ports": { "kv": 31210, "mgmt": 38091 }
          }
        }
      },
      {
        "hostname": "fd63::1",
        "services": { "kv": 11210, "mgmt": 8091 },
        "alternateAddresses": {
          "external": {
            "hostname": "[fd63::2]",
            "ports": { "kv": 31210, "mgmt": 38091 }
          }
        }
      }
    ]
  })";
  const auto exact_cfg =
    couchbase::core::protocol::parse_config(exact_and_ipv6_json, "sub.node.example.com", 11210);
  assert_eq(exact_cfg.select_network({ endpoint{ "node.example.com", "11210" } }, false),
            std::string{ "external" },
            "substring seed does not match default host and falls back to valid external");
  assert_eq(exact_cfg.select_network({ endpoint{ "[FD63::1]", "11210" } }, false),
            std::string{ "default" },
            "bracketed IPv6 seed matches bare default IPv6 host");
  assert_eq(exact_cfg.select_network({ endpoint{ "fd63::2", "31210" } }, false),
            std::string{ "external" },
            "bare IPv6 seed matches bracketed external IPv6 host");

  // 3. No-match fallback selects "external" whenever any node advertises it (matching Java SDK).
  constexpr std::string_view kv_only_external_json = R"({
    "rev": 1,
    "nodesExt": [
      {
        "thisNode": true,
        "hostname": "internal-0.example.com",
        "services": { "kv": 11210, "mgmt": 8091, "kvSSL": 11207, "mgmtSSL": 18091 },
        "alternateAddresses": {
          "external": {
            "hostname": "ext0.example.com",
            "ports": { "kv": 31210 }
          }
        }
      }
    ]
  })";
  const auto kv_only_ext_cfg =
    couchbase::core::protocol::parse_config(kv_only_external_json, "internal-0.example.com", 11210);
  assert_eq(kv_only_ext_cfg.select_network({ endpoint{ "lb.example.com", "11210" } }, false),
            std::string{ "external" },
            "unmatched seed selects external that publishes only kv");

  constexpr std::string_view plain_only_external_json = R"({
    "rev": 1,
    "nodesExt": [
      {
        "thisNode": true,
        "hostname": "internal-0.example.com",
        "services": { "kv": 11210, "mgmt": 8091, "kvSSL": 11207, "mgmtSSL": 18091 },
        "alternateAddresses": {
          "external": {
            "hostname": "ext0.example.com",
            "ports": { "kv": 31210, "mgmt": 38091 }
          }
        }
      }
    ]
  })";
  const auto plain_only_ext_cfg = couchbase::core::protocol::parse_config(
    plain_only_external_json, "internal-0.example.com", 11210);
  assert_eq(plain_only_ext_cfg.select_network({ endpoint{ "lb.example.com", "11210" } }, false),
            std::string{ "external" },
            "unmatched plain seed selects external");
  assert_eq(plain_only_ext_cfg.select_network({ endpoint{ "lb.example.com", "11207" } }, true),
            std::string{ "external" },
            "unmatched TLS seed selects external even without TLS ports");
}

void
select_network_matches_without_help_from_the_external_fallback([[maybe_unused]] context& ctx)
{
  using couchbase::core::topology::endpoint;

  // Selecting "custom" requires a real seed match because the no-match fallback only returns
  // "external" or "default".
  constexpr std::string_view match_json = R"({
    "rev": 1,
    "nodesExt": [
      {
        "thisNode": true,
        "hostname": "internal-0.example.com",
        "services": { "kv": 11210, "kvSSL": 11207, "mgmt": 8091 },
        "alternateAddresses": {
          "external": { "hostname": "ext0.example.com", "ports": { "kv": 31210 } },
          "custom": {
            "hostname": "[fd63::2]",
            "ports": { "kv": 41210, "kvSSL": 41207, "mgmt": 48091 }
          }
        }
      }
    ]
  })";
  const auto match_cfg =
    couchbase::core::protocol::parse_config(match_json, "internal-0.example.com", 11210);
  assert_eq(match_cfg.select_network({ endpoint{ "ext0.example.com", "11207" } }, true),
            std::string{ "external" },
            "external hostname with an unlisted port selects external via fallback");
  assert_eq(
    match_cfg.select_network(
      { endpoint{ "dead-seed.example.com", "11210" }, endpoint{ "fd63::2", "41210" } }, false),
    std::string{ "custom" },
    "a later seed matches when the first does not");
  assert_eq(match_cfg.select_network({ endpoint{ "fd63::2", "41210" } }, false),
            std::string{ "custom" },
            "bare IPv6 seed matches a bracketed alternate host");
  assert_eq(match_cfg.select_network({ endpoint{ "fd63::2", "48091" } }, false),
            std::string{ "custom" },
            "alternate management port matches");
  assert_eq(match_cfg.select_network({ endpoint{ "fd63::2", "41207" } }, true),
            std::string{ "custom" },
            "TLS seed matches the alternate TLS port");
}

void
non_kv_nodes_in_nodes_ext_do_not_shift_vbucket_server_group_or_session_lookups(
  [[maybe_unused]] context& ctx)
{
  constexpr std::string_view json = R"({
    "revEpoch": 1,
    "rev": 5,
    "name": "default",
    "nodeLocator": "vbucket",
    "nodesExt": [
      {
        "hostname": "query-0.example.com",
        "serverGroup": "group-a",
        "nodeUUID": "query-0-uuid",
        "services": { "n1ql": 8093 }
      },
      {
        "thisNode": true,
        "hostname": "kv-0.example.com",
        "serverGroup": "group-b",
        "nodeUUID": "kv-0-uuid",
        "services": { "kv": 11210 }
      },
      {
        "hostname": "search-0.example.com",
        "serverGroup": "group-c",
        "nodeUUID": "search-0-uuid",
        "services": { "fts": 8094 }
      },
      {
        "hostname": "kv-1.example.com",
        "serverGroup": "group-d",
        "nodeUUID": "kv-1-uuid",
        "services": { "kv": 11211 }
      }
    ],
    "vBucketServerMap": {
      "numReplicas": 1,
      "vBucketMap": [[0, 1]],
      "vBucketMapForward": [[1, 2]]
    }
  })";

  const auto config = std::make_shared<configuration>(
    couchbase::core::protocol::parse_config(json, "kv-0.example.com", 11210));
  assert_eq(config->kv_node_count(), std::size_t{ 2 }, "only KV entries occupy vBucket slots");
  assert_eq(config->index_for_this_node(),
            std::size_t{ 0 },
            "thisNode KV server index ignores preceding query-only node");
  const couchbase::core::document_id id{ "default", "_default", "_default", "doc-key" };

  const auto group_a = couchbase::core::impl::effective_nodes(
    id, config, read_preference::selected_server_group, "group-a");
  assert_eq(
    group_a.size(), std::size_t{ 0 }, "query-only nodesExt[0] does not match server index 0");

  const auto group_b = couchbase::core::impl::effective_nodes(
    id, config, read_preference::selected_server_group, "group-b");
  assert_eq(group_b.size(), std::size_t{ 1 }, "vBucket server index 0 resolves to kv-0 (group-b)");
  assert_false(group_b[0].is_replica, "group-b holds the active copy");
  assert_eq(group_b[0].index, std::size_t{ 0 }, "active copy chain index is 0");

  const auto group_c = couchbase::core::impl::effective_nodes(
    id, config, read_preference::selected_server_group, "group-c");
  assert_eq(
    group_c.size(), std::size_t{ 0 }, "search-only nodesExt[2] does not match server index 1");

  const auto group_d = couchbase::core::impl::effective_nodes(
    id, config, read_preference::selected_server_group, "group-d");
  assert_eq(group_d.size(), std::size_t{ 1 }, "vBucket server index 1 resolves to kv-1 (group-d)");
  assert_true(group_d[0].is_replica, "group-d holds the first replica");
  assert_eq(group_d[0].index, std::size_t{ 1 }, "replica chain index is 1");

  const auto [nid_ec, nid] = couchbase::core::impl::resolve_node_id_from_config(
    config, "doc-key", couchbase::core::topology::transport::plain);
  assert_success(nid_ec, "resolve_node_id_from_config resolves active copy");
  assert_eq(nid.id(), std::string{ "kv-0-uuid" }, "vBucket server index 0 resolves to kv-0 UUID");

  assert_true(config->server_by_vbucket_forward(0, 0) == std::size_t{ 1 },
              "forward index 1 is within KV node count");
  assert_false(config->server_by_vbucket_forward(0, 1).has_value(),
               "forward index 2 exceeds KV node count and is rejected");

  auto oob_cfg = *config;
  oob_cfg.vbmap = configuration::vbucket_map{ { 0, 2 } };
  assert_false(oob_cfg.server_by_vbucket(0, 1).has_value(),
               "vbmap index 2 exceeds KV node count and is rejected");
  const auto oob_decision =
    couchbase::core::impl::resolve_replica_index(oob_cfg, 0, 0, /* wrap */ false);
  assert_eq(oob_decision.ec,
            couchbase::errc::key_value::replica_index_currently_unavailable,
            "replica index pointing past KV node count is treated as unavailable");

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_credentials auth{};
  auth.username = "user";
  auth.password = "pass";
  auth.allowed_sasl_mechanisms = { "PLAIN" };
  couchbase::core::cluster_options opts{};
  opts.enable_lazy_connections = true;
  auto b = std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ auth, "kv-0.example.com", 11210, opts },
    std::vector<couchbase::core::protocol::hello_feature>{},
    nullptr);
  b->update_config(*config);
  assert_true(b->connect_session(0), "slot 0 connects kv-0");
  assert_true(b->connect_session(1), "slot 1 connects kv-1");
  assert_false(b->connect_session(2), "slot 2 does not exist past KV node count");
  const auto s0 = b->unit_test_api().find_session_by_index(0);
  const auto s1 = b->unit_test_api().find_session_by_index(1);
  assert_true(s0.has_value() && s0->bootstrap_hostname() == "kv-0.example.com" &&
                s0->bootstrap_port_number() == 11210,
              "sessions_[0] targets kv-0 (group-b), matching effective_nodes()");
  assert_true(s1.has_value() && s1->bootstrap_hostname() == "kv-1.example.com" &&
                s1->bootstrap_port_number() == 11211,
              "sessions_[1] targets kv-1 (group-d), matching effective_nodes()");
  b->close();
  io.run();
}

void
nodes_ext_entries_past_nodes_array_keep_other_services_without_kv_slots(
  [[maybe_unused]] context& ctx)
{
  constexpr std::string_view json = R"({
    "revEpoch": 1,
    "rev": 7,
    "name": "default",
    "nodeLocator": "vbucket",
    "nodes": [
      { "hostname": "node1.example.com:8091" },
      { "hostname": "node2.example.com:8091" }
    ],
    "nodesExt": [
      {
        "thisNode": true,
        "hostname": "node1.example.com",
        "serverGroup": "g0",
        "services": { "kv": 11210, "kvSSL": 11207, "mgmt": 8091 }
      },
      {
        "hostname": "node2.example.com",
        "serverGroup": "g1",
        "services": { "kv": 11210, "kvSSL": 11207, "mgmt": 8091 }
      },
      {
        "hostname": "node3.example.com",
        "serverGroup": "g2",
        "services": { "kv": 11210, "kvSSL": 11207, "n1ql": 8093, "mgmt": 8091 },
        "alternateAddresses": {
          "external": {
            "hostname": "ext3.example.com",
            "ports": { "kv": 31210, "kvSSL": 31207, "n1ql": 38093 }
          }
        }
      }
    ],
    "vBucketServerMap": {
      "numReplicas": 1,
      "vBucketMap": [[0, 1], [2, 0]],
      "vBucketMapForward": [[2, 1], [0, 1]]
    }
  })";

  const auto config = std::make_shared<configuration>(
    couchbase::core::protocol::parse_config(json, "node1.example.com", 11210));
  assert_eq(config->nodes.size(), std::size_t{ 3 }, "all three nodesExt entries remain in nodes");

  const auto& evicted = config->nodes[2];
  assert_eq(evicted.services_plain.query.value_or(0),
            std::uint16_t{ 8093 },
            "evicted node keeps default query port");
  assert_eq(evicted.port_or("external", couchbase::core::service_type::query, false, 0),
            std::uint16_t{ 38093 },
            "evicted node keeps external query port");
  assert_false(evicted.services_plain.key_value.has_value(),
               "evicted node has no default plain kv port");
  assert_false(evicted.services_tls.key_value.has_value(),
               "evicted node has no default tls kv port");
  assert_eq(evicted.port_or("external", couchbase::core::service_type::key_value, false, 0),
            std::uint16_t{ 0 },
            "evicted node has no external plain kv port");
  assert_eq(evicted.port_or("external", couchbase::core::service_type::key_value, true, 0),
            std::uint16_t{ 0 },
            "evicted node has no external tls kv port");

  assert_true(config->server_by_vbucket(0, 0) == std::size_t{ 0 }, "vb 0 active is 0");
  assert_true(config->server_by_vbucket(0, 1) == std::size_t{ 1 }, "vb 0 replica is 1");
  assert_false(config->server_by_vbucket(1, 0).has_value(),
               "vb 1 active index 2 is past bounded KV node count");
  assert_false(config->server_by_vbucket_forward(0, 0).has_value(),
               "forward index 2 is past bounded KV node count");
  assert_true(config->server_by_vbucket_with_forward(0, 0) == std::size_t{ 0 },
              "out-of-range forward index falls back to vbmap");

  std::string vb1_key{};
  for (int k = 0; k < 64; ++k) {
    auto candidate = fmt::format("key-{}", k);
    if (config->map_key(candidate, 0).first == 1) {
      vb1_key = std::move(candidate);
      break;
    }
  }
  assert_false(vb1_key.empty(), "found key mapping to vBucket 1");
  const couchbase::core::document_id id{ "default", "_default", "_default", vb1_key };
  const auto g2 = couchbase::core::impl::effective_nodes(
    id, config, read_preference::selected_server_group, "g2");
  assert_eq(
    g2.size(), std::size_t{ 0 }, "evicted node past nodes bound never matches effective_nodes");
  const auto g0 = couchbase::core::impl::effective_nodes(
    id, config, read_preference::selected_server_group, "g0");
  assert_eq(g0.size(), std::size_t{ 1 }, "replica slot 0 on vBucket 1 still matches g0");

  const auto zero_port_blank =
    couchbase::core::topology::make_blank_configuration("127.0.0.1", 0, 0);
  assert_eq(zero_port_blank.kv_node_count(),
            std::size_t{ 0 },
            "port 0 does not count as an active KV service");

  constexpr std::string_view empty_nodes_json = R"({
    "rev": 8,
    "name": "default",
    "nodeLocator": "vbucket",
    "nodes": [],
    "nodesExt": [
      { "hostname": "node1.example.com", "services": { "kv": 11210, "n1ql": 8093 } }
    ],
    "vBucketServerMap": { "numReplicas": 0, "vBucketMap": [[0]] }
  })";
  const auto empty_nodes_cfg =
    couchbase::core::protocol::parse_config(empty_nodes_json, "node1.example.com", 11210);
  assert_eq(empty_nodes_cfg.kv_node_count(), std::size_t{ 0 }, "empty nodes array yields 0 KV");
  assert_eq(empty_nodes_cfg.nodes[0].services_plain.query.value_or(0),
            std::uint16_t{ 8093 },
            "empty nodes array preserves non-KV ports");
  assert_false(empty_nodes_cfg.server_by_vbucket(0, 0).has_value(),
               "empty nodes array rejects vBucket index 0");

  constexpr std::string_view null_nodes_json = R"({
    "rev": 9,
    "name": "default",
    "nodeLocator": "vbucket",
    "nodes": null,
    "nodesExt": [
      { "thisNode": true, "hostname": "node1.example.com", "services": { "kv": 11210 } }
    ],
    "vBucketServerMap": { "numReplicas": 0, "vBucketMap": [[0]] }
  })";
  const auto null_nodes_cfg =
    couchbase::core::protocol::parse_config(null_nodes_json, "node1.example.com", 11210);
  assert_eq(null_nodes_cfg.kv_node_count(), std::size_t{ 1 }, "null nodes imposes no bound");

  constexpr std::string_view longer_nodes_json = R"({
    "rev": 9,
    "name": "default",
    "nodeLocator": "vbucket",
    "nodes": [
      { "hostname": "node1.example.com:8091" },
      { "hostname": "node2.example.com:8091" },
      { "hostname": "node3.example.com:8091" }
    ],
    "nodesExt": [
      { "thisNode": true, "hostname": "node1.example.com", "services": { "kv": 11210 } }
    ],
    "vBucketServerMap": { "numReplicas": 0, "vBucketMap": [[0]] }
  })";
  const auto longer_nodes_cfg =
    couchbase::core::protocol::parse_config(longer_nodes_json, "node1.example.com", 11210);
  assert_eq(
    longer_nodes_cfg.kv_node_count(), std::size_t{ 1 }, "longer nodes array keeps all KV entries");

  // Preserve CXXCBC-1319 slot numbering when a non-KV node precedes an unreachable KV node.
  constexpr std::string_view mixed_external_json = R"({
    "revEpoch": 1,
    "rev": 10,
    "name": "default",
    "nodeLocator": "vbucket",
    "nodesExt": [
      { "hostname": "q0.internal", "serverGroup": "gq", "services": { "n1ql": 8093 } },
      { "hostname": "kv0.internal", "serverGroup": "g0", "services": { "kv": 11210 } },
      {
        "thisNode": true,
        "hostname": "kv1.internal",
        "serverGroup": "g1",
        "services": { "kv": 11210 },
        "alternateAddresses": {
          "external": { "hostname": "ext1.example.com", "ports": { "kv": 31210 } }
        }
      }
    ],
    "vBucketServerMap": { "numReplicas": 1, "vBucketMap": [[0, 1]] }
  })";
  const auto mixed_ext = std::make_shared<configuration>(
    couchbase::core::protocol::parse_config(mixed_external_json, "kv1.internal", 11210));
  assert_eq(mixed_ext->kv_node_count(), std::size_t{ 2 }, "two KV slots despite query prefix");
  assert_eq(mixed_ext->index_for_this_node(),
            std::size_t{ 1 },
            "thisNode KV-1 stays at slot 1 behind unreachable KV-0");
  assert_eq(couchbase::core::impl::effective_nodes(
              id, mixed_ext, read_preference::selected_server_group, "g0")
              .size(),
            std::size_t{ 1 },
            "slot 0 resolves to unreachable KV-0 group g0");
  assert_eq(couchbase::core::impl::effective_nodes(
              id, mixed_ext, read_preference::selected_server_group, "g1")
              .size(),
            std::size_t{ 1 },
            "slot 1 resolves to reachable KV-1 group g1");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(an_absent_vbucket_map_names_no_server), {}, timeout::instant },
      { CASE(a_vbucket_beyond_the_map_names_no_server), {}, timeout::instant },
      { CASE(a_chain_index_equal_to_the_chain_length_names_no_server), {}, timeout::instant },
      { CASE(a_chain_index_beyond_the_chain_length_names_no_server), {}, timeout::instant },
      { CASE(an_empty_chain_names_no_server), {}, timeout::instant },
      { CASE(an_unassigned_chain_slot_names_no_server), {}, timeout::instant },
      { CASE(an_assigned_chain_slot_names_its_node_index), {}, timeout::instant },
      { CASE(replica_reads_stop_at_the_end_of_a_short_vbucket_row), {}, timeout::instant },
      { CASE(a_vbucket_map_without_rows_maps_no_key), {}, timeout::instant },
      { CASE(an_alternate_address_without_a_ports_object_parses_with_the_hostname_alone),
        {},
        timeout::instant },
      { CASE(get_cluster_config_rejects_malformed_or_schema_invalid_json_without_throwing),
        {},
        timeout::instant },
      { CASE(cluster_map_change_notification_rejects_truncated_headers_and_defers_config_json),
        {},
        timeout::instant },
      { CASE(cluster_map_change_notification_parses_sixteen_and_four_byte_revision_extras),
        {},
        timeout::instant },
      { CASE(get_cluster_config_accepts_empty_success_body_as_nothing_newer),
        {},
        timeout::instant },
      { CASE(get_cluster_config_request_encodes_known_version_extras), {}, timeout::instant },
      { CASE(
          config_push_tracker_coalesces_retries_with_bounded_backoff_and_forgets_exhausted_target),
        {},
        timeout::instant },
      { CASE(parse_config_handles_null_optional_fields_legacy_nodes_and_rejects_invalid_types),
        {},
        timeout::instant },
      { CASE(bucket_bootstrap_without_this_node_stops_session_and_completes_with_error),
        {},
        timeout::fast },
      { CASE(crc32_hardware_and_software_slicing_agree_across_lengths_and_alignments),
        {},
        timeout::instant },
      { CASE(map_key_by_hash_matches_map_key_across_vbuckets_and_replicas), {}, timeout::instant },
      { CASE(parses_conversational_query_capability), {}, timeout::instant },
      { CASE(scan_config_revision_extracts_top_level_revision_and_stops_early),
        {},
        timeout::instant },
      { CASE(scan_config_revision_ignores_nested_keys_and_handles_escapes_and_buckets),
        {},
        timeout::instant },
      { CASE(scan_config_revision_rejects_malformed_and_adversarial_inputs), {}, timeout::instant },
      { CASE(node_without_alternate_address_returns_no_endpoint_on_non_default_network),
        {},
        timeout::instant },
      { CASE(select_network_matches_seed_host_and_port_and_checks_alternate_ports),
        {},
        timeout::instant },
      { CASE(select_network_matches_without_help_from_the_external_fallback),
        {},
        timeout::instant },
      { CASE(auto_selection_reports_matched_when_a_seed_node_matches), {}, timeout::instant },
      { CASE(auto_selection_reports_fallback_when_no_seed_node_matches), {}, timeout::instant },
      { CASE(the_external_fallback_does_not_claim_to_cover_every_node), {}, timeout::instant },
      { CASE(a_given_network_is_explicit_and_missing_names_are_flagged), {}, timeout::instant },
      { CASE(non_kv_nodes_in_nodes_ext_do_not_shift_vbucket_server_group_or_session_lookups),
        {},
        timeout::fast },
      { CASE(nodes_ext_entries_past_nodes_array_keep_other_services_without_kv_slots),
        {},
        timeout::instant },
    },
  };
}

} // namespace couchbase::test
