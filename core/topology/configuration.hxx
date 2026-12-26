/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-2021 Couchbase, Inc.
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

#include "capabilities.hxx"
#include "core/platform/uuid.h"
#include "core/service_type.hxx"

#include <couchbase/node_id.hxx>

#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace couchbase::core::topology
{

/**
 * Selects which side of the (plain, TLS) port pair to use when deriving a
 * node identity from a topology snapshot.
 *
 * Internal-only strong type: a bare @c bool here is bug-bait because the same
 * flag flows through 6+ layers from origin() into effective_node_id() and a
 * silent sign flip would corrupt the pre-8.0 fallback hash without any
 * compile-time warning.
 */
enum class transport {
  plain,
  tls,
};

using endpoint = std::pair<std::string, std::string>;

enum class network_selection_reason {
  /** "auto": a seed node matched an address of the selected network. */
  matched,
  /** "auto": no seed node matched, the fallback rule chose. */
  fallback,
  /** The user gave a network name, and the config has it. */
  explicit_name,
  /** The user gave a network name that the config has no addresses for. */
  not_in_config,
};

struct network_selection {
  std::string network;
  std::string setting; // never empty: an empty option reads as "auto"
  network_selection_reason reason{};
  std::vector<std::string> available;

  [[nodiscard]] auto is_warning() const -> bool
  {
    return reason == network_selection_reason::not_in_config;
  }
};

/** Logs the network, the setting, the reason and the available networks, each name tagged. */
void
log_network_selection(std::string_view log_prefix, const network_selection& selection);

/** Where a received config came from, kept for the line that logs its acceptance. */
struct config_source {
  /** address and port of the node that sent the config */
  std::string node{};
  /** true for a cluster_map_change_notification, false for a response */
  bool pushed{ false };
  /** the config as received */
  std::string raw{};
};

struct configuration {
  enum class node_locator_type {
    unknown,
    vbucket,
    ketama,
  };

  struct port_map {
    std::optional<std::uint16_t> key_value{};
    std::optional<std::uint16_t> management{};
    std::optional<std::uint16_t> analytics{};
    std::optional<std::uint16_t> search{};
    std::optional<std::uint16_t> views{};
    std::optional<std::uint16_t> query{};
    std::optional<std::uint16_t> eventing{};

    auto operator==(const port_map& other) const -> bool
    {
      return key_value == other.key_value && management == other.management &&
             analytics == other.analytics && search == other.search && views == other.views &&
             query == other.query && eventing == other.eventing;
    }

    auto operator!=(const port_map& other) const -> bool
    {
      return !(*this == other);
    }
  };

  struct alternate_address {
    std::string name{};
    std::string hostname{};
    /** hostname as sent by the server, before "$HOST" is replaced by the sender's address */
    std::string raw_hostname{};
    port_map services_plain{};
    port_map services_tls{};
    /** every integer entry of "ports", including services the SDK does not use */
    std::map<std::string, std::int64_t> raw_ports{};

    auto operator==(const alternate_address& other) const -> bool
    {
      return name == other.name && hostname == other.hostname &&
             services_plain == other.services_plain && services_tls == other.services_tls;
    }

    auto operator!=(const alternate_address& other) const -> bool
    {
      return !(*this == other);
    }
  };

  struct node {
    bool this_node{ false };
    size_t index{};
    std::string hostname{};
    /** hostname as sent by the server, before "$HOST" is replaced by the sender's address */
    std::string raw_hostname{};
    port_map services_plain{};
    port_map services_tls{};
    /** every integer entry of "services", including services the SDK does not use */
    std::map<std::string, std::int64_t> raw_ports{};
    std::map<std::string, alternate_address> alt{};
    std::string server_group{};
    std::optional<std::string> app_telemetry_path{};
    std::string node_uuid{};

    auto operator==(const node& other) const -> bool
    {
      return hostname == other.hostname &&
             services_plain.key_value == other.services_plain.key_value &&
             services_tls.key_value == other.services_tls.key_value && alt == other.alt;
    }

    auto operator!=(const node& other) const -> bool
    {
      return !(*this == other);
    }

    [[nodiscard]] auto has_address_for(const std::string& network) const -> bool;

    [[nodiscard]] auto has_kv_service() const -> bool;

    [[nodiscard]] auto port_or(service_type type, bool is_tls, std::uint16_t default_value) const
      -> std::uint16_t;

    [[nodiscard]] auto port_or(const std::string& network,
                               service_type type,
                               bool is_tls,
                               std::uint16_t default_value) const -> std::uint16_t;

    [[nodiscard]] auto hostname_for(const std::string& network) const -> const std::string&;

    [[nodiscard]] auto endpoint(const std::string& network, service_type type, bool is_tls) const
      -> std::optional<std::string>;

    /**
     * Returns a node_id built from this node's UUID (when available on
     * Server 8.0.1+) with fallback to a deterministic hash of hostname +
     * KV port for older servers.
     *
     * The KV port selected mirrors what mcbp_session uses for the same node
     * (TLS port when @p t is @c transport::tls, plain port otherwise),
     * ensuring that the node_id surfaced on the request side via
     * collection::node_id_for matches the node_id attached to results and
     * errors.
     *
     * Returns a default-constructed (falsy) @c node_id when this node does
     * not expose a KV port for the requested transport — the contract that
     * "falsy = unknown / not identifiable" is enforced by
     * @c internal_node_id::build for the empty case.
     */
    [[nodiscard]] auto effective_node_id(transport t) const -> couchbase::node_id;
  };

  [[nodiscard]] auto select_network(const std::vector<endpoint>& seeds, bool is_tls) const
    -> std::string;

  /**
   * Selects the network for @p setting, which is "auto" or a network name given by the user.
   * "auto" picks the network from the first of @p seeds that matches a node address; a name is
   * taken as given, even when no node carries addresses for it.
   */
  [[nodiscard]] auto select_network(const std::string& setting,
                                    const std::vector<endpoint>& seeds,
                                    bool is_tls) const -> network_selection;

  [[nodiscard]] auto has_address_for(const std::string& network) const -> bool;

  [[nodiscard]] auto has_endpoint_for(const std::string& network,
                                      service_type type,
                                      bool is_tls) const -> bool;

  [[nodiscard]] auto network_names() const -> std::set<std::string>;

  /**
   * Returns one node_id per cluster node that currently serves the
   * key-value service over the requested transport. Nodes that do not
   * expose a KV port for @p t are filtered out — without a KV port the
   * fallback hash would be derived from a meaningless port=0 and could
   * collide with a sibling node that is also missing its KV port.
   *
   * The returned vector preserves topology order; callers that want a
   * set semantic should hash the entries themselves (couchbase::node_id
   * is hashable). Topology nodes are unique by construction, so no
   * dedup is performed here.
   */
  [[nodiscard]] auto effective_node_ids(transport t) const -> std::vector<couchbase::node_id>;

  using vbucket_map = typename std::vector<std::vector<std::int16_t>>;

  std::optional<std::int64_t> epoch{};
  std::optional<std::int64_t> rev{};
  couchbase::core::uuid::uuid_t id{};
  std::optional<std::uint32_t> num_replicas{};
  std::vector<node> nodes{};
  // Maps each vBucketMap server index to its index in nodes.
  // Populated by rebuild_kv_node_indices(); absent on unbuilt configs.
  std::optional<std::vector<std::size_t>> kv_node_indices{};
  std::optional<std::string> uuid{};
  std::optional<std::string> bucket{};
  std::optional<std::string> bucket_type{};
  std::optional<vbucket_map> vbmap{};
  std::optional<vbucket_map> vbmap_forward{};
  std::optional<std::uint64_t> collections_manifest_uid{};
  configuration_capabilities capabilities{};
  node_locator_type node_locator{ node_locator_type::unknown };
  std::optional<std::string> cluster_name{};
  std::optional<std::string> cluster_uuid{};
  std::optional<std::string> prod{};
  bool force{ false };
  /** null for a config built in code */
  std::shared_ptr<const config_source> source{};

  struct revision_id {
    std::optional<std::int64_t> epoch{};
    std::optional<std::int64_t> rev{};

    auto operator==(const revision_id& other) const noexcept -> bool
    {
      return epoch.value_or(0) == other.epoch.value_or(0) && rev == other.rev;
    }

    auto operator!=(const revision_id& other) const noexcept -> bool
    {
      return !(*this == other);
    }

    auto operator<(const revision_id& other) const noexcept -> bool
    {
      const auto lhs_epoch = epoch.value_or(0);
      const auto rhs_epoch = other.epoch.value_or(0);
      return lhs_epoch < rhs_epoch || (lhs_epoch == rhs_epoch && rev < other.rev);
    }
  };

  [[nodiscard]] auto revision() const noexcept -> revision_id
  {
    return { epoch, rev };
  }

  // Tracks the highest accepted (epoch, rev) for a cluster-wide listener.
  // ns_server derives bucket and GCCCP revisions from one global counter; force resets it.
  class revision_tracker
  {
  public:
    auto accept(const configuration& cfg) -> bool
    {
      const auto incoming = cfg.revision();
      if (cfg.force) {
        watermark_ = incoming;
        return true;
      }
      if (watermark_.has_value() && !(*watermark_ < incoming)) {
        return false;
      }
      watermark_ = incoming;
      return true;
    }

  private:
    std::optional<revision_id> watermark_{};
  };

  auto operator==(const configuration& other) const -> bool
  {
    return revision() == other.revision();
  }

  auto operator<(const configuration& other) const -> bool
  {
    return revision() < other.revision();
  }

  auto operator>(const configuration& other) const -> bool
  {
    return other < *this;
  }

  // revision_text() of the revision, or "(none)" when there is none.
  [[nodiscard]] auto rev_str() const -> std::string;

  [[nodiscard]] auto index_for_this_node() const -> std::size_t;
  void rebuild_kv_node_indices();
  [[nodiscard]] auto kv_node_count() const -> std::size_t;
  [[nodiscard]] auto kv_node_by_server_index(std::size_t server_index) const -> const node*;
  [[nodiscard]] auto has_node(const std::string& network,
                              service_type type,
                              bool is_tls,
                              const std::string& hostname,
                              const std::string& port) const -> bool;

  auto map_key(const std::string& key, std::size_t index) const
    -> std::pair<std::uint16_t, std::optional<std::size_t>>;
  auto map_key(const std::vector<std::byte>& key, std::size_t index) const
    -> std::pair<std::uint16_t, std::optional<std::size_t>>;
  auto map_key_by_hash(std::uint32_t crc, std::size_t index) const
    -> std::pair<std::uint16_t, std::optional<std::size_t>>;
  auto map_key_with_forward(const std::string& key, std::size_t index) const
    -> std::pair<std::uint16_t, std::optional<std::size_t>>;
  auto map_key_with_forward(const std::vector<std::byte>& key, std::size_t index) const
    -> std::pair<std::uint16_t, std::optional<std::size_t>>;
  auto map_key_by_hash_with_forward(std::uint32_t crc, std::size_t index) const
    -> std::pair<std::uint16_t, std::optional<std::size_t>>;

  auto server_by_vbucket(std::uint16_t vbucket, std::size_t index) const
    -> std::optional<std::size_t>;
  auto server_by_vbucket_forward(std::uint16_t vbucket, std::size_t index) const
    -> std::optional<std::size_t>;
  auto server_by_vbucket_with_forward(std::uint16_t vbucket, std::size_t index) const
    -> std::optional<std::size_t>;
};

auto
make_blank_configuration(const std::string& hostname,
                         std::uint16_t plain_port,
                         std::uint16_t tls_port) -> configuration;

auto
make_blank_configuration(const std::vector<endpoint>& endpoints, bool use_tls, bool force = false)
  -> configuration;
} // namespace couchbase::core::topology
