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

#include "configuration.hxx"

#include "core/impl/node_id.hxx"
#include "core/logger/logger.hxx"
#include "core/logger/redaction.hxx"
#include "core/utils/crc32.hxx"

#include <spdlog/fmt/bundled/core.h>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <limits>
#include <stdexcept>
#include <string_view>

namespace couchbase::core::topology
{
namespace
{
auto
is_default_network(const std::string& network) -> bool
{
  return network.empty() || network == "default" || network == "auto";
}

auto
port_from_map(const configuration::port_map& services,
              service_type type,
              std::uint16_t default_value) -> std::uint16_t
{
  switch (type) {
    case service_type::query:
      return services.query.value_or(default_value);

    case service_type::analytics:
      return services.analytics.value_or(default_value);

    case service_type::search:
      return services.search.value_or(default_value);

    case service_type::view:
      return services.views.value_or(default_value);

    case service_type::management:
      return services.management.value_or(default_value);

    case service_type::key_value:
      return services.key_value.value_or(default_value);

    case service_type::eventing:
      return services.eventing.value_or(default_value);
  }
  return default_value;
}

auto
strip_ipv6_brackets(std::string_view host) -> std::string_view
{
  if (host.size() > 2 && host.front() == '[' && host.back() == ']') {
    return host.substr(1, host.size() - 2);
  }
  return host;
}

auto
hosts_equal(std::string_view lhs, std::string_view rhs) -> bool
{
  const auto a = strip_ipv6_brackets(lhs);
  const auto b = strip_ipv6_brackets(rhs);
  if (a.size() != b.size()) {
    return false;
  }
  for (std::size_t i = 0; i < a.size(); ++i) {
    if (std::tolower(static_cast<unsigned char>(a[i])) !=
        std::tolower(static_cast<unsigned char>(b[i]))) {
      return false;
    }
  }
  return true;
}

auto
parse_port(std::string_view port_str) -> std::uint16_t
{
  if (port_str.empty()) {
    return 0;
  }
  std::uint32_t value = 0;
  const auto [ptr, ec] = std::from_chars(port_str.data(), port_str.data() + port_str.size(), value);
  if (ec != std::errc{} || ptr != port_str.data() + port_str.size() || value == 0 ||
      value > std::numeric_limits<std::uint16_t>::max()) {
    return 0;
  }
  return static_cast<std::uint16_t>(value);
}

struct parsed_seed {
  std::string_view host;
  std::uint16_t port;
};

auto
has_any_port(const configuration::port_map& services) -> bool
{
  return services.key_value.value_or(0) != 0 || services.management.value_or(0) != 0 ||
         services.analytics.value_or(0) != 0 || services.search.value_or(0) != 0 ||
         services.views.value_or(0) != 0 || services.query.value_or(0) != 0 ||
         services.eventing.value_or(0) != 0;
}

auto
has_any_service_ports(const std::vector<configuration::node>& nodes) -> bool
{
  return std::any_of(nodes.begin(), nodes.end(), [](const auto& n) {
    if (has_any_port(n.services_plain) || has_any_port(n.services_tls)) {
      return true;
    }
    return std::any_of(n.alt.begin(), n.alt.end(), [](const auto& entry) {
      return has_any_port(entry.second.services_plain) || has_any_port(entry.second.services_tls);
    });
  });
}

auto
seed_matches(const parsed_seed& seed,
             std::string_view host,
             const configuration::port_map& services) -> bool
{
  if (host.empty() || !hosts_equal(seed.host, host)) {
    return false;
  }
  const auto kv_port = services.key_value.value_or(0);
  const auto mgmt_port = services.management.value_or(0);
  return (kv_port != 0 && seed.port == kv_port) || (mgmt_port != 0 && seed.port == mgmt_port);
}
} // namespace

auto
configuration::node::has_address_for(const std::string& network) const -> bool
{
  if (is_default_network(network)) {
    return true;
  }
  const auto address = alt.find(network);
  return address != alt.end() && !address->second.hostname.empty();
}

auto
configuration::node::has_kv_service() const -> bool
{
  if (services_plain.key_value.value_or(0) != 0 || services_tls.key_value.value_or(0) != 0) {
    return true;
  }
  return std::any_of(alt.begin(), alt.end(), [](const auto& entry) {
    return entry.second.services_plain.key_value.value_or(0) != 0 ||
           entry.second.services_tls.key_value.value_or(0) != 0;
  });
}

auto
configuration::node::port_or(service_type type, bool is_tls, std::uint16_t default_value) const
  -> std::uint16_t
{
  return port_from_map(is_tls ? services_tls : services_plain, type, default_value);
}

auto
configuration::node::hostname_for(const std::string& network) const -> const std::string&
{
  if (is_default_network(network)) {
    return hostname;
  }
  const auto address = alt.find(network);
  if (address == alt.end() || address->second.hostname.empty()) {
    static const std::string empty_hostname{};
    return empty_hostname;
  }
  return address->second.hostname;
}

auto
configuration::node::port_or(const std::string& network,
                             service_type type,
                             bool is_tls,
                             std::uint16_t default_value) const -> std::uint16_t
{
  if (is_default_network(network)) {
    return port_or(type, is_tls, default_value);
  }
  const auto address = alt.find(network);
  if (address == alt.end() || address->second.hostname.empty()) {
    return default_value;
  }
  return port_from_map(
    is_tls ? address->second.services_tls : address->second.services_plain, type, default_value);
}

auto
configuration::node::endpoint(const std::string& network, service_type type, bool is_tls) const
  -> std::optional<std::string>
{
  const auto& host = hostname_for(network);
  if (host.empty()) {
    return {};
  }
  const auto p = port_or(network, type, is_tls, 0);
  if (p == 0) {
    return {};
  }
  return fmt::format("{}:{}", host, p);
}

auto
configuration::node::effective_node_id(transport t) const -> couchbase::node_id
{
  const bool is_tls = (t == transport::tls);
  return internal_node_id::build(node_uuid, hostname, port_or(service_type::key_value, is_tls, 0));
}

auto
configuration::effective_node_ids(transport t) const -> std::vector<couchbase::node_id>
{
  const bool is_tls = (t == transport::tls);
  std::vector<couchbase::node_id> result;
  result.reserve(nodes.size());
  for (const auto& n : nodes) {
    if (n.port_or(service_type::key_value, is_tls, 0) == 0) {
      continue;
    }
    result.push_back(n.effective_node_id(t));
  }
  return result;
}

auto
configuration::has_address_for(const std::string& network) const -> bool
{
  if (is_default_network(network)) {
    return true;
  }
  return std::any_of(nodes.begin(), nodes.end(), [&network](const auto& n) {
    return n.has_address_for(network);
  });
}

auto
configuration::has_endpoint_for(const std::string& network, service_type type, bool is_tls) const
  -> bool
{
  if (is_default_network(network)) {
    return true;
  }
  return std::any_of(nodes.begin(), nodes.end(), [&](const auto& n) {
    return n.has_address_for(network) && n.port_or(network, type, is_tls, 0) != 0;
  });
}

auto
configuration::network_names() const -> std::set<std::string>
{
  std::set<std::string> names{ "default" };
  for (const auto& n : nodes) {
    for (const auto& [name, addr] : n.alt) {
      if (!addr.hostname.empty()) {
        names.insert(name);
      }
    }
  }
  return names;
}

auto
configuration::has_node(const std::string& network,
                        service_type type,
                        bool is_tls,
                        const std::string& hostname,
                        const std::string& port) const -> bool
{
  const auto port_number = parse_port(port);
  if (port_number == 0) {
    return false;
  }
  return std::any_of(nodes.begin(), nodes.end(), [&](const auto& n) {
    return n.has_address_for(network) && n.hostname_for(network) == hostname &&
           n.port_or(network, type, is_tls, 0) == port_number;
  });
}

auto
configuration::select_network(const std::vector<endpoint>& seeds, bool is_tls) const -> std::string
{
  return select_network("auto", seeds, is_tls).network;
}

auto
configuration::select_network(const std::string& setting,
                              const std::vector<endpoint>& seeds,
                              bool is_tls) const -> network_selection
{
  const auto names = network_names();
  const auto choose = [&](std::string network, network_selection_reason reason) {
    return network_selection{
      std::move(network), setting.empty() ? "auto" : setting, reason, { names.begin(), names.end() }
    };
  };

  if (!setting.empty() && setting != "auto") {
    return choose(setting,
                  has_address_for(setting) ? network_selection_reason::explicit_name
                                           : network_selection_reason::not_in_config);
  }

  std::vector<parsed_seed> parsed_seeds;
  parsed_seeds.reserve(seeds.size());
  for (const auto& [host, port_str] : seeds) {
    if (const auto port = parse_port(port_str); !host.empty() && port != 0) {
      parsed_seeds.push_back({ host, port });
    }
  }

  for (const auto& seed : parsed_seeds) {
    for (const auto& n : nodes) {
      if (seed_matches(seed, n.hostname, is_tls ? n.services_tls : n.services_plain)) {
        return choose("default", network_selection_reason::matched);
      }
      for (const auto& [name, addr] : n.alt) {
        if (addr.hostname.empty()) {
          continue;
        }
        if (seed_matches(seed, addr.hostname, is_tls ? addr.services_tls : addr.services_plain)) {
          return choose(name, network_selection_reason::matched);
        }
      }
    }
  }

  // Select "external" when any node advertises it and no seed matched.
  if (has_address_for("external")) {
    return choose("external", network_selection_reason::fallback);
  }

  return choose("default", network_selection_reason::fallback);
}

void
log_network_selection(std::string_view log_prefix, const network_selection& selection)
{
  // "auto" is a constant, so it stays readable in a redacted log.
  const auto setting = selection.setting == "auto"
                         ? selection.setting
                         : fmt::format("{}", logger::system_data(selection.setting));
  if (selection.is_warning()) {
    CB_LOG_WARNING("{} Using the cluster's \"{}\" addresses to connect (network={}): no addresses "
                   "named \"{}\" are in the config.  Available: {}",
                   log_prefix,
                   logger::system_data(selection.network),
                   setting,
                   logger::system_data(selection.network),
                   logger::system_data_list(selection.available, logger::list_entries::quoted));
    return;
  }
  std::string_view reason;
  switch (selection.reason) {
    case network_selection_reason::matched:
      reason = "a seed node matched one of them";
      break;
    case network_selection_reason::fallback:
      reason = selection.network == "default"
                 ? "no seed node matched any address, so using the default"
                 : "no seed node matched any address, so using the alternate addresses";
      break;
    case network_selection_reason::explicit_name:
    case network_selection_reason::not_in_config:
      reason = "the network was named in the cluster options";
      break;
  }
  CB_LOG_INFO("{} Using the cluster's \"{}\" addresses to connect (network={}): {}.  Available: {}",
              log_prefix,
              logger::system_data(selection.network),
              setting,
              reason,
              logger::system_data_list(selection.available, logger::list_entries::quoted));
}

auto
configuration::rev_str() const -> std::string
{
  if (epoch) {
    return fmt::format("{}:{}", epoch.value(), rev.value_or(0));
  }
  return rev ? fmt::format("{}", *rev) : "(none)";
}

auto
configuration::index_for_this_node() const -> std::size_t
{
  const auto kv_nodes = kv_node_count();
  for (std::size_t kv_index = 0; kv_index < kv_nodes; ++kv_index) {
    if (const auto* n = kv_node_by_server_index(kv_index); n != nullptr && n->this_node) {
      return kv_index;
    }
  }
  throw std::runtime_error("no nodes marked as this_node");
}

void
configuration::rebuild_kv_node_indices()
{
  std::vector<std::size_t> indices;
  indices.reserve(nodes.size());
  for (std::size_t i = 0; i < nodes.size(); ++i) {
    if (nodes[i].has_kv_service()) {
      indices.push_back(i);
    }
  }
  kv_node_indices = std::move(indices);
}

auto
configuration::kv_node_count() const -> std::size_t
{
  if (kv_node_indices.has_value()) {
    return kv_node_indices->size();
  }
  if (nodes.empty()) {
    return 0;
  }
  if (!has_any_service_ports(nodes)) {
    return nodes.size();
  }
  return static_cast<std::size_t>(std::count_if(nodes.begin(), nodes.end(), [](const auto& n) {
    return n.has_kv_service();
  }));
}

auto
configuration::kv_node_by_server_index(std::size_t server_index) const -> const configuration::node*
{
  if (kv_node_indices.has_value()) {
    if (server_index < kv_node_indices->size()) {
      const auto node_idx = (*kv_node_indices)[server_index];
      if (node_idx < nodes.size()) {
        return &nodes[node_idx];
      }
    }
    return nullptr;
  }
  if (nodes.empty()) {
    return nullptr;
  }
  if (!has_any_service_ports(nodes)) {
    return server_index < nodes.size() ? &nodes[server_index] : nullptr;
  }
  std::size_t kv_index{ 0 };
  for (const auto& n : nodes) {
    if (!n.has_kv_service()) {
      continue;
    }
    if (kv_index == server_index) {
      return &n;
    }
    ++kv_index;
  }
  return nullptr;
}

auto
configuration::server_by_vbucket_forward(std::uint16_t vbucket, std::size_t index) const
  -> std::optional<std::size_t>
{
  if (!vbmap_forward.has_value() || vbucket >= vbmap_forward->size()) {
    return {};
  }
  const auto& chain = vbmap_forward->at(vbucket);
  if (index >= chain.size()) {
    return {};
  }
  if (const auto server_index = chain[index];
      server_index >= 0 && static_cast<std::size_t>(server_index) < kv_node_count()) {
    return static_cast<std::size_t>(server_index);
  }
  return {};
}

auto
configuration::server_by_vbucket_with_forward(std::uint16_t vbucket, std::size_t index) const
  -> std::optional<std::size_t>
{
  if (const auto forward = server_by_vbucket_forward(vbucket, index); forward.has_value()) {
    return forward;
  }
  return server_by_vbucket(vbucket, index);
}

auto
configuration::server_by_vbucket(std::uint16_t vbucket, std::size_t index) const
  -> std::optional<std::size_t>
{
  if (!vbmap.has_value() || vbucket >= vbmap->size()) {
    return {};
  }
  // A chain row may be shorter than num_replicas + 1: the server publishes the
  // new replica count as soon as the bucket is reconfigured, while the vbucket
  // map keeps its old width until the rebalance that places the replicas.
  // Callers derive the index from num_replicas, so a surplus index must read as
  // "no server" rather than past the end of the row.
  const auto& chain = vbmap->at(vbucket);
  if (index >= chain.size()) {
    return {};
  }
  if (auto server_index = chain[index]; server_index >= 0) {
    const auto idx = static_cast<std::size_t>(server_index);
    if ((kv_node_indices.has_value() || !nodes.empty()) && idx >= kv_node_count()) {
      return {};
    }
    return idx;
  }
  return {};
}

auto
configuration::map_key_by_hash(std::uint32_t crc, std::size_t index) const
  -> std::pair<std::uint16_t, std::optional<std::size_t>>
{
  // The number of vbuckets comes from the map itself, so a map without rows
  // cannot be asked which vbucket a key belongs to.
  if (!vbmap.has_value() || vbmap->empty()) {
    return { 0, {} };
  }
  auto vbucket = static_cast<std::uint16_t>(crc % vbmap->size());
  return { vbucket, server_by_vbucket(vbucket, index) };
}

auto
configuration::map_key_by_hash_with_forward(std::uint32_t crc, std::size_t index) const
  -> std::pair<std::uint16_t, std::optional<std::size_t>>
{
  if (!vbmap.has_value() || vbmap->empty()) {
    return { 0, {} };
  }
  auto vbucket = static_cast<std::uint16_t>(crc % vbmap->size());
  return { vbucket, server_by_vbucket_with_forward(vbucket, index) };
}

auto
configuration::map_key(const std::string& key, std::size_t index) const
  -> std::pair<std::uint16_t, std::optional<std::size_t>>
{
  if (!vbmap.has_value() || vbmap->empty()) {
    return { 0, {} };
  }
  const std::uint32_t crc = utils::hash_crc32(key.data(), key.size());
  return map_key_by_hash(crc, index);
}

auto
configuration::map_key(const std::vector<std::byte>& key, std::size_t index) const
  -> std::pair<std::uint16_t, std::optional<std::size_t>>
{
  if (!vbmap.has_value() || vbmap->empty()) {
    return { 0, {} };
  }
  const std::uint32_t crc = utils::hash_crc32(key.data(), key.size());
  return map_key_by_hash(crc, index);
}

auto
configuration::map_key_with_forward(const std::string& key, std::size_t index) const
  -> std::pair<std::uint16_t, std::optional<std::size_t>>
{
  if (!vbmap.has_value() || vbmap->empty()) {
    return { 0, {} };
  }
  const std::uint32_t crc = utils::hash_crc32(key.data(), key.size());
  return map_key_by_hash_with_forward(crc, index);
}

auto
configuration::map_key_with_forward(const std::vector<std::byte>& key, std::size_t index) const
  -> std::pair<std::uint16_t, std::optional<std::size_t>>
{
  if (!vbmap.has_value() || vbmap->empty()) {
    return { 0, {} };
  }
  const std::uint32_t crc = utils::hash_crc32(key.data(), key.size());
  return map_key_by_hash_with_forward(crc, index);
}

auto
make_blank_configuration(const std::string& hostname,
                         std::uint16_t plain_port,
                         std::uint16_t tls_port) -> configuration
{
  configuration result;
  result.id = couchbase::core::uuid::random();
  result.epoch = 0;
  result.rev = 0;
  result.nodes.resize(1);
  result.nodes[0].hostname = hostname;
  result.nodes[0].this_node = true;
  result.nodes[0].services_plain.key_value = plain_port;
  result.nodes[0].services_tls.key_value = tls_port;
  result.rebuild_kv_node_indices();
  return result;
}

auto
make_blank_configuration(const std::vector<std::pair<std::string, std::string>>& endpoints,
                         bool use_tls,
                         bool force) -> configuration
{
  configuration result;
  result.force = force;
  result.id = couchbase::core::uuid::random();
  result.epoch = 0;
  result.rev = 0;
  result.nodes.reserve(endpoints.size());
  std::size_t idx{ 0 };
  for (const auto& [hostname, port] : endpoints) {
    configuration::node node{ false, idx++, hostname };
    if (use_tls) {
      node.services_tls.key_value = static_cast<std::uint16_t>(std::stol(port));
    } else {
      node.services_plain.key_value = static_cast<std::uint16_t>(std::stol(port));
    }
    result.nodes.emplace_back(node);
  }
  result.rebuild_kv_node_indices();
  return result;
}
} // namespace couchbase::core::topology
