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
#include "core/service_type_fmt.hxx"
#include "core/utils/crc32.hxx"

#include <gsl/narrow>

#include <algorithm>
#include <set>
#include <stdexcept>

namespace couchbase::core::topology
{
auto
configuration::node::port_or(service_type type, bool is_tls, std::uint16_t default_value) const
  -> std::uint16_t
{
  if (is_tls) {
    switch (type) {
      case service_type::query:
        return services_tls.query.value_or(default_value);

      case service_type::analytics:
        return services_tls.analytics.value_or(default_value);

      case service_type::search:
        return services_tls.search.value_or(default_value);

      case service_type::view:
        return services_tls.views.value_or(default_value);

      case service_type::management:
        return services_tls.management.value_or(default_value);

      case service_type::key_value:
        return services_tls.key_value.value_or(default_value);

      case service_type::eventing:
        return services_tls.eventing.value_or(default_value);
    }
  }
  switch (type) {
    case service_type::query:
      return services_plain.query.value_or(default_value);

    case service_type::analytics:
      return services_plain.analytics.value_or(default_value);

    case service_type::search:
      return services_plain.search.value_or(default_value);

    case service_type::view:
      return services_plain.views.value_or(default_value);

    case service_type::management:
      return services_plain.management.value_or(default_value);

    case service_type::key_value:
      return services_plain.key_value.value_or(default_value);

    case service_type::eventing:
      return services_plain.eventing.value_or(default_value);
  }
  return default_value;
}

auto
configuration::node::hostname_for(const std::string& network) const -> const std::string&
{
  if (network == "default") {
    return hostname;
  }
  const auto& address = alt.find(network);
  if (address == alt.end()) {
    CB_LOG_DEBUG(R"(requested network "{}" is not found, fallback to "default" host)", network);
    return hostname;
  }
  return address->second.hostname;
}

auto
configuration::node::port_or(const std::string& network,
                             service_type type,
                             bool is_tls,
                             std::uint16_t default_value) const -> std::uint16_t
{
  if (network == "default") {
    return port_or(type, is_tls, default_value);
  }
  const auto& address = alt.find(network);
  if (address == alt.end()) {
    CB_LOG_DEBUG(R"(requested network "{}" is not found, fallback to "default" port of {} service)",
                 network,
                 type);
    return port_or(type, is_tls, default_value);
  }
  const auto fallback = port_or(type, is_tls, default_value);
  if (is_tls) {
    switch (type) {
      case service_type::query:
        return address->second.services_tls.query.value_or(fallback);

      case service_type::analytics:
        return address->second.services_tls.analytics.value_or(fallback);

      case service_type::search:
        return address->second.services_tls.search.value_or(fallback);

      case service_type::view:
        return address->second.services_tls.views.value_or(fallback);

      case service_type::management:
        return address->second.services_tls.management.value_or(fallback);

      case service_type::key_value:
        return address->second.services_tls.key_value.value_or(fallback);

      case service_type::eventing:
        return address->second.services_tls.eventing.value_or(fallback);
    }
  }
  switch (type) {
    case service_type::query:
      return address->second.services_plain.query.value_or(fallback);

    case service_type::analytics:
      return address->second.services_plain.analytics.value_or(fallback);

    case service_type::search:
      return address->second.services_plain.search.value_or(fallback);

    case service_type::view:
      return address->second.services_plain.views.value_or(fallback);

    case service_type::management:
      return address->second.services_plain.management.value_or(fallback);

    case service_type::key_value:
      return address->second.services_plain.key_value.value_or(fallback);

    case service_type::eventing:
      return address->second.services_plain.eventing.value_or(fallback);
  }
  return fallback;
}

auto
configuration::node::endpoint(const std::string& network, service_type type, bool is_tls) const
  -> std::optional<std::string>
{
  auto p = port_or(network, type, is_tls, 0);
  if (p == 0) {
    return {};
  }
  return fmt::format("{}:{}", hostname_for(network), p);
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
configuration::has_node(const std::string& network,
                        service_type type,
                        bool is_tls,
                        const std::string& hostname,
                        const std::string& port) const -> bool
{
  std::uint16_t port_number{ 0 };
  try {
    port_number = gsl::narrow_cast<std::uint16_t>(std::stoul(port, nullptr, 10));
  } catch (const std::invalid_argument&) {
    return false;
  } catch (const std::out_of_range&) {
    return false;
  }
  return std::any_of(nodes.begin(), nodes.end(), [&](const auto& n) {
    return n.hostname_for(network) == hostname &&
           n.port_or(network, type, is_tls, 0) == port_number;
  });
}

namespace
{
struct evanescent_config {
  std::vector<std::pair<std::string, std::uint16_t>> kv_plain_endpoints;
  std::vector<std::pair<std::string, std::uint16_t>> kv_tls_endpoints;
  std::vector<std::pair<std::string, std::uint16_t>> mgmt_plain_endpoints;
  std::vector<std::pair<std::string, std::uint16_t>> mgmt_tls_endpoints;

  [[nodiscard]] auto is_valid() const -> bool
  {
    if (!kv_tls_endpoints.empty() && !mgmt_tls_endpoints.empty()) {
      return true;
    }
    if (!kv_plain_endpoints.empty() && !mgmt_plain_endpoints.empty()) {
      return true;
    }
    return false;
  }
};
} // namespace

auto
configuration::available_networks() const -> std::vector<std::string>
{
  std::set<std::string> names{ "default" };
  for (const auto& n : nodes) {
    for (const auto& [name, address] : n.alt) {
      names.insert(name);
    }
  }
  return { names.begin(), names.end() };
}

auto
configuration::select_network(const std::string& setting,
                              const std::string& bootstrap_hostname) const -> network_selection
{
  auto available = available_networks();
  const auto choose = [&](std::string network, network_selection_reason reason) {
    return network_selection{ std::move(network), setting, reason, available };
  };

  if (setting != "auto") {
    return choose(setting,
                  std::find(available.begin(), available.end(), setting) != available.end()
                    ? network_selection_reason::explicit_name
                    : network_selection_reason::not_in_config);
  }

  evanescent_config alt_conf;

  for (const auto& n : nodes) {
    if (n.hostname == bootstrap_hostname) {
      return choose("default", network_selection_reason::matched);
    }
    if (auto network = n.alt.find("external"); network != n.alt.end()) {
      if (network->second.hostname == bootstrap_hostname) {
        // we have a match with bootstrap host, external network is definitely usable
        return choose("external", network_selection_reason::matched);
      }

      // try to build endpoints for temporary config
      if (auto port = n.services_plain.key_value; port) {
        alt_conf.kv_plain_endpoints.emplace_back(network->second.hostname, *port);
      }
      if (auto port = n.services_tls.key_value; port) {
        alt_conf.kv_tls_endpoints.emplace_back(network->second.hostname, *port);
      }
      if (auto port = n.services_plain.management; port) {
        alt_conf.mgmt_plain_endpoints.emplace_back(network->second.hostname, *port);
      }
      if (auto port = n.services_tls.management; port) {
        alt_conf.mgmt_tls_endpoints.emplace_back(network->second.hostname, *port);
      }
    }
  }

  // check if external network allow us to use the cluster regardless bootstrap_hostname
  if (alt_conf.is_valid()) {
    return choose("external", network_selection_reason::fallback);
  }

  return choose("default", network_selection_reason::fallback);
}

auto
network_selection::message() const -> std::string
{
  std::string why;
  switch (reason) {
    case network_selection_reason::matched:
      why = "a seed node matched one of them";
      break;
    case network_selection_reason::fallback:
      why = network == "default" ? "no seed node matched any address, so using the default"
                                 : "no seed node matched any address, so using the alternate "
                                   "addresses that cover every node";
      break;
    case network_selection_reason::explicit_name:
      why = "the network was named in the cluster options";
      break;
    case network_selection_reason::not_in_config:
      why = fmt::format("no addresses named \"{}\" are in the config", network);
      break;
  }
  std::string names;
  for (const auto& name : available) {
    names += fmt::format("{}\"{}\"", names.empty() ? "" : ", ", name);
  }
  return fmt::format("Using the cluster's \"{}\" addresses to connect (network={}): {}.  "
                     "Available: {}",
                     network,
                     setting,
                     why,
                     names);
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
  for (const auto& n : nodes) {
    if (n.this_node) {
      return n.index;
    }
  }
  throw std::runtime_error("no nodes marked as this_node");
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
      server_index >= 0 && static_cast<std::size_t>(server_index) < nodes.size()) {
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
    return static_cast<std::size_t>(server_index);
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
  return result;
}
} // namespace couchbase::core::topology
