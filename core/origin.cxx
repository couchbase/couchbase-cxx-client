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

#include "origin.hxx"

#include "core/capella.hxx"
#include "core/io/streams.hxx"
#include "core/protostellar/tls_version.hxx"
#include "core/utils/connection_string.hxx"
#include "core/utils/url_codec.hxx"
#include "topology/configuration.hxx"

#include <spdlog/fmt/chrono.h>
#include <spdlog/fmt/fmt.h>

#include <tao/json.hpp>

#include <algorithm>
#include <cmath>
#include <iterator>
#include <mutex>
#include <random>
#include <string>
#include <string_view>
#include <utility>

namespace tao::json
{

template<>
struct traits<std::chrono::milliseconds> {
  template<template<typename...> class Traits>
  static void assign(tao::json::basic_value<Traits>& v, const std::chrono::milliseconds& o)
  {
    v = fmt::format("{}", o);
  }
};

template<>
struct traits<std::chrono::nanoseconds> {
  template<template<typename...> class Traits>
  static void assign(tao::json::basic_value<Traits>& v, const std::chrono::nanoseconds& o)
  {
    v = fmt::format("{}", o);
  }
};

template<>
struct traits<couchbase::core::tls_verify_mode> {
  template<template<typename...> class Traits>
  static void assign(tao::json::basic_value<Traits>& v, const couchbase::core::tls_verify_mode& o)
  {
    switch (o) {
      case couchbase::core::tls_verify_mode::none:
        v = "none";
        break;
      case couchbase::core::tls_verify_mode::peer:
        v = "peer";
        break;
    }
  }
};

template<>
struct traits<couchbase::core::io::ip_protocol> {
  template<template<typename...> class Traits>
  static void assign(tao::json::basic_value<Traits>& v, const couchbase::core::io::ip_protocol& o)
  {
    switch (o) {
      case couchbase::core::io::ip_protocol::any:
        v = "any";
        break;
      case couchbase::core::io::ip_protocol::force_ipv4:
        v = "force_ipv4";
        break;
      case couchbase::core::io::ip_protocol::force_ipv6:
        v = "force_ipv6";
        break;
    }
  }
};

template<>
struct traits<couchbase::core::io::dns::dns_config> {
  template<template<typename...> class Traits>
  static void assign(tao::json::basic_value<Traits>& v,
                     const couchbase::core::io::dns::dns_config& o)
  {
    v = {
      { "port", o.port() },
      { "nameserver", o.nameserver() },
      { "timeout", o.timeout() },
    };
  }
};

template<>
struct traits<couchbase::core::orphan_reporter_options> {
  template<template<typename...> class Traits>
  static void assign(tao::json::basic_value<Traits>& v,
                     const couchbase::core::orphan_reporter_options& o)
  {
    v = {
      { "emit_interval", o.emit_interval },
      { "sample_size", o.sample_size },
    };
  }
};

template<>
struct traits<couchbase::periodic_stats_options::built> {
  template<template<typename...> class Traits>
  static void assign(tao::json::basic_value<Traits>& v,
                     const couchbase::periodic_stats_options::built& o)
  {
    v = {
      { "interval", o.interval },
      { "sub_windows", o.sub_windows },
    };
    switch (o.mode) {
      case couchbase::periodic_stats_mode::log:
        v["mode"] = "log";
        break;
      case couchbase::periodic_stats_mode::disabled:
        v["mode"] = "disabled";
        break;
    }
  }
};

template<>
struct traits<couchbase::core::tracing::threshold_logging_options> {
  template<template<typename...> class Traits>
  static void assign(tao::json::basic_value<Traits>& v,
                     const couchbase::core::tracing::threshold_logging_options& o)
  {
    v = {
      { "threshold_emit_interval", o.threshold_emit_interval },
      { "threshold_sample_size", o.threshold_sample_size },
      { "key_value_threshold", o.key_value_threshold },
      { "query_threshold", o.query_threshold },
      { "view_threshold", o.view_threshold },
      { "search_threshold", o.search_threshold },
      { "analytics_threshold", o.analytics_threshold },
      { "management_threshold", o.management_threshold },
      { "eventing_threshold", o.eventing_threshold },
    };
  }
};

template<>
struct traits<couchbase::core::metrics::logging_meter_options> {
  template<template<typename...> class Traits>
  static void assign(tao::json::basic_value<Traits>& v,
                     const couchbase::core::metrics::logging_meter_options& o)
  {
    v = {
      { "emit_interval", o.emit_interval },
    };
  }
};

template<>
struct traits<couchbase::durability_level> {
  template<template<typename...> class Traits>
  static void assign(tao::json::basic_value<Traits>& v, const couchbase::durability_level& o)
  {
    switch (o) {
      case couchbase::durability_level::none:
        v = "none";
        break;
      case couchbase::durability_level::majority:
        v = "majority";
        break;
      case couchbase::durability_level::majority_and_persist_to_active:
        v = "majority_and_persist_to_active";
        break;
      case couchbase::durability_level::persist_to_majority:
        v = "persist_to_majority";
        break;
    }
  }
};

template<>
struct traits<couchbase::query_scan_consistency> {
  template<template<typename...> class Traits>
  static void assign(tao::json::basic_value<Traits>& v, const couchbase::query_scan_consistency& o)
  {
    switch (o) {
      case couchbase::query_scan_consistency::not_bounded:
        v = "not_bounded";
        break;
      case couchbase::query_scan_consistency::request_plus:
        v = "request_plus";
        break;
    }
  }
};

template<>
struct traits<couchbase::transactions::transactions_config::built> {
  template<template<typename...> class Traits>
  static void assign(tao::json::basic_value<Traits>& v,
                     const couchbase::transactions::transactions_config::built& o)
  {
    v = {
      { "timeout", o.timeout },
      { "durability_level", o.level },
      {
        "query_config",
        {
          { "scan_consistency", o.query_config.scan_consistency },
        },
      },
      {
        "cleanup_config",
        {
          { "cleanup_lost_attempts", o.cleanup_config.cleanup_lost_attempts },
          { "cleanup_client_attempts", o.cleanup_config.cleanup_client_attempts },
          { "cleanup_window", o.cleanup_config.cleanup_window },
          { "collections", tao::json::empty_array },
        },
      },
    };
    if (const auto& p = o.metadata_collection; p.has_value()) {
      v["metadata_collection"] = {
        { "bucket", p.value().bucket },
        { "scope", p.value().scope },
        { "collection", p.value().collection },
      };
    }
    for (const auto& c : o.cleanup_config.collections) {
      v["cleanup_config"]["collections"].emplace_back(tao::json::value{
        { "bucket", c.bucket },
        { "scope", c.scope },
        { "collection", c.collection },
      });
    }
  }
};

} // namespace tao::json

namespace couchbase::core
{
namespace
{
// Credentials must not reach a log, even tagged for redaction. url_parse() accepts no URL with user
// information, a query or a fragment.
auto
app_telemetry_endpoint_for_log(const std::string& endpoint) -> std::string
{
  if (endpoint.empty() || !utils::string_codec::url_parse(endpoint).host.empty()) {
    return endpoint;
  }
  return "<invalid>";
}

// Applications can provide custom retry strategies. An exception from to_string() must not abort
// opening a cluster.
auto
retry_strategy_for_log(const std::shared_ptr<retry_strategy>& strategy) -> std::string
{
  if (strategy == nullptr) {
    return "none";
  }
  try {
    return strategy->to_string();
  } catch (...) {
    return "unknown";
  }
}

auto
credential_type(const cluster_credentials& credentials, bool uses_sasl) -> std::string
{
  if (credentials.uses_certificate()) {
    return "certificate";
  }
  if (credentials.uses_jwt()) {
    return "jwt";
  }
  // SASL runs with an empty password. couchbase2 sends no Authorization header without one.
  const bool uses_password =
    uses_sasl ? !credentials.username.empty() : credentials.uses_password();
  return uses_password ? "password" : "none";
}

// Returns the credential type and the SASL mechanisms, without usernames, paths or secrets.
auto
credentials_for_log(const cluster_credentials& credentials, bool is_tls, bool uses_sasl)
  -> tao::json::value
{
  tao::json::value result = {
    { "type", credential_type(credentials, uses_sasl) },
  };
  if (uses_sasl && !credentials.uses_certificate()) {
    tao::json::value mechanisms = tao::json::empty_array;
    for (const auto& mechanism : credentials.sasl_mechanisms(is_tls)) {
      mechanisms.emplace_back(mechanism);
    }
    result["allowed_sasl_mechanisms"] = mechanisms;
  }
  return result;
}
} // namespace

auto
origin::to_json() const -> std::string
{
  // couchbase2 connects to the node that next_address() returns, and to no other.
  const bool single_node = uses_protostellar_ && !nodes_.empty();
  const auto first =
    single_node && !exhausted_ ? node_list::const_iterator{ next_node_ } : nodes_.begin();
  const auto last = single_node ? std::next(first) : nodes_.end();
  const bool enforces_tls_settings =
    options_.enable_tls && std::any_of(first, last, [](const auto& node) {
      return is_capella_host(node.first);
    });
  auto periodic_stats = options_.periodic_stats;
  if (uses_protostellar_) {
    // The statistics cover KV sessions, which couchbase2 does not have.
    periodic_stats.mode = periodic_stats_mode::disabled;
  }
  tao::json::value json = {
    {
      "options",
      {
        { "bootstrap_timeout", options_.bootstrap_timeout },
        { "resolve_timeout", options_.resolve_timeout },
        { "connect_timeout", options_.connect_timeout },
        { "query_timeout", options_.query_timeout },
        { "management_timeout", options_.management_timeout },
        { "trust_certificate", options_.trust_certificate },
        { "use_ip_protocol", options_.use_ip_protocol },
        { "enable_dns_srv", options_.enable_dns_srv },
        { "dns_config", options_.dns_config },
        { "enable_clustermap_notification", options_.enable_clustermap_notification },
        { "config_poll_interval", options_.config_poll_interval },
        { "config_poll_floor", options_.config_poll_floor },
        { "user_agent_extra", options_.user_agent_extra },
        { "dump_configuration", options_.dump_configuration },
        { "log_redaction", options_.log_redaction },
        { "disable_mozilla_ca_certificates", options_.disable_mozilla_ca_certificates },
        { "network", options_.network },
        { "tls_verify", effective_tls_verify_mode(options_.tls_verify, enforces_tls_settings) },
        { "key_value_timeout", options_.key_value_timeout },
        { "key_value_durable_timeout", options_.key_value_durable_timeout },
        { "view_timeout", options_.view_timeout },
        { "analytics_timeout", options_.analytics_timeout },
        { "search_timeout", options_.search_timeout },
        { "enable_tls", options_.enable_tls },
        { "enable_mutation_tokens", options_.enable_mutation_tokens },
        { "enable_tcp_keep_alive", options_.enable_tcp_keep_alive },
        { "show_queries", options_.show_queries },
        { "enable_unordered_execution", options_.enable_unordered_execution },
        { "enable_compression", options_.enable_compression },
        { "enable_tracing", options_.enable_tracing },
        { "enable_metrics", options_.enable_metrics },
        { "enable_orphan_reporting", options_.enable_orphan_reporting },
        { "tcp_keep_alive_interval", options_.tcp_keep_alive_interval },
        { "tcp_keep_alive_probe_interval", options_.tcp_keep_alive_probe_interval },
        { "tcp_keep_alive_count", options_.tcp_keep_alive_count },
        { "tcp_user_timeout",
          io::effective_tcp_user_timeout(io::make_tcp_socket_options(options_)) },
        { "config_idle_redial_timeout", options_.config_idle_redial_timeout },
        { "max_http_connections", options_.max_http_connections },
        { "idle_http_connection_timeout", options_.idle_http_connection_timeout },
        { "metrics_options", options_.metrics_options },
        { "tracing_options", options_.tracing_options },
        { "orphan_reporter_options", options_.orphan_options },
        { "periodic_stats_options", periodic_stats },
        { "transactions_options", options_.transactions },
        { "server_group", options_.server_group },
        { "key_value_scan_timeout", options_.key_value_scan_timeout },
        // couchbase2 never offers a version below TLS 1.2, whatever the option says.
        { "tls_disable_deprecated_protocols",
          (uses_protostellar_ && options_.enable_tls) ||
            options_.tls_disable_deprecated_protocols },
        // A Capella host turns TLS 1.2 off for couchbases only.
        { "tls_disable_v1_2",
          (uses_protostellar_ && options_.enable_tls)
            ? options_.tls_disable_v1_2 && protostellar::can_disable_tls_v1_2()
            : options_.tls_disable_v1_2 || enforces_tls_settings },
        // The certificate itself is not logged, only whether one was passed by value.
        { "trust_certificate_value_set", !options_.trust_certificate_value.empty() },
        { "compression_min_size", options_.compression_min_size },
        // JSON has no NaN or infinity, and tao::json::to_string() throws on them.
        { "compression_min_ratio",
          std::isfinite(options_.compression_min_ratio)
            ? tao::json::value(options_.compression_min_ratio)
            : tao::json::value(fmt::format("{}", options_.compression_min_ratio)) },
        { "enable_app_telemetry", options_.enable_app_telemetry },
        { "app_telemetry_endpoint",
          app_telemetry_endpoint_for_log(options_.app_telemetry_endpoint) },
        { "app_telemetry_ping_interval", options_.app_telemetry_ping_interval },
        { "app_telemetry_ping_timeout", options_.app_telemetry_ping_timeout },
        { "app_telemetry_backoff_interval", options_.effective_app_telemetry_backoff_interval() },
        { "preserve_bootstrap_nodes_order", options_.preserve_bootstrap_nodes_order },
        { "allow_enterprise_analytics", options_.allow_enterprise_analytics },
        { "enable_lazy_connections", options_.enable_lazy_connections },
        { "custom_tracer", options_.tracer != nullptr },
        { "custom_meter", options_.meter != nullptr },
        { "max_allowed_instances", options_.max_allowed_instances },
        { "default_retry_strategy", retry_strategy_for_log(options_.default_retry_strategy_) },
      },
    },
    { "credentials", credentials_for_log(credentials(), options_.enable_tls, !uses_protostellar_) },
  };
  {
    tao::json::value nodes = tao::json::empty_array;
    for (const auto& [hostname, port] : nodes_) {
      nodes.emplace_back(tao::json::value{
        { "hostname", hostname },
        { "port", port },
      });
    }
    json["bootstrap_nodes"] = nodes;
  }
  // Every value in here is left as it is. The document this returns is annotated as a whole at
  // the log site, because a tag written into one of its string values would be read back as part
  // of that value by anything that parses the line as JSON.
  return tao::json::to_string(json);
}

} // namespace couchbase::core

couchbase::core::origin::origin(origin&& other) noexcept
  : options_(std::move(other.options_))
  , nodes_(std::move(other.nodes_))
  // next_node_ is an iterator into nodes_. Container move construction transfers the buffer, so
  // iterators into the source stay valid and now denote elements of nodes_ -- other.next_node_ can
  // be adopted as-is, preserving the round-robin position. The empty case is guarded separately
  // because that guarantee does not extend to a past-the-end iterator. nodes_ is declared before
  // next_node_, so it is already initialized here.
  , next_node_(nodes_.empty() ? nodes_.begin() : other.next_node_)
  , exhausted_(other.exhausted_)
  , connection_string_(std::move(other.connection_string_))
  , uses_protostellar_(other.uses_protostellar_)
  , credentials_(std::move(other.credentials_))
{
}

auto
couchbase::core::origin::operator=(origin&& other) noexcept -> origin&
{
  if (this != &other) {
    const auto offset = other.nodes_.empty() ? 0 : other.next_node_ - other.nodes_.begin();
    options_ = std::move(other.options_);
    nodes_ = std::move(other.nodes_);
    next_node_ = nodes_.begin() + offset;
    exhausted_ = other.exhausted_;
    connection_string_ = std::move(other.connection_string_);
    uses_protostellar_ = other.uses_protostellar_;
    credentials_ = std::move(other.credentials_);
  }
  return *this;
}

// A copy is a fresh origin that has not attempted anything, so the rotation cursor is deliberately
// reset rather than carried. This matters: next_address() marks an origin exhausted as it hands out
// the *last* node, which on a single-node cluster is the very first call, so a cluster origin is
// normally exhausted immediately after bootstrap. open_bucket() copies that origin into every
// bucket and on into every session, and mcbp_session::initiate_bootstrap() tests exhausted()
// before it ever calls next_address() -- so carrying the flag would send a session that has tried
// nothing down the "reached the end of the list of bootstrap nodes" path: a reconnect backoff
// before its first attempt.
//
// Moving, by contrast, does carry it: a move transfers identity rather than producing an
// independent origin.
//
// connection_string_ and uses_protostellar_ *are* copied. They were being dropped entirely, which
// left connection_string() returning "" on any copied origin.
couchbase::core::origin::origin(const couchbase::core::origin& other)
  : options_(other.options_)
  , nodes_(other.nodes_)
  , next_node_(nodes_.begin())
  , connection_string_(other.connection_string_)
  , uses_protostellar_(other.uses_protostellar_)
{
  update_credentials(other.credentials());
}

couchbase::core::origin::origin(origin other, const topology::configuration& config)
  : origin(std::move(other))
{
  set_nodes_from_config(config);
}

couchbase::core::origin::origin(couchbase::core::cluster_credentials auth,
                                const std::string& hostname,
                                std::uint16_t port,
                                couchbase::core::cluster_options options)
  : options_(std::move(options))
  , nodes_{ { hostname, std::to_string(port) } }
  , next_node_(nodes_.begin())
  , credentials_(std::move(auth))
{
}
couchbase::core::origin::origin(couchbase::core::cluster_credentials auth,
                                const std::string& hostname,
                                const std::string& port,
                                couchbase::core::cluster_options options)
  : options_(std::move(options))
  , nodes_{ { hostname, port } }
  , next_node_(nodes_.begin())
  , credentials_(std::move(auth))
{
}
couchbase::core::origin::origin(couchbase::core::cluster_credentials auth,
                                const couchbase::core::utils::connection_string& connstr)
  : options_(connstr.options)
  , connection_string_(connstr.input)
  , uses_protostellar_(connstr.uses_protostellar())
  , credentials_(std::move(auth))
{
  nodes_.reserve(connstr.bootstrap_nodes.size());
  for (const auto& node : connstr.bootstrap_nodes) {
    nodes_.emplace_back(node.address,
                        node.port > 0 ? std::to_string(node.port)
                                      : std::to_string(connstr.default_port));
  }
  if (!options_.preserve_bootstrap_nodes_order) {
    shuffle_nodes();
  }
  next_node_ = nodes_.begin();
}
auto
couchbase::core::origin::operator=(const couchbase::core::origin& other) -> couchbase::core::origin&
{
  if (this != &other) {
    options_ = other.options_;
    connection_string_ = other.connection_string_;
    update_credentials(other.credentials());
    nodes_ = other.nodes_;
    // Rotation state is reset, not carried -- see the copy constructor for why.
    next_node_ = nodes_.begin();
    exhausted_ = false;
    uses_protostellar_ = other.uses_protostellar_;
  }
  return *this;
}
auto
couchbase::core::origin::connection_string() const -> const std::string&
{
  return connection_string_;
}

auto
couchbase::core::origin::connection_string_for_log() const -> std::string
{
  static constexpr std::string_view name{ "app_telemetry_endpoint=" };
  std::string result{ connection_string_ };
  if (const auto pos = result.find(name);
      pos != std::string::npos && utils::parse_connection_string(result).error.has_value()) {
    // The value can hold an unescaped '&', so its end is not known.
    return result.replace(pos + name.size(), std::string::npos, "<invalid>");
  }
  for (auto pos = result.find(name); pos != std::string::npos; pos = result.find(name, pos)) {
    const bool is_whole_name = pos > 0 && (result[pos - 1] == '?' || result[pos - 1] == '&');
    pos += name.size();
    if (!is_whole_name) {
      continue;
    }
    const auto length = std::min(result.find('&', pos), result.size()) - pos;
    const auto value = result.substr(pos, length);
    const auto endpoint = utils::string_codec::url_decode(value);
    // url_decode() pads the part it could decode with NULs when the value is malformed.
    if (endpoint.find('\0') != std::string::npos ||
        app_telemetry_endpoint_for_log(endpoint) != endpoint) {
      result.replace(pos, length, "<invalid>");
    }
  }
  return result;
}
auto
couchbase::core::origin::uses_protostellar() const -> bool
{
  return uses_protostellar_;
}
auto
couchbase::core::origin::username() const -> std::string
{
  const std::shared_lock lock(credentials_mutex_);
  return credentials_.username;
}
auto
couchbase::core::origin::password() const -> std::string
{
  const std::shared_lock lock(credentials_mutex_);
  return credentials_.password;
}
auto
couchbase::core::origin::certificate_path() const -> std::string
{
  const std::shared_lock lock(credentials_mutex_);
  return credentials_.certificate_path;
}
auto
couchbase::core::origin::key_path() const -> std::string
{
  const std::shared_lock lock(credentials_mutex_);
  return credentials_.key_path;
}
auto
couchbase::core::origin::jwt_token() const -> std::string
{
  const std::shared_lock lock(credentials_mutex_);
  return credentials_.jwt_token;
}
auto
couchbase::core::origin::get_hostnames() const -> std::vector<std::string>
{
  std::vector<std::string> res;
  res.reserve(nodes_.size());
  for (const auto& [hostname, _] : nodes_) {
    res.emplace_back(hostname);
  }
  return res;
}
auto
couchbase::core::origin::get_nodes() const -> std::vector<std::string>
{
  std::vector<std::string> res;
  res.reserve(nodes_.size());
  for (const auto& [hostname, port] : nodes_) {
    res.emplace_back(fmt::format("\"{}:{}\"", hostname, port));
  }
  return res;
}
auto
couchbase::core::origin::get_node_addresses() const -> std::vector<std::string>
{
  std::vector<std::string> res;
  res.reserve(nodes_.size());
  for (const auto& [hostname, port] : nodes_) {
    res.emplace_back(fmt::format("{}:{}", hostname, port));
  }
  return res;
}

auto
couchbase::core::origin::endpoints() const -> const node_list&
{
  return nodes_;
}

void
couchbase::core::origin::shuffle_nodes()
{
  static thread_local std::default_random_engine gen{ std::random_device{}() };
  std::shuffle(nodes_.begin(), nodes_.end(), gen);
}

void
couchbase::core::origin::set_nodes(couchbase::core::origin::node_list nodes)
{
  nodes_ = std::move(nodes);
  if (!options_.preserve_bootstrap_nodes_order) {
    shuffle_nodes();
  }
  next_node_ = nodes_.begin();
  exhausted_ = false;
}
auto
couchbase::core::origin::set_nodes_from_config(const topology::configuration& config) -> bool
{
  node_list new_nodes{};
  new_nodes.reserve(config.nodes.size());
  for (const auto& node : config.nodes) {
    const auto port =
      node.port_or(options_.network, service_type::key_value, options_.enable_tls, 0);
    if (port == 0) {
      continue;
    }
    const auto& host = node.hostname_for(options_.network);
    if (host.empty()) {
      continue;
    }
    new_nodes.emplace_back(host, std::to_string(port));
  }
  if (new_nodes.empty()) {
    return false;
  }
  nodes_ = std::move(new_nodes);
  if (!options_.preserve_bootstrap_nodes_order) {
    shuffle_nodes();
  }
  next_node_ = nodes_.begin();
  // Matches set_nodes(): the node list has just been replaced, so any exhaustion recorded against
  // the previous list is meaningless.
  exhausted_ = false;
  return true;
}
void
couchbase::core::origin::update_credentials(cluster_credentials auth)
{
  const std::unique_lock lock(credentials_mutex_);
  credentials_ = std::move(auth);
}
auto
couchbase::core::origin::next_address() -> std::pair<std::string, std::string>
{
  if (exhausted_) {
    restart();
  }

  auto address = *next_node_;
  if (++next_node_ == nodes_.end()) {
    exhausted_ = true;
  }
  return address;
}
auto
couchbase::core::origin::exhausted() const -> bool
{
  return exhausted_;
}
auto
couchbase::core::origin::remaining_addresses() const -> std::size_t
{
  if (exhausted_) {
    return 0;
  }
  return static_cast<std::size_t>(
    std::distance(node_list::const_iterator{ next_node_ }, nodes_.cend()));
}
void
couchbase::core::origin::restart()
{
  exhausted_ = false;
  next_node_ = nodes_.begin();
}
auto
couchbase::core::origin::options() const -> const couchbase::core::cluster_options&
{
  return options_;
}
auto
couchbase::core::origin::options() -> couchbase::core::cluster_options&
{
  return options_;
}
auto
couchbase::core::origin::credentials() const -> couchbase::core::cluster_credentials
{
  const std::shared_lock lock(credentials_mutex_);
  return credentials_;
}
