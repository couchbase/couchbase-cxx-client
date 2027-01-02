/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-Present Couchbase, Inc.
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

#include "dns_srv_tracker.hxx"

#include "core/capella.hxx"
#include "core/config_listener.hxx"
#include "core/io/dns_client.hxx"
#include "core/io/dns_config.hxx"
#include "core/logger/logger.hxx"
#include "core/logger/redaction.hxx"
#include "core/origin.hxx"
#include "core/topology/configuration.hxx"
#include "core/utils/join_strings.hxx"
#include "core/utils/movable_function.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <spdlog/fmt/fmt.h>

#include <algorithm>
#include <cctype>
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace couchbase::core::impl
{
namespace
{
auto
nameserver_address(const io::dns::dns_config& config) -> std::string
{
  return fmt::format(
    "{}:{}", config.nameserver().empty() ? "(system)" : config.nameserver(), config.port());
}

auto
node_addresses(const origin::node_list& nodes) -> std::vector<std::string>
{
  std::vector<std::string> addresses;
  addresses.reserve(nodes.size());
  for (const auto& [host, port] : nodes) {
    addresses.emplace_back(fmt::format("{}:{}", host, port));
  }
  return addresses;
}

auto
lowercase(std::string value) -> std::string
{
  std::transform(value.begin(), value.end(), value.begin(), [](unsigned char c) {
    return static_cast<char>(std::tolower(c));
  });
  return value;
}

// DNS names ignore case, and records that differ only in priority or weight name one node.
auto
comparable(std::vector<std::string> addresses) -> std::vector<std::string>
{
  std::transform(addresses.begin(), addresses.end(), addresses.begin(), lowercase);
  std::sort(addresses.begin(), addresses.end());
  addresses.erase(std::unique(addresses.begin(), addresses.end()), addresses.end());
  return addresses;
}

auto
rcode_name(io::dns::response_code rcode) -> std::string
{
  switch (rcode) {
    case io::dns::response_code::no_error:
      return "NOERROR";
    case io::dns::response_code::format_error:
      return "FORMERR";
    case io::dns::response_code::server_failure:
      return "SERVFAIL";
    case io::dns::response_code::name_error:
      return "NXDOMAIN";
    case io::dns::response_code::not_implemented:
      return "NOTIMP";
    case io::dns::response_code::refused:
      return "REFUSED";
  }
  return fmt::format("RCODE {}", static_cast<int>(rcode));
}
} // namespace

auto
same_nodes(const origin::node_list& lhs, const origin::node_list& rhs) -> bool
{
  return comparable(node_addresses(lhs)) == comparable(node_addresses(rhs));
}

dns_srv_tracker::dns_srv_tracker(asio::io_context& ctx,
                                 std::string address,
                                 io::dns::dns_config config,
                                 bool use_tls,
                                 std::chrono::milliseconds refresh_cooldown)
  : ctx_{ ctx }
  , dns_client_{ ctx_ }
  , address_{ std::move(address) }
  , config_{ std::move(config) }
  , use_tls_{ use_tls }
  , service_{ use_tls_ ? "_couchbases" : "_couchbase" }
  , refresh_cooldown_{ refresh_cooldown }
{
}

void
dns_srv_tracker::get_srv_nodes(
  utils::movable_function<void(origin::node_list, std::error_code)> callback)
{
  query(false, std::move(callback));
}

void
dns_srv_tracker::query(bool re_resolution,
                       utils::movable_function<void(origin::node_list, std::error_code)> callback)
{
  CB_LOG_DEBUG("Query DNS-SRV: name=\"{}._tcp.{}\", nameserver=\"{}\"",
               service_,
               logger::system_data(address_),
               logger::system_data(nameserver_address(config_)));
  dns_client_.query_srv(address_,
                        service_,
                        config_,
                        [self = shared_from_this(), re_resolution, callback = std::move(callback)](
                          couchbase::core::io::dns::dns_srv_response&& resp) mutable -> void {
                          origin::node_list nodes;
                          nodes.reserve(resp.targets.size());
                          for (const auto& address : resp.targets) {
                            origin::node_entry node;
                            node.first = address.hostname;
                            node.second = std::to_string(address.port);
                            nodes.emplace_back(node);
                          }
                          self->log_lookup(re_resolution, resp, nodes);
                          return callback(nodes, resp.ec);
                        });
}

void
dns_srv_tracker::set_current_seeds(std::vector<std::string> addresses)
{
  addresses = comparable(std::move(addresses));
  const std::scoped_lock lock(lookup_state_mutex_);
  current_seeds_ = std::move(addresses);
}

void
dns_srv_tracker::log_lookup(bool re_resolution,
                            const io::dns::dns_srv_response& resp,
                            const origin::node_list& nodes)
{
  // A failure to log must not affect the lookup or the open.
  try {
    bool found_before{};
    bool seeds_differ{};
    {
      const std::scoped_lock lock(lookup_state_mutex_);
      found_before = found_before_;
      if (resp.outcome == io::dns::dns_srv_outcome::found) {
        seeds_differ = current_seeds_ != comparable(node_addresses(nodes));
        found_before_ = true;
      }
    }

    std::vector<std::string> evidence;
    if (is_capella_host(address_)) {
      evidence.emplace_back("This is a Capella hostname, which requires DNS SRV, so bootstrap "
                            "will likely fail. Check DNS resolution from this machine.");
    }
    if (const auto name = lowercase(address_);
        name.rfind("_couchbase._tcp.", 0) == 0 || name.rfind("_couchbases._tcp.", 0) == 0) {
      evidence.emplace_back("The hostname is a DNS SRV record name.");
    }
    if (re_resolution && found_before) {
      evidence.emplace_back("An earlier lookup found records, so DNS SRV is in use.");
    }

    const auto host = fmt::format("{}", logger::system_data(address_));
    const auto record_name = fmt::format("{}._tcp.{}", service_, address_);
    const auto record = fmt::format("{}", logger::system_data(record_name));
    const auto ms = fmt::format("{}ms", resp.duration.count());
    const std::string_view lookup = re_resolution ? "re-resolution" : "lookup";
    const std::string_view next =
      re_resolution ? "keeping the current seed nodes" : "treating it as a regular hostname";
    std::string_view comparison;
    if (re_resolution) {
      comparison = seeds_differ ? ", which differ from the current seed nodes"
                                : ", which match the current seed nodes";
    }

    using outcome = io::dns::dns_srv_outcome;
    std::string reason;
    if (resp.outcome == outcome::no_record && resp.rcode == io::dns::response_code::no_error) {
      reason = "no SRV records";
    } else if (resp.rcode.has_value()) {
      reason = rcode_name(*resp.rcode);
    } else if (resp.ec) {
      reason = resp.ec.message();
    } else {
      reason = "no usable nameserver";
    }

    // Without evidence the line reads as normal operation, so it leads with what the SDK does and
    // avoids words that suggest a fault.
    const bool warn = resp.outcome != outcome::found && !evidence.empty();
    std::string message;
    if (resp.outcome == outcome::found) {
      message = fmt::format(
        "DNS SRV {} for {} ({}) found {} {} in {}{}: {}",
        lookup,
        host,
        record,
        nodes.size(),
        nodes.size() == 1 ? "record" : "records",
        ms,
        comparison,
        fmt::format("{}",
                    logger::system_data_list(node_addresses(nodes), logger::list_entries::bare)));
    } else if (warn) {
      std::string label;
      switch (resp.outcome) {
        case outcome::no_record:
          label = fmt::format("NO_RECORD ({})", reason);
          break;
        case outcome::timeout:
          label = "TIMEOUT";
          break;
        case outcome::found:
        case outcome::error:
          label = fmt::format("ERROR ({})", reason);
          break;
      }
      message = fmt::format("DNS SRV {} for {} ({}): {} after {}, {}{}. {}",
                            lookup,
                            host,
                            record,
                            label,
                            ms,
                            re_resolution ? "" : "so ",
                            next,
                            utils::join_strings(evidence, " "));
    } else {
      const auto action = re_resolution ? fmt::format("Keeping the current seed nodes for {}", host)
                                        : fmt::format("Treating {} as a regular hostname", host);
      switch (resp.outcome) {
        case outcome::no_record:
          message = fmt::format("No DNS SRV record for {}{} ({}, NO_RECORD: {}, {}), so {}",
                                host,
                                re_resolution ? " on re-resolution" : "",
                                record,
                                reason,
                                ms,
                                next);
          break;
        case outcome::timeout:
          message = fmt::format("{}, as its DNS SRV {} did not complete in time ({}, TIMEOUT, {})",
                                action,
                                lookup,
                                record,
                                ms);
          break;
        case outcome::found:
        case outcome::error:
          message = fmt::format("{}, as its DNS SRV {} could not be completed ({}, {}, {})",
                                action,
                                lookup,
                                record,
                                reason,
                                ms);
          break;
      }
    }
    if (warn) {
      CB_LOG_WARNING("{}", message);
    } else {
      CB_LOG_INFO("{}", message);
    }
  } catch (...) { // NOLINT(bugprone-empty-catch)
  }
}

void
dns_srv_tracker::do_dns_refresh()
{
  query(
    true,
    [self = shared_from_this()](const origin::node_list& nodes, std::error_code dns_ec) mutable {
      bool expected_state{ true };
      if (dns_ec || nodes.empty()) {
        self->refresh_in_progress_.compare_exchange_strong(expected_state, false);
        return;
      }
      CB_LOG_DEBUG("resolved DNS-SRV refresh seeds for \"{}\": [{}]",
                   logger::system_data(self->address_),
                   logger::system_data_list(node_addresses(nodes), logger::list_entries::quoted));
      std::shared_ptr<refresh_callback> callback{};
      {
        const std::scoped_lock lock(self->refresh_callback_mutex_);
        callback = self->on_refresh_;
      }
      if (callback && *callback) {
        (*callback)(nodes);
      }
      self->refresh_in_progress_.compare_exchange_strong(expected_state, false);
    });
}

void
dns_srv_tracker::report_bootstrap_error(const std::string& endpoint, std::error_code ec)
{
  bool trigger_dns_srv_refresh = false;

  if (ec && ec != errc::common::request_canceled && ec != errc::common::bucket_not_found) {
    const std::scoped_lock lock(known_endpoints_mutex_);
    known_endpoints_.erase(endpoint);
    if (known_endpoints_.empty()) {
      const auto now = std::chrono::steady_clock::now();
      if (!last_refresh_.has_value() || (now - *last_refresh_) >= refresh_cooldown_) {
        bool expected_state{ false };
        if (refresh_in_progress_.compare_exchange_strong(expected_state, true)) {
          last_refresh_ = now;
          trigger_dns_srv_refresh = true;
        }
      }
    }
  } else {
    return;
  }

  if (trigger_dns_srv_refresh) {
    CB_LOG_DEBUG("no known KV node, triggering DNS-SRV refresh, ec={}, last endpoint=\"{}\"",
                 ec.message(),
                 logger::system_data(endpoint));
    return asio::post(ctx_, [self = shared_from_this()]() mutable {
      self->do_dns_refresh();
    });
  }
}

void
dns_srv_tracker::report_bootstrap_success(const std::vector<std::string>& endpoints)
{
  std::set<std::string, std::less<>> known_endpoints{ endpoints.begin(), endpoints.end() };
  const std::scoped_lock lock(known_endpoints_mutex_);
  std::swap(known_endpoints_, known_endpoints);
}

void
dns_srv_tracker::register_config_listener(std::shared_ptr<config_listener> listener)
{
  const std::scoped_lock lock(config_listeners_mutex_);
  for (auto it = config_listeners_.begin(); it != config_listeners_.end();) {
    if (it->expired()) {
      it = config_listeners_.erase(it);
    } else {
      ++it;
    }
  }
  if (listener != nullptr) {
    config_listeners_.insert(listener);
  }
}

void
dns_srv_tracker::unregister_config_listener(std::shared_ptr<config_listener> listener)
{
  const std::scoped_lock lock(config_listeners_mutex_);
  config_listeners_.erase(listener);
  for (auto it = config_listeners_.begin(); it != config_listeners_.end();) {
    if (it->expired()) {
      it = config_listeners_.erase(it);
    } else {
      ++it;
    }
  }
}

void
dns_srv_tracker::on_refresh(refresh_callback callback)
{
  const std::scoped_lock lock(refresh_callback_mutex_);
  on_refresh_ = callback ? std::make_shared<refresh_callback>(std::move(callback)) : nullptr;
}

void
dns_srv_tracker::clear_refresh_callback()
{
  const std::scoped_lock lock(refresh_callback_mutex_);
  on_refresh_ = nullptr;
}

auto
dns_srv_tracker::listener_count() -> std::size_t
{
  const std::scoped_lock lock(config_listeners_mutex_);
  for (auto it = config_listeners_.begin(); it != config_listeners_.end();) {
    if (it->expired()) {
      it = config_listeners_.erase(it);
    } else {
      ++it;
    }
  }
  return config_listeners_.size();
}
} // namespace couchbase::core::impl
