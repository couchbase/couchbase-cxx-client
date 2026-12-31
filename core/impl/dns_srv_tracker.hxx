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

#pragma once

#include "bootstrap_state_listener.hxx"
#include "core/io/dns_client.hxx"
#include "core/origin.hxx"
#include "core/utils/movable_function.hxx"

#include <asio/fwd.hpp>

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace couchbase::core::impl
{
// Whether both lists name the same nodes. Order, case and repeated entries do not matter.
[[nodiscard]] auto
same_nodes(const origin::node_list& lhs, const origin::node_list& rhs) -> bool;

class dns_srv_tracker
  : public std::enable_shared_from_this<dns_srv_tracker>
  , public bootstrap_state_listener
{
public:
  using refresh_callback = utils::movable_function<void(origin::node_list)>;

  dns_srv_tracker(asio::io_context& ctx,
                  std::string address,
                  io::dns::dns_config config,
                  bool use_tls,
                  std::chrono::milliseconds refresh_cooldown = std::chrono::seconds(10));
  void get_srv_nodes(
    utils::movable_function<void(origin::node_list nodes, std::error_code ec)> callback);

  void report_bootstrap_error(const std::string& endpoint, std::error_code ec) override;
  void report_bootstrap_success(const std::vector<std::string>& endpoints) override;

  void register_config_listener(std::shared_ptr<config_listener> listener) override;
  void unregister_config_listener(std::shared_ptr<config_listener> listener) override;

  // The addresses the cluster bootstraps from, as host:port. A re-resolution line compares its
  // answer with these.
  void set_current_seeds(std::vector<std::string> addresses);

  void on_refresh(refresh_callback callback);
  void clear_refresh_callback();
  [[nodiscard]] auto listener_count() -> std::size_t;

private:
  void query(bool re_resolution,
             utils::movable_function<void(origin::node_list nodes, std::error_code ec)> callback);
  void log_lookup(bool re_resolution,
                  const io::dns::dns_srv_response& resp,
                  const origin::node_list& nodes);
  void do_dns_refresh();

  asio::io_context& ctx_;
  io::dns::dns_client dns_client_;
  std::string address_;
  io::dns::dns_config config_;
  bool use_tls_;
  std::string service_;
  std::chrono::milliseconds refresh_cooldown_;
  std::set<std::string, std::less<>> known_endpoints_{};
  std::optional<std::chrono::steady_clock::time_point> last_refresh_{};
  std::mutex known_endpoints_mutex_;

  std::set<std::weak_ptr<config_listener>, std::owner_less<std::weak_ptr<config_listener>>>
    config_listeners_{};
  std::mutex config_listeners_mutex_;

  std::shared_ptr<refresh_callback> on_refresh_{};
  std::mutex refresh_callback_mutex_;

  std::atomic_bool refresh_in_progress_{ false };

  // found_before_ is the evidence that DNS SRV is in use for this cluster. current_seeds_ is
  // lower-case, sorted and free of duplicates.
  std::mutex lookup_state_mutex_;
  bool found_before_{ false };
  std::vector<std::string> current_seeds_{};
};
} // namespace couchbase::core::impl
