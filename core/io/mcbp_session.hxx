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

#include "core/cluster_credentials.hxx"
#include "core/protocol/hello_feature.hxx"
#include "core/response_handler.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/utils/movable_function.hxx"
#include "mcbp_context.hxx"
#include "mcbp_message.hxx"

#include <asio/fwd.hpp>

#include <atomic>
#include <chrono>
#include <cinttypes>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

namespace couchbase::core::mcbp
{
class queue_request;
} // namespace couchbase::core::mcbp

namespace couchbase::core
{
struct origin;
class config_listener;

namespace diag
{
class ping_reporter;
struct endpoint_diag_info;
} // namespace diag

namespace impl
{
struct bootstrap_error;
class bootstrap_state_listener;
} // namespace impl

class app_telemetry_meter;
class app_telemetry_value_recorder;

namespace stats
{
class periodic_stats_collector;
class stats_recorder;
} // namespace stats

namespace io
{
class applied_revision;
class mcbp_session_impl;
class mcbp_session_unit_test_api;

using command_handler = utils::movable_function<
  void(std::error_code, retry_reason, io::mcbp_message&&, std::optional<key_value_error_map_info>)>;

using config_push_handler =
  std::function<void(std::string_view, std::optional<topology::configuration::revision_id>)>;

struct config_fetch_result {
  std::error_code ec{};
  bool wire_success{ false };
  std::optional<topology::configuration> config{};
};

using config_fetch_handler = utils::movable_function<void(config_fetch_result)>;

class mcbp_session
{
public:
  mcbp_session() = delete;
  ~mcbp_session() = default;
  mcbp_session(const mcbp_session& other) = default;
  auto operator=(const mcbp_session& other) -> mcbp_session& = default;
  mcbp_session(mcbp_session&& other) = default;
  auto operator=(mcbp_session&& other) -> mcbp_session& = default;

  mcbp_session(const std::string& client_id,
               const std::string& node_uuid,
               asio::io_context& ctx,
               couchbase::core::origin origin,
               std::shared_ptr<impl::bootstrap_state_listener> state_listener,
               std::optional<std::string> bucket_name = {},
               std::vector<protocol::hello_feature> known_features = {},
               std::shared_ptr<stats::periodic_stats_collector> stats_collector = nullptr);

  mcbp_session(const std::string& client_id,
               const std::string& node_uuid,
               asio::io_context& ctx,
               tls_context_provider& tls,
               couchbase::core::origin origin,
               std::shared_ptr<impl::bootstrap_state_listener> state_listener,
               std::optional<std::string> bucket_name = {},
               std::vector<protocol::hello_feature> known_features = {},
               std::shared_ptr<stats::periodic_stats_collector> stats_collector = nullptr);

  /**
   * Constructs a session handle from an existing implementation pointer.
   *
   * Used internally by @ref mcbp_session_impl to create a lightweight snapshot of
   * the session that can be passed to @ref response_handler::handle_response without
   * transferring ownership of the live session.  The snapshot shares the same
   * @ref impl_ and therefore exposes the same connection metadata (remote/local
   * address and port) at the time the response is delivered.
   */
  explicit mcbp_session(std::shared_ptr<mcbp_session_impl> impl);

  [[nodiscard]] auto log_prefix() const -> std::string;
  [[nodiscard]] auto cancel(std::uint32_t opaque, std::error_code ec, retry_reason reason) -> bool;
  // Removes the subscription without invoking its handler. Returns false when there is none.
  [[nodiscard]] auto discard(std::uint32_t opaque) -> bool;
  [[nodiscard]] auto is_stopped() const -> bool;
  [[nodiscard]] auto is_bootstrapped() const -> bool;
  [[nodiscard]] auto next_opaque() -> std::uint32_t;
  [[nodiscard]] auto get_collection_uid(const std::string& collection_path)
    -> std::optional<std::uint32_t>;
  [[nodiscard]] auto context() const -> mcbp_context;
  [[nodiscard]] auto supports_feature(protocol::hello_feature feature) -> bool;
  [[nodiscard]] auto supported_features() const -> std::vector<protocol::hello_feature>;
  [[nodiscard]] auto unit_test_api() const -> mcbp_session_unit_test_api;
  [[nodiscard]] auto id() const -> const std::string&;
  [[nodiscard]] auto node_uuid() const -> std::string;
  // Resolve the app_telemetry recorder for this connection, cached per connection and re-resolved
  // only when the meter's generation changes (see app_telemetry_recorder_cache).
  [[nodiscard]] auto app_telemetry_recorder(app_telemetry_meter& meter,
                                            const std::string& bucket_name) const
    -> std::shared_ptr<app_telemetry_value_recorder>;
  // Records the attempts answered by this session. Null when periodic statistics are disabled.
  // Valid while the session exists.
  [[nodiscard]] auto stats_recorder() const -> stats::stats_recorder*;
  [[nodiscard]] auto shared_stats_recorder() const -> std::shared_ptr<stats::stats_recorder>;
  [[nodiscard]] auto remote_address() const -> std::string;
  [[nodiscard]] auto remote_hostname() const -> std::string;
  [[nodiscard]] auto remote_port() const -> std::uint16_t;
  [[nodiscard]] auto local_address() const -> std::string;
  [[nodiscard]] auto bootstrap_address() const -> std::string;
  [[nodiscard]] auto bootstrap_hostname() const -> std::string;
  [[nodiscard]] auto bootstrap_port() const -> std::string;
  [[nodiscard]] auto bootstrap_port_number() const -> std::uint16_t;
  [[nodiscard]] auto canonical_hostname() const -> std::string;
  [[nodiscard]] auto canonical_port_number() const -> std::uint16_t;
  void write_and_flush(std::vector<std::byte>&& buffer);
  void write_and_subscribe(const std::shared_ptr<mcbp::queue_request>& request,
                           const std::shared_ptr<response_handler>& handler);
  void write_and_subscribe(std::uint32_t opaque,
                           std::vector<std::byte>&& data,
                           command_handler&& handler);
  void write_priority_and_subscribe(std::uint32_t opaque,
                                    std::vector<std::byte>&& data,
                                    command_handler&& handler);
  void fetch_cluster_config(std::uint32_t opaque,
                            std::optional<topology::configuration::revision_id> known_version,
                            config_fetch_handler&& handler);
  // connect_attempts holds the attempt counter of each address, keyed by host:port. An address
  // without one gets a fresh counter.
  void bootstrap(
    utils::movable_function<void(std::error_code, topology::configuration)>&& handler,
    bool retry_on_bucket_not_found = false,
    std::map<std::string, std::shared_ptr<std::atomic<std::size_t>>> connect_attempts = {});
  void reauthenticate();
  void update_credentials(cluster_credentials credentials);
  void set_network(std::string network);
  // Enables the network selection line at WARN for a bootstrap config that lacks the named network.
  // Only for the first session of an open: the network of later ones can be resolved from "auto",
  // which the user did not name.
  void enable_missing_network_warning();
  void on_stop(utils::movable_function<void()> handler);
  // A connection that is ready is logged as closed for close_reason when reason is do_not_retry,
  // and as lost for close_reason otherwise. When on_stopped is provided, it runs after both
  // synchronous handler draining and strand-side stream close complete.
  void stop(retry_reason reason,
            std::string close_reason = "no longer needed",
            utils::movable_function<void()> on_stopped = {});
  [[nodiscard]] auto index() const -> std::size_t;
  [[nodiscard]] auto has_config() const -> bool;
  [[nodiscard]] auto config() const -> std::optional<topology::configuration>;
  [[nodiscard]] auto diag_info() const -> diag::endpoint_diag_info;
  void on_configuration_update(std::shared_ptr<config_listener> handler);
  void on_config_push(config_push_handler handler);
  void share_applied_revision(std::shared_ptr<applied_revision> revision);
  void ping(const std::shared_ptr<diag::ping_reporter>& handler,
            std::optional<std::chrono::milliseconds> timeout = {}) const;
  [[nodiscard]] auto supports_gcccp() const -> bool;
  [[nodiscard]] auto decode_error_code(std::uint16_t code)
    -> std::optional<key_value_error_map_info>;
  void handle_not_my_vbucket(const io::mcbp_message& msg) const;
  void update_collection_uid(const std::string& path, std::uint32_t uid);
  void erase_collection_uid(const std::string& path, std::uint32_t expected_uid);

private:
  std::shared_ptr<mcbp_session_impl> impl_{ nullptr };
};
} // namespace io
} // namespace couchbase::core
