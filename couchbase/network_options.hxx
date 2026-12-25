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

#include <couchbase/ip_protocol.hxx>

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

namespace couchbase
{
class network_options
{
public:
  static constexpr std::chrono::milliseconds default_tcp_keep_alive_interval{ std::chrono::seconds{
    15 } };
  static constexpr std::chrono::milliseconds default_tcp_keep_alive_probe_interval{
    std::chrono::seconds{ 5 }
  };
  static constexpr std::uint32_t default_tcp_keep_alive_count{ 3 };
  static constexpr std::chrono::milliseconds default_config_poll_interval{ 2'500 };
  static constexpr std::chrono::milliseconds default_config_poll_floor{ 50 };
  static constexpr std::chrono::milliseconds default_idle_http_connection_timeout{ 4'500 };

  /**
   * Selects network to use.
   *
   * @param network_name network name as it is exposed in the configuration.
   * @return this object for chaining purposes.
   *
   * @see
   * https://docs.couchbase.com/server/current/learn/clusters-and-availability/connectivity.html#alternate-addresses
   * @see https://docs.couchbase.com/server/current/rest-api/rest-set-up-alternate-address.html
   */
  auto preferred_network(std::string network_name) -> network_options&
  {
    network_ = std::move(network_name);
    return *this;
  }

  /**
   * Enables or disables TCP keep-alive (`SO_KEEPALIVE`) on SDK sockets.
   *
   * When disabled and `tcp_user_timeout()` is unset, the SDK leaves the OS retransmission timeout
   * (`TCP_USER_TIMEOUT` on Linux, `TCP_RXT_CONNDROPTIME` on macOS, `TCP_MAXRTMS`/`TCP_MAXRT` on
   * Windows) at system defaults.
   *
   * @param enable true to enable TCP keep-alive probes, false to disable them.
   * @return this object for chaining purposes.
   */
  auto enable_tcp_keep_alive(bool enable) -> network_options&
  {
    enable_tcp_keep_alive_ = enable;
    return *this;
  }

  /**
   * Sets idle time before the first TCP keep-alive probe is sent.
   *
   * Maps to `TCP_KEEPIDLE` on Linux, FreeBSD, NetBSD, and Windows 10 1709+, `TCP_KEEPALIVE` on
   * macOS, and `keepalivetime` in `SIO_KEEPALIVE_VALS` on older Windows versions.
   *
   * Setting this to `0ms` leaves the OS kernel default in place. Positive sub-second durations
   * round up to `1s` on platforms whose socket option uses whole seconds.
   *
   * @param interval idle duration before the first probe (default `15s`).
   * @return this object for chaining purposes.
   */
  auto tcp_keep_alive_interval(std::chrono::milliseconds interval) -> network_options&
  {
    tcp_keep_alive_interval_ = interval;
    return *this;
  }

  /**
   * Alias for `tcp_keep_alive_interval()`: sets idle time before the first TCP keep-alive probe.
   *
   * @param idle idle duration before the first probe (default `15s`).
   * @return this object for chaining purposes.
   * @since 1.6.0
   */
  auto tcp_keep_alive_idle(std::chrono::milliseconds idle) -> network_options&
  {
    tcp_keep_alive_interval_ = idle;
    return *this;
  }

  /**
   * Sets the interval between unanswered TCP keep-alive probes.
   *
   * Maps to `TCP_KEEPINTVL` on Linux, macOS, FreeBSD, NetBSD, and Windows 10 1709+, and
   * `keepaliveinterval` in `SIO_KEEPALIVE_VALS` on older Windows versions.
   *
   * Setting this to `0ms` leaves the OS kernel default in place. Positive sub-second durations
   * round up to `1s` on platforms whose socket option uses whole seconds.
   *
   * @param interval spacing between unanswered probes (default `5s`).
   * @return this object for chaining purposes.
   * @since 1.6.0
   */
  auto tcp_keep_alive_probe_interval(std::chrono::milliseconds interval) -> network_options&
  {
    tcp_keep_alive_probe_interval_ = interval;
    return *this;
  }

  /**
   * Sets the number of unanswered TCP keep-alive probes before abandoning the connection.
   *
   * Maps to `TCP_KEEPCNT` on Linux, macOS, FreeBSD, NetBSD, and Windows 10 1703+. Setting this to
   * `0` leaves the OS kernel default in place.
   *
   * @param count unanswered probe limit (default `3`).
   * @return this object for chaining purposes.
   * @since 1.6.0
   */
  auto tcp_keep_alive_count(std::uint32_t count) -> network_options&
  {
    tcp_keep_alive_count_ = count;
    return *this;
  }

  /**
   * Sets the maximum time transmitted data may stay unacknowledged before aborting the connection.
   *
   * Maps to `TCP_USER_TIMEOUT` on Linux (ms), `TCP_RXT_CONNDROPTIME` and `PERSIST_TIMEOUT` on
   * macOS (s), and `TCP_MAXRTMS`/`TCP_MAXRT` on Windows.
   *
   * When unset (the default), the SDK derives `idle + probe_interval * count` (`30s` with default
   * keep-alive timings) whenever `enable_tcp_keep_alive` is true and all three keep-alive timings
   * are positive; otherwise the OS kernel default is preserved. Passing `0ms` explicitly leaves
   * the OS kernel default in place.
   *
   * On Linux, `TCP_USER_TIMEOUT` also governs when keep-alive aborts an idle socket: setting a
   * positive `tcp_user_timeout` smaller than `tcp_keep_alive_interval` causes an idle connection
   * to abort after a single unanswered probe regardless of `tcp_keep_alive_count`.
   *
   * @param timeout maximum unacknowledged retransmission duration (`0ms` for OS default).
   * @return this object for chaining purposes.
   * @since 1.6.0
   */
  auto tcp_user_timeout(std::chrono::milliseconds timeout) -> network_options&
  {
    tcp_user_timeout_ = timeout;
    return *this;
  }

  /**
   * Resets `tcp_user_timeout` to automatic derivation from the keep-alive timings.
   *
   * @return this object for chaining purposes.
   * @since 1.6.0
   */
  auto tcp_user_timeout(std::nullopt_t) -> network_options&
  {
    tcp_user_timeout_.reset();
    return *this;
  }

  auto config_poll_interval(std::chrono::milliseconds interval) -> network_options&
  {
    if (interval > std::chrono::milliseconds::zero() && interval < config_poll_floor_) {
      interval = config_poll_floor_;
    }
    config_poll_interval_ = interval;
    return *this;
  }

  auto idle_http_connection_timeout(std::chrono::milliseconds timeout) -> network_options&
  {
    idle_http_connection_timeout_ = timeout;
    return *this;
  }

  auto max_http_connections(std::size_t number_of_connections) -> network_options&
  {
    max_http_connections_ = number_of_connections;
    return *this;
  }

  auto force_ip_protocol(ip_protocol protocol) -> network_options&
  {
    ip_protocol_ = protocol;
    return *this;
  }

  /**
   * Select server group to use for replica APIs.
   *
   * For some use-cases it might be necessary to restrict list of the nodes,
   * that are used in replica read APIs to single server group to optimize
   * network costs.
   *
   * @see read_preference
   *
   * @see collection::get_all_replicas
   * @see collection::get_any_replica
   * @see collection::lookup_in_all_replicas
   * @see collection::lookup_in_any_replica
   * @see transactions::async_attempt_context::get_replica_from_preferred_server_group
   * @see transactions::attempt_context::get_replica_from_preferred_server_group
   *
   * @see https://docs.couchbase.com/server/current/manage/manage-groups/manage-groups.html
   */
  auto preferred_server_group(std::string server_group) -> network_options&
  {
    server_group_ = std::move(server_group);
    return *this;
  }

  /**
   * Enables or disables lazy connection of data endpoints.
   *
   * When enabled, connections are established only when the first operation for a given endpoint is
   * scheduled, rather than at cluster object construction time.
   *
   * @volatile This option is considered unstable and may change in future releases.
   *
   * @since 1.3.0
   */
  auto enable_lazy_connections(bool enable) -> network_options&
  {
    enable_lazy_connections_ = enable;
    return *this;
  }

  struct built {
    std::string network;
    std::string server_group;
    bool enable_tcp_keep_alive;
    couchbase::ip_protocol ip_protocol;
    std::chrono::milliseconds tcp_keep_alive_interval;
    std::chrono::milliseconds config_poll_interval;
    std::chrono::milliseconds idle_http_connection_timeout;
    std::optional<std::size_t> max_http_connections;
    bool enable_lazy_connections;
    std::chrono::milliseconds tcp_keep_alive_probe_interval{
      default_tcp_keep_alive_probe_interval
    };
    std::uint32_t tcp_keep_alive_count{ default_tcp_keep_alive_count };
    std::optional<std::chrono::milliseconds> tcp_user_timeout{};
  };

  [[nodiscard]] auto build() const -> built
  {
    return {
      network_,
      server_group_,
      enable_tcp_keep_alive_,
      ip_protocol_,
      tcp_keep_alive_interval_,
      config_poll_interval_,
      idle_http_connection_timeout_,
      max_http_connections_,
      enable_lazy_connections_,
      tcp_keep_alive_probe_interval_,
      tcp_keep_alive_count_,
      tcp_user_timeout_,
    };
  }

private:
  std::string network_{ "auto" };
  std::string server_group_{};
  bool enable_tcp_keep_alive_{ true };
  ip_protocol ip_protocol_{ ip_protocol::any };
  std::chrono::milliseconds tcp_keep_alive_interval_{ default_tcp_keep_alive_interval };
  std::chrono::milliseconds tcp_keep_alive_probe_interval_{ default_tcp_keep_alive_probe_interval };
  std::uint32_t tcp_keep_alive_count_{ default_tcp_keep_alive_count };
  std::optional<std::chrono::milliseconds> tcp_user_timeout_{};
  std::chrono::milliseconds config_poll_interval_{ default_config_poll_interval };
  std::chrono::milliseconds config_poll_floor_{ default_config_poll_floor };
  std::chrono::milliseconds idle_http_connection_timeout_{ default_idle_http_connection_timeout };
  std::optional<std::size_t> max_http_connections_{};
  bool enable_lazy_connections_{ false };
};
} // namespace couchbase
