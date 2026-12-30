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

#include "core/cluster_options_fwd.hxx"
#include "core/logger/logger.hxx"
#include "core/tls_context_provider.hxx"
#include "core/utils/movable_function.hxx"
#include "ip_protocol.hxx"

#include <asio/buffer.hpp>
#include <asio/error.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ip/udp.hpp>
#include <asio/ssl/context.hpp>
#include <asio/ssl/stream.hpp>
#include <asio/strand.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

namespace couchbase::core::io
{
// How far a connection has come. The names of the stages from tcp to select_bucket are those of
// RFC 0087.
enum class connection_stage : std::uint8_t {
  none, // no attempt is running, or its outcome is logged
  tcp,
  tls,
  hello, // includes fetching the error map
  auth,
  select_bucket,
  ready,
};

// The connection failure categories of RFC 0087.
enum class connect_failure : std::uint8_t {
  connect_timeout,
  connection_refused,
  tls_failure,
  authentication_failure,
  bucket_not_accessible,
  bucket_not_on_node,
  other,
};

auto
to_string(connection_stage stage) -> std::string_view;

auto
to_string(connect_failure failure) -> std::string_view;

auto
classify_connect_failure(std::error_code ec, connection_stage stage) -> connect_failure;

// The stage and the category of an attempt that failed before TLS was complete.
auto
describe_connect_failure(std::error_code ec, bool reached_tls) -> std::string;

// An exception from the application's log callback ends here, because RFC 0087 requires that
// logging an event of the connection does not affect the connection.
void
log_connection_event(logger::level level, const std::string& line);

template<typename Resolver, typename Handler>
static void
async_resolve(ip_protocol protocol,
              Resolver& resolver,
              const std::string& hostname,
              const std::string& service,
              Handler&& handler)
{

  switch (protocol) {
    case ip_protocol::force_ipv4:
      return resolver.async_resolve(
        asio::ip::tcp::v4(), hostname, service, std::forward<Handler>(handler));
    case ip_protocol::force_ipv6:
      return resolver.async_resolve(
        asio::ip::tcp::v6(), hostname, service, std::forward<Handler>(handler));
    case ip_protocol::any:
      [[fallthrough]];
    default:
      /* use any protocol */
      break;
  }
  return resolver.async_resolve(hostname, service, std::forward<Handler>(handler));
}

/**
 * Configure server-identity verification on a client TLS stream prior to the
 * handshake: install a hostname (SAN/CN) verification callback and set the SNI
 * server name. When the underlying context is in verify_none mode the callback
 * has no effect, but SNI is still set.
 *
 * Without this, asio::ssl::verify_peer only validates that the certificate
 * chains to a trusted CA -- it does NOT check that the certificate identifies
 * the host being contacted (CWE-297).
 *
 * @param stream the client TLS stream that has connected but not yet handshaken
 * @param hostname the canonical hostname the caller intended to reach; must not
 * be empty (an empty hostname is rejected to avoid silently falling back to
 * CA-only validation)
 * @return a non-empty error_code if the hostname is empty, SNI could not be set,
 * or the hostname-verification callback could not be installed; empty on success
 */
[[nodiscard]] auto
configure_tls_handshake(asio::ssl::stream<asio::ip::tcp::socket>& stream,
                        const std::string& hostname) -> std::error_code;

class inherited_stream_registry;

// For a forked child, after io_context::notify_fork(fork_child) and before anything runs on ctx:
// releases and closes every registered stream and socket on ctx that another process opened,
// without shutdown(2). No pending operation on them can then read or write a connection the
// parent is still using. The DNS client registers its sockets through register_inherited_socket().
void
detach_inherited_sockets(asio::io_context& ctx);

// Records a socket on ctx that is not a stream, so that detach_inherited_sockets() in a forked
// child releases it. Held weakly: the registry does not keep the socket alive.
void
register_inherited_socket(asio::io_context& ctx,
                          const std::shared_ptr<asio::ip::tcp::socket>& socket);
void
register_inherited_socket(asio::io_context& ctx,
                          const std::shared_ptr<asio::ip::udp::socket>& socket);

// Non-owning ConstBufferSequence view over a contiguous array of asio::const_buffer descriptors.
// Callers keep both the descriptor array and the underlying byte storage alive until the
// async_write completion handler finishes, avoiding heap copies inside Asio's consuming_buffers.
struct const_buffer_span {
  using value_type = asio::const_buffer;
  using const_iterator = const asio::const_buffer*;

  const asio::const_buffer* data_{ nullptr };
  std::size_t size_{ 0 };

  [[nodiscard]] auto begin() const noexcept -> const_iterator
  {
    return data_;
  }

  [[nodiscard]] auto end() const noexcept -> const_iterator
  {
    return data_ + size_;
  }

  [[nodiscard]] auto empty() const noexcept -> bool
  {
    return size_ == 0;
  }
};

struct staggered_connect_options {
  static constexpr std::size_t default_max_attempts{ 5 };
  static constexpr std::chrono::milliseconds default_interval{ std::chrono::seconds{ 1 } };

  std::size_t max_attempts{ default_max_attempts };
  std::chrono::milliseconds interval{ default_interval };
  std::chrono::milliseconds timeout{ std::chrono::seconds{ 10 } };
};

[[nodiscard]] auto
compute_staggered_attempt_limit(std::size_t max_attempts,
                                std::chrono::milliseconds interval,
                                std::chrono::milliseconds timeout) noexcept -> std::size_t;

using tcp_connect_dialer =
  utils::movable_function<void(std::shared_ptr<asio::ip::tcp::socket>,
                               const asio::ip::tcp::endpoint&,
                               std::size_t,
                               utils::movable_function<void(std::error_code)>)>;

class staggered_tcp_connect_handle
{
public:
  virtual ~staggered_tcp_connect_handle() = default;
  virtual void cancel() = 0;
};

// Starts one TCP connect immediately and one more each interval while none has connected, up to
// the timeout-capped attempt limit. The first connected socket wins; all losing sockets are closed
// and every provisional socket is registered with inherited_stream_registry.
auto
start_staggered_tcp_connect(
  asio::io_context& ctx,
  asio::strand<asio::io_context::executor_type> strand,
  const asio::ip::tcp::endpoint& endpoint,
  staggered_connect_options options,
  utils::movable_function<void(std::error_code, std::shared_ptr<asio::ip::tcp::socket>)>&& handler,
  tcp_connect_dialer dialer = {}) -> std::shared_ptr<staggered_tcp_connect_handle>;

struct tcp_socket_options {
  bool no_delay{ true };
  bool enable_tcp_keep_alive{ true };
  std::chrono::milliseconds tcp_keep_alive_idle{ std::chrono::seconds{ 15 } };
  std::chrono::milliseconds tcp_keep_alive_probe_interval{ std::chrono::seconds{ 5 } };
  std::uint32_t tcp_keep_alive_count{ 3 };
  std::optional<std::chrono::milliseconds> tcp_user_timeout{};
};

struct applied_tcp_socket_options {
  std::optional<bool> no_delay{};
  std::optional<bool> keep_alive{};
  std::optional<int> keep_alive_idle_seconds{};
  std::optional<int> keep_alive_probe_interval_seconds{};
  std::optional<int> keep_alive_count{};
  std::optional<int> tcp_user_timeout_ms{};
  std::optional<int> tcp_rxt_conndroptime_seconds{};
  std::optional<int> tcp_persist_timeout_seconds{};
};

[[nodiscard]] auto
make_tcp_socket_options(const cluster_options& options) noexcept -> tcp_socket_options;

[[nodiscard]] auto
effective_tcp_user_timeout(const tcp_socket_options& options) noexcept -> std::chrono::milliseconds;

void
warn_if_tcp_user_timeout_mismatches_keep_alive(const tcp_socket_options& options);

void
apply_tcp_socket_options(asio::basic_socket<asio::ip::tcp>& socket,
                         const tcp_socket_options& options,
                         std::string_view log_prefix);

[[nodiscard]] auto
inspect_tcp_socket_options(const asio::basic_socket<asio::ip::tcp>& socket)
  -> std::optional<applied_tcp_socket_options>;

class stream_impl
{
protected:
  asio::io_context& ctx_;
  inherited_stream_registry& inherited_;
  asio::strand<asio::io_context::executor_type> strand_;
  bool tls_;
  std::string id_{};
  std::atomic<std::uint64_t> generation_{ 1 };
  // Identifies the process that opened this socket. close() compares it against
  // the process running at that moment to tell a socket inherited across fork(2)
  // apart from one this process opened itself, because an inherited socket must not
  // be shut down: shutdown(2) acts on the open file description, which fork(2)
  // shares, so it would tear down a connection the parent is still using.
  std::int64_t owner_pid_;
  tcp_socket_options socket_options_{};

  void advance_generation() noexcept
  {
    generation_.fetch_add(1, std::memory_order_acq_rel);
  }

public:
  stream_impl(asio::io_context& ctx, bool is_tls, tcp_socket_options socket_options = {});

  virtual ~stream_impl() = default;

  [[nodiscard]] auto log_prefix() const -> std::string_view;

  [[nodiscard]] auto is_tls() const noexcept -> bool
  {
    return tls_;
  }

  [[nodiscard]] auto id() const -> const std::string&;

  [[nodiscard]] auto generation() const noexcept -> std::uint64_t
  {
    return generation_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto socket_options() const noexcept -> const tcp_socket_options&
  {
    return socket_options_;
  }

  [[nodiscard]] auto get_executor() const noexcept
  {
    return strand_;
  }

  [[nodiscard]] virtual auto local_endpoint() const -> asio::ip::tcp::endpoint = 0;

  [[nodiscard]] virtual auto is_open() const -> bool = 0;

  // Whether the last async_connect() got past TCP, to the TLS handshake. Used on the strand.
  [[nodiscard]] virtual auto reached_tls() const -> bool
  {
    return false;
  }

  // Protocol version and cipher suite, once the TLS handshake has completed.
  [[nodiscard]] virtual auto tls_session() const -> std::string
  {
    return {};
  }

  virtual void close(utils::movable_function<void(std::error_code)>&& handler) = 0;

  // `hostname` is the canonical name the caller intends to reach; TLS streams use
  // it to verify the server certificate's identity (SAN/CN) and to set SNI.
  virtual void async_connect(const asio::ip::tcp::resolver::results_type::endpoint_type& endpoint,
                             const std::string& hostname,
                             utils::movable_function<void(std::error_code)>&& handler) = 0;

  virtual void async_connect_staggered(
    const asio::ip::tcp::resolver::results_type::endpoint_type& endpoint,
    const std::string& hostname,
    staggered_connect_options /* options */,
    utils::movable_function<void(std::error_code)>&& handler)
  {
    async_connect(endpoint, hostname, std::move(handler));
  }

  virtual void async_write(
    const_buffer_span buffers,
    utils::movable_function<void(std::error_code, std::size_t)>&& handler) = 0;

  virtual void async_read_some(
    asio::mutable_buffer buffer,
    utils::movable_function<void(std::error_code, std::size_t)>&& handler) = 0;
};

class plain_stream_impl : public stream_impl
{
private:
  struct slot {
    std::shared_ptr<asio::ip::tcp::socket> stream;
    std::weak_ptr<staggered_tcp_connect_handle> active_connect;
    std::atomic<bool> open{ false };
    std::atomic<std::uint64_t> generation{ 1 };
    std::atomic<std::uint64_t> closed_generation{ 0 };
  };
  // Immutable handle to the strand-owned socket slot; close() captures a copy so it can run safely
  // on strand_ even if the owning session destroys plain_stream_impl before the close executes.
  std::shared_ptr<slot> slot_;

public:
  explicit plain_stream_impl(asio::io_context& ctx, tcp_socket_options socket_options = {});

  [[nodiscard]] auto local_endpoint() const -> asio::ip::tcp::endpoint override;

  [[nodiscard]] auto is_open() const -> bool override;

  [[nodiscard]] auto inspect_tcp_socket_options() const
    -> std::optional<applied_tcp_socket_options>;

  void close(utils::movable_function<void(std::error_code)>&& handler) override;

  void async_connect(const asio::ip::tcp::resolver::results_type::endpoint_type& endpoint,
                     const std::string& hostname,
                     utils::movable_function<void(std::error_code)>&& handler) override;

  void async_connect_staggered(const asio::ip::tcp::resolver::results_type::endpoint_type& endpoint,
                               const std::string& hostname,
                               staggered_connect_options options,
                               utils::movable_function<void(std::error_code)>&& handler) override;

  void async_write(const_buffer_span buffers,
                   utils::movable_function<void(std::error_code, std::size_t)>&& handler) override;

  void async_read_some(
    asio::mutable_buffer buffer,
    utils::movable_function<void(std::error_code, std::size_t)>&& handler) override;
};

class tls_stream_impl : public stream_impl
{
private:
  struct slot {
    std::shared_ptr<asio::ssl::stream<asio::ip::tcp::socket>> stream;
    bool reached_tls{ false };
    std::weak_ptr<staggered_tcp_connect_handle> active_connect;
    std::atomic<bool> open{ false };
    std::atomic<std::uint64_t> generation{ 1 };
    std::atomic<std::uint64_t> closed_generation{ 0 };
  };
  tls_context_provider& tls_;
  std::shared_ptr<slot> slot_;

public:
  tls_stream_impl(asio::io_context& ctx,
                  tls_context_provider& tls,
                  tcp_socket_options socket_options = {});

  [[nodiscard]] auto local_endpoint() const -> asio::ip::tcp::endpoint override;

  [[nodiscard]] auto reached_tls() const -> bool override
  {
    return slot_->reached_tls;
  }

  [[nodiscard]] auto tls_session() const -> std::string override;

  [[nodiscard]] auto is_open() const -> bool override;

  [[nodiscard]] auto inspect_tcp_socket_options() const
    -> std::optional<applied_tcp_socket_options>;

  void close(utils::movable_function<void(std::error_code)>&& handler) override;

  void async_connect(const asio::ip::tcp::resolver::results_type::endpoint_type& endpoint,
                     const std::string& hostname,
                     utils::movable_function<void(std::error_code)>&& handler) override;

  void async_connect_staggered(const asio::ip::tcp::resolver::results_type::endpoint_type& endpoint,
                               const std::string& hostname,
                               staggered_connect_options options,
                               utils::movable_function<void(std::error_code)>&& handler) override;

  void async_write(const_buffer_span buffers,
                   utils::movable_function<void(std::error_code, std::size_t)>&& handler) override;

  void async_read_some(
    asio::mutable_buffer buffer,
    utils::movable_function<void(std::error_code, std::size_t)>&& handler) override;
};

} // namespace couchbase::core::io
