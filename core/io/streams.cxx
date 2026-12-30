/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-2024 Couchbase, Inc.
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

#include "streams.hxx"

#include "steady_clock_utils.hxx"

#include "core/cluster_options.hxx"
#include "core/logger/logger.hxx"
#include "core/utils/instance_id.hxx"
#include "core/utils/process_id.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/buffer.hpp>
#include <asio/dispatch.hpp>
#include <asio/error.hpp>
#include <asio/execution_context.hpp>
#include <asio/post.hpp>
#include <asio/socket_base.hpp>
#include <asio/ssl.hpp>
#include <asio/ssl/host_name_verification.hpp>
#include <asio/steady_timer.hpp>
#include <asio/write.hpp>
// ERR_get_error()/SSL_* come from the OpenSSL or BoringSSL headers pulled in by
// <asio/ssl.hpp>; do not include <openssl/*.h> directly so the static BoringSSL
// build (which ships its own headers) keeps working, matching core/io/mcbp_session.cxx.

#include <algorithm>
#include <cerrno>
#include <limits>
#include <memory>
#include <mutex>

#if defined(_WIN32)
#include <mstcpip.h>
#else
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace couchbase::core::io
{
auto
to_string(connection_stage stage) -> std::string_view
{
  switch (stage) {
    case connection_stage::tcp:
      return "tcp";
    case connection_stage::tls:
      return "tls";
    case connection_stage::hello:
      return "hello";
    case connection_stage::auth:
      return "auth";
    case connection_stage::select_bucket:
      return "select_bucket";
    default:
      return "none";
  }
}

auto
to_string(connect_failure failure) -> std::string_view
{
  switch (failure) {
    case connect_failure::connect_timeout:
      return "ConnectTimeout";
    case connect_failure::connection_refused:
      return "ConnectionRefused";
    case connect_failure::tls_failure:
      return "TlsFailure";
    case connect_failure::authentication_failure:
      return "AuthenticationFailure";
    case connect_failure::bucket_not_accessible:
      return "BucketNotAccessible";
    case connect_failure::bucket_not_on_node:
      return "BucketNotOnNode";
    default:
      return "Other";
  }
}

auto
classify_connect_failure(std::error_code ec, connection_stage stage) -> connect_failure
{
  if (ec == errc::common::unambiguous_timeout || ec == asio::error::timed_out) {
    return connect_failure::connect_timeout;
  }
  if (ec == asio::error::connection_refused) {
    return connect_failure::connection_refused;
  }
  // With TLS 1.3 the server can reject the client certificate as late as the hello stage.
  if (stage == connection_stage::tls || ec.category() == asio::error::get_ssl_category()) {
    return connect_failure::tls_failure;
  }
  if (ec == errc::common::authentication_failure) {
    return connect_failure::authentication_failure;
  }
  if (ec == errc::common::bucket_not_found) {
    return connect_failure::bucket_not_accessible;
  }
  if (ec == errc::network::configuration_not_available) {
    return connect_failure::bucket_not_on_node;
  }
  return connect_failure::other;
}

auto
describe_connect_failure(std::error_code ec, bool reached_tls) -> std::string
{
  const auto stage = reached_tls ? connection_stage::tls : connection_stage::tcp;
  return fmt::format(
    "at stage {}: {}", to_string(stage), to_string(classify_connect_failure(ec, stage)));
}

void
log_connection_event(logger::level level, const std::string& line)
{
  try {
    COUCHBASE_LOG(__FILE__, __LINE__, COUCHBASE_LOGGER_FUNCTION, level, "{}", line);
  } catch (...) {
    return;
  }
}

namespace
{
/**
 * Release a socket this process inherited across fork(2), without disturbing the
 * connection the parent is still using.
 *
 * Two things differ from the ordinary close path, and both matter:
 *
 *  * No shutdown(2). It acts on the open file description, which fork(2) shares,
 *    so it would send FIN and break the parent's connection. close(2) drops only
 *    our own descriptor; the peer sees nothing.
 *  * release() before closing, rather than asio's close(). asio's close() skips
 *    EPOLL_CTL_DEL on the assumption that closing a descriptor removes its epoll
 *    registration. Per epoll(7) that happens only once *every* descriptor
 *    referring to the description is closed -- and the parent still holds one --
 *    so the registration would outlive the descriptor_state asio recycles, which
 *    is precisely the stale-pointer shape the reactor faults on. release() emits
 *    the EPOLL_CTL_DEL explicitly and hands back the raw descriptor to close.
 *
 * release() also completes any outstanding asynchronous operations on this socket
 * with operation_aborted, which is what we want: those reads belong to the parent.
 */
// Takes the basic_socket base rather than a concrete socket type, so the same code serves the
// plain socket, a TLS stream's lowest_layer(), whose type is that base, and the DNS client's
// sockets.
template<typename Protocol>
void
detach_inherited_socket(asio::basic_socket<Protocol>& socket, asio::error_code& ec)
{
  if (!socket.is_open()) {
    ec = asio::error::bad_descriptor;
    return;
  }

  const auto handle = socket.release(ec);
  if (ec) {
    // Report it. Do not reach for asio's close() here: that is the very call
    // whose epoll behaviour makes it unsafe on an inherited descriptor, and the
    // descriptor goes away when this process exits anyway.
    return;
  }

#if defined(_WIN32)
  // Unreachable: without fork(2) no socket is ever inherited, so the owner pid
  // always matches and close() never takes this path.
  (void)handle;
  ec = asio::error::operation_not_supported;
#else
  if (::close(handle) != 0) {
    ec.assign(errno, asio::error::get_system_category());
  }
#endif
}

template<int Level, int Name, typename ValueType = int>
class typed_socket_option
{
public:
  typed_socket_option() noexcept = default;

  explicit typed_socket_option(ValueType value) noexcept
    : value_(value)
  {
  }

  [[nodiscard]] auto value() const noexcept -> ValueType
  {
    return value_;
  }

  template<typename Protocol>
  [[nodiscard]] auto level(const Protocol& /* protocol */) const noexcept -> int
  {
    return Level;
  }

  template<typename Protocol>
  [[nodiscard]] auto name(const Protocol& /* protocol */) const noexcept -> int
  {
    return Name;
  }

  template<typename Protocol>
  [[nodiscard]] auto data(const Protocol& /* protocol */) noexcept -> ValueType*
  {
    return &value_;
  }

  template<typename Protocol>
  [[nodiscard]] auto data(const Protocol& /* protocol */) const noexcept -> const ValueType*
  {
    return &value_;
  }

  template<typename Protocol>
  [[nodiscard]] auto size(const Protocol& /* protocol */) const noexcept -> std::size_t
  {
    return sizeof(value_);
  }

  template<typename Protocol>
  void resize(const Protocol& /* protocol */, std::size_t new_size) noexcept
  {
    (void)new_size;
  }

private:
  ValueType value_{};
};

template<typename TargetType>
[[nodiscard]] constexpr auto
to_clamped_seconds(std::chrono::milliseconds ms) noexcept -> TargetType
{
  const auto raw = ms.count();
  const auto secs = (raw / 1'000) + ((raw % 1'000) != 0 ? 1 : 0);
  constexpr auto max_val = static_cast<std::int64_t>(std::numeric_limits<TargetType>::max());
  return static_cast<TargetType>(std::min<std::int64_t>(secs, max_val));
}

template<typename TargetType>
[[nodiscard]] constexpr auto
to_clamped_milliseconds(std::chrono::milliseconds ms) noexcept -> TargetType
{
  constexpr auto max_val = static_cast<std::int64_t>(std::numeric_limits<TargetType>::max());
  return static_cast<TargetType>(std::min<std::int64_t>(ms.count(), max_val));
}

template<typename TargetType>
[[nodiscard]] constexpr auto
to_clamped_count(std::uint32_t count) noexcept -> TargetType
{
  constexpr auto max_val = static_cast<std::uint64_t>(std::numeric_limits<TargetType>::max());
  return static_cast<TargetType>(std::min<std::uint64_t>(count, max_val));
}

template<int Level, int Name, typename ValueType = int>
auto
set_typed_option(asio::basic_socket<asio::ip::tcp>& socket,
                 ValueType value,
                 std::string_view opt_name,
                 std::string_view log_prefix) -> std::error_code
{
  std::error_code ec{};
  socket.set_option(typed_socket_option<Level, Name, ValueType>{ value }, ec);
  if (ec) {
    CB_LOG_DEBUG(
      "[{}] failed to set {}={}: {} ({})", log_prefix, opt_name, value, ec.value(), ec.message());
  } else {
    CB_LOG_TRACE("[{}] set {}={}", log_prefix, opt_name, value);
  }
  return ec;
}

template<int Level, int Name, typename ValueType = int>
auto
get_typed_option(const asio::basic_socket<asio::ip::tcp>& socket) -> std::optional<int>
{
  typed_socket_option<Level, Name, ValueType> opt{};
  std::error_code ec{};
  socket.get_option(opt, ec);
  if (ec) {
    return std::nullopt;
  }
  return static_cast<int>(opt.value());
}

#if defined(_WIN32)
void
apply_windows_keep_alive_ioctl(asio::basic_socket<asio::ip::tcp>& socket,
                               const tcp_socket_options& options,
                               std::string_view log_prefix)
{
  // Windows default keep-alive timings when a field is configured to 0 (OS default).
  constexpr u_long default_win_keep_alive_idle_ms = 7'200'000;
  constexpr u_long default_win_keep_alive_interval_ms = 1'000;

  tcp_keepalive vals{};
  vals.onoff = 1;
  vals.keepalivetime = options.tcp_keep_alive_idle > std::chrono::milliseconds::zero()
                         ? to_clamped_milliseconds<u_long>(options.tcp_keep_alive_idle)
                         : default_win_keep_alive_idle_ms;
  vals.keepaliveinterval =
    options.tcp_keep_alive_probe_interval > std::chrono::milliseconds::zero()
      ? to_clamped_milliseconds<u_long>(options.tcp_keep_alive_probe_interval)
      : default_win_keep_alive_interval_ms;

  DWORD bytes_returned = 0;
  const int rc = ::WSAIoctl(socket.native_handle(),
                            SIO_KEEPALIVE_VALS,
                            &vals,
                            static_cast<DWORD>(sizeof(vals)),
                            nullptr,
                            0,
                            &bytes_returned,
                            nullptr,
                            nullptr);
  if (rc != 0) {
    const std::error_code ec{ ::WSAGetLastError(), std::system_category() };
    CB_LOG_DEBUG("[{}] failed to apply SIO_KEEPALIVE_VALS (idle={}ms, interval={}ms): {} ({})",
                 log_prefix,
                 vals.keepalivetime,
                 vals.keepaliveinterval,
                 ec.value(),
                 ec.message());
  } else {
    CB_LOG_TRACE("[{}] set SIO_KEEPALIVE_VALS (idle={}ms, interval={}ms)",
                 log_prefix,
                 vals.keepalivetime,
                 vals.keepaliveinterval);
  }
}
#endif
} // namespace

auto
make_tcp_socket_options(const cluster_options& options) noexcept -> tcp_socket_options
{
  return {
    true,
    options.enable_tcp_keep_alive,
    options.tcp_keep_alive_interval,
    options.tcp_keep_alive_probe_interval,
    options.tcp_keep_alive_count,
    options.tcp_user_timeout,
  };
}

auto
effective_tcp_user_timeout(const tcp_socket_options& options) noexcept -> std::chrono::milliseconds
{
  if (options.tcp_user_timeout.has_value()) {
    return *options.tcp_user_timeout;
  }
  if (!options.enable_tcp_keep_alive ||
      options.tcp_keep_alive_idle <= std::chrono::milliseconds::zero() ||
      options.tcp_keep_alive_probe_interval <= std::chrono::milliseconds::zero() ||
      options.tcp_keep_alive_count == 0) {
    return std::chrono::milliseconds::zero();
  }
  const auto idle_ms = options.tcp_keep_alive_idle.count();
  const auto probe_ms = options.tcp_keep_alive_probe_interval.count();
  const auto count = static_cast<std::int64_t>(options.tcp_keep_alive_count);
  constexpr auto max_ms = std::numeric_limits<std::chrono::milliseconds::rep>::max();
  if (probe_ms > (max_ms - idle_ms) / count) {
    return std::chrono::milliseconds{ max_ms };
  }
  return std::chrono::milliseconds{ idle_ms + (probe_ms * count) };
}

void
warn_if_tcp_user_timeout_mismatches_keep_alive(const tcp_socket_options& options)
{
  if (!options.tcp_user_timeout.has_value()) {
    return;
  }
  const auto user_timeout = *options.tcp_user_timeout;
  if (user_timeout < std::chrono::milliseconds::zero()) {
    CB_LOG_WARNING("tcp_user_timeout is negative ({}ms); leaving OS kernel default in place",
                   user_timeout.count());
    return;
  }
  if (user_timeout == std::chrono::milliseconds::zero() || !options.enable_tcp_keep_alive ||
      options.tcp_keep_alive_idle <= std::chrono::milliseconds::zero()) {
    return;
  }
  if (user_timeout < options.tcp_keep_alive_idle) {
    CB_LOG_WARNING(
      "tcp_user_timeout ({}ms) is shorter than tcp_keep_alive_interval ({}ms); on Linux, an idle "
      "connection will abort after a single unanswered keep-alive probe regardless of "
      "tcp_keep_alive_count",
      user_timeout.count(),
      options.tcp_keep_alive_idle.count());
    return;
  }
  if (options.tcp_keep_alive_probe_interval > std::chrono::milliseconds::zero() &&
      options.tcp_keep_alive_count > 0) {
    auto derived_opts = options;
    derived_opts.tcp_user_timeout.reset();
    const auto keep_alive_budget = effective_tcp_user_timeout(derived_opts);
    if (user_timeout != keep_alive_budget) {
      CB_LOG_DEBUG("tcp_user_timeout ({}ms) differs from idle + probe_interval * count ({}ms); on "
                   "Linux, TCP_USER_TIMEOUT overrides TCP_KEEPCNT on idle connections",
                   user_timeout.count(),
                   keep_alive_budget.count());
    }
  }
}

void
apply_tcp_socket_options(asio::basic_socket<asio::ip::tcp>& socket,
                         const tcp_socket_options& options,
                         std::string_view log_prefix)
{
  if (!socket.is_open()) {
    return;
  }

  {
    std::error_code ec{};
    socket.set_option(asio::ip::tcp::no_delay{ options.no_delay }, ec);
    if (ec) {
      CB_LOG_DEBUG("[{}] failed to set TCP_NODELAY={}: {} ({})",
                   log_prefix,
                   options.no_delay,
                   ec.value(),
                   ec.message());
    }
  }
  {
    std::error_code ec{};
    socket.set_option(asio::socket_base::keep_alive{ options.enable_tcp_keep_alive }, ec);
    if (ec) {
      CB_LOG_DEBUG("[{}] failed to set SO_KEEPALIVE={}: {} ({})",
                   log_prefix,
                   options.enable_tcp_keep_alive,
                   ec.value(),
                   ec.message());
    }
  }

  if (options.enable_tcp_keep_alive) {
    if (options.tcp_keep_alive_idle < std::chrono::milliseconds::zero()) {
      CB_LOG_WARNING("[{}] ignoring negative tcp_keep_alive_interval ({}ms)",
                     log_prefix,
                     options.tcp_keep_alive_idle.count());
    }
    if (options.tcp_keep_alive_probe_interval < std::chrono::milliseconds::zero()) {
      CB_LOG_WARNING("[{}] ignoring negative tcp_keep_alive_probe_interval ({}ms)",
                     log_prefix,
                     options.tcp_keep_alive_probe_interval.count());
    }

#if defined(_WIN32)
    bool need_ioctl_fallback = false;
    const bool want_idle = options.tcp_keep_alive_idle > std::chrono::milliseconds::zero();
    const bool want_intvl =
      options.tcp_keep_alive_probe_interval > std::chrono::milliseconds::zero();

    if (want_idle) {
#if defined(TCP_KEEPIDLE)
      const auto ec = set_typed_option<IPPROTO_TCP, TCP_KEEPIDLE, DWORD>(
        socket, to_clamped_seconds<DWORD>(options.tcp_keep_alive_idle), "TCP_KEEPIDLE", log_prefix);
      if (ec.value() == WSAENOPROTOOPT || ec.value() == WSAEINVAL) {
        need_ioctl_fallback = true;
      }
#else
      need_ioctl_fallback = true;
#endif
    }
    if (want_intvl) {
#if defined(TCP_KEEPINTVL)
      const auto ec = set_typed_option<IPPROTO_TCP, TCP_KEEPINTVL, DWORD>(
        socket,
        to_clamped_seconds<DWORD>(options.tcp_keep_alive_probe_interval),
        "TCP_KEEPINTVL",
        log_prefix);
      if (ec.value() == WSAENOPROTOOPT || ec.value() == WSAEINVAL) {
        need_ioctl_fallback = true;
      }
#else
      need_ioctl_fallback = true;
#endif
    }
    if (need_ioctl_fallback) {
      apply_windows_keep_alive_ioctl(socket, options, log_prefix);
    }
    if (options.tcp_keep_alive_count > 0) {
#if defined(TCP_KEEPCNT)
      (void)set_typed_option<IPPROTO_TCP, TCP_KEEPCNT, DWORD>(
        socket, to_clamped_count<DWORD>(options.tcp_keep_alive_count), "TCP_KEEPCNT", log_prefix);
#endif
    }
#else
    if (options.tcp_keep_alive_idle > std::chrono::milliseconds::zero()) {
#if defined(TCP_KEEPIDLE)
      (void)set_typed_option<IPPROTO_TCP, TCP_KEEPIDLE>(
        socket, to_clamped_seconds<int>(options.tcp_keep_alive_idle), "TCP_KEEPIDLE", log_prefix);
#elif defined(TCP_KEEPALIVE) && defined(__APPLE__)
      (void)set_typed_option<IPPROTO_TCP, TCP_KEEPALIVE>(
        socket, to_clamped_seconds<int>(options.tcp_keep_alive_idle), "TCP_KEEPALIVE", log_prefix);
#endif
    }
    if (options.tcp_keep_alive_probe_interval > std::chrono::milliseconds::zero()) {
#if defined(TCP_KEEPINTVL)
      (void)set_typed_option<IPPROTO_TCP, TCP_KEEPINTVL>(
        socket,
        to_clamped_seconds<int>(options.tcp_keep_alive_probe_interval),
        "TCP_KEEPINTVL",
        log_prefix);
#endif
    }
    if (options.tcp_keep_alive_count > 0) {
#if defined(TCP_KEEPCNT)
      (void)set_typed_option<IPPROTO_TCP, TCP_KEEPCNT>(
        socket, to_clamped_count<int>(options.tcp_keep_alive_count), "TCP_KEEPCNT", log_prefix);
#endif
    }
#endif
  }

  const auto user_timeout = effective_tcp_user_timeout(options);
  if (user_timeout < std::chrono::milliseconds::zero()) {
    CB_LOG_WARNING(
      "[{}] ignoring negative tcp_user_timeout ({}ms)", log_prefix, user_timeout.count());
  } else if (user_timeout > std::chrono::milliseconds::zero()) {
#if defined(TCP_USER_TIMEOUT)
    (void)set_typed_option<IPPROTO_TCP, TCP_USER_TIMEOUT>(
      socket, to_clamped_milliseconds<int>(user_timeout), "TCP_USER_TIMEOUT", log_prefix);
#elif defined(__APPLE__)
#if defined(TCP_RXT_CONNDROPTIME)
    (void)set_typed_option<IPPROTO_TCP, TCP_RXT_CONNDROPTIME>(
      socket, to_clamped_seconds<int>(user_timeout), "TCP_RXT_CONNDROPTIME", log_prefix);
#endif
#if defined(PERSIST_TIMEOUT)
    (void)set_typed_option<IPPROTO_TCP, PERSIST_TIMEOUT>(
      socket, to_clamped_seconds<int>(user_timeout), "PERSIST_TIMEOUT", log_prefix);
#endif
#elif defined(_WIN32)
#if defined(TCP_MAXRTMS)
    const auto ec = set_typed_option<IPPROTO_TCP, TCP_MAXRTMS, DWORD>(
      socket, to_clamped_milliseconds<DWORD>(user_timeout), "TCP_MAXRTMS", log_prefix);
#if defined(TCP_MAXRT)
    if (ec.value() == WSAENOPROTOOPT) {
      (void)set_typed_option<IPPROTO_TCP, TCP_MAXRT, DWORD>(
        socket, to_clamped_seconds<DWORD>(user_timeout), "TCP_MAXRT", log_prefix);
    }
#else
    (void)ec;
#endif
#elif defined(TCP_MAXRT)
    (void)set_typed_option<IPPROTO_TCP, TCP_MAXRT, DWORD>(
      socket, to_clamped_seconds<DWORD>(user_timeout), "TCP_MAXRT", log_prefix);
#endif
#else
    CB_LOG_DEBUG("[{}] tcp_user_timeout ({}ms) is not supported on this platform",
                 log_prefix,
                 user_timeout.count());
#endif
  }
}

auto
inspect_tcp_socket_options(const asio::basic_socket<asio::ip::tcp>& socket)
  -> std::optional<applied_tcp_socket_options>
{
  if (!socket.is_open()) {
    return std::nullopt;
  }
  applied_tcp_socket_options out{};
  {
    asio::ip::tcp::no_delay opt{};
    std::error_code ec{};
    socket.get_option(opt, ec);
    if (!ec) {
      out.no_delay = opt.value();
    }
  }
  {
    asio::socket_base::keep_alive opt{};
    std::error_code ec{};
    socket.get_option(opt, ec);
    if (!ec) {
      out.keep_alive = opt.value();
    }
  }
#if defined(_WIN32)
#if defined(TCP_KEEPIDLE)
  out.keep_alive_idle_seconds = get_typed_option<IPPROTO_TCP, TCP_KEEPIDLE, DWORD>(socket);
#endif
#if defined(TCP_KEEPINTVL)
  out.keep_alive_probe_interval_seconds =
    get_typed_option<IPPROTO_TCP, TCP_KEEPINTVL, DWORD>(socket);
#endif
#if defined(TCP_KEEPCNT)
  out.keep_alive_count = get_typed_option<IPPROTO_TCP, TCP_KEEPCNT, DWORD>(socket);
#endif
#if defined(TCP_MAXRTMS)
  out.tcp_user_timeout_ms = get_typed_option<IPPROTO_TCP, TCP_MAXRTMS, DWORD>(socket);
#endif
#if defined(TCP_MAXRT)
  out.tcp_rxt_conndroptime_seconds = get_typed_option<IPPROTO_TCP, TCP_MAXRT, DWORD>(socket);
#endif
#else
#if defined(TCP_KEEPIDLE)
  out.keep_alive_idle_seconds = get_typed_option<IPPROTO_TCP, TCP_KEEPIDLE>(socket);
#elif defined(TCP_KEEPALIVE) && defined(__APPLE__)
  out.keep_alive_idle_seconds = get_typed_option<IPPROTO_TCP, TCP_KEEPALIVE>(socket);
#endif
#if defined(TCP_KEEPINTVL)
  out.keep_alive_probe_interval_seconds = get_typed_option<IPPROTO_TCP, TCP_KEEPINTVL>(socket);
#endif
#if defined(TCP_KEEPCNT)
  out.keep_alive_count = get_typed_option<IPPROTO_TCP, TCP_KEEPCNT>(socket);
#endif
#if defined(TCP_USER_TIMEOUT)
  out.tcp_user_timeout_ms = get_typed_option<IPPROTO_TCP, TCP_USER_TIMEOUT>(socket);
#elif defined(__APPLE__)
#if defined(TCP_RXT_CONNDROPTIME)
  out.tcp_rxt_conndroptime_seconds = get_typed_option<IPPROTO_TCP, TCP_RXT_CONNDROPTIME>(socket);
#endif
#if defined(PERSIST_TIMEOUT)
  out.tcp_persist_timeout_seconds = get_typed_option<IPPROTO_TCP, PERSIST_TIMEOUT>(socket);
#endif
#endif
#endif
  return out;
}

auto
configure_tls_handshake(asio::ssl::stream<asio::ip::tcp::socket>& stream,
                        const std::string& hostname) -> std::error_code
{
  if (hostname.empty()) {
    // Fail closed: a TLS client connection must have a hostname to verify the
    // server's identity against. Returning success here would silently fall back
    // to CA-only validation -- the CWE-297 problem this function exists to prevent.
    return asio::error::make_error_code(asio::error::invalid_argument);
  }

  // Send SNI so that name-based / multi-tenant TLS endpoints present the correct
  // certificate for this hostname.
  {
    // SSL_set_tlsext_host_name() is a macro that expands to an internal C-style
    // cast to void*, which trips -Wold-style-cast; suppress it locally.
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wold-style-cast"
#endif
    ERR_clear_error();
    const auto sni_result = SSL_set_tlsext_host_name(stream.native_handle(), hostname.c_str());
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif
    if (sni_result != 1) {
      // Prefer the underlying SSL reason (if any) so failures are diagnosable,
      // and fall back to a generic error when the SSL error queue is empty.
      if (const auto reason = ERR_get_error(); reason != 0) {
        return { static_cast<int>(reason), asio::error::get_ssl_category() };
      }
      return asio::error::make_error_code(asio::error::invalid_argument);
    }
  }

  // Verify that the presented certificate actually identifies `hostname`
  // (SAN/CN). asio::ssl::verify_peer on its own only validates the certificate
  // chain, not the name. In verify_none mode OpenSSL ignores the callback
  // result, so this has no effect there.
  std::error_code ec{};
  stream.set_verify_callback(asio::ssl::host_name_verification(hostname), ec);
  return ec;
}

// The sockets of one io_context, each with the process that opened it. Held weakly: a socket also
// lives in the handlers that use it, such as a close posted before a fork, and is found there too.
class inherited_stream_registry : public asio::execution_context::service
{
public:
  static inline asio::execution_context::id id{};

  explicit inherited_stream_registry(asio::execution_context& ctx)
    : asio::execution_context::service(ctx)
  {
  }

  void add(const std::shared_ptr<asio::ip::tcp::socket>& socket,
           const std::shared_ptr<std::atomic<bool>>& open_flag = {})
  {
    const std::scoped_lock lock(mutex_);
    prune();
    for (auto& existing : plain_) {
      if (auto locked = existing.stream.lock(); locked && locked.get() == socket.get()) {
        if (open_flag) {
          existing.open_flag = open_flag;
        }
        return;
      }
    }
    plain_.push_back({ socket, open_flag, utils::current_process_id() });
  }

  void add(const std::shared_ptr<asio::ssl::stream<asio::ip::tcp::socket>>& stream,
           const std::shared_ptr<std::atomic<bool>>& open_flag = {})
  {
    const std::scoped_lock lock(mutex_);
    prune();
    tls_.push_back({ stream, open_flag, utils::current_process_id() });
  }

  void add(const std::shared_ptr<asio::ip::udp::socket>& socket)
  {
    const std::scoped_lock lock(mutex_);
    prune();
    udp_.push_back({ socket, {}, utils::current_process_id() });
  }

  // The detach result needs no handling. asio's reactive release() fails only on a socket that is
  // not open, which is skipped here, and once it succeeds the socket is out of the reactor with its
  // operations aborted, so a failed close(2) cannot let anything run on the parent's connection.
  void detach_inherited()
  {
    const auto pid = utils::current_process_id();
    const std::scoped_lock lock(mutex_);
    for (const auto& [weak, weak_open, owner_pid] : plain_) {
      if (auto socket = weak.lock(); socket && owner_pid != pid && socket->is_open()) {
        asio::error_code ec{};
        detach_inherited_socket(*socket, ec);
        if (auto open = weak_open.lock(); open) {
          open->store(false, std::memory_order_release);
        }
      }
    }
    for (const auto& [weak, weak_open, owner_pid] : tls_) {
      if (auto stream = weak.lock();
          stream && owner_pid != pid && stream->lowest_layer().is_open()) {
        asio::error_code ec{};
        detach_inherited_socket(stream->lowest_layer(), ec);
        if (auto open = weak_open.lock(); open) {
          open->store(false, std::memory_order_release);
        }
      }
    }
    for (const auto& [weak, weak_open, owner_pid] : udp_) {
      if (auto socket = weak.lock(); socket && owner_pid != pid && socket->is_open()) {
        asio::error_code ec{};
        detach_inherited_socket(*socket, ec);
        if (auto open = weak_open.lock(); open) {
          open->store(false, std::memory_order_release);
        }
      }
    }
    prune();
  }

private:
  template<typename Stream>
  struct entry {
    std::weak_ptr<Stream> stream;
    std::weak_ptr<std::atomic<bool>> open_flag;
    std::int64_t owner_pid{};
  };

  void shutdown() override
  {
  }

  void prune()
  {
    const auto expired = [](const auto& e) {
      return e.stream.expired();
    };
    plain_.erase(std::remove_if(plain_.begin(), plain_.end(), expired), plain_.end());
    tls_.erase(std::remove_if(tls_.begin(), tls_.end(), expired), tls_.end());
    udp_.erase(std::remove_if(udp_.begin(), udp_.end(), expired), udp_.end());
  }

  std::mutex mutex_{};
  std::vector<entry<asio::ip::tcp::socket>> plain_{};
  std::vector<entry<asio::ssl::stream<asio::ip::tcp::socket>>> tls_{};
  std::vector<entry<asio::ip::udp::socket>> udp_{};
};

void
detach_inherited_sockets(asio::io_context& ctx)
{
  if (asio::has_service<inherited_stream_registry>(ctx)) {
    asio::use_service<inherited_stream_registry>(static_cast<asio::execution_context&>(ctx))
      .detach_inherited();
  }
}

void
register_inherited_socket(asio::io_context& ctx,
                          const std::shared_ptr<asio::ip::tcp::socket>& socket)
{
  asio::use_service<inherited_stream_registry>(static_cast<asio::execution_context&>(ctx))
    .add(socket);
}

void
register_inherited_socket(asio::io_context& ctx,
                          const std::shared_ptr<asio::ip::udp::socket>& socket)
{
  asio::use_service<inherited_stream_registry>(static_cast<asio::execution_context&>(ctx))
    .add(socket);
}

auto
compute_staggered_attempt_limit(std::size_t max_attempts,
                                std::chrono::milliseconds interval,
                                std::chrono::milliseconds timeout) noexcept -> std::size_t
{
  if (max_attempts <= 1 || interval <= std::chrono::milliseconds::zero() || timeout <= interval) {
    return 1;
  }
  const auto max_intervals = (timeout.count() - 1) / interval.count();
  const auto capped = static_cast<std::size_t>(max_intervals) + 1U;
  return std::min(max_attempts, capped);
}

namespace
{
auto
is_hard_connect_error(std::error_code ec) noexcept -> bool
{
  return ec == asio::error::connection_refused || ec == asio::error::network_unreachable ||
         ec == asio::error::host_unreachable || ec == asio::error::network_down ||
         ec == std::errc::address_not_available || ec == asio::error::access_denied ||
         ec == asio::error::address_family_not_supported || ec == asio::error::operation_aborted;
}

class staggered_tcp_connect_op
  : public staggered_tcp_connect_handle
  , public std::enable_shared_from_this<staggered_tcp_connect_op>
{
public:
  using completion_handler =
    utils::movable_function<void(std::error_code, std::shared_ptr<asio::ip::tcp::socket>)>;

  staggered_tcp_connect_op(asio::io_context& ctx,
                           asio::strand<asio::io_context::executor_type> strand,
                           asio::ip::tcp::endpoint endpoint,
                           staggered_connect_options options,
                           completion_handler&& handler,
                           tcp_connect_dialer dialer)
    : inherited_(
        asio::use_service<inherited_stream_registry>(static_cast<asio::execution_context&>(ctx)))
    , strand_(std::move(strand))
    , endpoint_(std::move(endpoint))
    , max_attempts_(
        compute_staggered_attempt_limit(options.max_attempts, options.interval, options.timeout))
    , interval_(options.interval)
    , start_time_(std::chrono::steady_clock::now())
    , deadline_(saturating_steady_expiry(start_time_, options.timeout))
    , owner_pid_(utils::current_process_id())
    , dialer_(std::move(dialer))
    , handler_(std::move(handler))
    , stagger_timer_(strand_)
  {
    sockets_.reserve(max_attempts_);
  }

  void start()
  {
    asio::dispatch(strand_, [self = shared_from_this()]() {
      if (self->finished_) {
        return;
      }
      self->start_attempt();
      self->arm_stagger_timer();
    });
  }

  void cancel() override
  {
    asio::dispatch(strand_, [self = shared_from_this()]() {
      if (self->finished_) {
        return;
      }
      self->finished_ = true;
      self->stagger_timer_.cancel();
      self->close_all_except(nullptr);
      if (auto h = std::move(self->handler_); h) {
        asio::post(self->strand_, [h = std::move(h)]() mutable {
          h(asio::error::operation_aborted, nullptr);
        });
      }
    });
  }

private:
  void close_socket(const std::shared_ptr<asio::ip::tcp::socket>& sock) const
  {
    if (!sock || !sock->is_open()) {
      return;
    }
    asio::error_code ec{};
    if (owner_pid_ != utils::current_process_id()) {
      detach_inherited_socket(*sock, ec);
    } else {
      sock->close(ec);
    }
  }

  void close_all_except(const asio::ip::tcp::socket* winner)
  {
    for (const auto& sock : sockets_) {
      if (sock.get() != winner) {
        close_socket(sock);
      }
    }
    sockets_.clear();
  }

  void arm_stagger_timer()
  {
    if (finished_ || attempts_started_ >= max_attempts_) {
      return;
    }
    const auto step = clamp_steady_duration(interval_);
    const auto attempts = static_cast<std::chrono::steady_clock::rep>(attempts_started_);
    const auto max_rep = std::chrono::steady_clock::duration::max().count();
    const auto offset = (step.count() > 0 && attempts > max_rep / step.count())
                          ? std::chrono::steady_clock::duration::max()
                          : step * attempts;
    const auto next_fire = saturating_steady_expiry(start_time_, offset);
    if (next_fire >= deadline_) {
      return;
    }
    stagger_timer_armed_ = true;
    stagger_timer_.expires_at(next_fire);
    stagger_timer_.async_wait([self = shared_from_this()](std::error_code ec) {
      self->stagger_timer_armed_ = false;
      if (ec == asio::error::operation_aborted || self->finished_) {
        return;
      }
      if (std::chrono::steady_clock::now() >= self->deadline_ ||
          self->attempts_started_ >= self->max_attempts_) {
        if (self->sockets_.empty() && self->last_error_) {
          self->finished_ = true;
          if (auto h = std::move(self->handler_); h) {
            h(self->last_error_, nullptr);
          }
        }
        return;
      }
      self->start_attempt();
      self->arm_stagger_timer();
    });
  }

  void start_attempt()
  {
    const auto attempt_index = attempts_started_++;
    auto sock = std::make_shared<asio::ip::tcp::socket>(strand_);
    inherited_.add(sock);
    sockets_.push_back(sock);

    if (dialer_) {
      auto on_done = [self = shared_from_this(), sock](std::error_code ec) mutable {
        auto strand = self->strand_;
        asio::post(strand, [self = std::move(self), sock = std::move(sock), ec]() mutable {
          self->on_attempt_done(std::move(sock), ec);
        });
      };
      dialer_(sock, endpoint_, attempt_index, std::move(on_done));
      return;
    }

    std::error_code open_ec{};
    sock->open(endpoint_.protocol(), open_ec);
    if (open_ec) {
      asio::post(strand_, [self = shared_from_this(), sock = std::move(sock), open_ec]() mutable {
        self->on_attempt_done(std::move(sock), open_ec);
      });
      return;
    }
    sock->async_connect(endpoint_, [self = shared_from_this(), sock](std::error_code ec) mutable {
      self->on_attempt_done(std::move(sock), ec);
    });
  }

  void on_attempt_done(std::shared_ptr<asio::ip::tcp::socket> sock, std::error_code ec)
  {
    if (finished_) {
      close_socket(sock);
      return;
    }
    if (ec) {
      if (is_hard_connect_error(ec)) {
        finished_ = true;
        stagger_timer_armed_ = false;
        stagger_timer_.cancel();
        close_all_except(nullptr);
        close_socket(sock);
        if (auto h = std::move(handler_); h) {
          h(ec, nullptr);
        }
        return;
      }
      close_socket(sock);
      sockets_.erase(std::remove(sockets_.begin(), sockets_.end(), sock), sockets_.end());
      last_error_ = ec;
      if (sockets_.empty() && !stagger_timer_armed_) {
        finished_ = true;
        if (auto h = std::move(handler_); h) {
          h(last_error_, nullptr);
        }
      }
      return;
    }
    finished_ = true;
    stagger_timer_armed_ = false;
    stagger_timer_.cancel();
    close_all_except(sock.get());
    if (auto h = std::move(handler_); h) {
      h({}, std::move(sock));
    }
  }

  inherited_stream_registry& inherited_;
  asio::strand<asio::io_context::executor_type> strand_;
  asio::ip::tcp::endpoint endpoint_;
  std::size_t max_attempts_;
  std::chrono::milliseconds interval_;
  std::chrono::steady_clock::time_point start_time_;
  std::chrono::steady_clock::time_point deadline_;
  std::int64_t owner_pid_;
  tcp_connect_dialer dialer_;
  completion_handler handler_;
  asio::steady_timer stagger_timer_;
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> sockets_{};
  std::size_t attempts_started_{ 0 };
  bool stagger_timer_armed_{ false };
  std::error_code last_error_{};
  bool finished_{ false };
};
} // namespace

auto
start_staggered_tcp_connect(
  asio::io_context& ctx,
  asio::strand<asio::io_context::executor_type> strand,
  const asio::ip::tcp::endpoint& endpoint,
  staggered_connect_options options,
  utils::movable_function<void(std::error_code, std::shared_ptr<asio::ip::tcp::socket>)>&& handler,
  tcp_connect_dialer dialer) -> std::shared_ptr<staggered_tcp_connect_handle>
{
  auto op = std::make_shared<staggered_tcp_connect_op>(
    ctx, std::move(strand), endpoint, options, std::move(handler), std::move(dialer));
  op->start();
  return op;
}

stream_impl::stream_impl(asio::io_context& ctx, bool is_tls, tcp_socket_options socket_options)
  : ctx_(ctx)
  , inherited_(
      asio::use_service<inherited_stream_registry>(static_cast<asio::execution_context&>(ctx)))
  , strand_(asio::make_strand(ctx))
  , tls_(is_tls)
  , id_(utils::random_hex_id())
  , owner_pid_(utils::current_process_id())
  , socket_options_(socket_options)
{
}

auto
stream_impl::log_prefix() const -> std::string_view
{
  return tls_ ? "tls" : "plain";
}

auto
stream_impl::id() const -> const std::string&
{
  return id_;
}

plain_stream_impl::plain_stream_impl(asio::io_context& ctx, tcp_socket_options socket_options)
  : stream_impl(ctx, false, socket_options)
  , slot_(std::make_shared<slot>())
{
  slot_->stream = std::make_shared<asio::ip::tcp::socket>(strand_);
  inherited_.add(slot_->stream, std::shared_ptr<std::atomic<bool>>(slot_, &slot_->open));
}

auto
plain_stream_impl::local_endpoint() const -> asio::ip::tcp::endpoint
{
  if (!slot_->stream) {
    return {};
  }
  std::error_code ec;
  auto res = slot_->stream->local_endpoint(ec);
  if (ec) {
    return {};
  }
  return res;
}

auto
plain_stream_impl::is_open() const -> bool
{
  return slot_->open.load(std::memory_order_acquire);
}

void
plain_stream_impl::close(utils::movable_function<void(std::error_code)>&& handler)
{
  const auto target_gen = slot_->generation.load(std::memory_order_acquire);
  slot_->closed_generation.store(target_gen, std::memory_order_release);
  slot_->open.store(false, std::memory_order_release);
  // A read or write pending on the closed socket captured the old generation, so mcbp_session
  // ignores its completion.
  advance_generation();
  id_ = utils::random_hex_id();
  return asio::post(
    strand_,
    [slot = slot_, target_gen, owner_pid = owner_pid_, handler = std::move(handler)]() mutable {
      if (slot->generation.load(std::memory_order_acquire) != target_gen) {
        return handler(asio::error::bad_descriptor);
      }
      slot->open.store(false, std::memory_order_release);
      auto active_connect = slot->active_connect.lock();
      slot->active_connect.reset();
      if (active_connect) {
        active_connect->cancel();
      }
      auto stream = std::move(slot->stream);
      if (!stream) {
        return handler(active_connect ? std::error_code{} : asio::error::bad_descriptor);
      }
      asio::error_code ec{};
      // Decide here rather than when this was posted: io_.stop() at fork_prepare
      // does not drain the queue, so a close queued before the fork runs in the
      // child once the io_context is restarted, and there the answer differs.
      if (owner_pid != utils::current_process_id()) {
        detach_inherited_socket(*stream, ec);
      } else {
        stream->shutdown(asio::socket_base::shutdown_both, ec);
        stream->close(ec);
      }
      handler(ec);
    });
}

auto
plain_stream_impl::inspect_tcp_socket_options() const -> std::optional<applied_tcp_socket_options>
{
  if (!slot_->stream) {
    return std::nullopt;
  }
  return couchbase::core::io::inspect_tcp_socket_options(*slot_->stream);
}

void
plain_stream_impl::async_connect(
  const asio::ip::tcp::resolver::results_type::endpoint_type& endpoint,
  const std::string& /* hostname */,
  utils::movable_function<void(std::error_code)>&& handler)
{
  if (!slot_->stream) {
    slot_->generation.fetch_add(1, std::memory_order_acq_rel);
    slot_->stream = std::make_shared<asio::ip::tcp::socket>(strand_);
    inherited_.add(slot_->stream, std::shared_ptr<std::atomic<bool>>(slot_, &slot_->open));
  }
  auto slot = slot_;
  auto stream = slot->stream;
  const auto gen = slot->generation.load(std::memory_order_acquire);
  if (!stream->is_open()) {
    std::error_code open_ec{};
    stream->open(endpoint.protocol(), open_ec);
  }
  if (slot->closed_generation.load(std::memory_order_acquire) != gen) {
    slot->open.store(stream->is_open(), std::memory_order_release);
  }
  stream->async_connect(endpoint,
                        [slot = std::move(slot),
                         stream,
                         gen,
                         socket_options = socket_options_,
                         prefix = log_prefix(),
                         handler = std::move(handler)](auto ec) mutable {
                          if (slot->closed_generation.load(std::memory_order_acquire) == gen ||
                              slot->stream != stream) {
                            return handler(asio::error::operation_aborted);
                          }
                          slot->open.store(stream->is_open(), std::memory_order_release);
                          if (!ec) {
                            apply_tcp_socket_options(*stream, socket_options, prefix);
                          }
                          return handler(ec);
                        });
}

void
plain_stream_impl::async_connect_staggered(
  const asio::ip::tcp::resolver::results_type::endpoint_type& endpoint,
  const std::string& /* hostname */,
  staggered_connect_options options,
  utils::movable_function<void(std::error_code)>&& handler)
{
  auto slot = slot_;
  const auto gen = slot->generation.fetch_add(1, std::memory_order_acq_rel) + 1;
  if (slot->closed_generation.load(std::memory_order_acquire) != gen) {
    slot->open.store(true, std::memory_order_release);
  }
  auto& ctx = ctx_;
  auto& inherited = inherited_;
  auto strand = strand_;
  const auto owner_pid = owner_pid_;
  const auto socket_options = socket_options_;
  const auto prefix = log_prefix();
  asio::dispatch(
    strand,
    [&ctx,
     &inherited,
     strand,
     owner_pid,
     socket_options,
     prefix,
     slot = std::move(slot),
     gen,
     endpoint,
     options,
     handler = std::move(handler)]() mutable {
      if (slot->closed_generation.load(std::memory_order_acquire) == gen ||
          slot->generation.load(std::memory_order_acquire) != gen) {
        slot->open.store(false, std::memory_order_release);
        return handler(asio::error::operation_aborted);
      }
      if (auto prev = slot->active_connect.lock(); prev) {
        slot->active_connect.reset();
        prev->cancel();
      }
      slot->stream.reset();

      slot->active_connect = start_staggered_tcp_connect(
        ctx,
        strand,
        endpoint,
        options,
        [&inherited, owner_pid, socket_options, prefix, slot, gen, handler = std::move(handler)](
          std::error_code ec, std::shared_ptr<asio::ip::tcp::socket> winner) mutable {
          if (slot->closed_generation.load(std::memory_order_acquire) == gen ||
              slot->generation.load(std::memory_order_acquire) != gen) {
            if (winner && winner->is_open()) {
              asio::error_code close_ec{};
              if (owner_pid != utils::current_process_id()) {
                detach_inherited_socket(*winner, close_ec);
              } else {
                winner->close(close_ec);
              }
            }
            return handler(asio::error::operation_aborted);
          }
          slot->active_connect.reset();
          if (ec || !winner) {
            slot->open.store(false, std::memory_order_release);
            return handler(ec ? ec : asio::error::operation_aborted);
          }
          apply_tcp_socket_options(*winner, socket_options, prefix);
          slot->stream = std::move(winner);
          inherited.add(slot->stream, std::shared_ptr<std::atomic<bool>>(slot, &slot->open));
          slot->open.store(slot->stream->is_open(), std::memory_order_release);
          return handler({});
        });
    });
}

void
plain_stream_impl::async_write(
  const_buffer_span buffers,
  utils::movable_function<void(std::error_code, std::size_t)>&& handler)
{
  if (!is_open() || !slot_->stream || !slot_->stream->is_open()) {
    return asio::post(strand_, [handler = std::move(handler)]() mutable {
      handler(asio::error::bad_descriptor, {});
    });
  }
  auto stream = slot_->stream;
  return asio::async_write(
    *stream,
    buffers,
    [stream, handler = std::move(handler)](auto ec, auto bytes_transferred) mutable {
      return handler(ec, bytes_transferred);
    });
}

void
plain_stream_impl::async_read_some(
  asio::mutable_buffer buffer,
  utils::movable_function<void(std::error_code, std::size_t)>&& handler)
{
  if (!is_open() || !slot_->stream || !slot_->stream->is_open()) {
    return asio::post(strand_, [handler = std::move(handler)]() mutable {
      handler(asio::error::bad_descriptor, {});
    });
  }
  auto stream = slot_->stream;
  return stream->async_read_some(
    buffer, [stream, handler = std::move(handler)](auto ec, auto bytes_transferred) mutable {
      return handler(ec, bytes_transferred);
    });
}

tls_stream_impl::tls_stream_impl(asio::io_context& ctx,
                                 tls_context_provider& tls,
                                 tcp_socket_options socket_options)
  : stream_impl(ctx, true, socket_options)
  , tls_(tls)
  , slot_(std::make_shared<slot>())
{
  slot_->stream = std::make_shared<asio::ssl::stream<asio::ip::tcp::socket>>(
    asio::ip::tcp::socket(strand_), *tls_.get_ctx());
  inherited_.add(slot_->stream, std::shared_ptr<std::atomic<bool>>(slot_, &slot_->open));
}

auto
tls_stream_impl::local_endpoint() const -> asio::ip::tcp::endpoint
{
  if (!slot_->stream) {
    return {};
  }
  std::error_code ec;
  auto res = slot_->stream->lowest_layer().local_endpoint(ec);
  if (ec) {
    return {};
  }
  return res;
}

auto
tls_stream_impl::tls_session() const -> std::string
{
  if (!slot_->stream) {
    return {};
  }
  const auto* ssl = slot_->stream->native_handle();
  return std::string{ SSL_get_version(ssl) } + ", " + SSL_get_cipher_name(ssl);
}

auto
tls_stream_impl::is_open() const -> bool
{
  return slot_->open.load(std::memory_order_acquire);
}

void
tls_stream_impl::close(utils::movable_function<void(std::error_code)>&& handler)
{
  const auto target_gen = slot_->generation.load(std::memory_order_acquire);
  slot_->closed_generation.store(target_gen, std::memory_order_release);
  slot_->open.store(false, std::memory_order_release);
  // A read or write pending on the closed socket captured the old generation, so mcbp_session
  // ignores its completion.
  advance_generation();
  id_ = utils::random_hex_id();
  return asio::post(
    strand_,
    [slot = slot_, target_gen, owner_pid = owner_pid_, handler = std::move(handler)]() mutable {
      if (slot->generation.load(std::memory_order_acquire) != target_gen) {
        return handler(asio::error::bad_descriptor);
      }
      slot->open.store(false, std::memory_order_release);
      auto active_connect = slot->active_connect.lock();
      slot->active_connect.reset();
      if (active_connect) {
        active_connect->cancel();
      }
      auto stream = std::move(slot->stream);
      if (!stream) {
        return handler(active_connect ? std::error_code{} : asio::error::bad_descriptor);
      }
      asio::error_code ec{};
      // See plain_stream_impl::close(): the inheritance test belongs here, not at
      // post time.
      if (owner_pid != utils::current_process_id()) {
        detach_inherited_socket(stream->lowest_layer(), ec);
      } else {
        stream->lowest_layer().shutdown(asio::socket_base::shutdown_both, ec);
        stream->lowest_layer().close(ec);
      }
      handler(ec);
    });
}

auto
tls_stream_impl::inspect_tcp_socket_options() const -> std::optional<applied_tcp_socket_options>
{
  if (!slot_->stream) {
    return std::nullopt;
  }
  return couchbase::core::io::inspect_tcp_socket_options(slot_->stream->lowest_layer());
}

void
tls_stream_impl::async_connect(const asio::ip::tcp::resolver::results_type::endpoint_type& endpoint,
                               const std::string& hostname,
                               utils::movable_function<void(std::error_code)>&& handler)
{
  if (!slot_->stream) {
    slot_->generation.fetch_add(1, std::memory_order_acq_rel);
    slot_->stream = std::make_shared<asio::ssl::stream<asio::ip::tcp::socket>>(
      asio::ip::tcp::socket(strand_), *tls_.get_ctx());
    inherited_.add(slot_->stream, std::shared_ptr<std::atomic<bool>>(slot_, &slot_->open));
  }
  auto slot = slot_;
  slot->reached_tls = false;
  auto stream = slot->stream;
  const auto gen = slot->generation.load(std::memory_order_acquire);
  if (!stream->lowest_layer().is_open()) {
    std::error_code open_ec{};
    stream->lowest_layer().open(endpoint.protocol(), open_ec);
  }
  if (slot->closed_generation.load(std::memory_order_acquire) != gen) {
    slot->open.store(stream->lowest_layer().is_open(), std::memory_order_release);
  }
  stream->lowest_layer().async_connect(
    endpoint,
    // hostname is copied into the closure (owning std::string) so the async
    // handler does not depend on the caller's argument lifetime.
    [slot = std::move(slot),
     stream,
     gen,
     socket_options = socket_options_,
     prefix = log_prefix(),
     hostname = hostname,
     handler = std::move(handler)](std::error_code ec_connect) mutable {
      if (slot->closed_generation.load(std::memory_order_acquire) == gen ||
          slot->stream != stream) {
        return handler(asio::error::operation_aborted);
      }
      slot->open.store(stream->lowest_layer().is_open(), std::memory_order_release);
      if (ec_connect) {
        return handler(ec_connect);
      }
      apply_tcp_socket_options(stream->lowest_layer(), socket_options, prefix);
      slot->reached_tls = true;
      // Verify the server's identity against `hostname` (SAN/CN) and set SNI
      // before the handshake.
      if (auto ec_identity = configure_tls_handshake(*stream, hostname); ec_identity) {
        return handler(ec_identity);
      }
      stream->async_handshake(asio::ssl::stream_base::client,
                              [slot = std::move(slot), stream, gen, handler = std::move(handler)](
                                std::error_code ec_handshake) mutable {
                                if (slot->closed_generation.load(std::memory_order_acquire) ==
                                      gen ||
                                    slot->stream != stream) {
                                  return handler(asio::error::operation_aborted);
                                }
                                return handler(ec_handshake);
                              });
    });
}

void
tls_stream_impl::async_connect_staggered(
  const asio::ip::tcp::resolver::results_type::endpoint_type& endpoint,
  const std::string& hostname,
  staggered_connect_options options,
  utils::movable_function<void(std::error_code)>&& handler)
{
  auto slot = slot_;
  const auto gen = slot->generation.fetch_add(1, std::memory_order_acq_rel) + 1;
  if (slot->closed_generation.load(std::memory_order_acquire) != gen) {
    slot->open.store(true, std::memory_order_release);
  }
  auto& ctx = ctx_;
  auto& inherited = inherited_;
  auto ssl_ctx = tls_.get_ctx();
  auto strand = strand_;
  const auto owner_pid = owner_pid_;
  const auto socket_options = socket_options_;
  const auto prefix = log_prefix();
  asio::dispatch(
    strand,
    [&ctx,
     &inherited,
     ssl_ctx = std::move(ssl_ctx),
     strand,
     owner_pid,
     socket_options,
     prefix,
     slot = std::move(slot),
     gen,
     endpoint,
     hostname = hostname,
     options,
     handler = std::move(handler)]() mutable {
      if (slot->closed_generation.load(std::memory_order_acquire) == gen ||
          slot->generation.load(std::memory_order_acquire) != gen) {
        slot->open.store(false, std::memory_order_release);
        return handler(asio::error::operation_aborted);
      }
      slot->reached_tls = false;
      if (auto prev = slot->active_connect.lock(); prev) {
        slot->active_connect.reset();
        prev->cancel();
      }
      slot->stream.reset();

      slot->active_connect = start_staggered_tcp_connect(
        ctx,
        strand,
        endpoint,
        options,
        [&inherited,
         ssl_ctx = std::move(ssl_ctx),
         owner_pid,
         socket_options,
         prefix,
         slot,
         gen,
         hostname = std::move(hostname),
         handler = std::move(handler)](std::error_code ec_connect,
                                       std::shared_ptr<asio::ip::tcp::socket> winner) mutable {
          if (slot->closed_generation.load(std::memory_order_acquire) == gen ||
              slot->generation.load(std::memory_order_acquire) != gen) {
            if (winner && winner->is_open()) {
              asio::error_code close_ec{};
              if (owner_pid != utils::current_process_id()) {
                detach_inherited_socket(*winner, close_ec);
              } else {
                winner->close(close_ec);
              }
            }
            return handler(asio::error::operation_aborted);
          }
          slot->active_connect.reset();
          if (ec_connect || !winner) {
            slot->open.store(false, std::memory_order_release);
            return handler(ec_connect ? ec_connect : asio::error::operation_aborted);
          }
          auto ssl_stream = std::make_shared<asio::ssl::stream<asio::ip::tcp::socket>>(
            std::move(*winner), *ssl_ctx);
          slot->stream = ssl_stream;
          inherited.add(ssl_stream, std::shared_ptr<std::atomic<bool>>(slot, &slot->open));
          slot->open.store(ssl_stream->lowest_layer().is_open(), std::memory_order_release);
          apply_tcp_socket_options(ssl_stream->lowest_layer(), socket_options, prefix);
          slot->reached_tls = true;
          if (auto ec_identity = configure_tls_handshake(*ssl_stream, hostname); ec_identity) {
            return handler(ec_identity);
          }
          ssl_stream->async_handshake(
            asio::ssl::stream_base::client,
            [slot = std::move(slot), ssl_stream, gen, handler = std::move(handler)](
              std::error_code ec_handshake) mutable {
              if (slot->closed_generation.load(std::memory_order_acquire) == gen ||
                  slot->stream != ssl_stream) {
                return handler(asio::error::operation_aborted);
              }
              return handler(ec_handshake);
            });
        });
    });
}

void
tls_stream_impl::async_write(const_buffer_span buffers,
                             utils::movable_function<void(std::error_code, std::size_t)>&& handler)
{
  if (!is_open() || !slot_->stream || !slot_->stream->lowest_layer().is_open()) {
    return asio::post(strand_, [handler = std::move(handler)]() mutable {
      handler(asio::error::bad_descriptor, {});
    });
  }
  auto stream = slot_->stream;
  return asio::async_write(
    *stream,
    buffers,
    [stream, handler = std::move(handler)](auto ec, auto bytes_transferred) mutable {
      return handler(ec, bytes_transferred);
    });
}

void
tls_stream_impl::async_read_some(
  asio::mutable_buffer buffer,
  utils::movable_function<void(std::error_code, std::size_t)>&& handler)
{
  if (!is_open() || !slot_->stream || !slot_->stream->lowest_layer().is_open()) {
    return asio::post(strand_, [handler = std::move(handler)]() mutable {
      handler(asio::error::bad_descriptor, {});
    });
  }
  auto stream = slot_->stream;
  return stream->async_read_some(
    buffer, [stream, handler = std::move(handler)](auto ec, auto bytes_transferred) mutable {
      return handler(ec, bytes_transferred);
    });
}
} // namespace couchbase::core::io
