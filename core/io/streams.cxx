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

#include "core/platform/uuid.h"
#include "core/utils/process_id.hxx"

#include <asio/buffer.hpp>
#include <asio/error.hpp>
#include <asio/execution_context.hpp>
#include <asio/post.hpp>
#include <asio/socket_base.hpp>
#include <asio/ssl.hpp>
#include <asio/ssl/host_name_verification.hpp>
#include <asio/write.hpp>
// ERR_get_error()/SSL_* come from the OpenSSL or BoringSSL headers pulled in by
// <asio/ssl.hpp>; do not include <openssl/*.h> directly so the static BoringSSL
// build (which ships its own headers) keeps working, matching core/io/mcbp_session.cxx.

#include <algorithm>
#include <cerrno>
#include <memory>
#include <mutex>

#if !defined(_WIN32)
#include <unistd.h>
#endif

namespace couchbase::core::io
{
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
} // namespace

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

stream_impl::stream_impl(asio::io_context& ctx, bool is_tls)
  : inherited_(
      asio::use_service<inherited_stream_registry>(static_cast<asio::execution_context&>(ctx)))
  , strand_(asio::make_strand(ctx))
  , tls_(is_tls)
  , id_(uuid::to_string(uuid::random()))
  , owner_pid_(utils::current_process_id())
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

plain_stream_impl::plain_stream_impl(asio::io_context& ctx)
  : stream_impl(ctx, false)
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
  // A read pending on the closed socket captured the old id, so mcbp_session ignores its error.
  id_ = uuid::to_string(uuid::random());
  return asio::post(
    strand_,
    [slot = slot_, target_gen, owner_pid = owner_pid_, handler = std::move(handler)]() mutable {
      if (slot->generation.load(std::memory_order_acquire) != target_gen) {
        return handler(asio::error::bad_descriptor);
      }
      slot->open.store(false, std::memory_order_release);
      auto stream = std::move(slot->stream);
      if (!stream) {
        return handler(asio::error::bad_descriptor);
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

void
plain_stream_impl::set_options()
{
  if (!slot_->stream || !slot_->stream->is_open()) {
    return;
  }
  std::error_code ec{};
  slot_->stream->set_option(asio::ip::tcp::no_delay{ true }, ec);
  slot_->stream->set_option(asio::socket_base::keep_alive{ true }, ec);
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
  stream->async_connect(
    endpoint, [slot = std::move(slot), stream, gen, handler = std::move(handler)](auto ec) mutable {
      if (slot->closed_generation.load(std::memory_order_acquire) == gen ||
          slot->stream != stream) {
        return handler(asio::error::operation_aborted);
      }
      slot->open.store(stream->is_open(), std::memory_order_release);
      return handler(ec);
    });
}

void
plain_stream_impl::async_write(
  const_buffer_span buffers,
  utils::movable_function<void(std::error_code, std::size_t)>&& handler)
{
  if (!is_open() || !slot_->stream || !slot_->stream->is_open()) {
    return handler(asio::error::bad_descriptor, {});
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
    return handler(asio::error::bad_descriptor, {});
  }
  auto stream = slot_->stream;
  return stream->async_read_some(
    buffer, [stream, handler = std::move(handler)](auto ec, auto bytes_transferred) mutable {
      return handler(ec, bytes_transferred);
    });
}

tls_stream_impl::tls_stream_impl(asio::io_context& ctx, tls_context_provider& tls)
  : stream_impl(ctx, true)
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
  // A read pending on the closed socket captured the old id, so mcbp_session ignores its error.
  id_ = uuid::to_string(uuid::random());
  return asio::post(
    strand_,
    [slot = slot_, target_gen, owner_pid = owner_pid_, handler = std::move(handler)]() mutable {
      if (slot->generation.load(std::memory_order_acquire) != target_gen) {
        return handler(asio::error::bad_descriptor);
      }
      slot->open.store(false, std::memory_order_release);
      auto stream = std::move(slot->stream);
      if (!stream) {
        return handler(asio::error::bad_descriptor);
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

void
tls_stream_impl::set_options()
{
  if (!slot_->stream || !slot_->stream->lowest_layer().is_open()) {
    return;
  }
  std::error_code ec{};
  slot_->stream->lowest_layer().set_option(asio::ip::tcp::no_delay{ true }, ec);
  slot_->stream->lowest_layer().set_option(asio::socket_base::keep_alive{ true }, ec);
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
    [slot = std::move(slot), stream, gen, hostname = hostname, handler = std::move(handler)](
      std::error_code ec_connect) mutable {
      if (slot->closed_generation.load(std::memory_order_acquire) == gen ||
          slot->stream != stream) {
        return handler(asio::error::operation_aborted);
      }
      slot->open.store(stream->lowest_layer().is_open(), std::memory_order_release);
      if (ec_connect) {
        return handler(ec_connect);
      }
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
tls_stream_impl::async_write(const_buffer_span buffers,
                             utils::movable_function<void(std::error_code, std::size_t)>&& handler)
{
  if (!is_open() || !slot_->stream || !slot_->stream->lowest_layer().is_open()) {
    return handler(asio::error::bad_descriptor, {});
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
    return handler(asio::error::bad_descriptor, {});
  }
  auto stream = slot_->stream;
  return stream->async_read_some(
    buffer, [stream, handler = std::move(handler)](auto ec, auto bytes_transferred) mutable {
      return handler(ec, bytes_transferred);
    });
}
} // namespace couchbase::core::io
