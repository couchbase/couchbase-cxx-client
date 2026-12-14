/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2026-Present Couchbase, Inc.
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

#include "framework/test_registry.hxx"

#include "core/cluster_credentials.hxx"
#include "core/cluster_options.hxx"
#include "core/io/http_context.hxx"
#include "core/io/http_session.hxx"
#include "core/io/query_cache.hxx"
#include "core/io/streams.hxx"
#include "core/logger/logger.hxx"
#include "core/origin.hxx"
#include "core/service_type.hxx"
#include "core/topology/configuration.hxx"

#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/steady_timer.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

namespace couchbase::test
{
namespace
{
class scoped_log_callback
{
public:
  explicit scoped_log_callback(couchbase::core::logger::log_callback cb)
  {
    couchbase::core::logger::register_log_callback(std::move(cb));
  }
  ~scoped_log_callback()
  {
    couchbase::core::logger::unregister_log_callback();
  }
  scoped_log_callback(const scoped_log_callback&) = delete;
  auto operator=(const scoped_log_callback&) -> scoped_log_callback& = delete;
  scoped_log_callback(scoped_log_callback&&) = delete;
  auto operator=(scoped_log_callback&&) -> scoped_log_callback& = delete;
};

enum class connect_mode : std::uint8_t {
  refuse,
  hang,
};

class failing_close_stream : public couchbase::core::io::stream_impl
{
public:
  struct state {
    std::atomic<int> connect_attempts{ 0 };
    std::atomic<int> close_attempts{ 0 };
  };

  failing_close_stream(asio::io_context& ctx, connect_mode mode, std::shared_ptr<state> st)
    : stream_impl(ctx, false)
    , mode_(mode)
    , state_(std::move(st))
  {
  }

  [[nodiscard]] auto local_endpoint() const -> asio::ip::tcp::endpoint override
  {
    return {};
  }

  [[nodiscard]] auto is_open() const -> bool override
  {
    return open_.load(std::memory_order_acquire);
  }

  void close(couchbase::core::utils::movable_function<void(std::error_code)>&& handler) override
  {
    open_.store(false, std::memory_order_release);
    state_->close_attempts.fetch_add(1, std::memory_order_relaxed);
    asio::post(strand_,
               [pending = std::move(pending_connect_), handler = std::move(handler)]() mutable {
                 if (pending) {
                   pending(asio::error::operation_aborted);
                 }
                 handler(asio::error::bad_descriptor);
               });
  }

  void set_options() override
  {
  }

  void async_connect(
    const asio::ip::tcp::resolver::results_type::endpoint_type& /* endpoint */,
    const std::string& /* hostname */,
    couchbase::core::utils::movable_function<void(std::error_code)>&& handler) override
  {
    open_.store(true, std::memory_order_release);
    state_->connect_attempts.fetch_add(1, std::memory_order_relaxed);
    if (mode_ == connect_mode::hang) {
      pending_connect_ = std::move(handler);
      return;
    }
    asio::post(strand_, [handler = std::move(handler)]() mutable {
      handler(asio::error::connection_refused);
    });
  }

  void async_write(
    couchbase::core::io::const_buffer_span /* buffers */,
    couchbase::core::utils::movable_function<void(std::error_code, std::size_t)>&& handler) override
  {
    asio::post(strand_, [handler = std::move(handler)]() mutable {
      handler(asio::error::bad_descriptor, 0);
    });
  }

  void async_read_some(
    asio::mutable_buffer /* buffer */,
    couchbase::core::utils::movable_function<void(std::error_code, std::size_t)>&& handler) override
  {
    asio::post(strand_, [handler = std::move(handler)]() mutable {
      handler(asio::error::bad_descriptor, 0);
    });
  }

private:
  connect_mode mode_;
  std::shared_ptr<state> state_;
  std::atomic<bool> open_{ false };
  couchbase::core::utils::movable_function<void(std::error_code)> pending_connect_{};
};

// Regression for CXXCBC-1192. A close error on the final endpoint logs without dereferencing
// endpoints_.end() and finishes reconnect backoff.
void
run_http_connect_close_error_case(connect_mode mode)
{
  std::atomic<int> close_warnings{ 0 };
  const scoped_log_callback log_guard{ [&close_warnings](
                                         std::string_view msg,
                                         couchbase::core::logger::level lvl,
                                         couchbase::core::logger::log_location /* loc */) {
    if (lvl == couchbase::core::logger::level::warn &&
        msg.find("unable to close socket after exhausting endpoints") != std::string_view::npos) {
      close_warnings.fetch_add(1, std::memory_order_relaxed);
    }
  } };

  asio::io_context io{};
  auto stream_state = std::make_shared<failing_close_stream::state>();

  couchbase::core::cluster_credentials creds{};
  creds.username = "user";
  creds.password = "pass";
  couchbase::core::cluster_options options{};
  // Keep refuse-mode connect_timeout well below reconnect_backoff (500ms) so an uncancelled
  // timer fires during backoff, while leaving headroom for slow runners.
  options.connect_timeout =
    mode == connect_mode::hang ? std::chrono::milliseconds(10) : std::chrono::milliseconds(100);
  couchbase::core::origin origin{ creds, "127.0.0.1", 8091, options };
  couchbase::core::topology::configuration config{};
  couchbase::core::query_cache cache{};
  couchbase::core::http_context http_ctx{ config, options,     cache, "127.0.0.1",
                                          8091,   "127.0.0.1", 8091 };

  auto session = std::make_shared<couchbase::core::io::http_session>(
    couchbase::core::service_type::management,
    "client-id",
    "node-uuid",
    io,
    std::make_unique<failing_close_stream>(io, mode, stream_state),
    origin,
    "127.0.0.1",
    "8091",
    http_ctx,
    /* pool_generation */ 0);

  bool callback_invoked{ false };
  bool timed_out{ false };
  int closes_before_stop = 0;
  asio::steady_timer deadline{ io };
  deadline.expires_after(scaled_budget(std::chrono::seconds(3)));
  deadline.async_wait([&](std::error_code ec) {
    if (!ec) {
      timed_out = true;
      session->stop();
    }
  });

  session->connect([&]() {
    if (!timed_out) {
      closes_before_stop = stream_state->close_attempts.load();
      callback_invoked = true;
      deadline.cancel();
      session->stop();
    }
  });

  io.run();

  assert_false(timed_out, "reconnect backoff completes before the test deadline");
  assert_eq(stream_state->connect_attempts.load(), 1, "single resolved endpoint attempted once");
  assert_eq(closes_before_stop, 1, "failed connect closes the stream once before reconnect");
  assert_eq(close_warnings.load(), 1, "exhausted-endpoint close error logs one warning");
  assert_true(callback_invoked, "session completes reconnect backoff and invokes connect callback");
}

void
a_close_error_after_refused_connect_to_last_endpoint_retries_connect([[maybe_unused]] context& ctx)
{
  run_http_connect_close_error_case(connect_mode::refuse);
}

void
a_close_error_after_connect_timeout_on_last_endpoint_retries_connect([[maybe_unused]] context& ctx)
{
  run_http_connect_close_error_case(connect_mode::hang);
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_close_error_after_refused_connect_to_last_endpoint_retries_connect),
        {},
        timeout::network },
      { CASE(a_close_error_after_connect_timeout_on_last_endpoint_retries_connect),
        {},
        timeout::network },
    },
  };
}

} // namespace couchbase::test
