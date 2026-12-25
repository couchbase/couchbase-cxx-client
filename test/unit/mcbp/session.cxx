/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2024-Present Couchbase, Inc.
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

// log_prefix() and supported_features() take session_info_mutex_ and return a copy, so no caller is
// handed a reference that outlives the lock. supports_feature() and context() read the negotiated
// features from an atomic mask, without the lock.
//
// bootstrap_hello_updates_supported_features_bitmask and
// mcbp_session_bootstrap_validates_scram_step_and_server_verifier bootstrap against a loopback
// listener. a_close_error_after_refused_connect_to_last_endpoint_advances_bootstrap,
// pending_priority_frames_preserve_fifo_ahead_of_post_bootstrap_priority_and_kv, and
// concurrent_priority_submission_cannot_overtake_pending_bootstrap_drain bootstrap over a fake
// stream_impl. The remaining session cases never call bootstrap(), so no socket opens.

#include "framework/test_registry.hxx"

#include "core/crypto/cbcrypto.h"
#include "core/impl/bootstrap_state_listener.hxx"
#include "core/io/mcbp_context.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/io/mcbp_session_unit_test_api.hxx"
#include "core/io/streams.hxx"
#include "core/logger/logger.hxx"
#include "core/origin.hxx"
#include "core/platform/base64.h"
#include "core/protocol/client_opcode.hxx"
#include "core/protocol/cmd_sasl_auth.hxx"
#include "core/protocol/cmd_sasl_list_mechs.hxx"
#include "core/protocol/cmd_sasl_step.hxx"
#include "core/protocol/hello_feature.hxx"
#include "core/protocol/magic.hxx"
#include "core/sasl/client.h"
#include "core/sasl/error.h"
#include "core/utils/byteswap.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/error_codes.hxx>
#include <couchbase/retry_reason.hxx>

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/write.hpp>

#include <type_traits>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using couchbase::core::io::mcbp_session;
using couchbase::core::protocol::hello_feature;

// Default no-op listener for cases that do not inspect bootstrap state reports.
class stub_bootstrap_listener : public couchbase::core::impl::bootstrap_state_listener
{
public:
  void report_bootstrap_error(const std::string& /*endpoint*/, std::error_code /*ec*/) override
  {
  }

  void report_bootstrap_success(const std::vector<std::string>& /*endpoints*/) override
  {
  }

  void register_config_listener(
    std::shared_ptr<couchbase::core::config_listener> /*listener*/) override
  {
  }

  void unregister_config_listener(
    std::shared_ptr<couchbase::core::config_listener> /*listener*/) override
  {
  }
};

// The io_context is never run until stop_and_drain(), so the session performs no network activity.
auto
make_session(asio::io_context& io, std::vector<hello_feature> known_features = {}) -> mcbp_session
{
  auto origin = couchbase::core::origin(
    couchbase::core::cluster_credentials{ "user", "pass" },
    couchbase::core::utils::parse_connection_string("couchbase://127.0.0.1"));
  return { "test-client-id",
           "test-node-uuid",
           io,
           std::move(origin),
           std::make_shared<stub_bootstrap_listener>(),
           std::nullopt,
           std::move(known_features) };
}

// mcbp_session_impl::stop() dispatches cleanup to the io_context strand. Call this before letting
// the session go out of scope, then run the context to drain those tasks so the shared_from_this()
// references they hold are released.
void
stop_and_drain(mcbp_session& session, asio::io_context& io)
{
  session.stop(couchbase::retry_reason::do_not_retry);
  io.run();
}

// Calls stop_and_drain() on every exit from the case, a failing assertion included. The destructor
// of a session that was never stopped calls shared_from_this() and throws std::bad_weak_ptr, which
// terminates the process instead of reporting the failure.
class drain_on_exit
{
public:
  drain_on_exit(mcbp_session& session, asio::io_context& io)
    : session_{ session }
    , io_{ io }
  {
  }
  ~drain_on_exit()
  {
    stop_and_drain(session_, io_);
  }

private:
  mcbp_session& session_;
  asio::io_context& io_;
};

void
log_prefix_is_returned_by_value([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto session = make_session(io);
  const drain_on_exit drain{ session, io };

  // The signature is the subject here, not the value: the accessor reads log_prefix_ under
  // session_info_mutex_, so returning a reference would hand the caller state the lock no longer
  // protects. Initialising a std::string does not catch that -- it compiles and copies from a
  // const& return just as well -- so the type is asserted directly.
  static_assert(std::is_same_v<decltype(session.log_prefix()), std::string>,
                "log_prefix() must return by value: a reference would outlive its lock");
  std::string prefix = session.log_prefix();
  assert_false(prefix.empty(), "a session identifies itself in the log");
}

void
a_session_with_no_known_features_supports_none([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto session = make_session(io, {});
  const drain_on_exit drain{ session, io };

  assert_false(session.supports_feature(hello_feature::collections),
               "a feature that was not negotiated");
  assert_false(session.supports_feature(hello_feature::json), "a feature that was not negotiated");
  assert_true(session.supported_features().empty(), "nothing was negotiated");
}

void
a_session_reports_exactly_the_features_it_was_given([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto session = make_session(io, { hello_feature::collections, hello_feature::json });
  const drain_on_exit drain{ session, io };

  assert_true(session.supports_feature(hello_feature::collections), "a negotiated feature");
  assert_true(session.supports_feature(hello_feature::json), "a negotiated feature");
  assert_false(session.supports_feature(hello_feature::duplex),
               "a feature that was not negotiated");

  const auto features = session.supported_features();
  assert_eq(features.size(), std::size_t{ 2 }, "the negotiated features, and no others");
  assert_true(std::find(features.begin(), features.end(), hello_feature::collections) !=
                features.end(),
              "collections is listed");
  assert_true(std::find(features.begin(), features.end(), hello_feature::json) != features.end(),
              "json is listed");
}

void
the_mcbp_context_reflects_the_known_features([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto session = make_session(io, { hello_feature::collections });
  const drain_on_exit drain{ session, io };

  auto mcbp_ctx = session.context();
  assert_true(mcbp_ctx.supports_feature(hello_feature::collections), "a negotiated feature");
  assert_false(mcbp_ctx.supports_feature(hello_feature::json), "a feature that was not negotiated");
}

void
session_info_accessors_are_safe_under_concurrent_reads([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto session =
    make_session(io, { hello_feature::collections, hello_feature::json, hello_feature::duplex });

  constexpr int num_threads = 8;

  std::vector<std::thread> threads;
  threads.reserve(num_threads);

  std::promise<void> start_gate;
  auto start_future = start_gate.get_future().share();

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&session, start_future]() -> void {
      start_future.wait();
      constexpr int iterations = 1000;
      for (int i = 0; i < iterations; ++i) {
        // log_prefix() and supported_features() take session_info_mutex_; supports_feature() and
        // context() read the atomic mask. A lock taken twice on one path deadlocks here, and the
        // case's timeout is what reports it.
        static_cast<void>(session.log_prefix());
        static_cast<void>(session.supported_features());
        static_cast<void>(session.supports_feature(hello_feature::collections));
        static_cast<void>(session.context());
      }
    });
  }

  start_gate.set_value(); // release all threads at once
  for (auto& th : threads) {
    th.join();
  }
  stop_and_drain(session, io);
}

void
a_freshly_constructed_session_is_neither_stopped_nor_bootstrapped([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto session = make_session(io);
  const drain_on_exit drain{ session, io };
  assert_false(session.is_stopped(), "a session that has not been stopped");
  assert_false(session.is_bootstrapped(), "a session that has not bootstrapped");
}

void
feature_bitmask_supports_high_ordinal_features_including_subdoc_binary_xattr(
  [[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto session = make_session(io,
                              { hello_feature::tls,
                                hello_feature::snappy,
                                hello_feature::collections,
                                hello_feature::preserve_ttl,
                                hello_feature::subdoc_replica_read,
                                hello_feature::subdoc_binary_xattr });
  const drain_on_exit drain{ session, io };

  assert_true(session.supports_feature(hello_feature::tls), "bit 0x02");
  assert_true(session.supports_feature(hello_feature::snappy), "bit 0x0a");
  assert_true(session.supports_feature(hello_feature::collections), "bit 0x12");
  assert_true(session.supports_feature(hello_feature::preserve_ttl), "bit 0x14");
  assert_true(session.supports_feature(hello_feature::subdoc_replica_read), "bit 0x1c");
  assert_true(session.supports_feature(hello_feature::subdoc_binary_xattr),
              "bit 0x21 (> 31 requires 64-bit bitmask)");
  assert_false(session.supports_feature(hello_feature::alt_request_support), "not negotiated");
  assert_false(session.supports_feature(hello_feature::sync_replication), "not negotiated");

  const auto mcbp_ctx = session.context();
  assert_true(mcbp_ctx.supports_feature(hello_feature::subdoc_binary_xattr),
              "mcbp_context bitmask preserves bit 0x21");
  assert_true(mcbp_ctx.supports_feature(hello_feature::collections),
              "mcbp_context bitmask preserves collections");
  assert_false(mcbp_ctx.supports_feature(hello_feature::sync_replication),
               "mcbp_context bitmask rejects non-negotiated feature");
}

void
a_feature_ordinal_beyond_the_mask_width_is_never_supported([[maybe_unused]] context& ctx)
{
  const couchbase::core::mcbp_context all_bits{ ~std::uint64_t{ 0 } };
  const auto beyond = static_cast<hello_feature>(couchbase::core::feature_mask_width);

  assert_eq(couchbase::core::feature_mask_bit(beyond),
            std::uint64_t{ 0 },
            "an ordinal at the mask width has no bit");
  assert_false(all_bits.supports_feature(beyond),
               "an ordinal at the mask width is not supported even when every bit is set");
}

void
the_default_collection_always_resolves_to_uid_zero([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto session = make_session(io, { hello_feature::collections });

  const auto default_uid = session.get_collection_uid("_default._default");
  stop_and_drain(session, io);

  assert_true(default_uid.has_value(), "_default._default is always resolved");
  assert_eq(default_uid.value_or(999U), std::uint32_t{ 0 }, "_default._default has UID 0");
}

void
a_custom_collection_resolves_once_its_uid_is_cached([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto session = make_session(io, { hello_feature::collections });

  const auto before = session.get_collection_uid("inventory.airline");
  session.update_collection_uid("inventory.airline", 42U);
  const auto after = session.get_collection_uid("inventory.airline");
  const auto default_after = session.get_collection_uid("_default._default");
  stop_and_drain(session, io);

  assert_false(before.has_value(), "a custom collection is absent before it is cached");
  assert_true(after.has_value(), "a custom collection resolves after it is cached");
  assert_eq(after.value_or(0U), std::uint32_t{ 42 }, "the cached UID is returned");
  assert_eq(default_after.value_or(999U),
            std::uint32_t{ 0 },
            "caching a custom collection leaves _default._default at UID 0");
}

// send() reads the collection cache on the thread that dispatches the request, often the
// application's, while the I/O thread stores the ID from a GET_COLLECTION_ID reply. Here one thread
// caches new collections and the readers look up the collection being cached. A reader finds no ID
// or the stored one. A UID of 0 for a custom collection would send the request to
// _default._default.
void
a_collection_uid_read_while_it_is_cached_is_absent_or_the_stored_one([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto session = make_session(io, { hello_feature::collections });
  const drain_on_exit drain{ session, io };

  constexpr std::uint32_t num_collections = 10'000;
  constexpr std::uint32_t first_custom_uid = 8;
  constexpr int num_readers = 4;

  // Paths short enough for every standard library's small-string buffer (15 characters in
  // libstdc++), so building and caching them allocates no string storage.
  std::vector<std::string> paths;
  paths.reserve(num_collections);
  for (std::uint32_t i = 0; i < num_collections; ++i) {
    paths.push_back("s.c" + std::to_string(i));
  }

  std::atomic<std::uint32_t> being_cached{ 0 };
  std::atomic_int readers_ready{ 0 };
  std::atomic_bool done{ false };
  std::atomic<std::uint64_t> lookups{ 0 };
  std::atomic<std::uint64_t> wrong_uids{ 0 };

  std::vector<std::thread> readers;
  readers.reserve(num_readers);
  for (int t = 0; t < num_readers; ++t) {
    readers.emplace_back([&]() -> void {
      readers_ready.fetch_add(1, std::memory_order_release);
      std::uint64_t local_lookups = 0;
      std::optional<std::uint32_t> last_looked_up{};
      // One lookup per collection, as soon as the writer starts caching it: the race is during the
      // insert. Taking the lock at most once per update keeps the writer from depending on how fair
      // the platform's mutex is, and yielding while waiting for the next update keeps the readers
      // from starving it on runners with few cores or under valgrind, which runs one thread at a
      // time. The do-while makes at least one lookup per reader.
      do {
        const auto i = being_cached.load(std::memory_order_acquire);
        if (last_looked_up == i) {
          std::this_thread::yield();
          continue;
        }
        last_looked_up = i;
        if (const auto uid = session.get_collection_uid(paths[i]);
            uid.has_value() && uid.value() != first_custom_uid + i) {
          wrong_uids.fetch_add(1, std::memory_order_relaxed);
        }
        ++local_lookups;
      } while (!done.load(std::memory_order_acquire));
      lookups.fetch_add(local_lookups, std::memory_order_relaxed);
    });
  }

  // Start caching only once every reader is running, so the lookups overlap the updates.
  while (readers_ready.load(std::memory_order_acquire) < num_readers) {
    std::this_thread::yield();
  }
  for (std::uint32_t i = 0; i < num_collections; ++i) {
    being_cached.store(i, std::memory_order_release);
    session.update_collection_uid(paths[i], first_custom_uid + i);
  }
  done.store(true, std::memory_order_release);
  for (auto& reader : readers) {
    reader.join();
  }

  assert_true(lookups.load() > 0, "the readers looked up collections while they were cached");
  assert_eq(wrong_uids.load(),
            std::uint64_t{ 0 },
            "a collection being cached reads as absent or as its stored UID, never another");
  for (std::uint32_t i = 0; i < num_collections; ++i) {
    assert_eq(session.get_collection_uid(paths[i]).value_or(0U),
              first_custom_uid + i,
              "every collection resolves to its UID once cached");
  }
}

void
bootstrap_hello_updates_supported_features_bitmask([[maybe_unused]] context& ctx)
{
  asio::io_context server_io{};
  asio::ip::tcp::acceptor acceptor(server_io,
                                   asio::ip::tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
  const auto server_port = acceptor.local_endpoint().port();

  std::thread server_thread([&acceptor]() {
    std::error_code ec;
    asio::ip::tcp::socket sock(acceptor.get_executor());
    acceptor.accept(sock, ec);
    if (ec) {
      return;
    }

    auto send_response = [&sock](std::uint8_t opcode,
                                 std::uint16_t status,
                                 std::uint32_t opaque,
                                 const std::vector<std::uint8_t>& body) -> bool {
      std::array<std::uint8_t, 24> hdr{};
      hdr[0] = 0x81; // client_response magic
      hdr[1] = opcode;
      const auto status_be = couchbase::core::utils::host_to_network(status);
      std::memcpy(hdr.data() + 6, &status_be, sizeof(status_be));
      const auto body_len_be =
        couchbase::core::utils::host_to_network(static_cast<std::uint32_t>(body.size()));
      std::memcpy(hdr.data() + 8, &body_len_be, sizeof(body_len_be));
      std::memcpy(hdr.data() + 12, &opaque, sizeof(opaque));

      std::error_code write_ec;
      asio::write(sock, asio::buffer(hdr), write_ec);
      if (!write_ec && !body.empty()) {
        asio::write(sock, asio::buffer(body), write_ec);
      }
      return !write_ec;
    };

    for (int req_idx = 0; req_idx < 4; ++req_idx) {
      std::array<std::uint8_t, 24> req_hdr{};
      asio::read(sock, asio::buffer(req_hdr), ec);
      if (ec) {
        break;
      }
      const std::uint8_t opcode = req_hdr[1];
      std::uint32_t body_len_be = 0;
      std::memcpy(&body_len_be, req_hdr.data() + 8, sizeof(body_len_be));
      const auto body_len = couchbase::core::utils::network_to_host(body_len_be);
      std::uint32_t opaque = 0;
      std::memcpy(&opaque, req_hdr.data() + 12, sizeof(opaque));

      if (body_len > 0) {
        std::vector<std::uint8_t> req_body(body_len);
        asio::read(sock, asio::buffer(req_body), ec);
        if (ec) {
          break;
        }
      }

      if (opcode == 0x1f) { // hello
        // Negotiate collections (0x0012) and subdoc_binary_xattr (0x0021), dropping snappy (0x000a)
        if (!send_response(opcode, 0x0000, opaque, { 0x00, 0x12, 0x00, 0x21 })) {
          break;
        }
      } else if (opcode == 0x20) { // sasl_list_mechs
        if (!send_response(opcode, 0x0000, opaque, { 'P', 'L', 'A', 'I', 'N' })) {
          break;
        }
      } else if (opcode == 0x21) { // sasl_auth
        if (!send_response(opcode, 0x0000, opaque, {})) {
          break;
        }
      } else if (opcode == 0xb5) { // get_cluster_config
        // 0x0008 == key_value_status_code::no_bucket (completes bucket-less bootstrap)
        send_response(opcode, 0x0008, opaque, {});
        break;
      }
    }
  });

  asio::io_context io{};
  couchbase::core::cluster_credentials creds{ "user", "pass" };
  creds.allowed_sasl_mechanisms = { "PLAIN" };
  auto origin = couchbase::core::origin(std::move(creds),
                                        couchbase::core::utils::parse_connection_string(
                                          "couchbase://127.0.0.1:" + std::to_string(server_port)));
  // Under the case budget, so a mock that stalls the handshake fails the bootstrap assertion
  // rather than the runner's timeout.
  origin.options().bootstrap_timeout = scaled_budget(std::chrono::seconds(2));
  // Seed known_features with snappy; the HELLO response replaces supported_features_mask_ with
  // collections and subdoc_binary_xattr.
  mcbp_session session{ "test-client-id",
                        "test-node-uuid",
                        io,
                        std::move(origin),
                        std::make_shared<stub_bootstrap_listener>(),
                        std::nullopt,
                        { hello_feature::snappy } };

  const bool initial_snappy = session.supports_feature(hello_feature::snappy);
  const bool initial_collections = session.supports_feature(hello_feature::collections);

  std::error_code bootstrap_ec = asio::error::would_block;
  session.bootstrap([&bootstrap_ec, &io, &session](
                      std::error_code ec, const couchbase::core::topology::configuration&) {
    bootstrap_ec = ec;
    asio::post(io, [&session]() {
      session.stop(couchbase::retry_reason::do_not_retry);
    });
  });

  io.run();
  stop_and_drain(session, io);
  server_thread.join();

  assert_true(initial_snappy, "initial feature before HELLO");
  assert_false(initial_collections, "collections not set before HELLO");
  assert_eq(bootstrap_ec, std::error_code{}, "bootstrap succeeds against mock MCBP server");
  assert_false(session.supports_feature(hello_feature::snappy),
               "HELLO response cleared initial snappy bit from supported_features_mask_");
  assert_true(session.supports_feature(hello_feature::collections),
              "HELLO response set collections bit in supported_features_mask_");
  assert_true(
    session.supports_feature(hello_feature::subdoc_binary_xattr),
    "HELLO response set high-ordinal subdoc_binary_xattr bit in supported_features_mask_");

  const auto mcbp_ctx = session.context();
  assert_false(mcbp_ctx.supports_feature(hello_feature::snappy),
               "context() reflects cleared snappy bit after HELLO");
  assert_true(mcbp_ctx.supports_feature(hello_feature::collections),
              "context() reflects negotiated collections bit after HELLO");
  assert_true(mcbp_ctx.supports_feature(hello_feature::subdoc_binary_xattr),
              "context() reflects negotiated subdoc_binary_xattr bit after HELLO");
}

auto
extract_client_nonce(std::string_view client_first) -> std::string
{
  const auto pos = client_first.rfind(",r=");
  return pos == std::string_view::npos ? std::string{}
                                       : std::string{ client_first.substr(pos + 3) };
}

void
scram_step_rejects_a_server_nonce_without_the_client_nonce_prefix([[maybe_unused]] context& ctx)
{
  {
    couchbase::core::sasl::ClientContext sasl(
      [] {
        return std::string{ "user" };
      },
      [] {
        return std::string{ "pass" };
      },
      { "SCRAM-SHA256" });
    auto [start_err, client_first] = sasl.start();
    assert_eq(start_err, couchbase::core::sasl::error::OK, "SCRAM start succeeds");

    auto [step_err, payload] = sasl.step("r=unrelated_server_nonce,s=c2FsdA==,i=4096");
    assert_eq(step_err,
              couchbase::core::sasl::error::BAD_PARAM,
              "server nonce not starting with client nonce is rejected");
  }

  {
    couchbase::core::sasl::ClientContext sasl(
      [] {
        return std::string{ "user" };
      },
      [] {
        return std::string{ "pass" };
      },
      { "SCRAM-SHA256" });
    auto [start_err, client_first] = sasl.start();
    assert_eq(start_err, couchbase::core::sasl::error::OK, "SCRAM start succeeds");
    const auto client_nonce = extract_client_nonce(client_first);

    const auto bare_nonce_msg = "r=" + client_nonce + ",s=c2FsdA==,i=4096";
    auto [step_err, payload] = sasl.step(bare_nonce_msg);
    assert_eq(step_err,
              couchbase::core::sasl::error::BAD_PARAM,
              "server nonce that adds no server portion is rejected");
  }
}

void
scram_step_rejects_non_printable_nonce_or_invalid_salt_without_throwing(
  [[maybe_unused]] context& ctx)
{
  {
    couchbase::core::sasl::ClientContext sasl(
      [] {
        return std::string{ "user" };
      },
      [] {
        return std::string{ "pass" };
      },
      { "SCRAM-SHA256" });
    auto [start_err, client_first] = sasl.start();
    assert_eq(start_err, couchbase::core::sasl::error::OK, "SCRAM start succeeds");
    const auto client_nonce = extract_client_nonce(client_first);

    const std::string bad_nonce_msg =
      "r=" + client_nonce + std::string{ "srv\x01", 4 } + ",s=c2FsdA==,i=4096";
    auto [step_err, payload] = sasl.step(bad_nonce_msg);
    assert_eq(step_err,
              couchbase::core::sasl::error::BAD_PARAM,
              "non-printable character in combined nonce returns BAD_PARAM without throwing");
  }

  {
    couchbase::core::sasl::ClientContext sasl(
      [] {
        return std::string{ "user" };
      },
      [] {
        return std::string{ "pass" };
      },
      { "SCRAM-SHA256" });
    auto [start_err, client_first] = sasl.start();
    assert_eq(start_err, couchbase::core::sasl::error::OK, "SCRAM start succeeds");
    const auto client_nonce = extract_client_nonce(client_first);

    const std::string bad_salt_msg = "r=" + client_nonce + "srv,s=!!!not-base64!!!,i=4096";
    auto [step_err, payload] = sasl.step(bad_salt_msg);
    assert_eq(step_err,
              couchbase::core::sasl::error::BAD_PARAM,
              "invalid base64 salt returns BAD_PARAM without throwing");
  }
}

void
sasl_response_parsers_reject_header_prefixes_larger_than_the_body([[maybe_unused]] context& ctx)
{
  using couchbase::core::key_value_status_code;
  using couchbase::core::protocol::sasl_auth_response_body;
  using couchbase::core::protocol::sasl_step_response_body;

  couchbase::core::protocol::header_buffer auth_hdr{};
  auth_hdr[0] = static_cast<std::byte>(couchbase::core::protocol::magic::client_response);
  auth_hdr[1] = static_cast<std::byte>(sasl_auth_response_body::opcode);

  sasl_auth_response_body auth_resp{};
  assert_false(auth_resp.parse(key_value_status_code::success,
                               auth_hdr,
                               0,
                               50,
                               0,
                               { std::byte{ 'o' }, std::byte{ 'k' } },
                               {}),
               "sasl_auth rejects a header prefix larger than the body");

  couchbase::core::protocol::header_buffer step_hdr{};
  step_hdr[0] = static_cast<std::byte>(couchbase::core::protocol::magic::client_response);
  step_hdr[1] = static_cast<std::byte>(sasl_step_response_body::opcode);

  sasl_step_response_body step_resp{};
  assert_false(step_resp.parse(key_value_status_code::success,
                               step_hdr,
                               0,
                               50,
                               0,
                               { std::byte{ 'o' }, std::byte{ 'k' } },
                               {}),
               "sasl_step rejects a header prefix larger than the body");
}

void
scram_step_rejects_invalid_iteration_counts_and_repeated_or_plain_steps(
  [[maybe_unused]] context& ctx)
{
  const auto check_bad_first_step = [](std::string_view suffix, const char* what) {
    couchbase::core::sasl::ClientContext sasl(
      [] {
        return std::string{ "user" };
      },
      [] {
        return std::string{ "pass" };
      },
      { "SCRAM-SHA256" });
    auto [start_err, client_first] = sasl.start();
    assert_eq(start_err, couchbase::core::sasl::error::OK, "SCRAM start succeeds");
    const auto client_nonce = extract_client_nonce(client_first);
    const std::string challenge = "r=" + client_nonce + std::string{ suffix };
    auto [step_err, payload] = sasl.step(challenge);
    assert_eq(step_err, couchbase::core::sasl::error::BAD_PARAM, what);

    // A subsequent step() call after a failed first step must also return BAD_PARAM without
    // throwing std::logic_error.
    auto [step2_err, payload2] = sasl.step("v=dGVzdA==");
    assert_eq(step2_err,
              couchbase::core::sasl::error::BAD_PARAM,
              "step after failed first step returns BAD_PARAM without throwing");
  };

  check_bad_first_step("srv,s=c2FsdA==,i=-5", "negative iteration count is rejected");
  check_bad_first_step("srv,s=c2FsdA==,i=4294967297",
                       "64-bit overflowing iteration count is rejected");
  check_bad_first_step("srv,s=c2FsdA==,i=4096abc",
                       "iteration count with trailing non-digits is rejected");
  check_bad_first_step("srv,s=c2FsdA==,i=04096", "iteration count with leading zero is rejected");
  check_bad_first_step("srv,s=c2FsdA==,i=2000000",
                       "excessive iteration count above limit is rejected");
  check_bad_first_step("srv with space,s=c2FsdA==,i=4096",
                       "ASCII space in server nonce is rejected per RFC 5802");
  check_bad_first_step("srv,s=c2FsdA==,i=4096,", "trailing comma in attribute list is rejected");

  // PLAIN mechanism step() returns BAD_PARAM instead of throwing std::logic_error.
  couchbase::core::sasl::ClientContext plain_sasl(
    [] {
      return std::string{ "user" };
    },
    [] {
      return std::string{ "pass" };
    },
    { "PLAIN" });
  auto [pstart_err, pstart_payload] = plain_sasl.start();
  assert_eq(pstart_err, couchbase::core::sasl::error::OK, "PLAIN start succeeds");
  auto [pstep_err, pstep_payload] = plain_sasl.step("unexpected");
  assert_eq(pstep_err,
            couchbase::core::sasl::error::BAD_PARAM,
            "PLAIN step returns BAD_PARAM without throwing");
}

void
sasl_list_mechs_validates_prefix_bounds_and_skips_prefix_bytes([[maybe_unused]] context& ctx)
{
  using couchbase::core::key_value_status_code;
  using couchbase::core::protocol::sasl_list_mechs_response_body;

  couchbase::core::protocol::header_buffer hdr{};
  hdr[0] = static_cast<std::byte>(couchbase::core::protocol::magic::client_response);
  hdr[1] = static_cast<std::byte>(sasl_list_mechs_response_body::opcode);

  sasl_list_mechs_response_body oob{};
  assert_false(
    oob.parse(
      key_value_status_code::success, hdr, 0, 50, 0, { std::byte{ 'P' }, std::byte{ 'L' } }, {}),
    "sasl_list_mechs rejects prefix larger than body");

  sasl_list_mechs_response_body with_prefix{};
  const std::vector<std::byte> body{
    std::byte{ 0xff }, std::byte{ 0xff }, std::byte{ 'P' }, std::byte{ 'L' },
    std::byte{ 'A' },  std::byte{ 'I' },  std::byte{ 'N' },
  };
  assert_true(with_prefix.parse(key_value_status_code::success, hdr, 2, 0, 0, body, {}),
              "sasl_list_mechs with framing extras parses");
  assert_eq(with_prefix.supported_mechs(),
            std::vector<std::string>{ "PLAIN" },
            "framing extras are excluded from the first mechanism name");

  sasl_list_mechs_response_body empty_body{};
  assert_true(empty_body.parse(key_value_status_code::success, hdr, 0, 0, 0, {}, {}),
              "empty sasl_list_mechs body parses");
  assert_true(empty_body.supported_mechs().empty(),
              "empty sasl_list_mechs body produces no empty mechanism name");
}

void
scram_start_generates_a_fresh_client_nonce_on_restart([[maybe_unused]] context& ctx)
{
  couchbase::core::sasl::ClientContext sasl(
    [] {
      return std::string{ "user" };
    },
    [] {
      return std::string{ "pass" };
    },
    { "SCRAM-SHA256" });

  auto [start1_err, client_first1_view] = sasl.start();
  assert_eq(start1_err, couchbase::core::sasl::error::OK, "first SCRAM start succeeds");
  const std::string client_first1{ client_first1_view };
  const auto nonce1 = extract_client_nonce(client_first1);
  assert_false(nonce1.empty(), "first client nonce is non-empty");
  assert_eq(nonce1.find(' '), std::string::npos, "client nonce contains no spaces");

  const std::string server_first1 = "r=" + nonce1 + "srv,s=c2FsdA==,i=1";
  auto [step1_err, client_final1] = sasl.step(server_first1);
  assert_eq(step1_err, couchbase::core::sasl::error::CONTINUE, "first server-first step succeeds");

  auto [start2_err, client_first2_view] = sasl.start();
  assert_eq(start2_err, couchbase::core::sasl::error::OK, "restarted SCRAM start succeeds");
  const std::string client_first2{ client_first2_view };
  const auto nonce2 = extract_client_nonce(client_first2);
  assert_false(nonce2.empty(), "second client nonce is non-empty");
  assert_true(nonce2 != nonce1, "restarting start() generates a fresh distinct client nonce");

  auto [replay_err, replay_payload] = sasl.step(server_first1);
  assert_eq(replay_err,
            couchbase::core::sasl::error::BAD_PARAM,
            "replaying a server-first message from the prior exchange is rejected");
}

struct raw_mcbp_frame {
  std::uint8_t opcode{};
  std::array<std::uint8_t, 4> opaque{};
  std::string key{};
  std::string value{};
};

auto
read_mcbp_frame(asio::ip::tcp::socket& sock) -> std::optional<raw_mcbp_frame>
{
  std::array<std::uint8_t, 24> hdr{};
  asio::error_code ec;
  asio::read(sock, asio::buffer(hdr), ec);
  if (ec) {
    return std::nullopt;
  }
  const bool alt = hdr[0] == 0x08U;
  const std::size_t framing_len = alt ? hdr[2] : 0U;
  const std::size_t key_len =
    alt ? hdr[3] : ((static_cast<std::size_t>(hdr[2]) << 8U) | static_cast<std::size_t>(hdr[3]));
  const std::size_t ext_len = hdr[4];
  const std::size_t body_len =
    (static_cast<std::size_t>(hdr[8]) << 24U) | (static_cast<std::size_t>(hdr[9]) << 16U) |
    (static_cast<std::size_t>(hdr[10]) << 8U) | static_cast<std::size_t>(hdr[11]);

  std::string body(body_len, '\0');
  asio::read(sock, asio::buffer(body), ec);
  if (ec || framing_len + ext_len + key_len > body_len) {
    return std::nullopt;
  }

  raw_mcbp_frame frame{};
  frame.opcode = hdr[1];
  frame.opaque = { hdr[12], hdr[13], hdr[14], hdr[15] };
  frame.key = body.substr(framing_len + ext_len, key_len);
  frame.value = body.substr(framing_len + ext_len + key_len);
  return frame;
}

void
write_mcbp_response(asio::ip::tcp::socket& sock,
                    const raw_mcbp_frame& req,
                    std::uint16_t status,
                    std::string_view value = {})
{
  std::string out(24, '\0');
  out[0] = static_cast<char>(0x81);
  out[1] = static_cast<char>(req.opcode);
  out[6] = static_cast<char>((status >> 8U) & 0xffU);
  out[7] = static_cast<char>(status & 0xffU);
  const auto len = static_cast<std::uint32_t>(value.size());
  out[8] = static_cast<char>((len >> 24U) & 0xffU);
  out[9] = static_cast<char>((len >> 16U) & 0xffU);
  out[10] = static_cast<char>((len >> 8U) & 0xffU);
  out[11] = static_cast<char>(len & 0xffU);
  out[12] = static_cast<char>(req.opaque[0]);
  out[13] = static_cast<char>(req.opaque[1]);
  out[14] = static_cast<char>(req.opaque[2]);
  out[15] = static_cast<char>(req.opaque[3]);
  out.append(value);
  asio::error_code ec;
  asio::write(sock, asio::buffer(out), ec);
}

enum class scram_bootstrap_scenario {
  premature_auth_success,
  step_success_missing_verifier,
  step_success_wrong_verifier,
  step_success_valid_verifier,
};

auto
run_scram_bootstrap_scenario(scram_bootstrap_scenario scenario) -> std::pair<std::error_code, bool>
{
  asio::io_context server_io{};
  asio::ip::tcp::acceptor acceptor(server_io,
                                   asio::ip::tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
  const auto port = acceptor.local_endpoint().port();

  std::thread server_thread([&acceptor, port, scenario]() {
    asio::ip::tcp::socket sock(acceptor.get_executor());
    asio::error_code ec;
    acceptor.accept(sock, ec);
    if (ec) {
      return;
    }

    std::string client_first_bare;
    std::string server_first;
    while (auto frame = read_mcbp_frame(sock)) {
      using couchbase::core::protocol::client_opcode;
      switch (static_cast<client_opcode>(frame->opcode)) {
        case client_opcode::hello:
          write_mcbp_response(sock, *frame, 0x00);
          break;
        case client_opcode::sasl_list_mechs:
          write_mcbp_response(sock, *frame, 0x00, "SCRAM-SHA512");
          break;
        case client_opcode::sasl_auth: {
          if (scenario == scram_bootstrap_scenario::premature_auth_success) {
            write_mcbp_response(sock, *frame, 0x00);
            break;
          }
          client_first_bare = frame->value.substr(3);
          const auto nonce = extract_client_nonce(frame->value);
          server_first = "r=" + nonce + "srv,s=c2FsdA==,i=1";
          write_mcbp_response(sock, *frame, 0x21, server_first);
          break;
        }
        case client_opcode::sasl_step: {
          if (scenario == scram_bootstrap_scenario::step_success_missing_verifier) {
            write_mcbp_response(sock, *frame, 0x00, "");
            break;
          }
          if (scenario == scram_bootstrap_scenario::step_success_wrong_verifier) {
            write_mcbp_response(sock, *frame, 0x00, "v=dGVzdA==");
            break;
          }
          const auto p_pos = frame->value.rfind(",p=");
          const auto client_final_no_proof = frame->value.substr(0, p_pos);
          const std::string auth_msg =
            client_first_bare + "," + server_first + "," + client_final_no_proof;
          const auto salted_pw = couchbase::core::crypto::PBKDF2_HMAC(
            couchbase::core::crypto::Algorithm::ALG_SHA512, "pass", "salt", 1);
          const auto server_key = couchbase::core::crypto::CBC_HMAC(
            couchbase::core::crypto::Algorithm::ALG_SHA512, salted_pw, "Server Key");
          const auto server_sig = couchbase::core::crypto::CBC_HMAC(
            couchbase::core::crypto::Algorithm::ALG_SHA512, server_key, auth_msg);
          write_mcbp_response(
            sock, *frame, 0x00, "v=" + couchbase::core::base64::encode(server_sig));
          break;
        }
        case client_opcode::get_cluster_config: {
          const std::string cfg =
            R"({"rev":1,"nodesExt":[{"thisNode":true,"hostname":"127.0.0.1","services":{"kv":)" +
            std::to_string(port) + "}}]}";
          write_mcbp_response(sock, *frame, 0x00, cfg);
          return;
        }
        default:
          write_mcbp_response(sock, *frame, 0x81);
          return;
      }
    }
  });

  asio::io_context client_io{};
  auto origin = couchbase::core::origin(couchbase::core::cluster_credentials{ "user", "pass" },
                                        couchbase::core::utils::parse_connection_string(
                                          "couchbase://127.0.0.1:" + std::to_string(port)));
  mcbp_session session("test-client-id",
                       "test-node-uuid",
                       client_io,
                       std::move(origin),
                       std::make_shared<stub_bootstrap_listener>());

  std::error_code bootstrap_ec{};
  session.bootstrap(
    [&bootstrap_ec](std::error_code ec, const couchbase::core::topology::configuration&) {
      bootstrap_ec = ec;
    });
  client_io.run();

  const bool bootstrapped = session.is_bootstrapped();
  session.stop(couchbase::retry_reason::do_not_retry);
  client_io.restart();
  client_io.run();

  server_thread.join();
  return { bootstrap_ec, bootstrapped };
}

void
mcbp_session_bootstrap_validates_scram_step_and_server_verifier([[maybe_unused]] context& ctx)
{
  {
    const auto [ec, bootstrapped] =
      run_scram_bootstrap_scenario(scram_bootstrap_scenario::premature_auth_success);
    assert_eq(ec,
              couchbase::errc::common::authentication_failure,
              "premature SASL_AUTH success for SCRAM is rejected");
    assert_false(bootstrapped, "session is not marked bootstrapped on premature SASL_AUTH success");
  }

  {
    const auto [ec, bootstrapped] =
      run_scram_bootstrap_scenario(scram_bootstrap_scenario::step_success_missing_verifier);
    assert_eq(ec,
              couchbase::errc::common::authentication_failure,
              "SASL_STEP success with missing verifier is rejected");
    assert_false(bootstrapped, "session is not marked bootstrapped when verifier is missing");
  }

  {
    const auto [ec, bootstrapped] =
      run_scram_bootstrap_scenario(scram_bootstrap_scenario::step_success_wrong_verifier);
    assert_eq(ec,
              couchbase::errc::common::authentication_failure,
              "SASL_STEP success with wrong verifier is rejected");
    assert_false(bootstrapped, "session is not marked bootstrapped when verifier is wrong");
  }

  {
    const auto [ec, bootstrapped] =
      run_scram_bootstrap_scenario(scram_bootstrap_scenario::step_success_valid_verifier);
    assert_true(!ec, "complete SCRAM exchange with valid verifier succeeds");
    assert_true(bootstrapped, "session is bootstrapped after valid SCRAM exchange");
  }
}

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

class failing_close_stream : public couchbase::core::io::stream_impl
{
public:
  struct state {
    std::atomic<int> connect_attempts{ 0 };
    std::atomic<int> close_attempts{ 0 };
    std::function<void()> on_second_connect{};
  };

  failing_close_stream(asio::io_context& ctx, std::shared_ptr<state> st)
    : stream_impl(ctx, false)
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
    asio::post(strand_, [handler = std::move(handler)]() mutable {
      handler(asio::error::bad_descriptor);
    });
  }

  void async_connect(
    const asio::ip::tcp::resolver::results_type::endpoint_type& /* endpoint */,
    const std::string& /* hostname */,
    couchbase::core::utils::movable_function<void(std::error_code)>&& handler) override
  {
    open_.store(true, std::memory_order_release);
    const int attempt = state_->connect_attempts.fetch_add(1, std::memory_order_relaxed) + 1;
    if (attempt >= 2 && state_->on_second_connect) {
      auto cb = std::move(state_->on_second_connect);
      asio::post(strand_, [cb = std::move(cb), handler = std::move(handler)]() mutable {
        cb();
        handler(asio::error::operation_aborted);
      });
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
  std::shared_ptr<state> state_;
  std::atomic<bool> open_{ false };
};

class recording_bootstrap_listener : public stub_bootstrap_listener
{
public:
  void report_bootstrap_error(const std::string& /* endpoint */, std::error_code ec) override
  {
    if (ec == couchbase::errc::network::no_endpoints_left) {
      no_endpoints_left_reports.fetch_add(1, std::memory_order_relaxed);
    }
  }

  std::atomic<int> no_endpoints_left_reports{ 0 };
};

// Regression for CXXCBC-1192. A close error on the final endpoint logs without dereferencing
// endpoints_.end() and advances bootstrap to the next seed address.
void
a_close_error_after_refused_connect_to_last_endpoint_advances_bootstrap(
  [[maybe_unused]] context& ctx)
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
  auto listener = std::make_shared<recording_bootstrap_listener>();

  auto origin = couchbase::core::origin(
    couchbase::core::cluster_credentials{ "user", "pass" },
    couchbase::core::utils::parse_connection_string("couchbase://127.0.0.1:11210,127.0.0.1:11211"));
  origin.options().bootstrap_timeout = scaled_budget(std::chrono::seconds(2));

  auto session = couchbase::core::io::mcbp_session_unit_test_api::make_session_with_stream(
    "test-client-id",
    "test-node-uuid",
    io,
    std::make_unique<failing_close_stream>(io, stream_state),
    std::move(origin),
    listener);
  const drain_on_exit drain{ session, io };

  stream_state->on_second_connect = [&session]() {
    session.stop(couchbase::retry_reason::do_not_retry);
  };

  session.bootstrap([](std::error_code, const couchbase::core::topology::configuration&) {
  });

  io.run();

  assert_eq(stream_state->connect_attempts.load(),
            2,
            "bootstrap advances to the second seed address after exhausting the first");
  assert_true(stream_state->close_attempts.load() >= 1, "failed connect closes the open stream");
  assert_eq(listener->no_endpoints_left_reports.load(),
            1,
            "exhausting the single resolved endpoint reports no_endpoints_left");
  assert_eq(close_warnings.load(), 1, "exhausted-endpoint close error logs one warning");
}

void
concurrent_config_updates_and_reads_are_race_free([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto session = make_session(io, { hello_feature::collections });
  const drain_on_exit drain{ session, io };

  constexpr int reader_count = 4;
  constexpr int total_threads = reader_count + 1;
  std::atomic<int> arrived{ 0 };
  std::atomic<bool> done{ false };

  std::vector<std::thread> threads;
  threads.reserve(total_threads);

  threads.emplace_back([&]() {
    arrived.fetch_add(1, std::memory_order_acq_rel);
    while (arrived.load(std::memory_order_acquire) < total_threads) {
      std::this_thread::yield();
    }
    for (std::int64_t rev = 1; rev <= 200; ++rev) {
      couchbase::core::topology::configuration cfg{};
      cfg.epoch = 1;
      cfg.rev = rev;
      couchbase::core::topology::configuration::node node{};
      node.hostname = "127.0.0.1";
      node.this_node = true;
      node.services_plain.key_value = 11210;
      cfg.nodes.push_back(std::move(node));
      session.unit_test_api().update_configuration(std::move(cfg));
    }
    done.store(true, std::memory_order_release);
  });

  std::atomic<std::size_t> invalid_revisions{ 0 };
  std::atomic<std::size_t> total_reads{ 0 };
  constexpr std::size_t min_reads_per_reader = 50;
  for (int r = 0; r < reader_count; ++r) {
    threads.emplace_back([&]() {
      arrived.fetch_add(1, std::memory_order_acq_rel);
      while (arrived.load(std::memory_order_acquire) < total_threads) {
        std::this_thread::yield();
      }
      std::size_t reads{ 0 };
      while (!done.load(std::memory_order_acquire) || reads < min_reads_per_reader) {
        if (auto cfg = session.config(); cfg.has_value() && cfg->rev.has_value()) {
          if (cfg->rev.value() < 1 || cfg->rev.value() > 200) {
            invalid_revisions.fetch_add(1, std::memory_order_acq_rel);
          }
        }
        static_cast<void>(session.context());
        ++reads;
        std::this_thread::yield();
      }
      total_reads.fetch_add(reads, std::memory_order_acq_rel);
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  assert_eq(invalid_revisions.load(std::memory_order_acquire),
            std::size_t{ 0 },
            "all concurrently observed revisions stayed within [1, 200]");
  assert_true(total_reads.load(std::memory_order_acquire) >=
                static_cast<std::size_t>(reader_count) * min_reads_per_reader,
              "every reader executed its bounded config/context workload");

  const auto final_cfg = session.config();
  assert_true(final_cfg.has_value(), "session holds the final configuration");
  assert_eq(final_cfg->rev.value_or(0), std::int64_t{ 200 }, "final revision reached 200");
}

class recording_bootstrap_stream : public couchbase::core::io::stream_impl
{
public:
  struct state {
    std::mutex mutex{};
    std::condition_variable cv{};
    std::vector<std::pair<std::uint8_t, std::uint32_t>> post_bootstrap_frames{};
    bool regular_dispatched{ false };
    bool stop_waiting{ false };
  };

  recording_bootstrap_stream(asio::io_context& ctx, std::shared_ptr<state> st)
    : stream_impl(ctx, false)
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
    if (pending_read_handler_) {
      auto read_handler = std::move(pending_read_handler_);
      asio::post(strand_, [read_handler = std::move(read_handler)]() mutable {
        read_handler(asio::error::operation_aborted, 0);
      });
    }
    asio::post(strand_, [handler = std::move(handler)]() mutable {
      handler({});
    });
  }

  void async_connect(
    const asio::ip::tcp::resolver::results_type::endpoint_type& /* endpoint */,
    const std::string& /* hostname */,
    couchbase::core::utils::movable_function<void(std::error_code)>&& handler) override
  {
    open_.store(true, std::memory_order_release);
    asio::post(strand_, [handler = std::move(handler)]() mutable {
      handler({});
    });
  }

  void async_write(
    couchbase::core::io::const_buffer_span buffers,
    couchbase::core::utils::movable_function<void(std::error_code, std::size_t)>&& handler) override
  {
    std::size_t total_bytes{ 0 };
    std::vector<std::uint8_t> raw;
    for (const auto& buf : buffers) {
      total_bytes += buf.size();
      const auto* ptr = static_cast<const std::uint8_t*>(buf.data());
      raw.insert(raw.end(), ptr, ptr + buf.size());
    }

    std::size_t offset = 0;
    while (offset + 24 <= raw.size()) {
      const std::uint8_t opcode = raw[offset + 1];
      const std::uint32_t bodylen = (static_cast<std::uint32_t>(raw[offset + 8]) << 24U) |
                                    (static_cast<std::uint32_t>(raw[offset + 9]) << 16U) |
                                    (static_cast<std::uint32_t>(raw[offset + 10]) << 8U) |
                                    static_cast<std::uint32_t>(raw[offset + 11]);
      const std::uint32_t opaque = (static_cast<std::uint32_t>(raw[offset + 12]) << 24U) |
                                   (static_cast<std::uint32_t>(raw[offset + 13]) << 16U) |
                                   (static_cast<std::uint32_t>(raw[offset + 14]) << 8U) |
                                   static_cast<std::uint32_t>(raw[offset + 15]);
      offset += 24 + bodylen;

      if (!bootstrap_config_sent_) {
        if (opcode == 0x20) { // sasl_list_mechs
          enqueue_response(opcode, 0, opaque, "PLAIN");
        } else if (opcode == 0xb5) { // get_cluster_config
          bootstrap_config_sent_ = true;
          enqueue_response(
            opcode,
            0,
            opaque,
            R"({"revEpoch":1,"rev":1,"nodesExt":[{"thisNode":true,"hostname":"127.0.0.1","services":{"kv":11210}}]})",
            0x01);
        } else {
          enqueue_response(opcode, 0, opaque);
        }
      } else {
        bool notify_regular = false;
        {
          const std::scoped_lock lock(state_->mutex);
          state_->post_bootstrap_frames.emplace_back(opcode, opaque);
          if (opcode == 0x00 && !state_->regular_dispatched) {
            state_->regular_dispatched = true;
            notify_regular = true;
          }
        }
        if (notify_regular) {
          state_->cv.notify_all();
        }
        enqueue_response(opcode, 0, opaque);
      }
    }

    deliver_pending_read();
    asio::post(strand_, [handler = std::move(handler), total_bytes]() mutable {
      handler({}, total_bytes);
    });
  }

  void async_read_some(
    asio::mutable_buffer buffer,
    couchbase::core::utils::movable_function<void(std::error_code, std::size_t)>&& handler) override
  {
    pending_read_buf_ = buffer;
    pending_read_handler_ = std::move(handler);
    deliver_pending_read();
  }

private:
  void enqueue_response(std::uint8_t opcode,
                        std::uint16_t status,
                        std::uint32_t opaque,
                        std::string_view value = {},
                        std::uint8_t datatype = 0)
  {
    const auto blen = static_cast<std::uint32_t>(value.size());
    std::vector<std::uint8_t> pkt(24 + blen, 0);
    pkt[0] = 0x81;
    pkt[1] = opcode;
    pkt[5] = datatype;
    pkt[6] = static_cast<std::uint8_t>((status >> 8U) & 0xffU);
    pkt[7] = static_cast<std::uint8_t>(status & 0xffU);
    pkt[8] = static_cast<std::uint8_t>((blen >> 24U) & 0xffU);
    pkt[9] = static_cast<std::uint8_t>((blen >> 16U) & 0xffU);
    pkt[10] = static_cast<std::uint8_t>((blen >> 8U) & 0xffU);
    pkt[11] = static_cast<std::uint8_t>(blen & 0xffU);
    pkt[12] = static_cast<std::uint8_t>((opaque >> 24U) & 0xffU);
    pkt[13] = static_cast<std::uint8_t>((opaque >> 16U) & 0xffU);
    pkt[14] = static_cast<std::uint8_t>((opaque >> 8U) & 0xffU);
    pkt[15] = static_cast<std::uint8_t>(opaque & 0xffU);
    for (std::size_t i = 0; i < value.size(); ++i) {
      pkt[24 + i] = static_cast<std::uint8_t>(value[i]);
    }
    inbound_.insert(inbound_.end(), pkt.begin(), pkt.end());
  }

  void deliver_pending_read()
  {
    if (!pending_read_handler_ || inbound_.empty()) {
      return;
    }
    const std::size_t n = std::min(pending_read_buf_.size(), inbound_.size());
    std::memcpy(pending_read_buf_.data(), inbound_.data(), n);
    inbound_.erase(inbound_.begin(), inbound_.begin() + static_cast<std::ptrdiff_t>(n));
    auto handler = std::move(pending_read_handler_);
    asio::post(strand_, [handler = std::move(handler), n]() mutable {
      handler({}, n);
    });
  }

  std::shared_ptr<state> state_;
  std::atomic<bool> open_{ false };
  bool bootstrap_config_sent_{ false };
  std::vector<std::uint8_t> inbound_{};
  asio::mutable_buffer pending_read_buf_{};
  couchbase::core::utils::movable_function<void(std::error_code, std::size_t)>
    pending_read_handler_{};
};

auto
make_minimal_mcbp_frame(std::uint8_t opcode, std::uint32_t opaque) -> std::vector<std::byte>
{
  std::vector<std::byte> pkt(24, std::byte{ 0 });
  pkt[0] = std::byte{ 0x80 };
  pkt[1] = std::byte{ opcode };
  pkt[12] = static_cast<std::byte>((opaque >> 24U) & 0xffU);
  pkt[13] = static_cast<std::byte>((opaque >> 16U) & 0xffU);
  pkt[14] = static_cast<std::byte>((opaque >> 8U) & 0xffU);
  pkt[15] = static_cast<std::byte>(opaque & 0xffU);
  return pkt;
}

void
pending_priority_frames_preserve_fifo_ahead_of_post_bootstrap_priority_and_kv(
  [[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto stream_state = std::make_shared<recording_bootstrap_stream::state>();
  couchbase::core::cluster_credentials creds{ "user", "pass" };
  creds.allowed_sasl_mechanisms = { "PLAIN" };
  auto origin = couchbase::core::origin(
    creds, couchbase::core::utils::parse_connection_string("couchbase://127.0.0.1:11210"));
  origin.options().enable_dns_srv = false;
  origin.options().enable_tls = false;

  auto session = couchbase::core::io::mcbp_session_unit_test_api::make_session_with_stream(
    "test-client-id",
    "test-node-uuid",
    io,
    std::make_unique<recording_bootstrap_stream>(io, stream_state),
    std::move(origin),
    std::make_shared<stub_bootstrap_listener>());
  const drain_on_exit drain{ session, io };

  std::error_code boot_ec{};
  session.bootstrap(
    [&boot_ec](std::error_code ec, const couchbase::core::topology::configuration&) {
      boot_ec = ec;
    });

  // Buffer priority A and regular KV R before bootstrap completes.
  constexpr std::uint32_t opaque_a = 1001;
  constexpr std::uint32_t opaque_r = 1002;
  constexpr std::uint32_t opaque_b = 1003;
  auto noop_handler = [](std::error_code,
                         couchbase::retry_reason,
                         couchbase::core::io::mcbp_message&&,
                         const std::optional<couchbase::core::key_value_error_map_info>&) {
  };
  session.write_priority_and_subscribe(
    opaque_a, make_minimal_mcbp_frame(0xb5, opaque_a), noop_handler);
  session.write_and_subscribe(opaque_r, make_minimal_mcbp_frame(0x00, opaque_r), noop_handler);

  // Step io_context one handler at a time until on_bootstrap() completes, before the flushed
  // do_write() runs, then submit priority B.
  bool submitted_b = false;
  while (io.run_one() > 0) {
    if (!submitted_b && session.is_bootstrapped()) {
      submitted_b = true;
      session.write_priority_and_subscribe(
        opaque_b, make_minimal_mcbp_frame(0xb5, opaque_b), noop_handler);
    }
    const std::scoped_lock lock(stream_state->mutex);
    if (stream_state->post_bootstrap_frames.size() >= 3) {
      break;
    }
  }

  std::vector<std::pair<std::uint8_t, std::uint32_t>> recorded;
  {
    const std::scoped_lock lock(stream_state->mutex);
    recorded = stream_state->post_bootstrap_frames;
  }

  assert_false(static_cast<bool>(boot_ec), "recording stream bootstrap succeeds");
  assert_true(submitted_b, "priority B was submitted right after bootstrap before write dispatch");
  assert_eq(recorded.size(), std::size_t{ 3 }, "all three post-bootstrap frames flushed");
  assert_eq(recorded[0].second, opaque_a, "pending priority A flushes first");
  assert_eq(recorded[1].second, opaque_b, "post-bootstrap priority B flushes second");
  assert_eq(recorded[2].second, opaque_r, "regular KV R flushes after priority frames");
}

void
concurrent_priority_submission_cannot_overtake_pending_bootstrap_drain(
  [[maybe_unused]] context& ctx)
{
  constexpr std::size_t iterations = 10;
  constexpr std::size_t pending_priority_count = 16;
  constexpr std::size_t pending_regular_count = 8;

  for (std::size_t iter = 0; iter < iterations; ++iter) {
    const bool hold_until_regular_dispatch = (iter % 2 == 1);
    asio::io_context io{};
    auto stream_state = std::make_shared<recording_bootstrap_stream::state>();
    couchbase::core::cluster_credentials creds{ "user", "pass" };
    creds.allowed_sasl_mechanisms = { "PLAIN" };
    auto origin = couchbase::core::origin(
      creds, couchbase::core::utils::parse_connection_string("couchbase://127.0.0.1:11210"));
    origin.options().enable_dns_srv = false;
    origin.options().enable_tls = false;
    origin.options().bootstrap_timeout = scaled_budget(std::chrono::seconds(2));
    origin.options().key_value_timeout = scaled_budget(std::chrono::seconds(2));

    auto session = couchbase::core::io::mcbp_session_unit_test_api::make_session_with_stream(
      "test-client-id",
      "test-node-uuid",
      io,
      std::make_unique<recording_bootstrap_stream>(io, stream_state),
      std::move(origin),
      std::make_shared<stub_bootstrap_listener>());

    auto noop_handler = [](std::error_code,
                           couchbase::retry_reason,
                           couchbase::core::io::mcbp_message&&,
                           const std::optional<couchbase::core::key_value_error_map_info>&) {
    };

    std::error_code boot_ec{};
    session.bootstrap(
      [&boot_ec](std::error_code ec, const couchbase::core::topology::configuration&) {
        boot_ec = ec;
      });

    for (std::size_t i = 0; i < pending_priority_count; ++i) {
      const auto opaque = static_cast<std::uint32_t>(1000 + i);
      session.write_priority_and_subscribe(
        opaque, make_minimal_mcbp_frame(0xb5, opaque), noop_handler);
    }
    for (std::size_t i = 0; i < pending_regular_count; ++i) {
      const auto opaque = static_cast<std::uint32_t>(2000 + i);
      session.write_and_subscribe(opaque, make_minimal_mcbp_frame(0x00, opaque), noop_handler);
    }

    constexpr std::uint32_t concurrent_priority_opaque = 3000;
    constexpr std::uint32_t concurrent_regular_opaque = 4000;
    std::atomic_bool stop_spinner{ false };
    std::atomic_bool contender_ready{ false };
    std::atomic_bool submitted{ false };
    std::thread contender([&]() {
      contender_ready.store(true, std::memory_order_release);
      if (hold_until_regular_dispatch) {
        std::unique_lock lock(stream_state->mutex);
        stream_state->cv.wait(lock, [&]() {
          return stream_state->regular_dispatched || stream_state->stop_waiting;
        });
      } else {
        while (!session.is_bootstrapped() && !stop_spinner.load(std::memory_order_acquire)) {
          std::this_thread::yield();
        }
      }
      if (!stop_spinner.load(std::memory_order_acquire)) {
        session.write_priority_and_subscribe(
          concurrent_priority_opaque,
          make_minimal_mcbp_frame(0xb5, concurrent_priority_opaque),
          noop_handler);
        session.write_and_subscribe(concurrent_regular_opaque,
                                    make_minimal_mcbp_frame(0x00, concurrent_regular_opaque),
                                    noop_handler);
        submitted.store(true, std::memory_order_release);
      }
    });

    while (!contender_ready.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }

    auto work = asio::make_work_guard(io);
    const std::size_t expected_total = pending_priority_count + pending_regular_count + 2;
    const auto deadline = std::chrono::steady_clock::now() + scaled_budget(std::chrono::seconds(2));
    while (std::chrono::steady_clock::now() < deadline) {
      io.run_one_for(std::chrono::milliseconds(5));
      const std::scoped_lock lock(stream_state->mutex);
      if (submitted.load(std::memory_order_acquire) &&
          stream_state->post_bootstrap_frames.size() >= expected_total) {
        break;
      }
    }
    work.reset();

    stop_spinner.store(true, std::memory_order_release);
    {
      const std::scoped_lock lock(stream_state->mutex);
      stream_state->stop_waiting = true;
    }
    stream_state->cv.notify_all();
    contender.join();
    session.stop(couchbase::retry_reason::do_not_retry);
    io.restart();
    io.run();

    std::vector<std::pair<std::uint8_t, std::uint32_t>> recorded;
    {
      const std::scoped_lock lock(stream_state->mutex);
      recorded = stream_state->post_bootstrap_frames;
    }

    assert_false(static_cast<bool>(boot_ec), "recording stream bootstrap succeeds");
    assert_eq(recorded.size(), expected_total, "all pending and concurrent frames flushed");
    for (std::size_t i = 0; i < pending_priority_count; ++i) {
      assert_eq(recorded[i].second,
                static_cast<std::uint32_t>(1000 + i),
                "pending priority frame flushed ahead of regular and concurrent submissions");
    }
    if (hold_until_regular_dispatch) {
      assert_eq(recorded[pending_priority_count].second,
                std::uint32_t{ 2000 },
                "held contender allowed regular dispatch to start before concurrent submission");
    }

    std::vector<std::uint32_t> priority_opaques;
    std::vector<std::uint32_t> regular_opaques;
    std::size_t concurrent_priority_pos = recorded.size();
    std::size_t concurrent_regular_pos = recorded.size();
    for (std::size_t idx = 0; idx < recorded.size(); ++idx) {
      const auto [opcode, opaque] = recorded[idx];
      if (opcode == 0xb5) {
        priority_opaques.push_back(opaque);
        if (opaque == concurrent_priority_opaque) {
          concurrent_priority_pos = idx;
        }
      } else if (opcode == 0x00) {
        regular_opaques.push_back(opaque);
        if (opaque == concurrent_regular_opaque) {
          concurrent_regular_pos = idx;
        }
      }
    }

    assert_eq(priority_opaques.size(),
              pending_priority_count + 1,
              "all pending and concurrent priority frames recorded");
    for (std::size_t i = 0; i < pending_priority_count; ++i) {
      assert_eq(priority_opaques[i],
                static_cast<std::uint32_t>(1000 + i),
                "pending priority frame stayed ahead of concurrent priority submission");
    }
    assert_eq(priority_opaques.back(),
              concurrent_priority_opaque,
              "concurrent priority frame followed drained pending priority frames");

    assert_eq(regular_opaques.size(),
              pending_regular_count + 1,
              "all pending and concurrent regular frames recorded");
    for (std::size_t i = 0; i < pending_regular_count; ++i) {
      assert_eq(regular_opaques[i],
                static_cast<std::uint32_t>(2000 + i),
                "pending regular frame stayed ahead of concurrent regular submission");
    }
    assert_eq(regular_opaques.back(),
              concurrent_regular_opaque,
              "concurrent regular frame followed drained pending regular frames");
    assert_true(concurrent_priority_pos < concurrent_regular_pos,
                "concurrent priority frame flushed before concurrent regular frame");
  }
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(log_prefix_is_returned_by_value) },
      { CASE(a_session_with_no_known_features_supports_none) },
      { CASE(a_session_reports_exactly_the_features_it_was_given) },
      { CASE(the_mcbp_context_reflects_the_known_features) },
      { CASE(session_info_accessors_are_safe_under_concurrent_reads) },
      { CASE(a_freshly_constructed_session_is_neither_stopped_nor_bootstrapped) },
      { CASE(scram_step_rejects_a_server_nonce_without_the_client_nonce_prefix) },
      { CASE(scram_step_rejects_non_printable_nonce_or_invalid_salt_without_throwing) },
      { CASE(sasl_response_parsers_reject_header_prefixes_larger_than_the_body) },
      { CASE(scram_step_rejects_invalid_iteration_counts_and_repeated_or_plain_steps) },
      { CASE(sasl_list_mechs_validates_prefix_bounds_and_skips_prefix_bytes) },
      { CASE(scram_start_generates_a_fresh_client_nonce_on_restart) },
      { CASE(mcbp_session_bootstrap_validates_scram_step_and_server_verifier) },
      { CASE(feature_bitmask_supports_high_ordinal_features_including_subdoc_binary_xattr) },
      { CASE(a_feature_ordinal_beyond_the_mask_width_is_never_supported) },
      { CASE(the_default_collection_always_resolves_to_uid_zero) },
      { CASE(a_custom_collection_resolves_once_its_uid_is_cached) },
      { CASE(a_collection_uid_read_while_it_is_cached_is_absent_or_the_stored_one) },
      { CASE(bootstrap_hello_updates_supported_features_bitmask) },
      { CASE(a_close_error_after_refused_connect_to_last_endpoint_advances_bootstrap) },
      { CASE(concurrent_config_updates_and_reads_are_race_free) },
      { CASE(pending_priority_frames_preserve_fifo_ahead_of_post_bootstrap_priority_and_kv) },
      { CASE(concurrent_priority_submission_cannot_overtake_pending_bootstrap_drain),
        {},
        timeout::network },
    },
  };
}

} // namespace couchbase::test
