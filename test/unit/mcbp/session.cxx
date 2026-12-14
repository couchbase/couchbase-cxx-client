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

// The session accessors that read state guarded by session_info_mutex_: log_prefix() reads
// log_prefix_, supports_feature() and supported_features() read supported_features_, and context()
// reads config_ together with supported_features_. What the cases hold is that each returns by
// value, so no caller is handed a reference that outlives the lock.
//
// Every case here constructs an mcbp_session and never bootstraps it, so the socket is never
// opened and no case touches the network.

#include "framework/test_registry.hxx"

#include "core/impl/bootstrap_state_listener.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/origin.hxx"
#include "core/protocol/hello_feature.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/retry_reason.hxx>

#include <asio/io_context.hpp>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <thread>
#include <type_traits>
#include <vector>

namespace couchbase::test
{
namespace
{
using couchbase::core::io::mcbp_session;
using couchbase::core::protocol::hello_feature;

// Bootstrap is never invoked here, so none of these is ever called.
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

// Calls stop_and_drain() on every exit from the case, including a failing assertion, so the
// session releases its strand tasks before destruction.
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

  drain_on_exit(const drain_on_exit&) = delete;
  drain_on_exit(drain_on_exit&&) = delete;
  auto operator=(const drain_on_exit&) -> drain_on_exit& = delete;
  auto operator=(drain_on_exit&&) -> drain_on_exit& = delete;

private:
  mcbp_session& session_;
  asio::io_context& io_;
};

void
log_prefix_is_returned_by_value([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto session = make_session(io);

  // The signature is the subject here, not the value: the accessor reads log_prefix_ under
  // session_info_mutex_, so returning a reference would hand the caller state the lock no longer
  // protects. Initialising a std::string does not catch that -- it compiles and copies from a
  // const& return just as well -- so the type is asserted directly.
  static_assert(std::is_same_v<decltype(session.log_prefix()), std::string>,
                "log_prefix() must return by value: a reference would outlive its lock");
  std::string prefix = session.log_prefix();
  assert_false(prefix.empty(), "a session identifies itself in the log");
  stop_and_drain(session, io);
}

void
a_session_with_no_known_features_supports_none([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto session = make_session(io, {});

  assert_false(session.supports_feature(hello_feature::collections),
               "a feature that was not negotiated");
  assert_false(session.supports_feature(hello_feature::json), "a feature that was not negotiated");
  assert_true(session.supported_features().empty(), "nothing was negotiated");
  stop_and_drain(session, io);
}

void
a_session_reports_exactly_the_features_it_was_given([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto session = make_session(io, { hello_feature::collections, hello_feature::json });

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
  stop_and_drain(session, io);
}

void
the_mcbp_context_reflects_the_known_features([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto session = make_session(io, { hello_feature::collections });

  auto mcbp_ctx = session.context();
  assert_true(mcbp_ctx.supports_feature(hello_feature::collections), "a negotiated feature");
  assert_false(mcbp_ctx.supports_feature(hello_feature::json), "a feature that was not negotiated");
  assert_false(mcbp_ctx.config.has_value(), "no configuration arrives before bootstrap");
  stop_and_drain(session, io);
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
        // All four accessors take session_info_mutex_ to read the state they report. A lock
        // taken twice on one path deadlocks here; the case's timeout is what reports it.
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
  assert_false(session.is_stopped(), "a session that has not been stopped");
  assert_false(session.is_bootstrapped(), "a session that has not bootstrapped");
  stop_and_drain(session, io);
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
  assert_eq(session.get_collection_uid("_default._default").value_or(999U),
            std::uint32_t{ 0 },
            "caching custom collections leaves _default._default at UID 0");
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
      { CASE(a_collection_uid_read_while_it_is_cached_is_absent_or_the_stored_one) },
    },
  };
}

} // namespace couchbase::test
