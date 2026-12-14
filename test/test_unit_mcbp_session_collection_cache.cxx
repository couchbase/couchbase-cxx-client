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

#include "test_helper.hxx"

#include "core/cluster_credentials.hxx"
#include "core/impl/bootstrap_state_listener.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/origin.hxx"
#include "core/protocol/hello_feature.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/retry_reason.hxx>

#include <asio/io_context.hpp>

#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

// The session is never bootstrapped, so it opens no socket.

namespace
{
using couchbase::core::io::mcbp_session;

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

class session_fixture
{
public:
  session_fixture()
    : session_{ "client-id",
                "node-uuid",
                io_,
                couchbase::core::origin(
                  couchbase::core::cluster_credentials{ "user", "pass" },
                  couchbase::core::utils::parse_connection_string("couchbase://127.0.0.1")),
                std::make_shared<stub_bootstrap_listener>(),
                "default",
                { couchbase::core::protocol::hello_feature::collections } }
  {
  }

  ~session_fixture()
  {
    session_.stop(couchbase::retry_reason::do_not_retry);
    io_.restart();
    io_.run();
  }

  session_fixture(const session_fixture&) = delete;
  session_fixture(session_fixture&&) = delete;
  auto operator=(const session_fixture&) -> session_fixture& = delete;
  auto operator=(session_fixture&&) -> session_fixture& = delete;

  [[nodiscard]] auto session() -> mcbp_session&
  {
    return session_;
  }

private:
  asio::io_context io_{};
  mcbp_session session_;
};
} // namespace

// send() reads the collection cache on the thread that dispatches the request, often the
// application's, while the I/O thread stores the ID from a GET_COLLECTION_ID reply. Here one thread
// caches new collections and the readers look up the collection being cached. A reader finds no ID
// or the stored one. A UID of 0 for a custom collection would send the request to
// _default._default.
TEST_CASE("unit: a collection uid read while it is cached is absent or the stored one", "[unit]")
{
  session_fixture fixture{};
  auto& session = fixture.session();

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

  REQUIRE(lookups.load() > 0);
  REQUIRE(wrong_uids.load() == 0);
  for (std::uint32_t i = 0; i < num_collections; ++i) {
    REQUIRE(session.get_collection_uid(paths[i]).value_or(0U) == first_custom_uid + i);
  }
  REQUIRE(session.get_collection_uid("_default._default").value_or(999U) == 0U);
}
