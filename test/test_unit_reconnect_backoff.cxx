/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2026. Couchbase, Inc.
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

#include "utils/fake_kv_node.hxx"

#include "core/io/reconnect_backoff.hxx"

#include <couchbase/cluster.hxx>

#include <spdlog/details/os.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <future>
#include <limits>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using namespace std::chrono_literals;
using couchbase::test::utils::fake_kv_node;

namespace
{
// The cases against fake_kv_node assert wall-clock gaps between connection attempts and bound
// each login by 200ms. valgrind's memcheck runs every thread on one core many times slower, so
// logins outlast those bounds and the gaps measure the instrumentation, not the backoff.
void
skip_under_valgrind()
{
  if (spdlog::details::os::getenv("CB_SANITIZER") == "valgrind") {
    SKIP("wall-clock delays need a run outside valgrind");
  }
}

auto
connect_async(const fake_kv_node& node,
              std::chrono::milliseconds key_value_timeout,
              std::chrono::milliseconds connect_timeout,
              std::chrono::milliseconds bootstrap_timeout)
  -> std::future<std::pair<couchbase::error, couchbase::cluster>>
{
  couchbase::cluster_options options(
    couchbase::password_authenticator::ldap_compatible("Administrator", "password"));
  options.timeouts()
    .key_value_timeout(key_value_timeout)
    .connect_timeout(connect_timeout)
    .bootstrap_timeout(bootstrap_timeout);
  return couchbase::cluster::connect(node.connection_string(), options);
}

auto
connect(const fake_kv_node& node,
        std::chrono::milliseconds key_value_timeout,
        std::chrono::milliseconds connect_timeout,
        std::chrono::milliseconds bootstrap_timeout)
  -> std::pair<couchbase::error, couchbase::cluster>
{
  return connect_async(node, key_value_timeout, connect_timeout, bootstrap_timeout).get();
}

auto
millis(fake_kv_node::clock::duration d) -> long long
{
  return std::chrono::duration_cast<std::chrono::milliseconds>(d).count();
}

// Opens a cluster with an open bucket against `node`. Equal key_value_timeout and connect_timeout
// pin the login bound at 200ms, and bootstrap_timeout ends a session against a stalled node after
// 1s: its attempts start at 0, [0.25,0.3), [0.55,0.7) and [0.95,1.3)s, so at most four.
auto
open_bucket(const fake_kv_node& node) -> couchbase::cluster
{
  auto [err, cluster] = connect(node, 200ms, 200ms, 1000ms);
  REQUIRE_SUCCESS(err.ec());
  auto [get_err, result] = cluster.bucket("default").default_collection().get("key").get();
  REQUIRE(get_err.ec() == couchbase::errc::key_value::document_not_found);
  return std::move(cluster);
}

// Waits until `done()` holds or `limit` passes; returns whether it held.
template<typename Predicate>
auto
wait_until(Predicate done, std::chrono::milliseconds limit) -> bool
{
  const auto deadline = fake_kv_node::clock::now() + limit;
  while (!done()) {
    if (fake_kv_node::clock::now() > deadline) {
      return false;
    }
    std::this_thread::sleep_for(20ms);
  }
  return true;
}
} // namespace

// Regression: the login was bounded by key_value_timeout alone, so a slower login never completed.
// The first attempt still gives up at key_value_timeout; the attempt after the backoff gets
// connect_timeout.
TEST_CASE("unit: a login slower than key_value_timeout completes within connect_timeout", "[unit]")
{
  skip_under_valgrind();
  fake_kv_node node;
  node.login_delay(600ms);

  auto [err, cluster] = connect(node, 200ms, 3000ms, 5000ms);

  REQUIRE_SUCCESS(err.ec());
  CHECK(node.accepted() == 2);
  CHECK(node.bootstrapped() == 1);
  cluster.close().get();
}

// Regression guard: after the first pass the login bound must not fall below key_value_timeout
// when connect_timeout is the shorter of the two. The stall swallows the first attempt, so the
// 600ms login runs on the second pass.
TEST_CASE("unit: a login within key_value_timeout completes when connect_timeout is shorter",
          "[unit]")
{
  skip_under_valgrind();
  fake_kv_node node;
  node.login_delay(600ms);
  node.stall();

  auto connected = connect_async(node, 2000ms, 100ms, 5000ms);
  std::this_thread::sleep_for(1s);
  node.resume();
  auto [err, cluster] = connected.get();

  REQUIRE_SUCCESS(err.ec());
  CHECK(node.accepted() == 2);
  CHECK(node.bootstrapped() == 1);
  cluster.close().get();
}

// Regression: every reconnect delay was a constant 500ms. Attempt n must draw from [d, 2d), d
// doubling from 50ms and capped at 4s, and the draws must span at least half the window.
TEST_CASE("unit: reconnect backoff draws from a doubling window capped at 4s", "[unit]")
{
  const std::vector<std::pair<std::size_t, std::chrono::milliseconds>> floors{
    { 1, 50ms },    { 2, 100ms },
    { 3, 200ms },   { 4, 400ms },
    { 5, 800ms },   { 6, 1600ms },
    { 7, 3200ms },  { 8, 4000ms },
    { 64, 4000ms }, { std::numeric_limits<std::size_t>::max(), 4000ms },
  };
  for (const auto& [attempt, floor] : floors) {
    auto lowest = std::chrono::milliseconds::max();
    auto highest = std::chrono::milliseconds::min();
    for (int i = 0; i < 1000; ++i) {
      const auto delay = couchbase::core::io::reconnect_backoff(attempt);
      lowest = std::min(lowest, delay);
      highest = std::max(highest, delay);
    }
    INFO("attempt " << attempt << ": draws in [" << lowest.count() << ", " << highest.count()
                    << "]ms, window [" << floor.count() << ", " << 2 * floor.count() << ")ms");
    CHECK(lowest >= floor);
    CHECK(highest < 2 * floor);
    CHECK(highest - lowest >= floor / 2);
  }
}

// A seed that accepts TCP but never answers must not hold the bootstrap past the first-pass login
// bound: with default timeouts the bootstrap must move on to the next seed and succeed.
TEST_CASE("unit: a seed that never answers the login hands over to the next seed", "[unit]")
{
  skip_under_valgrind();
  fake_kv_node silent_seed;
  fake_kv_node healthy_seed;
  silent_seed.stall();
  const couchbase::cluster_options options(
    couchbase::password_authenticator::ldap_compatible("Administrator", "password"));
  const auto connection_string = "couchbase://" + silent_seed.address() + "," +
                                 healthy_seed.address() + "?preserve_bootstrap_nodes_order=true";

  auto [err, cluster] = couchbase::cluster::connect(connection_string, options).get();

  REQUIRE_SUCCESS(err.ec());
  CHECK(silent_seed.accepted() == 1);
  CHECK(healthy_seed.bootstrapped() == 1);
  cluster.close().get();
}

namespace
{
// Connects through a seed that never answers the login and one that answers after 600ms, in the
// given order. key_value_timeout is 200ms, so only a later pass can log in to the slow seed.
void
connect_through_a_silent_and_a_slow_seed(bool silent_first)
{
  fake_kv_node silent_seed;
  fake_kv_node slow_seed;
  silent_seed.stall();
  slow_seed.login_delay(600ms);
  couchbase::cluster_options options(
    couchbase::password_authenticator::ldap_compatible("Administrator", "password"));
  options.timeouts().key_value_timeout(200ms).connect_timeout(3000ms).bootstrap_timeout(3000ms);
  const auto& first = silent_first ? silent_seed : slow_seed;
  const auto& second = silent_first ? slow_seed : silent_seed;
  const auto connection_string = "couchbase://" + first.address() + "," + second.address() +
                                 "?preserve_bootstrap_nodes_order=true";

  auto [err, cluster] = couchbase::cluster::connect(connection_string, options).get();

  REQUIRE_SUCCESS(err.ec());
  CHECK(slow_seed.accepted() == 2);
  CHECK(slow_seed.bootstrapped() == 1);
  cluster.close().get();
}
} // namespace

// Fails if the silent seed's later-pass login bound reaches past bootstrap_timeout: the slow seed
// after it is then never tried again.
TEST_CASE("unit: a silent seed leaves time for a slow seed after it", "[unit]")
{
  skip_under_valgrind();
  connect_through_a_silent_and_a_slow_seed(true);
}

// Fails if only the last address of a pass gets a widened login bound.
TEST_CASE("unit: a slow seed before a silent one gets a widened login bound", "[unit]")
{
  skip_under_valgrind();
  connect_through_a_silent_and_a_slow_seed(false);
}

// Regression: attempts within one session were 500ms apart however long the node stayed down.
// One session to a stalled node, held open by a 10s bootstrap_timeout, makes its attempts at
// 0, [0.25,0.3), [0.55,0.7), [0.95,1.3), [1.55,2.3), [2.55,4.1), [4.35,7.5) and [7.75,14.1)s: at
// most eight, and the 1.6-3.2s delay before the seventh always falls within the 10s.
TEST_CASE("unit: attempts within one session back off", "[unit]")
{
  skip_under_valgrind();
  fake_kv_node node;
  node.stall();

  [[maybe_unused]] auto [err, cluster] = connect(node, 200ms, 200ms, 10s);
  REQUIRE(err.ec() == couchbase::errc::common::unambiguous_timeout);

  const auto hellos = node.hellos_by_client();
  REQUIRE(hellos.size() == 1);
  const auto& times = hellos.begin()->second;
  auto widest = fake_kv_node::clock::duration::zero();
  for (std::size_t i = 1; i < times.size(); ++i) {
    widest = std::max(widest, times[i] - times[i - 1]);
  }
  INFO(times.size() << " connections in one 10s bootstrap, widest gap " << millis(widest) << "ms");
  CHECK(times.size() <= 8);
  CHECK(widest >= 1500ms);
}

// Regression: fixed 500ms pacing and immediate session replacement kept every client in step.
TEST_CASE("unit: reconnects to an unresponsive node back off with jitter", "[unit]")
{
  skip_under_valgrind();
  constexpr std::size_t clients = 8;
  constexpr auto window = 6s;

  fake_kv_node node;
  std::vector<couchbase::cluster> clusters;
  for (std::size_t i = 0; i < clients; ++i) {
    clusters.push_back(open_bucket(node));
  }

  node.stall();
  node.reset_counters();
  const auto dropped_at = fake_kv_node::clock::now();
  node.drop_all_connections();
  std::this_thread::sleep_for(window);
  const auto hellos = node.hellos_by_client();

  REQUIRE(hellos.size() == clients);
  std::vector<fake_kv_node::clock::duration> first_delays;
  for (const auto& [client, times] : hellos) {
    INFO("client " << client);
    first_delays.push_back(times.front() - dropped_at);
    // At most four attempts per session, and sessions start in [0.05,0.1), [1.15,1.3),
    // [2.35,2.7), [3.75,4.5) and [5.55,7.1)s: four full sessions, then at most two attempts of
    // the fifth before 6s.
    INFO(times.size() << " connections in " << millis(window) << "ms");
    CHECK(times.size() <= 18);
  }
  const auto [min_delay, max_delay] = std::minmax_element(first_delays.begin(), first_delays.end());
  INFO("first reconnect came " << millis(*min_delay) << "ms after the connections were dropped");
  CHECK(*min_delay >= 45ms);
  // Eight draws from [50, 100)ms all fall within 10ms of each other with probability below 1e-4.
  INFO("first reconnects of all clients fell within " << millis(*max_delay - *min_delay) << "ms");
  CHECK(*max_delay - *min_delay >= 10ms);

  for (auto& cluster : clusters) {
    cluster.close().get();
  }
}

// Regression: against a node that stays down, clients reconnected every 300ms or 700ms, without
// growth, and every operation for the node opened a new session at once. While the application
// keeps issuing operations, the gaps must still grow past 3s and stay under 10s: sessions of 1s
// start at most eight times in 20s, and the delay before the seventh is at least 3.2s.
TEST_CASE("unit: reconnect delays grow while operations keep arriving", "[unit]")
{
  skip_under_valgrind();
  // bucket::map_and_send reads the session's local_address() and log_prefix() on the calling
  // thread, while the I/O thread rewrites both on every connect attempt. Operations issued from
  // these threads during reconnects make TSAN report that race, whatever the backoff does.
  if (spdlog::details::os::getenv("CB_SANITIZER") == "tsan") {
    SKIP("bucket::map_and_send reads session strings off the I/O thread");
  }
  constexpr std::size_t clients = 2;
  constexpr auto window = 20s;

  fake_kv_node node;
  std::vector<couchbase::cluster> clusters;
  for (std::size_t i = 0; i < clients; ++i) {
    clusters.push_back(open_bucket(node));
  }

  node.stall();
  node.reset_counters();
  const auto dropped_at = fake_kv_node::clock::now();
  node.drop_all_connections();

  std::atomic_bool stop{ false };
  std::vector<std::thread> workload;
  for (auto& cluster : clusters) {
    workload.emplace_back([&stop, collection = cluster.bucket("default").default_collection()] {
      while (!stop) {
        auto [err, result] = collection.get("key", couchbase::get_options{}.timeout(100ms)).get();
        std::this_thread::sleep_for(50ms);
      }
    });
  }
  std::this_thread::sleep_for(window);
  stop = true;
  for (auto& thread : workload) {
    thread.join();
  }
  const auto hellos = node.hellos_by_client();

  REQUIRE(hellos.size() == clients);
  for (const auto& [client, times] : hellos) {
    INFO("client " << client);
    auto previous = dropped_at;
    auto widest = fake_kv_node::clock::duration::zero();
    for (const auto& time : times) {
      widest = std::max(widest, time - previous);
      INFO("a reconnect came " << millis(time - previous) << "ms after the previous one");
      CHECK(time - previous <= 10s);
      previous = time;
    }
    INFO("first reconnect came " << millis(times.front() - dropped_at) << "ms after the drop");
    CHECK(times.front() - dropped_at < 500ms);
    INFO("widest gap between reconnects is " << millis(widest) << "ms");
    CHECK(widest >= 3000ms);
    // At most four attempts per session, and at most eight sessions start within 20s.
    INFO(times.size() << " connections in " << millis(window) << "ms");
    CHECK(times.size() <= 32);
  }

  for (auto& cluster : clusters) {
    cluster.close().get();
  }
}

// Regression: a node that came back and was lost again must be retried at the first delay, not
// at the delay its earlier failures had reached, once its session has stayed up for
// kv_stable_session_age (4s).
TEST_CASE("unit: a recovered node is retried at the first delay after its next loss", "[unit]")
{
  skip_under_valgrind();
  fake_kv_node node;
  auto cluster = open_bucket(node);
  auto collection = cluster.bucket("default").default_collection();

  // By 6s the node has five consecutive losses, so without a reset its next delay would be at
  // least 1.6s.
  node.stall();
  node.drop_all_connections();
  std::this_thread::sleep_for(6s);

  const auto reconnected = [&collection] {
    auto [err, result] = collection.get("key").get();
    return err.ec() == couchbase::errc::key_value::document_not_found;
  };
  const auto any_hello = [&node] {
    return !node.hellos_by_client().empty();
  };
  node.resume();
  INFO("the bucket did not answer within 15s of the node answering again");
  REQUIRE(wait_until(reconnected, 15s));
  std::this_thread::sleep_for(4500ms);

  node.reset_counters();
  const auto dropped_at = fake_kv_node::clock::now();
  node.drop_all_connections();
  INFO("no reconnect within 10s of the second drop");
  REQUIRE(wait_until(any_hello, 10s));
  const auto first = node.hellos_by_client().begin()->second.front() - dropped_at;
  INFO("first reconnect after the second drop came " << millis(first) << "ms after it");
  CHECK(first >= 45ms);
  CHECK(first < 500ms);

  cluster.close().get();
}

// Restarting the count on bootstrap would reconnect to a node that drops every session at the
// first delay forever.
// Sessions that bootstrap and drop must still be paced: sessions start at [0.05,0.1),
// [0.15,0.3), [0.35,0.7), [0.75,1.5), [1.55,3.1) and [3.15,6.3)s, the last after a 1.6-3.2s delay.
TEST_CASE("unit: a node that drops every session after bootstrap is reconnected to less often",
          "[unit]")
{
  skip_under_valgrind();
  fake_kv_node node;
  auto cluster = open_bucket(node);

  node.close_bucket_sessions_after_bootstrap(true);
  node.reset_counters();
  const auto dropped_at = fake_kv_node::clock::now();
  node.drop_all_connections();
  std::this_thread::sleep_for(8s);
  const auto hellos = node.hellos_by_client();

  INFO(node.bootstrapped() << " sessions bootstrapped after the drop");
  CHECK(node.bootstrapped() >= 3);
  REQUIRE(hellos.size() == 1);
  auto previous = dropped_at;
  auto widest = fake_kv_node::clock::duration::zero();
  for (const auto& time : hellos.begin()->second) {
    widest = std::max(widest, time - previous);
    previous = time;
  }
  INFO("widest gap between reconnects is " << millis(widest) << "ms");
  CHECK(widest >= 1500ms);

  cluster.close().get();
}
