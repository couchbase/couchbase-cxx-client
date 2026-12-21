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

#include "framework/context.hxx"
#include "framework/errors.hxx"
#include "framework/requirement.hxx"
#include "framework/test_registry.hxx"

#include "utils/fake_kv_node.hxx"

#include "core/io/reconnect_backoff.hxx"

#include <couchbase/cluster.hxx>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <future>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;
using utils::fake_kv_node;

// The cases against fake_kv_node assert wall-clock gaps between connection attempts and bound
// each login by 200ms. valgrind's memcheck runs every thread on one core many times slower, so
// logins outlast those bounds and the gaps measure the instrumentation, not the backoff.
class needs_native_speed : public requirement
{
public:
  [[nodiscard]] auto describe() const -> std::string override
  {
    return "a run outside valgrind, for wall-clock delays";
  }

  [[nodiscard]] auto check(context& ctx) const -> check_result override
  {
    if (ctx.env("CB_SANITIZER") == "valgrind") {
      return check_result::missing("CB_SANITIZER is valgrind");
    }
    return check_result::ok();
  }
};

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
  assert_success(err.ec(), "connect");
  auto [get_err, result] = cluster.bucket("default").default_collection().get("key").get();
  assert_error(get_err.ec(), errc::key_value::document_not_found, "get through the bucket");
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

// Regression: the login was bounded by key_value_timeout alone, so a slower login never completed.
// The first attempt still gives up at key_value_timeout; the attempt after the backoff gets
// connect_timeout.
void
a_login_slower_than_key_value_timeout_completes_within_connect_timeout(
  [[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  node.login_delay(600ms);

  auto [err, cluster] = connect(node, 200ms, 3000ms, 5000ms);

  assert_success(err.ec(), "connect to a node that takes 600ms to log in");
  assert_eq(node.accepted(), std::size_t{ 2 }, "connections opened");
  assert_eq(node.bootstrapped(), std::size_t{ 1 }, "connections bootstrapped");
  cluster.close().get();
}

// Regression guard: after the first pass the login bound must not fall below key_value_timeout
// when connect_timeout is the shorter of the two. The stall swallows the first attempt, so the
// 600ms login runs on the second pass.
void
a_login_within_key_value_timeout_completes_when_connect_timeout_is_shorter(
  [[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  node.login_delay(600ms);
  node.stall();

  auto connected = connect_async(node, 2000ms, 100ms, 5000ms);
  std::this_thread::sleep_for(1s);
  node.resume();
  auto [err, cluster] = connected.get();

  assert_success(err.ec(), "connect to a node that takes 600ms to log in");
  assert_eq(node.accepted(), std::size_t{ 2 }, "connections opened");
  assert_eq(node.bootstrapped(), std::size_t{ 1 }, "connections bootstrapped");
  cluster.close().get();
}

// Regression: every reconnect delay was a constant 500ms. After n earlier reconnects the delay
// must be drawn from [d, 2d), d = 50ms doubled n times and capped at 4s, and the draws must span
// at least half the window.
void
reconnect_backoff_draws_from_a_doubling_window_capped_at_4s([[maybe_unused]] context& ctx)
{
  const std::vector<std::pair<std::size_t, std::chrono::milliseconds>> base_delays{
    { 0, 50ms },    { 1, 100ms },
    { 2, 200ms },   { 3, 400ms },
    { 4, 800ms },   { 5, 1600ms },
    { 6, 3200ms },  { 7, 4000ms },
    { 64, 4000ms }, { std::numeric_limits<std::size_t>::max(), 4000ms },
  };
  for (const auto& [earlier_reconnects, base_delay] : base_delays) {
    auto lowest = std::chrono::milliseconds::max();
    auto highest = std::chrono::milliseconds::min();
    for (int i = 0; i < 1000; ++i) {
      const auto delay = core::io::kv_reconnect_backoff(earlier_reconnects);
      lowest = std::min(lowest, delay);
      highest = std::max(highest, delay);
    }
    const auto label = std::to_string(earlier_reconnects) + " earlier reconnects: draws in [" +
                       std::to_string(lowest.count()) + ", " + std::to_string(highest.count()) +
                       "]ms";
    assert_true(lowest >= base_delay,
                label + ", below " + std::to_string(base_delay.count()) + "ms");
    assert_true(highest < 2 * base_delay,
                label + ", reach " + std::to_string(2 * base_delay.count()) + "ms");
    assert_true(highest - lowest >= base_delay / 2, label + ", narrower than half the window");
  }
}

// A seed that accepts TCP but never answers must not hold the bootstrap past the first-pass login
// bound: with default timeouts the bootstrap must move on to the next seed and succeed.
void
a_seed_that_never_answers_the_login_hands_over_to_the_next_seed([[maybe_unused]] context& ctx)
{
  fake_kv_node silent_seed;
  fake_kv_node healthy_seed;
  silent_seed.stall();
  const couchbase::cluster_options options(
    couchbase::password_authenticator::ldap_compatible("Administrator", "password"));
  const auto connection_string = "couchbase://" + silent_seed.address() + "," +
                                 healthy_seed.address() + "?preserve_bootstrap_nodes_order=true";

  auto [err, cluster] = couchbase::cluster::connect(connection_string, options).get();

  assert_success(err.ec(), "connect through a silent seed followed by a healthy one");
  assert_eq(silent_seed.accepted(), std::size_t{ 1 }, "connections to the silent seed");
  assert_eq(healthy_seed.bootstrapped(), std::size_t{ 1 }, "bootstraps on the healthy seed");
  cluster.close().get();
}

// Offsets from `start` of every HELLO `node` received, so a failure shows which attempt ran late.
auto
hello_offsets(const fake_kv_node& node, fake_kv_node::clock::time_point start) -> std::string
{
  std::string offsets;
  for (const auto& [client, times] : node.hellos_by_client()) {
    for (const auto& time : times) {
      offsets += (offsets.empty() ? "" : " ") + std::to_string(millis(time - start));
    }
  }
  return "[" + offsets + "]";
}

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

  const auto start = fake_kv_node::clock::now();
  auto [err, cluster] = couchbase::cluster::connect(connection_string, options).get();

  assert_success(err.ec(),
                 "connect through a silent seed and a slow one after " +
                   std::to_string(millis(fake_kv_node::clock::now() - start)) +
                   "ms; HELLO at ms, silent seed: " + hello_offsets(silent_seed, start) +
                   ", slow seed: " + hello_offsets(slow_seed, start));
  assert_eq(slow_seed.accepted(), std::size_t{ 2 }, "connections to the slow seed");
  assert_eq(slow_seed.bootstrapped(), std::size_t{ 1 }, "bootstraps on the slow seed");
  cluster.close().get();
}

// Fails if the silent seed's later-pass login bound reaches past bootstrap_timeout: the slow seed
// after it is then never tried again.
void
a_silent_seed_leaves_time_for_a_slow_seed_after_it([[maybe_unused]] context& ctx)
{
  connect_through_a_silent_and_a_slow_seed(true);
}

// Fails if only the last address of a pass gets a widened login bound.
void
a_slow_seed_before_a_silent_one_gets_a_widened_login_bound([[maybe_unused]] context& ctx)
{
  connect_through_a_silent_and_a_slow_seed(false);
}

// Regression: attempts within one session were 500ms apart however long the node stayed down.
// One session to a stalled node, held open by a 10s bootstrap_timeout, makes its attempts at
// 0, [0.25,0.3), [0.55,0.7), [0.95,1.3), [1.55,2.3), [2.55,4.1), [4.35,7.5) and [7.75,14.1)s: at
// most eight, and the 1.6-3.2s delay before the seventh always falls within the 10s.
void
attempts_within_one_session_back_off([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  node.stall();

  [[maybe_unused]] auto [err, cluster] = connect(node, 200ms, 200ms, 10s);
  assert_error(err.ec(), errc::common::unambiguous_timeout, "connect to a stalled node");

  const auto hellos = node.hellos_by_client();
  assert_eq(hellos.size(), std::size_t{ 1 }, "clients that connected");
  for (const auto& id : node.connection_ids()) {
    assert_eq(id.size(), std::size_t{ 33 }, "the HELLO connection ID is two 16-digit IDs");
    assert_eq(id.find('/'), std::size_t{ 16 }, "the slash follows the client ID");
  }
  const auto& times = hellos.begin()->second;
  auto widest = fake_kv_node::clock::duration::zero();
  for (std::size_t i = 1; i < times.size(); ++i) {
    widest = std::max(widest, times[i] - times[i - 1]);
  }
  assert_true(times.size() <= 8,
              std::to_string(times.size()) + " connections in one 10s bootstrap");
  assert_true(widest >= 1500ms,
              "widest gap between attempts is " + std::to_string(millis(widest)) + "ms");
}

// Regression: fixed 500ms pacing and immediate session replacement kept every client in step.
void
reconnects_to_an_unresponsive_node_back_off_with_jitter([[maybe_unused]] context& ctx)
{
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

  assert_eq(hellos.size(), clients, "clients that reconnected");
  std::vector<fake_kv_node::clock::duration> first_delays;
  for (const auto& [client, times] : hellos) {
    first_delays.push_back(times.front() - dropped_at);
    // Each client keeps a bucket session and a cluster GCCCP session against the node, each with
    // its own reconnect schedule. Per session: at most four attempts per bootstrap, and sessions
    // start in [0.05,0.1), [1.15,1.3), [2.35,2.7), [3.75,4.5) and [5.55,7.1)s (at most 18 attempts
    // in 6s, so at most 36 across both sessions).
    assert_true(times.size() <= 36,
                "client " + client + ": " + std::to_string(times.size()) + " connections in " +
                  std::to_string(millis(window)) + "ms");
  }
  const auto [min_delay, max_delay] = std::minmax_element(first_delays.begin(), first_delays.end());
  assert_true(*min_delay >= 45ms,
              "first reconnect came " + std::to_string(millis(*min_delay)) +
                "ms after the connections were dropped");
  // Eight draws from [50, 100)ms all fall within 10ms of each other with probability below 1e-4.
  assert_true(*max_delay - *min_delay >= 10ms,
              "first reconnects of all clients fell within " +
                std::to_string(millis(*max_delay - *min_delay)) + "ms");

  for (auto& cluster : clusters) {
    cluster.close().get();
  }
}

// Regression: against a node that stays down, clients reconnected every 300ms or 700ms, without
// growth, and every operation for the node opened a new session at once. Each client maintains a
// bucket session and a cluster GCCCP session against the node, each backed off independently:
// sessions of 1s start at most eight times per schedule in 20s (at most 64 attempts total), and
// even when the two schedules interleave, a >= 3.2s delay split by a 1s bootstrap burst leaves a
// gap of at least 1s while staying under 10s.
void
reconnect_delays_grow_while_operations_keep_arriving([[maybe_unused]] context& ctx)
{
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

  assert_eq(hellos.size(), clients, "clients that reconnected");
  for (const auto& [client, times] : hellos) {
    auto previous = dropped_at;
    auto widest = fake_kv_node::clock::duration::zero();
    for (const auto& time : times) {
      widest = std::max(widest, time - previous);
      assert_true(time - previous <= 10s,
                  "client " + client + ": a reconnect came " +
                    std::to_string(millis(time - previous)) + "ms after the previous one");
      previous = time;
    }
    assert_true(times.front() - dropped_at < 500ms,
                "client " + client + ": first reconnect came " +
                  std::to_string(millis(times.front() - dropped_at)) + "ms after the drop");
    assert_true(widest >= 1000ms,
                "client " + client + ": widest gap between reconnects is " +
                  std::to_string(millis(widest)) + "ms");
    // At most four attempts per bootstrap and eight bootstraps per schedule across the bucket and
    // cluster GCCCP sessions within 20s.
    assert_true(times.size() <= 64,
                "client " + client + ": " + std::to_string(times.size()) + " connections in " +
                  std::to_string(millis(window)) + "ms");
  }

  // Two schedules per client, the bucket's and the cluster GCCCP session's, each starting at most
  // eight sessions of 1s in 20s while its delays grow.
  for (const auto& [client, starts] : node.session_starts_by_client()) {
    assert_true(starts.size() <= 16,
                "client " + client + ": " + std::to_string(starts.size()) + " sessions in " +
                  std::to_string(millis(window)) + "ms");
  }

  for (auto& cluster : clusters) {
    cluster.close().get();
  }
}

// Regression: a node that came back and was lost again must be retried at the first delay, not
// at the delay its earlier failures had reached, once its session has stayed up for
// kv_stable_session_age (4s).
void
a_recovered_node_is_retried_at_the_first_delay_after_its_next_loss([[maybe_unused]] context& ctx)
{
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
    return err.ec() == errc::key_value::document_not_found;
  };
  const auto any_hello = [&node] {
    return !node.hellos_by_client().empty();
  };
  node.resume();
  assert_true(wait_until(reconnected, 15s),
              "the bucket did not answer within 15s of the node answering again");
  std::this_thread::sleep_for(4500ms);

  node.reset_counters();
  const auto dropped_at = fake_kv_node::clock::now();
  node.drop_all_connections();
  assert_true(wait_until(any_hello, 10s), "no reconnect within 10s of the second drop");
  const auto first = node.hellos_by_client().begin()->second.front() - dropped_at;
  assert_true(first >= 45ms && first < 500ms,
              "first reconnect after the second drop came " + std::to_string(millis(first)) +
                "ms after it");

  cluster.close().get();
}

// Restarting the count on bootstrap would reconnect to a node that drops every session at the
// first delay forever.
// Sessions that bootstrap and drop must still be paced: sessions start at [0.05,0.1),
// [0.15,0.3), [0.35,0.7), [0.75,1.5), [1.55,3.1) and [3.15,6.3)s, the last after a 1.6-3.2s delay.
void
a_node_that_drops_every_session_after_bootstrap_is_reconnected_to_less_often(
  [[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  auto cluster = open_bucket(node);

  node.close_bucket_sessions_after_bootstrap(true);
  node.reset_counters();
  const auto dropped_at = fake_kv_node::clock::now();
  node.drop_all_connections();
  std::this_thread::sleep_for(8s);
  const auto hellos = node.hellos_by_client();

  assert_true(node.bootstrapped() >= 3,
              std::to_string(node.bootstrapped()) + " sessions bootstrapped after the drop");
  assert_eq(hellos.size(), std::size_t{ 1 }, "clients that reconnected");
  auto previous = dropped_at;
  auto widest = fake_kv_node::clock::duration::zero();
  for (const auto& time : hellos.begin()->second) {
    widest = std::max(widest, time - previous);
    previous = time;
  }
  assert_true(widest >= 1500ms,
              "widest gap between reconnects is " + std::to_string(millis(widest)) + "ms");

  cluster.close().get();
}
} // namespace

auto
tests() -> test_suite
{
  const auto native_speed = std::make_shared<const needs_native_speed>();
  return {
    suite_name,
    {
      { CASE(a_login_slower_than_key_value_timeout_completes_within_connect_timeout),
        { native_speed },
        timeout::slow },
      { CASE(a_login_within_key_value_timeout_completes_when_connect_timeout_is_shorter),
        { native_speed },
        timeout::slow },
      { CASE(reconnect_backoff_draws_from_a_doubling_window_capped_at_4s) },
      { CASE(a_seed_that_never_answers_the_login_hands_over_to_the_next_seed),
        { native_speed },
        timeout::slow },
      { CASE(a_silent_seed_leaves_time_for_a_slow_seed_after_it), { native_speed }, timeout::slow },
      { CASE(a_slow_seed_before_a_silent_one_gets_a_widened_login_bound),
        { native_speed },
        timeout::slow },
      { CASE(attempts_within_one_session_back_off), { native_speed }, timeout::slow },
      { CASE(reconnects_to_an_unresponsive_node_back_off_with_jitter),
        { native_speed },
        timeout::slow },
      { CASE(reconnect_delays_grow_while_operations_keep_arriving),
        { native_speed },
        timeout::slow },
      { CASE(a_recovered_node_is_retried_at_the_first_delay_after_its_next_loss),
        { native_speed },
        timeout::slow },
      { CASE(a_node_that_drops_every_session_after_bootstrap_is_reconnected_to_less_often),
        { native_speed },
        timeout::slow },
    },
  };
}

} // namespace couchbase::test
