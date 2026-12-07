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

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "core/io/reconnect_schedule.hxx"

#include <chrono>
#include <string>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;
using core::io::reconnect_schedule;

// Jitter window of one value, so every delay equals its base delay: 50ms doubling to 4s.
auto
make_schedule() -> reconnect_schedule
{
  return { { 50ms, 4s, 2.0, { 1.0, 1.0 } }, 4s };
}

auto
millis(reconnect_schedule::clock::duration d) -> long long
{
  return std::chrono::duration_cast<std::chrono::milliseconds>(d).count();
}

const reconnect_schedule::clock::time_point start{ 1h };

void
a_node_without_losses_may_be_connected_to_at_once([[maybe_unused]] context& ctx)
{
  const auto schedule = make_schedule();
  assert_true(schedule.not_before("node:11210") <= start, "a node never lost is delayed");
}

void
consecutive_losses_double_the_delay([[maybe_unused]] context& ctx)
{
  auto schedule = make_schedule();
  auto now = start;
  for (const auto expected : { 50ms, 100ms, 200ms, 400ms }) {
    const auto not_before = schedule.session_lost("node:11210", now);
    assert_eq(millis(not_before - now), millis(expected), "delay after a loss");
    assert_true(schedule.not_before("node:11210") == not_before, "recorded not_before");
    now = not_before + 10ms;
  }
}

// Restarting the count on bootstrap would reconnect to a node that drops every session at the
// first delay forever.
void
a_session_lost_before_stable_session_age_counts_as_a_failure([[maybe_unused]] context& ctx)
{
  auto schedule = make_schedule();
  schedule.session_lost("node:11210", start);
  const auto bootstrapped_at = start + 1s;
  schedule.session_bootstrapped("node:11210", bootstrapped_at);

  const auto lost_at = bootstrapped_at + 3999ms;
  assert_eq(millis(schedule.session_lost("node:11210", lost_at) - lost_at),
            millis(100ms),
            "delay after a session that stayed up for less than stable_session_age");
}

void
a_session_that_stayed_up_for_stable_session_age_restarts_the_count([[maybe_unused]] context& ctx)
{
  auto schedule = make_schedule();
  auto now = start;
  for (int i = 0; i < 5; ++i) {
    now = schedule.session_lost("node:11210", now);
  }
  schedule.session_bootstrapped("node:11210", now);

  const auto lost_at = now + 4s;
  assert_eq(millis(schedule.session_lost("node:11210", lost_at) - lost_at),
            millis(50ms),
            "delay after a session that stayed up for stable_session_age");
}

void
each_node_has_its_own_count([[maybe_unused]] context& ctx)
{
  auto schedule = make_schedule();
  schedule.session_lost("first:11210", start);
  schedule.session_lost("first:11210", start + 1s);

  const auto lost_at = start + 2s;
  assert_eq(millis(schedule.session_lost("second:11210", lost_at) - lost_at),
            millis(50ms),
            "delay after the first loss of another node");
  assert_true(schedule.not_before("first:11210") == start + 1s + 100ms,
              "not_before of the first node");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_node_without_losses_may_be_connected_to_at_once) },
      { CASE(consecutive_losses_double_the_delay) },
      { CASE(a_session_lost_before_stable_session_age_counts_as_a_failure) },
      { CASE(a_session_that_stayed_up_for_stable_session_age_restarts_the_count) },
      { CASE(each_node_has_its_own_count) },
    },
  };
}
} // namespace couchbase::test
