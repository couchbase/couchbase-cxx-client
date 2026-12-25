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

// The caller of a range scan and the io thread share the scan's stream map (CXXCBC-1356). Only
// ThreadSanitizer reliably reports an unprotected access.

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "utils/fake_kv_node.hxx"
#include "utils/watch_close_test_helpers.hxx"

#include "core/agent_group.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_options.hxx"
#include "core/origin.hxx"
#include "core/range_scan_orchestrator.hxx"
#include "core/scan_result.hxx"
#include "core/topology/configuration.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/collection.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/scope.hxx>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <string>
#include <system_error>
#include <thread>
#include <utility>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

constexpr std::uint8_t opcode_range_scan_create{ 0xda };
constexpr std::uint16_t status_not_found{ 0x01 };

class scan_fixture
{
public:
  scan_fixture()
  {
    node_.answer(opcode_range_scan_create, status_not_found);
    core::cluster_credentials credentials{};
    credentials.username = "Administrator";
    credentials.password = "password";
    credentials.allowed_sasl_mechanisms = { "PLAIN" };
    session_.open(core::origin{ std::move(credentials),
                                core::utils::parse_connection_string(node_.connection_string()) },
                  "scan");
    assert_success(agents_.open_bucket("default"), "the agent opens the bucket");
  }

  // Scans the vbuckets one after another. None of them holds a matching document.
  auto scan() -> core::scan_result
  {
    core::range_scan_orchestrator_options options{};
    options.timeout = scaled_budget(5s);
    core::range_scan_orchestrator orchestrator{ session_.io(),
                                                agents_.get_agent("default").value(),
                                                core::topology::configuration::vbucket_map(64,
                                                                                           { 0 }),
                                                scope::default_name,
                                                collection::default_name,
                                                core::range_scan{},
                                                options };
    auto result = orchestrator.scan();
    assert_true(result.has_value(), "the scan starts");
    return std::move(result.value());
  }

private:
  utils::fake_kv_node node_{};
  utils::drainable_core_cluster session_{};
  core::agent_group agents_{ session_.io(), { { session_.core() } } };
};

auto
next(const core::scan_result& result) -> std::future<std::error_code>
{
  auto answered = std::make_shared<std::promise<std::error_code>>();
  auto future = answered->get_future();
  result.next([answered](const core::range_scan_item& /* item */, std::error_code ec) {
    answered->set_value(ec);
  });
  return future;
}

auto
answer_of(std::future<std::error_code>& answer, const std::string& label) -> std::error_code
{
  assert_true(answer.wait_for(scaled_budget(5s)) == std::future_status::ready,
              label + " is answered");
  return answer.get();
}

// Regression: cancel() walked the stream map without the lock, while a waiting next() erased the
// vbucket that had finished.
void
cancel_does_not_race_a_vbucket_that_finishes([[maybe_unused]] context& ctx)
{
  scan_fixture fixture;
  auto result = fixture.scan();

  auto waiting = next(result);
  result.cancel();

  assert_error(answer_of(waiting, "the waiting next()"),
               errc::key_value::range_scan_completed,
               "the scan ends after the cancel");
}

// Regression: next() read the size of the stream map without the lock, while an earlier next()
// erased the vbuckets that had finished.
void
next_does_not_race_a_vbucket_that_finishes([[maybe_unused]] context& ctx)
{
  scan_fixture fixture;
  auto result = fixture.scan();

  // Relaxed, because a release store and an acquire load would order the erases before the second
  // next() and hide the race from ThreadSanitizer.
  auto ended = std::make_shared<std::atomic<bool>>(false);
  result.next([ended](const core::range_scan_item& /* item */, std::error_code ec) {
    ended->store(ec == errc::key_value::range_scan_completed, std::memory_order_relaxed);
  });
  const auto deadline = std::chrono::steady_clock::now() + scaled_budget(5s);
  while (!ended->load(std::memory_order_relaxed) && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(10ms);
  }
  assert_true(ended->load(std::memory_order_relaxed),
              "the first next() reaches the end of the scan");

  auto second = next(result);
  assert_error(answer_of(second, "the second next()"),
               errc::key_value::range_scan_completed,
               "every vbucket has finished");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(cancel_does_not_race_a_vbucket_that_finishes), {}, timeout::slow },
      { CASE(next_does_not_race_a_vbucket_that_finishes), {}, timeout::slow },
    },
  };
}
} // namespace couchbase::test
