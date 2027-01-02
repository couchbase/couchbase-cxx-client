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
#include "core/tracing/constants.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/collection.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/scope.hxx>
#include <couchbase/tracing/request_span.hxx>
#include <couchbase/tracing/request_tracer.hxx>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

constexpr std::uint8_t opcode_range_scan_create{ 0xda };
constexpr std::uint8_t opcode_range_scan_continue{ 0xdb };
constexpr std::uint8_t opcode_range_scan_cancel{ 0xdc };

constexpr std::uint16_t status_success{ 0x00 };
constexpr std::uint16_t status_not_found{ 0x01 };
constexpr std::uint16_t status_internal_error{ 0x84 };
constexpr std::uint16_t status_busy{ 0x85 };
constexpr std::uint16_t status_range_scan_more{ 0xa6 };
constexpr std::uint16_t status_range_scan_complete{ 0xa7 };

auto
fake_scan_uuid() -> std::string
{
  return std::string(16, 's');
}

auto
ids_only_extras() -> std::string
{
  return std::string(4, '\0');
}

auto
encode_keys_only_payload(const std::vector<std::string>& keys) -> std::string
{
  std::string out;
  for (const auto& key : keys) {
    out.push_back(static_cast<char>(key.size()));
    out.append(key);
  }
  return out;
}

class scan_spy_tracer final : public couchbase::tracing::request_tracer
{
public:
  struct state {
    utils::one_shot_signal partition_ended{};

    void on_span_end(const std::string& name)
    {
      if (name == core::tracing::operation::mcbp_range_scan_partition) {
        partition_ended.signal();
      }
    }
  };

  class spy_span final : public couchbase::tracing::request_span
  {
  public:
    spy_span(std::string name,
             std::shared_ptr<couchbase::tracing::request_span> parent,
             std::shared_ptr<state> shared)
      : couchbase::tracing::request_span(std::move(name), std::move(parent))
      , state_{ std::move(shared) }
    {
    }

    void add_tag(const std::string& /* name */, std::uint64_t /* value */) override
    {
    }

    void add_tag(const std::string& /* name */, const std::string& /* value */) override
    {
    }

    void end() override
    {
      state_->on_span_end(name());
    }

  private:
    std::shared_ptr<state> state_;
  };

  auto start_span(std::string name, std::shared_ptr<couchbase::tracing::request_span> parent)
    -> std::shared_ptr<couchbase::tracing::request_span> override
  {
    return std::make_shared<spy_span>(std::move(name), std::move(parent), state_);
  }

  [[nodiscard]] auto wait_for_partition_ended(std::chrono::milliseconds budget) const -> bool
  {
    return state_->partition_ended.wait_for(budget);
  }

private:
  std::shared_ptr<state> state_{ std::make_shared<state>() };
};

class scan_fixture
{
public:
  explicit scan_fixture(bool answer_not_found = true)
  {
    if (answer_not_found) {
      node_.answer(opcode_range_scan_create, status_not_found);
    }
    core::cluster_credentials credentials{};
    credentials.username = "Administrator";
    credentials.password = "password";
    credentials.allowed_sasl_mechanisms = { "PLAIN" };
    session_.open(core::origin{ std::move(credentials),
                                core::utils::parse_connection_string(node_.connection_string()) },
                  "scan");
    assert_success(agents_.open_bucket("default"), "the agent opens the bucket");
  }

  [[nodiscard]] auto node() -> utils::fake_kv_node&
  {
    return node_;
  }

  [[nodiscard]] auto io() -> asio::io_context&
  {
    return session_.io();
  }

  [[nodiscard]] auto close_and_drain(std::chrono::milliseconds budget, const std::string& label)
    -> bool
  {
    return session_.close_and_drain(budget, label);
  }

  // Starts a range scan over the given number of vbuckets on node 0.
  auto scan(std::size_t vbuckets = 64,
            core::range_scan_orchestrator_options options = {},
            std::variant<std::monostate, core::range_scan, core::prefix_scan, core::sampling_scan>
              scan_type = core::range_scan{}) -> core::scan_result
  {
    if (options.timeout == core::timeout_defaults::key_value_scan_timeout) {
      options.timeout = scaled_budget(5s);
    }
    core::range_scan_orchestrator orchestrator{ session_.io(),
                                                agents_.get_agent("default").value(),
                                                core::topology::configuration::vbucket_map(vbuckets,
                                                                                           { 0 }),
                                                scope::default_name,
                                                collection::default_name,
                                                std::move(scan_type),
                                                std::move(options) };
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

template<typename Predicate>
auto
wait_until(Predicate&& pred, std::chrono::milliseconds budget) -> bool
{
  const auto deadline = std::chrono::steady_clock::now() + budget;
  while (!pred() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(5ms);
  }
  return pred();
}

// Regression (CXXCBC-1447): cancel() completes a parked next() while CREATE is in flight;
// dropping scan_result then destroys the orchestrator and ends range_scan_span_tracker.
void
cancel_completes_parked_next_while_create_is_in_flight([[maybe_unused]] context& ctx)
{
  scan_fixture fixture{ false };
  fixture.node().hold(opcode_range_scan_create);
  fixture.node().answer_raw(opcode_range_scan_cancel, status_success);

  auto spy_tracer = std::make_shared<scan_spy_tracer>();
  auto spans_done = std::make_shared<std::promise<std::error_code>>();
  auto spans_done_future = spans_done->get_future();
  auto span_tracker =
    std::make_shared<core::range_scan_span_tracker>([spans_done](std::error_code ec) {
      spans_done->set_value(ec);
    });
  std::weak_ptr<core::range_scan_span_tracker> weak_tracker{ span_tracker };

  core::range_scan_orchestrator_options options{};
  options.timeout = scaled_budget(10s);
  options.ids_only = true;
  options.tracer = core::tracing::tracer_wrapper::create(spy_tracer, nullptr);
  options.parent_span = spy_tracer->start_span("range_scan", nullptr);
  options.span_tracker = span_tracker;

  auto result = fixture.scan(4, std::move(options));
  assert_true(fixture.node().wait_for_held(opcode_range_scan_create, 1, scaled_budget(5s)),
              "RANGE_SCAN_CREATE reaches the server");

  auto waiting = next(result);
  utils::run_posted_handlers(fixture.io());
  assert_true(waiting.wait_for(0ms) == std::future_status::timeout,
              "next() is parked while CREATE is held");

  result.cancel();

  // cancel() wakes the parked next() within the 1 s budget, ahead of the scan timeout.
  assert_true(waiting.wait_for(scaled_budget(1s)) == std::future_status::ready,
              "parked next() completes promptly after cancel()");
  assert_error(waiting.get(),
               errc::key_value::range_scan_completed,
               "cancelled next() reports range_scan_completed");

  // Deliver the delayed CREATE reply after cancel(); the stream sends CANCEL and closes its span.
  fixture.node().release_held(opcode_range_scan_create, status_success, {}, fake_scan_uuid());
  span_tracker->finish(errc::common::request_canceled);
  span_tracker.reset();
  result = {};

  assert_true(spans_done_future.wait_for(scaled_budget(5s)) == std::future_status::ready,
              "range_scan_span_tracker completes after cancel and drop");
  assert_error(spans_done_future.get(),
               errc::common::request_canceled,
               "span tracker records cancellation error");
  assert_true(wait_until(
                [&weak_tracker] {
                  return weak_tracker.expired();
                },
                scaled_budget(5s)),
              "range_scan_span_tracker is released after scan_result is dropped");
  assert_true(fixture.node().received(opcode_range_scan_cancel) >= 1,
              "server received RANGE_SCAN_CANCEL after delayed CREATE reply");
}

// Regression (CXXCBC-1447): cancel() completes a parked next() while CONTINUE is in flight
// and finishes range_scan_span_tracker once scan_result is dropped.
void
cancel_completes_parked_next_during_continue_and_ends_spans([[maybe_unused]] context& ctx)
{
  scan_fixture fixture{ false };
  fixture.node().answer_raw(opcode_range_scan_create, status_success, {}, fake_scan_uuid());
  fixture.node().hold(opcode_range_scan_continue);
  fixture.node().answer_raw(opcode_range_scan_cancel, status_success);

  auto spy_tracer = std::make_shared<scan_spy_tracer>();
  auto spans_done = std::make_shared<std::promise<std::error_code>>();
  auto spans_done_future = spans_done->get_future();
  auto span_tracker =
    std::make_shared<core::range_scan_span_tracker>([spans_done](std::error_code ec) {
      spans_done->set_value(ec);
    });
  std::weak_ptr<core::range_scan_span_tracker> weak_tracker{ span_tracker };

  core::range_scan_orchestrator_options options{};
  options.timeout = scaled_budget(10s);
  options.ids_only = true;
  options.tracer = core::tracing::tracer_wrapper::create(spy_tracer, nullptr);
  options.parent_span = spy_tracer->start_span("range_scan", nullptr);
  options.span_tracker = span_tracker;

  auto result = fixture.scan(4, std::move(options));
  assert_true(fixture.node().wait_for_held(opcode_range_scan_continue, 1, scaled_budget(5s)),
              "RANGE_SCAN_CONTINUE reaches the server");

  auto waiting = next(result);
  utils::run_posted_handlers(fixture.io());
  assert_true(waiting.wait_for(0ms) == std::future_status::timeout,
              "next() is parked while CONTINUE is held");

  result.cancel();

  assert_true(waiting.wait_for(scaled_budget(1s)) == std::future_status::ready,
              "parked next() completes promptly after cancel() during CONTINUE");
  assert_error(waiting.get(),
               errc::key_value::range_scan_completed,
               "cancelled next() reports range_scan_completed");

  fixture.node().release_held(opcode_range_scan_continue,
                              status_range_scan_more,
                              ids_only_extras(),
                              encode_keys_only_payload({ "doc-1" }));
  span_tracker->finish(errc::common::request_canceled);
  span_tracker.reset();
  result = {};

  assert_true(spans_done_future.wait_for(scaled_budget(5s)) == std::future_status::ready,
              "range_scan_span_tracker finishes promptly after cancel during CONTINUE");
  assert_true(wait_until(
                [&weak_tracker] {
                  return weak_tracker.expired();
                },
                scaled_budget(5s)),
              "range_scan_span_tracker is released after drop");
  assert_true(fixture.node().received(opcode_range_scan_cancel) >= 1,
              "server received RANGE_SCAN_CANCEL for the active stream");
}

// Regression (CXXCBC-1447): concurrent next() and cancel() invoke the callback once with
// range_scan_completed.
void
concurrent_next_and_cancel_completes_exactly_once([[maybe_unused]] context& ctx)
{
  scan_fixture fixture{ false };
  fixture.node().hold(opcode_range_scan_create);

  for (int i = 0; i < 64; ++i) {
    core::range_scan_orchestrator_options options{};
    options.timeout = scaled_budget(10s);
    auto result = fixture.scan(2, std::move(options));

    std::atomic<int> arrived{ 0 };
    auto calls = std::make_shared<std::atomic<int>>(0);
    auto answered = std::make_shared<std::promise<std::error_code>>();
    auto future = answered->get_future();

    auto run_next = [&result, calls, answered]() {
      result.next([calls, answered](const core::range_scan_item& /* item */, std::error_code ec) {
        if (calls->fetch_add(1, std::memory_order_acq_rel) == 0) {
          answered->set_value(ec);
        }
      });
    };

    // Alternate which thread runs next() vs cancel() so both arrival orders are exercised.
    if (i % 2 == 0) {
      std::thread canceller([&result, &arrived] {
        arrived.fetch_add(1, std::memory_order_acq_rel);
        while (arrived.load(std::memory_order_acquire) < 2) {
          std::this_thread::yield();
        }
        result.cancel();
      });
      arrived.fetch_add(1, std::memory_order_acq_rel);
      while (arrived.load(std::memory_order_acquire) < 2) {
        std::this_thread::yield();
      }
      run_next();
      canceller.join();
    } else {
      std::thread reader([&arrived, &run_next] {
        arrived.fetch_add(1, std::memory_order_acq_rel);
        while (arrived.load(std::memory_order_acquire) < 2) {
          std::this_thread::yield();
        }
        run_next();
      });
      arrived.fetch_add(1, std::memory_order_acq_rel);
      while (arrived.load(std::memory_order_acquire) < 2) {
        std::this_thread::yield();
      }
      result.cancel();
      reader.join();
    }

    assert_true(future.wait_for(scaled_budget(1s)) == std::future_status::ready,
                "racing next() completes promptly");
    assert_error(future.get(),
                 errc::key_value::range_scan_completed,
                 "racing next() reports range_scan_completed");
    utils::run_posted_handlers(fixture.io());
    assert_eq(calls->load(std::memory_order_acquire), 1, "next() callback fires exactly once");

    auto after = next(result);
    assert_error(answer_of(after, "post-cancel next()"),
                 errc::key_value::range_scan_completed,
                 "subsequent next() reports range_scan_completed");
    fixture.node().release_held(opcode_range_scan_create, status_not_found);
  }
}

// Negative control: an uncancelled scan delivers all streamed items followed by
// range_scan_completed and finishes its span tracker.
void
uncancelled_scan_delivers_items_and_completes([[maybe_unused]] context& ctx)
{
  scan_fixture fixture{ false };
  fixture.node().answer_raw(opcode_range_scan_create, status_success, {}, fake_scan_uuid());
  fixture.node().answer_raw(opcode_range_scan_continue,
                            status_range_scan_complete,
                            ids_only_extras(),
                            encode_keys_only_payload({ "alpha", "beta" }));

  auto spy_tracer = std::make_shared<scan_spy_tracer>();
  auto spans_done = std::make_shared<std::promise<std::error_code>>();
  auto spans_done_future = spans_done->get_future();
  auto span_tracker =
    std::make_shared<core::range_scan_span_tracker>([spans_done](std::error_code ec) {
      spans_done->set_value(ec);
    });

  core::range_scan_orchestrator_options options{};
  options.timeout = scaled_budget(5s);
  options.ids_only = true;
  options.tracer = core::tracing::tracer_wrapper::create(spy_tracer, nullptr);
  options.parent_span = spy_tracer->start_span("range_scan", nullptr);
  options.span_tracker = span_tracker;

  auto result = fixture.scan(2, std::move(options));

  std::vector<std::string> keys;
  std::error_code terminal_ec{};
  for (int i = 0; i < 8; ++i) {
    auto item = result.next();
    if (!item.has_value()) {
      terminal_ec = item.error();
      break;
    }
    keys.push_back(item->key);
  }

  std::sort(keys.begin(), keys.end());
  const std::vector<std::string> expected{ "alpha", "alpha", "beta", "beta" };
  assert_true(keys == expected, "all items from both vbuckets are delivered");
  assert_error(terminal_ec,
               errc::key_value::range_scan_completed,
               "completed scan ends with range_scan_completed");

  span_tracker->finish({});
  assert_true(spans_done_future.wait_for(scaled_budget(5s)) == std::future_status::ready,
              "span tracker finishes for completed scan");
}

// Fatal stream errors reach next() whether next() is parked or called after stream_failed().
void
fatal_stream_error_is_delivered_to_next([[maybe_unused]] context& ctx)
{
  // Case 1: next() is parked before the fatal error arrives.
  {
    scan_fixture fixture{ false };
    fixture.node().hold(opcode_range_scan_create);

    core::range_scan_orchestrator_options options{};
    options.timeout = scaled_budget(5s);
    auto result = fixture.scan(4, std::move(options));

    assert_true(fixture.node().wait_for_held(opcode_range_scan_create, 1, scaled_budget(5s)),
                "parked-error CREATE reaches server");
    auto waiting = next(result);
    utils::run_posted_handlers(fixture.io());

    fixture.node().release_held(opcode_range_scan_create, status_internal_error);

    assert_error(answer_of(waiting, "parked next() on fatal error"),
                 errc::common::internal_server_failure,
                 "parked next() receives fatal stream error");

    auto after = next(result);
    assert_error(answer_of(after, "follow-up next() after fatal error"),
                 errc::key_value::range_scan_completed,
                 "subsequent next() reports range_scan_completed");
  }

  // Case 2: stream_failed() runs before next() is called.
  {
    scan_fixture fixture{ false };
    fixture.node().answer_raw(opcode_range_scan_create, status_internal_error);

    auto spy_tracer = std::make_shared<scan_spy_tracer>();
    core::range_scan_orchestrator_options options{};
    options.timeout = scaled_budget(5s);
    options.tracer = core::tracing::tracer_wrapper::create(spy_tracer, nullptr);
    options.parent_span = spy_tracer->start_span("range_scan", nullptr);

    auto result = fixture.scan(4, std::move(options));
    assert_true(spy_tracer->wait_for_partition_ended(scaled_budget(5s)),
                "failing partition finishes before next() is called");
    utils::run_posted_handlers(fixture.io());

    auto first = next(result);
    assert_error(answer_of(first, "post-failure next()"),
                 errc::common::internal_server_failure,
                 "fatal error buffered before next() is delivered");

    auto after = next(result);
    assert_error(answer_of(after, "follow-up next() after buffered fatal error"),
                 errc::key_value::range_scan_completed,
                 "subsequent next() reports range_scan_completed");
  }
}

// Regression (CXXCBC-1447): cancel() drains buffered items and queued async_send waiters when
// items_ is at capacity before destroying the channel.
void
cancel_drains_full_channel_with_queued_sends([[maybe_unused]] context& ctx)
{
  scan_fixture fixture{ false };
  fixture.node().answer_raw(opcode_range_scan_create, status_success, {}, fake_scan_uuid());
  fixture.node().answer_raw(opcode_range_scan_cancel, status_success);

  std::vector<std::string> batch;
  batch.reserve(1200);
  for (int i = 0; i < 1200; ++i) {
    batch.push_back("k-" + std::to_string(i));
  }
  fixture.node().answer_raw(opcode_range_scan_continue,
                            status_range_scan_complete,
                            ids_only_extras(),
                            encode_keys_only_payload(batch));

  auto spy_tracer = std::make_shared<scan_spy_tracer>();
  core::range_scan_orchestrator_options options{};
  options.timeout = scaled_budget(5s);
  options.ids_only = true;
  options.tracer = core::tracing::tracer_wrapper::create(spy_tracer, nullptr);
  options.parent_span = spy_tracer->start_span("range_scan", nullptr);

  auto result = fixture.scan(1, std::move(options));
  assert_true(spy_tracer->wait_for_partition_ended(scaled_budget(5s)),
              "stream pushes over 1024 items into items_");
  utils::run_posted_handlers(fixture.io());

  result.cancel();
  assert_true(
    fixture.close_and_drain(scaled_budget(2s), "full channel cancel"),
    "cancel() drains queued async_send waiters so io_context exits while scan_result lives");
  result = {};
}

// Regression (CXXCBC-1447): concurrent fatal stream errors deliver one fatal error followed by
// range_scan_completed.
void
cancel_after_queued_fatal_error_does_not_deliver_duplicate_errors([[maybe_unused]] context& ctx)
{
  scan_fixture fixture{ false };
  fixture.node().hold(opcode_range_scan_create);

  for (int i = 0; i < 8; ++i) {
    auto spy_tracer = std::make_shared<scan_spy_tracer>();
    core::range_scan_orchestrator_options options{};
    options.timeout = scaled_budget(5s);
    options.concurrency = 2;
    options.tracer = core::tracing::tracer_wrapper::create(spy_tracer, nullptr);
    options.parent_span = spy_tracer->start_span("range_scan", nullptr);

    auto result = fixture.scan(2, std::move(options));
    assert_true(fixture.node().wait_for_held(opcode_range_scan_create, 2, scaled_budget(5s)),
                "both CREATE requests reach the server");

    fixture.node().release_held(opcode_range_scan_create, status_internal_error);
    assert_true(spy_tracer->wait_for_partition_ended(scaled_budget(5s)),
                "failing partitions complete");
    utils::run_posted_handlers(fixture.io());

    auto first = next(result);
    auto second = next(result);
    const auto ec1 = answer_of(first, "first concurrent next() on dual fatal errors");
    const auto ec2 = answer_of(second, "second concurrent next() on dual fatal errors");

    const int fatal_count = static_cast<int>(ec1 == errc::common::internal_server_failure) +
                            static_cast<int>(ec2 == errc::common::internal_server_failure);
    const int completed_count = static_cast<int>(ec1 == errc::key_value::range_scan_completed) +
                                static_cast<int>(ec2 == errc::key_value::range_scan_completed);
    assert_eq(fatal_count, 1, "at most one fatal error is delivered");
    assert_eq(completed_count, 1, "second concurrent next() receives range_scan_completed");
  }
}

// Regression (CXXCBC-1447): cancelling while CREATE gets temporary_failure ends partition spans
// without retrying, while scan_result is still alive.
void
cancel_ends_partition_span_on_temporary_failure_without_retry([[maybe_unused]] context& ctx)
{
  scan_fixture fixture{ false };
  fixture.node().hold(opcode_range_scan_create);

  auto spy_tracer = std::make_shared<scan_spy_tracer>();
  auto spans_done = std::make_shared<std::promise<std::error_code>>();
  auto spans_done_future = spans_done->get_future();
  auto span_tracker =
    std::make_shared<core::range_scan_span_tracker>([spans_done](std::error_code ec) {
      spans_done->set_value(ec);
    });

  core::range_scan_orchestrator_options options{};
  options.timeout = scaled_budget(5s);
  options.tracer = core::tracing::tracer_wrapper::create(spy_tracer, nullptr);
  options.parent_span = spy_tracer->start_span("range_scan", nullptr);
  options.span_tracker = span_tracker;

  auto result = fixture.scan(4, std::move(options));
  assert_true(fixture.node().wait_for_held(opcode_range_scan_create, 1, scaled_budget(5s)),
              "RANGE_SCAN_CREATE reaches the server");

  result.cancel();
  fixture.node().release_held(opcode_range_scan_create, status_busy);
  span_tracker->finish(errc::common::request_canceled);

  assert_true(spans_done_future.wait_for(scaled_budget(5s)) == std::future_status::ready,
              "range_scan_span_tracker finishes while scan_result remains alive");
  assert_error(spans_done_future.get(),
               errc::common::request_canceled,
               "span tracker records cancellation error");
  utils::run_posted_handlers(fixture.io());
  assert_eq(fixture.node().received(opcode_range_scan_create),
            std::size_t{ 1 },
            "cancelled partition is not retried after temporary_failure");
}

// Regression (CXXCBC-1447): reaching item_limit_ == 0 cancels the scan before invoking the
// callback, so dropping scan_result inside the callback is safe.
void
sampling_scan_item_limit_cancels_before_invoking_callback([[maybe_unused]] context& ctx)
{
  scan_fixture fixture{ false };
  fixture.node().answer_raw(opcode_range_scan_create, status_success, {}, fake_scan_uuid());
  fixture.node().answer_raw(opcode_range_scan_cancel, status_success);
  fixture.node().answer_raw(opcode_range_scan_continue,
                            status_range_scan_more,
                            ids_only_extras(),
                            encode_keys_only_payload({ "sample-1", "sample-2" }));

  core::range_scan_orchestrator_options options{};
  options.timeout = scaled_budget(5s);
  options.ids_only = true;

  auto result = std::make_shared<core::scan_result>(
    fixture.scan(1, std::move(options), core::sampling_scan{ 1 }));

  auto first = result->next();
  assert_true(first.has_value(), "sampling scan delivers its first item");
  assert_eq(first->key, std::string{ "sample-1" }, "first sampled key matches");

  bool callback_ran{ false };
  bool cancelled_in_callback{ false };
  std::error_code callback_ec{};
  result->next([&](const core::range_scan_item& /* item */, std::error_code ec) {
    callback_ran = true;
    callback_ec = ec;
    cancelled_in_callback = result->is_cancelled();
    result.reset();
  });

  assert_true(callback_ran, "item_limit_ == 0 callback ran");
  assert_true(cancelled_in_callback, "scan is already cancelled inside item_limit_ == 0 callback");
  assert_error(callback_ec,
               errc::key_value::range_scan_completed,
               "item_limit_ == 0 reports range_scan_completed");
}

// Concurrent next(), cancel(), and active stream delivery invoke the callback once with either
// an item or range_scan_completed.
void
concurrent_next_and_cancel_while_streaming_items([[maybe_unused]] context& ctx)
{
  scan_fixture fixture{ false };
  fixture.node().answer_raw(opcode_range_scan_create, status_success, {}, fake_scan_uuid());
  fixture.node().answer_raw(opcode_range_scan_cancel, status_success);
  fixture.node().answer_raw(opcode_range_scan_continue,
                            status_range_scan_complete,
                            ids_only_extras(),
                            encode_keys_only_payload({ "k1", "k2", "k3", "k4" }));

  for (int i = 0; i < 32; ++i) {
    core::range_scan_orchestrator_options options{};
    options.timeout = scaled_budget(5s);
    options.ids_only = true;
    options.concurrency = 4;
    auto result = fixture.scan(8, std::move(options));

    std::atomic<int> arrived{ 0 };
    auto calls = std::make_shared<std::atomic<int>>(0);
    auto answered = std::make_shared<std::promise<std::error_code>>();
    auto future = answered->get_future();

    std::thread canceller([&result, &arrived] {
      arrived.fetch_add(1, std::memory_order_acq_rel);
      while (arrived.load(std::memory_order_acquire) < 2) {
        std::this_thread::yield();
      }
      result.cancel();
    });

    arrived.fetch_add(1, std::memory_order_acq_rel);
    while (arrived.load(std::memory_order_acquire) < 2) {
      std::this_thread::yield();
    }
    result.next([calls, answered](const core::range_scan_item& /* item */, std::error_code ec) {
      if (calls->fetch_add(1, std::memory_order_acq_rel) == 0) {
        answered->set_value(ec);
      }
    });

    canceller.join();

    assert_true(future.wait_for(scaled_budget(1s)) == std::future_status::ready,
                "streaming next() completes promptly");
    const auto ec = future.get();
    assert_true(!ec || ec == errc::key_value::range_scan_completed,
                "streaming next() returns either an item or range_scan_completed: " + ec.message());
    utils::run_posted_handlers(fixture.io());
    assert_eq(calls->load(std::memory_order_acquire), 1, "streaming next() callback fires once");

    auto after = next(result);
    assert_error(answer_of(after, "post-cancel streaming next()"),
                 errc::key_value::range_scan_completed,
                 "post-cancel next() reports range_scan_completed");
  }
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
      { CASE(cancel_completes_parked_next_while_create_is_in_flight), {}, timeout::slow },
      { CASE(cancel_completes_parked_next_during_continue_and_ends_spans), {}, timeout::slow },
      { CASE(concurrent_next_and_cancel_completes_exactly_once), {}, timeout::slow },
      { CASE(uncancelled_scan_delivers_items_and_completes), {}, timeout::slow },
      { CASE(fatal_stream_error_is_delivered_to_next), {}, timeout::slow },
      { CASE(cancel_drains_full_channel_with_queued_sends), {}, timeout::slow },
      { CASE(cancel_after_queued_fatal_error_does_not_deliver_duplicate_errors),
        {},
        timeout::slow },
      { CASE(cancel_ends_partition_span_on_temporary_failure_without_retry), {}, timeout::slow },
      { CASE(sampling_scan_item_limit_cancels_before_invoking_callback), {}, timeout::slow },
      { CASE(concurrent_next_and_cancel_while_streaming_items), {}, timeout::slow },
    },
  };
}
} // namespace couchbase::test
