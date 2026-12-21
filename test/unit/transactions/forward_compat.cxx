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

#include "core/transactions/forward_compat.hxx"

#include <asio/io_context.hpp>
#include <asio/post.hpp>

#include <tao/json/value.hpp>

#include <chrono>
#include <optional>

namespace couchbase::test
{
namespace
{
using couchbase::core::transactions::check_forward_compat;
using couchbase::core::transactions::forward_compat_stage;

void
unknown_forward_compat_stage_is_ignored([[maybe_unused]] context& ctx)
{
  const tao::json::value fc{
    { "FUTURE_STAGE", tao::json::value::array({ { { "e", "FUTURE_EXT" }, { "b", "f" } } }) },
  };
  auto err = check_forward_compat(forward_compat_stage::GETS_READING_ATR, fc);
  assert_true(!err.has_value(),
              "an unknown forward-compatibility stage does not throw or reject unrelated stages");
}

void
unknown_stage_does_not_mask_known_stage_failure([[maybe_unused]] context& ctx)
{
  const tao::json::value fc{
    { "FUTURE_STAGE", tao::json::value::array({ { { "e", "FUTURE_EXT" }, { "b", "f" } } }) },
    { "G_A", tao::json::value::array({ { { "e", "UNSUPPORTED_EXT" }, { "b", "f" } } }) },
  };
  auto err = check_forward_compat(forward_compat_stage::GETS_READING_ATR, fc);
  assert_true(err.has_value(),
              "a known stage rule still triggers when an unknown stage key is also present");
  assert_eq(err->cause(),
            couchbase::core::transactions::FORWARD_COMPATIBILITY_FAILURE,
            "the failure reports FORWARD_COMPATIBILITY_FAILURE");
}

void
non_object_forward_compat_value_is_ignored([[maybe_unused]] context& ctx)
{
  auto err = check_forward_compat(forward_compat_stage::GET_MULTI_GET, tao::json::value(42));
  assert_true(!err.has_value(), "a non-object forward-compatibility value does not throw");
}

void
protocol_version_without_minor_part_defaults_minor_to_zero([[maybe_unused]] context& ctx)
{
  const tao::json::value higher_major{
    { "GM_G", tao::json::value::array({ { { "b", "f" }, { "p", "999" } } }) },
  };
  auto err = check_forward_compat(forward_compat_stage::GET_MULTI_GET, higher_major);
  assert_true(err.has_value(),
              "a protocol rule without a minor part still fails when major exceeds supported");
  assert_eq(err->cause(),
            couchbase::core::transactions::FORWARD_COMPATIBILITY_FAILURE,
            "the failure reports FORWARD_COMPATIBILITY_FAILURE");

  const tao::json::value supported_major{
    { "GM_G", tao::json::value::array({ { { "b", "f" }, { "p", "2" } } }) },
  };
  auto ok = check_forward_compat(forward_compat_stage::GET_MULTI_GET, supported_major);
  assert_true(!ok.has_value(),
              "a protocol rule without a minor part passes when major.0 is supported");
}

void
lower_major_with_higher_minor_protocol_version_passes([[maybe_unused]] context& ctx)
{
  for (const char* version : { "1.5", "1.0", "2.0" }) {
    const tao::json::value fc{
      { "G", tao::json::value::array({ { { "b", "f" }, { "p", version } } }) },
    };
    auto err = check_forward_compat(forward_compat_stage::GETS, fc);
    assert_false(err.has_value(), "a protocol rule at or below the supported 2.0 version passes");
  }
}

void
higher_major_or_equal_major_higher_minor_protocol_version_fails([[maybe_unused]] context& ctx)
{
  for (const char* version : { "2.1", "3.0", "3.5" }) {
    const tao::json::value fc{
      { "G", tao::json::value::array({ { { "b", "f" }, { "p", version } } }) },
    };
    auto err = check_forward_compat(forward_compat_stage::GETS, fc);
    assert_true(err.has_value(), "a protocol rule exceeding the supported 2.0 version fails");
    assert_false(err->should_retry(), "FAIL_FAST_TXN does not request retry");
    assert_eq(err->cause(),
              couchbase::core::transactions::FORWARD_COMPATIBILITY_FAILURE,
              "the failure reports FORWARD_COMPATIBILITY_FAILURE");
  }
}

void
async_retry_txn_with_ra_delay_does_not_block_io_thread([[maybe_unused]] context& ctx)
{
  asio::io_context io{ 1 };
  const tao::json::value fc{
    { "G",
      tao::json::value::array({ { { "e", "UNSUPPORTED_EXT" }, { "b", "r" }, { "ra", 250U } } }) },
  };

  bool probe_ran_before_fc{ false };
  bool fc_completed{ false };
  std::optional<couchbase::core::transactions::transaction_operation_failed> observed;

  const auto start = std::chrono::steady_clock::now();
  check_forward_compat(
    io,
    forward_compat_stage::GETS,
    fc,
    [&](std::optional<couchbase::core::transactions::transaction_operation_failed> err) {
      fc_completed = true;
      observed = std::move(err);
    });

  assert_false(fc_completed, "callback waits for the ra timer");

  asio::post(io, [&]() {
    probe_ran_before_fc = !fc_completed;
  });

  io.run();
  const auto total_elapsed = std::chrono::steady_clock::now() - start;

  assert_true(probe_ran_before_fc, "posted work runs on the single IO thread before ra elapses");
  assert_true(fc_completed, "forward-compat callback fires once ra expires");
  assert_true(total_elapsed >= std::chrono::milliseconds{ 200 },
              "callback waits for the configured ra delay");
  assert_true(observed.has_value(), "RETRY_TXN produces transaction_operation_failed");
  assert_true(observed->should_retry(), "RETRY_TXN sets should_retry");
  assert_eq(observed->cause(),
            couchbase::core::transactions::FORWARD_COMPATIBILITY_FAILURE,
            "the failure reports FORWARD_COMPATIBILITY_FAILURE");
}

void
async_fail_fast_and_continue_complete_inline([[maybe_unused]] context& ctx)
{
  asio::io_context io{ 1 };
  const tao::json::value fail_fast{
    { "G", tao::json::value::array({ { { "e", "UNSUPPORTED_EXT" }, { "b", "f" } } }) },
  };
  bool failed_inline{ false };
  check_forward_compat(
    io,
    forward_compat_stage::GETS,
    fail_fast,
    [&](std::optional<couchbase::core::transactions::transaction_operation_failed> err) {
      failed_inline = err.has_value() && !err->should_retry();
    });
  assert_true(failed_inline, "FAIL_FAST_TXN delivers inline without arming a timer");

  bool passed_inline{ false };
  check_forward_compat(
    io,
    forward_compat_stage::GETS,
    std::nullopt,
    [&](std::optional<couchbase::core::transactions::transaction_operation_failed> err) {
      passed_inline = !err.has_value();
    });
  assert_true(passed_inline, "absent forward_compat delivers inline");
}

void
async_malformed_forward_compat_completes_through_callback([[maybe_unused]] context& ctx)
{
  // A forward-compatibility rule missing required "b" fails parsing; the async overload delivers
  // that failure through cb rather than throwing after callers have moved cb.
  asio::io_context io{ 1 };
  const tao::json::value malformed{
    { "G", tao::json::value::array({ { { "e", "UNSUPPORTED_EXT" } } }) },
  };
  int calls{ 0 };
  std::optional<couchbase::core::transactions::transaction_operation_failed> observed;
  bool threw{ false };
  try {
    check_forward_compat(
      io,
      forward_compat_stage::GETS,
      malformed,
      [&](std::optional<couchbase::core::transactions::transaction_operation_failed> err) {
        calls++;
        observed = std::move(err);
      });
  } catch (...) {
    threw = true;
  }
  io.run();
  assert_false(threw, "a malformed forward-compat block does not throw out of the async check");
  assert_eq(calls, 1, "the callback runs exactly once");
  assert_true(observed.has_value(), "the malformed block is reported as an error");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    "unit/transactions/forward_compat",
    {
      { CASE(unknown_forward_compat_stage_is_ignored), {}, timeout::instant },
      { CASE(unknown_stage_does_not_mask_known_stage_failure), {}, timeout::instant },
      { CASE(non_object_forward_compat_value_is_ignored), {}, timeout::instant },
      { CASE(protocol_version_without_minor_part_defaults_minor_to_zero), {}, timeout::instant },
      { CASE(lower_major_with_higher_minor_protocol_version_passes), {}, timeout::instant },
      { CASE(higher_major_or_equal_major_higher_minor_protocol_version_fails),
        {},
        timeout::instant },
      { CASE(async_retry_txn_with_ra_delay_does_not_block_io_thread), {}, timeout::fast },
      { CASE(async_fail_fast_and_continue_complete_inline), {}, timeout::instant },
      { CASE(async_malformed_forward_compat_completes_through_callback), {}, timeout::instant },
    },
  };
}

} // namespace couchbase::test
