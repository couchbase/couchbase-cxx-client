/*
 *     Copyright 2021 Couchbase, Inc.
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

#include "core/cluster.hxx"
#include "core/transactions.hxx"
#include "core/transactions/attempt_context_testing_hooks.hxx"
#include "core/transactions/internal/exceptions_internal.hxx"
#include "core/transactions/internal/utils.hxx"
#include "core/transactions/transaction_get_result.hxx"

#include <couchbase/codec/default_json_transcoder.hxx>
#include <couchbase/transactions/transaction_get_result.hxx>

#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/steady_timer.hpp>

#include <chrono>
#include <cmath>
#include <cstddef>
#include <exception>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace couchbase::core::transactions;

const double min_jitter_fraction = 1.0 - RETRY_OP_JITTER;

constexpr auto one_ms = std::chrono::milliseconds(1);
constexpr auto ten_ms = std::chrono::milliseconds(10);
constexpr auto hundred_ms = std::chrono::milliseconds(100);

struct retry_state {
  std::vector<std::chrono::steady_clock::time_point> timings;

  void function()
  {
    timings.push_back(std::chrono::steady_clock::now());
    throw retry_operation("try again");
  }
  void function2()
  {
    timings.push_back(std::chrono::steady_clock::now());
  }
  auto timing_differences() -> std::vector<std::chrono::microseconds>
  {
    std::vector<std::chrono::microseconds> retval;
    auto last = timings.front();
    for (auto& t : timings) {
      retval.push_back(std::chrono::duration_cast<std::chrono::microseconds>(t - last));
      last = t;
    }
    return retval;
  }
};

void
exponential_backoff_with_a_timeout_gives_up_when_it_elapses([[maybe_unused]] context& ctx)
{
  retry_state state;
  const auto start = std::chrono::steady_clock::now();

  assert_throws<retry_operation_timeout>(
    [&state]() {
      retry_op_exponential_backoff_timeout<void>(one_ms, ten_ms, hundred_ms, [&state] {
        state.function();
      });
    },
    "the timeout is reported rather than retried forever");

  // The helper takes its deadline on entry, so the timeout cannot be declared until at least that
  // long has passed since start. Measured against the clock rather than against the recorded
  // timings, which begin after the first call and end before the one that throws.
  assert_false(state.timings.empty(), "the operation is called before the timeout is declared");
  assert_true(std::chrono::steady_clock::now() - start >= hundred_ms,
              "the timeout is not declared before it has elapsed");
}

void
exponential_backoff_with_a_timeout_bounds_the_retry_count([[maybe_unused]] context& ctx)
{
  retry_state state;

  assert_throws<retry_operation_timeout>(
    [&state]() {
      retry_op_exponential_backoff_timeout<void>(one_ms, ten_ms, hundred_ms, [&state] {
        state.function();
      });
    },
    "the timeout is reported rather than retried forever");

  // Minimum jitter maximises the count: the delays are 0.9, 1.8, 3.6, 7.2 ms and are then
  // clamped to ten_ms with the jitter discarded, so 13.5 ms of the hundred_ms budget buys eight
  // more full delays and a ninth truncated against the deadline. Thirteen delays, so fourteen
  // calls, and fifteen is out of reach. sleep_for may overshoot, which lowers the count, so only
  // the upper bound is checkable.
  assert_true(state.timings.size() < 15, "the delays are not shorter than the backoff schedule");
}

void
exponential_backoff_with_a_timeout_never_retries_faster_than_the_schedule(
  [[maybe_unused]] context& ctx)
{
  retry_state state;

  assert_throws<retry_operation_timeout>(
    [&state]() {
      retry_op_exponential_backoff_timeout<void>(one_ms, ten_ms, hundred_ms, [&state] {
        state.function();
      });
    },
    "the timeout is reported rather than retried forever");

  // The minimum delays: 0 for the first call, then 0.9, 1.8, 3.6, 7.2 ms, and ten_ms exactly once
  // the clamp discards the jitter. The last delay is whatever is left of the budget, so it is
  // excluded. Only the floor is checkable -- sleep_for may overshoot by any amount, so an upper
  // bound would be a flake -- which means the rule held here is that no retry comes sooner than
  // the schedule allows, not that the delays grow. A constant ten_ms delay would satisfy it.
  std::size_t count = 0;
  const auto last = state.timings.size() - 1;
  for (auto& t : state.timing_differences()) {
    if (count == 0) {
      assert_eq(t.count(), 0, "the first call is not delayed");
    } else if (count < last) {
      const auto min = min_jitter_fraction * std::pow(2, count - 1) * 1000.0;
      if (min < 10000) {
        assert_true(static_cast<double>(t.count()) >= min,
                    "the delay before a retry doubles, less the jitter");
      } else {
        assert_true(t.count() >= 10000, "the delay has reached the maximum");
      }
    }
    count++;
  }
}

void
exponential_backoff_with_a_timeout_always_calls_the_operation([[maybe_unused]] context& ctx)
{
  retry_state state;

  assert_throws<retry_operation_timeout>(
    [&state]() {
      retry_op_exponential_backoff_timeout<void>(ten_ms, ten_ms, ten_ms, [&state] {
        state.function();
      });
    },
    "the timeout is reported rather than retried forever");

  // A budget equal to the first delay usually allows one retry, and the jitter sometimes allows a
  // second; neither may reduce the operation to never being called at all.
  assert_false(state.timings.empty(), "a budget as short as the first delay still calls once");
}

// Calls delay until it fails, recording when each call completes, and returns the failure.
auto
run_until_failure(const async_timed_exp_delay& delay,
                  asio::io_context& io,
                  std::vector<std::chrono::steady_clock::time_point>& completions)
  -> std::exception_ptr
{
  std::exception_ptr failure;
  std::function<void()> step = [&] {
    delay([&](const std::exception_ptr& err) {
      completions.push_back(std::chrono::steady_clock::now());
      if (err) {
        failure = err;
        return;
      }
      step();
    });
  };
  step();
  io.run();
  return failure;
}

void
timed_exp_delay_fails_once_its_timeout_elapses([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  const async_timed_exp_delay delay(
    std::make_shared<asio::steady_timer>(io), one_ms, ten_ms, hundred_ms);
  std::vector<std::chrono::steady_clock::time_point> completions;
  const auto start = std::chrono::steady_clock::now();

  const auto failure = run_until_failure(delay, io, completions);

  assert_true(failure != nullptr, "the delay reports its timeout rather than waiting forever");
  try {
    std::rethrow_exception(failure);
  } catch (const retry_operation_timeout&) {
    assert_true(std::chrono::steady_clock::now() - start >= hundred_ms,
                "the timeout is not declared before it elapses");
    // Minimum jitter maximises the count: the delays are 0.9, 1.8, 3.6, 7.2 ms and are then
    // clamped to ten_ms, so 13.5 ms of the hundred_ms budget buys eight more full delays and a
    // ninth truncated against the deadline. Thirteen delays, so fourteen successful calls and a
    // fifteenth that fails; sixteen is out of reach. A timer may fire late, which lowers the
    // count, so only the upper bound is checkable.
    assert_true(completions.size() < 16, "the delays are not shorter than the schedule");
  } catch (...) {
    fail("the delay fails with retry_operation_timeout");
  }
}

void
timed_exp_delay_fails_once_its_retries_are_exhausted([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  async_timed_exp_delay delay(
    std::make_shared<asio::steady_timer>(io), one_ms, one_ms, std::chrono::seconds(10));
  delay.max_retries = 3;
  std::vector<std::chrono::steady_clock::time_point> completions;

  const auto failure = run_until_failure(delay, io, completions);

  assert_true(failure != nullptr, "the delay reports exhausted retries rather than waiting");
  try {
    std::rethrow_exception(failure);
  } catch (const retry_operation_retries_exhausted&) {
    // The first call starts the timeout, three more are delayed, and the fifth fails.
    assert_eq(completions.size(), std::size_t{ 5 }, "the delay allows max_retries delays");
  } catch (...) {
    fail("the delay fails with retry_operation_retries_exhausted");
  }
}

// The delay runs in completion handlers, where blocking the calling thread stalls every other
// operation on that IO thread.
void
timed_exp_delay_waits_without_blocking_the_caller([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  const async_timed_exp_delay delay(
    std::make_shared<asio::steady_timer>(io), hundred_ms, hundred_ms, std::chrono::seconds(10));
  bool started{ false };
  delay([&started](const std::exception_ptr& err) {
    started = err == nullptr;
  });
  assert_true(started, "the first call starts the timeout and completes inline");

  bool completed{ false };
  const auto called_at = std::chrono::steady_clock::now();
  delay([&completed](const std::exception_ptr& err) {
    completed = err == nullptr;
  });
  assert_true(std::chrono::steady_clock::now() - called_at < hundred_ms / 2,
              "the call returns before the delay elapses");
  assert_true(!completed, "the callback waits for the timer");

  io.run();
  assert_true(completed, "the callback runs once the timer fires");
  assert_true(std::chrono::steady_clock::now() - called_at >= hundred_ms * min_jitter_fraction,
              "the timer waits for the delay");
}

struct conversion_fixture {
  const std::string bucket{ "bucket" };
  const std::string scope{ "scope" };
  const std::string collection{ "collection" };
  const std::string key{ "key" };
  const couchbase::cas cas{ 100ULL };
  const tao::json::value content{ { "some_number", 0 } };
  const couchbase::codec::encoded_value json_content{
    couchbase::codec::default_json_transcoder::encode(content)
  };
  const transaction_links links{ "atr_id",
                                 "atr_bucket",
                                 "atr_scope",
                                 "atr_collection",
                                 "txn_id",
                                 "attempt_id",
                                 "op_id",
                                 json_content,
                                 {} /* binary_content */,
                                 "cas_pre_txn",
                                 "rev_pre_txn",
                                 0,
                                 "crc",
                                 "op",
                                 tao::json::value::array({ "xxx", "yyy" }),
                                 false };
  const document_metadata metadata{ "cas", "revid", 0, "crc32" };

  [[nodiscard]] auto make_core_result() const -> transaction_get_result
  {
    return transaction_get_result{
      { bucket, scope, collection, key }, json_content, cas.value(), links, metadata
    };
  }
};

void
a_core_get_result_converts_to_the_public_one([[maybe_unused]] context& ctx)
{
  const conversion_fixture f;
  auto core_result = f.make_core_result();

  auto public_result = core_result.to_public_result();

  assert_eq(public_result.id(), f.key, "the key survives the conversion");
  assert_true(public_result.content_as<tao::json::value>() == f.content,
              "the content survives the conversion");
  assert_eq(core_result.collection(), f.collection, "the collection is unchanged by converting");
  assert_eq(core_result.bucket(), f.bucket, "the bucket is unchanged by converting");
  assert_eq(core_result.scope(), f.scope, "the scope is unchanged by converting");
  assert_true(core_result.cas() == f.cas, "the CAS is unchanged by converting");
  assert_eq(core_result.key(), f.key, "the key is unchanged by converting");
  // The content is _moved_ into the public result, so core_result.content() is left in a valid but
  // unspecified state: nothing below may read it, and nothing here asserts what it holds.
}

void
a_core_get_result_survives_a_round_trip_through_the_public_one([[maybe_unused]] context& ctx)
{
  const conversion_fixture f;
  auto core_result = f.make_core_result();

  auto public_result = core_result.to_public_result();
  const transaction_get_result final_core_result(public_result);

  assert_eq(core_result.collection(), final_core_result.collection(), "the collection round-trips");
  assert_eq(core_result.bucket(), final_core_result.bucket(), "the bucket round-trips");
  assert_eq(core_result.scope(), final_core_result.scope(), "the scope round-trips");
  assert_true(core_result.cas() == final_core_result.cas(), "the CAS round-trips");
  assert_true(final_core_result.content() == f.json_content, "the content round-trips");
  assert_eq(core_result.key(), final_core_result.key(), "the key round-trips");
  assert_true(final_core_result.cas() == f.cas,
              "the CAS is the one the core result was built with");
  assert_eq(final_core_result.bucket(), f.bucket, "the bucket is the one it was built with");
  assert_eq(final_core_result.scope(), f.scope, "the scope is the one it was built with");
  assert_eq(
    final_core_result.collection(), f.collection, "the collection is the one it was built with");
  assert_eq(final_core_result.key(), f.key, "the key is the one it was built with");
  assert_true(final_core_result.content() == f.json_content,
              "the content is the one it was built with");
  assert_eq(final_core_result.links().staged_operation_id(),
            f.links.staged_operation_id(),
            "the staged operation id round-trips");
  assert_eq(final_core_result.links().staged_attempt_id(),
            f.links.staged_attempt_id(),
            "the staged attempt id round-trips");
  assert_eq(final_core_result.links().crc32_of_staging(),
            f.links.crc32_of_staging(),
            "the staging CRC round-trips");
  assert_eq(final_core_result.links().atr_collection_name(),
            f.links.atr_collection_name(),
            "the ATR collection round-trips");
  assert_eq(final_core_result.links().atr_scope_name(),
            f.links.atr_scope_name(),
            "the ATR scope round-trips");
  assert_eq(final_core_result.links().atr_bucket_name(),
            f.links.atr_bucket_name(),
            "the ATR bucket round-trips");
  assert_eq(
    final_core_result.links().is_deleted(), f.links.is_deleted(), "the deleted flag round-trips");
  assert_true(final_core_result.links().forward_compat() == f.links.forward_compat(),
              "the forward-compatibility block round-trips");
  assert_eq(final_core_result.links().atr_id(), f.links.atr_id(), "the ATR id round-trips");
  assert_eq(final_core_result.links().cas_pre_txn(),
            f.links.cas_pre_txn(),
            "the pre-transaction CAS round-trips");
  assert_eq(final_core_result.links().exptime_pre_txn(),
            f.links.exptime_pre_txn(),
            "the pre-transaction expiry round-trips");
  assert_eq(final_core_result.links().op(), f.links.op(), "the staged operation round-trips");
  assert_eq(final_core_result.links().revid_pre_txn(),
            f.links.revid_pre_txn(),
            "the pre-transaction revision round-trips");
  assert_true(final_core_result.links().staged_content_json() == f.links.staged_content_json(),
              "the staged content round-trips");
  assert_eq(final_core_result.links().staged_transaction_id(),
            f.links.staged_transaction_id(),
            "the staged transaction id round-trips");
  assert_eq(final_core_result.metadata()->cas(), f.metadata.cas(), "the metadata CAS round-trips");
  assert_eq(
    final_core_result.metadata()->crc32(), f.metadata.crc32(), "the metadata CRC round-trips");
  assert_eq(final_core_result.metadata()->exptime(),
            f.metadata.exptime(),
            "the metadata expiry round-trips");
  assert_eq(
    final_core_result.metadata()->revid(), f.metadata.revid(), "the metadata revision round-trips");
}

void
a_default_constructed_core_get_result_converts_to_the_public_one([[maybe_unused]] context& ctx)
{
  transaction_get_result core_result{};

  auto final_public_result = core_result.to_public_result();

  assert_true(final_public_result.id().empty(), "an unpopulated core result carries no key");
}

void
a_default_constructed_public_get_result_survives_a_round_trip([[maybe_unused]] context& ctx)
{
  const couchbase::transactions::transaction_get_result public_res;

  transaction_get_result core_res(public_res);
  auto final_public_res = core_res.to_public_result();

  assert_true(final_public_res.id().empty(), "an unpopulated public result carries no key");
}

// ${Mutation.CAS} is written by kvengine as 'macroToString(htonll(info.cas))', so the eight bytes
// inside the string are reversed relative to the CAS value, and they are reversed by the server
// rather than by this host. Recovering the value therefore needs an unconditional reversal, not a
// network-to-host conversion: the two are the same on a little-endian host and differ on a
// big-endian one, where a conversion would return the string's value unchanged.
//
// 0x000058a71dd25c15 reversed is 0x155cd21da7580000, or 1539336197457313792 nanoseconds, which the
// function reports as milliseconds.
void
parse_mutation_cas_decodes_the_kvengine_cas_macro([[maybe_unused]] context& ctx)
{
  assert_eq(parse_mutation_cas("0x000058a71dd25c15"),
            1539336197457U,
            "the macro's bytes are reversed and the result reported in milliseconds");
  assert_eq(parse_mutation_cas(""), 0U, "an absent macro decodes to zero rather than raising");
}

void
async_exp_delay_clamps_high_retry_exponents_without_overflow([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto timer = std::make_shared<asio::steady_timer>(io);
  async_exp_delay delay{ timer, one_ms, ten_ms, 100 };
  delay.retries = 54;

  const auto start = std::chrono::steady_clock::now();
  std::exception_ptr err;
  bool completed = false;
  delay([&](std::exception_ptr e) {
    err = std::move(e);
    completed = true;
  });

  const auto after = std::chrono::steady_clock::now();
  assert_true(timer->expiry() >= start + ten_ms,
              "clamped delay at exponent 54 reaches max_delay without wrapping negative");
  assert_true(timer->expiry() <= after + ten_ms, "clamped delay never exceeds max_delay");

  io.run();
  assert_true(completed, "the backoff callback fires");
  assert_true(err == nullptr, "the clamped backoff completes without error");
}

void
async_exp_delay_caps_wait_at_optional_deadline([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto timer = std::make_shared<asio::steady_timer>(io);
  async_exp_delay delay{ timer, one_ms, hundred_ms, 100 };
  delay.retries = 6;

  const auto start = std::chrono::steady_clock::now();
  const auto deadline = start + std::chrono::milliseconds{ 5 };
  bool completed = false;
  delay(
    [&](std::exception_ptr e) {
      assert_true(e == nullptr, "deadline-capped wait completes without error");
      completed = true;
    },
    deadline);

  assert_true(timer->expiry() <= deadline, "scheduled timer never extends past the deadline");
  io.run();
  assert_true(completed, "the deadline-capped callback fires");
}

void
async_run_on_value_constructed_transactions_executes_on_single_io_thread(
  [[maybe_unused]] context& ctx)
{
  asio::io_context io{ 1 };
  couchbase::core::cluster cluster{ io };
  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_lost_attempts(false);
  cfg.cleanup_config().cleanup_client_attempts(false);

  // Constructed by value (not owned by std::shared_ptr): weak_from_this().lock() must not throw
  // std::bad_weak_ptr, and the entire retry/rollback/commit loop must stay on io's thread.
  couchbase::core::transactions::transactions txns{ cluster, cfg };
  const auto io_thread = std::this_thread::get_id();
  int attempts{ 0 };
  bool probe_ran{ false };
  bool completed{ false };
  std::optional<transaction_exception> observed_err;
  std::optional<couchbase::transactions::transaction_result> observed_res;

  txns.run(
    [&](std::shared_ptr<async_attempt_context>) {
      assert_eq(std::this_thread::get_id(), io_thread, "async_logic runs on the io_context thread");
      if (++attempts == 1) {
        asio::post(io, [&probe_ran]() {
          probe_ran = true;
        });
        throw transaction_operation_failed(FAIL_TRANSIENT, "retry once").retry();
      }
    },
    [&](std::optional<transaction_exception> err,
        std::optional<couchbase::transactions::transaction_result> res) {
      assert_eq(std::this_thread::get_id(), io_thread, "completion callback runs on io_context");
      completed = true;
      observed_err = std::move(err);
      observed_res = std::move(res);
      io.stop();
    });

  io.run();
  txns.close();

  assert_true(completed, "async transaction completes");
  assert_eq(attempts, 2, "retryable error triggers a second attempt");
  assert_true(probe_ran, "work posted to single-threaded io_context runs between attempts");
  assert_false(observed_err.has_value(), "retried transaction succeeds without error");
  assert_true(observed_res.has_value(), "retried transaction produces a transaction_result");
}

void
async_run_keeps_shared_transactions_alive_until_completion([[maybe_unused]] context& ctx)
{
  asio::io_context io{ 1 };
  couchbase::core::cluster cluster{ io };
  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_lost_attempts(false);
  cfg.cleanup_config().cleanup_client_attempts(false);

  auto txns = std::make_shared<couchbase::core::transactions::transactions>(cluster, cfg);
  std::weak_ptr<couchbase::core::transactions::transactions> weak_txns = txns;
  bool completed{ false };
  int attempts{ 0 };

  txns->run(
    [&](std::shared_ptr<async_attempt_context>) {
      if (++attempts == 1) {
        throw transaction_operation_failed(FAIL_TRANSIENT, "retry after owner dropped").retry();
      }
    },
    [&](std::optional<transaction_exception> err,
        std::optional<couchbase::transactions::transaction_result> res) {
      completed = true;
      assert_false(err.has_value(), "transaction succeeds after caller releases shared_ptr");
      assert_true(res.has_value(), "transaction produces a result");
      io.stop();
    });

  // Drop the caller's reference while the async run is queued on io_context.
  txns.reset();
  assert_false(weak_txns.expired(), "in-flight async run holds ownership of transactions");

  io.run();
  assert_true(completed, "async transaction completes cleanly");
  assert_eq(attempts, 2, "both attempts execute before transactions is destroyed");
  assert_true(weak_txns.expired(), "transactions is released once async run completes");
}

void
guarded_hook_reports_throw_before_callback_and_rethrows_after_callback(
  [[maybe_unused]] context& ctx)
{
  // A hook throwing before invoking cb reports FAIL_OTHER once through cb.
  couchbase::core::transactions::error_func1 throwing_before =
    [](std::shared_ptr<couchbase::core::transactions::attempt_context>,
       couchbase::core::utils::movable_function<void(
         std::optional<couchbase::core::transactions::error_class>)>&&) {
      throw std::runtime_error("hook threw before callback");
    };
  int before_calls{ 0 };
  std::optional<couchbase::core::transactions::error_class> observed_ec;
  throwing_before(nullptr, [&](std::optional<couchbase::core::transactions::error_class> ec) {
    ++before_calls;
    observed_ec = ec;
  });
  assert_eq(before_calls, 1, "callback runs once when hook throws before invoking it");
  assert_true(observed_ec.has_value() && *observed_ec == couchbase::core::transactions::FAIL_OTHER,
              "throw before callback maps to FAIL_OTHER");

  // A hook whose continuation throws after cb has run rethrows without calling cb a second time.
  couchbase::core::transactions::error_func1 throwing_after =
    [](std::shared_ptr<couchbase::core::transactions::attempt_context>,
       couchbase::core::utils::movable_function<void(
         std::optional<couchbase::core::transactions::error_class>)>&& cb) {
      cb(std::nullopt);
      throw std::runtime_error("thrown after callback");
    };
  int after_calls{ 0 };
  bool rethrown{ false };
  try {
    throwing_after(nullptr, [&](std::optional<couchbase::core::transactions::error_class>) {
      ++after_calls;
    });
  } catch (const std::runtime_error&) {
    rethrown = true;
  }
  assert_true(rethrown, "exception after callback propagates unchanged");
  assert_eq(after_calls, 1, "callback is never invoked twice");

  // A hook invoking cb twice only delivers the first call.
  couchbase::core::transactions::error_func2 double_caller =
    [](std::shared_ptr<couchbase::core::transactions::attempt_context>,
       const std::string&,
       couchbase::core::utils::movable_function<void(
         std::optional<couchbase::core::transactions::error_class>)>&& cb) {
      cb(std::nullopt);
      cb(couchbase::core::transactions::FAIL_TRANSIENT);
    };
  int double_calls{ 0 };
  std::optional<couchbase::core::transactions::error_class> first_ec{
    couchbase::core::transactions::FAIL_OTHER
  };
  double_caller(nullptr, "doc", [&](std::optional<couchbase::core::transactions::error_class> ec) {
    ++double_calls;
    first_ec = ec;
  });
  assert_eq(double_calls, 1, "guarded_hook delivers callback at most once");
  assert_false(first_ec.has_value(), "first callback argument is preserved");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(exponential_backoff_with_a_timeout_gives_up_when_it_elapses), {}, timeout::slow },
      { CASE(exponential_backoff_with_a_timeout_bounds_the_retry_count), {}, timeout::slow },
      { CASE(exponential_backoff_with_a_timeout_never_retries_faster_than_the_schedule),
        {},
        timeout::slow },
      { CASE(exponential_backoff_with_a_timeout_always_calls_the_operation), {}, timeout::slow },
      { CASE(timed_exp_delay_fails_once_its_timeout_elapses), {}, timeout::slow },
      { CASE(timed_exp_delay_fails_once_its_retries_are_exhausted), {}, timeout::slow },
      { CASE(timed_exp_delay_waits_without_blocking_the_caller), {}, timeout::slow },
      { CASE(a_core_get_result_converts_to_the_public_one), {}, timeout::instant },
      { CASE(a_core_get_result_survives_a_round_trip_through_the_public_one),
        {},
        timeout::instant },
      { CASE(a_default_constructed_core_get_result_converts_to_the_public_one),
        {},
        timeout::instant },
      { CASE(a_default_constructed_public_get_result_survives_a_round_trip), {}, timeout::instant },
      { CASE(parse_mutation_cas_decodes_the_kvengine_cas_macro), {}, timeout::instant },
      { CASE(async_exp_delay_clamps_high_retry_exponents_without_overflow), {}, timeout::slow },
      { CASE(async_exp_delay_caps_wait_at_optional_deadline), {}, timeout::slow },
      { CASE(async_run_on_value_constructed_transactions_executes_on_single_io_thread),
        {},
        timeout::fast },
      { CASE(async_run_keeps_shared_transactions_alive_until_completion), {}, timeout::fast },
      { CASE(guarded_hook_reports_throw_before_callback_and_rethrows_after_callback),
        {},
        timeout::instant },
    },
  };
}

} // namespace couchbase::test
