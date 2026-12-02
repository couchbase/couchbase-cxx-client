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

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "benchmark/fake_server.hxx"

#include "core/cluster.hxx"
#include "core/document_id.hxx"
#include "core/impl/observe_poll.hxx"
#include "core/impl/with_legacy_durability.hxx"
#include "core/io/mcbp_command.hxx"
#include "core/io/mcbp_context.hxx"
#include "core/operations.hxx"
#include "core/origin.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/durability_level.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/mutation_token.hxx>
#include <couchbase/persist_to.hxx>
#include <couchbase/replicate_to.hxx>

#include <asio/io_context.hpp>
#include <tao/json.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <thread>
#include <utility>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

// A core cluster open against an address with no listener, so the bucket never bootstraps: a
// mutation ends at its timeout, and an observe poll at its deadline.
class unreachable_core
{
public:
  explicit unreachable_core(const std::string& connection_string)
  {
    thread_ = std::thread([this]() {
      io_.run();
    });
    couchbase::core::cluster_credentials credentials;
    credentials.username = "Administrator";
    credentials.password = "password";
    core_.open(
      couchbase::core::origin{ credentials,
                               couchbase::core::utils::parse_connection_string(connection_string) },
      [](std::error_code) {
      });
  }

  unreachable_core(const unreachable_core&) = delete;
  unreachable_core(unreachable_core&&) = delete;
  auto operator=(const unreachable_core&) -> unreachable_core& = delete;
  auto operator=(unreachable_core&&) -> unreachable_core& = delete;

  ~unreachable_core()
  {
    std::promise<void> stopped;
    core_.close([&stopped]() {
      stopped.set_value();
    });
    stopped.get_future().get();
    io_.stop();
    thread_.join();
  }

  [[nodiscard]] auto core() const -> const couchbase::core::cluster&
  {
    return core_;
  }

private:
  asio::io_context io_{};
  couchbase::core::cluster core_{ io_ };
  std::thread thread_{};
};

struct outcome {
  std::error_code ec{};
  std::chrono::steady_clock::duration elapsed{};
};

// Polls until `deadline_after` from now, measuring elapsed time from the same instant.
auto
start_poll(const couchbase::core::cluster& core, std::chrono::milliseconds deadline_after)
  -> std::future<outcome>
{
  auto done = std::make_shared<std::promise<outcome>>();
  auto future = done->get_future();
  const auto started = std::chrono::steady_clock::now();
  const auto deadline = started + deadline_after;
  couchbase::core::impl::initiate_observe_poll(
    core,
    couchbase::core::document_id{ "default", "_default", "_default", "key" },
    couchbase::mutation_token{ 1, 1, 0, "default" },
    deadline,
    couchbase::persist_to::active,
    couchbase::replicate_to::one,
    [done, started](std::error_code ec) {
      done->set_value({ ec, std::chrono::steady_clock::now() - started });
    });
  return future;
}

// The path every public mutation with durability(persist_to, replicate_to) takes.
auto
start_legacy_upsert(const couchbase::core::cluster& core,
                    std::optional<std::chrono::milliseconds> timeout) -> std::future<outcome>
{
  auto done = std::make_shared<std::promise<outcome>>();
  auto future = done->get_future();
  couchbase::core::operations::upsert_request request{};
  request.id = couchbase::core::document_id{ "default", "_default", "_default", "key" };
  request.timeout = timeout;
  const auto started = std::chrono::steady_clock::now();
  couchbase::core::impl::execute_with_legacy_durability(
    core,
    std::move(request),
    couchbase::persist_to::active,
    couchbase::replicate_to::none,
    [done, started](couchbase::core::operations::upsert_response&& response) {
      done->set_value({ response.ctx.ec(), std::chrono::steady_clock::now() - started });
    });
  return future;
}

// A mutation with a durability level, which the server bounds and no poll follows.
auto
start_durable_upsert(const couchbase::core::cluster& core,
                     couchbase::durability_level level,
                     std::optional<std::chrono::milliseconds> timeout) -> std::future<outcome>
{
  auto done = std::make_shared<std::promise<outcome>>();
  auto future = done->get_future();
  couchbase::core::operations::upsert_request request{};
  request.id = couchbase::core::document_id{ "default", "_default", "_default", "key" };
  request.durability_level = level;
  request.timeout = timeout;
  const auto started = std::chrono::steady_clock::now();
  core.execute(std::move(request),
               [done, started](couchbase::core::operations::upsert_response&& response) {
                 done->set_value({ response.ctx.ec(), std::chrono::steady_clock::now() - started });
               });
  return future;
}

// The durability frame timeout one dispatch carries, read from the wire.
auto
durability_frame_timeout(std::chrono::milliseconds timeout) -> std::uint16_t
{
  couchbase::core::operations::upsert_request request{};
  request.id = couchbase::core::document_id{ "default", "_default", "_default", "key" };
  request.durability_level = couchbase::durability_level::majority;
  auto [ec, wire] =
    couchbase::core::operations::encode_for_dispatch(request, { std::nullopt, 0 }, timeout);
  assert_success(ec, "the dispatch encodes");
  // The header, then the durability frame: its id and size, the level, the timeout in network
  // order.
  constexpr std::size_t frame_timeout_offset{ 24 + 2 };
  assert_eq(std::to_integer<std::size_t>(wire.at(2)),
            std::size_t{ 4 },
            "one durability frame with a timeout");
  return static_cast<std::uint16_t>(
    (std::to_integer<unsigned>(wire.at(frame_timeout_offset)) << 8U) |
    std::to_integer<unsigned>(wire.at(frame_timeout_offset + 1)));
}

// The operation must end within three seconds after the budget, scaled, measured from issuance.
// Unscaled, that fails a 1s budget that ends at the fixed five-second poll deadline instead.
auto
assert_ends_after(std::future<outcome>& future,
                  std::chrono::milliseconds budget,
                  const std::string& what) -> outcome
{
  const auto limit = scaled_budget(budget + 3s);
  assert_true(future.wait_for(limit) == std::future_status::ready, what + " ends");
  auto result = future.get();
  const auto ended_at =
    ", ended at " +
    std::to_string(std::chrono::duration_cast<std::chrono::milliseconds>(result.elapsed).count()) +
    "ms with " + result.ec.message();
  assert_true(result.elapsed >= budget, what + " does not end before its budget" + ended_at);
  assert_true(result.elapsed < limit, what + " ends within three seconds of its budget" + ended_at);
  return result;
}

void
assert_code(const outcome& result, std::error_code expected, const std::string& what)
{
  assert_true(result.ec == expected,
              what + " is " + expected.message() + ", not " + result.ec.message());
}

// Regression: the poll ended at a fixed five seconds instead of its deadline.
void
the_poll_ends_at_its_deadline([[maybe_unused]] context& ctx)
{
  const unreachable_core cluster{ "couchbase://127.0.0.1:1" };
  auto poll = start_poll(cluster.core(), 1s);
  assert_code(assert_ends_after(poll, 1s, "a poll with a 1s deadline"),
              couchbase::errc::common::ambiguous_timeout,
              "a poll with a 1s deadline");
}

// Regression: the poll failed at five seconds although its deadline was later.
void
the_poll_outlives_five_seconds_when_its_deadline_is_later([[maybe_unused]] context& ctx)
{
  const unreachable_core cluster{ "couchbase://127.0.0.1:1" };
  auto poll = start_poll(cluster.core(), 7s);
  assert_true(poll.wait_for(6s) == std::future_status::timeout,
              "a poll with a 7s deadline is still running at 6s");
  assert_code(assert_ends_after(poll, 7s, "a poll with a 7s deadline"),
              couchbase::errc::common::ambiguous_timeout,
              "a poll with a 7s deadline");
}

// Guards a mutation that spent the whole budget: the poll ends without a round of its own.
void
a_passed_deadline_ends_the_poll_at_once([[maybe_unused]] context& ctx)
{
  const unreachable_core cluster{ "couchbase://127.0.0.1:1" };
  auto poll = start_poll(cluster.core(), -1s);
  assert_true(poll.wait_for(scaled_budget(1s)) == std::future_status::ready,
              "a poll past its deadline ends within 1s");
  assert_code(poll.get(), couchbase::errc::common::ambiguous_timeout, "a poll past its deadline");
}

// Regression: the mutation got key_value_timeout and the poll a fixed five seconds;
// key_value_durable_timeout was not read. 60s, five seconds and the 2.5s default all fall outside
// the window of a 6s key_value_durable_timeout.
void
a_legacy_mutation_without_a_timeout_ends_at_key_value_durable_timeout([[maybe_unused]] context& ctx)
{
  const unreachable_core cluster{
    "couchbase://127.0.0.1:1?key_value_timeout=60s&key_value_durable_timeout=6s"
  };
  auto upsert = start_legacy_upsert(cluster.core(), std::nullopt);
  assert_code(assert_ends_after(upsert, 6s, "a legacy-durability upsert without a timeout"),
              couchbase::errc::common::unambiguous_timeout,
              "a legacy-durability upsert without a timeout");
}

// Guards the precedence: the operation timeout wins over key_value_durable_timeout.
void
a_legacy_mutation_with_a_timeout_ends_at_that_timeout([[maybe_unused]] context& ctx)
{
  const unreachable_core cluster{ "couchbase://127.0.0.1:1?key_value_durable_timeout=60s" };
  auto upsert = start_legacy_upsert(cluster.core(), 1s);
  assert_code(assert_ends_after(upsert, 1s, "a legacy-durability upsert with a 1s timeout"),
              couchbase::errc::common::unambiguous_timeout,
              "a legacy-durability upsert with a 1s timeout");
}

// The fake server stores the mutation and answers observe_seqno with unknown_command, so the poll
// never sees it persisted and runs until its deadline.
auto
connect(const bench::fake_server& server, std::chrono::milliseconds key_value_durable_timeout)
  -> couchbase::cluster
{
  couchbase::cluster_options options(server.username(), server.password());
  options.timeouts().key_value_durable_timeout(key_value_durable_timeout);
  auto [err, cluster] = couchbase::cluster::connect(server.connection_string(), options).get();
  assert_success(err, "connect to the fake server");
  // The bucket session opens on the first operation, which would otherwise spend the timed
  // operation's budget.
  auto [warm_err, ignored] = cluster.bucket("default")
                               .default_collection()
                               .upsert("warm",
                                       tao::json::value{ { "a", 1 } },
                                       couchbase::upsert_options{}.timeout(scaled_budget(10s)))
                               .get();
  assert_success(warm_err, "open the bucket session");
  return std::move(cluster);
}

auto
timed_upsert(couchbase::collection& collection, const couchbase::upsert_options& options)
  -> std::future<outcome>
{
  return std::async(std::launch::async, [&collection, options]() {
    const auto started = std::chrono::steady_clock::now();
    auto [err, ignored] = collection.upsert("key", tao::json::value{ { "a", 1 } }, options).get();
    return outcome{ err.ec(), std::chrono::steady_clock::now() - started };
  });
}

// Regression: a public upsert with persist_to and no timeout ended at five seconds whatever
// key_value_durable_timeout said. Five seconds and the 2.5s key_value_timeout default both fall
// outside the window of a 6s key_value_durable_timeout.
void
a_public_upsert_without_a_timeout_ends_at_key_value_durable_timeout([[maybe_unused]] context& ctx)
{
  const bench::fake_server server;
  auto cluster = connect(server, 6s);
  auto collection = cluster.bucket("default").default_collection();
  auto upsert = timed_upsert(collection,
                             couchbase::upsert_options{}.durability(couchbase::persist_to::active,
                                                                    couchbase::replicate_to::none));
  assert_code(assert_ends_after(upsert, 6s, "a public upsert without a timeout"),
              couchbase::errc::common::ambiguous_timeout,
              "a public upsert without a timeout");
  cluster.close().get();
}

// Regression: a public upsert with persist_to and timeout(7s) ended at five seconds. The longer
// key_value_durable_timeout shows the operation timeout takes precedence.
void
a_public_upsert_outlives_five_seconds_when_its_timeout_is_longer([[maybe_unused]] context& ctx)
{
  const bench::fake_server server;
  auto cluster = connect(server, 60s);
  auto collection = cluster.bucket("default").default_collection();
  auto upsert =
    timed_upsert(collection,
                 couchbase::upsert_options{}
                   .durability(couchbase::persist_to::active, couchbase::replicate_to::none)
                   .timeout(7s));
  assert_true(upsert.wait_for(6s) == std::future_status::timeout,
              "a public upsert with a 7s timeout is still running at 6s");
  assert_code(assert_ends_after(upsert, 7s, "a public upsert with a 7s timeout"),
              couchbase::errc::common::ambiguous_timeout,
              "a public upsert with a 7s timeout");
  cluster.close().get();
}
// Regression: a durable mutation without a timeout got key_value_timeout instead. Both 60s and the
// 2.5s default fall outside the window of a 6s key_value_durable_timeout.
void
a_durable_mutation_without_a_timeout_ends_at_key_value_durable_timeout(
  [[maybe_unused]] context& ctx)
{
  const unreachable_core cluster{
    "couchbase://127.0.0.1:1?key_value_timeout=60s&key_value_durable_timeout=6s"
  };
  auto upsert =
    start_durable_upsert(cluster.core(), couchbase::durability_level::majority, std::nullopt);
  assert_code(assert_ends_after(upsert, 6s, "a durable upsert without a timeout"),
              couchbase::errc::common::unambiguous_timeout,
              "a durable upsert without a timeout");
}

// Guards the precedence: the operation timeout wins over key_value_durable_timeout.
void
a_durable_mutation_with_a_timeout_ends_at_that_timeout([[maybe_unused]] context& ctx)
{
  const unreachable_core cluster{ "couchbase://127.0.0.1:1?key_value_durable_timeout=60s" };
  auto upsert = start_durable_upsert(cluster.core(), couchbase::durability_level::majority, 2s);
  assert_code(assert_ends_after(upsert, 2s, "a durable upsert with a 2s timeout"),
              couchbase::errc::common::unambiguous_timeout,
              "a durable upsert with a 2s timeout");
}

// Guards the floor, which applies to key_value_durable_timeout as to an operation timeout.
void
a_durable_timeout_below_the_floor_is_raised_to_it([[maybe_unused]] context& ctx)
{
  const unreachable_core cluster{
    "couchbase://127.0.0.1:1?key_value_timeout=60s&key_value_durable_timeout=500ms"
  };
  auto upsert =
    start_durable_upsert(cluster.core(), couchbase::durability_level::majority, std::nullopt);
  assert_code(assert_ends_after(upsert, 1500ms, "a durable upsert with a 500ms durable timeout"),
              couchbase::errc::common::unambiguous_timeout,
              "a durable upsert with a 500ms durable timeout");
}

// Guards the other mutations: one without durability keeps key_value_timeout.
void
a_mutation_without_durability_ends_at_key_value_timeout([[maybe_unused]] context& ctx)
{
  const unreachable_core cluster{
    "couchbase://127.0.0.1:1?key_value_timeout=2s&key_value_durable_timeout=60s"
  };
  auto upsert =
    start_durable_upsert(cluster.core(), couchbase::durability_level::none, std::nullopt);
  assert_code(assert_ends_after(upsert, 2s, "an upsert without durability or a timeout"),
              couchbase::errc::common::unambiguous_timeout,
              "an upsert without durability or a timeout");
}

// Regression: a timeout past 72.8s overflowed the 16-bit frame. key_value_durable_timeout now
// reaches such values. 0xffff is reserved, so the frame saturates at 0xfffe.
void
the_durability_frame_saturates_a_long_timeout([[maybe_unused]] context& ctx)
{
  assert_eq(durability_frame_timeout(10s), std::uint16_t{ 9'000 }, "the frame carries 90% of 10s");
  assert_eq(durability_frame_timeout(72'816ms), std::uint16_t{ 65'534 }, "90% of 72816ms fits");
  assert_eq(durability_frame_timeout(72'817ms),
            std::uint16_t{ 65'534 },
            "90% of 72817ms truncates to 0xffff");
  assert_eq(durability_frame_timeout(100s), std::uint16_t{ 65'534 }, "the frame saturates at 100s");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(the_poll_ends_at_its_deadline), {}, timeout::slow },
      { CASE(the_poll_outlives_five_seconds_when_its_deadline_is_later), {}, timeout::slow },
      { CASE(a_passed_deadline_ends_the_poll_at_once), {}, timeout::slow },
      { CASE(a_legacy_mutation_without_a_timeout_ends_at_key_value_durable_timeout),
        {},
        timeout::slow },
      { CASE(a_legacy_mutation_with_a_timeout_ends_at_that_timeout), {}, timeout::slow },
      { CASE(a_public_upsert_without_a_timeout_ends_at_key_value_durable_timeout),
        {},
        timeout::slow },
      { CASE(a_public_upsert_outlives_five_seconds_when_its_timeout_is_longer), {}, timeout::slow },
      { CASE(a_durable_mutation_without_a_timeout_ends_at_key_value_durable_timeout),
        {},
        timeout::slow },
      { CASE(a_durable_mutation_with_a_timeout_ends_at_that_timeout), {}, timeout::slow },
      { CASE(a_durable_timeout_below_the_floor_is_raised_to_it), {}, timeout::slow },
      { CASE(a_mutation_without_durability_ends_at_key_value_timeout), {}, timeout::slow },
      { CASE(the_durability_frame_saturates_a_long_timeout) },
    },
  };
}

} // namespace couchbase::test
