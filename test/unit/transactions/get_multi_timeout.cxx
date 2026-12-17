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

// A first fetch round in which no response arrives for a document. The fake server's cluster config
// maps every odd vbucket to a node that refuses connections, so a read of such a document waits for
// that node until it times out.

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "benchmark/fake_server.hxx"
#include "utils/topology_fixtures.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/transactions.hxx>

#include <tao/json/value.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <string>
#include <system_error>
#include <utility>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

using couchbase::transactions::transaction_get_multi_mode;
using couchbase::transactions::transaction_get_multi_options;
using couchbase::transactions::transaction_get_multi_replicas_from_preferred_server_group_mode;
using couchbase::transactions::transaction_get_multi_replicas_from_preferred_server_group_options;

constexpr auto read_timeout = 300ms;
constexpr auto transaction_timeout = 2s;

// The cases that use it last until the transaction expires, hence the limit.
auto
limited_transaction_timeout() -> std::chrono::milliseconds
{
  return std::min<std::chrono::milliseconds>(scaled_budget(transaction_timeout), 10s);
}

auto
document_on_the_refusing_node() -> std::string
{
  const ::test::utils::vbucket_map vbuckets(1024, { 0 });
  const auto config = ::test::utils::config_with_vbmap(vbuckets, 0, 1);
  for (std::size_t i = 0;; ++i) {
    auto key = "key-" + std::to_string(i);
    if (config.map_key(key, 0).first % 2 == 1) {
      return key;
    }
  }
}

struct outcome {
  couchbase::error error{};
  int attempts{ 0 };
  int reported_absent{ 0 };
  // By the first attempt.
  std::string reported{};
};

// Runs a transaction that calls get_multi with a document on the refusing node.
template<typename GetMulti>
auto
run(GetMulti&& get_multi, std::chrono::milliseconds expires_after = limited_transaction_timeout())
  -> outcome
{
  const bench::fake_server server{ bench::fake_server::nodes::with_refusing_node };
  couchbase::cluster_options options(server.username(), server.password());
  options.timeouts().key_value_timeout(read_timeout);
  // The missing bucket is then looked up on the working node first. Windows takes about two seconds
  // to report a refused connection, which is the whole transaction timeout.
  options.behavior().preserve_bootstrap_nodes_order(true);
  options.transactions().cleanup_config().cleanup_lost_attempts(false);
  auto [connect_err, cluster] =
    couchbase::cluster::connect(server.connection_string(), options).get();
  assert_success(connect_err, "connect to the fake server");

  const auto collection = cluster.bucket("default").default_collection();
  const auto missing_bucket = cluster.bucket("no-such-bucket").default_collection();
  std::string reported;
  std::atomic_int attempts{ 0 };
  std::atomic_int reported_absent{ 0 };
  auto [err, result] = cluster.transactions()->run(
    [&](std::shared_ptr<couchbase::transactions::attempt_context> ctx) -> couchbase::error {
      ++attempts;
      auto [get_err, docs] =
        get_multi(*ctx, collection, document_on_the_refusing_node(), missing_bucket);
      if (attempts == 1) {
        reported = get_err.message();
      }
      if (!get_err.ec() && docs && !docs->exists(0)) {
        ++reported_absent;
      }
      return get_err;
    },
    couchbase::transactions::transaction_options{}.timeout(expires_after));
  cluster.close().get();
  return { std::move(err), attempts, reported_absent, reported };
}

auto
read_active(transaction_get_multi_mode mode,
            std::chrono::milliseconds expires_after = limited_transaction_timeout()) -> outcome
{
  return run(
    [mode](auto& ctx, const auto& collection, const auto& id, const auto& /* missing_bucket */) {
      return ctx.get_multi({ { collection, id } }, transaction_get_multi_options{}.mode(mode));
    },
    expires_after);
}

auto
read_replicas(transaction_get_multi_replicas_from_preferred_server_group_mode mode) -> outcome
{
  return run(
    [mode](auto& ctx, const auto& collection, const auto& id, const auto& /* missing_bucket */) {
      return ctx.get_multi_replicas_from_preferred_server_group(
        { { collection, id } },
        transaction_get_multi_replicas_from_preferred_server_group_options{}.mode(mode));
    });
}

void
assert_transaction_retried(const outcome& result, const std::string& what)
{
  assert_true(result.error.ec() == couchbase::errc::transaction::expired,
              what + ": the transaction expires, not " + result.error.ec().message());
  assert_eq(result.reported_absent, 0, what + ": the document is not reported as absent");
  assert_true(result.attempts > 1, what + ": a timeout retries the transaction");
}

void
assert_fetch_retried(const outcome& result, const std::string& what)
{
  assert_true(result.error.ec() == couchbase::errc::transaction::expired,
              what + ": the transaction expires, not " + result.error.ec().message());
  assert_eq(result.reported_absent, 0, what + ": the document is not reported as absent");
  assert_eq(result.attempts, 1, what + ": a timeout retries the fetch");
}

void
a_first_round_timeout_retries_the_transaction([[maybe_unused]] context& ctx)
{
  assert_transaction_retried(read_active(transaction_get_multi_mode::prioritise_latency),
                             "prioritise_latency");
  assert_transaction_retried(read_active(transaction_get_multi_mode::disable_read_skew_detection),
                             "disable_read_skew_detection");
}

// The specification treats a timeout as transient in this mode.
void
a_first_round_timeout_retries_the_fetch_under_read_skew_priority([[maybe_unused]] context& ctx)
{
  assert_fetch_retried(read_active(transaction_get_multi_mode::prioritise_read_skew_detection),
                       "prioritise_read_skew_detection");
}

void
a_first_round_replica_timeout_retries_the_transaction([[maybe_unused]] context& ctx)
{
  using mode = transaction_get_multi_replicas_from_preferred_server_group_mode;
  const auto latency = read_replicas(mode::prioritise_latency);
  assert_transaction_retried(latency, "prioritise_latency");
  assert_true(latency.reported !=
                std::error_code{ couchbase::errc::key_value::document_irretrievable }.message(),
              "the error names the timeout, not document_irretrievable");
  assert_transaction_retried(read_replicas(mode::disable_read_skew_detection),
                             "disable_read_skew_detection");
}

void
a_first_round_replica_timeout_retries_the_fetch_under_read_skew_priority(
  [[maybe_unused]] context& ctx)
{
  using mode = transaction_get_multi_replicas_from_preferred_server_group_mode;
  assert_fetch_retried(read_replicas(mode::prioritise_read_skew_detection),
                       "prioritise_read_skew_detection");
}

void
a_timeout_after_the_transaction_expired_is_reported_as_expiry([[maybe_unused]] context& ctx)
{
  for (const auto mode : { transaction_get_multi_mode::prioritise_latency,
                           transaction_get_multi_mode::disable_read_skew_detection,
                           transaction_get_multi_mode::prioritise_read_skew_detection }) {
    const auto result = read_active(mode, read_timeout / 2);
    assert_true(result.error.ec() == couchbase::errc::transaction::expired,
                "the transaction expires, not " + result.error.ec().message());
    assert_eq(result.reported,
              std::string{ "transaction expired during get_multi" },
              "get_multi reports the expiry");
  }
}

// The document that times out is fetched again until the transaction expires, so its round never
// ends.
void
a_permanent_failure_is_reported_while_another_document_times_out([[maybe_unused]] context& ctx)
{
  const auto result = run(
    [](auto& ctx, const auto& collection, const auto& id, const auto& missing_bucket) {
      return ctx.get_multi({ { collection, id }, { missing_bucket, "any" } },
                           transaction_get_multi_options{}.mode(
                             transaction_get_multi_mode::prioritise_read_skew_detection));
    },
    scaled_budget(transaction_timeout));
  assert_true(result.error.ec() == couchbase::errc::transaction::failed,
              "the transaction fails, not " + result.error.ec().message());
  assert_eq(result.reported,
            std::error_code{ couchbase::errc::common::bucket_not_found }.message(),
            "the failure of the document is reported");
  assert_eq(result.attempts, 1, "a permanent failure is not retried");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_first_round_timeout_retries_the_transaction), {}, timeout::slow },
      { CASE(a_first_round_timeout_retries_the_fetch_under_read_skew_priority), {}, timeout::slow },
      { CASE(a_first_round_replica_timeout_retries_the_transaction), {}, timeout::slow },
      { CASE(a_first_round_replica_timeout_retries_the_fetch_under_read_skew_priority),
        {},
        timeout::slow },
      { CASE(a_timeout_after_the_transaction_expired_is_reported_as_expiry), {}, timeout::slow },
      { CASE(a_permanent_failure_is_reported_while_another_document_times_out), {}, timeout::slow },
    },
  };
}

} // namespace couchbase::test
