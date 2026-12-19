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

// Transactional replica reads of a missing document. The fake server holds the active copy of every
// vbucket and answers not_found; the replica is on a node that refuses connections, so it never
// answers.

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "benchmark/fake_server.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/transactions.hxx>

#include <tao/json/value.hpp>

#include <chrono>
#include <memory>
#include <string>
#include <system_error>
#include <utility>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

using couchbase::transactions::transaction_get_multi_replicas_from_preferred_server_group_options;

// A read that waits for the replica takes this long.
constexpr auto read_timeout = 20s;

struct outcome {
  couchbase::error error{};
  std::error_code read_error{};
  bool exists{ true };
  std::chrono::steady_clock::duration elapsed{};
};

// Runs a transaction that reads a missing document from replicas and returns the read's result.
template<typename Read>
auto
run(Read&& read) -> outcome
{
  const bench::fake_server server{ bench::fake_server::nodes::with_unreachable_replica };
  couchbase::cluster_options options(server.username(), server.password());
  options.timeouts().key_value_timeout(read_timeout);
  // The specification requires a preferred server group for these reads. No node is in it, so every
  // copy is read.
  options.network().preferred_server_group("group_1");
  options.transactions().cleanup_config().cleanup_lost_attempts(false);
  auto [connect_err, cluster] =
    couchbase::cluster::connect(server.connection_string(), options).get();
  assert_success(connect_err, "connect to the fake server");

  const auto collection = cluster.bucket("default").default_collection();
  // Opens the bucket, so the timed read does not include it.
  auto [open_err, open_res] = collection.get("missing", {}).get();
  assert_true(open_err.ec() == couchbase::errc::key_value::document_not_found,
              "the bucket is open, not " + open_err.ec().message());

  outcome result{};
  auto [err, txn_result] = cluster.transactions()->run(
    [&](std::shared_ptr<couchbase::transactions::attempt_context> ctx) -> couchbase::error {
      const auto start = std::chrono::steady_clock::now();
      read(*ctx, collection, result);
      result.elapsed = std::chrono::steady_clock::now() - start;
      return {};
    },
    couchbase::transactions::transaction_options{}.timeout(3 * read_timeout));
  result.error = std::move(err);
  cluster.close().get();
  return result;
}

void
assert_completed_without_the_replica(const outcome& result, const std::string& what)
{
  assert_success(result.error, what + ": the transaction commits");
  assert_true(result.elapsed < read_timeout / 2, what + ": the read does not wait for the replica");
}

void
get_multi_reports_a_missing_document_without_the_replica([[maybe_unused]] context& ctx)
{
  const auto result = run([](auto& ctx, const auto& collection, outcome& out) {
    auto [err, docs] = ctx.get_multi_replicas_from_preferred_server_group(
      { { collection, "doc" } },
      transaction_get_multi_replicas_from_preferred_server_group_options{});
    out.read_error = err.ec();
    out.exists = docs && docs->exists(0);
  });
  assert_completed_without_the_replica(result, "get_multi");
  assert_success(result.read_error, "get_multi succeeds");
  assert_false(result.exists, "the document is absent");
}

void
get_replica_reports_a_missing_document_without_the_replica([[maybe_unused]] context& ctx)
{
  const auto result = run([](auto& ctx, const auto& collection, outcome& out) {
    auto [err, doc] = ctx.get_replica_from_preferred_server_group(collection, "doc");
    out.read_error = err.ec();
  });
  assert_completed_without_the_replica(result, "get_replica");
  assert_true(result.read_error == couchbase::errc::transaction_op::document_unretrievable,
              "the error is document_unretrievable, not " + result.read_error.message());
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(get_multi_reports_a_missing_document_without_the_replica), {}, timeout::slow },
      { CASE(get_replica_reports_a_missing_document_without_the_replica), {}, timeout::slow },
    },
  };
}

} // namespace couchbase::test
