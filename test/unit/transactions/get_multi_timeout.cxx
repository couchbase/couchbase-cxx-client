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

constexpr auto read_timeout = 300ms;
constexpr auto transaction_timeout = 2s;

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
  std::string reported{};
};

// Runs a transaction that calls get_multi with a document on the refusing node.
template<typename GetMulti>
auto
run(GetMulti&& get_multi) -> outcome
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
  auto [err, result] = cluster.transactions()->run(
    [&](std::shared_ptr<couchbase::transactions::attempt_context> ctx) -> couchbase::error {
      ++attempts;
      auto [get_err, docs] =
        get_multi(*ctx, collection, document_on_the_refusing_node(), missing_bucket);
      reported = get_err.message();
      return get_err;
    },
    couchbase::transactions::transaction_options{}.timeout(scaled_budget(transaction_timeout)));
  cluster.close().get();
  return { std::move(err), attempts, reported };
}

// The document that times out is fetched again until the transaction expires, so its round never
// ends.
void
a_permanent_failure_is_reported_while_another_document_times_out([[maybe_unused]] context& ctx)
{
  const auto result =
    run([](auto& ctx, const auto& collection, const auto& id, const auto& missing_bucket) {
      return ctx.get_multi({ { collection, id }, { missing_bucket, "any" } },
                           transaction_get_multi_options{}.mode(
                             transaction_get_multi_mode::prioritise_read_skew_detection));
    });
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
      { CASE(a_permanent_failure_is_reported_while_another_document_times_out), {}, timeout::slow },
    },
  };
}

} // namespace couchbase::test
