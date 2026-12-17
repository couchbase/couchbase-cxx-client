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

// How get_multi reports fetch failures while it resolves read skew. Each case stages documents by
// hand as if other transactions had written them, so a first round always finds skew to resolve.

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "utils/test_context.hxx"
#include "utils/test_data.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/mutate_in_specs.hxx>
#include <couchbase/transactions.hxx>

#include <tao/json/value.hpp>

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

using couchbase::transactions::transaction_get_multi_mode;
using couchbase::transactions::transaction_get_multi_options;
using couchbase::transactions::transaction_get_multi_spec;

auto
connect(const ::test::utils::test_context& env) -> couchbase::cluster
{
  auto options = env.build_options();
  options.transactions().cleanup_config().cleanup_lost_attempts(false);
  auto [err, cluster] = couchbase::cluster::connect(env.connection_string, options).get();
  assert_success(err, "connect to the cluster");
  return std::move(cluster);
}

// Stores a document that the transaction `txn_id` has staged a replacement for. Its ATR does not
// exist.
auto
staged_document(const couchbase::collection& collection, const std::string& txn_id) -> std::string
{
  auto id = ::test::utils::uniq_id("get_multi");
  // The first operation also opens the bucket.
  const auto upserted = collection
                          .upsert(id,
                                  tao::json::value{ { "version", 1 } },
                                  couchbase::upsert_options{}.timeout(scaled_budget(10s)))
                          .get();
  assert_success(upserted.first, "the document is stored");
  const tao::json::value metadata{
    { "id", { { "txn", txn_id }, { "atmpt", txn_id + "-attempt" }, { "op", txn_id + "-op" } } },
    { "atr",
      { { "id", "no-such-atr-" + txn_id },
        { "bkt", collection.bucket_name() },
        { "scp", "_default" },
        { "coll", "_default" } } },
    { "op", { { "type", "replace" }, { "stgd", { { "version", 2 } } }, { "crc32", "0x0" } } },
  };
  const auto staged = collection
                        .mutate_in(id,
                                   couchbase::mutate_in_specs{
                                     couchbase::mutate_in_specs::upsert("txn", metadata).xattr(),
                                   })
                        .get();
  assert_success(staged.first, "the transactional metadata is stored");
  return id;
}

// The read-skew resolution of the other documents must not delay or replace the failure.
void
check_permanent_failure(transaction_get_multi_mode mode, const std::string& mode_name)
{
  const auto env = ::test::utils::test_context::load_from_environment();
  auto cluster = connect(env);
  const auto collection = cluster.bucket(env.bucket).default_collection();
  const auto missing_bucket = cluster.bucket("no-such-bucket").default_collection();

  // Two other transactions make the snapshot too complex to resolve, so get_multi never completes
  // the resolution.
  const auto first = staged_document(collection, "t1");
  const auto second = staged_document(collection, "t2");

  const auto transaction_timeout = scaled_budget(10s);
  std::atomic_int attempts{ 0 };
  std::string reported;
  const auto started = std::chrono::steady_clock::now();
  auto [err, result] = cluster.transactions()->run(
    [&](std::shared_ptr<couchbase::transactions::attempt_context> ctx) -> couchbase::error {
      ++attempts;
      auto [get_err, docs] = ctx->get_multi({ transaction_get_multi_spec{ collection, first },
                                              transaction_get_multi_spec{ collection, second },
                                              transaction_get_multi_spec{ missing_bucket, "any" } },
                                            transaction_get_multi_options{}.mode(mode));
      reported = get_err.message();
      return get_err;
    },
    couchbase::transactions::transaction_options{}.timeout(transaction_timeout));
  const auto elapsed = std::chrono::steady_clock::now() - started;
  cluster.close().get();

  assert_true(err.ec() == couchbase::errc::transaction::failed,
              mode_name + ": the transaction fails, not " + err.ec().message());
  assert_eq(reported,
            std::error_code{ couchbase::errc::common::bucket_not_found }.message(),
            mode_name + ": the failure of the document is reported");
  assert_eq(attempts.load(), 1, mode_name + ": a permanent failure is not retried");
  assert_true(elapsed < transaction_timeout / 2,
              mode_name + ": the failure is not held back until the transaction expires");
}

void
a_permanent_fetch_failure_ends_get_multi_during_read_skew([[maybe_unused]] context& ctx)
{
  check_permanent_failure(transaction_get_multi_mode::prioritise_latency, "prioritise_latency");
  check_permanent_failure(transaction_get_multi_mode::prioritise_read_skew_detection,
                          "prioritise_read_skew_detection");
}

} // namespace

auto
tests() -> test_suite
{
  const std::vector<requirement_ptr> cluster{ needs::real_cluster() };
  return {
    suite_name,
    {
      { CASE(a_permanent_fetch_failure_ends_get_multi_during_read_skew),
        cluster,
        timeout::integration },
    },
  };
}

} // namespace couchbase::test
