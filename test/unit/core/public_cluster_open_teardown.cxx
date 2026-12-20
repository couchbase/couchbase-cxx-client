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

#include <couchbase/cluster.hxx>
#include <couchbase/cluster_options.hxx>
#include <couchbase/collection.hxx>
#include <couchbase/get_result.hxx>
#include <couchbase/node_id.hxx>
#include <couchbase/transactions/transaction_keyspace.hxx>

#include <chrono>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace couchbase
{
auto
cluster_impl_use_count(const couchbase::cluster& cluster) -> long;

void
open_cluster_direct(std::string connection_string,
                    const cluster_options& options,
                    cluster_connect_handler&& handler);
} // namespace couchbase

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

struct open_outcome {
  couchbase::error err{};
  couchbase::cluster cluster{};
  long use_count{ -1 };
};

auto
make_options(const bench::fake_server& server,
             std::optional<std::string> metadata_bucket = std::nullopt)
  -> couchbase::cluster_options
{
  couchbase::cluster_options options{ server.username(), server.password() };
  options.timeouts().bootstrap_timeout(scaled_budget(5s));
  options.timeouts().connect_timeout(scaled_budget(5s));
  // Disable background cleanup workers. fake_server serves KV only and has no management HTTP
  // endpoint.
  options.transactions().cleanup_config().cleanup_lost_attempts(false);
  options.transactions().cleanup_config().cleanup_client_attempts(false);
  if (metadata_bucket.has_value()) {
    options.transactions().metadata_collection(
      couchbase::transactions::transaction_keyspace{ std::move(metadata_bucket.value()) });
  }
  return options;
}

// Regression for CXXCBC-1243. Neither lambda in cluster_impl::open() may retain a strong reference
// when the handle reaches the completion handler.
void
verify_open_transfers_sole_ownership_and_tears_down_cleanly(
  std::optional<std::string> metadata_bucket)
{
  bench::fake_server server{};
  const auto options = make_options(server, std::move(metadata_bucket));

  auto barrier = std::make_shared<std::promise<open_outcome>>();
  auto future = barrier->get_future();

  couchbase::open_cluster_direct(
    server.connection_string(), options, [barrier](couchbase::error err, couchbase::cluster c) {
      const long count = err ? -1L : couchbase::cluster_impl_use_count(c);
      barrier->set_value(open_outcome{ std::move(err), std::move(c), count });
    });

  assert_eq(future.wait_for(scaled_budget(5s)),
            std::future_status::ready,
            "cluster_impl::open() completes within budget");

  std::future<std::pair<couchbase::error, couchbase::get_result>> pending_get;
  {
    auto outcome = future.get();
    assert_success(outcome.err, "cluster connects to local fake server");
    assert_eq(outcome.use_count,
              1L,
              "cluster_impl::open() retains zero strong references on the I/O thread at handoff");

    pending_get = outcome.cluster.bucket("nonexistent_bucket").default_collection().get("k");
  }

  assert_eq(pending_get.wait_for(scaled_budget(5s)),
            std::future_status::ready,
            "in-flight get completes promptly when cluster is destroyed immediately after open");
  const auto get_err = pending_get.get().first;
  assert_true(static_cast<bool>(get_err), "in-flight get fails when cluster tears down");
}

void
open_hands_sole_ownership_to_caller_with_default_transactions_config([[maybe_unused]] context& ctx)
{
  verify_open_transfers_sole_ownership_and_tears_down_cleanly(std::nullopt);
}

void
open_hands_sole_ownership_to_caller_with_custom_metadata_collection([[maybe_unused]] context& ctx)
{
  verify_open_transfers_sole_ownership_and_tears_down_cleanly(std::string{ "default" });
}

void
connect_with_missing_metadata_collection_succeeds_and_tears_down_cleanly(
  [[maybe_unused]] context& ctx)
{
  bench::fake_server server{};
  auto options = make_options(server, std::string{ "nonexistent_bucket" });
  options.timeouts().bootstrap_timeout(scaled_budget(1s));
  options.transactions().cleanup_config().cleanup_lost_attempts(true);

  auto connect_future = couchbase::cluster::connect(server.connection_string(), options);
  assert_eq(connect_future.wait_for(scaled_budget(5s)),
            std::future_status::ready,
            "cluster::connect() succeeds without opening the global metadata bucket");
  auto [err, cluster] = connect_future.get();
  assert_success(err, "missing global metadata bucket does not fail cluster::connect()");

  auto close_future = cluster.close();
  // Unscaled bound well below the 3 s backoff regression even when CB_TEST_TIMEOUT_MULTIPLIER > 1.
  assert_eq(close_future.wait_for(800ms),
            std::future_status::ready,
            "cluster::close() tears down lost-attempt cleanup promptly on a missing bucket");
}

void
connect_failure_tears_down_without_deadlock([[maybe_unused]] context& ctx)
{
  bench::fake_server server{};
  couchbase::cluster_options options{ server.username(), "wrong-password" };
  options.timeouts().bootstrap_timeout(scaled_budget(1s));
  options.timeouts().connect_timeout(scaled_budget(1s));

  auto connect_future = couchbase::cluster::connect(server.connection_string(), options);
  assert_eq(connect_future.wait_for(scaled_budget(5s)),
            std::future_status::ready,
            "cluster::connect() fails cleanly on authentication error");
  const auto err = connect_future.get().first;
  assert_true(static_cast<bool>(err), "wrong credentials report a connect error");
}

void
connect_and_immediate_destroy_completes_in_flight_operations([[maybe_unused]] context& ctx)
{
  bench::fake_server server{};

  for (const auto& metadata_bucket :
       { std::optional<std::string>{}, std::optional<std::string>{ "default" } }) {
    const auto options = make_options(server, metadata_bucket);
    for (int i = 0; i < 5; ++i) {
      std::future<std::pair<couchbase::error, std::vector<couchbase::node_id>>> pending_node_ids;
      {
        auto connect_future = couchbase::cluster::connect(server.connection_string(), options);
        assert_eq(connect_future.wait_for(scaled_budget(5s)),
                  std::future_status::ready,
                  "cluster::connect() completes within budget");
        auto [err, cluster] = connect_future.get();
        assert_success(err, "cluster::connect() succeeds against fake server");
        pending_node_ids = cluster.bucket("nonexistent_bucket").default_collection().node_ids();
      }
      assert_eq(pending_node_ids.wait_for(scaled_budget(5s)),
                std::future_status::ready,
                "in-flight node_ids completes after immediate cluster destruction");
      const auto op_err = pending_node_ids.get().first;
      assert_true(static_cast<bool>(op_err), "in-flight node_ids fails when cluster tears down");
    }
  }
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(open_hands_sole_ownership_to_caller_with_default_transactions_config),
        {},
        timeout::network },
      { CASE(open_hands_sole_ownership_to_caller_with_custom_metadata_collection),
        {},
        timeout::network },
      { CASE(connect_with_missing_metadata_collection_succeeds_and_tears_down_cleanly),
        {},
        timeout::network },
      { CASE(connect_failure_tears_down_without_deadlock), {}, timeout::network },
      { CASE(connect_and_immediate_destroy_completes_in_flight_operations), {}, timeout::network },
    },
  };
}

} // namespace couchbase::test
