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

#include "utils/integration_test_guard.hxx"
#include "utils/test_context.hxx"
#include "utils/test_data.hxx"

#include "core/tracing/constants.hxx"
#include "core/transactions/attempt_context_testing_hooks.hxx"
#include "core/transactions/cleanup_testing_hooks.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/mutate_in_specs.hxx>
#include <couchbase/tracing/request_tracer.hxx>
#include <couchbase/transactions.hxx>

#include <tao/json/value.hpp>

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

using couchbase::core::transactions::attempt_context;
using couchbase::core::transactions::attempt_context_testing_hooks;
using couchbase::core::transactions::cleanup_testing_hooks;
using couchbase::core::transactions::STAGE_GET_MULTI_INDIVIDUAL_DOCUMENT;
using couchbase::transactions::transaction_get_multi_mode;
using couchbase::transactions::transaction_get_multi_options;
using couchbase::transactions::transaction_get_multi_spec;

// The read-skew bound of prioritise_latency, the default mode.
constexpr auto latency_bound = 100ms;

class untagged_span : public couchbase::tracing::request_span
{
public:
  using couchbase::tracing::request_span::request_span;
  void add_tag(const std::string& /* name */, std::uint64_t /* value */) override
  {
  }
  void add_tag(const std::string& /* name */, const std::string& /* value */) override
  {
  }
  void end() override
  {
  }
};

// While stalling, holds the I/O thread between registering a request's deadline and sending the
// request, so the deadline passes before any response can arrive.
class stalling_tracer : public couchbase::tracing::request_tracer
{
public:
  void stall(bool enable)
  {
    stalling_ = enable;
  }

  [[nodiscard]] auto stalled() const -> bool
  {
    return stalled_;
  }

  auto start_span(std::string name, std::shared_ptr<couchbase::tracing::request_span> parent)
    -> std::shared_ptr<couchbase::tracing::request_span> override
  {
    if (stalling_ && name == couchbase::core::tracing::operation::step_dispatch) {
      stalled_ = true;
      std::this_thread::sleep_for(latency_bound + 50ms);
    }
    return std::make_shared<untagged_span>(std::move(name), std::move(parent));
  }

private:
  std::atomic_bool stalling_{ false };
  std::atomic_bool stalled_{ false };
};

auto
connect(const ::test::utils::test_context& env,
        const std::shared_ptr<attempt_context_testing_hooks>& hooks,
        const std::shared_ptr<couchbase::tracing::request_tracer>& tracer = nullptr)
  -> couchbase::cluster
{
  auto options = env.build_options();
  options.transactions().cleanup_config().cleanup_lost_attempts(false);
  options.transactions().test_factories(hooks, std::make_shared<cleanup_testing_hooks>());
  if (tracer) {
    options.tracing().tracer(tracer);
  }
  auto [err, cluster] = couchbase::cluster::connect(env.connection_string, options).get();
  assert_success(err, "connect to the cluster");
  ::test::utils::wait_for_bucket_kv_ready(cluster, env.bucket);
  return std::move(cluster);
}

// Stores a document that the transaction `txn_id` has staged a replacement for. Its ATR does not
// exist.
auto
staged_document(const couchbase::collection& collection, const std::string& txn_id) -> std::string
{
  auto id = ::test::utils::uniq_id("get_multi");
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
  auto cluster = connect(env, std::make_shared<attempt_context_testing_hooks>());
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

struct replica_round {
  couchbase::error error{};
  int attempts{ 0 };
  int fetches{ 0 };
  bool staged_exists{ false };
  bool plain_exists{ false };
};

// Reads a staged and a plain document from replicas. The staged document's ATR is missing, so
// get_multi fetches it again: before_refetch runs on the I/O thread before that second fetch, and
// after_refetch before any later one.
auto
read_replicas(
  const std::shared_ptr<couchbase::tracing::request_tracer>& tracer,
  couchbase::transactions::transaction_get_multi_replicas_from_preferred_server_group_mode mode,
  const std::function<void(const std::string& staged)>& before_refetch,
  const std::function<void()>& after_refetch) -> replica_round
{
  const auto env = ::test::utils::test_context::load_from_environment();
  std::atomic_int fetches{ 0 };
  std::string staged;
  auto hooks = std::make_shared<attempt_context_testing_hooks>();
  hooks->has_expired_client_side = [&](const std::shared_ptr<attempt_context>&,
                                       const std::string& stage,
                                       const std::optional<const std::string>& id) {
    if (stage == STAGE_GET_MULTI_INDIVIDUAL_DOCUMENT) {
      if (id == staged && ++fetches == 2) {
        before_refetch(staged);
      } else if (fetches >= 2) {
        after_refetch();
      }
    }
    return false;
  };
  auto cluster = connect(env, hooks, tracer);
  const auto collection = cluster.bucket(env.bucket).default_collection();
  staged = staged_document(collection, "t1");
  const auto plain = ::test::utils::uniq_id("get_multi");
  const auto upserted = collection.upsert(plain, tao::json::value{ { "version", 1 } }).get();
  assert_success(upserted.first, "the document is stored");

  replica_round round;
  auto [err, result] = cluster.transactions()->run(
    [&](std::shared_ptr<couchbase::transactions::attempt_context> ctx) -> couchbase::error {
      ++round.attempts;
      auto [get_err, docs] = ctx->get_multi_replicas_from_preferred_server_group(
        {
          { collection, staged },
          { collection, plain },
        },
        couchbase::transactions::
          transaction_get_multi_replicas_from_preferred_server_group_options{}
            .mode(mode));
      if (!get_err.ec() && docs) {
        round.staged_exists = docs->exists(0);
        round.plain_exists = docs->exists(1);
      }
      return get_err;
    },
    couchbase::transactions::transaction_options{}.timeout(scaled_budget(15s)));
  cluster.close().get();
  round.error = std::move(err);
  round.fetches = fetches;
  return round;
}

// A replica that has not received the staged metadata yet, or a round that reaches the bound early,
// leaves nothing to fetch again. The scenario is then repeated.
constexpr int max_rounds = 10;

// Regression: a replica read reports a timeout as document_irretrievable, which get_multi took for
// an absent document, replacing the one it had read in the first round.
void
a_document_whose_replica_refetch_times_out_is_not_reported_absent([[maybe_unused]] context& ctx)
{
  using mode =
    couchbase::transactions::transaction_get_multi_replicas_from_preferred_server_group_mode;
  bool refetched{ false };
  for (int i = 0; i < max_rounds && !refetched; ++i) {
    const auto tracer = std::make_shared<stalling_tracer>();
    const auto round = read_replicas(
      tracer,
      mode::prioritise_latency,
      [&](const std::string& /* staged */) {
        tracer->stall(true);
      },
      [&] {
        tracer->stall(false);
      });
    assert_success(round.error, "the transaction completes");
    assert_true(round.staged_exists && round.plain_exists,
                "an existing document is never reported as absent");
    refetched = tracer->stalled();
    if (refetched) {
      assert_true(round.attempts > 1, "a refetch that times out retries the transaction");
    }
  }
  if (!refetched && scaled_budget(1ms) > 1ms) {
    skip("this run is too slow to refetch within the read-skew bound");
  }
  assert_true(refetched, "a refetch is held past its deadline");
}

// Guards the other direction: no copy has the document, so the refetch reports it as absent.
void
a_document_removed_before_its_replica_refetch_is_reported_absent([[maybe_unused]] context& ctx)
{
  using mode =
    couchbase::transactions::transaction_get_multi_replicas_from_preferred_server_group_mode;
  // The hook holds the I/O thread of the cluster under test, so the removal needs its own.
  const auto env = ::test::utils::test_context::load_from_environment();
  auto other = connect(env, std::make_shared<attempt_context_testing_hooks>());
  const auto collection = other.bucket(env.bucket).default_collection();

  bool refetched{ false };
  for (int i = 0; i < max_rounds && !refetched; ++i) {
    bool removed_everywhere{ false };
    const auto round = read_replicas(
      nullptr,
      mode::prioritise_read_skew_detection,
      [&](const std::string& staged) {
        if (collection.remove(staged).get().first.ec()) {
          return;
        }
        const auto give_up = std::chrono::steady_clock::now() + scaled_budget(5s);
        while (!removed_everywhere && std::chrono::steady_clock::now() < give_up) {
          removed_everywhere = collection.get_any_replica(staged).get().first.ec() ==
                               couchbase::errc::key_value::document_irretrievable;
          if (!removed_everywhere) {
            std::this_thread::sleep_for(5ms);
          }
        }
      },
      [] {
      });
    assert_success(round.error, "the transaction completes");
    refetched = round.fetches >= 2;
    if (refetched) {
      assert_true(removed_everywhere, "no copy has the document when it is fetched again");
      assert_false(round.staged_exists, "a removed document is reported as absent");
      assert_true(round.plain_exists, "the other document is returned");
    }
  }
  other.close().get();
  assert_true(refetched, "the removed document is fetched again");
}
} // namespace

auto
tests() -> test_suite
{
  const std::vector<requirement_ptr> cluster{ needs::real_cluster() };
  const std::vector<requirement_ptr> replica_read{ needs::real_cluster(),
                                                   needs::bucket_capability("subdoc.ReplicaRead") };
  return {
    suite_name,
    {
      { CASE(a_permanent_fetch_failure_ends_get_multi_during_read_skew),
        cluster,
        timeout::integration },
      { CASE(a_document_whose_replica_refetch_times_out_is_not_reported_absent),
        replica_read,
        timeout::integration },
      { CASE(a_document_removed_before_its_replica_refetch_is_reported_absent),
        replica_read,
        timeout::integration },
    },
  };
}

} // namespace couchbase::test
