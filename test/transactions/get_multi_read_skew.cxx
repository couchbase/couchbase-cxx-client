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

// Regression coverage for get_multi read-skew resolution bounds, slot invalidation on reset and
// victim retry, client-side transaction expiry ordering, and refetches for a missing ATR entry.

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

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
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <thread>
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

// The read-skew bound of prioritise_latency, the default mode.
constexpr auto latency_bound = 100ms;

class notifying_span : public couchbase::tracing::request_span
{
public:
  notifying_span(std::string name,
                 std::shared_ptr<couchbase::tracing::request_span> parent,
                 std::function<void()> on_end)
    : request_span(std::move(name), std::move(parent))
    , on_end_{ std::move(on_end) }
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
    if (on_end_) {
      on_end_();
    }
  }

private:
  std::function<void()> on_end_;
};

// Holds the I/O thread when the given request is answered, counted from arm(). The response has
// been received by then, so the request succeeds, but get_multi sees it only after the read-skew
// bound.
class late_completion_tracer : public couchbase::tracing::request_tracer
{
public:
  void arm(int request)
  {
    remaining_ = request;
  }

  [[nodiscard]] auto fired() const -> bool
  {
    return fired_;
  }

  auto start_span(std::string name, std::shared_ptr<couchbase::tracing::request_span> parent)
    -> std::shared_ptr<couchbase::tracing::request_span> override
  {
    std::function<void()> on_end{};
    if (name == couchbase::core::tracing::operation::step_dispatch) {
      on_end = [this] {
        if (--remaining_ == 0) {
          fired_ = true;
          std::this_thread::sleep_for(latency_bound + 50ms);
        }
      };
    }
    return std::make_shared<notifying_span>(std::move(name), std::move(parent), std::move(on_end));
  }

private:
  std::atomic_int remaining_{ 0 };
  std::atomic_bool fired_{ false };
};

// Stores a plain non-transactional document.
auto
plain_document(const couchbase::collection& collection) -> std::string
{
  auto id = ::test::utils::uniq_id("get_multi");
  const auto upserted = collection
                          .upsert(id,
                                  tao::json::value{ { "version", 1 } },
                                  couchbase::upsert_options{}.timeout(scaled_budget(10s)))
                          .get();
  assert_success(upserted.first, "the plain document is stored");
  return id;
}

auto
staged_metadata(const couchbase::collection& collection,
                const std::string& txn_id,
                const std::string& atr_id) -> tao::json::value
{
  return {
    { "id", { { "txn", txn_id }, { "atmpt", txn_id + "-attempt" }, { "op", txn_id + "-op" } } },
    { "atr",
      { { "id", atr_id },
        { "bkt", collection.bucket_name() },
        { "scp", "_default" },
        { "coll", "_default" } } },
    { "op", { { "type", "replace" }, { "stgd", { { "version", 2 } } }, { "crc32", "0x0" } } },
  };
}

// Stores a document that the transaction `txn_id` has staged a replacement for.
auto
staged_document(const couchbase::collection& collection,
                const std::string& txn_id,
                std::string atr_id = {}) -> std::string
{
  auto id = plain_document(collection);
  if (atr_id.empty()) {
    atr_id = "no-such-atr-" + txn_id;
  }
  const auto staged =
    collection
      .mutate_in(
        id,
        couchbase::mutate_in_specs{
          couchbase::mutate_in_specs::upsert("txn", staged_metadata(collection, txn_id, atr_id))
            .xattr(),
        })
      .get();
  assert_success(staged.first, "the transactional metadata is stored");
  return id;
}

// Stores an ATR document with a COMMITTED attempt entry recording `victim_id` in `rep`.
auto
committed_atr(const couchbase::collection& collection,
              const std::string& txn_id,
              const std::string& victim_id) -> std::string
{
  auto atr_id = ::test::utils::uniq_id("get_multi_atr");
  const auto upserted = collection
                          .upsert(atr_id,
                                  tao::json::empty_object,
                                  couchbase::upsert_options{}.timeout(scaled_budget(10s)))
                          .get();
  assert_success(upserted.first, "the ATR document is stored");
  const tao::json::value entry{
    { "st", "COMMITTED" },
    { "rep",
      tao::json::value::array({ {
        { "bkt", collection.bucket_name() },
        { "scp", "_default" },
        { "col", "_default" },
        { "id", victim_id },
      } }) },
  };
  const auto staged =
    collection
      .mutate_in(atr_id,
                 couchbase::mutate_in_specs{
                   couchbase::mutate_in_specs::upsert("attempts." + txn_id + "-attempt", entry)
                     .xattr()
                     .create_path(),
                 })
      .get();
  assert_success(staged.first, "the COMMITTED ATR entry is stored");
  return atr_id;
}

struct outcome {
  couchbase::error error{};
  int attempts{ 0 };
  int snapshots{ 0 };
};

auto
read_documents_of_two_transactions(transaction_get_multi_mode mode,
                                   const std::shared_ptr<late_completion_tracer>& tracer = nullptr,
                                   int late_request = 0) -> outcome
{
  const auto env = ::test::utils::test_context::load_from_environment();
  auto options = env.build_options();
  options.transactions().cleanup_config().cleanup_lost_attempts(false);
  if (tracer) {
    options.tracing().tracer(tracer);
  }
  auto [connect_err, cluster] = couchbase::cluster::connect(env.connection_string, options).get();
  assert_success(connect_err, "connect to the cluster");
  const auto collection = cluster.bucket(env.bucket).default_collection();
  const auto first = staged_document(collection, "t1");
  const auto second = staged_document(collection, "t2");
  if (tracer) {
    tracer->arm(late_request);
  }

  outcome result;
  auto [err, txn] = cluster.transactions()->run(
    [&](std::shared_ptr<couchbase::transactions::attempt_context> ctx) -> couchbase::error {
      ++result.attempts;
      auto [get_err, docs] = ctx->get_multi({ transaction_get_multi_spec{ collection, first },
                                              transaction_get_multi_spec{ collection, second } },
                                            transaction_get_multi_options{}.mode(mode));
      if (!get_err.ec()) {
        ++result.snapshots;
      }
      return get_err;
    },
    couchbase::transactions::transaction_options{}.timeout(scaled_budget(3s)));
  cluster.close().get();
  result.error = std::move(err);
  return result;
}

// ResetAndRetry clears all slots before backoff, so hitting the latency bound retries the
// transaction instead of returning two conflicting transactions' pre-commit bodies.
void
the_bound_retries_the_transaction([[maybe_unused]] context& ctx)
{
  const auto result =
    read_documents_of_two_transactions(transaction_get_multi_mode::prioritise_latency);
  assert_eq(result.snapshots, 0, "the unresolved snapshot is not returned");
  assert_true(result.attempts > 1, "the bound retries the transaction");
  assert_true(result.error.ec() == couchbase::errc::transaction::expired,
              "the transaction expires, not " + result.error.ec().message());
}

// A refetch round that receives every document after the latency bound must still disambiguate the
// transactions involved and reset rather than returning an inconsistent snapshot.
void
a_round_that_completes_after_the_bound_is_not_returned([[maybe_unused]] context& ctx)
{
  // Two requests per round. The fourth ends the first refetch round.
  const auto tracer = std::make_shared<late_completion_tracer>();
  const auto result =
    read_documents_of_two_transactions(transaction_get_multi_mode::prioritise_latency, tracer, 4);
  assert_true(tracer->fired(), "the refetch round is held past the bound");
  assert_eq(result.snapshots, 0, "the unresolved snapshot is not returned");
}

// In prioritise_read_skew_detection, transaction expiry is checked before the read-skew bound so
// an expiring attempt aborts with expiry rather than returning an unresolved snapshot.
void
expiry_is_reported_when_read_skew_detection_has_priority([[maybe_unused]] context& ctx)
{
  const auto result =
    read_documents_of_two_transactions(transaction_get_multi_mode::prioritise_read_skew_detection);
  assert_eq(result.snapshots, 0, "the unresolved snapshot is not returned");
  assert_eq(result.attempts, 1, "the resolution continues until the transaction expires");
  assert_true(result.error.ec() == couchbase::errc::transaction::expired,
              "the transaction expires, not " + result.error.ec().message());
}

// Retry invalidates discovered victim slots before backoff, so if T1's COMMITTED ATR response
// arrives after the latency bound, get_multi fails retryably rather than returning the stale
// victim alongside T1's document.
void
retry_invalidates_victim_slot_before_the_bound([[maybe_unused]] context& ctx)
{
  const auto env = ::test::utils::test_context::load_from_environment();
  const auto tracer = std::make_shared<late_completion_tracer>();
  auto options = env.build_options();
  options.transactions().cleanup_config().cleanup_lost_attempts(false);
  options.tracing().tracer(tracer);
  auto [connect_err, cluster] = couchbase::cluster::connect(env.connection_string, options).get();
  assert_success(connect_err, "connect to the cluster");
  const auto collection = cluster.bucket(env.bucket).default_collection();
  const auto victim = plain_document(collection);
  const auto atr_id = committed_atr(collection, "t1", victim);
  const auto staged = staged_document(collection, "t1", atr_id);

  // Round 1 fetches `victim` and `staged` (2 requests); request 3 is the ATR lookup for `t1`.
  tracer->arm(3);

  outcome result;
  std::uint64_t staged_version{ 0 };
  auto [err, txn] = cluster.transactions()->run(
    [&](std::shared_ptr<couchbase::transactions::attempt_context> ctx) -> couchbase::error {
      ++result.attempts;
      const auto mode = result.attempts == 1
                          ? transaction_get_multi_mode::prioritise_latency
                          : transaction_get_multi_mode::prioritise_read_skew_detection;
      auto [get_err, docs] = ctx->get_multi({ transaction_get_multi_spec{ collection, victim },
                                              transaction_get_multi_spec{ collection, staged } },
                                            transaction_get_multi_options{}.mode(mode));
      if (!get_err.ec()) {
        ++result.snapshots;
        staged_version = docs->content_as<tao::json::value>(1).at("version").get_unsigned();
      }
      return get_err;
    },
    couchbase::transactions::transaction_options{}.timeout(scaled_budget(3s)));
  cluster.close().get();

  assert_true(tracer->fired(), "the ATR lookup completes after the latency bound");
  assert_eq(result.attempts, 2, "the invalidated victim forces a transaction retry at the bound");
  assert_eq(result.snapshots, 1, "only the second attempt returns a resolved snapshot");
  assert_eq(
    staged_version, std::uint64_t{ 2 }, "the resolved snapshot carries T1's staged version");
  assert_success(err, "the transaction succeeds once the victim is refetched");
}

// Reads a plain document and one staged by t1, whose ATR entry is missing. t1 changed both, and its
// commit becomes visible between the first round and the refetch of the staged document. The
// committed document then carries the metadata of `next_txn`, if given. prioritise_latency can
// reach its bound before the refetch, so it is not covered.
void
check_commit_before_the_refetch(const std::optional<std::string>& next_txn)
{
  using couchbase::core::transactions::attempt_context;
  using couchbase::core::transactions::attempt_context_testing_hooks;
  using couchbase::core::transactions::cleanup_testing_hooks;
  using couchbase::core::transactions::STAGE_GET_MULTI_INDIVIDUAL_DOCUMENT;

  const auto env = ::test::utils::test_context::load_from_environment();
  // The hook holds the I/O thread of the cluster under test, so the commit needs its own.
  auto [other_err, other] =
    couchbase::cluster::connect(env.connection_string, env.build_options()).get();
  assert_success(other_err, "connect to the cluster");
  const auto writer = other.bucket(env.bucket).default_collection();
  const auto plain = plain_document(writer);
  const auto staged = staged_document(writer, "t1");

  std::atomic_int fetches{ 0 };
  couchbase::error plain_err{};
  couchbase::error staged_err{};
  auto hooks = std::make_shared<attempt_context_testing_hooks>();
  hooks->has_expired_client_side = [&](const std::shared_ptr<attempt_context>&,
                                       const std::string& stage,
                                       const std::optional<const std::string>& id) {
    if (stage == STAGE_GET_MULTI_INDIVIDUAL_DOCUMENT && id == staged && ++fetches == 2) {
      couchbase::mutate_in_specs unstage{ couchbase::mutate_in_specs::upsert("version", 2) };
      if (next_txn) {
        unstage.push_back(couchbase::mutate_in_specs::upsert(
                            "txn", staged_metadata(writer, *next_txn, "no-such-atr-" + *next_txn))
                            .xattr());
      } else {
        unstage.push_back(couchbase::mutate_in_specs::remove("txn").xattr());
      }
      const auto write_options = couchbase::mutate_in_options{}.timeout(scaled_budget(10s));
      plain_err =
        writer
          .mutate_in(plain,
                     couchbase::mutate_in_specs{ couchbase::mutate_in_specs::upsert("version", 2) },
                     write_options)
          .get()
          .first;
      staged_err = writer.mutate_in(staged, unstage, write_options).get().first;
    }
    return false;
  };

  auto options = env.build_options();
  options.transactions().cleanup_config().cleanup_lost_attempts(false);
  options.transactions().test_factories(hooks, std::make_shared<cleanup_testing_hooks>());
  auto [connect_err, cluster] = couchbase::cluster::connect(env.connection_string, options).get();
  assert_success(connect_err, "connect to the cluster");
  const auto collection = cluster.bucket(env.bucket).default_collection();

  std::uint64_t plain_version{ 0 };
  std::uint64_t staged_version{ 0 };
  auto [err, txn] = cluster.transactions()->run(
    [&](std::shared_ptr<couchbase::transactions::attempt_context> ctx) -> couchbase::error {
      auto [get_err, docs] =
        ctx->get_multi({ transaction_get_multi_spec{ collection, plain },
                         transaction_get_multi_spec{ collection, staged } },
                       transaction_get_multi_options{}.mode(
                         transaction_get_multi_mode::prioritise_read_skew_detection));
      if (!get_err.ec()) {
        plain_version = docs->content_as<tao::json::value>(0).at("version").get_unsigned();
        staged_version = docs->content_as<tao::json::value>(1).at("version").get_unsigned();
      }
      return get_err;
    },
    couchbase::transactions::transaction_options{}.timeout(scaled_budget(10s)));
  cluster.close().get();
  other.close().get();

  assert_success(err, "the transaction completes");
  assert_true(fetches >= 2, "the staged document is fetched again");
  assert_success(plain_err, "t1's change to the plain document is stored");
  assert_success(staged_err, "t1's change to the staged document is stored");
  assert_eq(staged_version, std::uint64_t{ 2 }, "the staged document has t1's change");
  assert_eq(plain_version, std::uint64_t{ 2 }, "the plain document has t1's change");
}

// The refetch does not show whether t1 was committed, so the other document can predate it.
void
a_refetch_without_transactional_metadata_is_not_returned([[maybe_unused]] context& ctx)
{
  check_commit_before_the_refetch({});
}

void
a_refetch_with_metadata_of_another_transaction_is_not_returned([[maybe_unused]] context& ctx)
{
  check_commit_before_the_refetch("t2");
}

// Reads one document staged by t1, whose ATR entry is missing. `on_second_fetch` runs before the
// document is fetched again, `after_second_fetch` before that response is examined.
auto
read_document_of_lost_transaction(const std::string& id,
                                  transaction_get_multi_mode mode,
                                  const std::function<void()>& on_second_fetch = {},
                                  const std::function<void()>& after_second_fetch = {})
  -> std::uint64_t
{
  using couchbase::core::transactions::attempt_context;
  using couchbase::core::transactions::attempt_context_testing_hooks;
  using couchbase::core::transactions::cleanup_testing_hooks;
  using couchbase::core::transactions::STAGE_GET_MULTI;
  using couchbase::core::transactions::STAGE_GET_MULTI_INDIVIDUAL_DOCUMENT;

  std::atomic_int fetches{ 0 };
  std::atomic_bool examined{ false };
  auto hooks = std::make_shared<attempt_context_testing_hooks>();
  hooks->has_expired_client_side = [&](const std::shared_ptr<attempt_context>&,
                                       const std::string& stage,
                                       const std::optional<const std::string>&) {
    if (stage == STAGE_GET_MULTI_INDIVIDUAL_DOCUMENT && ++fetches == 2 && on_second_fetch) {
      on_second_fetch();
    }
    if (stage == STAGE_GET_MULTI && fetches >= 2 && !examined.exchange(true) &&
        after_second_fetch) {
      after_second_fetch();
    }
    return false;
  };

  const auto env = ::test::utils::test_context::load_from_environment();
  auto options = env.build_options();
  options.transactions().cleanup_config().cleanup_lost_attempts(false);
  options.transactions().test_factories(hooks, std::make_shared<cleanup_testing_hooks>());
  auto [connect_err, cluster] = couchbase::cluster::connect(env.connection_string, options).get();
  assert_success(connect_err, "connect to the cluster");
  const auto collection = cluster.bucket(env.bucket).default_collection();

  std::uint64_t version{ 0 };
  auto [err, txn] = cluster.transactions()->run(
    [&](std::shared_ptr<couchbase::transactions::attempt_context> ctx) -> couchbase::error {
      auto [get_err, docs] = ctx->get_multi({ transaction_get_multi_spec{ collection, id } },
                                            transaction_get_multi_options{}.mode(mode));
      if (!get_err.ec()) {
        version = docs->content_as<tao::json::value>(0).at("version").get_unsigned();
      }
      return get_err;
    },
    couchbase::transactions::transaction_options{}.timeout(scaled_budget(10s)));
  cluster.close().get();

  assert_success(err, "the transaction completes");
  assert_true(fetches >= 2, "the document is fetched again");
  return version;
}

// t2 commits before the document is fetched again, and its ATR entry is removed before get_multi
// looks it up. The missing entry is t2's, not t1's, so it does not show that t2 was lost.
void
check_second_transaction_on_a_single_document(transaction_get_multi_mode mode)
{
  const auto env = ::test::utils::test_context::load_from_environment();
  // The hooks hold the I/O thread of the cluster under test, so the writes need their own.
  auto [connect_err, other] =
    couchbase::cluster::connect(env.connection_string, env.build_options()).get();
  assert_success(connect_err, "connect to the cluster");
  const auto writer = other.bucket(env.bucket).default_collection();
  const auto id = staged_document(writer, "t1");
  const auto atr_id = committed_atr(writer, "t2", id);
  const auto write_options = couchbase::mutate_in_options{}.timeout(scaled_budget(10s));

  couchbase::error stage_err{};
  couchbase::error unstage_err{};
  couchbase::error atr_err{};
  const auto version = read_document_of_lost_transaction(
    id,
    mode,
    [&] {
      stage_err =
        writer
          .mutate_in(
            id,
            couchbase::mutate_in_specs{
              couchbase::mutate_in_specs::upsert("txn", staged_metadata(writer, "t2", atr_id))
                .xattr(),
            },
            write_options)
          .get()
          .first;
    },
    [&] {
      unstage_err = writer
                      .mutate_in(id,
                                 couchbase::mutate_in_specs{
                                   couchbase::mutate_in_specs::remove("txn").xattr(),
                                   couchbase::mutate_in_specs::upsert("version", 2),
                                 },
                                 write_options)
                      .get()
                      .first;
      atr_err = writer
                  .mutate_in(atr_id,
                             couchbase::mutate_in_specs{
                               couchbase::mutate_in_specs::remove("attempts.t2-attempt").xattr(),
                             },
                             write_options)
                  .get()
                  .first;
    });
  other.close().get();

  assert_success(stage_err, "t2's metadata is stored");
  assert_success(unstage_err, "t2's change is stored");
  assert_success(atr_err, "t2's ATR entry is removed");
  assert_eq(version, std::uint64_t{ 2 }, "the document has t2's change");
}

void
a_single_document_is_resolved_for_the_transaction_that_staged_it([[maybe_unused]] context& ctx)
{
  check_second_transaction_on_a_single_document(transaction_get_multi_mode::prioritise_latency);
  check_second_transaction_on_a_single_document(
    transaction_get_multi_mode::prioritise_read_skew_detection);
}

// The second fetch still finds t1's metadata, so t1 was lost before it committed.
void
a_single_document_of_a_lost_transaction_keeps_its_content([[maybe_unused]] context& ctx)
{
  const auto env = ::test::utils::test_context::load_from_environment();
  auto [connect_err, other] =
    couchbase::cluster::connect(env.connection_string, env.build_options()).get();
  assert_success(connect_err, "connect to the cluster");
  const auto id = staged_document(other.bucket(env.bucket).default_collection(), "t1");
  other.close().get();

  for (const auto mode : { transaction_get_multi_mode::prioritise_latency,
                           transaction_get_multi_mode::prioritise_read_skew_detection }) {
    assert_eq(read_document_of_lost_transaction(id, mode),
              std::uint64_t{ 1 },
              "the document has the content from before t1");
  }
}

} // namespace

auto
tests() -> test_suite
{
  const std::vector<requirement_ptr> cluster{ needs::real_cluster() };
  return {
    suite_name,
    {
      { CASE(the_bound_retries_the_transaction), cluster, timeout::integration },
      { CASE(a_round_that_completes_after_the_bound_is_not_returned),
        cluster,
        timeout::integration },
      { CASE(expiry_is_reported_when_read_skew_detection_has_priority),
        cluster,
        timeout::integration },
      { CASE(retry_invalidates_victim_slot_before_the_bound), cluster, timeout::integration },
      { CASE(a_refetch_without_transactional_metadata_is_not_returned),
        cluster,
        timeout::integration },
      { CASE(a_refetch_with_metadata_of_another_transaction_is_not_returned),
        cluster,
        timeout::integration },
      { CASE(a_single_document_is_resolved_for_the_transaction_that_staged_it),
        cluster,
        timeout::integration },
      { CASE(a_single_document_of_a_lost_transaction_keeps_its_content),
        cluster,
        timeout::integration },
    },
  };
}

} // namespace couchbase::test
