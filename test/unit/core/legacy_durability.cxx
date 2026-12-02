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

#include "benchmark/fake_server.hxx"

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "core/impl/observe_seqno.hxx"
#include "core/impl/observe_status.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/mutation_token.hxx>
#include <couchbase/persist_to.hxx>
#include <couchbase/replicate_to.hxx>

#include <tao/json.hpp>

#include <chrono>
#include <cstdint>
#include <future>
#include <string>
#include <utility>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

// The mutation every observe_status case waits for.
constexpr std::uint64_t sequence_number{ 10 };

auto
status() -> couchbase::core::impl::observe_status
{
  return couchbase::core::impl::observe_status{ couchbase::mutation_token{
    1, sequence_number, 0, "default" } };
}

// A reply from the active node or a replica, with the sequence numbers it has persisted and holds.
auto
reply(bool active, std::uint64_t persisted, std::uint64_t current)
  -> couchbase::core::impl::observe_seqno_response
{
  couchbase::core::impl::observe_seqno_response response{};
  response.active = active;
  response.last_persisted_sequence_number = persisted;
  response.current_sequence_number = current;
  return response;
}

// Regression: persist_to::active was met by any reply, persisted or not.
void
persist_to_active_needs_the_active_node_to_persist([[maybe_unused]] context& ctx)
{
  auto observed = status();
  observed.examine(reply(true, sequence_number - 1, sequence_number));
  assert_false(
    observed.meets_condition(couchbase::persist_to::active, couchbase::replicate_to::none),
    "an active node that has not persisted the mutation");
  observed.examine(reply(false, sequence_number, sequence_number));
  assert_false(
    observed.meets_condition(couchbase::persist_to::active, couchbase::replicate_to::none),
    "a replica that has persisted the mutation");
  observed.examine(reply(true, sequence_number, sequence_number));
  assert_true(
    observed.meets_condition(couchbase::persist_to::active, couchbase::replicate_to::none),
    "the active node that has persisted the mutation");
}

// Regression: persist_to::four was met by three persisting nodes.
void
persist_to_four_needs_four_nodes([[maybe_unused]] context& ctx)
{
  auto observed = status();
  observed.examine(reply(true, sequence_number, sequence_number));
  observed.examine(reply(false, sequence_number, sequence_number));
  observed.examine(reply(false, sequence_number, sequence_number));
  assert_false(observed.meets_condition(couchbase::persist_to::four, couchbase::replicate_to::none),
               "three persisting nodes");
  observed.examine(reply(false, sequence_number, sequence_number));
  assert_true(observed.meets_condition(couchbase::persist_to::four, couchbase::replicate_to::none),
              "four persisting nodes");
}

// Guards the counts persist_to::one to three already had: any nodes, the active one included.
void
persist_to_three_is_met_by_any_three_nodes([[maybe_unused]] context& ctx)
{
  auto observed = status();
  observed.examine(reply(true, sequence_number, sequence_number));
  observed.examine(reply(false, sequence_number, sequence_number));
  assert_false(
    observed.meets_condition(couchbase::persist_to::three, couchbase::replicate_to::none),
    "two persisting nodes");
  observed.examine(reply(false, sequence_number, sequence_number));
  assert_true(observed.meets_condition(couchbase::persist_to::three, couchbase::replicate_to::none),
              "three persisting nodes");
}

// Guards replicate_to, which counts replicas and never the active node.
void
replicate_to_one_needs_a_replica([[maybe_unused]] context& ctx)
{
  auto observed = status();
  observed.examine(reply(true, 0, sequence_number));
  assert_false(observed.meets_condition(couchbase::persist_to::none, couchbase::replicate_to::one),
               "the active node holding the mutation");
  observed.examine(reply(false, 0, sequence_number));
  assert_true(observed.meets_condition(couchbase::persist_to::none, couchbase::replicate_to::one),
              "a replica holding the mutation");
}

// The fake server stores mutations and answers observe_seqno with unknown_command, so no node ever
// reports a mutation persisted.
auto
connect(const bench::fake_server& server) -> couchbase::cluster
{
  const couchbase::cluster_options options(server.username(), server.password());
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

// Regression: persist_to::active was met by the first observe response, persisted or not.
void
persist_to_active_waits_for_the_active_node_to_persist([[maybe_unused]] context& ctx)
{
  const bench::fake_server server;
  auto cluster = connect(server);
  auto collection = cluster.bucket("default").default_collection();
  auto upsert = std::async(std::launch::async, [&collection]() {
    auto [err, ignored] =
      collection
        .upsert("key",
                tao::json::value{ { "a", 1 } },
                couchbase::upsert_options{}
                  .durability(couchbase::persist_to::active, couchbase::replicate_to::none)
                  .timeout(1s))
        .get();
    return err.ec();
  });
  assert_true(upsert.wait_for(scaled_budget(10s)) == std::future_status::ready, "the upsert ends");
  const auto ec = upsert.get();
  assert_true(ec == couchbase::errc::common::ambiguous_timeout,
              "an upsert that no node reports persisted is ambiguous_timeout, not " + ec.message());
  cluster.close().get();
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(persist_to_active_needs_the_active_node_to_persist) },
      { CASE(persist_to_four_needs_four_nodes) },
      { CASE(persist_to_three_is_met_by_any_three_nodes) },
      { CASE(replicate_to_one_needs_a_replica) },
      { CASE(persist_to_active_waits_for_the_active_node_to_persist), {}, timeout::slow },
    },
  };
}

} // namespace couchbase::test
