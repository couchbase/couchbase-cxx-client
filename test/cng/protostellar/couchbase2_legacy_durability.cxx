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

#include "framework/test_registry.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/persist_to.hxx>
#include <couchbase/replicate_to.hxx>

#include <tao/json.hpp>

#include <chrono>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

// Regression: over couchbase2, a mutation with persist_to was sent to the gateway and failed only
// in the polling that followed. Port 1 has no listener. The couchbase2 open is lazy, so a mutation
// that reaches the transport fails with a different code.
void
a_persist_to_upsert_is_refused_before_it_is_sent([[maybe_unused]] context& ctx)
{
  couchbase::cluster_options options{ "Administrator", "password" };
  options.security().tls_verify(couchbase::tls_verify_mode::none);
  auto [connect_err, cluster] =
    couchbase::cluster::connect("couchbase2://127.0.0.1:1", options).get();
  assert_false(connect_err.ec().operator bool(), "connect(couchbase2://) succeeds (lazy)");

  auto [err, result] =
    cluster.bucket("default")
      .default_collection()
      .upsert("key",
              tao::json::value{ { "a", 1 } },
              couchbase::upsert_options{}
                .durability(couchbase::persist_to::active, couchbase::replicate_to::none)
                .timeout(2s))
      .get();
  static_cast<void>(result);
  assert_true(err.ec() == couchbase::errc::common::feature_not_available,
              "an upsert with persist_to over couchbase2 is feature_not_available");

  cluster.close().get();
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_persist_to_upsert_is_refused_before_it_is_sent), {}, timeout::integration },
    },
  };
}
} // namespace couchbase::test
