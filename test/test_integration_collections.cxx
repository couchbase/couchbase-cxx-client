/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-2021 Couchbase, Inc.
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

#include "test_helper_integration.hxx"

#include "core/operations/document_append.hxx"
#include "core/operations/document_decrement.hxx"
#include "core/operations/document_get.hxx"
#include "core/operations/document_increment.hxx"
#include "core/operations/document_insert.hxx"
#include "core/operations/document_mutate_in.hxx"
#include "core/operations/document_prepend.hxx"
#include "core/operations/document_remove.hxx"
#include "core/operations/document_replace.hxx"
#include "core/operations/document_upsert.hxx"
#include "core/operations/management/collections.hxx"

#include <couchbase/fail_fast_retry_strategy.hxx>
#include <couchbase/retry_strategy.hxx>

#include <tao/json/value.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <stdexcept>

TEST_CASE("integration: missing scope and collection", "[integration]")
{
  test::utils::integration_test_guard integration;
  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);

  if (!integration.cluster_version().supports_collections()) {
    SKIP("cluster does not support collections");
  }

  SECTION("get missing scope")
  {
    couchbase::core::document_id id{ integration.ctx.bucket, "missing_scope", "_default", "key" };
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE(resp.ctx.ec() == couchbase::errc::common::scope_not_found);
  }

  SECTION("insert missing scope")
  {
    couchbase::core::document_id id{ integration.ctx.bucket, "missing_scope", "_default", "key" };
    const tao::json::value value = {
      { "a", 1.0 },
      { "b", 2.0 },
    };
    couchbase::core::operations::insert_request req{
      id, couchbase::core::utils::json::generate_binary(value)
    };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE(resp.ctx.ec() == couchbase::errc::common::scope_not_found);
  }

  SECTION("get missing collection")
  {
    couchbase::core::document_id id{
      integration.ctx.bucket, "_default", "missing_collection", "key"
    };
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE(resp.ctx.ec() == couchbase::errc::common::unambiguous_timeout);
    REQUIRE(resp.ctx.retried_because_of(couchbase::retry_reason::key_value_collection_outdated));
  }

  SECTION("insert missing collection")
  {
    couchbase::core::document_id id{
      integration.ctx.bucket, "_default", "missing_collection", "key"
    };
    const tao::json::value value = {
      { "a", 1.0 },
      { "b", 2.0 },
    };
    couchbase::core::operations::insert_request req{
      id, couchbase::core::utils::json::generate_binary(value)
    };
    auto resp = test::utils::execute(integration.cluster, req);
    // GetCollectionID never resolves the collection, so the insert is never written.
    REQUIRE(resp.ctx.ec() == couchbase::errc::common::unambiguous_timeout);
    REQUIRE(resp.ctx.retried_because_of(couchbase::retry_reason::key_value_collection_outdated));
  }
}

TEST_CASE("integration: get and insert non default scope and collection", "[integration]")
{
  test::utils::integration_test_guard integration;
  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);

  if (!integration.cluster_version().supports_collections()) {
    SKIP("cluster does not support collections");
  }

  auto scope_name = test::utils::uniq_id("scope");
  auto collection_name = test::utils::uniq_id("scope");
  auto key = test::utils::uniq_id("foo");
  auto id =
    couchbase::core::document_id{ integration.ctx.bucket, scope_name, collection_name, key };
  const test::utils::drop_guard drop_scope{
    integration.cluster,
    "scope " + scope_name,
    couchbase::core::operations::management::scope_drop_request{ integration.ctx.bucket,
                                                                 scope_name },
  };

  {
    couchbase::core::operations::management::scope_create_request req{ integration.ctx.bucket,
                                                                       scope_name };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec);
    auto created = test::utils::wait_until_collection_manifest_propagated(
      integration.cluster, integration.ctx.bucket, resp.uid);
    REQUIRE(created);
  }

  {
    couchbase::core::operations::management::collection_create_request req{ integration.ctx.bucket,
                                                                            scope_name,
                                                                            collection_name };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec);
    auto created = test::utils::wait_until_collection_manifest_propagated(
      integration.cluster, integration.ctx.bucket, resp.uid);
    REQUIRE(created);
  }

  {
    couchbase::core::operations::insert_request req{ id, couchbase::core::utils::to_binary(key) };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }

  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(resp.value == couchbase::core::utils::to_binary(key));
  }
}

TEST_CASE("integration: insert into dropped scope", "[integration]")
{
  test::utils::integration_test_guard integration;
  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);

  if (!integration.cluster_version().supports_collections()) {
    SKIP("cluster does not support collections");
  }

  auto scope_name = test::utils::uniq_id("scope");
  auto collection_name = test::utils::uniq_id("scope");
  auto key = test::utils::uniq_id("foo");
  auto id =
    couchbase::core::document_id{ integration.ctx.bucket, scope_name, collection_name, key };
  const test::utils::drop_guard drop_scope{
    integration.cluster,
    "scope " + scope_name,
    couchbase::core::operations::management::scope_drop_request{ integration.ctx.bucket,
                                                                 scope_name },
  };

  {
    couchbase::core::operations::management::scope_create_request req{ integration.ctx.bucket,
                                                                       scope_name };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec);
    auto created = test::utils::wait_until_collection_manifest_propagated(
      integration.cluster, integration.ctx.bucket, resp.uid);
    REQUIRE(created);
  }

  {
    couchbase::core::operations::management::collection_create_request req{ integration.ctx.bucket,
                                                                            scope_name,
                                                                            collection_name };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec);
    auto created = test::utils::wait_until_collection_manifest_propagated(
      integration.cluster, integration.ctx.bucket, resp.uid);
    REQUIRE(created);
  }

  {
    couchbase::core::operations::insert_request req{ id, couchbase::core::utils::to_binary(key) };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }

  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(resp.value == couchbase::core::utils::to_binary(key));
  }

  {
    couchbase::core::operations::management::scope_drop_request req{ integration.ctx.bucket,
                                                                     scope_name };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec);
    auto dropped = test::utils::wait_until_collection_manifest_propagated(
      integration.cluster, integration.ctx.bucket, resp.uid);
    REQUIRE(dropped);
  }

  if (integration.cluster_version().is_mock()) {
    SKIP("GOCAVES does not generate error when inserting into dropped collection. See "
         "https://github.com/couchbaselabs/gocaves/issues/108");
  }
  {
    couchbase::core::operations::upsert_request req{ id, couchbase::core::utils::to_binary(key) };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE(resp.ctx.ec() == couchbase::errc::common::scope_not_found);
  }
}

TEST_CASE("integration: drop_guard drops its resource when an exception unwinds its scope",
          "[integration]")
{
  test::utils::integration_test_guard integration;

  if (!integration.cluster_version().supports_collections()) {
    SKIP("cluster does not support collections");
  }

  auto scope_name = test::utils::uniq_id("scope");
  auto scope_exists = [&]() {
    couchbase::core::operations::management::scope_get_all_request req{ integration.ctx.bucket };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec);
    return std::any_of(
      resp.manifest.scopes.begin(), resp.manifest.scopes.end(), [&](const auto& scope) {
        return scope.name == scope_name;
      });
  };

  try {
    const test::utils::drop_guard drop_scope{
      integration.cluster,
      "scope " + scope_name,
      couchbase::core::operations::management::scope_drop_request{ integration.ctx.bucket,
                                                                   scope_name },
    };
    couchbase::core::operations::management::scope_create_request req{ integration.ctx.bucket,
                                                                       scope_name };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec);
    REQUIRE(test::utils::wait_until_collection_manifest_propagated(
      integration.cluster, integration.ctx.bucket, resp.uid));
    REQUIRE(scope_exists());
    throw std::runtime_error("unwind");
  } catch (const std::runtime_error&) {
  }

  // The drop is not awaited for manifest propagation, so poll for its effect.
  REQUIRE(test::utils::wait_until([&]() {
    return !scope_exists();
  }));
}

namespace
{
class bounded_collection_retry_strategy : public couchbase::retry_strategy
{
public:
  bounded_collection_retry_strategy(std::size_t max_retries, std::chrono::milliseconds delay)
    : max_retries_{ max_retries }
    , delay_{ delay }
  {
  }

  auto retry_after(const couchbase::retry_request& request, couchbase::retry_reason reason)
    -> couchbase::retry_action override
  {
    if (reason == couchbase::retry_reason::key_value_collection_outdated) {
      outdated_calls_.fetch_add(1, std::memory_order_relaxed);
    }
    if (request.retry_attempts() < max_retries_) {
      return couchbase::retry_action{ delay_ };
    }
    return couchbase::retry_action::do_not_retry();
  }

  [[nodiscard]] auto to_string() const -> std::string override
  {
    return "bounded_collection_retry_strategy";
  }

  [[nodiscard]] auto outdated_calls() const -> std::size_t
  {
    return outdated_calls_.load(std::memory_order_relaxed);
  }

private:
  std::size_t max_retries_;
  std::chrono::milliseconds delay_;
  std::atomic<std::size_t> outdated_calls_{ 0 };
};
} // namespace

TEST_CASE("integration: immediate write to newly created collection succeeds without manifest wait",
          "[integration]")
{
  test::utils::integration_test_guard integration;
  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);

  if (!integration.cluster_version().supports_collections()) {
    SKIP("cluster does not support collections");
  }

  const auto scope_name = test::utils::uniq_id("scope");
  const test::utils::drop_guard drop_scope{
    integration.cluster,
    "scope " + scope_name,
    couchbase::core::operations::management::scope_drop_request{ integration.ctx.bucket,
                                                                 scope_name },
  };

  {
    couchbase::core::operations::management::scope_create_request req{ integration.ctx.bucket,
                                                                       scope_name };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec);
    // unknown_scope is terminal, so wait for the scope manifest before creating collections.
    REQUIRE(test::utils::wait_until_collection_manifest_propagated(
      integration.cluster, integration.ctx.bucket, resp.uid));
  }

  for (int i = 0; i < 3; ++i) {
    const auto collection_name = test::utils::uniq_id("coll_" + std::to_string(i));
    couchbase::core::operations::management::collection_create_request create_req{
      integration.ctx.bucket, scope_name, collection_name
    };
    auto create_resp = test::utils::execute(integration.cluster, create_req);
    REQUIRE_SUCCESS(create_resp.ctx.ec);

    couchbase::core::operations::upsert_request upsert_req{
      couchbase::core::document_id{ integration.ctx.bucket, scope_name, collection_name, "a" },
      couchbase::core::utils::to_binary(R"({"v":1})"),
    };
    auto upsert_resp = test::utils::execute(integration.cluster, upsert_req);
    REQUIRE_SUCCESS(upsert_resp.ctx.ec());
  }
}

TEST_CASE("integration: missing collection honours custom and fail-fast retry strategies",
          "[integration]")
{
  test::utils::integration_test_guard integration;
  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);

  if (!integration.cluster_version().supports_collections()) {
    SKIP("cluster does not support collections");
  }

  const couchbase::core::document_id missing_id{
    integration.ctx.bucket, "_default", "missing_collection_cxxcbc936", "key"
  };

  SECTION("bounded custom retry strategy controls retry count and backoff")
  {
    auto strategy =
      std::make_shared<bounded_collection_retry_strategy>(2, std::chrono::milliseconds{ 5 });
    couchbase::core::operations::upsert_request req{
      missing_id,
      couchbase::core::utils::to_binary(R"({"v":1})"),
      {},
      {},
      {},
      {},
      couchbase::durability_level::none,
      {},
      { strategy },
    };
    auto resp = test::utils::execute(integration.cluster, req);

    REQUIRE(resp.ctx.ec() == couchbase::errc::common::collection_not_found);
    REQUIRE(resp.ctx.retry_attempts() == 2);
    REQUIRE(resp.ctx.retried_because_of(couchbase::retry_reason::key_value_collection_outdated));
    REQUIRE(strategy->outdated_calls() == 3);
  }

  SECTION("fail-fast retry strategy returns collection_not_found without retrying")
  {
    couchbase::core::operations::upsert_request req{
      missing_id,
      couchbase::core::utils::to_binary(R"({"v":1})"),
      {},
      {},
      {},
      {},
      couchbase::durability_level::none,
      {},
      { couchbase::make_fail_fast_retry_strategy() },
    };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE(resp.ctx.ec() == couchbase::errc::common::collection_not_found);
    REQUIRE(resp.ctx.retry_attempts() == 0);
  }
}

TEST_CASE("integration: kv upsert recovers cached stale collection uid after drop and recreate",
          "[integration]")
{
  test::utils::integration_test_guard integration;
  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);

  if (!integration.cluster_version().supports_collections()) {
    SKIP("cluster does not support collections");
  }
  if (integration.cluster_version().is_mock()) {
    SKIP("GOCAVES does not return unknown_collection on recreated collection UIDs");
  }

  const auto scope_name = test::utils::uniq_id("scope");
  const auto collection_name = test::utils::uniq_id("recreated");
  const test::utils::drop_guard drop_scope{
    integration.cluster,
    "scope " + scope_name,
    couchbase::core::operations::management::scope_drop_request{ integration.ctx.bucket,
                                                                 scope_name },
  };

  {
    couchbase::core::operations::management::scope_create_request req{ integration.ctx.bucket,
                                                                       scope_name };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec);
    REQUIRE(test::utils::wait_until_collection_manifest_propagated(
      integration.cluster, integration.ctx.bucket, resp.uid));
  }

  {
    couchbase::core::operations::management::collection_create_request req{ integration.ctx.bucket,
                                                                            scope_name,
                                                                            collection_name };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec);
    REQUIRE(test::utils::wait_until_collection_manifest_propagated(
      integration.cluster, integration.ctx.bucket, resp.uid));
  }

  const couchbase::core::document_id doc_id{
    integration.ctx.bucket, scope_name, collection_name, "k"
  };

  // Seed the KV session's collection cache with the initial UID.
  {
    couchbase::core::operations::upsert_request req{
      doc_id, couchbase::core::utils::to_binary(R"({"gen":1})")
    };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }

  // Drop and wait for the drop manifest so the KV node rejects the cached UID with 0x88.
  {
    couchbase::core::operations::management::collection_drop_request req{ integration.ctx.bucket,
                                                                          scope_name,
                                                                          collection_name };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec);
    REQUIRE(test::utils::wait_until_collection_manifest_propagated(
      integration.cluster, integration.ctx.bucket, resp.uid));
  }

  // Recreate with the same name (new UID) and immediately upsert without waiting for propagation.
  {
    couchbase::core::operations::management::collection_create_request req{ integration.ctx.bucket,
                                                                            scope_name,
                                                                            collection_name };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec);
  }

  {
    couchbase::core::operations::upsert_request req{
      doc_id, couchbase::core::utils::to_binary(R"({"gen":2})")
    };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(resp.ctx.retried_because_of(couchbase::retry_reason::key_value_collection_outdated));
  }

  {
    couchbase::core::operations::get_request req{ doc_id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(resp.value == couchbase::core::utils::to_binary(R"({"gen":2})"));
  }
}
