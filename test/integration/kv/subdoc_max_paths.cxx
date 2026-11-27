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
#include "framework/requirement.hxx"
#include "framework/test_registry.hxx"

#include "utils/drop_guard.hxx"
#include "utils/integration_test_guard.hxx"
#include "utils/test_data.hxx"
#include "utils/wait_until.hxx"

#include "core/error_context/key_value_status_code.hxx"
#include "core/operations.hxx"
#include "core/operations/management/freeform.hxx"
#include "core/utils/binary.hxx"
#include "core/utils/json.hxx"

#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/lookup_in_specs.hxx>
#include <couchbase/mutate_in_specs.hxx>

#include <tao/json/value.hpp>

#include <spdlog/fmt/fmt.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

constexpr std::size_t default_limit{ 16 };
constexpr std::size_t increased_limit{ 32 };
// Just above the default, so the case fails if anything still caps the specs at 16.
constexpr std::size_t under_limit{ default_limit + 1 };
constexpr std::size_t above_limit{ increased_limit + 1 };

// The path every LookupIn spec reads, and the value stored there.
constexpr auto lookup_path = "a";
constexpr auto lookup_value = "initial-content";

auto
set_max_paths_request(std::size_t value) -> core::operations::management::freeform_request
{
  core::operations::management::freeform_request req{};
  req.type = core::service_type::management;
  req.method = "POST";
  req.path = "/pools/default/settings/memcached/global";
  req.headers["content-type"] = "application/x-www-form-urlencoded";
  req.body = fmt::format("subdoc_multi_max_paths={}", value);
  return req;
}

auto
management_get(const core::cluster& cluster, std::string path) -> std::optional<tao::json::value>
{
  core::operations::management::freeform_request req{};
  req.type = core::service_type::management;
  req.method = "GET";
  req.path = std::move(path);
  const auto resp = ::test::utils::execute(cluster, req);
  if (resp.ctx.ec || resp.status != 200) {
    return std::nullopt;
  }
  return core::utils::json::parse(resp.body);
}

// The limit in effect, defaults included: the global endpoint lists only values set explicitly.
// None when ns_server does not know the setting (before MB-68830).
auto
effective_max_paths(const core::cluster& cluster) -> std::optional<std::size_t>
{
  const auto pool = management_get(cluster, "/pools/default");
  if (!pool) {
    return std::nullopt;
  }
  for (const auto& node : pool->at("nodes").get_array()) {
    if (const auto* this_node = node.find("thisNode");
        this_node != nullptr && this_node->get_boolean()) {
      const auto settings = management_get(
        cluster, "/pools/default/settings/memcached/effective/" + node.at("otpNode").get_string());
      if (!settings) {
        return std::nullopt;
      }
      if (const auto* value = settings->find("subdoc_multi_max_paths"); value != nullptr) {
        return value->as<std::size_t>();
      }
      return std::nullopt;
    }
  }
  return std::nullopt;
}

// KV honours subdoc_multi_max_paths from 8.0.0 (MB-66666), but only clusters whose ns_server
// carries MB-68830 accept it over REST (8.0.x answers 400 Unknown POST parameters), so the version
// alone does not decide.
auto
max_paths_setting() -> requirement_ptr
{
  class max_paths_requirement : public requirement
  {
  public:
    [[nodiscard]] auto describe() const -> std::string override
    {
      return "subdoc_multi_max_paths in the memcached settings (MB-68830)";
    }

    [[nodiscard]] auto check(context& /* ctx */) const -> check_result override
    {
      const ::test::utils::integration_test_guard integration;
      if (!effective_max_paths(integration.cluster)) {
        return check_result::missing("the cluster manager does not report subdoc_multi_max_paths");
      }
      return check_result::ok();
    }
  };
  return std::make_shared<const max_paths_requirement>();
}

// Raises subdoc_multi_max_paths to increased_limit for the lifetime of the guard, as FIT does for
// the whole test class, and puts the original value back when the scope exits, including when an
// assertion unwinds it. The setting is cluster-wide.
class raised_limit
{
public:
  explicit raised_limit(const core::cluster& cluster)
    : original_{ read_original(cluster) }
    , restore_{ cluster, "subdoc_multi_max_paths override", set_max_paths_request(original_) }
  {
    const auto raised = ::test::utils::execute(cluster, set_max_paths_request(increased_limit));
    assert_success(raised.ctx.ec, "the request to raise subdoc_multi_max_paths completes");
    assert_true(raised.status == 200 || raised.status == 202,
                fmt::format("ns_server accepts subdoc_multi_max_paths={} (HTTP {}: {})",
                            increased_limit,
                            raised.status,
                            raised.body));
  }

private:
  static auto read_original(const core::cluster& cluster) -> std::size_t
  {
    const auto effective = effective_max_paths(cluster);
    assert_true(effective.has_value(), "the effective memcached settings report the limit");
    return effective.value();
  }

  std::size_t original_;
  ::test::utils::drop_guard<core::operations::management::freeform_request> restore_;
};

// KV applies a new limit asynchronously; the operations that need it are retried until it has.
auto
wait_budget() -> std::chrono::milliseconds
{
  return scaled_budget(10s);
}

auto
store(const ::test::utils::integration_test_guard& integration, const std::string& content)
  -> core::document_id
{
  const core::document_id id{
    integration.ctx.bucket, "_default", "_default", ::test::utils::uniq_id("subdoc_max_paths")
  };
  core::operations::upsert_request req{ id, core::utils::to_binary(content) };
  assert_success(::test::utils::execute(integration.cluster, req).ctx.ec(),
                 "the document is stored");
  return id;
}

auto
store_lookup_document(const ::test::utils::integration_test_guard& integration) -> core::document_id
{
  return store(integration,
               core::utils::json::generate(tao::json::value{ { lookup_path, lookup_value } }));
}

// `count` gets of the same path.
auto
lookup_specs(std::size_t count) -> std::vector<core::impl::subdoc::command>
{
  lookup_in_specs specs{};
  for (std::size_t i = 0; i < count; ++i) {
    specs.push_back(lookup_in_specs::get(lookup_path));
  }
  return specs.specs();
}

// `count` upserts, each to a distinct top-level path.
auto
mutate_specs(std::size_t count) -> std::vector<core::impl::subdoc::command>
{
  mutate_in_specs specs{};
  for (std::size_t i = 0; i < count; ++i) {
    specs.push_back(mutate_in_specs::upsert(fmt::format("field{}", i), fmt::format("value{}", i)));
  }
  return specs.specs();
}

// Every one of `count` LookupIn results is a successful read of lookup_value.
template<typename Field>
auto
all_fields_read(const std::vector<Field>& fields, std::size_t count) -> bool
{
  if (fields.size() != count) {
    return false;
  }
  const auto expected = core::utils::json::generate(tao::json::value(std::string{ lookup_value }));
  for (const auto& field : fields) {
    if (field.ec || !field.exists || core::utils::to_string(field.value) != expected) {
      return false;
    }
  }
  return true;
}

// KV, not the client, refused the request: a client-side cap also yields invalid_argument, but
// carries no KV status.
template<typename Context>
auto
refused_by_kv(const Context& ctx) -> bool
{
  return ctx.status_code() == core::key_value_status_code::subdoc_invalid_combo;
}

void
lookup_in_accepts_specs_up_to_raised_limit([[maybe_unused]] context& ctx)
{
  const ::test::utils::integration_test_guard integration;
  const auto& cluster = integration.cluster;
  const auto id = store_lookup_document(integration);
  const raised_limit limit{ cluster };

  const auto lookup = [&](std::size_t count) {
    core::operations::lookup_in_request req{ id };
    req.specs = lookup_specs(count);
    return ::test::utils::execute(cluster, req);
  };

  for (const auto count : { under_limit, increased_limit }) {
    std::optional<core::operations::lookup_in_response> last{};
    const auto read = ::test::utils::wait_until(
      [&] {
        last = lookup(count);
        return !last->ctx.ec() && all_fields_read(last->fields, count);
      },
      wait_budget());
    assert_true(read,
                fmt::format("lookup_in with {} specs returns {} results (last error: {})",
                            count,
                            count,
                            last->ctx.ec().message()));
  }

  const auto refused = lookup(above_limit);
  assert_error(refused.ctx.ec(),
               errc::common::invalid_argument,
               fmt::format("lookup_in with {} specs is refused", above_limit));
  assert_true(refused_by_kv(refused.ctx),
              fmt::format("KV refuses lookup_in with {} specs", above_limit));
}

void
lookup_in_any_replica_accepts_specs_up_to_raised_limit([[maybe_unused]] context& ctx)
{
  const ::test::utils::integration_test_guard integration;
  const auto& cluster = integration.cluster;
  const auto id = store_lookup_document(integration);
  const raised_limit limit{ cluster };

  const auto lookup = [&](std::size_t count) {
    core::operations::lookup_in_any_replica_request req{ id };
    req.specs = lookup_specs(count);
    return ::test::utils::execute(cluster, req);
  };

  // Retried also because a replica that has not received the document yet may answer first.
  for (const auto count : { under_limit, increased_limit }) {
    std::optional<core::operations::lookup_in_any_replica_response> last{};
    const auto read = ::test::utils::wait_until(
      [&] {
        last = lookup(count);
        return !last->ctx.ec() && all_fields_read(last->fields, count);
      },
      wait_budget());
    assert_true(
      read,
      fmt::format("lookup_in_any_replica with {} specs returns {} results (last error: {})",
                  count,
                  count,
                  last->ctx.ec().message()));
  }

  // Every node refuses, so no copy of the document could be read: the C++ SDK reports that as
  // document_irretrievable, keeping KV's status in the context.
  const auto refused = lookup(above_limit);
  assert_error(refused.ctx.ec(),
               errc::key_value::document_irretrievable,
               fmt::format("lookup_in_any_replica with {} specs is refused", above_limit));
  assert_true(refused_by_kv(refused.ctx),
              fmt::format("KV refuses lookup_in_any_replica with {} specs", above_limit));
}

void
lookup_in_all_replicas_accepts_specs_up_to_raised_limit([[maybe_unused]] context& ctx)
{
  const ::test::utils::integration_test_guard integration;
  const auto& cluster = integration.cluster;
  const auto id = store_lookup_document(integration);
  const raised_limit limit{ cluster };

  const auto lookup = [&](std::size_t count) {
    core::operations::lookup_in_all_replicas_request req{ id };
    req.specs = lookup_specs(count);
    return ::test::utils::execute(cluster, req);
  };

  // Retried until every copy, active and replicas, has the document.
  for (const auto count : { under_limit, increased_limit }) {
    std::optional<core::operations::lookup_in_all_replicas_response> last{};
    const auto read = ::test::utils::wait_until(
      [&] {
        last = lookup(count);
        if (last->ctx.ec() || last->entries.empty()) {
          return false;
        }
        for (const auto& entry : last->entries) {
          if (!all_fields_read(entry.fields, count)) {
            return false;
          }
        }
        return true;
      },
      wait_budget());
    assert_true(
      read,
      fmt::format("lookup_in_all_replicas with {} specs returns {} results from every copy "
                  "(last error: {}, copies: {})",
                  count,
                  count,
                  last->ctx.ec().message(),
                  last->entries.size()));
  }

  const auto refused = lookup(above_limit);
  assert_error(refused.ctx.ec(),
               errc::common::invalid_argument,
               fmt::format("lookup_in_all_replicas with {} specs is refused", above_limit));
  assert_true(refused_by_kv(refused.ctx),
              fmt::format("KV refuses lookup_in_all_replicas with {} specs", above_limit));
  assert_true(refused.entries.empty(), "no copy returns results");
}

void
mutate_in_accepts_specs_up_to_raised_limit([[maybe_unused]] context& ctx)
{
  const ::test::utils::integration_test_guard integration;
  const auto& cluster = integration.cluster;
  const raised_limit limit{ cluster };

  const auto mutate = [&](const core::document_id& id, std::size_t count) {
    core::operations::mutate_in_request req{ id };
    req.specs = mutate_specs(count);
    return ::test::utils::execute(cluster, req);
  };
  const auto content = [&](const core::document_id& id) {
    const auto resp = ::test::utils::execute(cluster, core::operations::get_request{ id });
    assert_success(resp.ctx.ec(), "the document can be read back");
    return core::utils::json::parse_binary(resp.value);
  };

  for (const auto count : { under_limit, increased_limit }) {
    const auto id = store(integration, "{}");
    std::optional<core::operations::mutate_in_response> last{};
    const auto applied = ::test::utils::wait_until(
      [&] {
        last = mutate(id, count);
        return !last->ctx.ec();
      },
      wait_budget());
    assert_true(applied,
                fmt::format("mutate_in with {} specs succeeds (last error: {})",
                            count,
                            last->ctx.ec().message()));
    assert_true(
      last->fields.size() == count,
      fmt::format(
        "mutate_in with {} specs returns {} results, not {}", count, count, last->fields.size()));

    tao::json::value expected = tao::json::empty_object;
    for (std::size_t i = 0; i < count; ++i) {
      expected[fmt::format("field{}", i)] = fmt::format("value{}", i);
    }
    const auto actual = content(id);
    assert_true(actual == expected,
                fmt::format("every one of the {} paths is written (document: {})",
                            count,
                            core::utils::json::generate(actual)));
  }

  const auto id = store(integration, "{}");
  const auto refused = mutate(id, above_limit);
  assert_error(refused.ctx.ec(),
               errc::common::invalid_argument,
               fmt::format("mutate_in with {} specs is refused", above_limit));
  assert_true(refused_by_kv(refused.ctx),
              fmt::format("KV refuses mutate_in with {} specs", above_limit));
  // The whole operation is rejected, so none of the paths is written.
  const auto actual = content(id);
  assert_true(
    actual == tao::json::value(tao::json::empty_object),
    fmt::format("the document is unchanged (document: {})", core::utils::json::generate(actual)));
}

auto
max_paths_requirements(bool replica_read) -> std::vector<requirement_ptr>
{
  std::vector<requirement_ptr> needed{
    needs::real_cluster(),
    needs::cluster_version(v8_0),                // KV honours the setting (MB-66666)
    needs::deployment(deployment_type::on_prem), // the memcached settings need cluster admin
    max_paths_setting(),                         // ns_server exposes it (MB-68830)
  };
  if (replica_read) {
    needed.emplace_back(needs::bucket_capability("subdoc.ReplicaRead"));
  }
  return needed;
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(lookup_in_accepts_specs_up_to_raised_limit),
        max_paths_requirements(false),
        timeout::integration },
      { CASE(lookup_in_any_replica_accepts_specs_up_to_raised_limit),
        max_paths_requirements(true),
        timeout::integration },
      { CASE(lookup_in_all_replicas_accepts_specs_up_to_raised_limit),
        max_paths_requirements(true),
        timeout::integration },
      { CASE(mutate_in_accepts_specs_up_to_raised_limit),
        max_paths_requirements(false),
        timeout::integration },
    },
  };
}

} // namespace couchbase::test
