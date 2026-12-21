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
#include "utils/integration_test_guard.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/diagnostics_options.hxx>
#include <couchbase/endpoint_diagnostics.hxx>
#include <couchbase/metrics/meter.hxx>
#include <couchbase/service_type.hxx>
#include <couchbase/tracing/request_tracer.hxx>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <utility>

namespace couchbase::test
{
namespace
{
class counting_span : public couchbase::tracing::request_span
{
public:
  explicit counting_span(std::string name,
                         std::shared_ptr<couchbase::tracing::request_span> parent = nullptr)
    : couchbase::tracing::request_span(std::move(name), std::move(parent))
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
  }
};

class counting_tracer : public couchbase::tracing::request_tracer
{
public:
  auto start_span(std::string name, std::shared_ptr<couchbase::tracing::request_span> parent)
    -> std::shared_ptr<couchbase::tracing::request_span> override
  {
    ++started_;
    return std::make_shared<counting_span>(std::move(name), std::move(parent));
  }

  [[nodiscard]] auto started() const -> std::size_t
  {
    return started_.load();
  }

private:
  std::atomic<std::size_t> started_{ 0 };
};

class counting_recorder : public couchbase::metrics::value_recorder
{
public:
  explicit counting_recorder(std::atomic<std::size_t>& recordings)
    : recordings_{ recordings }
  {
  }

  void record_value(std::int64_t /* value */) override
  {
    ++recordings_;
  }

private:
  std::atomic<std::size_t>& recordings_;
};

class counting_meter : public couchbase::metrics::meter
{
public:
  auto get_value_recorder(const std::string& /* name */,
                          const std::map<std::string, std::string>& /* tags */)
    -> std::shared_ptr<couchbase::metrics::value_recorder> override
  {
    ++recorders_;
    return std::make_shared<counting_recorder>(recordings_);
  }

  [[nodiscard]] auto recorders() const -> std::size_t
  {
    return recorders_.load();
  }

  [[nodiscard]] auto recordings() const -> std::size_t
  {
    return recordings_.load();
  }

private:
  std::atomic<std::size_t> recorders_{ 0 };
  std::atomic<std::size_t> recordings_{ 0 };
};

auto
make_context(const bench::fake_server& server, std::string bucket = "default")
  -> ::test::utils::test_context
{
  ::test::utils::test_context ctx{};
  ctx.connection_string = server.connection_string();
  ctx.username = server.username();
  ctx.password = server.password();
  ctx.bucket = std::move(bucket);
  return ctx;
}

auto
has_connected_kv_endpoint_for_bucket(const couchbase::cluster& cluster,
                                     const std::string& bucket_name) -> bool
{
  auto [err, report] = cluster.diagnostics(couchbase::diagnostics_options{}).get();
  assert_success(err, "diagnostics completes");
  auto endpoints = report.endpoints();
  const auto it = endpoints.find(couchbase::service_type::key_value);
  if (it == endpoints.end()) {
    return false;
  }
  return std::any_of(it->second.begin(), it->second.end(), [&bucket_name](const auto& ep) {
    return ep.endpoint_namespace() == bucket_name &&
           ep.state() == couchbase::endpoint_state::connected;
  });
}

auto
has_any_bucket_kv_endpoint(const couchbase::cluster& cluster) -> bool
{
  auto [err, report] = cluster.diagnostics(couchbase::diagnostics_options{}).get();
  assert_success(err, "diagnostics completes");
  auto endpoints = report.endpoints();
  const auto it = endpoints.find(couchbase::service_type::key_value);
  if (it == endpoints.end()) {
    return false;
  }
  return std::any_of(it->second.begin(), it->second.end(), [](const auto& ep) {
    return ep.endpoint_namespace().has_value();
  });
}

void
public_cluster_waits_for_bucket_kv_readiness_by_default([[maybe_unused]] context& ctx)
{
  bench::fake_server server{};
  const ::test::utils::integration_test_guard guard{ make_context(server) };

  auto cluster = guard.public_cluster();
  assert_true(has_connected_kv_endpoint_for_bucket(cluster, "default"),
              "public_cluster() opens and readies the configured bucket KV endpoint");
  cluster.close().get();
}

void
public_cluster_skip_readiness_leaves_bucket_unopened([[maybe_unused]] context& ctx)
{
  bench::fake_server server{};
  const ::test::utils::integration_test_guard guard{ make_context(server) };

  auto cluster = guard.public_cluster(::test::utils::public_cluster_readiness::do_not_open_bucket);
  assert_false(has_connected_kv_endpoint_for_bucket(cluster, "default"),
               "do_not_open_bucket returns without opening the configured bucket");
  ::test::utils::wait_for_bucket_kv_ready(cluster, "default");
  assert_true(has_connected_kv_endpoint_for_bucket(cluster, "default"),
              "wait_for_bucket_kv_ready opens and readies the requested bucket");
  cluster.close().get();
}

void
public_cluster_readiness_records_no_spans_or_metrics([[maybe_unused]] context& ctx)
{
  bench::fake_server server{};
  const ::test::utils::integration_test_guard guard{ make_context(server) };

  auto tracer = std::make_shared<counting_tracer>();
  auto meter = std::make_shared<counting_meter>();
  auto cluster = guard.public_cluster([tracer, meter](couchbase::cluster_options& opts) {
    opts.tracing().tracer(tracer);
    opts.metrics().meter(meter);
  });

  assert_eq(tracer->started(), std::size_t{ 0 }, "readiness wait creates no tracer spans");
  assert_eq(meter->recorders(), std::size_t{ 0 }, "readiness wait creates no meter recorders");
  assert_eq(meter->recordings(), std::size_t{ 0 }, "readiness wait records no metric values");
  assert_true(has_connected_kv_endpoint_for_bucket(cluster, "default"),
              "configured bucket KV endpoint is ready");
  cluster.close().get();
}

void
public_cluster_customizer_with_skip_applies_options_without_opening_bucket(
  [[maybe_unused]] context& ctx)
{
  bench::fake_server server{};
  const ::test::utils::integration_test_guard guard{ make_context(server) };

  auto tracer = std::make_shared<counting_tracer>();
  bool customizer_called = false;
  auto cluster = guard.public_cluster(
    [tracer, &customizer_called](couchbase::cluster_options& opts) {
      customizer_called = true;
      opts.tracing().tracer(tracer);
    },
    ::test::utils::public_cluster_readiness::do_not_open_bucket);

  assert_true(customizer_called, "options customizer runs when bucket open is skipped");
  assert_eq(tracer->started(), std::size_t{ 0 }, "do_not_open_bucket creates no tracer spans");
  assert_false(has_any_bucket_kv_endpoint(cluster),
               "do_not_open_bucket opens no bucket KV endpoint");
  assert_eq(tracer->started(), std::size_t{ 1 }, "customizer tracer is attached to cluster");
  cluster.close().get();
}

void
public_cluster_empty_bucket_skips_readiness_gate([[maybe_unused]] context& ctx)
{
  bench::fake_server server{};
  const ::test::utils::integration_test_guard guard{ make_context(server, "") };

  auto cluster = guard.public_cluster();
  assert_false(has_any_bucket_kv_endpoint(cluster), "empty ctx.bucket opens no bucket KV endpoint");
  cluster.close().get();
}
} // namespace

auto
tests() -> test_suite
{
  return {
    "unit/utils/public_cluster_readiness",
    {
      { CASE(public_cluster_waits_for_bucket_kv_readiness_by_default), {}, timeout::fast },
      { CASE(public_cluster_skip_readiness_leaves_bucket_unopened), {}, timeout::fast },
      { CASE(public_cluster_readiness_records_no_spans_or_metrics), {}, timeout::fast },
      { CASE(public_cluster_customizer_with_skip_applies_options_without_opening_bucket),
        {},
        timeout::fast },
      { CASE(public_cluster_empty_bucket_skips_readiness_gate), {}, timeout::fast },
    },
  };
}
} // namespace couchbase::test
