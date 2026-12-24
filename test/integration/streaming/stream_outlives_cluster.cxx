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

// The last cluster handle is destroyed while a stream result, or its iterator, is still held.

#include "framework/context.hxx"
#include "framework/errors.hxx"
#include "framework/requirement.hxx"
#include "framework/test_registry.hxx"

#include "utils/logger.hxx"
#include "utils/test_context.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/mutation_state.hxx>
#include <couchbase/service_type.hxx>
#include <couchbase/wait_until_ready_options.hxx>

#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
// More bytes than row_streamer_options::high_water_bytes, so the response of an unread stream is
// paused.
const std::string many_rows{ R"(SELECT RAW REPEAT("x", 8192) FROM ARRAY_RANGE(0, 500) AS i)" };

struct scan_case {
  static auto start(const couchbase::cluster& cluster, const std::string& bucket)
  {
    assert_success(cluster.bucket(bucket)
                     .wait_until_ready(scaled_budget(std::chrono::seconds{ 20 }),
                                       couchbase::wait_until_ready_options{}.service_types(
                                         { couchbase::service_type::key_value }))
                     .get(),
                   "the bucket is ready");
    const auto collection = cluster.bucket(bucket).default_collection();
    const std::string prefix{ "stream_outlives_cluster_" };
    couchbase::mutation_state written{};
    for (int i = 0; i < 20; ++i) {
      auto [err, result] = collection.upsert(prefix + std::to_string(i), i, {}).get();
      assert_success(err, "upsert()");
      written.add(result);
    }
    // A sample, because a scan that reads every document visits all vbuckets one after another.
    return collection
      .scan(couchbase::sampling_scan{ 2 }, couchbase::scan_options{}.consistent_with(written))
      .get();
  }
};

struct query_case {
  static auto start(const couchbase::cluster& cluster, const std::string& /* bucket */)
  {
    return cluster.query_stream(many_rows).get();
  }
};

struct prepared_query_case {
  static auto start(const couchbase::cluster& cluster, const std::string& /* bucket */)
  {
    return cluster.query_stream(many_rows, couchbase::query_options{}.adhoc(false)).get();
  }
};

struct analytics_case {
  static auto start(const couchbase::cluster& cluster, const std::string& /* bucket */)
  {
    return cluster
      .analytics_query_stream(R"(SELECT REPEAT("x", 8192) AS n FROM array_range(0, 500) AS i)")
      .get();
  }
};

auto
connect(const ::test::utils::test_context& environment) -> std::unique_ptr<couchbase::cluster>
{
  ::test::utils::init_logger();
  auto [err, cluster] =
    couchbase::cluster::connect(environment.connection_string, environment.build_options()).get();
  assert_success(err, "connect()");
  return std::make_unique<couchbase::cluster>(std::move(cluster));
}

// The requirement checks keep an integration_test_guard open. A second one here would add another
// cluster that competes with the request for the CPU, and the query service closes a connection
// that has not sent its headers within 5 seconds.
template<typename Case>
struct holder {
  ::test::utils::test_context environment{ ::test::utils::test_context::load_from_environment() };
  std::unique_ptr<couchbase::cluster> cluster{ connect(environment) };
  using result_type = decltype(Case::start(*cluster, {}).second);
  std::unique_ptr<result_type> result{};

  holder()
  {
    auto [err, started] = Case::start(*cluster, environment.bucket);
    assert_success(err, "the stream starts");
    result = std::make_unique<result_type>(std::move(started));
  }
};

template<typename Case>
void
unread([[maybe_unused]] context& ctx)
{
  holder<Case> h{};
  h.cluster.reset();
  h.result.reset();
}

template<typename Case>
void
read_and_cancelled_afterwards([[maybe_unused]] context& ctx)
{
  holder<Case> h{};
  auto [err, item] = h.result->next().get();
  assert_success(err, "the first item");
  assert_true(item.has_value(), "the stream has an item");
  h.cluster.reset();
  assert_error(h.result->next().get().first, errc::network::cluster_closed, "next()");
  h.result->cancel();
}

template<typename Case>
void
finished([[maybe_unused]] context& ctx)
{
  holder<Case> h{};
  while (true) {
    auto [err, item] = h.result->next().get();
    assert_success(err, "the stream does not fail");
    if (!item.has_value()) {
      break;
    }
  }
  h.cluster.reset();
  auto [err, item] = h.result->next().get();
  assert_success(err, "a finished stream stays finished");
  assert_false(item.has_value(), "a finished stream has no more items");
}

template<typename Case>
void
iterated([[maybe_unused]] context& ctx)
{
  holder<Case> h{};
  auto it = h.result->begin();
  assert_success((*it).first, "the first item");
  h.cluster.reset();
  h.result.reset();
  ++it;
  assert_error((*it).first, errc::network::cluster_closed, "the item after the cluster is gone");
}

// A reader on another thread has a pull outstanding, or makes the next one, while the last cluster
// handle goes. The sessions stop before the streams are closed, so either code may end it. A reader
// that finishes first sees no error.
template<typename Case>
void
read_during_the_close([[maybe_unused]] context& ctx)
{
  holder<Case> h{};
  std::promise<void> reading{};
  auto started = reading.get_future();
  auto reader = std::async(std::launch::async, [&h, &reading]() {
    auto pulled = h.result->next().get();
    reading.set_value();
    while (!pulled.first && pulled.second.has_value()) {
      pulled = h.result->next().get();
    }
    return pulled.first.ec();
  });
  started.wait();
  h.cluster.reset();
  const auto ec = reader.get();
  assert_true(!ec || ec == errc::network::cluster_closed || ec == errc::common::request_canceled,
              "the reader ends");
}

template<typename Case>
void
add_cases(std::vector<test_case>& cases,
          const std::string& kind,
          const std::vector<requirement_ptr>& requirements)
{
  cases.push_back({ kind + "_unread", unread<Case>, requirements, timeout::integration });
  cases.push_back({ kind + "_read_and_cancelled_afterwards",
                    read_and_cancelled_afterwards<Case>,
                    requirements,
                    timeout::integration });
  cases.push_back({ kind + "_read_during_the_close",
                    read_during_the_close<Case>,
                    requirements,
                    timeout::integration });
  cases.push_back({ kind + "_finished", finished<Case>, requirements, timeout::integration });
  cases.push_back({ kind + "_iterated", iterated<Case>, requirements, timeout::integration });
}
} // namespace

auto
tests() -> test_suite
{
  std::vector<test_case> cases{};
  add_cases<scan_case>(
    cases, "scan", { needs::real_cluster(), needs::bucket_capability("range_scan") });
  add_cases<query_case>(cases, "query", { needs::real_cluster(), needs::service("n1ql") });
  add_cases<prepared_query_case>(
    cases, "prepared_query", { needs::real_cluster(), needs::service("n1ql") });
  add_cases<analytics_case>(cases, "analytics", { needs::real_cluster(), needs::service("cbas") });
  return { suite_name, std::move(cases) };
}
} // namespace couchbase::test
