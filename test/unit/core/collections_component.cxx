/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-Present Couchbase, Inc.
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

#include "core/cluster.hxx"
#include "core/collections_component.hxx"
#include "core/collections_component_unit_test_api.hxx"
#include "core/core_sdk_shim.hxx"
#include "core/dispatcher.hxx"
#include "core/logger/logger.hxx"
#include "core/mcbp/big_endian.hxx"
#include "core/mcbp/queue_request.hxx"
#include "core/mcbp/queue_response.hxx"
#include "core/origin.hxx"
#include "core/utils/binary.hxx"
#include "core/utils/json.hxx"

#include <couchbase/best_effort_retry_strategy.hxx>
#include <couchbase/collection.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/fail_fast_retry_strategy.hxx>
#include <couchbase/scope.hxx>

#include <asio/io_context.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using couchbase::core::mcbp::queue_request;

// A request for a non-default collection: those are the ones routed through the
// collection-id cache rather than dispatched directly.
template<typename Callback>
auto
make_request(Callback&& callback) -> std::shared_ptr<queue_request>
{
  auto request = std::make_shared<queue_request>(couchbase::core::protocol::magic::client_request,
                                                 couchbase::core::protocol::client_opcode::get,
                                                 std::forward<Callback>(callback));
  request->scope_name_ = "a-scope";
  request->collection_name_ = "a-collection";
  return request;
}

auto
make_request() -> std::shared_ptr<queue_request>
{
  return make_request([](auto /* response */, auto /* request */, auto /* error */) {
  });
}

auto
make_request_for(std::string scope_name, std::string collection_name)
  -> std::shared_ptr<queue_request>
{
  auto request = make_request();
  request->scope_name_ = std::move(scope_name);
  request->collection_name_ = std::move(collection_name);
  return request;
}

template<typename Callback>
auto
make_range_scan_request(Callback&& callback) -> std::shared_ptr<queue_request>
{
  auto request =
    std::make_shared<queue_request>(couchbase::core::protocol::magic::client_request,
                                    couchbase::core::protocol::client_opcode::range_scan_create,
                                    std::forward<Callback>(callback));
  request->scope_name_ = "a-scope";
  request->collection_name_ = "a-collection";
  request->value_ = couchbase::core::utils::to_binary("{}");
  return request;
}

auto
make_range_scan_request() -> std::shared_ptr<queue_request>
{
  return make_range_scan_request([](auto /* response */, auto /* request */, auto /* error */) {
  });
}

auto
make_get_collection_id_response(std::uint32_t collection_id)
  -> std::shared_ptr<couchbase::core::mcbp::queue_response>
{
  couchbase::core::mcbp::packet pkt{};
  pkt.extras_.resize(12);
  couchbase::core::mcbp::big_endian::put_uint64(pkt.extras_, 1U);
  auto cid_span = gsl::make_span(pkt.extras_).subspan(8, 4);
  couchbase::core::mcbp::big_endian::put_uint32(cid_span, collection_id);
  return std::make_shared<couchbase::core::mcbp::queue_response>(std::move(pkt));
}

auto
range_scan_collection_field(const queue_request& request) -> std::string
{
  const auto body = couchbase::core::utils::json::parse_binary(request.value_);
  const auto* field = body.find("collection");
  if (field == nullptr || !field->is_string()) {
    return {};
  }
  return field->get_string();
}

class scoped_log_callback
{
public:
  explicit scoped_log_callback(couchbase::core::logger::log_callback cb)
  {
    couchbase::core::logger::register_log_callback(std::move(cb));
  }
  ~scoped_log_callback()
  {
    couchbase::core::logger::unregister_log_callback();
  }
  scoped_log_callback(const scoped_log_callback&) = delete;
  auto operator=(const scoped_log_callback&) -> scoped_log_callback& = delete;
  scoped_log_callback(scoped_log_callback&&) = delete;
  auto operator=(scoped_log_callback&&) -> scoped_log_callback& = delete;
};

// A cluster that rejects every dispatch, with no I/O and no server: close() marks
// the cluster stopped before it posts anything, and direct_dispatch() on a stopped
// cluster answers cluster_closed.
auto
make_closed_cluster(asio::io_context& io) -> couchbase::core::cluster
{
  auto cluster = couchbase::core::cluster(io);
  cluster.close([]() {
  });
  return cluster;
}

auto
make_component(asio::io_context& io,
               const couchbase::core::cluster& cluster,
               std::string bucket_name = "a-bucket") -> couchbase::core::collections_component
{
  return { io,
           couchbase::core::dispatcher{ std::move(bucket_name),
                                        couchbase::core::core_sdk_shim{ cluster } },
           couchbase::core::collections_component_options{
             1024, couchbase::make_best_effort_retry_strategy() } };
}

// Constructs a live collections_component before marking the cluster stopped (without running io,
// so finish_teardown() has not fired close hooks yet). direct_dispatch() / direct_re_queue()
// answer cluster_closed synchronously while the component stays open for cache/lookup unit tests.
auto
make_component_with_stopping_cluster(asio::io_context& io)
  -> std::pair<couchbase::core::cluster, couchbase::core::collections_component>
{
  auto cluster = couchbase::core::cluster(io);
  auto component = make_component(io, cluster);
  cluster.close([]() {
  });
  return { std::move(cluster), std::move(component) };
}

void
a_collection_id_refresh_that_cannot_be_dispatched_surfaces_the_error([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto [cluster, component] = make_component_with_stopping_cluster(io);

  auto op = component.dispatch(make_request());
  assert_false(op.has_value(), "a dispatch onto a closed cluster does not yield an operation");
  assert_eq(op.error(),
            couchbase::errc::network::cluster_closed,
            "the closed cluster is named as the reason");
}

void
a_request_is_released_when_its_collection_id_refresh_cannot_be_dispatched(
  [[maybe_unused]] context& ctx)
{
  // The regression this catches is a leak rather than a wrong answer. dispatch()
  // pushes the request into the cache entry's queue before it asks the server for
  // the collection id, so a resolution that never starts leaves the entry holding
  // the last reference to the request, and through the request's callback the
  // agent and the whole cluster graph behind it.
  asio::io_context io;
  auto [cluster, component] = make_component_with_stopping_cluster(io);

  std::weak_ptr<queue_request> observer;
  {
    auto request = make_request();
    observer = request;
    assert_false(component.dispatch(request).has_value(),
                 "a dispatch onto a closed cluster does not yield an operation");
  }
  assert_true(observer.expired(), "the failed dispatch holds no reference to the request");
}

void
every_request_queued_behind_a_collection_not_found_lookup_is_retried([[maybe_unused]] context& ctx)
{
  // The regression this catches: only the request that started the lookup was retried, and the
  // other one stayed in the cache entry's queue with no lookup in flight. Its callback holds the
  // component, as a range scan stream holds the agent, so it also outlived the component.
  std::weak_ptr<queue_request> started_lookup;
  std::weak_ptr<queue_request> queued_behind;
  {
    asio::io_context io;
    auto bundle = make_component_with_stopping_cluster(io);
    auto& component = bundle.second;

    std::shared_ptr<queue_request> lookup;
    component.unit_test_api().intercept_collection_id_lookups(
      [&lookup](std::shared_ptr<queue_request> request) {
        lookup = std::move(request);
      });

    auto holds_component = [component](auto /* response */, auto /* request */, auto /* error */) {
    };
    auto first = make_request(holds_component);
    auto second = make_request(holds_component);
    started_lookup = first;
    queued_behind = second;

    assert_true(component.dispatch(first).has_value(), "the first request starts a lookup");
    assert_true(static_cast<bool>(lookup), "the lookup was handed to the interceptor");
    assert_true(component.dispatch(second).has_value(), "the second request queues behind it");

    lookup->cancel(couchbase::errc::common::collection_not_found);

    assert_eq(first->retry_attempts(), std::size_t{ 1 }, "the request that started it is retried");
    assert_eq(
      second->retry_attempts(), std::size_t{ 1 }, "the request queued behind it is retried");
  }
  // The io_context is gone, and with it the backoff timers that held both requests.
  assert_true(started_lookup.expired(), "the request that started the lookup is released");
  assert_true(queued_behind.expired(), "the request queued behind the lookup is released");
}

void
empty_scope_name_uses_the_default_scope_cache_entry([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto [cluster, component] = make_component_with_stopping_cluster(io);

  std::size_t lookups{ 0 };
  std::shared_ptr<queue_request> lookup;
  component.unit_test_api().intercept_collection_id_lookups(
    [&](std::shared_ptr<queue_request> request) {
      ++lookups;
      lookup = std::move(request);
    });

  auto first = make_request_for("", "a-collection");
  assert_true(component.dispatch(first).has_value(), "the first request starts a lookup");
  assert_eq(lookups, std::size_t{ 1 }, "one lookup is started");
  assert_true(static_cast<bool>(lookup), "the lookup was handed to the interceptor");
  lookup->try_callback(make_get_collection_id_response(0x42U), {});
  assert_eq(first->collection_id_, std::uint32_t{ 0x42 }, "the first request receives the id");

  auto second = make_request_for("", "a-collection");
  auto second_op = component.dispatch(second);
  assert_false(second_op.has_value(), "the second request hits the resolved cache entry");
  assert_eq(second_op.error(),
            couchbase::errc::network::cluster_closed,
            "direct dispatch reaches the closed cluster");
  assert_eq(second->collection_id_, std::uint32_t{ 0x42 }, "the second request carries the id");
  assert_eq(second->scope_name_,
            std::string{ couchbase::scope::default_name },
            "the empty scope name is normalized to _default");

  auto explicit_default = make_request_for("_default", "a-collection");
  auto explicit_op = component.dispatch(explicit_default);
  assert_false(explicit_op.has_value(), "explicit _default shares the same cache entry");
  assert_eq(explicit_default->collection_id_,
            std::uint32_t{ 0x42 },
            "explicit _default carries the cached id");
  assert_eq(lookups, std::size_t{ 1 }, "no extra lookup is started");
}

void
empty_collection_name_uses_the_default_collection_cache_entry([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto [cluster, component] = make_component_with_stopping_cluster(io);

  std::size_t lookups{ 0 };
  std::shared_ptr<queue_request> lookup;
  component.unit_test_api().intercept_collection_id_lookups(
    [&](std::shared_ptr<queue_request> request) {
      ++lookups;
      lookup = std::move(request);
    });

  auto first = make_request_for("a-scope", "");
  assert_true(component.dispatch(first).has_value(), "the first request starts a lookup");
  assert_eq(lookups, std::size_t{ 1 }, "one lookup is started");
  assert_true(static_cast<bool>(lookup), "the lookup was handed to the interceptor");
  lookup->try_callback(make_get_collection_id_response(0x43U), {});
  assert_eq(first->collection_id_, std::uint32_t{ 0x43 }, "the first request receives the id");

  auto second = make_request_for("a-scope", "");
  auto second_op = component.dispatch(second);
  assert_false(second_op.has_value(), "the second request hits the resolved cache entry");
  assert_eq(second_op.error(),
            couchbase::errc::network::cluster_closed,
            "direct dispatch reaches the closed cluster");
  assert_eq(second->collection_id_, std::uint32_t{ 0x43 }, "the second request carries the id");
  assert_eq(second->collection_name_,
            std::string{ couchbase::collection::default_name },
            "the empty collection name is normalized to _default");

  auto explicit_default = make_request_for("a-scope", "_default");
  auto explicit_op = component.dispatch(explicit_default);
  assert_false(explicit_op.has_value(), "explicit _default shares the same cache entry");
  assert_eq(explicit_default->collection_id_,
            std::uint32_t{ 0x43 },
            "explicit _default carries the cached id");
  assert_eq(lookups, std::size_t{ 1 }, "no extra lookup is started");
}

void
default_collection_with_one_empty_name_dispatches_directly([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto [cluster, component] = make_component_with_stopping_cluster(io);

  std::size_t lookups{ 0 };
  component.unit_test_api().intercept_collection_id_lookups(
    [&lookups](std::shared_ptr<queue_request> /* request */) {
      ++lookups;
    });

  auto empty_scope = make_request_for("", "_default");
  auto empty_scope_op = component.dispatch(empty_scope);
  assert_false(empty_scope_op.has_value(), "empty scope with _default collection bypasses cache");
  assert_eq(empty_scope_op.error(),
            couchbase::errc::network::cluster_closed,
            "empty scope with _default reaches direct dispatch");
  assert_eq(empty_scope->collection_id_, std::uint32_t{ 0 }, "default collection id stays 0");

  auto empty_collection = make_request_for("_default", "");
  auto empty_collection_op = component.dispatch(empty_collection);
  assert_false(empty_collection_op.has_value(),
               "_default scope with empty collection bypasses cache");
  assert_eq(empty_collection_op.error(),
            couchbase::errc::network::cluster_closed,
            "_default scope with empty collection reaches direct dispatch");
  assert_eq(empty_collection->collection_id_, std::uint32_t{ 0 }, "default collection id stays 0");
  assert_eq(lookups, std::size_t{ 0 }, "no GetCollectionID lookup is started");
}

void
empty_scope_and_collection_names_bypass_cache_without_mutation([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto [cluster, component] = make_component_with_stopping_cluster(io);

  std::size_t lookups{ 0 };
  component.unit_test_api().intercept_collection_id_lookups(
    [&lookups](std::shared_ptr<queue_request> /* request */) {
      ++lookups;
    });

  auto request = make_request_for("", "");
  auto op = component.dispatch(request);
  assert_false(op.has_value(), "a request with no collection bypasses the cache");
  assert_eq(op.error(),
            couchbase::errc::network::cluster_closed,
            "the no-collection request reaches direct dispatch");
  assert_eq(lookups, std::size_t{ 0 }, "no GetCollectionID lookup is started");
  assert_true(request->scope_name_.empty(), "scope_name_ remains empty");
  assert_true(request->collection_name_.empty(), "collection_name_ remains empty");
  assert_true(request->on_unknown_collection_() ==
                couchbase::core::mcbp::unknown_collection_outcome::not_applicable,
              "no-collection requests are not retried");
}

void
a_dispatch_racing_with_collection_id_invalidation_never_assigns_a_sentinel_id(
  [[maybe_unused]] context& ctx)
{
  // Regression for CXXCBC-1328: dispatch() must read the resolved collection id under the same
  // lock as the state check, so a concurrent reset_id() never exposes a sentinel id on the
  // dispatched request.
  constexpr std::uint32_t resolved_cid = 0x42U;
  constexpr int num_dispatchers = 4;
  constexpr int invalidations = 300;

  asio::io_context io;
  auto bundle = make_component_with_stopping_cluster(io);
  auto& component = bundle.second;

  // Answer each lookup immediately so an invalidated entry resolves without waiting on the main
  // thread.
  component.unit_test_api().intercept_collection_id_lookups(
    [](const std::shared_ptr<queue_request>& lookup) {
      lookup->try_callback(make_get_collection_id_response(resolved_cid), {});
    });

  // Populate the cache entry with resolved_cid before starting concurrent dispatchers.
  assert_true(component.dispatch(make_request()).has_value(), "initial request starts lookup");

  std::atomic_int ready{ 0 };
  std::atomic_bool stop{ false };
  std::atomic<std::uint64_t> direct_dispatches{ 0 };
  std::atomic<std::uint64_t> wrong_kv_ids{ 0 };
  std::atomic<std::uint64_t> wrong_scan_ids{ 0 };

  std::vector<std::vector<std::shared_ptr<queue_request>>> queued_kv(num_dispatchers);
  std::vector<std::vector<std::shared_ptr<queue_request>>> queued_scan(num_dispatchers);
  std::vector<std::thread> dispatchers;
  dispatchers.reserve(num_dispatchers);
  for (int t = 0; t < num_dispatchers; ++t) {
    dispatchers.emplace_back([&, t]() {
      ready.fetch_add(1, std::memory_order_release);
      std::uint64_t local_wrong_kv = 0;
      std::uint64_t local_wrong_scan = 0;
      std::uint64_t iter = 0;
      while (!stop.load(std::memory_order_acquire)) {
        auto kv_req = make_request();
        if (auto op = component.dispatch(kv_req); !op.has_value()) {
          if (op.error() == couchbase::errc::network::cluster_closed) {
            direct_dispatches.fetch_add(1, std::memory_order_release);
          }
          if (op.error() != couchbase::errc::network::cluster_closed ||
              kv_req->collection_id_ != resolved_cid) {
            ++local_wrong_kv;
          }
        } else {
          queued_kv[static_cast<std::size_t>(t)].push_back(std::move(kv_req));
        }

        if ((iter++ % 8U) == 0) {
          auto scan_req = make_range_scan_request();
          if (auto op = component.dispatch(scan_req); !op.has_value()) {
            if (op.error() == couchbase::errc::network::cluster_closed) {
              direct_dispatches.fetch_add(1, std::memory_order_release);
            }
            if (op.error() != couchbase::errc::network::cluster_closed ||
                range_scan_collection_field(*scan_req) != "42") {
              ++local_wrong_scan;
            }
          } else {
            queued_scan[static_cast<std::size_t>(t)].push_back(std::move(scan_req));
          }
        }
        // Give the other threads a turn when they share a core.
        std::this_thread::yield();
      }
      wrong_kv_ids.fetch_add(local_wrong_kv, std::memory_order_relaxed);
      wrong_scan_ids.fetch_add(local_wrong_scan, std::memory_order_relaxed);
    });
  }

  while (ready.load(std::memory_order_acquire) < num_dispatchers) {
    std::this_thread::yield();
  }

  const auto deadline =
    std::chrono::steady_clock::now() + scaled_budget(std::chrono::milliseconds{ 20'000 });
  int completed = 0;
  for (; completed < invalidations; ++completed) {
    const auto before = direct_dispatches.load(std::memory_order_acquire);
    while (direct_dispatches.load(std::memory_order_acquire) == before &&
           std::chrono::steady_clock::now() < deadline) {
      std::this_thread::yield();
    }
    if (direct_dispatches.load(std::memory_order_acquire) == before) {
      break;
    }
    component.unit_test_api().reset_collection_id("a-scope", "a-collection");
  }
  stop.store(true, std::memory_order_release);
  for (auto& thread : dispatchers) {
    thread.join();
  }

  for (const auto& bucket : queued_kv) {
    for (const auto& req : bucket) {
      if (req->collection_id_ != resolved_cid) {
        wrong_kv_ids.fetch_add(1, std::memory_order_relaxed);
      }
    }
  }
  for (const auto& bucket : queued_scan) {
    for (const auto& req : bucket) {
      if (range_scan_collection_field(*req) != "42") {
        wrong_scan_ids.fetch_add(1, std::memory_order_relaxed);
      }
    }
  }

  assert_eq(completed, invalidations, "every invalidation follows a resolved dispatch");
  assert_eq(wrong_kv_ids.load(),
            std::uint64_t{ 0 },
            "every KV request receives the resolved collection id");
  assert_eq(wrong_scan_ids.load(),
            std::uint64_t{ 0 },
            "every range_scan_create request receives the resolved collection id in JSON");
}

void
a_refresh_drain_racing_with_collection_id_invalidation_never_assigns_a_sentinel_id(
  [[maybe_unused]] context& ctx)
{
  // Regression for CXXCBC-1328: draining queued requests after a successful refresh must assign
  // the resolved collection id from the response, even when reset_id() runs concurrently.
  constexpr std::uint32_t resolved_cid = 0x55U;
  constexpr int rounds = 8;
  constexpr int queued_per_round = 30;

  asio::io_context io;

  for (int round = 0; round < rounds; ++round) {
    auto bundle = make_component_with_stopping_cluster(io);
    auto& component = bundle.second;

    std::shared_ptr<queue_request> lookup;
    component.unit_test_api().intercept_collection_id_lookups(
      [&lookup](std::shared_ptr<queue_request> request) {
        lookup = std::move(request);
      });

    std::vector<std::shared_ptr<queue_request>> kv_requests;
    std::vector<std::shared_ptr<queue_request>> scan_requests;
    kv_requests.reserve(queued_per_round);
    scan_requests.reserve(queued_per_round);

    for (int i = 0; i < queued_per_round; ++i) {
      auto scan_req = make_range_scan_request();
      assert_true(component.dispatch(scan_req).has_value(), "range scan request is queued");
      scan_requests.push_back(std::move(scan_req));

      auto kv_req = make_request();
      assert_true(component.dispatch(kv_req).has_value(), "kv request is queued");
      kv_requests.push_back(std::move(kv_req));
    }

    assert_true(static_cast<bool>(lookup), "a collection id lookup was started");

    std::atomic_bool invalidator_ready{ false };
    std::atomic_bool drain_done{ false };
    std::thread invalidator([&]() {
      invalidator_ready.store(true, std::memory_order_release);
      while (!drain_done.load(std::memory_order_acquire)) {
        component.unit_test_api().reset_collection_id("a-scope", "a-collection");
        // Yield so the main thread is not starved under valgrind.
        std::this_thread::yield();
      }
    });

    while (!invalidator_ready.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    lookup->try_callback(make_get_collection_id_response(resolved_cid), {});
    drain_done.store(true, std::memory_order_release);
    invalidator.join();

    for (const auto& req : kv_requests) {
      assert_eq(req->collection_id_,
                resolved_cid,
                "drained kv request receives the resolved collection id");
    }
    for (const auto& req : scan_requests) {
      assert_eq(range_scan_collection_field(*req),
                std::string{ "55" },
                "drained range_scan_create request receives the resolved collection id in JSON");
    }
  }
}

void
an_invalidation_before_the_drain_does_not_reach_drained_requests([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto bundle = make_component_with_stopping_cluster(io);
  auto& component = bundle.second;
  std::shared_ptr<queue_request> lookup;
  component.unit_test_api().intercept_collection_id_lookups(
    [&lookup](std::shared_ptr<queue_request> request) {
      lookup = std::move(request);
    });
  auto kv = make_request();
  auto scan = make_range_scan_request();
  assert_true(component.dispatch(kv).has_value(), "the kv request is queued");
  assert_true(component.dispatch(scan).has_value(), "the scan request is queued");

  // refresh_collection_id() logs this line after upsert() and before the drain.
  bool invalidated{ false };
  {
    const scoped_log_callback guard([&](std::string_view message, auto, auto) {
      if (message.find("refresh succeeded") != std::string_view::npos) {
        invalidated = true;
        component.unit_test_api().reset_collection_id("a-scope", "a-collection");
      }
    });
    lookup->try_callback(make_get_collection_id_response(0x55U), {});
  }

  assert_true(invalidated, "the id is invalidated between the lookup answer and the drain");
  assert_eq(kv->collection_id_, std::uint32_t{ 0x55 }, "the kv request carries the resolved id");
  assert_eq(range_scan_collection_field(*scan), std::string{ "55" }, "so does the scan body");
}

void
a_retry_after_unknown_collection_resolves_a_new_id([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto cluster = couchbase::core::cluster(io);
  auto component = make_component(io, cluster, "");
  std::uint32_t next_id{ 0x42U };
  component.unit_test_api().intercept_collection_id_lookups(
    [&next_id](const std::shared_ptr<queue_request>& lookup) {
      lookup->try_callback(make_get_collection_id_response(next_id++), {});
    });
  // Resolve the id first. A request dispatched with a cached id is rejected by the closed cluster
  // without being completed, so it is still active when the retry runs.
  assert_true(component.dispatch(make_request()).has_value(), "the first request resolves the id");

  std::size_t calls{ 0 };
  std::error_code recorded_error{};
  auto request = make_request([&](auto /* response */, auto /* req */, std::error_code ec) {
    ++calls;
    recorded_error = ec;
  });
  assert_false(component.dispatch(request).has_value(), "the closed cluster rejects the request");
  assert_eq(request->collection_id_, std::uint32_t{ 0x42 }, "initial dispatch uses cached id");
  assert_true(request->on_unknown_collection_() ==
                couchbase::core::mcbp::unknown_collection_outcome::retried,
              "a retry is scheduled");
  while (calls == 0 && io.run_one_for(std::chrono::seconds{ 1 }) > 0) {
  }
  assert_eq(request->collection_id_, std::uint32_t{ 0x43 }, "the retry carries the new id");
  assert_eq(calls, std::size_t{ 1 }, "the retried request is completed");
  assert_eq(recorded_error,
            couchbase::errc::common::invalid_argument,
            "the retry reports the re-queue error");
  cluster.close([]() {
  });
  io.run();
}

void
drained_request_is_completed_when_direct_re_queue_fails([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto [cluster, component] = make_component_with_stopping_cluster(io);

  std::shared_ptr<queue_request> lookup;
  component.unit_test_api().intercept_collection_id_lookups(
    [&lookup](std::shared_ptr<queue_request> request) {
      lookup = std::move(request);
    });

  std::size_t calls{ 0 };
  std::error_code recorded_error{};
  auto request = make_request([&](auto /* response */, auto /* req */, std::error_code ec) {
    ++calls;
    recorded_error = ec;
  });

  assert_true(component.dispatch(request).has_value(), "the request starts a lookup");
  assert_true(static_cast<bool>(lookup), "the lookup was handed to the interceptor");

  lookup->try_callback(make_get_collection_id_response(0x42U), {});

  assert_eq(calls, std::size_t{ 1 }, "the drained request callback runs once");
  assert_eq(recorded_error,
            couchbase::errc::network::cluster_closed,
            "the direct_re_queue error is delivered to the callback");
}

void
drained_request_is_completed_when_assign_collection_id_fails([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  // The io_context never runs, so the cluster stays opening and retains any request passed to
  // direct_re_queue(), bumping request.use_count() if the drain does not return after an error.
  couchbase::core::cluster cluster{ io };
  cluster.open(couchbase::core::origin{ {}, "127.0.0.1", "11210", {} }, [](std::error_code) {
  });
  auto component = make_component(io, cluster);

  std::shared_ptr<queue_request> lookup;
  component.unit_test_api().intercept_collection_id_lookups(
    [&lookup](std::shared_ptr<queue_request> request) {
      lookup = std::move(request);
    });

  std::size_t calls{ 0 };
  std::error_code recorded_error{};
  auto request =
    std::make_shared<queue_request>(couchbase::core::protocol::magic::client_request,
                                    couchbase::core::protocol::client_opcode::range_scan_create,
                                    [&](auto /* response */, auto /* req */, std::error_code ec) {
                                      ++calls;
                                      recorded_error = ec;
                                    });
  request->scope_name_ = "a-scope";
  request->collection_name_ = "a-collection";
  request->value_ = couchbase::core::utils::to_binary("{not-json");

  assert_true(component.dispatch(request).has_value(), "the range scan request starts a lookup");
  assert_true(static_cast<bool>(lookup), "the lookup was handed to the interceptor");

  lookup->try_callback(make_get_collection_id_response(0x42U), {});

  assert_eq(calls, std::size_t{ 1 }, "the drained request callback runs once");
  assert_eq(recorded_error,
            couchbase::errc::common::parsing_failure,
            "the assign_collection_id error is delivered to the callback");
  assert_eq(request.use_count(), 1L, "the failed request is not re-queued");
}

void
every_drained_request_is_completed_with_its_own_error([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto [cluster, component] = make_component_with_stopping_cluster(io);

  std::shared_ptr<queue_request> lookup;
  component.unit_test_api().intercept_collection_id_lookups(
    [&lookup](std::shared_ptr<queue_request> request) {
      lookup = std::move(request);
    });

  std::error_code first_error{};
  std::error_code malformed_error{};
  std::error_code last_error{};
  auto record_to = [](std::error_code& target) {
    return [&target](auto /* response */, auto /* request */, std::error_code ec) {
      target = ec;
    };
  };
  auto first = make_request(record_to(first_error));
  auto malformed = make_request(record_to(malformed_error));
  malformed->command_ = couchbase::core::protocol::client_opcode::range_scan_create;
  malformed->value_ = couchbase::core::utils::to_binary("{not-json");
  auto last = make_request(record_to(last_error));

  assert_true(component.dispatch(first).has_value(), "the first request starts a lookup");
  assert_true(component.dispatch(malformed).has_value(), "the malformed scan queues behind it");
  assert_true(component.dispatch(last).has_value(), "the last request queues behind both");
  assert_true(static_cast<bool>(lookup), "the lookup was handed to the interceptor");

  lookup->try_callback(make_get_collection_id_response(0x42U), {});

  assert_eq(first_error,
            couchbase::errc::network::cluster_closed,
            "the request that started the lookup gets the re-queue error");
  assert_eq(malformed_error,
            couchbase::errc::common::parsing_failure,
            "the malformed scan gets the assignment error");
  assert_eq(last_error,
            couchbase::errc::network::cluster_closed,
            "the request behind the malformed scan gets the re-queue error");
}

void
unknown_collection_retry_honours_request_retry_strategy([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto [cluster, component] = make_component_with_stopping_cluster(io);

  std::shared_ptr<queue_request> lookup;
  component.unit_test_api().intercept_collection_id_lookups(
    [&lookup](std::shared_ptr<queue_request> request) {
      lookup = std::move(request);
    });

  std::error_code observed{};
  auto request = make_request([&observed](auto /* response */, auto /* req */, std::error_code ec) {
    observed = ec;
  });
  request->retry_strategy_ = couchbase::make_fail_fast_retry_strategy();

  assert_true(component.dispatch(request).has_value(), "the request starts a lookup");
  assert_true(static_cast<bool>(lookup), "the lookup was handed to the interceptor");
  lookup->cancel(couchbase::errc::common::collection_not_found);

  assert_eq(observed,
            couchbase::errc::common::collection_not_found,
            "fail_fast strategy completes immediately with collection_not_found");
  assert_eq(request->retry_attempts(), std::size_t{ 0 }, "no retry recorded");

  // Component default_retry_strategy is consulted when request->retry_strategy_ is null.
  class counting_declining_strategy : public couchbase::retry_strategy
  {
  public:
    auto retry_after(const couchbase::retry_request& /* request */,
                     couchbase::retry_reason /* reason */) -> couchbase::retry_action override
    {
      ++calls;
      return couchbase::retry_action::do_not_retry();
    }

    [[nodiscard]] auto to_string() const -> std::string override
    {
      return "counting_declining_strategy";
    }

    std::size_t calls{ 0 };
  };
  auto default_strategy = std::make_shared<counting_declining_strategy>();
  auto default_cluster = couchbase::core::cluster(io);
  couchbase::core::collections_component fail_fast_component{
    io,
    couchbase::core::dispatcher{ "a-bucket", couchbase::core::core_sdk_shim{ default_cluster } },
    couchbase::core::collections_component_options{ 1024, default_strategy },
  };
  default_cluster.close([]() {
  });
  std::shared_ptr<queue_request> default_lookup;
  fail_fast_component.unit_test_api().intercept_collection_id_lookups(
    [&default_lookup](std::shared_ptr<queue_request> req) {
      default_lookup = std::move(req);
    });
  std::error_code default_observed{};
  auto default_req =
    make_request([&default_observed](auto /* response */, auto /* req */, std::error_code ec) {
      default_observed = ec;
    });
  assert_true(fail_fast_component.dispatch(default_req).has_value(),
              "request with null strategy starts lookup");
  assert_true(static_cast<bool>(default_lookup), "lookup intercepted");
  default_lookup->cancel(couchbase::errc::common::collection_not_found);
  assert_eq(default_strategy->calls, std::size_t{ 1 }, "component default strategy consulted");
  assert_eq(default_observed,
            couchbase::errc::common::collection_not_found,
            "component default decline completes with collection_not_found");
  assert_eq(default_req->retry_attempts(), std::size_t{ 0 }, "no retry recorded for default");
}

void
declined_unknown_collection_resets_cached_collection_id([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto [cluster, component] = make_component_with_stopping_cluster(io);

  std::size_t lookups{ 0 };
  std::uint32_t next_id{ 0x42U };
  component.unit_test_api().intercept_collection_id_lookups(
    [&](const std::shared_ptr<queue_request>& lookup) {
      ++lookups;
      lookup->try_callback(make_get_collection_id_response(next_id++), {});
    });

  assert_true(component.dispatch(make_request()).has_value(), "initial request caches 0x42");
  assert_eq(lookups, std::size_t{ 1 }, "one lookup performed to seed cache");

  auto fail_fast_req = make_request();
  fail_fast_req->retry_strategy_ = couchbase::make_fail_fast_retry_strategy();
  assert_false(component.dispatch(fail_fast_req).has_value(),
               "closed cluster rejects cached dispatch");
  assert_eq(fail_fast_req->collection_id_, std::uint32_t{ 0x42 }, "request carried stale 0x42");
  assert_true(fail_fast_req->on_unknown_collection_() ==
                couchbase::core::mcbp::unknown_collection_outcome::declined,
              "fail_fast strategy declines unknown_collection retry");
  assert_eq(
    fail_fast_req->retry_attempts(), std::size_t{ 0 }, "declined request records 0 retries");

  auto fresh_req = make_request();
  fresh_req->retry_strategy_ = couchbase::make_fail_fast_retry_strategy();
  assert_true(component.dispatch(fresh_req).has_value(),
              "fresh request re-resolves invalidated cache entry");
  assert_eq(lookups, std::size_t{ 2 }, "cache invalidation triggered a second lookup");
  assert_eq(fresh_req->collection_id_, std::uint32_t{ 0x43 }, "fresh request receives 0x43");

  // Same matching-ID invalidation for range_scan_create (ID encoded in JSON, collection_id_ == 0).
  auto fail_fast_scan = make_range_scan_request();
  fail_fast_scan->retry_strategy_ = couchbase::make_fail_fast_retry_strategy();
  assert_false(component.dispatch(fail_fast_scan).has_value(),
               "closed cluster rejects cached range_scan_create dispatch");
  assert_eq(fail_fast_scan->collection_id_,
            std::uint32_t{ 0 },
            "range_scan_create keeps wire packet::collection_id_ at zero");
  assert_eq(range_scan_collection_field(*fail_fast_scan),
            std::string{ "43" },
            "range_scan_create carries 0x43 in JSON");
  assert_true(fail_fast_scan->on_unknown_collection_() ==
                couchbase::core::mcbp::unknown_collection_outcome::declined,
              "fail_fast strategy declines range_scan_create unknown_collection");
  assert_eq(
    fail_fast_scan->retry_attempts(), std::size_t{ 0 }, "declined range_scan_create has 0 retries");

  auto fresh_scan = make_range_scan_request();
  fresh_scan->retry_strategy_ = couchbase::make_fail_fast_retry_strategy();
  assert_true(component.dispatch(fresh_scan).has_value(),
              "fresh range_scan_create re-resolves invalidated cache entry");
  assert_eq(lookups, std::size_t{ 3 }, "matching range_scan_create decline triggered lookup");
  assert_eq(fresh_scan->collection_id_,
            std::uint32_t{ 0 },
            "fresh range_scan_create keeps packet::collection_id_ at zero");
  assert_eq(range_scan_collection_field(*fresh_scan),
            std::string{ "44" },
            "fresh range_scan_create receives 0x44 in JSON");
}

void
stale_unknown_collection_preserves_newer_cached_id([[maybe_unused]] context& ctx)
{
  for (const bool is_range_scan : { false, true }) {
    auto make_op = [is_range_scan](auto&& cb) {
      if (is_range_scan) {
        return make_range_scan_request(std::forward<decltype(cb)>(cb));
      }
      return make_request(std::forward<decltype(cb)>(cb));
    };

    // Part A: declined stale 0x88 preserves newer cached 0x43.
    {
      asio::io_context io;
      auto [cluster, component] = make_component_with_stopping_cluster(io);

      std::size_t lookups{ 0 };
      std::uint32_t next_id{ 0x42U };
      component.unit_test_api().intercept_collection_id_lookups(
        [&](const std::shared_ptr<queue_request>& lookup) {
          ++lookups;
          lookup->try_callback(make_get_collection_id_response(next_id++), {});
        });

      assert_true(component.dispatch(make_request()).has_value(), "initial lookup caches 0x42");
      assert_eq(lookups, std::size_t{ 1 }, "one initial lookup");

      auto stale_req = make_op([](auto, auto, auto) {
      });
      stale_req->retry_strategy_ = couchbase::make_fail_fast_retry_strategy();
      assert_false(component.dispatch(stale_req).has_value(), "stale request dispatched with 0x42");

      // Concurrent lookup updates the cached entry to 0x43.
      auto refresh_op =
        component.get_collection_id("a-scope",
                                    "a-collection",
                                    {},
                                    [](couchbase::core::get_collection_id_result, std::error_code) {
                                    });
      assert_true(refresh_op.has_value(), "concurrent lookup succeeds");
      assert_eq(lookups, std::size_t{ 2 }, "concurrent lookup ran");

      // Stale 0x42 request now receives unknown_collection and declines.
      assert_true(stale_req->on_unknown_collection_() ==
                    couchbase::core::mcbp::unknown_collection_outcome::declined,
                  "fail_fast declines stale unknown_collection");
      assert_eq(stale_req->retry_attempts(), std::size_t{ 0 }, "zero retries recorded");

      // Fresh request must hit cached 0x43 without triggering another GetCollectionID lookup.
      auto fresh_req = make_op([](auto, auto, auto) {
      });
      assert_false(component.dispatch(fresh_req).has_value(),
                   "fresh request hits preserved 0x43 cache entry");
      assert_eq(lookups, std::size_t{ 2 }, "newer 0x43 was not invalidated");
      if (is_range_scan) {
        assert_eq(fresh_req->collection_id_, std::uint32_t{ 0 }, "range_scan packet cid stays 0");
        assert_eq(range_scan_collection_field(*fresh_req),
                  std::string{ "43" },
                  "fresh range_scan_create uses preserved 0x43");
      } else {
        assert_eq(fresh_req->collection_id_, std::uint32_t{ 0x43 }, "fresh KV uses preserved 0x43");
      }
    }

    // Part B: retried stale 0x88 preserves newer cached 0x43 and re-dispatches without extra
    // lookup.
    {
      asio::io_context io;
      couchbase::core::cluster cluster{ io };
      couchbase::core::collections_component component{
        io,
        couchbase::core::dispatcher{ "", couchbase::core::core_sdk_shim{ cluster } },
        couchbase::core::collections_component_options{
          20'000, couchbase::make_best_effort_retry_strategy() },
      };

      std::size_t lookups{ 0 };
      std::uint32_t next_id{ 0x42U };
      component.unit_test_api().intercept_collection_id_lookups(
        [&](const std::shared_ptr<queue_request>& lookup) {
          ++lookups;
          lookup->try_callback(make_get_collection_id_response(next_id++), {});
        });

      assert_true(component.dispatch(make_request()).has_value(), "initial lookup caches 0x42");
      assert_eq(lookups, std::size_t{ 1 }, "one initial lookup");

      std::size_t callbacks{ 0 };
      auto stale_req = make_op([&callbacks](auto, auto, auto) {
        ++callbacks;
      });
      assert_false(component.dispatch(stale_req).has_value(), "stale request dispatched with 0x42");

      auto refresh_op =
        component.get_collection_id("a-scope",
                                    "a-collection",
                                    {},
                                    [](couchbase::core::get_collection_id_result, std::error_code) {
                                    });
      assert_true(refresh_op.has_value(), "concurrent lookup updates cache to 0x43");
      assert_eq(lookups, std::size_t{ 2 }, "concurrent lookup ran");

      assert_true(stale_req->on_unknown_collection_() ==
                    couchbase::core::mcbp::unknown_collection_outcome::retried,
                  "best-effort retries stale unknown_collection");
      while (callbacks == 0 && io.run_one_for(std::chrono::seconds{ 1 }) > 0) {
      }
      assert_eq(callbacks, std::size_t{ 1 }, "retried request completed via open cluster");
      assert_eq(lookups, std::size_t{ 2 }, "retry reused preserved 0x43 without extra lookup");
      if (is_range_scan) {
        assert_eq(stale_req->collection_id_, std::uint32_t{ 0 }, "range_scan packet cid stays 0");
        assert_eq(range_scan_collection_field(*stale_req),
                  std::string{ "43" },
                  "retried range_scan_create carries preserved 0x43");
      } else {
        assert_eq(
          stale_req->collection_id_, std::uint32_t{ 0x43 }, "retried KV carries preserved 0x43");
      }
      cluster.close([]() {
      });
      io.run();
    }
  }
}

void
cancelled_request_cancels_huge_backoff_timer_and_preserves_cache([[maybe_unused]] context& ctx)
{
  class cancelling_max_backoff_strategy : public couchbase::retry_strategy
  {
  public:
    explicit cancelling_max_backoff_strategy(std::weak_ptr<queue_request> target)
      : target_{ std::move(target) }
    {
    }

    auto retry_after(const couchbase::retry_request& /* request */,
                     couchbase::retry_reason /* reason */) -> couchbase::retry_action override
    {
      if (auto req = target_.lock()) {
        req->cancel(couchbase::errc::common::request_canceled);
      }
      return couchbase::retry_action{ std::chrono::milliseconds::max() };
    }

    [[nodiscard]] auto to_string() const -> std::string override
    {
      return "cancelling_max_backoff_strategy";
    }

  private:
    std::weak_ptr<queue_request> target_;
  };

  asio::io_context io;
  auto cluster = couchbase::core::cluster(io);
  auto component = make_component(io, cluster, "");

  std::size_t lookups{ 0 };
  component.unit_test_api().intercept_collection_id_lookups(
    [&lookups](const std::shared_ptr<queue_request>& lookup) {
      ++lookups;
      lookup->try_callback(make_get_collection_id_response(0x42U), {});
    });

  assert_true(component.dispatch(make_request()).has_value(), "initial request caches 0x42");
  assert_eq(lookups, std::size_t{ 1 }, "one lookup performed");

  std::weak_ptr<queue_request> observer;
  {
    auto req = make_request();
    observer = req;
    req->retry_strategy_ = std::make_shared<cancelling_max_backoff_strategy>(req);
    assert_false(component.dispatch(req).has_value(), "closed cluster rejects cached dispatch");
    assert_true(req->on_unknown_collection_() ==
                  couchbase::core::mcbp::unknown_collection_outcome::retried,
                "hook ran with clamped max backoff");
  }

  io.poll();
  assert_true(observer.expired(), "cancelled backoff timer released completed request immediately");

  auto probe = make_request();
  assert_false(component.dispatch(probe).has_value(), "cache entry remained populated");
  assert_eq(probe->collection_id_, std::uint32_t{ 0x42 }, "cached 0x42 preserved");
  assert_eq(lookups, std::size_t{ 1 }, "no spurious re-lookup triggered");
  cluster.close([]() {
  });
  io.run();
}

void
concurrent_upsert_and_synchronous_dispatch_failure_do_not_deadlock([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto bundle = make_component_with_stopping_cluster(io);
  auto& component = bundle.second;

  std::atomic<std::uint32_t> counter{ 0x10U };
  component.unit_test_api().intercept_collection_id_lookups(
    [&counter](const std::shared_ptr<queue_request>& lookup) {
      const auto id = counter.fetch_add(1, std::memory_order_relaxed);
      if ((id % 2U) == 0U) {
        // Succeed synchronously to exercise upsert() (`cache_mutex_` -> `entry->set_id`).
        lookup->try_callback(make_get_collection_id_response(id), {});
      } else {
        // Fail synchronously while dispatch() holds `entry->mutex_` to exercise
        // remove()/reset_id().
        lookup->cancel(couchbase::errc::common::collection_not_found);
      }
    });

  std::thread t1([&]() {
    for (int i = 0; i < 200; ++i) {
      component.unit_test_api().reset_collection_id("a-scope", "a-collection");
      auto req = make_request();
      req->retry_strategy_ = couchbase::make_fail_fast_retry_strategy();
      static_cast<void>(component.dispatch(req));
    }
  });

  std::thread t2([&]() {
    for (int i = 0; i < 200; ++i) {
      auto op = component.get_collection_id(
        "a-scope",
        "a-collection",
        {},
        [](couchbase::core::get_collection_id_result /* res */, std::error_code /* ec */) {
        });
      static_cast<void>(op);
    }
  });

  t1.join();
  t2.join();
  assert_true(true, "concurrent upsert() and synchronous dispatch failures do not deadlock");
}

void
cluster_close_cancels_armed_unknown_collection_retry_timers([[maybe_unused]] context& ctx)
{
  class long_backoff_strategy : public couchbase::retry_strategy
  {
  public:
    auto retry_after(const couchbase::retry_request& /* request */,
                     couchbase::retry_reason /* reason */) -> couchbase::retry_action override
    {
      return couchbase::retry_action{ std::chrono::seconds{ 60 } };
    }

    [[nodiscard]] auto to_string() const -> std::string override
    {
      return "long_backoff_strategy";
    }
  };

  asio::io_context io;
  auto cluster = couchbase::core::cluster(io);
  auto component = make_component(io, cluster);

  std::shared_ptr<queue_request> lookup;
  component.unit_test_api().intercept_collection_id_lookups(
    [&lookup](std::shared_ptr<queue_request> request) {
      lookup = std::move(request);
    });

  std::error_code observed_ec{};
  std::weak_ptr<queue_request> req_observer;
  {
    auto req =
      make_request([&observed_ec](const std::shared_ptr<core::mcbp::queue_response>& /* resp */,
                                  const std::shared_ptr<queue_request>& /* r */,
                                  std::error_code ec) {
        observed_ec = ec;
      });
    req_observer = req;
    req->retry_strategy_ = std::make_shared<long_backoff_strategy>();
    assert_true(component.dispatch(req).has_value(), "dispatch started intercepted lookup");
    assert_true(static_cast<bool>(lookup), "lookup intercepted");
    lookup->cancel(couchbase::errc::common::collection_not_found);
    lookup.reset();
    assert_eq(req->retry_attempts(), std::size_t{ 1 }, "unknown_collection armed 60s retry timer");
  }

  const auto started = std::chrono::steady_clock::now();
  bool close_done = false;
  cluster.close([&close_done]() {
    close_done = true;
  });
  io.run();
  const auto elapsed = std::chrono::steady_clock::now() - started;

  assert_true(close_done, "cluster::close() completed");
  assert_true(elapsed < scaled_budget(std::chrono::seconds{ 2 }),
              "cluster::close() cancelled the 60s unknown_collection retry timer promptly");
  assert_eq(observed_ec,
            std::error_code{ couchbase::errc::common::request_canceled },
            "pending unknown_collection retry completed with request_canceled");
  assert_true(req_observer.expired(), "request reference released after close");
}

void
close_bucket_cancels_unknown_collection_retry_without_reopening_bucket(
  [[maybe_unused]] context& ctx)
{
  class long_backoff_strategy : public couchbase::retry_strategy
  {
  public:
    auto retry_after(const couchbase::retry_request& /* request */,
                     couchbase::retry_reason /* reason */) -> couchbase::retry_action override
    {
      return couchbase::retry_action{ std::chrono::seconds{ 60 } };
    }

    [[nodiscard]] auto to_string() const -> std::string override
    {
      return "long_backoff_strategy";
    }
  };

  asio::io_context io;
  auto cluster = couchbase::core::cluster(io);
  auto component = make_component(io, cluster, "default");

  std::shared_ptr<queue_request> lookup;
  component.unit_test_api().intercept_collection_id_lookups(
    [&lookup](std::shared_ptr<queue_request> request) {
      lookup = std::move(request);
    });

  std::error_code observed_ec{};
  std::weak_ptr<queue_request> req_observer;
  {
    auto req =
      make_request([&observed_ec](const std::shared_ptr<core::mcbp::queue_response>& /* resp */,
                                  const std::shared_ptr<queue_request>& /* r */,
                                  std::error_code ec) {
        observed_ec = ec;
      });
    req_observer = req;
    req->retry_strategy_ = std::make_shared<long_backoff_strategy>();
    assert_true(component.dispatch(req).has_value(), "dispatch started intercepted lookup");
    assert_true(static_cast<bool>(lookup), "lookup intercepted");
    lookup->cancel(couchbase::errc::common::collection_not_found);
    lookup.reset();
    assert_eq(req->retry_attempts(), std::size_t{ 1 }, "unknown_collection armed 60s retry timer");
  }

  // Close only the bucket (cluster remains open): the 60s retry timer must cancel immediately
  // without waiting or reopening the bucket.
  const auto started = std::chrono::steady_clock::now();
  bool bucket_closed = false;
  cluster.close_bucket("default", [&bucket_closed](std::error_code) {
    bucket_closed = true;
  });
  io.poll();
  const auto elapsed = std::chrono::steady_clock::now() - started;

  assert_true(bucket_closed, "close_bucket() completed");
  assert_true(elapsed < scaled_budget(std::chrono::seconds{ 2 }),
              "close_bucket() cancelled the 60s unknown_collection retry timer promptly");
  assert_eq(observed_ec,
            std::error_code{ couchbase::errc::common::request_canceled },
            "pending unknown_collection retry completed with request_canceled on close_bucket");
  assert_true(req_observer.expired(), "request reference released after close_bucket");

  cluster.close([]() {
  });
  io.run();
}

void
component_created_on_closed_cluster_is_closed_immediately([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto cluster = make_closed_cluster(io);
  auto component = make_component(io, cluster);
  std::size_t lookups{ 0 };
  component.unit_test_api().intercept_collection_id_lookups(
    [&lookups](std::shared_ptr<queue_request>) {
      ++lookups;
    });

  auto op = component.dispatch(make_request());
  assert_false(op.has_value(), "dispatch onto component created after close fails immediately");
  assert_eq(op.error(),
            couchbase::errc::network::cluster_closed,
            "closed component reports cluster_closed");
  assert_eq(lookups, std::size_t{ 0 }, "closed component never starts a collection lookup");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_collection_id_refresh_that_cannot_be_dispatched_surfaces_the_error),
        {},
        timeout::fast },
      { CASE(a_request_is_released_when_its_collection_id_refresh_cannot_be_dispatched),
        {},
        timeout::fast },
      { CASE(every_request_queued_behind_a_collection_not_found_lookup_is_retried),
        {},
        timeout::fast },
      { CASE(empty_scope_name_uses_the_default_scope_cache_entry), {}, timeout::fast },
      { CASE(empty_collection_name_uses_the_default_collection_cache_entry), {}, timeout::fast },
      { CASE(default_collection_with_one_empty_name_dispatches_directly), {}, timeout::fast },
      { CASE(empty_scope_and_collection_names_bypass_cache_without_mutation), {}, timeout::fast },
      { CASE(a_dispatch_racing_with_collection_id_invalidation_never_assigns_a_sentinel_id),
        {},
        timeout::slow },
      { CASE(a_refresh_drain_racing_with_collection_id_invalidation_never_assigns_a_sentinel_id),
        {},
        timeout::slow },
      { CASE(an_invalidation_before_the_drain_does_not_reach_drained_requests), {}, timeout::fast },
      { CASE(a_retry_after_unknown_collection_resolves_a_new_id), {}, timeout::fast },
      { CASE(drained_request_is_completed_when_direct_re_queue_fails), {}, timeout::fast },
      { CASE(drained_request_is_completed_when_assign_collection_id_fails), {}, timeout::fast },
      { CASE(every_drained_request_is_completed_with_its_own_error), {}, timeout::fast },
      { CASE(unknown_collection_retry_honours_request_retry_strategy), {}, timeout::fast },
      { CASE(declined_unknown_collection_resets_cached_collection_id), {}, timeout::fast },
      { CASE(stale_unknown_collection_preserves_newer_cached_id), {}, timeout::fast },
      { CASE(cancelled_request_cancels_huge_backoff_timer_and_preserves_cache), {}, timeout::fast },
      { CASE(concurrent_upsert_and_synchronous_dispatch_failure_do_not_deadlock),
        {},
        timeout::slow },
      { CASE(cluster_close_cancels_armed_unknown_collection_retry_timers), {}, timeout::fast },
      { CASE(close_bucket_cancels_unknown_collection_retry_without_reopening_bucket),
        {},
        timeout::fast },
      { CASE(component_created_on_closed_cluster_is_closed_immediately), {}, timeout::fast },
    },
  };
}

} // namespace couchbase::test
