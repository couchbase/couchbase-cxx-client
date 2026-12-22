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
#include "core/mcbp/big_endian.hxx"
#include "core/mcbp/queue_request.hxx"
#include "core/mcbp/queue_response.hxx"

#include <couchbase/collection.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/scope.hxx>

#include <asio/io_context.hpp>

#include <cstdint>
#include <memory>
#include <string>
#include <utility>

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
make_component(asio::io_context& io, const couchbase::core::cluster& cluster)
  -> couchbase::core::collections_component
{
  return { io,
           couchbase::core::dispatcher{ "a-bucket", couchbase::core::core_sdk_shim{ cluster } },
           couchbase::core::collections_component_options{ 1024, nullptr } };
}

void
a_collection_id_refresh_that_cannot_be_dispatched_surfaces_the_error([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto cluster = make_closed_cluster(io);
  auto component = make_component(io, cluster);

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
  auto cluster = make_closed_cluster(io);
  auto component = make_component(io, cluster);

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
    auto cluster = make_closed_cluster(io);
    auto component = make_component(io, cluster);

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
  auto cluster = make_closed_cluster(io);
  auto component = make_component(io, cluster);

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
  auto cluster = make_closed_cluster(io);
  auto component = make_component(io, cluster);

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
  auto cluster = make_closed_cluster(io);
  auto component = make_component(io, cluster);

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
  auto cluster = make_closed_cluster(io);
  auto component = make_component(io, cluster);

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
  assert_false(request->on_unknown_collection_(), "no-collection requests are not retried");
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
    },
  };
}

} // namespace couchbase::test
