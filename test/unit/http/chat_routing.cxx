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

#include "framework/context.hxx"
#include "framework/test_registry.hxx"

#include "framework/errors.hxx"

#include "core/app_telemetry_meter.hxx"
#include "core/cluster.hxx"
#include "core/cluster_label_listener.hxx"
#include "core/cluster_options.hxx"
#include "core/conversational_query/routing.hxx"
#include "core/core_sdk_shim.hxx"
#include "core/free_form_http_request.hxx"
#include "core/http_component.hxx"
#include "core/io/http_session_manager.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/pending_operation.hxx"
#include "core/service_type.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/movable_function.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/read_until.hpp>
#include <asio/steady_timer.hpp>
#include <asio/streambuf.hpp>
#include <asio/write.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
namespace cq = couchbase::core::conversational_query;
using cq::chat_operation;
using config_t = couchbase::core::topology::configuration;
using couchbase::core::io::http_session;
using couchbase::core::io::http_session_manager;
using owner_t = std::optional<std::string>;

constexpr auto query = couchbase::core::service_type::query;
constexpr std::array owner_operations{ chat_operation::ask,
                                       chat_operation::pause,
                                       chat_operation::end };
constexpr std::array all_operations{ chat_operation::begin,
                                     chat_operation::ask,
                                     chat_operation::pause,
                                     chat_operation::resume,
                                     chat_operation::end };

auto
query_node(std::string uuid, std::string host, std::uint16_t port) -> config_t::node
{
  config_t::node node{};
  node.hostname = std::move(host);
  node.node_uuid = std::move(uuid);
  if (port != 0) {
    node.services_plain.query = port;
  }
  return node;
}

auto
chat_config(std::vector<config_t::node> nodes, bool capable = true) -> config_t
{
  static std::atomic<std::int64_t> next_rev{ 1 };
  config_t config{};
  config.rev = next_rev.fetch_add(1, std::memory_order_relaxed);
  config.nodes = std::move(nodes);
  if (capable) {
    config.capabilities.cluster.insert(
      couchbase::core::cluster_capability::n1ql_conversational_query);
  }
  return config;
}

auto
three_nodes() -> config_t
{
  return chat_config({
    query_node("uuid-a", "10.0.0.1", 8093),
    query_node("uuid-b", "10.0.0.2", 8093),
    query_node("uuid-c", "10.0.0.3", 8093),
  });
}

auto
plan(const config_t& config,
     chat_operation op,
     const owner_t& owner,
     std::size_t seed = 0,
     const std::string& network = "default",
     bool tls = false) -> cq::chat_route
{
  return cq::plan_chat_route(config, network, tls, op, owner, seed);
}

void
assert_routed(const cq::chat_route& route, const std::string& uuid, std::string_view message)
{
  assert_success(route.ec, message);
  assert_eq(route.node_uuid, uuid, message);
}

void
assert_refused(const cq::chat_route& route, std::error_code expected, std::string_view message)
{
  assert_error(route.ec, expected, message);
  assert_true(route.node_uuid.empty(), message);
}

// Rule 1.
void
capability_absent_is_feature_not_available([[maybe_unused]] context& ctx)
{
  auto config = three_nodes();
  config.capabilities.cluster.clear();
  for (auto op : all_operations) {
    assert_refused(plan(config, op, "uuid-b"),
                   errc::common::feature_not_available,
                   "a configuration without n1ql_conversational_query refuses every operation");
  }
}

// Rule 2.
void
shared_query_endpoint_is_feature_not_available([[maybe_unused]] context& ctx)
{
  const auto shared = chat_config({
    query_node("uuid-a", "pl.example", 8093),
    query_node("uuid-b", "pl.example", 8093),
  });
  for (auto op : all_operations) {
    assert_refused(plan(shared, op, "uuid-a"),
                   errc::common::feature_not_available,
                   "two node UUIDs behind one Query endpoint refuse every operation");
  }

  const auto shared_with_unnamed = chat_config({
    query_node("uuid-a", "pl.example", 8093),
    query_node("", "pl.example", 8093),
  });
  for (auto op : all_operations) {
    assert_refused(plan(shared_with_unnamed, op, "uuid-a"),
                   errc::common::feature_not_available,
                   "a node without a UUID behind the same endpoint refuses every operation");
  }

  const auto distinct_ports = chat_config({
    query_node("uuid-a", "pl.example", 8093),
    query_node("uuid-b", "pl.example", 8094),
  });
  assert_routed(plan(distinct_ports, chat_operation::ask, "uuid-b"),
                "uuid-b",
                "one host with a distinct Query port per node is not Private Link");
}

// Rule 3.
void
unset_or_unknown_owner_is_currently_unavailable([[maybe_unused]] context& ctx)
{
  const auto config = three_nodes();
  for (auto op : owner_operations) {
    for (const auto& owner : { owner_t{}, owner_t{ "" }, owner_t{ "uuid-z" } }) {
      assert_refused(plan(config, op, owner),
                     errc::query::conversational_chat_currently_unavailable,
                     "ask, pause and end without a resolvable owner fail locally");
    }
  }
}

// Rule 4.
void
resolvable_owner_is_the_route([[maybe_unused]] context& ctx)
{
  const auto config = three_nodes();
  for (auto op : owner_operations) {
    for (std::size_t seed = 0; seed < 3; ++seed) {
      assert_routed(
        plan(config, op, "uuid-b", seed), "uuid-b", "ask, pause and end go to the owner");
    }
  }
}

// Rule 5.
void
begin_and_unowned_resume_select_by_seed([[maybe_unused]] context& ctx)
{
  const auto config = three_nodes();
  assert_routed(plan(config, chat_operation::begin, {}, 0), "uuid-a", "seed 0 selects the first");
  assert_routed(plan(config, chat_operation::begin, {}, 1), "uuid-b", "seed 1 selects the second");
  assert_routed(plan(config, chat_operation::begin, {}, 2), "uuid-c", "seed 2 selects the third");
  assert_routed(
    plan(config, chat_operation::begin, {}, 4), "uuid-b", "the seed is reduced modulo three");
  assert_routed(plan(config, chat_operation::begin, "uuid-c", 0),
                "uuid-a",
                "begin selects by seed even with an owner");
  assert_routed(plan(config, chat_operation::resume, {}, 1),
                "uuid-b",
                "resume without an owner selects by seed");
  assert_routed(plan(config, chat_operation::resume, "uuid-z", 2),
                "uuid-c",
                "resume with an unknown owner selects by seed");

  const auto no_query = chat_config({ query_node("uuid-a", "10.0.0.1", 0) });
  assert_refused(plan(no_query, chat_operation::begin, {}),
                 errc::common::service_not_available,
                 "begin with no Query endpoint has nowhere to go");
}

// Rule 6.
void
resume_prefers_a_resolvable_owner([[maybe_unused]] context& ctx)
{
  const auto config = three_nodes();
  for (std::size_t seed = 0; seed < 3; ++seed) {
    assert_routed(plan(config, chat_operation::resume, "uuid-c", seed),
                  "uuid-c",
                  "resume goes to a resolvable owner whatever the seed");
  }
}

void
before_first_configuration_routes_nowhere([[maybe_unused]] context& ctx)
{
  const config_t empty{};
  for (auto op : all_operations) {
    assert_routed(plan(empty, op, "uuid-a"),
                  "",
                  "before the first configuration the route is empty and carries no error");
  }
}

void
capability_absent_beats_missing_owner([[maybe_unused]] context& ctx)
{
  auto config = three_nodes();
  config.capabilities.cluster.clear();
  assert_refused(plan(config, chat_operation::ask, {}),
                 errc::common::feature_not_available,
                 "a missing capability is reported in preference to a missing owner");
}

void
node_without_uuid_is_never_selected([[maybe_unused]] context& ctx)
{
  const auto config = chat_config({
    query_node("", "10.0.0.1", 8093),
    query_node("uuid-b", "10.0.0.2", 8093),
  });
  for (std::size_t seed = 0; seed < 4; ++seed) {
    assert_routed(plan(config, chat_operation::begin, {}, seed),
                  "uuid-b",
                  "only a node with a UUID is a candidate");
  }
}

void
node_without_query_endpoint_is_unresolvable([[maybe_unused]] context& ctx)
{
  const auto config = chat_config({
    query_node("uuid-a", "10.0.0.1", 0),
    query_node("uuid-b", "10.0.0.2", 8093),
  });
  assert_refused(plan(config, chat_operation::ask, "uuid-a"),
                 errc::query::conversational_chat_currently_unavailable,
                 "an owner without a Query endpoint is unresolvable");
  assert_routed(plan(config, chat_operation::resume, "uuid-a", 0),
                "uuid-b",
                "resume to an unresolvable owner selects a node with a Query endpoint");
  assert_refused(plan(config, chat_operation::ask, "uuid-b", 0, "default", true),
                 errc::query::conversational_chat_currently_unavailable,
                 "a plain-only Query port is not an endpoint under TLS");
}

void
alternate_network_endpoint_is_used([[maybe_unused]] context& ctx)
{
  auto a = query_node("uuid-a", "10.0.0.1", 0);
  a.alt["external"] = config_t::alternate_address{ "external", "a.example", {}, {} };
  a.alt["external"].services_plain.query = 31001;
  auto b = query_node("uuid-b", "10.0.0.2", 8093);
  b.alt["external"] = config_t::alternate_address{ "external", "a.example", {}, {} };
  b.alt["external"].services_plain.query = 31001;
  const auto config = chat_config({ a, b });

  assert_refused(plan(config, chat_operation::ask, "uuid-a"),
                 errc::query::conversational_chat_currently_unavailable,
                 "on the default network uuid-a has no Query endpoint");
  assert_refused(plan(config, chat_operation::ask, "uuid-a", 0, "external"),
                 errc::common::feature_not_available,
                 "on the external network both nodes share a.example:31001");

  b.alt["external"].services_plain.query = 31002;
  assert_routed(plan(chat_config({ a, b }), chat_operation::ask, "uuid-a", 0, "external"),
                "uuid-a",
                "on the external network uuid-a resolves through its alternate address");
}

// A Query node on loopback. Each request gets an empty 200. Without `keep_alive` the connection is
// then closed, so each request opens a connection and `accepted` counts the requests the node
// received; with it the connection serves the next request.
struct fake_query_node {
  explicit fake_query_node(asio::io_context& io)
    : acceptor{ io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 } }
    , port{ acceptor.local_endpoint().port() }
  {
    accept();
  }

  void accept()
  {
    auto socket = std::make_shared<asio::ip::tcp::socket>(acceptor.get_executor());
    acceptor.async_accept(*socket, [this, socket](std::error_code ec) {
      if (ec) {
        return;
      }
      ++accepted;
      serve(socket);
      accept();
    });
  }

  // Requests are bodyless GETs, so the header terminator ends each one.
  void serve(const std::shared_ptr<asio::ip::tcp::socket>& socket,
             const std::shared_ptr<asio::streambuf>& buffer = std::make_shared<asio::streambuf>())
  {
    asio::async_read_until(
      *socket, *buffer, "\r\n\r\n", [this, socket, buffer](std::error_code read_ec, std::size_t n) {
        if (read_ec) {
          return;
        }
        buffer->consume(n);
        static const std::string close_response =
          "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        static const std::string keep_alive_response =
          "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n";
        asio::async_write(*socket,
                          asio::buffer(keep_alive ? keep_alive_response : close_response),
                          [this, socket, buffer](std::error_code write_ec, std::size_t) {
                            if (keep_alive && !write_ec) {
                              return serve(socket, buffer);
                            }
                            std::error_code ignored;
                            socket->shutdown(asio::ip::tcp::socket::shutdown_both, ignored);
                          });
      });
  }

  void close()
  {
    std::error_code ignored;
    acceptor.close(ignored);
  }

  asio::ip::tcp::acceptor acceptor;
  std::uint16_t port;
  std::size_t accepted{};
  bool keep_alive{ false };
};

using done_handler = couchbase::core::utils::movable_function<void(std::error_code)>;

// Two loopback Query nodes, uuid-a and uuid-b, behind the session manager of a cluster that is
// never opened, so that http_component dispatches through the same manager.
struct two_nodes {
  two_nodes()
  {
    options.enable_tls = false;
    options.network = "default";
    manager = cluster.http_session_manager().second;
    auto labels = std::make_shared<couchbase::core::cluster_label_listener>();
    manager->set_tracer(couchbase::core::tracing::tracer_wrapper::create(
      std::make_shared<couchbase::core::tracing::noop_tracer>(), labels));
    manager->set_meter(couchbase::core::metrics::meter_wrapper::create(
      std::make_shared<couchbase::core::metrics::noop_meter>(), labels));
    manager->set_app_telemetry_meter(std::make_shared<couchbase::core::app_telemetry_meter>());
    // next_node() starts at uuid-a: set_configuration() with one node leaves the index at zero,
    // and update_config() keeps it.
    manager->set_configuration(config(/* with_b */ false), options);
    manager->update_config(config());
  }

  [[nodiscard]] auto config(bool with_b = true) const -> config_t
  {
    std::vector<config_t::node> nodes{ query_node("uuid-a", "127.0.0.1", a.port) };
    if (with_b) {
      nodes.push_back(query_node("uuid-b", "127.0.0.1", b.port));
    }
    return chat_config(std::move(nodes));
  }

  // uuid-a and uuid-b, and uuid-c behind uuid-b's Query endpoint.
  [[nodiscard]] auto config_with_shared_owner_endpoint(std::string sharer = "uuid-c") const
    -> config_t
  {
    auto shared = config();
    shared.nodes.push_back(query_node(std::move(sharer), "127.0.0.1", b.port));
    return shared;
  }

  // A route planned as the conversational query component plans it, from the manager's
  // configuration.
  [[nodiscard]] auto route(chat_operation op, const owner_t& owner) const -> cq::chat_route
  {
    const auto snapshot = manager->configuration();
    return cq::plan_chat_route(
      snapshot.config, snapshot.network, snapshot.enable_tls, op, owner, /* selection_seed */ 0);
  }

  // One request, dispatched as http_component dispatches a free-form request: check out by UUID
  // when pinned, otherwise by the manager's own choice, then connect with the same pin.
  void send(const std::string& node_uuid, done_handler done)
  {
    auto [ec, session] = node_uuid.empty() ? manager->check_out(query, {})
                                           : manager->check_out_by_node_uuid(query, node_uuid);
    if (ec) {
      return done(ec);
    }
    // A request asks to keep its connection only when a node would keep it.
    auto write = [m = manager, keep_alive = a.keep_alive || b.keep_alive, done = std::move(done)](
                   std::error_code connect_ec, std::shared_ptr<http_session> connected) mutable {
      if (connect_ec) {
        return done(connect_ec);
      }
      couchbase::core::io::http_request request{};
      request.type = query;
      request.method = "GET";
      request.path = "/";
      if (keep_alive) {
        request.headers["connection"] = "keep-alive";
      }
      connected->write_and_subscribe(
        request,
        [m, done = std::move(done), connected](std::error_code response_ec,
                                               couchbase::core::io::http_response&&) {
          m->check_in(query, connected);
          done(response_ec);
        });
    };
    if (session->is_connected()) {
      return write({}, session);
    }
    manager->connect_then_send_pending_op(
      session, node_uuid, std::chrono::steady_clock::now() + request_deadline, std::move(write));
  }

  // Sends `count` requests one after another and records the first error.
  void send_sequentially(const std::string& node_uuid, std::size_t count, done_handler done)
  {
    if (count == 0) {
      return done({});
    }
    send(node_uuid, [this, node_uuid, count, done = std::move(done)](std::error_code ec) mutable {
      if (ec) {
        return done(ec);
      }
      send_sequentially(node_uuid, count - 1, std::move(done));
    });
  }

  // One request through http_component, pinned to `node_uuid`, buffered or streamed. The
  // operation is kept until the case ends.
  void dispatch(const std::string& node_uuid,
                bool streamed,
                std::function<void(std::error_code)> done)
  {
    couchbase::core::http_request request{};
    request.service = query;
    request.method = "GET";
    request.path = "/";
    request.is_read_only = true;
    request.timeout = request_deadline;
    request.internal.target_node_uuid = node_uuid;
    auto dispatched =
      streamed
        ? component.do_http_request(request,
                                    [done](couchbase::core::http_response, std::error_code ec) {
                                      done(ec);
                                    })
        : component.do_http_request_buffered(
            request, [done](couchbase::core::buffered_http_response, std::error_code ec) {
              done(ec);
            });
    if (!dispatched) {
      return done(dispatched.error());
    }
    operations.push_back(*dispatched);
  }

  // Runs `body` on the io_context until it calls finish(), bounded by `budget`.
  void run(const std::function<void()>& body,
           std::chrono::milliseconds budget = scaled_budget(std::chrono::seconds(4)))
  {
    asio::steady_timer bound{ io };
    bound.expires_after(std::min<std::chrono::milliseconds>(budget, std::chrono::hours(1)));
    bound.async_wait([this](std::error_code ec) {
      if (!ec) {
        timed_out = true;
        finish();
      }
    });
    asio::post(io, body);
    io.run();
  }

  // The acceptors stop, and the io_context stops once every session the manager listed has
  // stopped, so no session outlives the case holding the manager.
  void finish()
  {
    a.close();
    b.close();
    manager->close([this]() {
      cluster.close([this]() {
        io.stop();
      });
    });
  }

  asio::io_context io{};
  fake_query_node a{ io };
  fake_query_node b{ io };
  couchbase::core::cluster_options options{};
  couchbase::core::cluster cluster{ io };
  couchbase::core::http_component component{ io, couchbase::core::core_sdk_shim{ cluster } };
  // Declared after the cluster, whose origin it references, so it is released first.
  std::shared_ptr<http_session_manager> manager{};
  std::chrono::milliseconds request_deadline{ scaled_budget(std::chrono::seconds(2)) };
  std::vector<std::shared_ptr<couchbase::core::pending_operation>> operations{};
  bool timed_out{ false };
};

void
pinned_request_reaches_the_owner([[maybe_unused]] context& ctx)
{
  two_nodes f{};
  std::optional<std::error_code> result{};
  cq::chat_route route{};
  f.run([&]() {
    route = f.route(chat_operation::ask, "uuid-b");
    if (route.ec) {
      result = route.ec;
      return f.finish();
    }
    f.send_sequentially(route.node_uuid, 20, [&](std::error_code ec) {
      result = ec;
      f.finish();
    });
  });

  assert_false(f.timed_out, "the requests complete within the case bound");
  assert_routed(route, "uuid-b", "ask routes to its owner");
  assert_true(result.has_value(), "the requests complete");
  assert_success(*result, "every pinned request succeeds");
  assert_eq(f.b.accepted, std::size_t{ 20 }, "uuid-b receives every pinned request");
  assert_eq(f.a.accepted, std::size_t{ 0 }, "uuid-a receives none");
}

void
owner_removed_before_check_out_fails_locally([[maybe_unused]] context& ctx)
{
  two_nodes f{};
  std::optional<std::error_code> result{};
  cq::chat_route route{};
  f.run([&]() {
    route = f.route(chat_operation::ask, "uuid-b");
    f.manager->update_config(f.config(/* with_b */ false));
    f.send(route.node_uuid, [&](std::error_code ec) {
      result = ec;
      f.finish();
    });
  });

  assert_false(f.timed_out, "the request completes within the case bound");
  assert_routed(route, "uuid-b", "the route is planned while uuid-b is in the configuration");
  assert_true(result.has_value(), "the request completes");
  assert_error(*result,
               errc::common::service_not_available,
               "an owner gone from the configuration fails the request locally");
  assert_eq(f.a.accepted + f.b.accepted, std::size_t{ 0 }, "no node receives a connection");
}

// Catches check-out sending to an owner whose endpoint gained a second node UUID after routing,
// which plan_chat_route refuses as a shared endpoint.
void
owner_behind_a_shared_endpoint_at_check_out_fails([[maybe_unused]] context& ctx)
{
  // The second sharer has no UUID yet, as a node does before its UUID reaches the configuration.
  for (const auto* sharer : { "uuid-c", "" }) {
    two_nodes f{};
    std::optional<std::error_code> result{};
    cq::chat_route route{};
    f.run([&]() {
      route = f.route(chat_operation::ask, "uuid-b");
      f.manager->update_config(f.config_with_shared_owner_endpoint(sharer));
      f.send(route.node_uuid, [&](std::error_code ec) {
        result = ec;
        f.finish();
      });
    });

    assert_false(f.timed_out, "the request completes within the case bound");
    assert_routed(route, "uuid-b", "the route is planned before the endpoint is shared");
    assert_true(result.has_value(), "the request completes");
    assert_error(*result,
                 errc::common::feature_not_available,
                 "an owner behind a shared endpoint fails the request locally");
    assert_eq(f.a.accepted + f.b.accepted, std::size_t{ 0 }, "no node receives a connection");
  }
}

// Catches the reconnect re-resolving the owner to an endpoint that a second node UUID now shares.
void
owner_behind_a_shared_endpoint_at_reconnect_fails([[maybe_unused]] context& ctx)
{
  two_nodes f{};
  std::optional<std::error_code> result{};
  f.run([&]() {
    f.b.close();
    f.send("uuid-b", [&](std::error_code ec) {
      result = ec;
      f.finish();
    });
    f.manager->update_config(f.config_with_shared_owner_endpoint());
  });

  assert_false(f.timed_out, "the request completes within the case bound");
  assert_true(result.has_value(), "the request completes");
  assert_error(*result,
               errc::common::feature_not_available,
               "an owner behind a shared endpoint at reconnect fails the request locally");
  assert_eq(f.a.accepted, std::size_t{ 0 }, "uuid-a receives no connection");
}

void
reconnect_after_refused_connect_stays_on_the_owner([[maybe_unused]] context& ctx)
{
  two_nodes f{};
  // The deadline allows at least one reconnect, so the refused connect is retried.
  f.request_deadline = scaled_budget(std::chrono::milliseconds(1200));
  std::optional<std::error_code> result{};
  f.run([&]() {
    f.b.close();
    f.send("uuid-b", [&](std::error_code ec) {
      result = ec;
      f.finish();
    });
  });

  assert_false(f.timed_out, "the request completes within the case bound");
  assert_true(result.has_value(), "the request completes");
  assert_error(*result,
               errc::common::unambiguous_timeout,
               "a pinned request whose owner refuses connections times out");
  assert_eq(f.a.accepted, std::size_t{ 0 }, "uuid-a receives no connection");
}

// A refused connect on an unpinned request moves to the next node. Two consecutive unpinned
// requests start on different nodes, so one of them starts on the refusing uuid-a.
void
unpinned_free_form_request_keeps_round_robin([[maybe_unused]] context& ctx)
{
  two_nodes f{};
  std::optional<std::error_code> result{};
  f.run([&]() {
    f.a.close();
    f.send_sequentially({}, 2, [&](std::error_code ec) {
      result = ec;
      f.finish();
    });
  });

  assert_false(f.timed_out, "the requests complete within the case bound");
  assert_true(result.has_value(), "the requests complete");
  assert_success(*result, "an unpinned request fails over from a refusing node");
  assert_eq(f.b.accepted, std::size_t{ 2 }, "uuid-b serves both requests");
}

// http_component checks out by the request target_node_uuid and passes it to the reconnect. uuid-a
// is listed first and accepts; uuid-b, the owner, refuses every connect.
void
pinned_component_request_does_not_fail_over([[maybe_unused]] context& ctx)
{
  for (const bool streamed : { false, true }) {
    two_nodes f{};
    // The deadline allows at least one reconnect, so a replacement is resolved.
    f.request_deadline = scaled_budget(std::chrono::milliseconds(1200));
    std::optional<std::error_code> result{};
    f.run([&]() {
      f.b.close();
      f.dispatch("uuid-b", streamed, [&](std::error_code ec) {
        result = ec;
        f.finish();
      });
    });

    assert_false(f.timed_out, "the request completes within the case bound");
    assert_true(result.has_value(), "the request completes");
    assert_error(
      *result, errc::common::unambiguous_timeout, "a request pinned to a refusing owner times out");
    assert_eq(f.a.accepted, std::size_t{ 0 }, "uuid-a receives no connection");
  }
}

// The owner refuses the first connect and leaves the configuration before the replacement is
// resolved.
void
owner_removed_during_reconnect_fails_locally([[maybe_unused]] context& ctx)
{
  for (const bool streamed : { false, true }) {
    two_nodes f{};
    std::optional<std::error_code> result{};
    f.run([&]() {
      f.b.close();
      f.dispatch("uuid-b", streamed, [&](std::error_code ec) {
        result = ec;
        f.finish();
      });
      f.manager->update_config(f.config(/* with_b */ false));
    });

    assert_false(f.timed_out, "the request completes within the case bound");
    assert_true(result.has_value(), "the request completes");
    assert_error(*result,
                 errc::common::service_not_available,
                 "an owner gone from the configuration at reconnect fails the request locally");
    assert_eq(f.a.accepted, std::size_t{ 0 }, "uuid-a receives no connection");
  }
}

// Catches a check-out failure on the buffered path dropping the callback, which then never runs.
void
owner_removed_before_component_check_out_fails_locally([[maybe_unused]] context& ctx)
{
  for (const bool streamed : { false, true }) {
    two_nodes f{};
    std::optional<std::error_code> result{};
    f.run([&]() {
      f.manager->update_config(f.config(/* with_b */ false));
      f.dispatch("uuid-b", streamed, [&](std::error_code ec) {
        result = ec;
        f.finish();
      });
    });

    assert_false(f.timed_out, "the request completes within the case bound");
    assert_true(result.has_value(), "the request completes");
    assert_error(*result,
                 errc::common::service_not_available,
                 "an owner gone from the configuration at check-out fails the request locally");
    assert_eq(f.a.accepted + f.b.accepted, std::size_t{ 0 }, "no node receives a connection");
  }
}

// Catches check-out reusing an idle session by address after the address passed to another node
// UUID in a configuration that never dropped it.
void
reassigned_endpoint_does_not_reuse_the_previous_node_session([[maybe_unused]] context& ctx)
{
  two_nodes f{};
  f.a.keep_alive = true;
  std::optional<std::error_code> result{};
  f.run([&]() {
    f.send("uuid-a", [&](std::error_code ec) {
      if (ec) {
        result = ec;
        return f.finish();
      }
      f.manager->update_config(chat_config({ query_node("uuid-c", "127.0.0.1", f.a.port),
                                             query_node("uuid-b", "127.0.0.1", f.b.port) }));
      f.send("uuid-c", [&](std::error_code send_ec) {
        result = send_ec;
        f.finish();
      });
    });
  });

  assert_false(f.timed_out, "the requests complete within the case bound");
  assert_true(result.has_value(), "the requests complete");
  assert_success(*result, "both requests succeed");
  assert_eq(f.a.accepted,
            std::size_t{ 2 },
            "uuid-c gets its own connection, not the one pooled for uuid-a");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(capability_absent_is_feature_not_available) },
      { CASE(shared_query_endpoint_is_feature_not_available) },
      { CASE(unset_or_unknown_owner_is_currently_unavailable) },
      { CASE(resolvable_owner_is_the_route) },
      { CASE(begin_and_unowned_resume_select_by_seed) },
      { CASE(resume_prefers_a_resolvable_owner) },
      { CASE(before_first_configuration_routes_nowhere) },
      { CASE(capability_absent_beats_missing_owner) },
      { CASE(node_without_uuid_is_never_selected) },
      { CASE(node_without_query_endpoint_is_unresolvable) },
      { CASE(alternate_network_endpoint_is_used) },
      // Loopback connects; each case bounds its own run.
      { CASE(pinned_request_reaches_the_owner), {}, timeout::network },
      { CASE(owner_removed_before_check_out_fails_locally), {}, timeout::network },
      { CASE(owner_behind_a_shared_endpoint_at_check_out_fails), {}, timeout::network },
      { CASE(owner_behind_a_shared_endpoint_at_reconnect_fails), {}, timeout::network },
      { CASE(reconnect_after_refused_connect_stays_on_the_owner), {}, timeout::network },
      { CASE(unpinned_free_form_request_keeps_round_robin), {}, timeout::network },
      // Two fixtures per case, each bounding its own run.
      { CASE(pinned_component_request_does_not_fail_over), {}, timeout::slow },
      { CASE(owner_removed_during_reconnect_fails_locally), {}, timeout::slow },
      { CASE(owner_removed_before_component_check_out_fails_locally), {}, timeout::network },
      { CASE(reassigned_endpoint_does_not_reuse_the_previous_node_session), {}, timeout::network },
    },
  };
}

} // namespace couchbase::test
