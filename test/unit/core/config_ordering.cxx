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

#include "core/app_telemetry_meter.hxx"
#include "core/app_telemetry_reporter.hxx"
#include "core/bucket.hxx"
#include "core/bucket_unit_test_api.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_label_listener.hxx"
#include "core/cluster_options.hxx"
#include "core/io/http_session_manager.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/operations/document_query.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
#include "core/service_type.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/steady_timer.hpp>
#include <asio/write.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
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
using couchbase::core::cluster_capability;
using couchbase::core::topology::configuration;

auto
make_http_config(std::optional<std::int64_t> epoch,
                 std::optional<std::int64_t> rev,
                 std::uint16_t query_port,
                 bool with_replica_and_enhanced_prep,
                 bool force = false) -> configuration
{
  configuration cfg{};
  cfg.epoch = epoch;
  cfg.rev = rev;
  cfg.force = force;
  configuration::node node{};
  node.hostname = "127.0.0.1";
  node.node_uuid = "node-1";
  node.services_plain.query = query_port;
  cfg.nodes.push_back(std::move(node));
  if (with_replica_and_enhanced_prep) {
    cfg.capabilities.cluster.insert(cluster_capability::n1ql_read_from_replica);
    cfg.capabilities.cluster.insert(cluster_capability::n1ql_enhanced_prepared_statements);
  }
  return cfg;
}

auto
make_manager(asio::io_context& io,
             couchbase::core::tls_context_provider& tls,
             couchbase::core::origin& origin)
  -> std::shared_ptr<couchbase::core::io::http_session_manager>
{
  auto manager =
    std::make_shared<couchbase::core::io::http_session_manager>("client-id", io, tls, origin);
  auto labels = std::make_shared<couchbase::core::cluster_label_listener>();
  manager->set_tracer(couchbase::core::tracing::tracer_wrapper::create(
    std::make_shared<couchbase::core::tracing::noop_tracer>(), labels));
  manager->set_meter(couchbase::core::metrics::meter_wrapper::create(
    std::make_shared<couchbase::core::metrics::noop_meter>(), labels));
  manager->set_app_telemetry_meter(std::make_shared<couchbase::core::app_telemetry_meter>());
  return manager;
}

void
http_session_manager_orders_configs_by_epoch_and_rev([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_credentials creds{};
  creds.username = "user";
  creds.password = "pass";
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.network = "default";
  couchbase::core::origin origin{ creds, "127.0.0.1", 8093, options };

  auto manager = make_manager(io, tls, origin);
  manager->set_configuration(make_http_config(1, 10, 8093, true), options);
  assert_true(manager->configuration_capabilities().supports_read_from_replica(),
              "initial config capabilities are active");

  // Older rev, equal rev, and older epoch with higher rev must all be ignored.
  manager->update_config(make_http_config(1, 9, 8094, false));
  manager->update_config(make_http_config(1, 10, 8094, false));
  manager->update_config(make_http_config(0, 99, 8094, false));

  assert_true(manager->configuration_capabilities().supports_read_from_replica(),
              "older and equal revisions do not erase capabilities");
  assert_eq(manager->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 8093 },
            "older and equal revisions leave endpoints unchanged");

  // Newer rev applies.
  manager->update_config(make_http_config(1, 11, 8095, false));
  assert_false(manager->configuration_capabilities().supports_read_from_replica(),
               "newer revision updates capabilities");
  assert_eq(manager->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 8095 },
            "newer revision updates endpoints");

  // Newer epoch with lower rev applies.
  manager->update_config(make_http_config(2, 1, 8096, true));
  assert_true(manager->configuration_capabilities().supports_read_from_replica(),
              "higher epoch wins over higher rev in older epoch");
  assert_eq(manager->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 8096 },
            "higher epoch updates endpoints");

  // Forced config with lower (epoch, rev) replaces state.
  manager->update_config(make_http_config(1, 1, 8097, false, /* force */ true));
  assert_false(manager->configuration_capabilities().supports_read_from_replica(),
               "forced config replaces capabilities");
  assert_eq(manager->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 8097 },
            "forced config replaces endpoints");

  manager->close();
}

void
reused_idle_http_session_sees_updated_cluster_capabilities([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  asio::ip::tcp::acceptor acceptor{
    io, asio::ip::tcp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 }
  };
  const auto port = acceptor.local_endpoint().port();

  asio::ip::tcp::socket server{ io };
  auto rbuf = std::make_shared<std::array<char, 4096>>();
  acceptor.async_accept(server, [&](std::error_code accept_ec) {
    if (accept_ec) {
      return;
    }
    server.async_read_some(asio::buffer(*rbuf), [&](std::error_code read_ec, std::size_t) {
      if (read_ec) {
        return;
      }
      auto resp = std::make_shared<std::string>(
        "HTTP/1.1 200 OK\r\nConnection: keep-alive\r\nContent-Length: 2\r\n\r\n{}");
      asio::async_write(server, asio::buffer(*resp), [resp](std::error_code, std::size_t) {
      });
    });
  });

  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_credentials creds{};
  creds.username = "user";
  creds.password = "pass";
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.network = "default";
  options.idle_http_connection_timeout = std::chrono::seconds(30);
  couchbase::core::origin origin{ creds, "127.0.0.1", port, options };

  auto manager = make_manager(io, tls, origin);
  manager->set_configuration(make_http_config(1, 1, port, false), options);

  auto checkout1 = manager->check_out(couchbase::core::service_type::query, {});
  assert_success(checkout1.first, "initial checkout succeeds");
  auto session1 = std::move(checkout1.second);
  const auto session1_id = session1->id();

  std::atomic_bool first_response{ false };
  auto ping_req = std::make_shared<couchbase::core::io::http_request>();
  ping_req->type = couchbase::core::service_type::query;
  ping_req->method = "GET";
  ping_req->path = "/admin/ping";
  ping_req->headers["connection"] = "keep-alive";
  session1->connect([&, ping_req]() {
    session1->write_and_subscribe(
      *ping_req, [&, ping_req](std::error_code resp_ec, couchbase::core::io::http_response&&) {
        assert_success(resp_ec, "initial keep-alive HTTP request succeeds");
        first_response = true;
        io.stop();
      });
  });

  asio::steady_timer deadline{ io };
  deadline.expires_after(std::chrono::seconds(2));
  deadline.async_wait([&](std::error_code ec) {
    if (!ec) {
      io.stop();
    }
  });
  io.run();
  deadline.cancel();
  assert_true(first_response.load(), "loopback HTTP session completed keep-alive exchange");

  // Before the capability update, use_replica is rejected on this session.
  {
    couchbase::core::operations::query_request req{};
    req.statement = "SELECT 1";
    req.use_replica = true;
    couchbase::core::io::http_request encoded{};
    assert_error(req.encode_to(encoded, session1->http_context()),
                 couchbase::errc::common::feature_not_available);
  }

  // Park the session as idle, then apply a newer config that enables both query capabilities.
  manager->check_in(couchbase::core::service_type::query, session1);
  session1.reset();

  manager->update_config(make_http_config(1, 2, port, true));
  // An older config arriving later must not revert the capabilities.
  manager->update_config(make_http_config(1, 1, port, false));

  // Checking out again must reuse the idle session and observe the new capabilities.
  auto [ec2, session2] = manager->check_out(couchbase::core::service_type::query, {});
  assert_success(ec2, "second checkout succeeds");
  assert_eq(session2->id(), session1_id, "idle session is reused");

  {
    couchbase::core::operations::query_request req{};
    req.statement = "SELECT 1";
    req.use_replica = true;
    req.adhoc = false;
    couchbase::core::io::http_request encoded{};
    assert_success(req.encode_to(encoded, session2->http_context()),
                   "reused idle session observes read_from_replica capability");
    assert_true(encoded.body.find("\"auto_execute\":true") != std::string::npos,
                "reused idle session observes enhanced_prepared_statements capability");
  }

  manager->close();
  io.restart();
  io.run();
}

void
concurrent_http_config_updates_and_query_encoding_are_race_free([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_credentials creds{};
  creds.username = "user";
  creds.password = "pass";
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.network = "default";
  couchbase::core::origin origin{ creds, "127.0.0.1", 8093, options };

  auto manager = make_manager(io, tls, origin);
  manager->set_configuration(make_http_config(1, 1, 8093, false), options);

  auto checkout = manager->check_out(couchbase::core::service_type::query, {});
  assert_success(checkout.first, "checkout succeeds");
  auto session = std::move(checkout.second);

  constexpr int reader_count = 4;
  constexpr int total_threads = reader_count + 1;
  std::atomic<int> arrived{ 0 };
  std::atomic<bool> done{ false };
  std::atomic<std::size_t> unexpected_errors{ 0 };
  std::atomic<std::size_t> total_reads{ 0 };

  std::vector<std::thread> threads;
  threads.reserve(total_threads);

  threads.emplace_back([&]() {
    arrived.fetch_add(1, std::memory_order_acq_rel);
    while (arrived.load(std::memory_order_acquire) < total_threads) {
      std::this_thread::yield();
    }
    for (std::int64_t rev = 2; rev <= 200; ++rev) {
      manager->update_config(make_http_config(1, rev, 8093, (rev % 2) == 0));
    }
    done.store(true, std::memory_order_release);
  });

  constexpr std::size_t min_reads_per_reader = 50;
  for (int r = 0; r < reader_count; ++r) {
    threads.emplace_back([&]() {
      arrived.fetch_add(1, std::memory_order_acq_rel);
      while (arrived.load(std::memory_order_acquire) < total_threads) {
        std::this_thread::yield();
      }
      std::size_t reads{ 0 };
      while (!done.load(std::memory_order_acquire) || reads < min_reads_per_reader) {
        couchbase::core::operations::query_request req{};
        req.statement = "SELECT 1";
        req.use_replica = true;
        couchbase::core::io::http_request encoded{};
        const auto encode_ec = req.encode_to(encoded, session->http_context());
        if (encode_ec && encode_ec != couchbase::errc::common::feature_not_available) {
          unexpected_errors.fetch_add(1, std::memory_order_acq_rel);
        }
        ++reads;
        std::this_thread::yield();
      }
      total_reads.fetch_add(reads, std::memory_order_acq_rel);
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  assert_eq(unexpected_errors.load(std::memory_order_acquire),
            std::size_t{ 0 },
            "query encoding either succeeds or reports feature_not_available");
  assert_true(total_reads.load(std::memory_order_acquire) >=
                static_cast<std::size_t>(reader_count) * min_reads_per_reader,
              "every reader executed its bounded query-encoding workload");

  manager->close();
  io.run();
}

void
cluster_label_listener_orders_configs_by_epoch_and_rev([[maybe_unused]] context& ctx)
{
  couchbase::core::cluster_label_listener listener{};

  auto make_cfg = [](std::int64_t epoch,
                     std::int64_t rev,
                     std::string name,
                     std::string uuid,
                     bool force = false) {
    configuration cfg{};
    cfg.epoch = epoch;
    cfg.rev = rev;
    cfg.force = force;
    cfg.cluster_name = std::move(name);
    cfg.cluster_uuid = std::move(uuid);
    return cfg;
  };

  listener.update_config(make_cfg(1, 10, "cluster-a", "uuid-a"));
  auto labels = listener.cluster_labels();
  assert_eq(labels.cluster_name.value_or(""), std::string{ "cluster-a" }, "initial name set");
  assert_eq(labels.cluster_uuid.value_or(""), std::string{ "uuid-a" }, "initial uuid set");

  // Older rev, equal rev, and older epoch must be ignored.
  listener.update_config(make_cfg(1, 9, "stale-name", "stale-uuid"));
  listener.update_config(make_cfg(1, 10, "same-name", "same-uuid"));
  listener.update_config(make_cfg(0, 99, "old-epoch-name", "old-epoch-uuid"));
  labels = listener.cluster_labels();
  assert_eq(labels.cluster_name.value_or(""),
            std::string{ "cluster-a" },
            "older and equal configs leave cluster_name unchanged");
  assert_eq(labels.cluster_uuid.value_or(""),
            std::string{ "uuid-a" },
            "older and equal configs leave cluster_uuid unchanged");

  // Newer revision applies.
  listener.update_config(make_cfg(1, 11, "cluster-b", "uuid-b"));
  labels = listener.cluster_labels();
  assert_eq(labels.cluster_name.value_or(""), std::string{ "cluster-b" }, "newer rev updates name");
  assert_eq(labels.cluster_uuid.value_or(""), std::string{ "uuid-b" }, "newer rev updates uuid");

  // Forced config with lower (epoch, rev) applies.
  listener.update_config(make_cfg(1, 1, "cluster-c", "uuid-c", /* force */ true));
  labels = listener.cluster_labels();
  assert_eq(
    labels.cluster_name.value_or(""), std::string{ "cluster-c" }, "forced config updates name");
  assert_eq(
    labels.cluster_uuid.value_or(""), std::string{ "uuid-c" }, "forced config updates uuid");
}

void
app_telemetry_reporter_orders_configs_by_epoch_and_rev([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_credentials creds{};
  creds.username = "user";
  creds.password = "pass";
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.network = "default";
  options.enable_app_telemetry = true;
  couchbase::core::origin origin{ creds, "127.0.0.1", 11210, options };

  auto meter = std::make_shared<couchbase::core::app_telemetry_meter>();
  couchbase::core::app_telemetry_reporter reporter{ meter, origin, io, tls };

  auto make_telemetry_cfg =
    [](std::int64_t epoch, std::int64_t rev, std::optional<std::string> path, bool force = false) {
      configuration cfg{};
      cfg.epoch = epoch;
      cfg.rev = rev;
      cfg.force = force;
      configuration::node node{};
      node.hostname = "127.0.0.1";
      node.node_uuid = "node-1";
      node.services_plain.management = 18091;
      node.app_telemetry_path = std::move(path);
      cfg.nodes.push_back(std::move(node));
      return cfg;
    };

  auto collect_report = [&meter]() {
    std::vector<std::byte> out{};
    meter->generate_report(out);
    return out;
  };

  // Newer config with a telemetry path enables the meter.
  reporter.update_config(make_telemetry_cfg(1, 10, "/_p/appTelemetry"));
  meter->value_recorder("node-1", "default")
    ->update_counter(couchbase::core::app_telemetry_counter::kv_r_total);
  assert_false(collect_report().empty(), "meter records metrics when telemetry path is present");

  // Older config without a telemetry path must not disable the meter.
  reporter.update_config(make_telemetry_cfg(1, 5, std::nullopt));
  meter->value_recorder("node-1", "default")
    ->update_counter(couchbase::core::app_telemetry_counter::kv_r_total);
  assert_false(collect_report().empty(),
               "older config without telemetry path does not disable meter");

  // Newer config without a telemetry path disables the meter.
  reporter.update_config(make_telemetry_cfg(1, 11, std::nullopt));
  meter->value_recorder("node-1", "default")
    ->update_counter(couchbase::core::app_telemetry_counter::kv_r_total);
  assert_true(collect_report().empty(), "newer config without telemetry path disables meter");

  // Forced config with lower (epoch, rev) re-enables the meter.
  reporter.update_config(make_telemetry_cfg(1, 1, "/_p/appTelemetry", /* force */ true));
  meter->value_recorder("node-1", "default")
    ->update_counter(couchbase::core::app_telemetry_counter::kv_r_total);
  assert_false(collect_report().empty(), "forced config with telemetry path re-enables meter");

  reporter.stop();
  io.run();
}

void
node_comparison_includes_alternate_addresses([[maybe_unused]] context& ctx)
{
  configuration::node a{};
  a.hostname = "internal.local";
  a.services_plain.key_value = 11210;
  a.services_tls.key_value = 11207;

  configuration::alternate_address ext_a{};
  ext_a.name = "external";
  ext_a.hostname = "ext.example.com";
  ext_a.services_plain.key_value = 31210;
  a.alt.emplace("external", ext_a);

  configuration::node b = a;
  assert_false(a != b, "identical nodes with matching alt compare equal");

  b.alt["external"].services_plain.key_value = 31211;
  assert_true(a != b, "different alt KV port makes nodes unequal");

  b.alt["external"].services_plain.key_value = 31210;
  b.alt["external"].hostname = "ext2.example.com";
  assert_true(a != b, "different alt hostname makes nodes unequal");
}

void
bucket_reindexes_sessions_when_external_alt_nodes_reorder([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_credentials auth{};
  auth.username = "Administrator";
  auth.password = "password";

  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.network = "external";
  options.enable_lazy_connections = true;

  auto make_alt_node = [](std::size_t idx, std::uint16_t ext_kv_port) {
    configuration::node node{};
    node.index = idx;
    node.hostname = "internal.local";
    node.services_plain.key_value = 11210;
    configuration::alternate_address ext{};
    ext.name = "external";
    ext.hostname = "127.0.0.1";
    ext.services_plain.key_value = ext_kv_port;
    node.alt.emplace("external", std::move(ext));
    return node;
  };

  auto bucket = std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{ auth, "127.0.0.1", 31210, options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    nullptr);

  configuration cfg1{};
  cfg1.epoch = 1;
  cfg1.rev = 1;
  cfg1.vbmap = configuration::vbucket_map{ { 0, 1 } };
  cfg1.nodes.push_back(make_alt_node(0, 31210));
  cfg1.nodes.push_back(make_alt_node(1, 31211));
  bucket->update_config(cfg1);

  couchbase::core::io::mcbp_session s0{
    "client-id", "node-0",  io, couchbase::core::origin{ auth, "127.0.0.1", 31210, options },
    nullptr,     "default", {},
  };
  couchbase::core::io::mcbp_session s1{
    "client-id", "node-1",  io, couchbase::core::origin{ auth, "127.0.0.1", 31211, options },
    nullptr,     "default", {},
  };
  bucket->unit_test_api().add_session(0, s0);
  bucket->unit_test_api().add_session(1, s1);

  // Reorder the two nodes while keeping default hostname and default KV port identical.
  configuration cfg2{};
  cfg2.epoch = 1;
  cfg2.rev = 2;
  cfg2.vbmap = configuration::vbucket_map{ { 0, 1 } };
  cfg2.nodes.push_back(make_alt_node(0, 31211));
  cfg2.nodes.push_back(make_alt_node(1, 31210));
  bucket->update_config(cfg2);

  const auto slot0 = bucket->unit_test_api().find_session_by_index(0);
  const auto slot1 = bucket->unit_test_api().find_session_by_index(1);
  assert_true(slot0.has_value(), "slot 0 still holds a session");
  assert_true(slot1.has_value(), "slot 1 still holds a session");
  assert_eq(slot0->bootstrap_port_number(),
            std::uint16_t{ 31211 },
            "slot 0 re-indexed to the node now at index 0");
  assert_eq(slot1->bootstrap_port_number(),
            std::uint16_t{ 31210 },
            "slot 1 re-indexed to the node now at index 1");

  bucket->close();
  io.run();
}

void
revision_ordering_treats_absent_epoch_as_zero([[maybe_unused]] context& ctx)
{
  const auto blank = couchbase::core::topology::make_blank_configuration("127.0.0.1", 11210, 0);
  configuration non_gcccp{};
  non_gcccp.rev = 5;
  configuration::node node{};
  node.hostname = "127.0.0.1";
  node.services_plain.query = 8093;
  non_gcccp.nodes.push_back(node);

  assert_true(blank.revision() < non_gcccp.revision(),
              "non-GCCCP config with absent epoch and rev 5 is newer than blank {0, 0}");
  assert_false(non_gcccp.revision() < blank.revision(),
               "blank {0, 0} is not newer than non-GCCCP config with absent epoch and rev 5");

  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_credentials creds{};
  creds.username = "user";
  creds.password = "pass";
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.network = "default";
  couchbase::core::origin origin{ creds, "127.0.0.1", 8093, options };

  auto manager = make_manager(io, tls, origin);
  manager->set_configuration(blank, options);
  manager->update_config(non_gcccp);
  assert_eq(manager->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 8093 },
            "non-GCCCP bucket config replaces blank {0, 0} config");

  // A subsequent unforced blank {0, 0} config must not overwrite the real rev 5 config.
  manager->update_config(blank);
  assert_eq(manager->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 8093 },
            "unforced blank {0, 0} config does not overwrite non-GCCCP rev 5 config");

  manager->close();
  io.run();
}

void
revision_tracking_prevents_cross_bucket_regression([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_credentials creds{};
  creds.username = "user";
  creds.password = "pass";
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.network = "default";
  couchbase::core::origin origin{ creds, "127.0.0.1", 8093, options };

  auto manager = make_manager(io, tls, origin);

  auto bucket_a_120 = make_http_config(1, 120, 18093, true);
  bucket_a_120.bucket = "bucket-a";
  bucket_a_120.uuid = "uuid-a";
  auto bucket_b_110 = make_http_config(1, 110, 28093, false);
  bucket_b_110.bucket = "bucket-b";
  bucket_b_110.uuid = "uuid-b";
  auto global_115 = make_http_config(1, 115, 38093, false);
  auto bucket_b_125 = make_http_config(1, 125, 48093, true);
  bucket_b_125.bucket = "bucket-b";
  bucket_b_125.uuid = "uuid-b";
  auto forced_5 = make_http_config(1, 5, 58093, false);
  forced_5.force = true;

  manager->set_configuration(bucket_a_120, options);
  assert_eq(manager->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 18093 },
            "bucket A rev 120 establishes the cluster-wide watermark");

  // Opening bucket B from a lagging node at rev 110 must not revert cluster-wide HTTP endpoints.
  manager->update_config(bucket_b_110);
  assert_eq(manager->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 18093 },
            "lagging bucket B rev 110 does not overwrite bucket A rev 120");

  // A lagging bucket-less GCCCP config at rev 115 must also be ignored.
  manager->update_config(global_115);
  assert_eq(manager->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 18093 },
            "lagging global rev 115 does not overwrite bucket A rev 120");

  // A newer global revision from bucket B advances the cluster-wide watermark.
  manager->update_config(bucket_b_125);
  assert_eq(manager->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 48093 },
            "newer bucket B rev 125 advances cluster-wide endpoints");

  // A forced configuration still resets the global watermark on rebootstrap.
  manager->update_config(forced_5);
  assert_eq(manager->configuration().config.nodes.at(0).services_plain.query.value_or(0),
            std::uint16_t{ 58093 },
            "forced configuration resets the global watermark");

  manager->close();
  io.run();
}

void
app_telemetry_reporter_concurrent_updates_are_race_free([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_credentials creds{};
  creds.username = "user";
  creds.password = "pass";
  couchbase::core::cluster_options options{};
  options.enable_app_telemetry = true;
  options.enable_tls = false;
  options.network = "default";
  couchbase::core::origin origin{ creds, "127.0.0.1", 11210, options };

  auto meter = std::make_shared<couchbase::core::app_telemetry_meter>();
  auto reporter = std::make_shared<couchbase::core::app_telemetry_reporter>(meter, origin, io, tls);

  constexpr int worker_count = 4;
  std::atomic<int> arrived{ 0 };
  std::vector<std::thread> threads;
  threads.reserve(worker_count);

  for (int w = 0; w < worker_count; ++w) {
    threads.emplace_back([&, w]() {
      arrived.fetch_add(1, std::memory_order_acq_rel);
      while (arrived.load(std::memory_order_acquire) < worker_count) {
        std::this_thread::yield();
      }
      for (std::int64_t rev = 1; rev <= 100; ++rev) {
        configuration cfg{};
        cfg.epoch = 1;
        cfg.rev = rev;
        cfg.bucket = "bucket-" + std::to_string(w);
        cfg.uuid = "uuid-" + std::to_string(w);
        configuration::node node{};
        node.hostname = "127.0.0.1";
        node.services_plain.management = 8091;
        cfg.nodes.push_back(std::move(node));
        reporter->update_config(std::move(cfg));
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  reporter->stop();
  io.run();
}
void
http_session_manager_skips_nodes_without_external_address_and_rejects_empty_network_update(
  [[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  couchbase::core::cluster_credentials creds{};
  creds.username = "user";
  creds.password = "pass";
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.network = "external";
  couchbase::core::origin origin{ creds, "ext0.example.com", 31210, options };

  auto manager = make_manager(io, tls, origin);

  configuration rev1{};
  rev1.epoch = 1;
  rev1.rev = 1;
  configuration::node n0{};
  n0.hostname = "internal-0.example.com";
  n0.node_uuid = "uuid-0";
  n0.services_plain.query = 8093;
  n0.alt["external"] = configuration::alternate_address{ "external", "ext0.example.com", {}, {} };
  n0.alt["external"].services_plain.query = 38093;
  configuration::node n1{};
  n1.hostname = "internal-1.example.com";
  n1.node_uuid = "uuid-1";
  n1.services_plain.query = 8093;
  rev1.nodes.push_back(n0);
  rev1.nodes.push_back(n1);

  configuration rev0_no_ext{};
  rev0_no_ext.epoch = 1;
  rev0_no_ext.rev = 1;
  configuration::node initial_only_default{};
  initial_only_default.hostname = "internal-0.example.com";
  initial_only_default.node_uuid = "uuid-0";
  initial_only_default.services_plain.query = 8093;
  rev0_no_ext.nodes.push_back(initial_only_default);
  manager->set_configuration(rev0_no_ext, options);
  assert_eq(manager->configuration().network,
            std::string{ "external" },
            "set_configuration records network even when initial config is rejected");
  assert_true(manager->configuration().config.nodes.empty(),
              "set_configuration rejects initial config with zero external addresses");

  manager->set_configuration(rev1, options);

  // Checking out across several rounds must only yield ext0.example.com:38093 and never
  // internal-1.example.com:8093.
  for (int i = 0; i < 4; ++i) {
    auto [ec, session] = manager->check_out(couchbase::core::service_type::query, {});
    assert_success(ec, "checkout succeeds on external node");
    assert_eq(session->hostname(), std::string{ "ext0.example.com" }, "uses external hostname");
    assert_eq(session->port(), std::string{ "38093" }, "uses external query port");
  }

  {
    auto [ec, session] =
      manager->check_out_by_node_uuid(couchbase::core::service_type::query, "uuid-1");
    assert_error(ec, couchbase::errc::common::service_not_available);
    assert_true(session == nullptr, "no session created for node lacking external address");
  }

  // A later config where zero nodes have an external address must be rejected, leaving rev 1
  // intact.
  configuration rev2_no_ext{};
  rev2_no_ext.epoch = 1;
  rev2_no_ext.rev = 2;
  configuration::node only_default{};
  only_default.hostname = "internal-0.example.com";
  only_default.node_uuid = "uuid-0";
  only_default.services_plain.query = 8093;
  rev2_no_ext.nodes.push_back(only_default);

  manager->update_config(std::move(rev2_no_ext));
  assert_eq(manager->configuration().config.rev.value_or(-1),
            std::int64_t{ 1 },
            "zero-external config update is rejected keeping rev 1");

  manager->close();
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(http_session_manager_orders_configs_by_epoch_and_rev) },
      { CASE(reused_idle_http_session_sees_updated_cluster_capabilities), {}, timeout::network },
      { CASE(concurrent_http_config_updates_and_query_encoding_are_race_free) },
      { CASE(cluster_label_listener_orders_configs_by_epoch_and_rev) },
      { CASE(app_telemetry_reporter_orders_configs_by_epoch_and_rev) },
      { CASE(node_comparison_includes_alternate_addresses) },
      { CASE(bucket_reindexes_sessions_when_external_alt_nodes_reorder) },
      { CASE(revision_ordering_treats_absent_epoch_as_zero) },
      { CASE(revision_tracking_prevents_cross_bucket_regression) },
      { CASE(app_telemetry_reporter_concurrent_updates_are_race_free) },
      { CASE(
        http_session_manager_skips_nodes_without_external_address_and_rejects_empty_network_update) },
    },
  };
}

} // namespace couchbase::test
