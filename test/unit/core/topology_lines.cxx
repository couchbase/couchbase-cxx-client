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
#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "utils/fake_kv_node.hxx"

#include "core/app_telemetry_meter.hxx"
#include "core/bucket.hxx"
#include "core/cluster.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_options.hxx"
#include "core/diagnostics.hxx"
#include "core/impl/bootstrap_state_listener.hxx"
#include "core/io/configuration_belongs_to_session.hxx"
#include "core/io/mcbp_message.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/io/mcbp_session_unit_test_api.hxx"
#include "core/io/streams.hxx"
#include "core/logger/logger.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
#include "core/protocol/client_opcode.hxx"
#include "core/protocol/cmd_get_cluster_config.hxx"
#include "core/protocol/magic.hxx"
#include "core/protocol/server_opcode.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/topology/configuration_log.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/byteswap.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/retry_reason.hxx>

#include <asio/error.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <gsl/util>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using couchbase::core::io::mcbp_session;
using couchbase::core::logger::level;
using couchbase::core::topology::configuration;

struct log_line {
  level lvl{};
  std::string text;
  std::size_t position{};
};

class captured_log
{
public:
  captured_log()
  {
    couchbase::core::logger::register_log_callback(
      [this](std::string_view msg, level lvl, couchbase::core::logger::log_location /* loc */) {
        const std::scoped_lock lock(mutex_);
        lines_.push_back({ lvl, std::string{ msg }, lines_.size() });
      });
  }
  ~captured_log()
  {
    couchbase::core::logger::unregister_log_callback();
  }
  captured_log(const captured_log&) = delete;
  auto operator=(const captured_log&) -> captured_log& = delete;
  captured_log(captured_log&&) = delete;
  auto operator=(captured_log&&) -> captured_log& = delete;

  // The lines that contain every one of the fragments.
  [[nodiscard]] auto matching(std::initializer_list<std::string_view> fragments) const
    -> std::vector<log_line>
  {
    const std::scoped_lock lock(mutex_);
    std::vector<log_line> result;
    for (const auto& line : lines_) {
      if (std::all_of(fragments.begin(), fragments.end(), [&line](std::string_view fragment) {
            return line.text.find(fragment) != std::string::npos;
          })) {
        result.push_back(line);
      }
    }
    return result;
  }

private:
  mutable std::mutex mutex_{};
  std::vector<log_line> lines_{};
};

class stub_bootstrap_listener : public couchbase::core::impl::bootstrap_state_listener
{
public:
  void report_bootstrap_error(const std::string& /*endpoint*/, std::error_code /*ec*/) override
  {
  }

  void report_bootstrap_success(const std::vector<std::string>& /*endpoints*/) override
  {
  }

  void register_config_listener(
    std::shared_ptr<couchbase::core::config_listener> /*listener*/) override
  {
  }

  void unregister_config_listener(
    std::shared_ptr<couchbase::core::config_listener> /*listener*/) override
  {
  }
};

auto
bucket_config_json(std::int64_t rev,
                   std::string_view vbmap = "[[0],[0]]",
                   std::string_view forward = "") -> std::string
{
  return fmt::format(
    R"({{"rev":{},"revEpoch":1,"name":"default","uuid":"b1","bucketType":"membase",)"
    R"("nodeLocator":"vbucket","nodesExt":[{{"hostname":"127.0.0.1","services":{{"kv":11210}}}}],)"
    R"("vBucketServerMap":{{"numReplicas":0,"serverList":["127.0.0.1:11210"],"vBucketMap":{}{}}}}})",
    rev,
    vbmap,
    forward.empty() ? std::string{} : fmt::format(R"(,"vBucketMapForward":{})", forward));
}

auto
make_options() -> couchbase::core::cluster_options
{
  couchbase::core::cluster_options options{};
  options.enable_tls = false;
  options.enable_lazy_connections = true;
  return options;
}

auto
make_bucket(asio::io_context& io,
            couchbase::core::tls_context_provider& tls,
            const couchbase::core::cluster_options& options = make_options())
  -> std::shared_ptr<couchbase::core::bucket>
{
  return std::make_shared<couchbase::core::bucket>(
    "client-id",
    io,
    tls,
    couchbase::core::tracing::tracer_wrapper::create(nullptr, nullptr),
    couchbase::core::metrics::meter_wrapper::create(nullptr, nullptr),
    std::make_shared<couchbase::core::orphan_reporter>(io,
                                                       couchbase::core::orphan_reporter_options{}),
    std::make_shared<couchbase::core::app_telemetry_meter>(),
    "default",
    couchbase::core::origin{
      couchbase::core::cluster_credentials{ "user", "pass" }, "127.0.0.1", 11210, options },
    std::vector<couchbase::core::protocol::hello_feature>{},
    nullptr);
}

auto
make_session(asio::io_context& io, const couchbase::core::cluster_options& options = make_options())
  -> mcbp_session
{
  return { "client-id",
           "node-uuid",
           io,
           couchbase::core::origin{
             couchbase::core::cluster_credentials{ "user", "pass" }, "127.0.0.1", 11210, options },
           std::make_shared<stub_bootstrap_listener>(),
           std::string{ "default" } };
}

// A not_my_vbucket response carrying the config, as a session receives one.
auto
not_my_vbucket(std::string_view config) -> couchbase::core::io::mcbp_message
{
  couchbase::core::io::mcbp_message msg{};
  msg.header.magic = static_cast<std::uint8_t>(couchbase::core::protocol::magic::client_response);
  msg.header.datatype = 0x01; // JSON
  msg.header.specific = couchbase::core::utils::host_to_network(std::uint16_t{ 0x07 });
  msg.header.bodylen =
    couchbase::core::utils::host_to_network(static_cast<std::uint32_t>(config.size()));
  msg.body.resize(config.size());
  std::memcpy(msg.body.data(), config.data(), config.size());
  return msg;
}

void
deliver(asio::io_context& io, const mcbp_session& session, std::string_view config)
{
  session.handle_not_my_vbucket(not_my_vbucket(config));
  io.restart();
  io.run();
}

// Stops every session and closes the bucket on every exit from a case, a failing assertion
// included, so that no session is destroyed while it is still running.
class teardown
{
public:
  teardown(asio::io_context& io,
           std::shared_ptr<couchbase::core::bucket> bucket,
           std::vector<mcbp_session> sessions)
    : io_{ io }
    , bucket_{ std::move(bucket) }
    , sessions_{ std::move(sessions) }
  {
  }
  ~teardown()
  {
    for (auto& session : sessions_) {
      session.stop(couchbase::retry_reason::do_not_retry);
    }
    bucket_->close();
    io_.restart();
    io_.run();
  }
  teardown(const teardown&) = delete;
  auto operator=(const teardown&) -> teardown& = delete;
  teardown(teardown&&) = delete;
  auto operator=(teardown&&) -> teardown& = delete;

private:
  asio::io_context& io_;
  std::shared_ptr<couchbase::core::bucket> bucket_;
  std::vector<mcbp_session> sessions_;
};

void
first_bucket_config_logs_info_with_raw_json([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  auto session = make_session(io);
  session.on_configuration_update(bucket);
  const teardown guard{ io, bucket, { session } };

  const auto json = bucket_config_json(10);
  deliver(io, session, json);

  const auto lines = log.matching({ "Saw config for bucket [", "default", "for the first time" });
  assert_eq(lines.size(), std::size_t{ 1 }, "the first config is logged once");
  assert_true(lines[0].lvl == level::info, "the first config is logged at INFO");
  assert_true(lines[0].text.find("at revision 1.10 from") != std::string::npos,
              "the revision prints as epoch.rev");
  assert_true(lines[0].text.find("from 127.0.0.1:11210 (response)") != std::string::npos,
              "the line names the sender, and that the config was not pushed");
  assert_true(lines[0].text.find(json) != std::string::npos, "the line carries the raw JSON");
}

void
same_config_from_three_sessions_logs_one_line([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  std::vector<mcbp_session> sessions{ make_session(io), make_session(io), make_session(io) };
  for (auto& session : sessions) {
    session.on_configuration_update(bucket);
  }
  const teardown guard{ io, bucket, sessions };

  const auto json = bucket_config_json(10);
  for (const auto& session : sessions) {
    deliver(io, session, json);
  }

  assert_eq(log.matching({ "config for bucket [" }).size(),
            std::size_t{ 1 },
            "one config received by three sessions is logged once");
}

void
older_revision_logs_debug([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  auto first = make_session(io);
  auto second = make_session(io);
  first.on_configuration_update(bucket);
  second.on_configuration_update(bucket);
  const teardown guard{ io, bucket, { first, second } };

  deliver(io, first, bucket_config_json(10));
  deliver(io, second, bucket_config_json(9));

  const auto lines =
    log.matching({ "Ignored config for bucket [", "revision 1.9 is older than current 1.10" });
  assert_eq(lines.size(), std::size_t{ 1 }, "the older config is logged once");
  assert_true(lines[0].lvl == level::debug, "an older config is logged at DEBUG");
}

void
partition_map_change_is_debug_and_fast_forward_map_is_info([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  auto session = make_session(io);
  session.on_configuration_update(bucket);
  const teardown guard{ io, bucket, { session } };

  deliver(io, session, bucket_config_json(10));
  deliver(io, session, bucket_config_json(11, "[[0],[-1]]"));
  deliver(io, session, bucket_config_json(12, "[[0],[-1]]", "[[0],[0]]"));

  const auto partition_map =
    log.matching({ "Change to config for bucket [", "(revision 1.10 -> 1.11) [PARTITION_MAP]" });
  assert_eq(partition_map.size(), std::size_t{ 1 }, "a partition map change is logged once");
  assert_true(partition_map[0].lvl == level::debug,
              "a change only to the partition map is logged at DEBUG");

  const auto forward =
    log.matching({ "Change to config for bucket [", "(revision 1.11 -> 1.12) [FAST_FORWARD_MAP]" });
  assert_eq(forward.size(), std::size_t{ 1 }, "the fast-forward map appearing is logged once");
  assert_true(forward[0].lvl == level::info, "the fast-forward map appearing is logged at INFO");
}

// A parsed config with its JSON and sender, as update_configuration() and update_config() receive
// it.
auto
parsed_config(const std::string& json) -> configuration
{
  auto config = couchbase::core::protocol::parse_config(json, "127.0.0.1", 11210);
  config.source = std::make_shared<couchbase::core::topology::config_source>(
    couchbase::core::topology::config_source{ "127.0.0.1:11210", false, json });
  return config;
}

void
assert_logged_in_full_before_ignored(const captured_log& log,
                                     const std::string& json,
                                     std::string_view change,
                                     std::string_view reason)
{
  const auto full = log.matching({ json });
  assert_eq(full.size(), std::size_t{ 1 }, "the dropped config is logged in full once");
  assert_true(full[0].lvl == level::info, "the dropped config is logged at INFO");
  assert_true(full[0].text.find("config for bucket [default]") != std::string::npos,
              "the line names the bucket: " + full[0].text);
  assert_true(full[0].text.find(change) != std::string::npos,
              "the line has the expected revisions: " + full[0].text);
  assert_true(full[0].text.find("from 127.0.0.1:11210 (response)") != std::string::npos,
              "the line names the sender: " + full[0].text);
  const auto ignored = log.matching({ reason });
  assert_false(ignored.empty(), "the line that says why the config is ignored is kept");
  assert_true(full[0].position < ignored[0].position, "the config is logged before it is ignored");
}

void
config_with_an_empty_vbucket_map_is_logged_in_full([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  auto session = make_session(io);
  session.on_configuration_update(bucket);
  const teardown guard{ io, bucket, { session } };

  deliver(io, session, bucket_config_json(10));
  const auto json = bucket_config_json(11, "[]");
  deliver(io, session, json);

  assert_logged_in_full_before_ignored(log,
                                       json,
                                       "(revision 1.10 -> 1.11) [NUM_PARTITIONS, PARTITION_MAP]",
                                       "with an empty vbucket map");
}

void
config_with_another_number_of_vbuckets_is_logged_in_full([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  auto session = make_session(io);
  session.on_configuration_update(bucket);
  const teardown guard{ io, bucket, { session } };

  deliver(io, session, bucket_config_json(10));
  const auto json = bucket_config_json(11, "[[0],[0],[0]]");
  deliver(io, session, json);

  assert_logged_in_full_before_ignored(log,
                                       json,
                                       "(revision 1.10 -> 1.11) [NUM_PARTITIONS, PARTITION_MAP]",
                                       "with a different number of vbuckets");
}

// The session has no config yet, so the line has no previous revision.
void
config_without_a_usable_network_address_is_logged_in_full([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  auto options = make_options();
  options.network = "external";
  auto session = make_session(io, options);
  session.on_configuration_update(bucket);
  const teardown guard{ io, bucket, { session } };

  const auto json = bucket_config_json(11);
  deliver(io, session, json);

  assert_logged_in_full_before_ignored(
    log, json, "at revision 1.11 from", R"(no node has a usable address on network "external")");
}

void
dropped_config_is_logged_in_full_once_across_sessions([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  std::vector<mcbp_session> sessions{ make_session(io), make_session(io), make_session(io) };
  const auto revision = std::make_shared<couchbase::core::io::applied_revision>();
  for (auto& session : sessions) {
    session.on_configuration_update(bucket);
    session.share_applied_revision(revision);
  }
  const teardown guard{ io, bucket, sessions };

  for (const auto& session : sessions) {
    deliver(io, session, bucket_config_json(10));
  }
  const auto json = bucket_config_json(11, "[[0],[0],[0]]");
  for (const auto& session : sessions) {
    deliver(io, session, json);
  }

  assert_eq(log.matching({ "with a different number of vbuckets" }).size(),
            sessions.size(),
            "each session drops the config");
  assert_eq(log.matching({ json }).size(), std::size_t{ 1 }, "one session logs it in full");
}

void
dropped_config_is_logged_in_full_once_per_revision([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  auto session = make_session(io);
  session.on_configuration_update(bucket);
  const teardown guard{ io, bucket, { session } };

  deliver(io, session, bucket_config_json(10));
  const auto first = bucket_config_json(11, "[[0],[0],[0]]");
  const auto second = bucket_config_json(12, "[[0],[0],[0]]");
  deliver(io, session, first);
  deliver(io, session, first);
  deliver(io, session, second);
  deliver(io, session, first);

  assert_eq(log.matching({ "with a different number of vbuckets" }).size(),
            std::size_t{ 4 },
            "every delivery is parsed and dropped");
  assert_eq(log.matching({ first }).size(), std::size_t{ 1 }, "a repeated revision is logged once");
  assert_eq(log.matching({ second }).size(), std::size_t{ 1 }, "a newer revision is logged");
}

// A poll hands its config to the session without comparing revisions first.
void
dropped_config_with_an_old_revision_is_not_logged_in_full([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  auto session = make_session(io);
  session.on_configuration_update(bucket);
  const teardown guard{ io, bucket, { session } };

  deliver(io, session, bucket_config_json(10));
  for (const auto rev : { 9, 10 }) {
    for (const auto* vbmap : { "[]", "[[0],[0],[0]]" }) {
      const auto json = bucket_config_json(rev, vbmap);
      session.unit_test_api().update_configuration(parsed_config(json));
      assert_true(log.matching({ json }).empty(), "a config that is not newer is not logged");
    }
  }
  assert_eq(log.matching({ "with an empty vbucket map" }).size(),
            std::size_t{ 2 },
            "the line for an empty vbucket map is kept");
  assert_eq(log.matching({ "with a different number of vbuckets" }).size(),
            std::size_t{ 2 },
            "the line for another number of vbuckets is kept");
}

void
config_dropped_by_two_threads_is_logged_in_full_once([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  std::vector<mcbp_session> sessions{ make_session(io), make_session(io) };
  const auto revision = std::make_shared<couchbase::core::io::applied_revision>();
  for (auto& session : sessions) {
    session.share_applied_revision(revision);
  }
  const teardown guard{ io, bucket, sessions };
  for (const auto& session : sessions) {
    deliver(io, session, bucket_config_json(10));
  }

  constexpr std::int64_t last{ 60 };
  std::atomic<std::size_t> arrived{ 0 };
  std::vector<std::thread> threads;
  threads.reserve(sessions.size());
  for (const auto& session : sessions) {
    threads.emplace_back([&session, &arrived, count = sessions.size()]() {
      for (std::int64_t rev = 11; rev <= last; ++rev) {
        const auto message = not_my_vbucket(bucket_config_json(rev, "[]"));
        arrived.fetch_add(1);
        while (arrived.load() < count * static_cast<std::size_t>(rev - 10)) {
          std::this_thread::yield();
        }
        session.handle_not_my_vbucket(message);
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }

  for (std::int64_t rev = 11; rev <= last; ++rev) {
    assert_eq(log.matching({ bucket_config_json(rev, "[]") }).size(),
              std::size_t{ 1 },
              "each revision is logged in full once");
  }
}

void
bucket_logs_a_config_without_a_vbucket_map_in_full([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  const teardown guard{ io, bucket, {} };

  bucket->update_config(parsed_config(bucket_config_json(10)));
  const auto older = bucket_config_json(9, "null");
  bucket->update_config(parsed_config(older));
  const auto json = bucket_config_json(11, "null");
  bucket->update_config(parsed_config(json));
  bucket->update_config(parsed_config(json));

  assert_logged_in_full_before_ignored(log,
                                       json,
                                       "(revision 1.10 -> 1.11) [NUM_PARTITIONS, PARTITION_MAP]",
                                       "will not update the configuration old=1.10 -> new=1.11");
  assert_true(log.matching({ older }).empty(), "a config that is not newer is not logged in full");
}

void
bucket_logs_a_config_without_a_kv_endpoint_in_full([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  auto options = make_options();
  options.network = "external";
  const auto bucket = make_bucket(io, tls, options);
  const teardown guard{ io, bucket, {} };

  const auto json = bucket_config_json(11);
  bucket->update_config(parsed_config(json));

  assert_logged_in_full_before_ignored(
    log, json, "at revision 1.11 from", R"(no node has a KV endpoint on network "external")");
}

// The revisions of a recreated bucket can start lower, so a rebootstrap forces its config.
void
bucket_logs_a_forced_config_with_an_older_revision_in_full([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  auto options = make_options();
  options.network = "external";
  const auto bucket = make_bucket(io, tls, options);
  const teardown guard{ io, bucket, {} };

  auto reachable = bucket_config_json(50);
  const std::string_view services{ R"("services":{"kv":11210})" };
  reachable.insert(reachable.find(services) + services.size(),
                   R"(,"alternateAddresses":{"external":{"hostname":"127.0.0.1"}})");
  bucket->update_config(parsed_config(reachable));
  assert_eq(log.matching({ "Saw config for bucket [default]", "at revision 1.50" }).size(),
            std::size_t{ 1 },
            "the first config is applied");

  const auto json = bucket_config_json(1);
  auto forced = parsed_config(json);
  forced.force = true;
  bucket->update_config(forced);
  bucket->update_config(forced);

  assert_logged_in_full_before_ignored(
    log, json, "(revision 1.50 -> 1.1)", R"(no node has a KV endpoint on network "external")");
}

void
dropped_config_without_a_name_is_logged_for_the_bucket([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  auto session = make_session(io);
  session.on_configuration_update(bucket);
  const teardown guard{ io, bucket, { session } };

  deliver(io, session, bucket_config_json(10));
  auto json = bucket_config_json(11, "[]");
  const std::string_view name{ R"("name":"default",)" };
  json.erase(json.find(name), name.size());
  deliver(io, session, json);

  assert_logged_in_full_before_ignored(
    log, json, "(revision 1.10 -> 1.11)", "with an empty vbucket map");
}

void
dropped_config_is_logged_in_full_for_the_cluster([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  configuration cluster{};
  cluster.epoch = 1;
  cluster.rev = 10;
  const auto json = bucket_config_json(11, "[]");
  couchbase::core::topology::log_dropped_config(std::nullopt, &cluster, parsed_config(json));

  const auto lines =
    log.matching({ "Dropping cluster-level config (revision 1.10 -> 1.11) [NODES] from", json });
  assert_eq(lines.size(), std::size_t{ 1 }, "the line has the JSON and no bucket category");
}

// Drops a config while a log callback reads the state of the SDK from another thread. Returns how
// many of the lines about the dropped config were logged without holding a mutex that the read
// needs. A callback that reads it on its own thread would deadlock on that mutex.
auto
lines_logged_without_a_mutex(const std::function<void()>& read_state,
                             const std::function<void()>& drop_config) -> std::size_t
{
  std::vector<std::future<void>> readers;
  std::size_t result{ 0 };
  couchbase::core::logger::register_log_callback(
    [&](std::string_view msg, level /* lvl */, couchbase::core::logger::log_location /* loc */) {
      if (msg.find("Dropping config") == std::string_view::npos &&
          msg.find("ignoring") == std::string_view::npos &&
          msg.find("will not initialize") == std::string_view::npos) {
        return;
      }
      readers.push_back(std::async(std::launch::async, read_state));
      if (readers.back().wait_for(scaled_budget(std::chrono::seconds{ 2 })) ==
          std::future_status::ready) {
        ++result;
      }
    });
  const auto unregister = gsl::finally([]() {
    couchbase::core::logger::unregister_log_callback();
  });
  drop_config();
  return result;
}

void
session_logs_a_dropped_config_without_holding_a_mutex([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  auto session = make_session(io);
  const teardown guard{ io, bucket, { session } };
  deliver(io, session, bucket_config_json(10));
  const auto read_config = [&session]() {
    static_cast<void>(session.config());
  };

  assert_eq(lines_logged_without_a_mutex(read_config,
                                         [&]() {
                                           deliver(io, session, bucket_config_json(11, "[]"));
                                         }),
            std::size_t{ 2 },
            "an empty vbucket map");
  assert_eq(lines_logged_without_a_mutex(read_config,
                                         [&]() {
                                           deliver(
                                             io, session, bucket_config_json(12, "[[0],[0],[0]]"));
                                         }),
            std::size_t{ 2 },
            "a different number of vbuckets");
  session.set_network("external");
  assert_eq(lines_logged_without_a_mutex(read_config,
                                         [&]() {
                                           deliver(io, session, bucket_config_json(13));
                                         }),
            std::size_t{ 2 },
            "no usable address on the network");
}

void
bucket_logs_a_dropped_config_without_holding_a_mutex([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  auto options = make_options();
  options.network = "external";
  const auto bucket = make_bucket(io, tls, options);
  const teardown guard{ io, bucket, {} };
  // update_config() holds the mutex of the config and the mutex of the sessions together. This read
  // needs the second one.
  const auto read_sessions = [&bucket]() {
    couchbase::core::diag::diagnostics_result result{};
    bucket->export_diag_info(result);
  };

  assert_eq(lines_logged_without_a_mutex(read_sessions,
                                         [&bucket]() {
                                           bucket->update_config(
                                             parsed_config(bucket_config_json(10, "null")));
                                         }),
            std::size_t{ 2 },
            "no vbucket map");
  assert_eq(lines_logged_without_a_mutex(read_sessions,
                                         [&bucket]() {
                                           bucket->update_config(
                                             parsed_config(bucket_config_json(11)));
                                         }),
            std::size_t{ 2 },
            "no KV endpoint on the network");
}

void
dropped_config_is_tagged_as_system_data([[maybe_unused]] context& ctx)
{
  const auto restore =
    gsl::finally([previous = couchbase::core::logger::is_log_redaction_enabled()] {
      couchbase::core::logger::set_log_redaction(previous);
    });
  couchbase::core::logger::set_log_redaction(true);
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  auto session = make_session(io);
  session.on_configuration_update(bucket);
  const teardown guard{ io, bucket, { session } };

  deliver(io, session, bucket_config_json(10));
  const auto json = bucket_config_json(11, "[]");
  deliver(io, session, json);

  const auto lines = log.matching({ json });
  assert_eq(lines.size(), std::size_t{ 1 }, "the dropped config is logged in full once");
  assert_true(lines[0].text.find("<sd>" + json + "</sd>") != std::string::npos,
              "the JSON is tagged as system data: " + lines[0].text);
  assert_true(lines[0].text.find("[<md>default</md>]") != std::string::npos,
              "the bucket name is tagged as metadata: " + lines[0].text);
}

void
first_config_is_tagged_as_system_data_when_dropped([[maybe_unused]] context& ctx)
{
  const auto restore =
    gsl::finally([previous = couchbase::core::logger::is_log_redaction_enabled()] {
      couchbase::core::logger::set_log_redaction(previous);
    });
  couchbase::core::logger::set_log_redaction(true);
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  auto session = make_session(io);
  const teardown guard{ io, bucket, { session } };

  const auto json = bucket_config_json(10, "[]");
  deliver(io, session, json);

  const auto lines = log.matching({ json });
  assert_eq(lines.size(), std::size_t{ 1 }, "the dropped config is logged in full once");
  assert_true(lines[0].text.find("at revision") != std::string::npos,
              "there is no previous config: " + lines[0].text);
  assert_true(lines[0].text.find("<sd>" + json + "</sd>") != std::string::npos,
              "the JSON is tagged as system data: " + lines[0].text);
  assert_true(lines[0].text.find("[<md>default</md>]") != std::string::npos,
              "the bucket name is tagged as metadata: " + lines[0].text);
}

auto
unparsable_text() -> std::string
{
  std::string text{ R"({"rev":12,)" };
  text.append(5000, 'x');
  return text;
}

void
unparsable_config_in_not_my_vbucket_logs_one_warn([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  asio::io_context io{};
  couchbase::core::tls_context_provider tls{};
  const auto bucket = make_bucket(io, tls);
  auto session = make_session(io);
  session.on_configuration_update(bucket);
  const teardown guard{ io, bucket, { session } };

  const auto text = unparsable_text();
  deliver(io, session, text);

  const auto lines = log.matching({ "Ignored config for bucket [", "could not be parsed" });
  assert_eq(lines.size(), std::size_t{ 1 }, "the unparsable config is logged once");
  assert_true(lines[0].lvl == level::warn, "an unparsable config is logged at WARN");
  assert_true(lines[0].text.find("from 127.0.0.1:11210 (response)") != std::string::npos,
              "the line names the sender");
  assert_true(lines[0].text.find(text.substr(0, 4096)) != std::string::npos,
              "the line carries the first 4096 bytes");
  assert_true(lines[0].text.find(text.substr(0, 4097)) == std::string::npos,
              "the line carries no more than 4096 bytes");
}

// Connects, accepts every write, and returns one frame on the first read. The second read stops
// the session through on_second_read.
class pushing_stream : public couchbase::core::io::stream_impl
{
public:
  pushing_stream(asio::io_context& ctx,
                 std::vector<std::byte> frame,
                 std::shared_ptr<std::function<void()>> on_second_read)
    : stream_impl(ctx, false)
    , frame_{ std::move(frame) }
    , on_second_read_{ std::move(on_second_read) }
  {
  }

  [[nodiscard]] auto local_endpoint() const -> asio::ip::tcp::endpoint override
  {
    return {};
  }

  [[nodiscard]] auto is_open() const -> bool override
  {
    return open_.load(std::memory_order_acquire);
  }

  void close(couchbase::core::utils::movable_function<void(std::error_code)>&& handler) override
  {
    open_.store(false, std::memory_order_release);
    asio::post(strand_, [handler = std::move(handler)]() mutable {
      handler({});
    });
  }

  void async_connect(
    const asio::ip::tcp::resolver::results_type::endpoint_type& /* endpoint */,
    const std::string& /* hostname */,
    couchbase::core::utils::movable_function<void(std::error_code)>&& handler) override
  {
    open_.store(true, std::memory_order_release);
    asio::post(strand_, [handler = std::move(handler)]() mutable {
      handler({});
    });
  }

  void async_write(
    couchbase::core::io::const_buffer_span buffers,
    couchbase::core::utils::movable_function<void(std::error_code, std::size_t)>&& handler) override
  {
    std::size_t size{ 0 };
    for (const auto& buffer : buffers) {
      size += buffer.size();
    }
    asio::post(strand_, [handler = std::move(handler), size]() mutable {
      handler({}, size);
    });
  }

  void async_read_some(
    asio::mutable_buffer buffer,
    couchbase::core::utils::movable_function<void(std::error_code, std::size_t)>&& handler) override
  {
    if (!frame_sent_) {
      frame_sent_ = true;
      const auto size = std::min(buffer.size(), frame_.size());
      std::memcpy(buffer.data(), frame_.data(), size);
      asio::post(strand_, [handler = std::move(handler), size]() mutable {
        handler({}, size);
      });
      return;
    }
    asio::post(strand_, [hook = on_second_read_, handler = std::move(handler)]() mutable {
      (*hook)();
      handler(asio::error::operation_aborted, 0);
    });
  }

private:
  std::vector<std::byte> frame_;
  std::shared_ptr<std::function<void()>> on_second_read_;
  bool frame_sent_{ false };
  std::atomic<bool> open_{ false };
};

auto
cluster_map_change_notification(std::string_view bucket, std::string_view config)
  -> std::vector<std::byte>
{
  constexpr std::size_t extras_size{ 4 };
  const auto body_size = extras_size + bucket.size() + config.size();
  std::vector<std::byte> frame(24 + body_size);
  frame[0] = static_cast<std::byte>(couchbase::core::protocol::magic::server_request);
  frame[1] = static_cast<std::byte>(
    couchbase::core::protocol::server_opcode::cluster_map_change_notification);
  const auto key_size =
    couchbase::core::utils::host_to_network(static_cast<std::uint16_t>(bucket.size()));
  std::memcpy(&frame[2], &key_size, sizeof(key_size));
  frame[4] = static_cast<std::byte>(extras_size);
  frame[5] = std::byte{ 0x01 }; // JSON
  const auto network_body_size =
    couchbase::core::utils::host_to_network(static_cast<std::uint32_t>(body_size));
  std::memcpy(&frame[8], &network_body_size, sizeof(network_body_size));
  std::memcpy(&frame[24 + extras_size], bucket.data(), bucket.size());
  std::memcpy(&frame[24 + extras_size + bucket.size()], config.data(), config.size());
  return frame;
}

// Bootstraps a session of bucket "default" whose stream returns this frame, and stops it once the
// frame has been handled.
void
receive_during_bootstrap(std::vector<std::byte> frame)
{
  asio::io_context io{};
  const auto stop_hook = std::make_shared<std::function<void()>>();
  auto session = couchbase::core::io::mcbp_session_unit_test_api::make_session_with_stream(
    "client-id",
    "node-uuid",
    io,
    std::make_unique<pushing_stream>(io, std::move(frame), stop_hook),
    couchbase::core::origin{
      couchbase::core::cluster_credentials{ "user", "pass" },
      couchbase::core::utils::parse_connection_string("couchbase://127.0.0.1") },
    std::make_shared<stub_bootstrap_listener>(),
    std::string{ "default" });
  *stop_hook = [session]() mutable {
    session.stop(couchbase::retry_reason::do_not_retry);
  };
  session.bootstrap([](std::error_code, const configuration&) {
  });
  io.run();
  *stop_hook = {};
}

void
assert_one_unparsable_warn(const captured_log& log,
                           const std::string& text,
                           std::string_view source)
{
  const auto lines = log.matching({ "Ignored config for bucket [", "could not be parsed" });
  assert_eq(lines.size(), std::size_t{ 1 }, "the unparsable config is logged once");
  assert_true(lines[0].lvl == level::warn, "an unparsable config is logged at WARN");
  assert_true(lines[0].text.find(fmt::format("from {}", source)) != std::string::npos,
              "the line names the sender, and whether the config was pushed");
  assert_true(lines[0].text.find(text.substr(0, 4096)) != std::string::npos,
              "the line carries the first 4096 bytes");
  assert_true(lines[0].text.find(text.substr(0, 4097)) == std::string::npos,
              "the line carries no more than 4096 bytes");
}

void
unparsable_pushed_config_logs_one_warn([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  const auto text = unparsable_text();
  receive_during_bootstrap(cluster_map_change_notification("default", text));
  assert_one_unparsable_warn(log, text, "127.0.0.1:11210 (push)");
}

void
dropped_pushed_config_names_the_push([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  const auto json = bucket_config_json(11, "[]");
  receive_during_bootstrap(cluster_map_change_notification("default", json));

  const auto lines = log.matching({ json });
  assert_eq(lines.size(), std::size_t{ 1 }, "the dropped config is logged in full once");
  assert_true(lines[0].text.find("at revision 1.11 from 127.0.0.1:11210 (push)") !=
                std::string::npos,
              "the line says that the config was pushed: " + lines[0].text);
}

void
pushed_config_that_does_not_name_the_bucket_is_logged_in_full([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  auto json = bucket_config_json(11);
  const std::string_view name{ R"("name":"default",)" };
  json.erase(json.find(name), name.size());
  receive_during_bootstrap(cluster_map_change_notification("default", json));

  const auto lines =
    log.matching({ "Dropping config for bucket [default] at revision 1.11", json });
  assert_eq(lines.size(), std::size_t{ 1 }, "the dropped config is logged in full once");
  assert_true(lines[0].lvl == level::info, "the dropped config is logged at INFO");
}

void
unparsable_get_cluster_config_logs_one_warn([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  const auto text = unparsable_text();
  utils::fake_kv_node node{};
  node.answer(
    static_cast<std::uint8_t>(couchbase::core::protocol::client_opcode::get_cluster_config),
    0x00,
    text);

  asio::io_context io{};
  couchbase::core::cluster_credentials auth{ "user", "pass" };
  auth.allowed_sasl_mechanisms = { "PLAIN" };
  mcbp_session session{ "client-id",
                        "node-uuid",
                        io,
                        couchbase::core::origin{ auth, "127.0.0.1", node.port(), make_options() },
                        std::make_shared<stub_bootstrap_listener>(),
                        std::string{ "default" } };
  session.bootstrap([session](std::error_code, const configuration&) mutable {
    session.stop(couchbase::retry_reason::do_not_retry);
  });
  io.run();
  assert_one_unparsable_warn(log, text, node.address() + " (response)");
}

void
opening_a_cluster_logs_its_config_once([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  const utils::fake_kv_node node{};
  asio::io_context io{};
  const couchbase::core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });

  couchbase::core::cluster_credentials auth{};
  auth.username = "user";
  auth.password = "pass";
  auth.allowed_sasl_mechanisms = { "PLAIN" };
  couchbase::core::cluster_options options{};
  options.enable_dns_srv = false;
  std::promise<std::error_code> opened;
  cluster.open(couchbase::core::origin{ auth, "127.0.0.1", node.port(), options },
               [&opened](std::error_code ec) {
                 opened.set_value(ec);
               });
  const auto ec = opened.get_future().get();
  std::promise<void> closed;
  cluster.close([&closed]() {
    closed.set_value();
  });
  closed.get_future().get();
  io_thread.join();

  assert_success(ec, "open succeeds");
  const auto lines = log.matching({ "Saw cluster-level config for the first time" });
  assert_eq(lines.size(), std::size_t{ 1 }, "the first cluster-level config is logged once");
  assert_true(lines[0].lvl == level::info, "the first config is logged at INFO");
  assert_true(lines[0].text.find("from " + node.address() + " (response)") != std::string::npos,
              "the line names the sender");
  assert_true(lines[0].text.find(R"({"rev":1,"nodesExt":)") != std::string::npos,
              "the line carries the raw JSON");
}

// The cluster-level config is refreshed from bucket configs too.
void
cluster_level_line_reports_no_bucket_categories([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  configuration cluster{};
  cluster.epoch = 1;
  cluster.rev = 10;
  configuration::node node{};
  node.raw_hostname = "127.0.0.1";
  node.services_plain.key_value = 11210;
  cluster.nodes.push_back(node);

  auto from_bucket = cluster;
  from_bucket.rev = 11;
  from_bucket.bucket = "default";
  from_bucket.uuid = "b1";
  from_bucket.vbmap = configuration::vbucket_map{ { 0 } };
  from_bucket.num_replicas = 1;
  couchbase::core::topology::log_accepted_config(std::nullopt, &cluster, from_bucket);

  const auto bucket_only =
    log.matching({ "Change to cluster-level config (revision 1.10 -> 1.11)" });
  assert_eq(bucket_only.size(), std::size_t{ 1 }, "the cluster-level change is logged once");
  assert_true(bucket_only[0].text.find("[]") != std::string::npos,
              "no bucket category is reported at the cluster level");
  assert_true(bucket_only[0].lvl == level::debug,
              "a change only in bucket categories is not meaningful at the cluster level");
  assert_true(bucket_only[0].text.find("see the line for bucket [") != std::string::npos,
              "a bucket config refers to the bucket line instead of repeating the JSON");

  auto with_capability = cluster;
  with_capability.rev = 12;
  with_capability.capabilities.cluster.insert(
    couchbase::core::cluster_capability::n1ql_enhanced_prepared_statements);
  couchbase::core::topology::log_accepted_config(std::nullopt, &from_bucket, with_capability);

  const auto capability = log.matching(
    { "Change to cluster-level config (revision 1.11 -> 1.12) [CLUSTER_CAPABILITIES]" });
  assert_eq(capability.size(), std::size_t{ 1 }, "the capability change is logged once");
  assert_true(capability[0].lvl == level::info, "a cluster capability change is logged at INFO");
  assert_true(capability[0].text.find("(no raw config)") != std::string::npos,
              "a config built in code has no raw JSON");
}

// A DNS SRV refresh forces a config that can have the revision of the current one.
void
the_same_revision_is_logged_only_when_the_config_changed([[maybe_unused]] context& ctx)
{
  const captured_log log;
  couchbase::core::topology::configuration current{};
  current.epoch = 1;
  current.rev = 10;
  current.bucket = "travel";
  current.uuid = "b1";
  couchbase::core::topology::log_accepted_config("travel", &current, current);
  assert_true(log.matching({ "Change to config" }).empty(), "nothing changed");

  auto recreated = current;
  recreated.uuid = "b2";
  couchbase::core::topology::log_accepted_config("travel", &current, recreated);
  assert_eq(log.matching({ "(revision 1.10 -> 1.10) [BUCKET_UUID]" }).size(),
            std::size_t{ 1 },
            "a change at the same revision");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(first_bucket_config_logs_info_with_raw_json) },
      { CASE(same_config_from_three_sessions_logs_one_line) },
      { CASE(older_revision_logs_debug) },
      { CASE(partition_map_change_is_debug_and_fast_forward_map_is_info) },
      { CASE(config_with_an_empty_vbucket_map_is_logged_in_full) },
      { CASE(config_with_another_number_of_vbuckets_is_logged_in_full) },
      { CASE(config_without_a_usable_network_address_is_logged_in_full) },
      { CASE(dropped_config_is_logged_in_full_once_across_sessions) },
      { CASE(dropped_config_is_logged_in_full_once_per_revision) },
      { CASE(dropped_config_with_an_old_revision_is_not_logged_in_full) },
      { CASE(config_dropped_by_two_threads_is_logged_in_full_once) },
      { CASE(bucket_logs_a_config_without_a_vbucket_map_in_full) },
      { CASE(bucket_logs_a_config_without_a_kv_endpoint_in_full) },
      { CASE(bucket_logs_a_forced_config_with_an_older_revision_in_full) },
      { CASE(dropped_config_without_a_name_is_logged_for_the_bucket) },
      { CASE(dropped_config_is_logged_in_full_for_the_cluster) },
      { CASE(session_logs_a_dropped_config_without_holding_a_mutex), {}, timeout::network },
      { CASE(bucket_logs_a_dropped_config_without_holding_a_mutex), {}, timeout::network },
      { CASE(dropped_config_is_tagged_as_system_data) },
      { CASE(first_config_is_tagged_as_system_data_when_dropped) },
      { CASE(dropped_pushed_config_names_the_push) },
      { CASE(pushed_config_that_does_not_name_the_bucket_is_logged_in_full) },
      { CASE(unparsable_config_in_not_my_vbucket_logs_one_warn) },
      { CASE(unparsable_pushed_config_logs_one_warn) },
      { CASE(unparsable_get_cluster_config_logs_one_warn) },
      { CASE(opening_a_cluster_logs_its_config_once), {}, timeout::integration },
      { CASE(cluster_level_line_reports_no_bucket_categories) },
      { CASE(the_same_revision_is_logged_only_when_the_config_changed) },
    },
  };
}
} // namespace couchbase::test
