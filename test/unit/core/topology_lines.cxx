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

#include "utils/fake_kv_node.hxx"

#include "core/app_telemetry_meter.hxx"
#include "core/bucket.hxx"
#include "core/cluster.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_options.hxx"
#include "core/impl/bootstrap_state_listener.hxx"
#include "core/io/mcbp_message.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/io/mcbp_session_unit_test_api.hxx"
#include "core/io/streams.hxx"
#include "core/logger/logger.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
#include "core/protocol/client_opcode.hxx"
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

#include <algorithm>
#include <atomic>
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
};

class captured_log
{
public:
  captured_log()
  {
    couchbase::core::logger::register_log_callback(
      [this](std::string_view msg, level lvl, couchbase::core::logger::log_location /* loc */) {
        const std::scoped_lock lock(mutex_);
        lines_.push_back({ lvl, std::string{ msg } });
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
make_bucket(asio::io_context& io, couchbase::core::tls_context_provider& tls)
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
      couchbase::core::cluster_credentials{ "user", "pass" }, "127.0.0.1", 11210, make_options() },
    std::vector<couchbase::core::protocol::hello_feature>{},
    nullptr);
}

auto
make_session(asio::io_context& io) -> mcbp_session
{
  return { "client-id",
           "node-uuid",
           io,
           couchbase::core::origin{ couchbase::core::cluster_credentials{ "user", "pass" },
                                    "127.0.0.1",
                                    11210,
                                    make_options() },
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

// A get_cluster_config response, as a session receives one at bootstrap or when it polls.
auto
get_cluster_config_response(std::string_view config) -> std::vector<std::byte>
{
  std::vector<std::byte> frame(24 + config.size());
  frame[0] = static_cast<std::byte>(couchbase::core::protocol::magic::client_response);
  frame[1] = static_cast<std::byte>(couchbase::core::protocol::client_opcode::get_cluster_config);
  frame[5] = std::byte{ 0x01 }; // JSON
  const auto network_body_size =
    couchbase::core::utils::host_to_network(static_cast<std::uint32_t>(config.size()));
  std::memcpy(&frame[8], &network_body_size, sizeof(network_body_size));
  std::memcpy(&frame[24], config.data(), config.size());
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
assert_one_unparsable_warn(const captured_log& log, const std::string& text, std::string_view how)
{
  const auto lines = log.matching({ "Ignored config for bucket [", "could not be parsed" });
  assert_eq(lines.size(), std::size_t{ 1 }, "the unparsable config is logged once");
  assert_true(lines[0].lvl == level::warn, "an unparsable config is logged at WARN");
  assert_true(lines[0].text.find(fmt::format("from 127.0.0.1:11210 ({})", how)) !=
                std::string::npos,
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
  assert_one_unparsable_warn(log, text, "push");
}

void
unparsable_get_cluster_config_logs_one_warn([[maybe_unused]] context& ctx)
{
  const captured_log log{};
  const auto text = unparsable_text();
  receive_during_bootstrap(get_cluster_config_response(text));
  assert_one_unparsable_warn(log, text, "response");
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
