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
#include "utils/loopback_dns_srv_server.hxx"
#include "utils/tls_relay.hxx"

#include "core/cluster.hxx"
#include "core/cluster_credentials.hxx"
#include "core/impl/public_cluster.hxx"
#include "core/logger/logger.hxx"
#include "core/meta/version.hxx"
#include "core/operations/http_noop.hxx"
#include "core/origin.hxx"
#include "core/platform/uuid.h"
#include "core/protostellar/tls_version.hxx"
#include "core/service_type.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/build_config.hxx>
#include <couchbase/cluster_options.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/fail_fast_retry_strategy.hxx>
#include <couchbase/logger.hxx>
#include <couchbase/retry_strategy.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/address.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ssl/context.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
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
using namespace std::chrono_literals;
using utils::fake_kv_node;
using utils::loopback_dns_srv_server;
using utils::tls_relay;

constexpr std::string_view password{ "startup-line-password" };

struct log_entry {
  couchbase::logger::log_level level;
  std::string message;
};

// Captures every log line while it exists, and passes each one to `on_line`. The callback runs on
// the thread that logs.
class captured_log
{
public:
  explicit captured_log(std::function<void(std::string_view)> on_line = {})
    : on_line_{ std::move(on_line) }
  {
    couchbase::logger::register_log_callback(
      [this](std::string_view msg, couchbase::logger::log_level level, auto /* location */) {
        {
          const std::scoped_lock lock(mutex_);
          entries_.push_back({ level, std::string{ msg } });
        }
        if (on_line_) {
          on_line_(msg);
        }
      });
    couchbase::logger::set_level(couchbase::logger::log_level::trace);
  }

  captured_log(const captured_log&) = delete;
  captured_log(captured_log&&) = delete;
  auto operator=(const captured_log&) -> captured_log& = delete;
  auto operator=(captured_log&&) -> captured_log& = delete;

  ~captured_log()
  {
    couchbase::logger::unregister_log_callback();
    couchbase::logger::set_level(couchbase::logger::log_level::info);
  }

  [[nodiscard]] auto entries() const -> std::vector<log_entry>
  {
    const std::scoped_lock lock(mutex_);
    return entries_;
  }

  // Lines at `level` that contain `text`.
  [[nodiscard]] auto lines(couchbase::logger::log_level level, std::string_view text) const
    -> std::vector<std::string>
  {
    std::vector<std::string> result;
    for (const auto& entry : entries()) {
      if (entry.level == level && entry.message.find(text) != std::string::npos) {
        result.push_back(entry.message);
      }
    }
    return result;
  }

  void clear()
  {
    const std::scoped_lock lock(mutex_);
    entries_.clear();
  }

private:
  std::function<void(std::string_view)> on_line_;
  mutable std::mutex mutex_{};
  std::vector<log_entry> entries_{};
};

// Puts log redaction back when a case ends: the log_redaction option changes it process-wide.
class log_redaction_guard
{
public:
  log_redaction_guard() = default;
  log_redaction_guard(const log_redaction_guard&) = delete;
  log_redaction_guard(log_redaction_guard&&) = delete;
  auto operator=(const log_redaction_guard&) -> log_redaction_guard& = delete;
  auto operator=(log_redaction_guard&&) -> log_redaction_guard& = delete;

  ~log_redaction_guard()
  {
    core::logger::set_log_redaction(enabled_);
  }

private:
  bool enabled_{ core::logger::is_log_redaction_enabled() };
};

auto
startup_lines(const captured_log& log) -> std::vector<std::string>
{
  return log.lines(couchbase::logger::log_level::info, "SDK started:");
}

auto
credentials_for(std::string_view secret) -> core::cluster_credentials
{
  core::cluster_credentials credentials;
  credentials.username = "Administrator";
  credentials.password = std::string{ secret };
  credentials.allowed_sasl_mechanisms = { "PLAIN" };
  return credentials;
}

// A core cluster with its own IO thread, closed when it goes out of scope.
class core_cluster
{
public:
  core_cluster()
  {
    thread_ = std::thread([this]() {
      io_.run();
    });
  }

  core_cluster(const core_cluster&) = delete;
  core_cluster(core_cluster&&) = delete;
  auto operator=(const core_cluster&) -> core_cluster& = delete;
  auto operator=(core_cluster&&) -> core_cluster& = delete;

  ~core_cluster()
  {
    close();
    work_.reset();
    thread_.join();
  }

  // Starts the open; the returned future holds its result.
  auto open(const std::string& connection_string,
            const core::cluster_credentials& credentials = credentials_for(password))
    -> std::future<std::error_code>
  {
    return open(
      core::origin{ credentials, core::utils::parse_connection_string(connection_string) });
  }

  auto open(core::origin origin) -> std::future<std::error_code>
  {
    auto done = std::make_shared<std::promise<std::error_code>>();
    auto future = done->get_future();
    core_.open(std::move(origin), [done](std::error_code ec) {
      done->set_value(ec);
    });
    return future;
  }

  void close()
  {
    std::promise<void> closed;
    core_.close([&closed]() {
      closed.set_value();
    });
    closed.get_future().wait();
  }

  [[nodiscard]] auto core() const -> const core::cluster&
  {
    return core_;
  }

private:
  asio::io_context io_{};
  asio::executor_work_guard<asio::io_context::executor_type> work_{ asio::make_work_guard(io_) };
  core::cluster core_{ io_ };
  std::thread thread_{};
};

void
wait_for_success(std::future<std::error_code> opened)
{
  assert_eq(opened.wait_for(scaled_budget(10s)), std::future_status::ready, "open completes");
  assert_success(opened.get(), "open against the fake node");
}

void
open_and_wait(core_cluster& cluster, const std::string& connection_string)
{
  wait_for_success(cluster.open(connection_string));
}

auto
too_many_clusters_lines(const captured_log& log) -> std::vector<std::string>
{
  return log.lines(couchbase::logger::log_level::warn, "cluster objects are now open at once");
}

void
each_open_logs_one_startup_line_describing_the_sdk_and_its_settings([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;
  const auto connection_string = node.connection_string() + "?query_timeout=12345";

  core_cluster cluster;
  open_and_wait(cluster, connection_string);

  const auto lines = startup_lines(log);
  assert_eq(lines.size(), std::size_t{ 1 }, "one startup line at INFO for the open");
  const auto& line = lines.front();
  assert_eq(line.rfind("SDK started: couchbase-cxx-client " + core::meta::sdk_semver() + " (", 0),
            std::size_t{ 0 },
            "without a wrapper SDK the line starts with the name and version of this SDK");
  assert_contains(line, "rev=", "the git revision");
  assert_contains(line, "os=", "the operating system");
  const auto cpus = std::thread::hardware_concurrency();
  assert_contains(
    line, "cpus=" + (cpus == 0 ? std::string{ "unknown" } : std::to_string(cpus)), "the CPU count");
  assert_contains(line, "open_clusters=1", "the clusters open in the process");
  assert_contains(line, connection_string, "the connection string");
  assert_contains(line, R"("query_timeout":"12345ms")", "an option from the connection string");
  assert_contains(line, R"("enable_lazy_connections":false)", "an option at its default");
  assert_contains(line, R"("eventing_threshold":"1000ms")", "a nested option");

  const auto hellos = node.hellos_by_client();
  assert_eq(hellos.size(), std::size_t{ 1 }, "every HELLO carries the same client id");
  assert_contains(line,
                  "instance=" + hellos.begin()->first,
                  "the instance id as the client half of the HELLO connection id");
}

void
a_closed_cluster_is_no_longer_counted([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;
  {
    core_cluster first;
    open_and_wait(first, node.connection_string());
  }
  core_cluster second;
  open_and_wait(second, node.connection_string());

  const auto lines = startup_lines(log);
  assert_eq(lines.size(), std::size_t{ 2 }, "one startup line per open");
  assert_contains(lines.back(), "open_clusters=1", "the closed cluster is not counted");
}

void
a_failed_open_is_no_longer_counted([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;
  {
    // The TLS context fails to load the trust certificate, before any connection is made.
    core_cluster failed;
    auto opened =
      failed.open("couchbases://127.0.0.1?trust_certificate=/nonexistent/startup-lines/ca.pem");
    assert_eq(opened.wait_for(scaled_budget(10s)), std::future_status::ready, "open completes");
    assert_true(static_cast<bool>(opened.get()), "the open fails");

    core_cluster second;
    open_and_wait(second, node.connection_string());
    const auto lines = startup_lines(log);
    assert_eq(lines.size(), std::size_t{ 2 }, "one startup line per open, failed or not");
    assert_contains(lines.back(), "open_clusters=1", "the failed open is not counted");
  }
}

void
a_cluster_destroyed_without_a_close_is_no_longer_counted([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;
  {
    // The io_context never runs, so the open stops at its DNS SRV lookup and holds no connection.
    asio::io_context io{};
    const core::cluster dropped{ io };
    dropped.open(
      core::origin{ credentials_for(password),
                    core::utils::parse_connection_string("couchbase://startup-lines.invalid") },
      [](std::error_code) {
      });
  }
  core_cluster next;
  open_and_wait(next, node.connection_string());

  const auto lines = startup_lines(log);
  assert_eq(lines.size(), std::size_t{ 2 }, "one startup line per open");
  assert_contains(lines.back(), "open_clusters=1", "the destroyed cluster is not counted");
}

// Regression: JSON has no NaN, so the options document threw out of open() before the startup line
// was logged.
void
a_compression_ratio_that_is_not_a_number_does_not_fail_the_open([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;
  auto connection_string = core::utils::parse_connection_string(node.connection_string());
  connection_string.options.compression_min_ratio = std::numeric_limits<double>::quiet_NaN();

  core_cluster cluster;
  wait_for_success(cluster.open(core::origin{ credentials_for(password), connection_string }));

  const auto lines = startup_lines(log);
  assert_eq(lines.size(), std::size_t{ 1 }, "one startup line at INFO for the open");
  assert_contains(lines.front(), R"("compression_min_ratio":"nan")", "the ratio in effect");
}

void
a_second_open_cluster_logs_one_warning_with_the_count_and_the_limit([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  captured_log log;
  {
    core_cluster first;
    open_and_wait(first, node.connection_string());
    assert_true(too_many_clusters_lines(log).empty(), "one open cluster is within the limit");

    core_cluster second;
    open_and_wait(second, node.connection_string());
    const auto lines = too_many_clusters_lines(log);
    assert_eq(lines.size(), std::size_t{ 1 }, "one warning at WARN for the second cluster");
    assert_contains(lines.front(), "2 cluster objects", "the count");
    assert_contains(lines.front(), "limit of 1", "the limit");
    assert_contains(lines.front(), "reuse a single cluster object", "the advice to reuse");
    assert_contains(lines.front(), "close each one", "the advice to close");
    assert_contains(lines.front(), "max_allowed_instances", "how to raise the limit");
  }
  log.clear();
  core_cluster third;
  open_and_wait(third, node.connection_string());
  assert_true(too_many_clusters_lines(log).empty(),
              "an open after both clusters closed is within the limit");
}

void
max_allowed_instances_raises_the_limit([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;

  core_cluster first;
  open_and_wait(first, node.connection_string());

  core_cluster from_connection_string;
  open_and_wait(from_connection_string, node.connection_string() + "?max_allowed_instances=3");

  couchbase::cluster_options options{ couchbase::password_authenticator::ldap_compatible(
    "Administrator", std::string{ password }) };
  options.behavior().max_allowed_instances(3);
  core_cluster from_options;
  wait_for_success(
    from_options.open(core::impl::options_to_origin(node.connection_string(), options.build())));

  assert_eq(startup_lines(log).size(), std::size_t{ 3 }, "three clusters open");
  assert_true(too_many_clusters_lines(log).empty(),
              "a limit of 3 from either source suppresses the warning");

  core_cluster from_both;
  wait_for_success(from_both.open(core::impl::options_to_origin(
    node.connection_string() + "?max_allowed_instances=2", options.build())));
  const auto lines = too_many_clusters_lines(log);
  assert_eq(lines.size(), std::size_t{ 1 }, "the fourth cluster is over the limit");
  assert_contains(lines.front(), "limit of 2", "the connection string overrides the options");
}

void
a_limit_of_zero_disables_the_warning([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;
  const auto connection_string = node.connection_string() + "?max_allowed_instances=0";

  core_cluster first;
  open_and_wait(first, connection_string);
  core_cluster second;
  open_and_wait(second, connection_string);

  assert_eq(startup_lines(log).size(), std::size_t{ 2 }, "two clusters open");
  assert_true(too_many_clusters_lines(log).empty(), "no warning");
}

// Regression: a close() between open()'s stopped_ check and its count left the count one too
// high. With log redaction on, dump_configuration makes open() log a warning inside that window,
// and the log callback closes the cluster from there.
void
a_close_during_open_leaves_the_count_unchanged([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const log_redaction_guard redaction;
  // Declared before the cluster: its IO thread uses them until the cluster is destroyed.
  std::promise<void> closed;
  std::atomic_bool close_requested{ false };
  const core_cluster* target{ nullptr };
  const captured_log log{ [&](std::string_view msg) {
    if (msg.find("dump_configuration") != std::string_view::npos &&
        !close_requested.exchange(true)) {
      target->core().close([&closed]() {
        closed.set_value();
      });
    }
  } };
  core_cluster closed_during_open;
  target = &closed_during_open;

  auto opened = closed_during_open.open(node.connection_string() +
                                        "?dump_configuration=true&log_redaction=true");
  assert_eq(opened.wait_for(scaled_budget(10s)), std::future_status::ready, "open completes");
  assert_true(close_requested.load(), "the close ran inside open()");
  assert_eq(
    closed.get_future().wait_for(scaled_budget(10s)), std::future_status::ready, "close completes");
  assert_error(opened.get(), errc::network::cluster_closed, "the open sees the close");

  core_cluster next;
  open_and_wait(next, node.connection_string());
  const auto lines = startup_lines(log);
  assert_eq(lines.size(), std::size_t{ 1 }, "only the next open logs its startup line");
  assert_contains(lines.back(), "open_clusters=1", "the closed cluster is not counted");
}

// RFC 0087 defines the connection string as system data. The options are a JSON document that
// carries user_agent_extra, which the application supplies, so they are user data.
void
the_startup_line_tags_the_connection_string_as_system_data_and_options_as_user_data(
  [[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const log_redaction_guard redaction;
  const captured_log log;
  core_cluster cluster;
  open_and_wait(cluster,
                node.connection_string() + "?log_redaction=true&user_agent_extra=private-marker");

  const auto lines = startup_lines(log);
  assert_eq(lines.size(), std::size_t{ 1 }, "one startup line at INFO for the open");
  const auto& line = lines.front();
  assert_contains(line,
                  "connection_string=\"<sd>" + node.connection_string() +
                    "?log_redaction=true&user_agent_extra=private-marker</sd>\"",
                  "the whole connection string is system data");
  const auto options = line.find("config=<ud>{");
  assert_true(options != std::string::npos, "the options are user data");
  const auto options_end = line.find("</ud>", options);
  assert_true(options_end != std::string::npos, "the tag around the options is closed");
  assert_true(line.find("private-marker", options) < options_end,
              "user_agent_extra lies inside <ud>...</ud>");
}

void
the_startup_line_tags_an_absent_connection_string_as_system_data([[maybe_unused]] context& ctx)
{
  const fake_kv_node node;
  const log_redaction_guard redaction;
  core::logger::set_log_redaction(true);
  const captured_log log;
  core_cluster cluster;
  [[maybe_unused]] const auto opened =
    cluster.open(core::origin{ credentials_for("password"), "127.0.0.1", node.port(), {} });

  const auto lines = startup_lines(log);
  assert_eq(lines.size(), std::size_t{ 1 }, "one startup line at INFO for the open");
  assert_contains(
    lines.front(), "connection_string=\"<sd></sd>\"", "no connection string, no user data");
}

// open() accepts a connection string that does not parse, and one with an unknown option. Either
// can hold a misplaced password, which redaction of user data has to remove.
void
the_startup_line_tags_a_connection_string_that_does_not_parse_cleanly_as_user_data(
  [[maybe_unused]] context& ctx)
{
  const fake_kv_node node;
  const log_redaction_guard redaction;
  core::logger::set_log_redaction(true);
  for (const std::string& connection_string : {
         std::string{ "couchbase://alice.invalid:private-marker@127.0.0.1" },
         node.connection_string() + "?password=private-marker",
         node.connection_string() + "?query_timeout=private-marker",
       }) {
    const captured_log log;
    core_cluster cluster;
    const auto opened = cluster.open(connection_string);
    const auto lines = startup_lines(log);
    assert_eq(lines.size(), std::size_t{ 1 }, "one startup line for " + connection_string);
    assert_contains(lines.front(),
                    "connection_string=\"<ud>" + connection_string + "</ud>\"",
                    "the whole connection string is user data");
  }
}

#ifndef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
void
the_error_for_a_build_without_couchbase2_tags_the_connection_string_by_how_it_parses(
  [[maybe_unused]] context& ctx)
{
  const log_redaction_guard redaction;
  core::logger::set_log_redaction(true);
  for (const auto& [connection_string, tag] : std::vector<std::pair<std::string, std::string>>{
         { "couchbase2://127.0.0.1", "sd" },
         { "couchbase2://127.0.0.1?password=private-marker", "ud" },
       }) {
    const captured_log log;
    core_cluster cluster;
    auto opened = cluster.open(connection_string);
    assert_eq(opened.wait_for(scaled_budget(10s)), std::future_status::ready, "open completes");
    assert_eq(opened.get(),
              std::error_code{ errc::common::feature_not_available },
              "the open fails without couchbase2 support");
    const auto lines =
      log.lines(couchbase::logger::log_level::error, "this build has no couchbase2 support");
    assert_eq(lines.size(), std::size_t{ 1 }, "one error for " + connection_string);
    assert_contains(lines.front(),
                    "cannot open \"<" + tag + ">" + connection_string + "</" + tag + ">\"",
                    "the tag on the connection string");
  }
}
#endif

auto
warnings_containing(const captured_log& log, std::string_view text) -> std::vector<std::string>
{
  return log.lines(couchbase::logger::log_level::warn, text);
}

void
disabled_verification_warns_once_per_open_and_not_on_a_credential_update(
  [[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;

  // A JWT requires TLS, so updating it rebuilds the TLS context. The node speaks no TLS, and the
  // bootstrap keeps retrying until the close.
  core::cluster_credentials credentials;
  credentials.jwt_token = "first.startup-lines.jwt";
  core_cluster cluster;
  cluster.open("couchbases://" + node.address() + "?tls_verify=none&bootstrap_timeout=60000",
               credentials);

  const auto lines = warnings_containing(log, "verification is disabled");
  assert_eq(lines.size(), std::size_t{ 1 }, "one warning at WARN for the open");
  assert_contains(lines.front(), "tls_verify=none", "the setting that disables verification");

  credentials.jwt_token = "second.startup-lines.jwt";
  assert_success(cluster.core().update_credentials(credentials).ec, "credential update");
  assert_eq(warnings_containing(log, "verification is disabled").size(),
            std::size_t{ 1 },
            "no warning for the credential update");
}

void
a_capella_hostname_without_tls_warns_once_per_open_and_not_on_a_credential_update(
  [[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;

  // The open bootstraps from the fake node, so the Capella hostname is never resolved.
  core_cluster cluster;
  open_and_wait(cluster,
                "couchbase://" + node.address() +
                  ",cb.startup-lines.cloud.couchbase.com?preserve_bootstrap_nodes_order=true");

  const auto lines = warnings_containing(log, "Capella hostname");
  assert_eq(lines.size(), std::size_t{ 1 }, "one warning at WARN for the open");
  assert_contains(lines.front(), "enable_tls=false", "the setting that leaves TLS off");
  assert_contains(lines.front(), "couchbases://", "how to enable TLS");

  assert_success(
    cluster.core().update_credentials(credentials_for("startup-line-updated-password")).ec,
    "credential update");
  assert_eq(warnings_containing(log, "Capella hostname").size(),
            std::size_t{ 1 },
            "no warning for the credential update");
}

// Opens `connection_string`, whose DNS SRV records are those of `dns`, and returns once a line
// containing `text` is logged or the budget runs out.
void
open_through_dns_srv(core_cluster& cluster,
                     const captured_log& log,
                     const loopback_dns_srv_server& dns,
                     const std::string& connection_string,
                     std::string_view text)
{
  auto parsed = core::utils::parse_connection_string(connection_string);
  parsed.options.dns_config = { "127.0.0.1", dns.port(), scaled_budget(5s) };
  parsed.options.preserve_bootstrap_nodes_order = true;
  cluster.open(core::origin{ credentials_for(password), parsed });
  const auto deadline = std::chrono::steady_clock::now() + scaled_budget(10s);
  while (warnings_containing(log, text).empty() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(5ms);
  }
}

// Regression: the open looked for a Capella host in the connection string, and the TLS context in
// the DNS SRV targets, so verification was off with no warning.
void
disabled_verification_warns_when_dns_srv_replaces_a_capella_hostname([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  loopback_dns_srv_server dns{ "127.0.0.1", node.port() };
  dns.start();
  const captured_log log;
  core_cluster cluster;
  open_through_dns_srv(cluster,
                       log,
                       dns,
                       "couchbases://cb.startup-lines.cloud.couchbase.com?tls_verify=none",
                       "verification is disabled");
  assert_eq(warnings_containing(log, "verification is disabled").size(),
            std::size_t{ 1 },
            "one warning at WARN for the open");
}

void
verification_enforced_for_a_dns_srv_target_on_capella_is_not_reported_as_disabled(
  [[maybe_unused]] context& ctx)
{
  // The first target completes the TCP connection and never answers, so the bootstrap does not move
  // on and resolve the Capella hostname.
  asio::io_context io{};
  const asio::ip::tcp::acceptor silent{ io, { asio::ip::make_address("127.0.0.1"), 0 } };
  loopback_dns_srv_server dns{ "127.0.0.1", silent.local_endpoint().port() };
  dns.add_target("node.startup-lines.cloud.couchbase.com", 11207);
  dns.start();
  const captured_log log;
  core_cluster cluster;
  open_through_dns_srv(cluster,
                       log,
                       dns,
                       "couchbases://startup-lines.invalid?tls_verify=none",
                       "enforcing peer verification");
  assert_eq(warnings_containing(log, "enforcing peer verification").size(),
            std::size_t{ 1 },
            "one warning that the setting is overridden");
  assert_true(warnings_containing(log, "verification is disabled").empty(),
              "no warning that verification is disabled");
}

void
a_dns_srv_target_on_capella_without_tls_warns_once([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  // The first target takes the connection, so the Capella hostname is never resolved.
  loopback_dns_srv_server dns{ "127.0.0.1", node.port() };
  dns.add_target("node.startup-lines.cloud.couchbase.com", 11210);
  dns.start();
  const captured_log log;
  core_cluster cluster;
  open_through_dns_srv(cluster, log, dns, "couchbase://startup-lines.invalid", "Capella hostname");
  assert_eq(warnings_containing(log, "Capella hostname").size(),
            std::size_t{ 1 },
            "one warning at WARN for the open");
}

// Counts the connections it accepts. A tls_relay connects here only after a completed handshake.
class connection_counter
{
public:
  connection_counter()
  {
    accept();
    thread_ = std::thread([this]() {
      io_.run();
    });
  }

  connection_counter(const connection_counter&) = delete;
  connection_counter(connection_counter&&) = delete;
  auto operator=(const connection_counter&) -> connection_counter& = delete;
  auto operator=(connection_counter&&) -> connection_counter& = delete;

  ~connection_counter()
  {
    io_.stop();
    thread_.join();
  }

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  [[nodiscard]] auto count() const -> std::size_t
  {
    return count_;
  }

private:
  void accept()
  {
    acceptor_.async_accept([this](std::error_code ec, const asio::ip::tcp::socket& /* socket */) {
      if (ec) {
        return;
      }
      ++count_;
      accept();
    });
  }

  asio::io_context io_{ 1 };
  asio::ip::tcp::acceptor acceptor_{ io_, { asio::ip::make_address("127.0.0.1"), 0 } };
  std::uint16_t port_{ acceptor_.local_endpoint().port() };
  std::atomic_size_t count_{ 0 };
  std::thread thread_{};
};

constexpr std::string_view capella_hostname{ "cb.startup-lines.cloud.couchbase.com" };

auto
jwt_credentials(const std::string& token) -> core::cluster_credentials
{
  core::cluster_credentials credentials;
  credentials.jwt_token = token;
  return credentials;
}

// Opens over TLS, with a JWT by default. The connection string lists the relay and then
// `other_seeds`. The configuration that the node serves lists the relay and then `other_nodes`. A
// relay listens on IPv4 only, and localhost can resolve to ::1 first.
void
open_over_tls(
  core_cluster& cluster,
  fake_kv_node& node,
  const tls_relay& relay,
  const std::string& other_seeds,
  const std::string& other_nodes,
  const std::string& tls_verify,
  const core::cluster_credentials& credentials = jwt_credentials("first.startup-lines.jwt"))
{
  constexpr std::uint8_t get_cluster_config{ 0xb5 };
  const auto port = std::to_string(relay.port());
  node.answer(
    get_cluster_config,
    0x00,
    R"({"rev":1,"nodesExt":[{"thisNode":true,"hostname":"127.0.0.1","services":{"kvSSL":)" + port +
      "}}" + other_nodes + "]}");
  auto parsed = core::utils::parse_connection_string(
    "couchbases://127.0.0.1:" + port + other_seeds + "?tls_verify=" + tls_verify +
    "&ip_protocol=force_ipv4&preserve_bootstrap_nodes_order=true");
  parsed.options.trust_certificate_value = std::string{ tls_relay::certificate };
  parsed.options.bootstrap_timeout = scaled_budget(10s);
  parsed.options.connect_timeout = scaled_budget(2s);
  wait_for_success(cluster.open(core::origin{ credentials, parsed }));
}

// The connection string names a Capella host, and the cluster configuration replaces it.
void
open_over_tls_and_leave_capella(core_cluster& cluster,
                                fake_kv_node& node,
                                const tls_relay& relay,
                                const std::string& other_nodes = {},
                                const std::string& tls_verify = "none")
{
  open_over_tls(
    cluster, node, relay, "," + std::string{ capella_hostname }, other_nodes, tls_verify);
}

auto
management_node(const std::string& hostname, const tls_relay& relay) -> std::string
{
  return R"(,{"hostname":")" + hostname + R"(","services":{"mgmtSSL":)" +
         std::to_string(relay.port()) + "}}";
}

void
update_jwt(const core_cluster& cluster, const std::string& token)
{
  assert_success(cluster.core().update_credentials(jwt_credentials(token)).ec, "credential update");
}

// Sends a request to `service`, and returns once a handshake with `relay` has failed or `target`
// has a connection. Fails when neither happens in time. Closing the cluster cancels the request.
void
request_through(const core_cluster& cluster,
                core::service_type service,
                const tls_relay& relay,
                const connection_counter& target)
{
  cluster.core().execute(core::operations::http_noop_request{ service },
                         [](const core::operations::http_noop_response& /* resp */) {
                         });
  const auto deadline = std::chrono::steady_clock::now() + scaled_budget(3s);
  while (relay.failed_handshakes() == 0 && target.count() == 0 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(5ms);
  }
  assert_true(relay.failed_handshakes() > 0 || target.count() > 0,
              "a handshake completes or fails before the deadline");
}

// Regression: the update looked for a Capella host in the cluster configuration, and accepted any
// certificate afterwards.
void
a_credential_update_keeps_the_verification_enforced_for_capella([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const tls_relay relay{ node.port() };
  const connection_counter management;
  // The certificate of the relay names 127.0.0.1 and not localhost.
  const tls_relay mismatched{ management.port() };
  const captured_log log;
  core_cluster cluster;
  open_over_tls_and_leave_capella(cluster, node, relay, management_node("localhost", mismatched));

  update_jwt(cluster, "second.startup-lines.jwt");
  request_through(cluster, core::service_type::management, mismatched, management);

  assert_true(mismatched.failed_handshakes() > 0, "the client refuses the certificate");
  assert_eq(management.count(), std::size_t{ 0 }, "no handshake completes");
  assert_eq(warnings_containing(log, "enforcing peer verification").size(),
            std::size_t{ 1 },
            "one warning that the setting is overridden");
  assert_true(warnings_containing(log, "verification is disabled").empty(),
              "no warning that verification is disabled");
}

// Regression: the update looked for a Capella host in the cluster configuration, and offered TLS
// 1.2 afterwards.
void
a_credential_update_keeps_tls_v1_2_disabled_for_capella([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const tls_relay relay{ node.port() };
  const connection_counter management;
  const tls_relay without_tls_v1_3{ management.port(), [](asio::ssl::context& tls) {
                                     tls.set_options(asio::ssl::context::no_tlsv1_3);
                                   } };
  const connection_counter query;
  // BoringSSL uses no version above a disabled one that follows an enabled one, so the older
  // versions are disabled as well.
  const tls_relay only_tls_v1_3{ query.port(), [](asio::ssl::context& tls) {
                                  tls.set_options(asio::ssl::context::no_tlsv1 |
                                                  asio::ssl::context::no_tlsv1_1 |
                                                  asio::ssl::context::no_tlsv1_2);
                                } };
  core_cluster cluster;
  open_over_tls_and_leave_capella(cluster,
                                  node,
                                  relay,
                                  management_node("127.0.0.1", without_tls_v1_3) +
                                    R"(,{"hostname":"127.0.0.1","services":{"n1qlSSL":)" +
                                    std::to_string(only_tls_v1_3.port()) + "}}",
                                  "peer");

  update_jwt(cluster, "second.startup-lines.jwt");
  request_through(cluster, core::service_type::management, without_tls_v1_3, management);

  assert_true(without_tls_v1_3.failed_handshakes() > 0, "the client does not offer TLS 1.2");
  assert_eq(management.count(), std::size_t{ 0 }, "no handshake completes");

  request_through(cluster, core::service_type::query, only_tls_v1_3, query);
  assert_true(query.count() > 0, "the client still offers TLS 1.3");
}

// The open and the update overlap: the update reads whether a bootstrap host is on Capella before
// the open records it, and installs its TLS context after that.
void
a_credential_update_during_the_open_keeps_the_verification_enforced_for_capella(
  [[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const tls_relay relay{ node.port() };
  const connection_counter management;
  const tls_relay mismatched{ management.port() };

  // Declared before the cluster: its threads use them until the cluster is destroyed.
  std::promise<void> open_paused;
  std::promise<void> resume_open;
  std::promise<void> update_paused;
  std::promise<void> resume_update;
  std::atomic_bool pause_open{ true };
  std::atomic_bool pause_update{ true };
  const captured_log log{ [&](std::string_view msg) {
    if (msg.find("enforcing peer verification") != std::string_view::npos &&
        pause_open.exchange(false)) {
      open_paused.set_value();
      resume_open.get_future().wait();
    } else if (msg.find("use TLS certificate passed through") != std::string_view::npos &&
               pause_update.exchange(false)) {
      update_paused.set_value();
      resume_update.get_future().wait();
    }
  } };
  core_cluster cluster;

  auto opened = std::async(std::launch::async, [&]() {
    open_over_tls_and_leave_capella(cluster, node, relay, management_node("localhost", mismatched));
  });
  const auto open_status = open_paused.get_future().wait_for(scaled_budget(3s));
  auto updated = std::async(std::launch::async, [&]() {
    return cluster.core().update_credentials(jwt_credentials("second.startup-lines.jwt")).ec;
  });
  const auto update_status = update_paused.get_future().wait_for(scaled_budget(3s));
  // The open logs the same line as the update, and must not pause there.
  pause_update = false;
  resume_open.set_value();
  opened.wait();
  resume_update.set_value();
  const auto update_ec = updated.get();

  opened.get();
  assert_eq(open_status, std::future_status::ready, "the open pauses before it records the host");
  assert_eq(update_status, std::future_status::ready, "the update pauses in its TLS setup");
  assert_success(update_ec, "credential update");

  request_through(cluster, core::service_type::management, mismatched, management);
  assert_true(mismatched.failed_handshakes() > 0, "the client refuses the certificate");
  assert_eq(management.count(), std::size_t{ 0 }, "no handshake completes");
}

// The update installs its TLS context before the open records whether a bootstrap host is on
// Capella. The open replaces that context with its own.
void
the_open_enforces_the_verification_for_capella_after_an_earlier_credential_update(
  [[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const tls_relay relay{ node.port() };
  const connection_counter management;
  const tls_relay mismatched{ management.port() };
  // Declared before the cluster: its IO thread uses them until the cluster is destroyed.
  std::atomic_bool update{ true };
  std::error_code update_ec{ errc::common::request_canceled };
  const core_cluster* target{ nullptr };
  const captured_log log{ [&](std::string_view msg) {
    if (msg.find("enforcing peer verification") != std::string_view::npos &&
        update.exchange(false)) {
      update_ec = target->core().update_credentials(jwt_credentials("second.startup-lines.jwt")).ec;
    }
  } };
  core_cluster cluster;
  target = &cluster;
  open_over_tls_and_leave_capella(cluster, node, relay, management_node("localhost", mismatched));
  assert_success(update_ec, "credential update");

  request_through(cluster, core::service_type::management, mismatched, management);
  assert_true(mismatched.failed_handshakes() > 0, "the client refuses the certificate");
  assert_eq(management.count(), std::size_t{ 0 }, "no handshake completes");
}

// The certificate and key of tls_relay as files, which client certificate credentials need.
class client_certificate_files
{
public:
  client_certificate_files()
  {
    std::filesystem::create_directories(directory_);
    std::ofstream{ directory_ / "client.pem" } << tls_relay::certificate;
    std::ofstream{ directory_ / "client.key" } << tls_relay::private_key;
  }

  client_certificate_files(const client_certificate_files&) = delete;
  client_certificate_files(client_certificate_files&&) = delete;
  auto operator=(const client_certificate_files&) -> client_certificate_files& = delete;
  auto operator=(client_certificate_files&&) -> client_certificate_files& = delete;

  ~client_certificate_files()
  {
    std::error_code ignored;
    std::filesystem::remove_all(directory_, ignored);
  }

  [[nodiscard]] auto credentials() const -> core::cluster_credentials
  {
    core::cluster_credentials credentials;
    credentials.certificate_path = (directory_ / "client.pem").string();
    credentials.key_path = (directory_ / "client.key").string();
    return credentials;
  }

private:
  std::filesystem::path directory_{ std::filesystem::temp_directory_path() /
                                    ("startup-lines-" +
                                     core::uuid::to_string(core::uuid::random())) };
};

void
a_client_certificate_update_keeps_the_verification_enforced_for_capella(
  [[maybe_unused]] context& ctx)
{
  const client_certificate_files files;
  fake_kv_node node;
  const tls_relay relay{ node.port() };
  const connection_counter management;
  const tls_relay mismatched{ management.port() };
  core_cluster cluster;
  open_over_tls(cluster,
                node,
                relay,
                "," + std::string{ capella_hostname },
                management_node("localhost", mismatched),
                "none",
                files.credentials());

  assert_success(cluster.core().update_credentials(files.credentials()).ec, "credential update");
  request_through(cluster, core::service_type::management, mismatched, management);

  assert_true(mismatched.failed_handshakes() > 0, "the client refuses the certificate");
  assert_eq(management.count(), std::size_t{ 0 }, "no handshake completes");
}

// A Capella host that only the cluster configuration lists does not change the setting.
void
a_credential_update_keeps_the_verification_disabled_without_a_capella_seed(
  [[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const tls_relay relay{ node.port() };
  const connection_counter management;
  const tls_relay mismatched{ management.port() };
  core_cluster cluster;
  open_over_tls(cluster,
                node,
                relay,
                "",
                R"(,{"hostname":")" + std::string{ capella_hostname } +
                  R"(","services":{"kvSSL":11207}})" + management_node("localhost", mismatched),
                "none");

  update_jwt(cluster, "second.startup-lines.jwt");
  request_through(cluster, core::service_type::management, mismatched, management);

  assert_true(management.count() > 0, "the client accepts the certificate");
}

void
a_credential_update_keeps_tls_v1_2_enabled_without_a_capella_seed([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const tls_relay relay{ node.port() };
  const connection_counter management;
  const tls_relay without_tls_v1_3{ management.port(), [](asio::ssl::context& tls) {
                                     tls.set_options(asio::ssl::context::no_tlsv1_3);
                                   } };
  core_cluster cluster;
  open_over_tls(cluster,
                node,
                relay,
                "",
                R"(,{"hostname":")" + std::string{ capella_hostname } +
                  R"(","services":{"kvSSL":11207}})" +
                  management_node("127.0.0.1", without_tls_v1_3),
                "peer");

  update_jwt(cluster, "second.startup-lines.jwt");
  request_through(cluster, core::service_type::management, without_tls_v1_3, management);

  assert_true(management.count() > 0, "the client still offers TLS 1.2");
}

// The update has been applied when the log callback throws.
void
a_log_callback_that_throws_on_the_update_line_does_not_stop_the_reauthentication(
  [[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const tls_relay relay{ node.port() };
  const captured_log log{ [](std::string_view msg) {
    if (msg.find("Credentials updated:") != std::string_view::npos) {
      throw std::runtime_error("from the log callback");
    }
  } };
  core_cluster cluster;
  open_over_tls_and_leave_capella(cluster, node, relay);

  update_jwt(cluster, "second.startup-lines.jwt");
  assert_eq(log.lines(couchbase::logger::log_level::info, "Credentials updated:").size(),
            std::size_t{ 1 },
            "the callback received the line");

  const auto deadline = std::chrono::steady_clock::now() + scaled_budget(1s);
  while (log.lines(couchbase::logger::log_level::trace, "starting reauthentication").empty() &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(5ms);
  }
  assert_eq(log.lines(couchbase::logger::log_level::trace, "starting reauthentication").size(),
            std::size_t{ 1 },
            "the session reauthenticates");
}

// The log callback closes the cluster while the update builds its TLS context.
void
a_credential_update_rejected_by_a_close_logs_no_line([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const tls_relay relay{ node.port() };
  // Declared before the cluster: its IO thread uses them until the cluster is destroyed.
  std::atomic_bool updating{ false };
  const core_cluster* target{ nullptr };
  const captured_log log{ [&](std::string_view msg) {
    if (msg.find("use TLS certificate passed through") != std::string_view::npos &&
        updating.exchange(false)) {
      target->core().close([]() {
      });
    }
  } };
  core_cluster cluster;
  target = &cluster;
  open_over_tls_and_leave_capella(cluster, node, relay);

  updating = true;
  core::cluster_credentials credentials;
  credentials.jwt_token = "second.startup-lines.jwt";
  assert_error(cluster.core().update_credentials(credentials).ec,
               errc::network::cluster_closed,
               "the close rejects the update");
  assert_true(log.lines(couchbase::logger::log_level::info, "Credentials updated:").empty(),
              "no line for an update that was not applied");
}

#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
// Regression: a Capella host among the nodes suppressed the warning, although couchbase2 connects
// to the first node only.
void
couchbase2_warns_about_the_endpoint_it_connects_to([[maybe_unused]] context& ctx)
{
  const captured_log log;
  core_cluster unverified;
  wait_for_success(unverified.open("couchbase2://127.0.0.1,cb.startup-lines.cloud.couchbase.com"
                                   "?tls_verify=none&preserve_bootstrap_nodes_order=true"));
  assert_eq(warnings_containing(log, "verification is disabled").size(),
            std::size_t{ 1 },
            "one warning at WARN for the open");

  core_cluster enforced;
  wait_for_success(
    enforced.open("couchbase2://cb.startup-lines.cloud.couchbase.com?tls_verify=none"));
  assert_eq(warnings_containing(log, "enforcing peer verification").size(),
            std::size_t{ 1 },
            "one warning that the setting is overridden");
  assert_eq(warnings_containing(log, "verification is disabled").size(),
            std::size_t{ 1 },
            "no warning that verification is disabled for Capella");
}

void
couchbase2_warns_when_tls_v1_2_cannot_be_disabled([[maybe_unused]] context& ctx)
{
  const captured_log log;
  core_cluster unrestricted;
  wait_for_success(unrestricted.open("couchbase2://127.0.0.1"));
  assert_true(warnings_containing(log, "tls_disable_v1_2").empty(), "the option is not set");

  auto parsed =
    core::utils::parse_connection_string("couchbase2://127.0.0.1?tls_disable_v1_2=true");
  parsed.options.enable_tls = false;
  core_cluster plaintext;
  wait_for_success(plaintext.open(core::origin{ core::cluster_credentials{}, parsed }));
  assert_true(warnings_containing(log, "tls_disable_v1_2").empty(), "the connection has no TLS");

  core_cluster restricted;
  wait_for_success(restricted.open("couchbase2://127.0.0.1?tls_disable_v1_2=true"));
  assert_eq(warnings_containing(log, "tls_disable_v1_2").size(),
            std::size_t{ core::protostellar::can_disable_tls_v1_2() ? 0U : 1U },
            "one warning, only where gRPC offers TLS 1.2 regardless");
}
#endif

void
no_line_holds_the_password([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;
  constexpr std::string_view updated_password{ "startup-line-updated-password" };

  core_cluster cluster;
  open_and_wait(cluster, node.connection_string());
  assert_success(cluster.core().update_credentials(credentials_for(updated_password)).ec,
                 "credential update");
  cluster.close();

  const auto entries = log.entries();
  assert_true(!startup_lines(log).empty(), "the startup line was captured");
  for (const auto& entry : entries) {
    assert_true(entry.message.find(password) == std::string::npos &&
                  entry.message.find(updated_password) == std::string::npos,
                "no line holds a password: " + entry.message);
  }
}

void
the_startup_line_omits_a_telemetry_endpoint_that_can_hold_credentials([[maybe_unused]] context& ctx)
{
  for (const std::string endpoint : {
         "ws://alice:endpoint-secret@127.0.0.1:1/collect",
         "ws://endpoint-secret@127.0.0.1:1/collect",
         "ws://127.0.0.1:1/collect%3Ftoken%3Dendpoint-secret",
         "ws://127.0.0.1%3Ftoken%3Dendpoint-secret",
         "ws://alice%253Aendpoint-secret%2540127.0.0.1",
       }) {
    fake_kv_node node;
    const captured_log log;
    core_cluster cluster;
    open_and_wait(cluster,
                  node.connection_string() + "?app_telemetry_endpoint=" + endpoint +
                    "&query_timeout=12345");
    cluster.close();

    const auto lines = startup_lines(log);
    assert_eq(lines.size(), std::size_t{ 1 }, "the startup line was captured");
    assert_contains(
      lines.front(), R"("app_telemetry_endpoint":"<invalid>")", "the setting is marked");
    for (const auto& entry : log.entries()) {
      assert_true(entry.message.find("endpoint-secret") == std::string::npos,
                  "no line holds the secret of " + endpoint + ": " + entry.message);
    }
  }
}

// An unescaped '&', '?', '=' or '%' in the value can make the connection string malformed, and
// open() does not refuse such a string.
void
the_startup_line_omits_the_rest_of_a_malformed_connection_string([[maybe_unused]] context& ctx)
{
  for (const std::string endpoint : {
         "ws://127.0.0.1:1/collect?a=1&token=endpoint-secret",
         "ws://alice:pa&endpoint-secret@127.0.0.1:1",
         "ws://alice:12&endpoint-secret@127.0.0.1:1",
         "ws://127.0.0.1:1/endpoint-secret%",
         "ws://127.0.0.1:1/app_telemetry_endpoint=endpoint-secret",
       }) {
    const captured_log log;
    const auto input = "couchbase://127.0.0.1:1?app_telemetry_endpoint=" + endpoint;
    const auto parsed = core::utils::parse_connection_string(input);
    assert_true(parsed.error.has_value(), "malformed: " + input);
    const core::origin origin{ credentials_for(password), parsed };
    assert_eq(origin.connection_string_for_log(),
              std::string{ "couchbase://127.0.0.1:1?app_telemetry_endpoint=<invalid>" },
              "the value and what follows it are omitted");
    assert_true(origin.to_json().find("endpoint-secret") == std::string::npos,
                "the settings do not hold the secret of " + endpoint);
  }
}

void
the_startup_line_keeps_a_parameter_whose_name_ends_like_the_telemetry_endpoint(
  [[maybe_unused]] context& ctx)
{
  const std::string input{ "couchbase://127.0.0.1:1?x_app_telemetry_endpoint=foo"
                           "&app_telemetry_endpoint=not-a-url&query_timeout=12345" };
  const auto parsed = core::utils::parse_connection_string(input);
  assert_true(!parsed.error.has_value(), "well-formed: " + input);
  const core::origin origin{ credentials_for(password), parsed };
  assert_eq(origin.connection_string_for_log(),
            std::string{ "couchbase://127.0.0.1:1?x_app_telemetry_endpoint=foo"
                         "&app_telemetry_endpoint=<invalid>&query_timeout=12345" },
            "only the value of app_telemetry_endpoint is replaced");
}

void
the_startup_line_holds_a_usable_telemetry_endpoint([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;
  const auto connection_string =
    node.connection_string() +
    "?app_telemetry_endpoint=ws%3A%2F%2F127.0.0.1:1/collect&query_timeout=12345";

  core_cluster cluster;
  open_and_wait(cluster, connection_string);

  const auto lines = startup_lines(log);
  assert_eq(lines.size(), std::size_t{ 1 }, "the startup line was captured");
  assert_contains(lines.front(), connection_string, "the connection string is unchanged");
  assert_contains(lines.front(),
                  R"("app_telemetry_endpoint":"ws://127.0.0.1:1/collect")",
                  "the setting is unchanged");
}

// The JSON object of the startup line.
auto
settings_for(const std::string& connection_string,
             const core::cluster_credentials& credentials = credentials_for(password))
  -> std::string
{
  auto parsed = core::utils::parse_connection_string(connection_string);
  parsed.options.preserve_bootstrap_nodes_order = true;
  return core::origin{ credentials, parsed }.to_json();
}

void
the_startup_line_holds_the_tls_settings_in_effect_for_capella([[maybe_unused]] context& ctx)
{
  const std::string capella{ "cb.startup-lines.cloud.couchbase.com" };
  const auto enforced = settings_for("couchbases://" + capella + "?tls_verify=none");
  assert_contains(enforced, R"("tls_verify":"peer")", "verification is enforced");
  assert_contains(enforced, R"("tls_disable_v1_2":true)", "TLS 1.2 is not offered");

  const auto elsewhere = settings_for("couchbases://127.0.0.1?tls_verify=none");
  assert_contains(elsewhere, R"("tls_verify":"none")", "the requested mode is in effect");
  assert_contains(elsewhere, R"("tls_disable_v1_2":false)", "TLS 1.2 is offered");

  const auto gateway = settings_for("couchbase2://127.0.0.1," + capella + "?tls_verify=none");
  assert_contains(gateway, R"("tls_verify":"none")", "couchbase2 connects to the first node only");
  const auto second_node = settings_for("couchbases://127.0.0.1," + capella + "?tls_verify=none");
  assert_contains(second_node, R"("tls_verify":"peer")", "KV sessions connect to every node");
  const auto capella_gateway =
    settings_for("couchbase2://" + capella + "?tls_verify=none&tls_disable_v1_2=true");
  assert_contains(
    capella_gateway, R"("tls_verify":"peer")", "verification is enforced for couchbase2");
  assert_contains(capella_gateway,
                  core::protostellar::can_disable_tls_v1_2() ? R"("tls_disable_v1_2":true)"
                                                             : R"("tls_disable_v1_2":false)",
                  "couchbase2 disables TLS 1.2 where gRPC can");
  assert_contains(settings_for("couchbase2://" + capella),
                  R"("tls_disable_v1_2":false)",
                  "couchbase2 enforces no TLS version for Capella");

  auto plaintext =
    core::utils::parse_connection_string("couchbase2://127.0.0.1?tls_disable_v1_2=true");
  plaintext.options.enable_tls = false;
  assert_contains(core::origin{ core::cluster_credentials{}, plaintext }.to_json(),
                  R"("tls_disable_v1_2":true)",
                  "without TLS the option is printed as set, whatever the gRPC version");

  auto parsed =
    core::utils::parse_connection_string("couchbase2://127.0.0.1," + capella + "?tls_verify=none");
  parsed.options.preserve_bootstrap_nodes_order = true;
  core::origin advanced{ credentials_for(password), parsed };
  static_cast<void>(advanced.next_address());
  assert_contains(advanced.to_json(), R"("tls_verify":"peer")", "the second node is next");
  static_cast<void>(advanced.next_address());
  assert_contains(advanced.to_json(), R"("tls_verify":"none")", "the first node is next again");
  advanced.set_nodes({});
  assert_contains(advanced.to_json(), R"("tls_verify":"none")", "an origin without nodes");

  const auto without_tls = settings_for("couchbase://" + capella + "?tls_verify=none");
  assert_contains(without_tls, R"("tls_verify":"none")", "nothing is enforced without TLS");
  assert_contains(without_tls, R"("tls_disable_v1_2":false)", "nothing is enforced without TLS");
}

void
the_startup_line_holds_the_settings_in_effect_for_couchbase2([[maybe_unused]] context& ctx)
{
  const std::string options{ "?periodic_stats_mode=log&tls_disable_deprecated_protocols=false" };
  const auto gateway = settings_for("couchbase2://127.0.0.1" + options);
  assert_contains(gateway, R"("mode":"disabled")", "couchbase2 has no periodic statistics");
  assert_contains(gateway,
                  R"("tls_disable_deprecated_protocols":true)",
                  "couchbase2 offers TLS 1.2 and later only");

  const auto classic = settings_for("couchbases://127.0.0.1" + options);
  assert_contains(classic, R"("mode":"log")", "the requested mode is in effect");
  assert_contains(
    classic, R"("tls_disable_deprecated_protocols":false)", "the requested value is in effect");
}

void
the_startup_line_holds_the_credential_type_and_no_credential([[maybe_unused]] context& ctx)
{
  core::cluster_credentials user{};
  user.username = "startup-user";
  user.password = "startup-secret";
  core::cluster_credentials certificate{};
  certificate.certificate_path = "/startup-secret/cert.pem";
  certificate.key_path = "/startup-secret/key.pem";
  core::cluster_credentials jwt{};
  jwt.jwt_token = "startup-secret";
  auto restricted = user;
  restricted.allowed_sasl_mechanisms = { "SCRAM-SHA512" };
  auto restricted_jwt = jwt;
  restricted_jwt.allowed_sasl_mechanisms = { "PLAIN" };
  auto restricted_certificate = certificate;
  restricted_certificate.allowed_sasl_mechanisms = { "PLAIN" };
  core::cluster_credentials no_password{};
  no_password.username = "startup-user";

  struct expectation {
    std::string connection_string;
    core::cluster_credentials credentials;
    std::string text;
  };
  const std::string plain{ "couchbase://127.0.0.1" };
  const std::string tls{ "couchbases://127.0.0.1" };
  for (
    const auto& [connection_string, credentials, text] : std::vector<expectation>{
      { plain,
        user,
        R"({"allowed_sasl_mechanisms":["SCRAM-SHA512","SCRAM-SHA256","SCRAM-SHA1"],"type":"password"})" },
      { tls, user, R"({"allowed_sasl_mechanisms":["PLAIN"],"type":"password"})" },
      { tls, restricted, R"({"allowed_sasl_mechanisms":["SCRAM-SHA512"],"type":"password"})" },
      { tls, jwt, R"({"allowed_sasl_mechanisms":["OAUTHBEARER"],"type":"jwt"})" },
      { tls, restricted_jwt, R"({"allowed_sasl_mechanisms":["PLAIN"],"type":"jwt"})" },
      { tls, certificate, R"({"type":"certificate"})" },
      { tls, restricted_certificate, R"({"type":"certificate"})" },
      { tls, no_password, R"({"allowed_sasl_mechanisms":["PLAIN"],"type":"password"})" },
      { tls, {}, R"({"allowed_sasl_mechanisms":["PLAIN"],"type":"none"})" },
      { plain,
        {},
        R"({"allowed_sasl_mechanisms":["SCRAM-SHA512","SCRAM-SHA256","SCRAM-SHA1"],"type":"none"})" },
      { "couchbase2://127.0.0.1", user, R"({"type":"password"})" },
      { "couchbase2://127.0.0.1", jwt, R"({"type":"jwt"})" },
      { "couchbase2://127.0.0.1", certificate, R"({"type":"certificate"})" },
      { "couchbase2://127.0.0.1", no_password, R"({"type":"none"})" },
      { "couchbase2://127.0.0.1", {}, R"({"type":"none"})" },
    }) {
    const auto settings = settings_for(connection_string, credentials);
    assert_contains(
      settings, R"("credentials":)" + text, "the credentials of " + connection_string);
    assert_true(settings.find("startup-secret") == std::string::npos, "no credential: " + settings);
    assert_true(settings.find("startup-user") == std::string::npos, "no username: " + settings);
  }
}

class unprintable_retry_strategy : public couchbase::retry_strategy
{
public:
  auto retry_after(const couchbase::retry_request& /* request */,
                   couchbase::retry_reason /* reason */) -> couchbase::retry_action override
  {
    return couchbase::retry_action::do_not_retry();
  }

  [[nodiscard]] auto to_string() const -> std::string override
  {
    throw std::runtime_error("unprintable");
  }
};

void
the_startup_line_holds_the_default_retry_strategy([[maybe_unused]] context& ctx)
{
  const auto settings_with = [](std::shared_ptr<couchbase::retry_strategy> strategy) {
    couchbase::cluster_options options{ "user", std::string{ password } };
    options.default_retry_strategy(std::move(strategy));
    return core::impl::options_to_origin("couchbase://127.0.0.1", options.build()).to_json();
  };
  const std::string key{ R"("default_retry_strategy":")" };
  assert_contains(settings_for("couchbase://127.0.0.1"), key + R"(best_effort")", "the default");
  assert_contains(settings_with(couchbase::make_fail_fast_retry_strategy()),
                  key + R"(fail_fast")",
                  "the strategy of the application");
  assert_contains(settings_with(std::make_shared<unprintable_retry_strategy>()),
                  key + R"(unknown")",
                  "a strategy that fails to describe itself");

  auto parsed = core::utils::parse_connection_string("couchbase://127.0.0.1");
  parsed.options.default_retry_strategy_ = nullptr;
  assert_contains(
    core::origin{ credentials_for(password), parsed }.to_json(), key + R"(none")", "no strategy");
}

void
the_startup_line_holds_the_telemetry_backoff_interval_in_effect([[maybe_unused]] context& ctx)
{
  for (const auto& [interval, text] :
       std::vector<std::pair<std::chrono::milliseconds, std::string>>{
         { -1ms, "3600000ms" },
         { 0ms, "3600000ms" },
         { 1ms, "1ms" },
         { 2h, "7200000ms" },
       }) {
    couchbase::cluster_options options{ "user", std::string{ password } };
    options.application_telemetry().backoff_interval(interval);
    assert_contains(
      core::impl::options_to_origin("couchbase://127.0.0.1", options.build()).to_json(),
      R"("app_telemetry_backoff_interval":")" + text + R"(")",
      "backoff_interval of " + std::to_string(interval.count()) + " ms");
  }
}

void
a_retry_strategy_that_fails_to_describe_itself_does_not_fail_the_open([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;
  auto parsed = core::utils::parse_connection_string(node.connection_string());
  parsed.options.default_retry_strategy_ = std::make_shared<unprintable_retry_strategy>();

  core_cluster cluster;
  wait_for_success(cluster.open(core::origin{ credentials_for(password), parsed }));

  const auto lines = startup_lines(log);
  assert_eq(lines.size(), std::size_t{ 1 }, "the startup line is logged");
  assert_contains(lines.front(), R"("default_retry_strategy":"unknown")", "the strategy");
}

auto
credential_update_lines(const captured_log& log) -> std::vector<std::string>
{
  return log.lines(couchbase::logger::log_level::info, "Credentials updated:");
}

void
an_accepted_password_update_logs_one_line_with_the_username([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;
  constexpr std::string_view updated_password{ "credential-line-updated-password" };

  core_cluster cluster;
  open_and_wait(cluster, node.connection_string());
  assert_true(credential_update_lines(log).empty(), "the open logs no credential update");
  assert_success(cluster.core().update_credentials(credentials_for(updated_password)).ec,
                 "credential update");

  const auto lines = credential_update_lines(log);
  assert_eq(lines.size(), std::size_t{ 1 }, "one line at INFO for the update");
  assert_contains(lines.front(), "user [Administrator]", "the username");
  assert_true(lines.front().find(updated_password) == std::string::npos, "not the password");
}

void
an_accepted_jwt_update_logs_the_expiry_and_no_part_of_the_token([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;

  core::cluster_credentials credentials;
  credentials.jwt_token = "first.credential-line.jwt";
  core_cluster cluster;
  cluster.open("couchbases://" + node.address() + "?tls_verify=none&bootstrap_timeout=60000",
               credentials);

  // {"alg":"none"} . {"exp":1796295600} . signature
  const std::string header{ "eyJhbGciOiJub25lIn0" };
  const std::string payload{ "eyJleHAiOjE3OTYyOTU2MDB9" };
  const std::string signature{ "credential-line-signature" };
  credentials.jwt_token = header + "." + payload + "." + signature;
  assert_success(cluster.core().update_credentials(credentials).ec, "credential update");

  const auto lines = credential_update_lines(log);
  assert_eq(lines.size(), std::size_t{ 1 }, "one line at INFO for the update");
  assert_contains(lines.front(), "JWT (expires 2026-12-03T11:00:00Z)", "the expiry");
  for (const auto& segment : { header, payload, signature }) {
    assert_true(lines.front().find(segment) == std::string::npos, "no segment of the token");
  }

  credentials.jwt_token = "no.expiry.here";
  assert_success(cluster.core().update_credentials(credentials).ec, "second credential update");
  assert_contains(
    credential_update_lines(log).back(), "JWT (expiry unknown)", "a token without an expiry");
}

// Regression: on Windows gmtime() fails for these times, and the update logged no line.
void
a_jwt_update_logs_one_line_whatever_the_expiry([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;

  core::cluster_credentials credentials;
  credentials.jwt_token = "first.credential-line.jwt";
  core_cluster cluster;
  cluster.open("couchbases://" + node.address() + "?tls_verify=none&bootstrap_timeout=60000",
               credentials);

  // {"exp":-1}, {"exp":253402300799}
  std::size_t updates = 0;
  for (const auto* payload : { "eyJleHAiOi0xfQ", "eyJleHAiOjI1MzQwMjMwMDc5OX0" }) {
    credentials.jwt_token = std::string{ "e30." } + payload + ".signature";
    assert_success(cluster.core().update_credentials(credentials).ec, "credential update");
    ++updates;
    const auto lines = credential_update_lines(log);
    assert_eq(lines.size(), updates, "one line at INFO for each update");
    assert_contains(lines.back(), "Credentials updated: JWT (", "the identity");
  }
}

// The log callback holds the update at its line, so a session told to reauthenticate before the
// line has time to start.
void
the_credential_update_line_precedes_the_reauthentication([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const tls_relay relay{ node.port() };
  // Declared before the cluster: its IO thread uses them until the cluster is destroyed.
  std::atomic_bool reauthentication_started{ false };
  std::atomic_bool started_before_the_line{ false };
  const captured_log log{ [&](std::string_view msg) {
    if (msg.find("starting reauthentication") != std::string_view::npos) {
      reauthentication_started = true;
    } else if (msg.find("Credentials updated:") != std::string_view::npos) {
      std::this_thread::sleep_for(100ms);
      if (reauthentication_started) {
        started_before_the_line = true;
      }
    }
  } };
  core_cluster cluster;
  open_over_tls_and_leave_capella(cluster, node, relay);

  core::cluster_credentials credentials;
  credentials.jwt_token = "second.startup-lines.jwt";
  assert_success(cluster.core().update_credentials(credentials).ec, "credential update");
  assert_eq(credential_update_lines(log).size(), std::size_t{ 1 }, "one line for the update");
  assert_true(!started_before_the_line, "no reauthentication before the line");

  const auto deadline = std::chrono::steady_clock::now() + scaled_budget(1s);
  while (!reauthentication_started && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(5ms);
  }
  assert_true(reauthentication_started, "the session reauthenticates after the line");
}

#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
void
an_accepted_update_on_couchbase2_logs_one_line([[maybe_unused]] context& ctx)
{
  const captured_log log;
  core_cluster cluster;
  open_and_wait(cluster, "couchbase2://127.0.0.1?tls_verify=none");
  assert_success(
    cluster.core().update_credentials(credentials_for("startup-line-updated-password")).ec,
    "credential update");
  assert_eq(
    credential_update_lines(log).size(), std::size_t{ 1 }, "one line at INFO for the update");
}
#endif

void
a_rejected_credential_update_logs_no_line([[maybe_unused]] context& ctx)
{
  fake_kv_node node;
  const captured_log log;

  core_cluster cluster;
  open_and_wait(cluster, node.connection_string());
  core::cluster_credentials jwt;
  jwt.jwt_token = "a.b.c";
  assert_error(cluster.core().update_credentials(jwt).ec,
               errc::common::invalid_argument,
               "a type change is rejected");
  assert_true(credential_update_lines(log).empty(), "no line for a rejected update");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(each_open_logs_one_startup_line_describing_the_sdk_and_its_settings),
        {},
        timeout::fast },
      { CASE(a_closed_cluster_is_no_longer_counted), {}, timeout::fast },
      { CASE(a_failed_open_is_no_longer_counted), {}, timeout::fast },
      { CASE(a_cluster_destroyed_without_a_close_is_no_longer_counted), {}, timeout::fast },
      { CASE(a_compression_ratio_that_is_not_a_number_does_not_fail_the_open), {}, timeout::fast },
      { CASE(a_second_open_cluster_logs_one_warning_with_the_count_and_the_limit),
        {},
        timeout::fast },
      { CASE(max_allowed_instances_raises_the_limit), {}, timeout::fast },
      { CASE(a_limit_of_zero_disables_the_warning), {}, timeout::fast },
      { CASE(a_close_during_open_leaves_the_count_unchanged), {}, timeout::fast },
      { CASE(the_startup_line_tags_a_connection_string_that_does_not_parse_cleanly_as_user_data) },
      { CASE(the_startup_line_tags_an_absent_connection_string_as_system_data) },
      { CASE(the_startup_line_tags_the_connection_string_as_system_data_and_options_as_user_data),
        {},
        timeout::fast },
      { CASE(disabled_verification_warns_once_per_open_and_not_on_a_credential_update),
        {},
        timeout::fast },
      { CASE(a_capella_hostname_without_tls_warns_once_per_open_and_not_on_a_credential_update),
        {},
        timeout::fast },
      { CASE(disabled_verification_warns_when_dns_srv_replaces_a_capella_hostname),
        {},
        timeout::fast },
      { CASE(verification_enforced_for_a_dns_srv_target_on_capella_is_not_reported_as_disabled),
        {},
        timeout::fast },
      { CASE(a_dns_srv_target_on_capella_without_tls_warns_once), {}, timeout::fast },
      { CASE(a_credential_update_keeps_the_verification_enforced_for_capella) },
      { CASE(a_credential_update_keeps_tls_v1_2_disabled_for_capella) },
      { CASE(a_credential_update_during_the_open_keeps_the_verification_enforced_for_capella) },
      { CASE(the_open_enforces_the_verification_for_capella_after_an_earlier_credential_update) },
      { CASE(a_client_certificate_update_keeps_the_verification_enforced_for_capella) },
      { CASE(a_credential_update_keeps_tls_v1_2_enabled_without_a_capella_seed) },
      { CASE(a_credential_update_keeps_the_verification_disabled_without_a_capella_seed) },
      { CASE(a_log_callback_that_throws_on_the_update_line_does_not_stop_the_reauthentication),
        {},
        timeout::fast },
      { CASE(a_credential_update_rejected_by_a_close_logs_no_line), {}, timeout::fast },
#ifndef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
      { CASE(the_error_for_a_build_without_couchbase2_tags_the_connection_string_by_how_it_parses),
        {},
        timeout::fast },
#endif
#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
      { CASE(couchbase2_warns_about_the_endpoint_it_connects_to), {}, timeout::fast },
      { CASE(couchbase2_warns_when_tls_v1_2_cannot_be_disabled), {}, timeout::fast },
#endif
      { CASE(the_startup_line_omits_a_telemetry_endpoint_that_can_hold_credentials) },
      { CASE(the_startup_line_omits_the_rest_of_a_malformed_connection_string) },
      { CASE(the_startup_line_keeps_a_parameter_whose_name_ends_like_the_telemetry_endpoint) },
      { CASE(the_startup_line_holds_a_usable_telemetry_endpoint) },
      { CASE(the_startup_line_holds_the_tls_settings_in_effect_for_capella) },
      { CASE(the_startup_line_holds_the_settings_in_effect_for_couchbase2) },
      { CASE(the_startup_line_holds_the_credential_type_and_no_credential) },
      { CASE(the_startup_line_holds_the_default_retry_strategy) },
      { CASE(the_startup_line_holds_the_telemetry_backoff_interval_in_effect) },
      { CASE(a_retry_strategy_that_fails_to_describe_itself_does_not_fail_the_open) },
      { CASE(no_line_holds_the_password), {}, timeout::fast },
      { CASE(an_accepted_password_update_logs_one_line_with_the_username), {}, timeout::fast },
      { CASE(an_accepted_jwt_update_logs_the_expiry_and_no_part_of_the_token), {}, timeout::fast },
      { CASE(a_jwt_update_logs_one_line_whatever_the_expiry), {}, timeout::fast },
      { CASE(the_credential_update_line_precedes_the_reauthentication), {}, timeout::fast },
#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
      { CASE(an_accepted_update_on_couchbase2_logs_one_line), {}, timeout::fast },
#endif
      { CASE(a_rejected_credential_update_logs_no_line), {}, timeout::fast },
    },
  };
}

} // namespace couchbase::test
