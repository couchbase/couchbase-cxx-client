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
#include "core/cluster_label_listener.hxx"
#include "core/cluster_options.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/io/mcbp_session_unit_test_api.hxx"
#include "core/logger/logger.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
#include "core/tls_context_provider.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"

#include <couchbase/retry_reason.hxx>

#include <asio/error.hpp>
#include <asio/io_context.hpp>
#include <asio/ssl/context.hpp>
#include <gsl/util>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

using core::io::mcbp_session;
using core::logger::level;

constexpr std::uint8_t opcode_sasl_auth{ 0x21 };
constexpr std::uint8_t opcode_select_bucket{ 0x89 };
constexpr std::uint8_t opcode_get_cluster_config{ 0xb5 };
constexpr std::uint8_t opcode_get_error_map{ 0xfe };

// Collects the lines of the KV session that a user sees by default, and its connection lines of
// every level; streams.cxx logs the connection lines. Lines of other components, such as those of
// cluster.open(), do not count.
class log_lines
{
public:
  log_lines()
  {
    core::logger::register_log_callback(
      [this](std::string_view message, level severity, const core::logger::log_location& location) {
        if ((location.file.find("mcbp_session") != std::string::npos ||
             location.file.find("streams.cxx") != std::string::npos) &&
            (severity >= level::info || message.find(" to KV ") != std::string_view::npos)) {
          const std::scoped_lock lock(mutex_);
          lines_.emplace_back(severity, message);
        }
      });
  }

  ~log_lines()
  {
    core::logger::unregister_log_callback();
  }

  log_lines(const log_lines&) = delete;
  auto operator=(const log_lines&) -> log_lines& = delete;

  [[nodiscard]] auto size() const -> std::size_t
  {
    const std::scoped_lock lock(mutex_);
    return lines_.size();
  }

  void expect(std::size_t index, level severity, const std::vector<std::string>& facts) const
  {
    const std::scoped_lock lock(mutex_);
    assert_true(index < lines_.size(), "the line is logged");
    const auto& [actual, text] = lines_[index];
    assert_true(actual == severity, "the level of the line");
    for (const auto& fact : facts) {
      assert_contains(text, fact, "the line has the fact");
    }
    assert_true(text.find("s3cret") == std::string::npos, "the line has no password");
  }

  void expect_either(std::size_t index, const std::string& one, const std::string& other) const
  {
    const std::scoped_lock lock(mutex_);
    const auto& text = lines_.at(index).second;
    assert_true(text.find(one) != std::string::npos || text.find(other) != std::string::npos,
                "the line has one of the facts: " + text);
  }

private:
  mutable std::mutex mutex_{};
  std::vector<std::pair<level, std::string>> lines_{};
};

auto
closed_port() -> std::uint16_t
{
  return utils::fake_kv_node{}.port();
}

// A configuration that a node sends after it has left the cluster: no node is marked as the sender.
auto
configuration_without_this_node() -> core::topology::configuration
{
  core::topology::configuration config{};
  config.epoch = 1;
  config.rev = 42;
  config.vbmap = core::topology::configuration::vbucket_map{ { 0 } };
  config.nodes.emplace_back().hostname = "192.0.2.1";
  return config;
}

// One session for bucket "default", driven on the thread of the test.
struct connection_fixture {
  explicit connection_fixture(std::uint16_t port, bool use_tls = false)
    : session{ use_tls ? mcbp_session{ "client-id", "", io, tls, make_origin(port), {}, "default" }
                       : mcbp_session{ "client-id", "", io, make_origin(port), {}, "default" } }
  {
  }

  explicit connection_fixture(core::origin origin)
    : session{ "client-id", "", io, std::move(origin), {}, "default" }
  {
  }

  connection_fixture(const connection_fixture&) = delete;
  auto operator=(const connection_fixture&) -> connection_fixture& = delete;

  ~connection_fixture()
  {
    session.stop(retry_reason::do_not_retry);
    io.restart();
    io.run();
  }

  static auto make_origin(std::uint16_t port) -> core::origin
  {
    core::cluster_credentials credentials{};
    credentials.username = "app-user";
    credentials.password = "s3cret";
    credentials.allowed_sasl_mechanisms = { "PLAIN" };
    core::cluster_options options{};
    options.enable_dns_srv = false;
    options.key_value_timeout = scaled_budget(200ms);
    // Windows retries a refused connection for about two seconds.
    options.connect_timeout = 10s;
    return { std::move(credentials), "127.0.0.1", port, options };
  }

  void bootstrap()
  {
    session.bootstrap([](std::error_code, const core::topology::configuration&) {
    });
  }

  template<typename Predicate>
  auto run_until(Predicate&& done) -> bool
  {
    const auto deadline = std::chrono::steady_clock::now() + scaled_budget(3s);
    while (!done() && std::chrono::steady_clock::now() < deadline) {
      io.restart();
      io.run_for(5ms);
    }
    return done();
  }

  void expect_ready()
  {
    bootstrap();
    assert_true(run_until([this] {
                  return session.is_bootstrapped();
                }),
                "the session bootstraps");
  }

  void expect_lines(const log_lines& log, std::size_t count)
  {
    assert_true(run_until([&] {
                  return log.size() >= count;
                }),
                "the expected number of lines is logged");
    io.restart();
    io.run_for(5ms);
    assert_eq(log.size(), count, "no further line is logged for the same event");
  }

  asio::io_context io{};
  core::tls_context_provider tls{ std::make_shared<asio::ssl::context>(
    asio::ssl::context::tls_client) };
  mcbp_session session;
};

void
a_ready_connection_is_logged_once_at_info([[maybe_unused]] context& ctx)
{
  utils::fake_kv_node node{};
  const log_lines log{};
  connection_fixture connection{ node.port() };
  connection.expect_ready();

  connection.expect_lines(log, 1);
  log.expect(0,
             level::info,
             { "Connected to KV " + node.address() + " (no TLS) for bucket [default], local " +
                 connection.session.local_address() + ", id client-id/" + connection.session.id() +
                 ", attempt 1 in ",
               "ms" });
}

void
a_refused_connection_is_logged_with_the_attempt_number([[maybe_unused]] context& ctx)
{
  for (const bool node_left : { false, true }) {
    const log_lines log{};
    const auto port = closed_port();
    connection_fixture connection{ port };
    if (node_left) {
      connection.session.unit_test_api().update_configuration(configuration_without_this_node());
    }
    connection.bootstrap();

    assert_true(connection.run_until([&] {
      return log.size() >= 2;
    }),
                "both attempts are logged");
    const auto severity = node_left ? level::info : level::warn;
    log.expect(0,
               severity,
               { "Failed to connect to KV 127.0.0.1:" + std::to_string(port) +
                   " (no TLS) for bucket [default], attempt 1 after ",
                 "ms, at stage tcp: ConnectionRefused (" });
    log.expect(1, severity, { "attempt 2 after " });
  }
}

// Regression: a session counted the attempts to every address of its origin with the counter of
// the first one.
void
each_address_of_the_origin_has_its_own_attempt_number([[maybe_unused]] context& ctx)
{
  const auto first = std::to_string(closed_port());
  const auto second = std::to_string(closed_port());
  assert_true(first != second, "two distinct ports");
  auto origin = connection_fixture::make_origin(0);
  origin.set_nodes({ { "127.0.0.1", first }, { "127.0.0.1", second } });
  const log_lines log{};
  connection_fixture connection{ std::move(origin) };
  const auto first_attempts = std::make_shared<std::atomic<std::size_t>>(0);
  const auto second_attempts = std::make_shared<std::atomic<std::size_t>>(0);
  connection.session.bootstrap(
    [](std::error_code, const core::topology::configuration&) {
    },
    false,
    { { "127.0.0.1:" + first, first_attempts }, { "127.0.0.1:" + second, second_attempts } });

  assert_true(connection.run_until([&] {
    return log.size() >= 2;
  }),
              "an attempt to each address is logged");
  // The session may shuffle the addresses, so the lines are not matched to them.
  log.expect(0, level::warn, { "attempt 1 after " });
  log.expect(1, level::warn, { "attempt 1 after " });
  assert_eq(first_attempts->load(), std::size_t{ 1 }, "one attempt to the first address");
  assert_eq(second_attempts->load(), std::size_t{ 1 }, "one attempt to the second address");
}

// Regression: the outcome line read the shared counter when it was logged, so a reset by another
// session during the attempt changed the attempt number of this one.
void
the_attempt_number_is_taken_when_the_attempt_starts([[maybe_unused]] context& ctx)
{
  utils::fake_kv_node node{};
  node.login_delay(scaled_budget(100ms));
  const log_lines log{};
  connection_fixture connection{ node.port() };
  const auto attempts = std::make_shared<std::atomic<std::size_t>>(0);
  connection.session.bootstrap(
    [](std::error_code, const core::topology::configuration&) {
    },
    false,
    { { node.address(), attempts } });
  assert_true(connection.run_until([&] {
    return !node.hellos_by_client().empty();
  }),
              "the attempt is running");
  *attempts = 0;
  assert_true(connection.run_until([&] {
    return connection.session.is_bootstrapped();
  }),
              "the session bootstraps");

  connection.expect_lines(log, 1);
  log.expect(0, level::info, { "Connected to KV ", ", attempt 1 in " });
}

// Checks the line of an attempt that gets this answer. Without a status there is no answer.
void
check_failed_attempt(std::uint8_t opcode,
                     std::optional<std::uint16_t> status,
                     level severity,
                     const std::string& outcome,
                     bool use_tls = false)
{
  utils::fake_kv_node node{};
  if (status) {
    node.answer(opcode, *status, R"({"error":{"context":"denied","ref":"ref-1234"}})");
  } else {
    node.ignore(opcode);
  }
  const log_lines log{};
  connection_fixture connection{ node.port(), use_tls };
  connection.bootstrap();

  connection.expect_lines(log, 1);
  log.expect(0,
             severity,
             { "Failed to connect to KV " + node.address() + (use_tls ? " (TLS)" : " (no TLS)"),
               ", local 127.0.0.1:",
               ", id client-id/" + connection.session.id() + ", attempt 1 after ",
               outcome });
}

void
each_failed_stage_is_logged_with_its_category([[maybe_unused]] context& ctx)
{
  const std::string server_error{ ", server ref ref-1234, context: denied)" };
  check_failed_attempt(opcode_sasl_auth, {}, level::warn, "at stage tls: TlsFailure (", true);
  check_failed_attempt(
    opcode_sasl_auth, {}, level::warn, "at stage auth: ConnectTimeout (connect timed out)");
  check_failed_attempt(opcode_sasl_auth,
                       0x20,
                       level::warn,
                       "at stage auth: AuthenticationFailure (user [app-user] using PLAIN: "
                       "AUTH_ERROR (0x20)" +
                         server_error);
  check_failed_attempt(opcode_select_bucket,
                       0x24,
                       level::warn,
                       "at stage select_bucket: BucketNotAccessible (no_access (0x24)" +
                         server_error);
  check_failed_attempt(opcode_select_bucket,
                       0x01,
                       level::debug,
                       "at stage select_bucket: BucketNotOnNode (not_found (0x01)" + server_error);
}

void
a_failure_to_fetch_the_configuration_is_a_disconnect([[maybe_unused]] context& ctx)
{
  utils::fake_kv_node node{};
  node.answer(opcode_get_cluster_config, 0x01);
  const log_lines log{};
  connection_fixture connection{ node.port() };
  connection.bootstrap();

  connection.expect_lines(log, 2);
  log.expect(0, level::info, { "Connected to KV " });
  log.expect(1,
             level::warn,
             { "KV connection to ",
               "disconnected unexpectedly after ",
               "get_cluster_config: not_found (0x01)" });
}

void
a_connection_closed_by_the_server_is_an_unexpected_disconnect([[maybe_unused]] context& ctx)
{
  for (const bool node_left : { false, true }) {
    utils::fake_kv_node node{};
    const log_lines log{};
    connection_fixture connection{ node.port() };
    connection.expect_ready();
    if (node_left) {
      auto config = configuration_without_this_node();
      config.vbmap = connection.session.config()->vbmap;
      connection.session.unit_test_api().update_configuration(std::move(config));
    }
    node.drop_all_connections();

    connection.expect_lines(log, 2);
    log.expect(1,
               node_left ? level::info : level::warn,
               { "KV connection to " + node.address() + " (no TLS) for bucket [default], local " +
                 connection.session.local_address() + ", id client-id/" + connection.session.id() +
                 ", disconnected unexpectedly after " });
    // On Windows the close can arrive as a connection reset.
    log.expect_either(
      1, "s: closed by server", "s: " + make_error_code(asio::error::connection_reset).message());
  }
}

void
a_reauthentication_that_times_out_closes_the_connection([[maybe_unused]] context& ctx)
{
  utils::fake_kv_node node{};
  const log_lines log{};
  connection_fixture connection{ node.port() };
  connection.expect_ready();

  node.ignore(opcode_sasl_auth);
  connection.session.reauthenticate();

  connection.expect_lines(log, 2);
  assert_true(connection.session.is_stopped(), "an unanswered reauthentication stops the session");
  log.expect(1,
             level::warn,
             { "disconnected unexpectedly after ",
               "reauthentication failed for user [app-user] using PLAIN: timed out" });
}

void
a_reauthentication_that_times_out_during_its_retry_backoff_closes_the_connection(
  [[maybe_unused]] context& ctx)
{
  utils::fake_kv_node node{};
  const log_lines log{};
  connection_fixture connection{ node.port() };
  connection.expect_ready();

  // TEMPORARY_FAILURE, answered at once, so the deadline expires during a retry backoff.
  node.answer(opcode_sasl_auth, 0x86);
  connection.session.reauthenticate();

  connection.expect_lines(log, 2);
  assert_true(connection.session.is_stopped(),
              "a reauthentication still retrying at its deadline stops the session");
  log.expect(1,
             level::warn,
             { "disconnected unexpectedly after ",
               "reauthentication failed for user [app-user] using PLAIN: timed out" });
}

void
a_rejected_reauthentication_is_logged_with_the_protocol_status_name([[maybe_unused]] context& ctx)
{
  // An error map that marks AUTH_ERROR conn-state-invalidated, and NO_BUCKET, send the rejection
  // of a bucket session through invalidate_and_stop(), which must log the same line.
  struct rejection {
    std::uint16_t status;
    bool invalidates;
    std::string name;
  };
  for (const auto& [status, invalidates, name] : { rejection{ 0x20, false, "AUTH_ERROR (0x20)" },
                                                   rejection{ 0x20, true, "AUTH_ERROR (0x20)" },
                                                   rejection{ 0x08, false, "NO_BUCKET (0x08)" } }) {
    utils::fake_kv_node node{};
    if (invalidates) {
      node.answer(
        opcode_get_error_map,
        0x00,
        R"({"version":2,"revision":1,"errors":{"20":{"name":"AUTH_ERROR","desc":"Auth failure",)"
        R"("attrs":["auth","conn-state-invalidated"]}}})");
    }
    const log_lines log{};
    connection_fixture connection{ node.port() };
    connection.expect_ready();

    node.answer(opcode_sasl_auth, status);
    connection.session.reauthenticate();

    connection.expect_lines(log, 2);
    log.expect(1,
               level::warn,
               { "disconnected unexpectedly after ",
                 "reauthentication failed for user [app-user] using PLAIN: " + name });
  }
}

void
an_attempt_abandoned_at_shutdown_is_not_logged([[maybe_unused]] context& ctx)
{
  utils::fake_kv_node node{};
  node.ignore(opcode_sasl_auth);
  const log_lines log{};
  connection_fixture connection{ node.port() };
  connection.bootstrap();
  assert_true(connection.run_until([&] {
    return !node.hellos_by_client().empty();
  }),
              "the attempt is running");
  connection.session.stop(retry_reason::do_not_retry);

  connection.expect_lines(log, 0);
}

// The driver runs the io_context of the bucket. Its own session never bootstraps.
auto
open_bucket(connection_fixture& driver, const utils::fake_kv_node& node)
  -> std::shared_ptr<core::bucket>
{
  const auto labels = std::make_shared<core::cluster_label_listener>();
  auto bucket = std::make_shared<core::bucket>(
    "client-id",
    driver.io,
    driver.tls,
    core::tracing::tracer_wrapper::create(std::make_shared<core::tracing::noop_tracer>(), labels),
    core::metrics::meter_wrapper::create(std::make_shared<core::metrics::noop_meter>(), labels),
    std::make_shared<core::orphan_reporter>(driver.io, core::orphan_reporter_options{}),
    std::make_shared<core::app_telemetry_meter>(),
    "default",
    connection_fixture::make_origin(node.port()),
    std::vector<core::protocol::hello_feature>{},
    nullptr);
  bucket->bootstrap([](std::error_code, const core::topology::configuration&) {
  });
  return bucket;
}

void
a_connection_to_a_removed_node_is_closed_with_the_revision([[maybe_unused]] context& ctx)
{
  utils::fake_kv_node node{};
  const log_lines log{};
  connection_fixture driver{ closed_port() };
  const auto bucket = open_bucket(driver, node);
  driver.expect_lines(log, 1);
  bucket->update_config(configuration_without_this_node());

  driver.expect_lines(log, 2);
  log.expect(1,
             level::info,
             { "Closed KV connection to " + node.address() + " (no TLS) for bucket [default]",
               "s: node removed in revision 1:42" });
  bucket->close();
}

void
a_session_that_replaces_a_failed_one_continues_the_attempt_number([[maybe_unused]] context& ctx)
{
  utils::fake_kv_node node{};
  const log_lines log{};
  connection_fixture driver{ closed_port() };
  const auto bucket = open_bucket(driver, node);
  driver.expect_lines(log, 1);
  // A rejected password ends the session, so each attempt belongs to another session.
  node.answer(opcode_sasl_auth, 0x20);
  node.drop_all_connections();

  assert_true(driver.run_until([&] {
    return log.size() >= 4;
  }),
              "the loss and two attempts are logged");
  bucket->close();
  log.expect(2, level::warn, { "attempt 1 after ", "AuthenticationFailure" });
  log.expect(3, level::warn, { "attempt 2 after ", "AuthenticationFailure" });
}

void
a_cluster_session_that_replaces_a_failed_one_continues_the_attempt_number(
  [[maybe_unused]] context& ctx)
{
  utils::fake_kv_node node{};
  const log_lines log{};
  connection_fixture driver{ closed_port() };
  const core::cluster cluster{ driver.io };
  cluster.open(connection_fixture::make_origin(node.port()), [](std::error_code) {
  });
  // Without close() the fixture waits for the cluster forever, also when an assertion fails.
  const auto closer = gsl::finally([&cluster] {
    cluster.close([] {
    });
  });
  driver.expect_lines(log, 1);
  node.answer(opcode_sasl_auth, 0x20);
  node.drop_all_connections();

  assert_true(driver.run_until([&] {
    return log.size() >= 4;
  }),
              "the loss and two attempts are logged");
  log.expect(2, level::warn, { "attempt 1 after ", "AuthenticationFailure" });
  log.expect(3, level::warn, { "attempt 2 after ", "AuthenticationFailure" });
}

void
a_configuration_without_a_vbucket_map_is_an_unexpected_disconnect([[maybe_unused]] context& ctx)
{
  utils::fake_kv_node node{};
  node.answer(opcode_get_cluster_config,
              0x00,
              R"({"rev":1,"name":"default","nodesExt":[{"thisNode":true,"services":{"kv":1}}]})");
  const log_lines log{};
  connection_fixture driver{ closed_port() };
  const auto bucket = open_bucket(driver, node);

  driver.expect_lines(log, 2);
  log.expect(
    1, level::warn, { "disconnected unexpectedly after ", "configuration without a vbucket map" });
  bucket->close();
}

void
an_unparsable_configuration_is_an_unexpected_disconnect([[maybe_unused]] context& ctx)
{
  utils::fake_kv_node node{};
  node.answer(opcode_get_cluster_config, 0x00, R"({"rev":)");
  const log_lines log{};
  connection_fixture connection{ node.port() };
  connection.bootstrap();

  connection.expect_lines(log, 2);
  log.expect(1,
             level::warn,
             { "disconnected unexpectedly after ",
               "the server sent a cluster configuration that could not be parsed" });
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_ready_connection_is_logged_once_at_info), {}, timeout::network },
      { CASE(a_refused_connection_is_logged_with_the_attempt_number), {}, timeout::network },
      { CASE(each_address_of_the_origin_has_its_own_attempt_number), {}, timeout::network },
      { CASE(the_attempt_number_is_taken_when_the_attempt_starts), {}, timeout::network },
      { CASE(each_failed_stage_is_logged_with_its_category), {}, timeout::network },
      { CASE(a_failure_to_fetch_the_configuration_is_a_disconnect), {}, timeout::network },
      { CASE(a_connection_closed_by_the_server_is_an_unexpected_disconnect), {}, timeout::network },
      { CASE(a_reauthentication_that_times_out_closes_the_connection), {}, timeout::network },
      { CASE(a_reauthentication_that_times_out_during_its_retry_backoff_closes_the_connection),
        {},
        timeout::network },
      { CASE(a_rejected_reauthentication_is_logged_with_the_protocol_status_name),
        {},
        timeout::network },
      { CASE(an_attempt_abandoned_at_shutdown_is_not_logged), {}, timeout::network },
      { CASE(a_connection_to_a_removed_node_is_closed_with_the_revision), {}, timeout::network },
      { CASE(a_session_that_replaces_a_failed_one_continues_the_attempt_number),
        {},
        timeout::network },
      { CASE(a_cluster_session_that_replaces_a_failed_one_continues_the_attempt_number),
        {},
        timeout::network },
      { CASE(an_unparsable_configuration_is_an_unexpected_disconnect), {}, timeout::network },
      { CASE(a_configuration_without_a_vbucket_map_is_an_unexpected_disconnect),
        {},
        timeout::network },
    },
  };
}

} // namespace couchbase::test
