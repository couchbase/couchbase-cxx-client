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

#include "core/cluster.hxx"
#include "core/cluster_credentials.hxx"
#include "core/impl/public_cluster.hxx"
#include "core/logger/logger.hxx"
#include "core/meta/version.hxx"
#include "core/origin.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/cluster_options.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/logger.hxx>

#include <asio/io_context.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
#include <future>
#include <limits>
#include <mutex>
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

// Regression: the startup line tagged the connection string and the options as system data,
// although both carry user_agent_extra, which the application supplies.
void
the_startup_line_tags_the_connection_string_and_options_as_user_data([[maybe_unused]] context& ctx)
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
  std::size_t occurrences = 0;
  for (auto pos = line.find("private-marker"); pos != std::string::npos;
       pos = line.find("private-marker", pos + 1)) {
    ++occurrences;
    const auto open_tag = line.rfind("<ud>", pos);
    const auto close_tag = line.rfind("</ud>", pos);
    assert_true(open_tag != std::string::npos &&
                  (close_tag == std::string::npos || close_tag < open_tag),
                "user_agent_extra lies inside <ud>...</ud>");
  }
  assert_eq(occurrences, std::size_t{ 2 }, "in the connection string and in the options");
}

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
      { CASE(the_startup_line_tags_the_connection_string_and_options_as_user_data),
        {},
        timeout::fast },
      { CASE(no_line_holds_the_password), {}, timeout::fast },
    },
  };
}

} // namespace couchbase::test
