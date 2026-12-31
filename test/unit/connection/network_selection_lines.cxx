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
#include "core/cluster_options.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/logger/logger.hxx"
#include "core/origin.hxx"
#include "core/topology/configuration.hxx"

#include <couchbase/error_codes.hxx>
#include <couchbase/retry_reason.hxx>

#include <asio/io_context.hpp>
#include <gsl/util>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

struct log_line {
  core::logger::level level{};
  std::string text;
};

// Collects every line at INFO and above that reports a network selection, and counts the configs
// without the named network that a session dropped outside of a bootstrap response.
class selection_log
{
public:
  selection_log()
  {
    core::logger::register_log_callback(
      [this](std::string_view message, core::logger::level level, core::logger::log_location) {
        const std::scoped_lock lock(mutex_);
        if (message.find("because no node has a usable address on network") !=
            std::string_view::npos) {
          ++dropped_pushes_;
        }
        if (level < core::logger::level::info ||
            message.find("addresses to connect") == std::string_view::npos) {
          return;
        }
        lines_.push_back({ level, std::string{ message } });
      });
  }

  ~selection_log()
  {
    core::logger::unregister_log_callback();
  }

  selection_log(const selection_log&) = delete;
  selection_log(selection_log&&) = delete;
  auto operator=(const selection_log&) -> selection_log& = delete;
  auto operator=(selection_log&&) -> selection_log& = delete;

  [[nodiscard]] auto lines() const -> std::vector<log_line>
  {
    const std::scoped_lock lock(mutex_);
    return lines_;
  }

  [[nodiscard]] auto dropped_pushes() const -> std::size_t
  {
    const std::scoped_lock lock(mutex_);
    return dropped_pushes_;
  }

private:
  mutable std::mutex mutex_{};
  std::vector<log_line> lines_{};
  std::size_t dropped_pushes_{ 0 };
};

auto
make_origin(const utils::fake_kv_node& node,
            const std::string& network,
            std::chrono::milliseconds bootstrap_timeout) -> core::origin
{
  core::cluster_credentials auth{};
  auth.username = "Administrator";
  auth.password = "password";
  auth.allowed_sasl_mechanisms = { "PLAIN" };
  core::cluster_options options{};
  options.enable_tls = false;
  options.network = network;
  options.bootstrap_timeout = bootstrap_timeout;
  options.connect_timeout = scaled_budget(5s);
  options.key_value_timeout = scaled_budget(5s);
  return { auth, "127.0.0.1", node.port(), options };
}

// Opens and closes a cluster against a node that carries an "external" alternate address, and
// returns the selection lines logged by the open. Without cluster-level configurations, the node
// answers get_cluster_config with no_bucket. With a push, the node sends the configuration once
// more before each answer.
auto
open_with_network(const std::string& network,
                  bool cluster_configs = true,
                  std::error_code expected = {},
                  bool push = false) -> std::vector<log_line>
{
  const selection_log log;
  utils::fake_kv_node node{ std::nullopt, "external", "127.0.0.2" };
  node.push_before_cluster_config(push);
  if (!cluster_configs) {
    constexpr std::uint8_t get_cluster_config = 0xb5;
    constexpr std::uint16_t no_bucket = 0x08;
    node.answer(get_cluster_config, no_bucket);
  }

  asio::io_context io{};
  const core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });

  // An open that is expected to fail retries until the bootstrap timeout.
  const auto bootstrap_timeout = scaled_budget(expected ? 500ms : 10s);
  std::promise<std::error_code> opened;
  cluster.open(make_origin(node, network, bootstrap_timeout), [&](std::error_code ec) {
    opened.set_value(ec);
  });
  const auto ec = opened.get_future().get();

  std::promise<void> closed;
  cluster.close([&]() {
    closed.set_value();
  });
  closed.get_future().get();
  io_thread.join();

  if (expected) {
    assert_error(ec, expected, "open fails");
    assert_true(node.bootstrapped() >= 2, "the bootstrap repeats");
  } else {
    assert_success(ec, "open succeeds");
  }
  if (push) {
    assert_true(log.dropped_pushes() >= 1, "the session dropped the pushed config");
  }
  return log.lines();
}

void
auto_logs_one_info_line_when_a_seed_node_matched([[maybe_unused]] context& ctx)
{
  const auto lines = open_with_network("auto");
  assert_eq(lines.size(), std::size_t{ 1 }, "one selection line per open");
  assert_true(lines[0].level == core::logger::level::info, "a match is INFO");
  assert_true(lines[0].text.find("\"default\" addresses to connect (network=auto): a seed node "
                                 "matched one of them.  Available: \"default\", \"external\"") !=
                std::string::npos,
              "the line carries network, setting, reason and available networks");
}

void
a_named_network_in_the_config_logs_one_info_line([[maybe_unused]] context& ctx)
{
  const auto lines = open_with_network("external");
  assert_eq(lines.size(), std::size_t{ 1 }, "one selection line per open");
  assert_true(lines[0].level == core::logger::level::info, "an explicit network is INFO");
  assert_true(lines[0].text.find("\"external\" addresses to connect (network=external): the "
                                 "network was named in the cluster options") != std::string::npos,
              "the line carries the explicit reason");
}

void
an_empty_network_is_logged_as_auto([[maybe_unused]] context& ctx)
{
  const auto lines = open_with_network("");
  assert_eq(lines.size(), std::size_t{ 1 }, "one selection line per open");
  assert_true(lines[0].text.find("(network=auto)") != std::string::npos,
              "an empty setting means auto: " + lines[0].text);
}

// Regression: an open against a server without cluster-level configurations selected the network
// from a placeholder, and warned that the config lacks the named network.
void
an_open_without_a_cluster_config_logs_no_selection([[maybe_unused]] context& ctx)
{
  for (const std::string network : { "auto", "external" }) {
    const auto lines = open_with_network(network, /* cluster_configs */ false);
    assert_true(lines.empty(), "no config, no selection line for network=" + network);
  }
}

// Regression: the bootstrap failed on a config without the named network before the selection was
// logged. The bootstrap repeats until its timeout, and the line must not.
void
a_named_network_missing_from_the_config_logs_one_warning([[maybe_unused]] context& ctx)
{
  const auto lines =
    open_with_network("nowhere", /* cluster_configs */ true, errc::common::unambiguous_timeout);
  assert_eq(lines.size(), std::size_t{ 1 }, "one selection line per config revision");
  assert_true(lines[0].level == core::logger::level::warn, "a missing network is WARN");
  assert_true(lines[0].text.find("\"nowhere\" addresses to connect (network=nowhere): no addresses "
                                 "named \"nowhere\" are in the config.  Available: \"default\", "
                                 "\"external\"") != std::string::npos,
              "the line carries network, setting, reason and available networks: " + lines[0].text);
}

// The pushed config is dropped and recorded first, and the response has the same revision.
void
a_config_pushed_before_the_response_does_not_suppress_the_warning([[maybe_unused]] context& ctx)
{
  const auto lines = open_with_network("nowhere",
                                       /* cluster_configs */ true,
                                       errc::common::unambiguous_timeout,
                                       /* push */ true);
  assert_eq(lines.size(), std::size_t{ 1 }, "one selection line per config revision");
  assert_true(lines[0].level == core::logger::level::warn, "a missing network is WARN");
}

// Only the first session of an open enables the warning. The network of a later one can be resolved
// from "auto", so the line would name a setting that the user did not give.
void
a_session_without_the_warning_enabled_logs_no_selection([[maybe_unused]] context& ctx)
{
  const selection_log log;
  const utils::fake_kv_node node{ std::nullopt, "external", "127.0.0.2" };
  asio::io_context io{};
  std::promise<std::error_code> done;
  core::io::mcbp_session session{
    "client-id", {}, io, make_origin(node, "nowhere", scaled_budget(500ms)), nullptr
  };
  session.bootstrap([&](std::error_code ec, const core::topology::configuration& /* config */) {
    done.set_value(ec);
  });
  std::thread io_thread([&io]() {
    io.run();
  });
  const auto ec = done.get_future().get();
  session.stop(retry_reason::do_not_retry);
  io_thread.join();

  assert_error(ec, errc::common::unambiguous_timeout, "bootstrap fails");
  assert_true(node.bootstrapped() >= 2, "the session dropped a config and tried again");
  assert_true(log.lines().empty(), "no selection line");
}

// Regression: the selection line carried the network names from the config untagged, and then the
// whole line inside one tag.
void
each_network_name_is_tagged_as_system_data([[maybe_unused]] context& ctx)
{
  const auto restore = gsl::finally([previous = core::logger::is_log_redaction_enabled()] {
    core::logger::set_log_redaction(previous);
  });
  core::logger::set_log_redaction(true);
  const auto lines = open_with_network("auto");

  assert_eq(lines.size(), std::size_t{ 1 }, "one selection line per open");
  assert_true(lines[0].text.find("Using the cluster's \"<sd>default</sd>\" addresses to connect "
                                 "(network=auto): a seed node matched one of them.  "
                                 "Available: \"<sd>default</sd>\", \"<sd>external</sd>\"") !=
                std::string::npos,
              "one tag per name, none around the prose: " + lines[0].text);

  const auto missing =
    open_with_network("nowhere", /* cluster_configs */ true, errc::common::unambiguous_timeout);
  assert_eq(missing.size(), std::size_t{ 1 }, "one selection line per config revision");
  assert_true(missing[0].text.find("\"<sd>nowhere</sd>\" addresses to connect "
                                   "(network=<sd>nowhere</sd>): no addresses named "
                                   "\"<sd>nowhere</sd>\" are in the config.  Available: "
                                   "\"<sd>default</sd>\", \"<sd>external</sd>\"") !=
                std::string::npos,
              "one tag per name in the warning: " + missing[0].text);
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(auto_logs_one_info_line_when_a_seed_node_matched) },
      { CASE(a_named_network_in_the_config_logs_one_info_line) },
      { CASE(an_empty_network_is_logged_as_auto) },
      { CASE(an_open_without_a_cluster_config_logs_no_selection) },
      { CASE(a_named_network_missing_from_the_config_logs_one_warning) },
      { CASE(a_config_pushed_before_the_response_does_not_suppress_the_warning) },
      { CASE(a_session_without_the_warning_enabled_logs_no_selection) },
      { CASE(each_network_name_is_tagged_as_system_data) },
    },
  };
}

} // namespace couchbase::test
