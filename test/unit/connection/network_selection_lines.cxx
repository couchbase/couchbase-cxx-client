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
#include "core/logger/logger.hxx"
#include "core/origin.hxx"

#include <asio/io_context.hpp>
#include <gsl/util>

#include <chrono>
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

// Collects every line at INFO and above that reports a network selection.
class selection_log
{
public:
  selection_log()
  {
    core::logger::register_log_callback(
      [this](std::string_view message, core::logger::level level, core::logger::log_location) {
        if (level < core::logger::level::info ||
            message.find("addresses to connect") == std::string_view::npos) {
          return;
        }
        const std::scoped_lock lock(mutex_);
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

private:
  mutable std::mutex mutex_{};
  std::vector<log_line> lines_{};
};

// Opens and closes a cluster against a node that carries an "external" alternate address, and
// returns the selection lines logged by the open. Without cluster-level configurations, the node
// answers get_cluster_config with no_bucket.
auto
open_with_network(const std::string& network, bool cluster_configs = true) -> std::vector<log_line>
{
  const selection_log log;
  utils::fake_kv_node node{ std::nullopt, "external", "127.0.0.2" };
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

  core::cluster_credentials auth{};
  auth.username = "Administrator";
  auth.password = "password";
  auth.allowed_sasl_mechanisms = { "PLAIN" };
  core::cluster_options options{};
  options.enable_tls = false;
  options.network = network;
  options.bootstrap_timeout = scaled_budget(10s);
  options.connect_timeout = scaled_budget(5s);
  options.key_value_timeout = scaled_budget(5s);

  std::promise<std::error_code> opened;
  cluster.open(core::origin{ auth, "127.0.0.1", node.port(), options }, [&](std::error_code ec) {
    opened.set_value(ec);
  });
  const auto ec = opened.get_future().get();

  std::promise<void> closed;
  cluster.close([&]() {
    closed.set_value();
  });
  closed.get_future().get();
  io_thread.join();

  assert_success(ec, "open succeeds");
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
      { CASE(each_network_name_is_tagged_as_system_data) },
    },
  };
}

} // namespace couchbase::test
