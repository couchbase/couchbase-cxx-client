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

#include "core/cluster.hxx"
#include "core/meta/version.hxx"
#include "core/origin.hxx"
#include "core/utils/connection_string.hxx"
#include "core/utils/json.hxx"

#include <couchbase/logger.hxx>

#include <asio/io_context.hpp>
#include <tao/json.hpp>

#include <chrono>
#include <cstddef>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

// CMakeLists.txt builds this suite with the wrapper SDK ID "test-wrapper/1.2.3".
namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

void
assert_starts_with(const std::string& text, const std::string& prefix, std::string_view what)
{
  assert_eq(text.substr(0, prefix.size()), prefix, what);
}

void
the_user_agents_name_the_wrapper_before_the_cxx_sdk([[maybe_unused]] context& ctx)
{
  const auto expected = "test-wrapper/1.2.3 (cxx/" + core::meta::sdk_semver() + ";";

  const auto hello = core::utils::json::parse(
    std::string_view{ core::meta::user_agent_for_mcbp("client", "session", "extra") });
  const auto& mcbp = hello.at("a").get_string();
  assert_starts_with(mcbp, expected, "the HELLO agent");
  assert_contains(mcbp, ";extra)", "the HELLO agent keeps the extra");

  const auto http = core::meta::user_agent_for_http("client", "session", "extra");
  assert_starts_with(http, expected, "the HTTP agent");
  assert_contains(http, ";extra)", "the HTTP agent keeps the extra");
}

void
the_startup_line_names_the_wrapper_before_the_cxx_sdk([[maybe_unused]] context& ctx)
{
  std::vector<std::string> lines;
  couchbase::logger::register_log_callback(
    [&lines](std::string_view msg, couchbase::logger::log_level /* level */, auto /* location */) {
      if (msg.find("SDK started:") != std::string_view::npos) {
        lines.emplace_back(msg);
      }
    });
  couchbase::logger::set_level(couchbase::logger::log_level::info);

  bool completed{ false };
  std::error_code ec{};
  {
    asio::io_context io{};
    core::cluster cluster{ io };
    // The open fails on the missing certificate, after the startup line and before any connection.
    cluster.open(core::origin{ core::cluster_credentials{},
                               core::utils::parse_connection_string(
                                 "couchbases://127.0.0.1?trust_certificate=/nonexistent/ca.pem") },
                 [&completed, &ec](std::error_code result) {
                   ec = result;
                   completed = true;
                 });
    while (!completed && io.run_one_for(scaled_budget(10s)) > 0) {
    }
  }
  couchbase::logger::unregister_log_callback();

  assert_true(completed, "open completes");
  assert_true(static_cast<bool>(ec), "the open fails");
  assert_eq(lines.size(), std::size_t{ 1 }, "one startup line for the open");
  assert_starts_with(lines.front(),
                     "SDK started: test-wrapper/1.2.3, couchbase-cxx-client " +
                       core::meta::sdk_semver() + " (",
                     "the startup line");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(the_user_agents_name_the_wrapper_before_the_cxx_sdk), {}, timeout::instant },
      { CASE(the_startup_line_names_the_wrapper_before_the_cxx_sdk), {}, timeout::fast },
    },
  };
}
} // namespace couchbase::test
