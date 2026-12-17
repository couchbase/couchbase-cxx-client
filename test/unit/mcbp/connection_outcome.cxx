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

#include "core/cluster_credentials.hxx"
#include "core/cluster_options.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/origin.hxx"
#include "core/topology/configuration.hxx"

#include <couchbase/retry_reason.hxx>

#include <asio/io_context.hpp>

#include <chrono>
#include <cstdint>
#include <string>
#include <system_error>
#include <utility>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

constexpr std::uint8_t opcode_sasl_auth{ 0x21 };

// One session for bucket "default", driven on the thread of the test.
struct connection_fixture {
  explicit connection_fixture(std::uint16_t port)
    : session{ "client-id", "", io, make_origin(port), nullptr, "default" }
  {
  }

  connection_fixture(const connection_fixture&) = delete;
  connection_fixture(connection_fixture&&) = delete;
  auto operator=(const connection_fixture&) -> connection_fixture& = delete;
  auto operator=(connection_fixture&&) -> connection_fixture& = delete;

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
    options.key_value_timeout = 200ms;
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

  asio::io_context io{};
  core::io::mcbp_session session;
};

void
a_reauthentication_that_times_out_closes_the_connection([[maybe_unused]] context& ctx)
{
  utils::fake_kv_node node{};
  connection_fixture connection{ node.port() };
  connection.bootstrap();
  assert_true(connection.run_until([&] {
    return connection.session.is_bootstrapped();
  }),
              "the session bootstraps");

  node.ignore(opcode_sasl_auth);
  connection.session.reauthenticate();

  assert_true(connection.run_until([&] {
    return connection.session.is_stopped();
  }),
              "an unanswered reauthentication stops the session");
}

void
a_reauthentication_that_times_out_during_its_retry_backoff_closes_the_connection(
  [[maybe_unused]] context& ctx)
{
  utils::fake_kv_node node{};
  connection_fixture connection{ node.port() };
  connection.bootstrap();
  assert_true(connection.run_until([&] {
    return connection.session.is_bootstrapped();
  }),
              "the session bootstraps");

  // TEMPORARY_FAILURE, answered at once, so the deadline expires during a retry backoff.
  node.answer(opcode_sasl_auth, 0x86);
  connection.session.reauthenticate();

  assert_true(connection.run_until([&] {
    return connection.session.is_stopped();
  }),
              "a reauthentication still retrying at its deadline stops the session");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_reauthentication_that_times_out_closes_the_connection), {}, timeout::network },
      { CASE(a_reauthentication_that_times_out_during_its_retry_backoff_closes_the_connection),
        {},
        timeout::network },
    },
  };
}

} // namespace couchbase::test
