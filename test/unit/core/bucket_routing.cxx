/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-Present Couchbase, Inc.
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
#include "utils/topology_fixtures.hxx"

#include "core/app_telemetry_meter.hxx"
#include "core/bucket.hxx"
#include "core/bucket_unit_test_api.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_options.hxx"
#include "core/io/mcbp_command.hxx"
#include "core/io/mcbp_message.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/io/mcbp_session_unit_test_api.hxx"
#include "core/mcbp/queue_request.hxx"
#include "core/mcbp/queue_response.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/operations/document_get.hxx"
#include "core/operations/document_get_replica.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
#include "core/protocol/client_opcode.hxx"
#include "core/tls_context_provider.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"

#include <couchbase/error_codes.hxx>
#include <couchbase/fail_fast_retry_strategy.hxx>
#include <couchbase/logger.hxx>
#include <couchbase/retry_reason.hxx>
#include <couchbase/retry_strategy.hxx>

#include <asio/io_context.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using ::test::utils::config_with_vbmap;
using ::test::utils::vbucket_map;

constexpr std::uint16_t key_value_port{ 11210 };

[[nodiscard]] auto
lazy_options() -> couchbase::core::cluster_options
{
  couchbase::core::cluster_options options{};
  options.enable_lazy_connections = true;
  return options;
}

/**
 * A bucket that opens no sessions of its own, which enable_lazy_connections
 * buys two ways.
 *
 * Without it, update_config() opens a session per node in the configuration.
 * The nodes here carry a loopback key-value address, so tearing the fixture
 * down would run those bootstraps for real: ten seconds of connect retries
 * against a closed port, or an indefinite wait against an open one.
 *
 * It is also the production precondition for connect_session(), which runs
 * only when no session exists for the index.
 */
class bucket_fixture
{
public:
  explicit bucket_fixture(couchbase::core::cluster_options options = lazy_options())
  {
    couchbase::core::cluster_credentials auth{};
    auth.username = "Administrator";
    auth.password = "password";
    bucket_ = std::make_shared<couchbase::core::bucket>(
      "client-id",
      ctx_,
      tls_,
      couchbase::core::tracing::tracer_wrapper::create(
        std::make_shared<couchbase::core::tracing::noop_tracer>(), nullptr),
      couchbase::core::metrics::meter_wrapper::create(
        std::make_shared<couchbase::core::metrics::noop_meter>(), nullptr),
      std::make_shared<couchbase::core::orphan_reporter>(
        ctx_, couchbase::core::orphan_reporter_options{}),
      std::make_shared<couchbase::core::app_telemetry_meter>(),
      "default",
      couchbase::core::origin{ auth, "127.0.0.1", key_value_port, std::move(options) },
      std::vector<couchbase::core::protocol::hello_feature>{},
      nullptr);
  }

  ~bucket_fixture()
  {
    bucket_->close();
    ctx_.run();
  }

  bucket_fixture(const bucket_fixture&) = delete;
  bucket_fixture(bucket_fixture&&) = delete;
  auto operator=(const bucket_fixture&) -> bucket_fixture& = delete;
  auto operator=(bucket_fixture&&) -> bucket_fixture& = delete;

  /**
   * @param rev must increase between calls, since update_config() keeps the
   * newer revision and would otherwise ignore a shrink.
   * @param with_key_value_port when false the nodes carry no address at all,
   * which is the topology a non-key-value node presents to this path.
   */
  void install_config(std::size_t number_of_nodes, std::uint64_t rev, bool with_key_value_port)
  {
    auto config = config_with_vbmap(vbucket_map{ { 0 } }, /* num_replicas = */ 0, number_of_nodes);
    config.rev = rev;
    if (with_key_value_port) {
      for (auto& node : config.nodes) {
        node.hostname = "127.0.0.1";
        node.services_plain.key_value = key_value_port;
      }
    }
    bucket_->update_config(std::move(config));
  }

  [[nodiscard]] auto get() const -> const std::shared_ptr<couchbase::core::bucket>&
  {
    return bucket_;
  }

  void run()
  {
    ctx_.run();
  }

  [[nodiscard]] auto io() -> asio::io_context&
  {
    return ctx_;
  }

private:
  asio::io_context ctx_{};
  couchbase::core::tls_context_provider tls_{};
  std::shared_ptr<couchbase::core::bucket> bucket_{};
};

// map_and_send() defers a command after asking for a session, and only a bootstrap completion
// drains the deferred queue. A true return from connect_session() therefore promises that the
// deferred command will be dispatched or completed: a bootstrap is pending, or the bucket is
// closed and close() cancels the command instead.

void
a_routable_node_is_connected([[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  fixture.install_config(3, /* rev = */ 1, /* with_key_value_port = */ true);
  assert_true(fixture.get()->connect_session(0), "a bootstrap was started");
}

void
an_index_one_past_the_node_list_names_no_node([[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  fixture.install_config(3, /* rev = */ 1, /* with_key_value_port = */ true);
  assert_false(fixture.get()->connect_session(3), "nothing was started");
}

void
an_index_far_beyond_the_node_list_names_no_node([[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  fixture.install_config(3, /* rev = */ 1, /* with_key_value_port = */ true);
  assert_false(fixture.get()->connect_session(99), "nothing was started");
}

void
an_index_valid_under_an_earlier_configuration_is_stale_after_a_shrink([[maybe_unused]] context& ctx)
{
  // The index is resolved under one lock and consumed under another, so this
  // is the interleaving the bounds check exists for.
  bucket_fixture fixture{};
  fixture.install_config(3, /* rev = */ 1, /* with_key_value_port = */ true);
  fixture.install_config(2, /* rev = */ 2, /* with_key_value_port = */ true);
  assert_false(fixture.get()->connect_session(2), "nothing was started");
}

void
a_node_advertising_no_key_value_port_starts_nothing([[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  fixture.install_config(3, /* rev = */ 1, /* with_key_value_port = */ false);
  assert_false(fixture.get()->connect_session(0), "nothing was started");
}

void
a_bucket_with_no_configuration_starts_nothing([[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  assert_false(fixture.get()->connect_session(0), "nothing was started");
}

void
a_closed_bucket_reports_success_because_close_cancels_deferred_commands(
  [[maybe_unused]] context& ctx)
{
  // defer_command() completes a command with request_canceled once the bucket
  // is closed, so the caller must defer rather than retry.
  bucket_fixture fixture{};
  fixture.install_config(3, /* rev = */ 1, /* with_key_value_port = */ true);
  fixture.get()->close();
  assert_true(fixture.get()->connect_session(0), "close() completes the deferred command");
}

void
a_command_is_not_deferred_behind_a_session_that_cannot_start([[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  // Node 0 owns the vbucket and is present in the topology, but advertises no
  // key-value port, so no session opens for it and no bootstrap completion will
  // drain the deferred queue. Deferring the command here would hold it until its
  // deadline; the dispatch path has to retry instead, and a strategy that
  // declines to retry turns that into an immediate completion.
  fixture.install_config(1, /* rev = */ 1, /* with_key_value_port = */ false);

  // retry_context holds a const member, so the strategy is placed by aggregate
  // initialization rather than assigned after the fact.
  const couchbase::core::operations::get_request request{
    couchbase::core::document_id{ "default", "_default", "_default", "key" },
    /* partition = */ 0,
    /* opaque = */ 0,
    /* timeout = */ {},
    { std::make_shared<couchbase::fail_fast_retry_strategy>() },
  };

  std::error_code ec{};
  auto completed{ false };
  fixture.get()->execute(request, [&ec, &completed](const auto& response) {
    completed = true;
    ec = response.ctx.ec();
  });
  fixture.run();

  assert_true(completed, "the request was completed rather than deferred");
  assert_error(ec, errc::common::request_canceled, "the declined retry completes the request");
}

// The two cases below drive direct_dispatch() and direct_re_queue(), which carry the
// current key-value operations. bucket::execute() reaches neither: it takes the
// mcbp_command path through map_and_send(), so a regression in either branch is
// invisible to the case above.
[[nodiscard]] auto
fail_fast_queue_request(std::error_code& ec, bool& completed)
  -> std::shared_ptr<couchbase::core::mcbp::queue_request>
{
  auto request = std::make_shared<couchbase::core::mcbp::queue_request>(
    couchbase::core::protocol::magic::client_request,
    couchbase::core::protocol::client_opcode::get,
    [&ec, &completed](std::shared_ptr<couchbase::core::mcbp::queue_response> /* response */,
                      std::shared_ptr<couchbase::core::mcbp::queue_request> /* request */,
                      std::error_code error) {
      completed = true;
      ec = error;
    });
  request->key_ = { std::byte{ 'k' } };
  request->vbucket_ = 0;
  request->retry_strategy_ = std::make_shared<couchbase::fail_fast_retry_strategy>();
  return request;
}

void
a_queue_request_is_not_deferred_behind_a_session_that_cannot_start([[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  fixture.install_config(1, /* rev = */ 1, /* with_key_value_port = */ false);

  std::error_code ec{};
  auto completed{ false };
  const auto rc = fixture.get()->direct_dispatch(fail_fast_queue_request(ec, completed));
  fixture.run();

  // The bucket-level path reports the refusal through its return value; completing
  // the request is cluster_impl's job, and there is no cluster here. Deferring
  // would report neither.
  assert_error(rc, errc::common::service_not_available, "the refusal reported to the caller");
  assert_false(completed, "the bucket path does not complete the request itself");
}

void
a_re_queued_request_is_not_deferred_behind_a_session_that_cannot_start(
  [[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  fixture.install_config(1, /* rev = */ 1, /* with_key_value_port = */ false);

  std::error_code ec{};
  auto completed{ false };
  fixture.get()->direct_re_queue(fail_fast_queue_request(ec, completed), /* is_retry = */ true);
  fixture.run();

  // A re-queue is driven by a backoff timer that ignores what it returns, so this
  // path has to complete the request itself.
  assert_true(completed, "the re-queued request was completed rather than deferred");
  assert_error(ec, errc::common::service_not_available, "the code it was completed with");
}

void
an_expired_deadline_on_a_replica_read_is_unambiguous([[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  // The routed node advertises no key-value port, so the operation retries for
  // as long as its deadline allows and never dispatches. A read cannot have
  // mutated anything, so the deadline must classify as unambiguous.
  fixture.install_config(1, /* rev = */ 1, /* with_key_value_port = */ false);

  const couchbase::core::operations::get_replica_request request{
    couchbase::core::document_id{ "default", "_default", "_default", "key" },
    /* timeout = */ std::chrono::milliseconds{ 200 },
  };

  std::error_code ec{};
  auto completed{ false };
  fixture.get()->execute(request, [&ec, &completed](const auto& response) {
    completed = true;
    ec = response.ctx.ec();
  });
  fixture.run();

  assert_true(completed, "the request was completed");
  assert_error(ec, errc::common::unambiguous_timeout, "a read that never dispatched");
}

/**
 * Retries every reason after a backoff longer than the deadline, which cap_duration() shortens to
 * end at the deadline. Declines, and counts, any retry asked for after the completion.
 */
class retry_at_the_deadline : public couchbase::retry_strategy
{
public:
  explicit retry_at_the_deadline(const bool& completed)
    : completed_{ completed }
  {
  }

  auto retry_after(const couchbase::retry_request& /* request */,
                   couchbase::retry_reason /* reason */) -> couchbase::retry_action override
  {
    if (completed_) {
      ++retries_after_completion_;
      return couchbase::retry_action::do_not_retry();
    }
    return couchbase::retry_action{ std::chrono::seconds{ 10 } };
  }

  [[nodiscard]] auto to_string() const -> std::string override
  {
    return "retry_at_the_deadline";
  }

  [[nodiscard]] auto retries_after_completion() const -> std::size_t
  {
    return retries_after_completion_;
  }

private:
  const bool& completed_;
  std::size_t retries_after_completion_{ 0 };
};

void
a_retry_queued_with_the_deadline_does_not_run_after_the_completion([[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  fixture.install_config(1, /* rev = */ 1, /* with_key_value_port = */ false);

  auto completed{ false };
  auto strategy = std::make_shared<retry_at_the_deadline>(completed);
  const couchbase::core::operations::get_replica_request request{
    couchbase::core::document_id{ "default", "_default", "_default", "key" },
    /* timeout = */ std::chrono::milliseconds{ 500 },
    /* partition = */ 0,
    /* opaque = */ 0,
    { strategy },
  };

  using command =
    couchbase::core::operations::mcbp_command<couchbase::core::bucket,
                                              couchbase::core::operations::get_replica_request>;
  auto cmd = std::make_shared<command>(
    fixture.io(), fixture.get(), request, std::chrono::milliseconds{ 500 });
  std::error_code ec{};
  cmd->start([&ec, &completed](std::error_code error,
                               std::optional<couchbase::core::io::mcbp_message>&& /* msg */) {
    completed = true;
    ec = error;
  });
  // What bucket::execute() does for a configured bucket. The first lap runs inline and, with no
  // session to route to, arms the retry.
  fixture.get()->map_and_send(cmd);

  // The retry completion is queued behind the deadline only when the retry expires after the
  // deadline and within the capped margin. One armed earlier runs first, asio gives equal expiries
  // no order, and one left uncapped is still pending when the deadline cancels it. Asserted after
  // run(), since the handler captures locals that must outlive the run.
  const auto armed_after_deadline = cmd->retry_backoff.expiry() > cmd->deadline_expiry_;
  const auto capped =
    cmd->retry_backoff.expiry() - cmd->deadline_expiry_ < std::chrono::seconds{ 1 };

  // Starting the io context after both expiries makes its first reactor pass queue both
  // completions, the deadline first.
  std::this_thread::sleep_until(
    std::min(cmd->retry_backoff.expiry(), cmd->deadline_expiry_ + std::chrono::seconds{ 1 }) +
    std::chrono::milliseconds{ 50 });
  const auto both_expired = std::chrono::steady_clock::now() > cmd->retry_backoff.expiry();
  fixture.run();

  assert_true(armed_after_deadline, "the retry expires after the deadline");
  assert_true(capped, "the retry is capped to the deadline");
  assert_true(both_expired, "the io context started after both expiries");
  assert_true(completed, "the request was completed");
  assert_error(ec, errc::common::unambiguous_timeout, "the deadline completed the request");
  assert_eq(strategy->retries_after_completion(),
            std::size_t{ 0 },
            "no retry was taken after the completion");
}
/**
 * A get_request command completed through cancel(), the path a deadline takes. @p completed is the
 * flag retry_at_the_deadline reads, and @p handler_calls counts the completions.
 */
[[nodiscard]] auto
completed_get(bucket_fixture& fixture, bool& completed, int& handler_calls)
  -> std::pair<std::shared_ptr<couchbase::core::operations::mcbp_command<
                 couchbase::core::bucket,
                 couchbase::core::operations::get_request>>,
               std::shared_ptr<retry_at_the_deadline>>
{
  auto strategy = std::make_shared<retry_at_the_deadline>(completed);
  couchbase::core::operations::get_request request{
    couchbase::core::document_id{ "default", "_default", "_default", "key" },
    /* partition = */ 0,
    /* opaque = */ 0,
    /* timeout = */ std::chrono::milliseconds{ 500 },
    { strategy },
  };
  auto cmd = std::make_shared<
    couchbase::core::operations::mcbp_command<couchbase::core::bucket,
                                              couchbase::core::operations::get_request>>(
    fixture.io(), fixture.get(), std::move(request), std::chrono::milliseconds{ 500 });
  cmd->start(
    [&completed, &handler_calls](std::error_code /* ec */,
                                 std::optional<couchbase::core::io::mcbp_message>&& /* msg */) {
      completed = true;
      ++handler_calls;
    });
  cmd->cancel(couchbase::retry_reason::do_not_retry);
  return { cmd, strategy };
}

void
a_completed_command_is_not_routed([[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  // No configuration, so a lap fails to map the key and asks the strategy for a retry.
  auto completed{ false };
  auto handler_calls{ 0 };
  auto [cmd, strategy] = completed_get(fixture, completed, handler_calls);
  const auto calls_before = handler_calls;

  fixture.get()->map_and_send(cmd);
  fixture.run();

  assert_eq(calls_before, 1, "cancel() ran the handler once");
  assert_eq(handler_calls, 1, "the handler did not run again");
  assert_eq(strategy->retries_after_completion(),
            std::size_t{ 0 },
            "no retry was taken after the completion");
}

void
a_completed_command_is_not_scheduled_for_retry([[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  auto completed{ false };
  auto handler_calls{ 0 };
  auto [cmd, strategy] = completed_get(fixture, completed, handler_calls);
  const auto calls_before = handler_calls;

  fixture.get()->schedule_for_retry(cmd, std::chrono::milliseconds{ 10 });
  const auto armed = cmd->retry_backoff.cancel();
  fixture.run();

  assert_eq(calls_before, 1, "cancel() ran the handler once");
  assert_eq(handler_calls, 1, "the handler did not run again");
  assert_eq(armed, std::size_t{ 0 }, "no retry timer is armed");
}

// A closed bucket abandons the commands it still holds. Their deadlines have not passed, so each
// completes with request_canceled; a timeout would misreport it.

[[nodiscard]] auto
default_collection_get() -> couchbase::core::operations::get_request
{
  return couchbase::core::operations::get_request{ couchbase::core::document_id{
    "default", "_default", "_default", "key" } };
}

using get_command =
  couchbase::core::operations::mcbp_command<couchbase::core::bucket,
                                            couchbase::core::operations::get_request>;

[[nodiscard]] auto
started_get(bucket_fixture& fixture, std::vector<std::error_code>& completions)
  -> std::shared_ptr<get_command>
{
  auto cmd = std::make_shared<get_command>(
    fixture.io(), fixture.get(), default_collection_get(), std::chrono::milliseconds{ 10'000 });
  cmd->start([&completions](std::error_code ec,
                            std::optional<couchbase::core::io::mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });
  return cmd;
}

void
a_command_waiting_for_the_configuration_is_canceled_by_close([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  bucket_fixture fixture{};
  fixture.get()->execute(default_collection_get(), [&completions](const auto& response) {
    completions.push_back(response.ctx.ec());
  });

  fixture.get()->close();
  fixture.run();

  assert_eq(completions.size(), std::size_t{ 1 }, "close() answers the command once");
  assert_error(completions.front(), errc::common::request_canceled, "the command was abandoned");
}

void
a_command_waiting_for_a_session_is_canceled_by_close([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  bucket_fixture fixture{};
  // Node 0 owns the vbucket and advertises a key-value port, so the command waits for the session
  // that connect_session() starts.
  fixture.install_config(1, /* rev = */ 1, /* with_key_value_port = */ true);
  fixture.get()->execute(default_collection_get(), [&completions](const auto& response) {
    completions.push_back(response.ctx.ec());
  });

  fixture.get()->close();
  fixture.run();

  assert_eq(completions.size(), std::size_t{ 1 }, "close() answers the command once");
  assert_error(completions.front(), errc::common::request_canceled, "the command was abandoned");
}

void
a_command_backing_off_when_its_bucket_closes_is_canceled([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  bucket_fixture fixture{};
  auto cmd = started_get(fixture, completions);
  fixture.get()->schedule_for_retry(cmd, std::chrono::milliseconds{ 10 });

  fixture.get()->close();
  assert_eq(completions.size(), std::size_t{ 1 }, "close() answers it before the backoff ends");
  fixture.run();

  assert_eq(completions.size(), std::size_t{ 1 }, "close() answers the command once");
  assert_error(completions.front(), errc::common::request_canceled, "the command was abandoned");
}

void
a_command_dispatched_after_close_is_canceled([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  bucket_fixture fixture{};
  fixture.get()->close();
  // Started after close(), so the stopped queue's on_stop() arrives through the io_context, after
  // map_and_send() has answered the command.
  auto cmd = started_get(fixture, completions);
  fixture.get()->map_and_send(cmd);
  assert_eq(completions.size(), std::size_t{ 1 }, "map_and_send() answers it before on_stop()");
  fixture.run();

  assert_eq(completions.size(), std::size_t{ 1 }, "map_and_send() answers the command once");
  assert_error(completions.front(), errc::common::request_canceled, "the command was abandoned");
}

void
a_retry_scheduled_after_close_is_canceled([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  bucket_fixture fixture{};
  fixture.get()->close();
  // Started after close(), so the stopped queue's on_stop() arrives through the io_context, after
  // the retry. Inside a real close, commands answered by the sessions retry before the queue stops.
  auto cmd = started_get(fixture, completions);
  fixture.get()->schedule_for_retry(cmd, std::chrono::milliseconds{ 10 });
  assert_eq(
    completions.size(), std::size_t{ 1 }, "schedule_for_retry() answers it before on_stop()");
  fixture.run();

  assert_eq(completions.size(), std::size_t{ 1 }, "schedule_for_retry() answers the command once");
  assert_error(completions.front(), errc::common::request_canceled, "the command was abandoned");
}

// CXXCBC-1290. Each site checks the bucket or session configuration and then defers. The hook runs
// between the two and does what a bootstrap completion does: installs the configuration and
// drains the deferred queue. No later drain is due, so the request reaches the session only if the
// site notices that drain.
[[nodiscard]] auto
node_session(asio::io_context& io) -> couchbase::core::io::mcbp_session
{
  return { "client-id", "node-0",
           io,          couchbase::core::origin{ {}, "127.0.0.1", key_value_port, lazy_options() },
           nullptr,     "default",
           {} };
}

void
drain_before_defer(bucket_fixture& fixture,
                   const couchbase::core::io::mcbp_session& session,
                   bool bucket_configured)
{
  if (bucket_configured) {
    fixture.install_config(1, /* rev = */ 1, /* with_key_value_port = */ true);
    fixture.get()->unit_test_api().add_session(0, session);
  }
  fixture.get()->unit_test_api().on_before_defer(
    [&fixture, session, bucket_configured, fired = false]() mutable {
      if (std::exchange(fired, true)) {
        return;
      }
      auto config = config_with_vbmap(vbucket_map{ { 0 } }, /* num_replicas = */ 0, 1);
      config.nodes[0].hostname = "127.0.0.1";
      config.nodes[0].services_plain.key_value = key_value_port;
      session.unit_test_api().update_configuration(config);
      fixture.install_config(1, /* rev = */ bucket_configured ? 2 : 1, true);
      fixture.get()->unit_test_api().add_session(0, session);
    });
}

void
assert_sent(const couchbase::core::io::mcbp_session& session)
{
  assert_true(session.unit_test_api().pending_opcodes() ==
                std::vector{ couchbase::core::protocol::client_opcode::get },
              "the request was written to the session, not left in the deferred queue");
}

void
execute_sees_a_drain_after_its_configuration_check([[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  auto session = node_session(fixture.io());
  drain_before_defer(fixture, session, /* bucket_configured = */ false);
  fixture.get()->execute(default_collection_get(), [](const auto& /* response */) {
  });
  assert_sent(session);
}

void
map_and_send_sees_a_drain_after_its_session_check([[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  auto session = node_session(fixture.io());
  drain_before_defer(fixture, session, /* bucket_configured = */ true);
  fixture.get()->execute(default_collection_get(), [](const auto& /* response */) {
  });
  assert_sent(session);
}

void
direct_dispatch_sees_a_drain_after_its_configuration_check([[maybe_unused]] context& ctx)
{
  std::error_code ec{};
  auto completed{ false };
  bucket_fixture fixture{};
  auto session = node_session(fixture.io());
  drain_before_defer(fixture, session, /* bucket_configured = */ false);
  assert_success(fixture.get()->direct_dispatch(fail_fast_queue_request(ec, completed)),
                 "dispatched");
  assert_sent(session);
}

void
direct_dispatch_sees_a_drain_after_its_session_check([[maybe_unused]] context& ctx)
{
  std::error_code ec{};
  auto completed{ false };
  bucket_fixture fixture{};
  auto session = node_session(fixture.io());
  drain_before_defer(fixture, session, /* bucket_configured = */ true);
  assert_success(fixture.get()->direct_dispatch(fail_fast_queue_request(ec, completed)),
                 "dispatched");
  assert_sent(session);
}

void
direct_re_queue_sees_a_drain_after_its_session_check([[maybe_unused]] context& ctx)
{
  std::error_code ec{};
  auto completed{ false };
  bucket_fixture fixture{};
  auto session = node_session(fixture.io());
  drain_before_defer(fixture, session, /* bucket_configured = */ true);
  assert_success(fixture.get()->direct_re_queue(fail_fast_queue_request(ec, completed), false),
                 "re-queued");
  assert_sent(session);
}

void
with_configuration_sees_a_drain_after_its_configuration_check([[maybe_unused]] context& ctx)
{
  std::shared_ptr<couchbase::core::topology::configuration> received{};
  bucket_fixture fixture{};
  drain_before_defer(fixture, node_session(fixture.io()), /* bucket_configured = */ false);
  fixture.get()->with_configuration(
    [&received](std::error_code /* ec */,
                std::shared_ptr<couchbase::core::topology::configuration> config) {
      received = std::move(config);
    });
  assert_true(received != nullptr, "the handler received the configuration before close()");
}

void
next_session_index_cycles_sequentially_across_sessions([[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  fixture.install_config(3, /* rev = */ 1, /* with_key_value_port = */ true);
  assert_true(fixture.get()->connect_session(0), "session 0 started");
  assert_true(fixture.get()->connect_session(1), "session 1 started");
  assert_true(fixture.get()->connect_session(2), "session 2 started");

  auto api = fixture.get()->unit_test_api();
  const std::array<std::size_t, 6> expected{ 0, 1, 2, 0, 1, 2 };
  for (std::size_t i = 0; i < expected.size(); ++i) {
    assert_eq(
      api.next_session_index(), expected[i], "round-robin index at step " + std::to_string(i));
  }
}

void
next_session_index_distributes_evenly_across_threads([[maybe_unused]] context& ctx)
{
  bucket_fixture fixture{};
  fixture.install_config(3, /* rev = */ 1, /* with_key_value_port = */ true);
  assert_true(fixture.get()->connect_session(0), "session 0 started");
  assert_true(fixture.get()->connect_session(1), "session 1 started");
  assert_true(fixture.get()->connect_session(2), "session 2 started");

  constexpr std::size_t num_threads = 8;
  constexpr std::size_t calls_per_thread = 300;
  std::array<std::atomic<std::size_t>, 3> counts{ 0, 0, 0 };

  auto api = fixture.get()->unit_test_api();
  std::vector<std::thread> threads;
  threads.reserve(num_threads);
  for (std::size_t t = 0; t < num_threads; ++t) {
    threads.emplace_back([&api, &counts] {
      for (std::size_t i = 0; i < calls_per_thread; ++i) {
        const auto idx = api.next_session_index();
        counts.at(idx).fetch_add(1, std::memory_order_relaxed);
      }
    });
  }
  for (auto& th : threads) {
    th.join();
  }

  assert_eq(counts[0].load(), std::size_t{ 800 }, "session 0 selected 800 times");
  assert_eq(counts[1].load(), std::size_t{ 800 }, "session 1 selected 800 times");
  assert_eq(counts[2].load(), std::size_t{ 800 }, "session 2 selected 800 times");
}

void
next_session_index_selects_reachable_external_slot_when_sessions_empty(
  [[maybe_unused]] context& ctx)
{
  auto options = lazy_options();
  options.network = "external";
  options.enable_tls = false;
  bucket_fixture f{ std::move(options) };

  auto config = config_with_vbmap(vbucket_map{ { 0 }, { 1 }, { 2 } }, /* num_replicas = */ 0, 3);
  config.rev = 1;
  config.nodes[0].hostname = "internal-0.example.com";
  config.nodes[0].services_plain.key_value = key_value_port;

  config.nodes[1].hostname = "internal-1.example.com";
  config.nodes[1].services_plain.key_value = key_value_port;
  config.nodes[1].alt["external"] = { "external", "127.0.0.1", {}, {} };
  config.nodes[1].alt["external"].services_plain.key_value = 31211;

  config.nodes[2].hostname = "internal-2.example.com";
  config.nodes[2].services_plain.key_value = key_value_port;
  config.nodes[2].alt["external"] = { "external", "127.0.0.1", {}, {} };
  config.nodes[2].alt["external"].services_plain.key_value = 31212;

  f.get()->update_config(std::move(config));

  auto api = f.get()->unit_test_api();
  assert_eq(
    api.next_session_index(), std::size_t{ 1 }, "first call picks reachable external slot 1");
  assert_eq(
    api.next_session_index(), std::size_t{ 2 }, "second call picks reachable external slot 2");
  assert_eq(api.next_session_index(), std::size_t{ 1 }, "wraps across reachable external slots");
  assert_false(f.get()->connect_session(0), "unreachable slot 0 refuses lazy connect");
  assert_true(f.get()->connect_session(1), "slot 1 session started");
  assert_true(f.get()->connect_session(2), "slot 2 session started");
  for (const auto expected : { std::size_t{ 2 }, std::size_t{ 1 }, std::size_t{ 2 } }) {
    assert_eq(api.next_session_index(), expected, "sparse sessions_ skips absent slot 0");
  }
}

void
kv_node_without_external_kv_port_is_logged_and_unconnected([[maybe_unused]] context& ctx)
{
  struct scoped_error_capture {
    struct state {
      std::mutex mutex{};
      std::vector<std::string> errors{};
    };
    std::shared_ptr<state> state_{ std::make_shared<state>() };

    scoped_error_capture()
    {
      couchbase::logger::register_log_callback([s = state_](std::string_view msg,
                                                            couchbase::logger::log_level level,
                                                            couchbase::logger::log_location) {
        if (level == couchbase::logger::log_level::error) {
          const std::scoped_lock lock(s->mutex);
          s->errors.emplace_back(msg);
        }
      });
      couchbase::logger::set_level(couchbase::logger::log_level::trace);
    }

    ~scoped_error_capture()
    {
      couchbase::logger::unregister_log_callback();
      couchbase::logger::set_level(couchbase::logger::log_level::info);
    }

    [[nodiscard]] auto errors_containing(std::string_view needle) const -> std::size_t
    {
      const std::scoped_lock lock(state_->mutex);
      std::size_t n{ 0 };
      for (const auto& line : state_->errors) {
        if (line.find(needle) != std::string::npos) {
          ++n;
        }
      }
      return n;
    }
  };

  auto options = lazy_options();
  options.network = "external";
  options.enable_tls = false;
  bucket_fixture f{ std::move(options) };

  auto config = config_with_vbmap(vbucket_map{ { 0 }, { 1 } }, /* num_replicas = */ 0, 2);
  config.rev = 1;
  config.nodes[0].hostname = "internal-0.example.com";
  config.nodes[0].services_plain.key_value = key_value_port;
  config.nodes[0].alt["external"] = { "external", "ext0.example.com", {}, {} };
  config.nodes[0].alt["external"].services_plain.key_value = 31210;

  config.nodes[1].hostname = "internal-1.example.com";
  config.nodes[1].services_plain.key_value = key_value_port;
  config.nodes[1].alt["external"] = { "external", "ext1.example.com", {}, {} };
  config.nodes[1].alt["external"].services_plain.management = 38091;

  const scoped_error_capture log{};
  f.get()->update_config(std::move(config));

  assert_false(f.get()->connect_session(1), "slot 1 cannot be connected without external kv port");
  assert_eq(log.errors_containing("internal-1.example.com"),
            std::size_t{ 1 },
            "kv node lacking external kv port is logged as unconnected");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_routable_node_is_connected), {}, timeout::fast },
      { CASE(an_index_one_past_the_node_list_names_no_node), {}, timeout::fast },
      { CASE(an_index_far_beyond_the_node_list_names_no_node), {}, timeout::fast },
      { CASE(an_index_valid_under_an_earlier_configuration_is_stale_after_a_shrink),
        {},
        timeout::fast },
      { CASE(a_node_advertising_no_key_value_port_starts_nothing), {}, timeout::fast },
      { CASE(a_bucket_with_no_configuration_starts_nothing), {}, timeout::fast },
      { CASE(a_closed_bucket_reports_success_because_close_cancels_deferred_commands),
        {},
        timeout::fast },
      { CASE(a_command_is_not_deferred_behind_a_session_that_cannot_start), {}, timeout::fast },
      { CASE(a_queue_request_is_not_deferred_behind_a_session_that_cannot_start),
        {},
        timeout::fast },
      { CASE(a_re_queued_request_is_not_deferred_behind_a_session_that_cannot_start),
        {},
        timeout::fast },
      { CASE(an_expired_deadline_on_a_replica_read_is_unambiguous), {}, timeout::fast },
      { CASE(a_retry_queued_with_the_deadline_does_not_run_after_the_completion),
        {},
        timeout::fast },
      { CASE(a_completed_command_is_not_routed), {}, timeout::fast },
      { CASE(a_completed_command_is_not_scheduled_for_retry), {}, timeout::fast },
      { CASE(a_command_waiting_for_the_configuration_is_canceled_by_close), {}, timeout::fast },
      { CASE(a_command_waiting_for_a_session_is_canceled_by_close), {}, timeout::fast },
      { CASE(a_command_backing_off_when_its_bucket_closes_is_canceled), {}, timeout::fast },
      { CASE(a_command_dispatched_after_close_is_canceled), {}, timeout::fast },
      { CASE(a_retry_scheduled_after_close_is_canceled), {}, timeout::fast },
      { CASE(execute_sees_a_drain_after_its_configuration_check), {}, timeout::fast },
      { CASE(map_and_send_sees_a_drain_after_its_session_check), {}, timeout::fast },
      { CASE(direct_dispatch_sees_a_drain_after_its_configuration_check), {}, timeout::fast },
      { CASE(direct_dispatch_sees_a_drain_after_its_session_check), {}, timeout::fast },
      { CASE(direct_re_queue_sees_a_drain_after_its_session_check), {}, timeout::fast },
      { CASE(with_configuration_sees_a_drain_after_its_configuration_check), {}, timeout::fast },
      { CASE(next_session_index_cycles_sequentially_across_sessions), {}, timeout::fast },
      { CASE(next_session_index_distributes_evenly_across_threads), {}, timeout::fast },
      { CASE(next_session_index_selects_reachable_external_slot_when_sessions_empty),
        {},
        timeout::fast },
      { CASE(kv_node_without_external_kv_port_is_logged_and_unconnected), {}, timeout::fast },
    },
  };
}

} // namespace couchbase::test
