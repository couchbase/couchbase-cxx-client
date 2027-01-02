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

/*
 * A completed mcbp_command writes nothing more. Collection resolution subscribes GetCollectionID
 * under an opaque the command does not record, so cancel() cannot withdraw it, and the paths that
 * continue from its response have to stop on their own. A mutation that times out before collection
 * resolution completes reports unambiguous_timeout, because the server cannot have received it.
 *
 * The session is never bootstrapped, so a write lands in its pending buffer and no case touches the
 * network. Every write is subscribed under an opaque the session hands out, which is what
 * requests_written_since() counts. Each case declares its completions before the fixture, whose
 * teardown can still run a command's completion.
 */

#include "framework/test_registry.hxx"

#include "core/app_telemetry_meter.hxx"
#include "core/bucket.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_label_listener.hxx"
#include "core/impl/bootstrap_state_listener.hxx"
#include "core/impl/with_cancellation.hxx"
#include "core/io/mcbp_command.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/io/mcbp_session_unit_test_api.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/operations/document_get.hxx"
#include "core/operations/document_get_replica.hxx"
#include "core/operations/document_upsert.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
#include "core/protocol/hello_feature.hxx"
#include "core/tls_context_provider.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/durability_level.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/fail_fast_retry_strategy.hxx>
#include <couchbase/retry_reason.hxx>
#include <couchbase/retry_strategy.hxx>

#include <asio/error.hpp>
#include <asio/io_context.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using couchbase::core::bucket;
using couchbase::core::io::mcbp_message;
using couchbase::core::io::mcbp_session;

constexpr std::chrono::milliseconds command_timeout{ 10'000 };
constexpr std::uint32_t resolved_collection_uid{ 8 };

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

class command_fixture
{
public:
  explicit command_fixture(bool enable_orphan_reporting = true,
                           std::shared_ptr<couchbase::retry_strategy> default_strategy = nullptr,
                           bool override_default_strategy = false)
    : bucket_{ std::make_shared<bucket>(
        "client-id",
        io_,
        tls_,
        couchbase::core::tracing::tracer_wrapper::create(
          std::make_shared<couchbase::core::tracing::noop_tracer>(),
          std::make_shared<couchbase::core::cluster_label_listener>()),
        couchbase::core::metrics::meter_wrapper::create(
          std::make_shared<couchbase::core::metrics::noop_meter>(),
          std::make_shared<couchbase::core::cluster_label_listener>()),
        enable_orphan_reporting ? std::make_shared<couchbase::core::orphan_reporter>(
                                    io_,
                                    couchbase::core::orphan_reporter_options{})
                                : nullptr,
        std::make_shared<couchbase::core::app_telemetry_meter>(),
        "default",
        make_origin(std::move(default_strategy), override_default_strategy),
        std::vector<couchbase::core::protocol::hello_feature>{},
        nullptr) }
    , session_{ "client-id",
                "node-uuid",
                io_,
                couchbase::core::origin(
                  couchbase::core::cluster_credentials{ "user", "pass" },
                  couchbase::core::utils::parse_connection_string("couchbase://127.0.0.1")),
                std::make_shared<stub_bootstrap_listener>(),
                "default",
                { couchbase::core::protocol::hello_feature::collections } }
  {
  }

  ~command_fixture()
  {
    bucket_->close();
    session_.stop(couchbase::retry_reason::do_not_retry);
    io_.restart();
    io_.run();
  }

  command_fixture(const command_fixture&) = delete;
  command_fixture(command_fixture&&) = delete;
  auto operator=(const command_fixture&) -> command_fixture& = delete;
  auto operator=(command_fixture&&) -> command_fixture& = delete;

  template<typename Request>
  [[nodiscard]] auto make_command(Request request)
    -> std::shared_ptr<couchbase::core::operations::mcbp_command<bucket, Request>>
  {
    return std::make_shared<couchbase::core::operations::mcbp_command<bucket, Request>>(
      io_, bucket_, std::move(request), command_timeout);
  }

  void close_bucket()
  {
    bucket_->close();
  }

  [[nodiscard]] auto io() -> asio::io_context&
  {
    return io_;
  }

  [[nodiscard]] auto manager() -> std::shared_ptr<bucket>
  {
    return bucket_;
  }

  [[nodiscard]] auto session() -> mcbp_session&
  {
    return session_;
  }

  // Withdraws every subscription made after `marker` and returns how many there were.
  [[nodiscard]] auto requests_written_since(std::uint32_t marker) -> std::size_t
  {
    const auto last = session_.next_opaque();
    std::size_t written{ 0 };
    for (auto opaque = marker + 1; opaque < last; ++opaque) {
      if (session_.cancel(
            opaque, asio::error::operation_aborted, couchbase::retry_reason::do_not_retry)) {
        ++written;
      }
    }
    return written;
  }

private:
  static auto make_origin(std::shared_ptr<couchbase::retry_strategy> default_strategy,
                          bool override_default_strategy) -> couchbase::core::origin
  {
    couchbase::core::origin origin{};
    if (override_default_strategy) {
      origin.options().default_retry_strategy_ = std::move(default_strategy);
    }
    return origin;
  }

  asio::io_context io_{};
  couchbase::core::tls_context_provider tls_{};
  std::shared_ptr<bucket> bucket_;
  mcbp_session session_;
};

[[nodiscard]] auto
named_collection_key() -> couchbase::core::document_id
{
  return { "default", "inventory", "airline", "key" };
}

void
a_mutation_that_times_out_during_collection_resolution_is_not_sent([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{};
  request.id = named_collection_key();
  auto cmd = fixture.make_command(std::move(request));

  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });

  // No collection id is cached, so the dispatch writes GetCollectionID and waits for it.
  cmd->send_to(fixture.session());
  // The deadline handler's call.
  cmd->cancel(couchbase::retry_reason::do_not_retry);
  assert_eq(completions.size(), std::size_t{ 1 }, "the timeout completes the command");
  const auto completed_at = fixture.session().next_opaque();

  // What the GetCollectionID success branch does once its response arrives.
  fixture.session().update_collection_uid(cmd->request.id.collection_path(),
                                          resolved_collection_uid);
  cmd->request.id.collection_uid(resolved_collection_uid);
  cmd->send();

  // A write here is the upsert itself, applied by the server after the caller was told it timed
  // out.
  assert_eq(fixture.requests_written_since(completed_at),
            std::size_t{ 0 },
            "nothing is written after the completion");
  assert_eq(completions.size(), std::size_t{ 1 }, "the command completes once");
}

void
a_cancelled_replica_read_does_not_resolve_its_collection([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{};
  couchbase::core::impl::with_cancellation<couchbase::core::operations::get_replica_request>
    request{};
  request.id = named_collection_key();
  auto cmd = fixture.make_command(std::move(request));

  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });
  cmd->session_ = fixture.session();

  const auto marker = fixture.session().next_opaque();
  // Both calls arrive off the command strand and are queued on it in this order: a sibling's
  // cancellation, then the unknown-collection retry that was already in flight.
  cmd->cancel(couchbase::retry_reason::do_not_retry, /* is_timeout = */ false);
  cmd->request_collection_id();
  fixture.io().run();

  assert_eq(completions.size(), std::size_t{ 1 }, "the cancellation completes the command");
  assert_eq(completions.front(),
            std::error_code{ couchbase::errc::common::request_canceled },
            "and is its answer");
  assert_eq(fixture.requests_written_since(marker),
            std::size_t{ 0 },
            "a cancelled command writes no GetCollectionID");
}

void
an_unknown_collection_response_after_completion_arms_no_retry([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{};
  request.id = named_collection_key();
  auto cmd = fixture.make_command(std::move(request));

  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });
  cmd->session_ = fixture.session();
  // A cancellation that leaves the deadline far off, as a closed bucket's does.
  cmd->cancel(couchbase::retry_reason::do_not_retry);
  assert_eq(completions.size(), std::size_t{ 1 }, "the cancellation completes the command");

  // An unknown-collection response that was queued behind the cancellation.
  cmd->handle_unknown_collection();

  // An armed backoff ends in request_collection_id(), and holds the command until it fires.
  assert_eq(cmd->retry_backoff.cancel(), std::size_t{ 0 }, "a completed command arms no retry");
  assert_eq(completions.size(), std::size_t{ 1 }, "the command completes once");
}

void
a_mutation_that_times_out_during_collection_resolution_is_unambiguous([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{};
  request.id = named_collection_key();
  auto cmd = fixture.make_command(std::move(request));

  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });

  // Only GetCollectionID is written; the upsert waits for its response.
  cmd->send_to(fixture.session());
  cmd->cancel(couchbase::retry_reason::do_not_retry);

  assert_eq(completions.size(), std::size_t{ 1 }, "the timeout completes the command");
  assert_eq(completions.front(),
            std::error_code{ couchbase::errc::common::unambiguous_timeout },
            "a mutation the server never received");
}

void
a_mutation_that_times_out_after_it_was_written_is_ambiguous([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{};
  request.id = named_collection_key();
  auto cmd = fixture.make_command(std::move(request));

  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });

  fixture.session().update_collection_uid(cmd->request.id.collection_path(),
                                          resolved_collection_uid);
  cmd->send_to(fixture.session());
  // cancel() then finds no subscription to withdraw, as when the session has already taken the
  // response, and classifies the timeout itself.
  cmd->opaque_ = fixture.session().next_opaque(); // an opaque with no subscription
  cmd->cancel(couchbase::retry_reason::do_not_retry);

  assert_eq(completions.size(), std::size_t{ 1 }, "the timeout completes the command");
  assert_eq(completions.front(),
            std::error_code{ couchbase::errc::common::ambiguous_timeout },
            "a mutation the server may have applied");
}

void
a_mutation_whose_collection_stays_unknown_until_its_deadline_is_unambiguous(
  [[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{};
  request.id = named_collection_key();
  request.timeout = scaled_budget(std::chrono::milliseconds{ 100 });
  auto cmd = fixture.make_command(std::move(request));

  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });
  cmd->session_ = fixture.session();

  // What GetCollectionID's collection_not_found answer does; the upsert itself was never written.
  cmd->handle_unknown_collection();
  assert_eq(completions.size(), std::size_t{ 0 }, "the scaled 100 ms budget schedules a retry");
  assert_eq(cmd->request.retries.retry_attempts(), std::size_t{ 1 }, "retry attempt recorded");

  // The deadline expires before the collection appears.
  cmd->cancel(couchbase::retry_reason::do_not_retry);

  assert_eq(completions.size(), std::size_t{ 1 }, "the deadline completes the command");
  assert_eq(completions.front(),
            std::error_code{ couchbase::errc::common::unambiguous_timeout },
            "a mutation the server never received");
}

void
a_mutation_rejected_for_its_collection_then_timed_out_is_unambiguous([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{};
  request.id = named_collection_key();
  auto cmd = fixture.make_command(std::move(request));
  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });

  // A stale cached id: the upsert is written under it.
  fixture.session().update_collection_uid(cmd->request.id.collection_path(),
                                          resolved_collection_uid);
  cmd->send_to(fixture.session());
  // What the response handler does when the server answers unknown_collection. The response has
  // taken the attempt's subscription, so cancel() finds nothing to withdraw.
  cmd->handle_unknown_collection();
  cmd->opaque_ = fixture.session().next_opaque(); // an opaque with no subscription
  // The deadline, while the retry resolves the collection again.
  cmd->cancel(couchbase::retry_reason::do_not_retry);

  assert_eq(completions.size(), std::size_t{ 1 }, "the timeout completes the command");
  assert_eq(completions.front(),
            std::error_code{ couchbase::errc::common::unambiguous_timeout },
            "the only attempt was rejected by the server");
}

void
a_rejected_retry_keeps_the_ambiguity_of_an_earlier_attempt([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{};
  request.id = named_collection_key();
  auto cmd = fixture.make_command(std::move(request));
  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });

  fixture.session().update_collection_uid(cmd->request.id.collection_path(),
                                          resolved_collection_uid);
  // An attempt the server may have applied, then a retry that it rejects.
  cmd->send_to(fixture.session());
  cmd->send_to(fixture.session());
  cmd->handle_unknown_collection();
  cmd->opaque_ = fixture.session().next_opaque(); // an opaque with no subscription
  cmd->cancel(couchbase::retry_reason::do_not_retry);

  assert_eq(completions.size(), std::size_t{ 1 }, "the timeout completes the command");
  assert_eq(completions.front(),
            std::error_code{ couchbase::errc::common::ambiguous_timeout },
            "the first attempt may still have been applied");
}

void
constructing_mcbp_command_moves_request_value_buffer([[maybe_unused]] context& ctx)
{
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{};
  request.id = named_collection_key();
  request.value.assign(65'536, std::byte{ 0x5a });
  const auto* original_data = request.value.data();

  auto cmd = fixture.make_command(std::move(request));

  assert_eq(cmd->request.value.size(), std::size_t{ 65'536 }, "request value size preserved");
  assert_true(cmd->request.value.data() == original_data,
              "mcbp_command moves the request value buffer instead of copying it");
}

// bucket::close() marks the bucket closed, then stops its sessions, which answer every written
// command with request_canceled, and only then stops the deadline queue. A command that retries
// the session's answer finds the bucket closed. Starting the command after close() keeps that
// order: the stopped queue's on_stop() arrives through the io_context, after the session's
// answer, or the retry of it, has completed the command.
template<typename Request>
[[nodiscard]] auto
answer_command_retried_on_a_closed_bucket(Request request) -> std::vector<std::error_code>
{
  std::vector<std::error_code> completions{};
  {
    command_fixture fixture{};
    fixture.close_bucket();
    request.id = { "default", "_default", "_default", "key" };
    auto cmd = fixture.make_command(std::move(request));
    cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
      completions.push_back(ec);
    });
    cmd->send_to(fixture.session());

    fixture.session().stop(couchbase::retry_reason::do_not_retry);
    assert_eq(completions.size(), std::size_t{ 1 }, "answered before on_stop() can run");
    fixture.io().run();
  }
  return completions;
}

void
an_idempotent_command_in_flight_when_its_bucket_closes_is_canceled([[maybe_unused]] context& ctx)
{
  const auto completions =
    answer_command_retried_on_a_closed_bucket(couchbase::core::operations::get_request{});

  assert_eq(completions.size(), std::size_t{ 1 }, "the command completes once");
  assert_eq(completions.front(),
            std::error_code{ couchbase::errc::common::request_canceled },
            "the retry finds the bucket closed and is abandoned, not timed out");
}

void
a_non_idempotent_command_in_flight_when_its_bucket_closes_is_canceled([[maybe_unused]] context& ctx)
{
  const auto completions =
    answer_command_retried_on_a_closed_bucket(couchbase::core::operations::upsert_request{});

  assert_eq(completions.size(), std::size_t{ 1 }, "the command completes once");
  assert_eq(completions.front(),
            std::error_code{ couchbase::errc::common::request_canceled },
            "the session's answer completes the command");
}
void
each_dispatch_of_a_command_is_encoded_afresh([[maybe_unused]] context& ctx)
{
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{ { "default", "_default", "_default", "key" },
                                                       couchbase::core::utils::to_binary("{}") };
  request.durability_level = couchbase::durability_level::majority;
  request.preserve_expiry = true;
  auto cmd = fixture.make_command(std::move(request));
  cmd->send_to(fixture.session());
  cmd->send(); // as a retry dispatches the same command again

  const auto frames = fixture.session().unit_test_api().pending_frames();
  assert_eq(frames.size(), std::size_t{ 2 }, "both dispatches are written");
  for (const auto& frame : frames) {
    // The framing extras length: a durability frame with a timeout takes 4 bytes, a
    // preserve-expiry frame 1.
    assert_eq(std::to_integer<std::size_t>(frame.at(2)),
              std::size_t{ 5 },
              "one durability frame and one preserve-expiry frame");
  }
}

void
a_command_whose_handler_throws_is_released_before_its_deadline([[maybe_unused]] context& ctx)
{
  command_fixture fixture{};
  couchbase::core::operations::get_request request{};
  request.id = { "default", "_default", "_default", "key" };
  auto cmd = fixture.make_command(std::move(request));
  cmd->start([](std::error_code /* ec */, std::optional<mcbp_message>&& /* msg */) {
    throw std::runtime_error("handler");
  });
  const std::weak_ptr weak{ cmd };

  bool thrown = false;
  try {
    cmd->cancel(couchbase::retry_reason::do_not_retry, /* is_timeout = */ false);
  } catch (const std::runtime_error&) {
    thrown = true;
  }
  cmd.reset();

  assert_true(thrown, "the handler's exception reaches the caller");
  // A linked deadline entry would keep the command alive for the ten-second timeout.
  assert_true(weak.expired(), "the deadline queue released the command");
}

void
a_command_pending_when_its_bucket_closes_is_canceled([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{};
  request.id = named_collection_key();
  auto cmd = fixture.make_command(std::move(request));
  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });

  fixture.close_bucket();

  // A timeout here would tell the caller the deadline passed, ten seconds early.
  assert_eq(completions.size(), std::size_t{ 1 }, "close() answers the command");
  assert_eq(completions.front(),
            std::error_code{ couchbase::errc::common::request_canceled },
            "the command was abandoned, not timed out");
}

void
a_timed_out_command_with_orphan_reporting_disabled_completes_cleanly([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{ /* enable_orphan_reporting = */ false };
  couchbase::core::operations::get_request request{};
  request.id = { "default", "_default", "_default", "key" };
  auto cmd = fixture.make_command(std::move(request));
  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });

  cmd->send_to(fixture.session());
  cmd->cancel(couchbase::retry_reason::do_not_retry);

  assert_eq(completions.size(), std::size_t{ 1 }, "the timeout completes the command");
  assert_eq(completions.front(),
            std::error_code{ couchbase::errc::common::unambiguous_timeout },
            "the command times out cleanly without an orphan reporter");
}

void
non_retried_command_never_constructs_retry_backoff_timer([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{};
  request.id = named_collection_key();
  auto cmd = fixture.make_command(std::move(request));

  assert_false(cmd->retry_backoff.is_constructed(),
               "constructing mcbp_command does not construct a steady_timer");
  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });
  cmd->session_ = fixture.session();
  cmd->cancel(couchbase::retry_reason::do_not_retry);

  assert_eq(completions.size(), std::size_t{ 1 }, "command completed once");
  assert_false(cmd->retry_backoff.is_constructed(),
               "completing a non-retried command never constructs a steady_timer");
  assert_false(cmd->retry_backoff.schedule(std::chrono::milliseconds{ 10 },
                                           [](std::error_code) {
                                           }),
               "scheduling retry backoff after completion is rejected");
  assert_false(cmd->retry_backoff.is_constructed(),
               "rejected post-completion schedule does not construct a steady_timer");
}

void
retried_command_constructs_and_cancels_retry_backoff_lazily([[maybe_unused]] context& ctx)
{
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{};
  request.id = named_collection_key();
  auto cmd = fixture.make_command(std::move(request));

  assert_false(cmd->retry_backoff.is_constructed(), "timer starts unconstructed");
  bool wait_aborted{ false };
  assert_true(cmd->retry_backoff.schedule(std::chrono::milliseconds{ 500 },
                                          [&wait_aborted](std::error_code ec) {
                                            wait_aborted = (ec == asio::error::operation_aborted);
                                          }),
              "scheduling retry backoff before completion succeeds");
  assert_true(cmd->retry_backoff.is_constructed(), "first retry constructs the steady_timer");
  assert_eq(cmd->retry_backoff.close_and_cancel(),
            std::size_t{ 1 },
            "close_and_cancel cancels the armed retry timer");
  fixture.io().poll();
  assert_true(wait_aborted, "cancelled retry wait completes with operation_aborted");
}

class recording_retry_strategy : public couchbase::retry_strategy
{
public:
  explicit recording_retry_strategy(std::vector<std::chrono::milliseconds> delays)
    : delays_{ std::move(delays) }
  {
  }

  auto retry_after(const couchbase::retry_request& request, couchbase::retry_reason reason)
    -> couchbase::retry_action override
  {
    const auto attempt = request.retry_attempts();
    observed_.emplace_back(attempt, reason);
    if (attempt < delays_.size()) {
      return couchbase::retry_action{ delays_[attempt] };
    }
    return couchbase::retry_action::do_not_retry();
  }

  [[nodiscard]] auto to_string() const -> std::string override
  {
    return "recording_retry_strategy";
  }

  [[nodiscard]] auto observed() const
    -> const std::vector<std::pair<std::size_t, couchbase::retry_reason>>&
  {
    return observed_;
  }

private:
  std::vector<std::chrono::milliseconds> delays_;
  std::vector<std::pair<std::size_t, couchbase::retry_reason>> observed_{};
};

void
unknown_collection_retries_follow_default_controlled_backoff([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{};
  request.id = named_collection_key();
  auto cmd = fixture.make_command(std::move(request));

  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });
  cmd->session_ = fixture.session();

  // controlled_backoff: 1, 10, 50, 100, 500 ms.
  const std::vector<std::chrono::milliseconds> expected{
    std::chrono::milliseconds{ 1 },   std::chrono::milliseconds{ 10 },
    std::chrono::milliseconds{ 50 },  std::chrono::milliseconds{ 100 },
    std::chrono::milliseconds{ 500 },
  };
  for (std::size_t i = 0; i < expected.size(); ++i) {
    const auto before = std::chrono::steady_clock::now();
    cmd->handle_unknown_collection();
    const auto after = std::chrono::steady_clock::now();
    const auto expiry = cmd->retry_backoff.expiry();

    assert_eq(cmd->request.retries.retry_attempts(), i + 1, "each retry increments attempts");
    assert_true(expiry >= before + expected[i] &&
                  expiry <= after + expected[i] + std::chrono::milliseconds{ 5 },
                "scheduled delay matches controlled_backoff for attempt");
  }

  assert_eq(completions.size(), std::size_t{ 0 }, "command remains pending across retries");
  assert_eq(
    cmd->request.retries.retry_reasons(),
    std::set<couchbase::retry_reason>{ couchbase::retry_reason::key_value_collection_outdated },
    "collection_outdated retry reason is recorded");
  cmd->cancel(couchbase::retry_reason::do_not_retry);
}

void
unknown_collection_honours_custom_retry_strategy([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{};
  auto strategy = std::make_shared<recording_retry_strategy>(std::vector<std::chrono::milliseconds>{
    std::chrono::milliseconds{ 25 },
    std::chrono::milliseconds{ 75 },
  });
  couchbase::core::operations::upsert_request request{
    named_collection_key(), {}, {}, {}, {}, {}, couchbase::durability_level::none, {}, { strategy }
  };
  auto cmd = fixture.make_command(std::move(request));

  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });
  cmd->session_ = fixture.session();

  auto before = std::chrono::steady_clock::now();
  cmd->handle_unknown_collection();
  auto after = std::chrono::steady_clock::now();
  assert_true(cmd->retry_backoff.expiry() >= before + std::chrono::milliseconds{ 25 } &&
                cmd->retry_backoff.expiry() <= after + std::chrono::milliseconds{ 30 },
              "first retry uses strategy delay (25 ms)");

  before = std::chrono::steady_clock::now();
  cmd->handle_unknown_collection();
  after = std::chrono::steady_clock::now();
  assert_true(cmd->retry_backoff.expiry() >= before + std::chrono::milliseconds{ 75 } &&
                cmd->retry_backoff.expiry() <= after + std::chrono::milliseconds{ 80 },
              "second retry uses strategy delay (75 ms)");

  // Third call exceeds delays_, so the strategy declines and completes the command.
  cmd->handle_unknown_collection();
  assert_eq(completions.size(), std::size_t{ 1 }, "declined strategy completes command");
  assert_eq(completions.front(),
            std::error_code{ couchbase::errc::common::collection_not_found },
            "declined unknown_collection reports collection_not_found");
  assert_eq(strategy->observed().size(), std::size_t{ 3 }, "strategy consulted on every response");
  for (std::size_t i = 0; i < 3; ++i) {
    assert_eq(strategy->observed()[i].first, i, "attempt count passed to strategy");
    assert_eq(strategy->observed()[i].second,
              couchbase::retry_reason::key_value_collection_outdated,
              "collection_outdated reason passed to strategy");
  }
}

void
unknown_collection_with_fail_fast_strategy_completes_with_collection_not_found(
  [[maybe_unused]] context& ctx)
{
  // Path 1: GetCollectionID returns collection_not_found.
  {
    std::vector<std::error_code> completions{};
    command_fixture fixture{};
    couchbase::core::operations::upsert_request request{
      named_collection_key(),
      {},
      {},
      {},
      {},
      {},
      couchbase::durability_level::none,
      {},
      { couchbase::make_fail_fast_retry_strategy() },
    };
    auto cmd = fixture.make_command(std::move(request));

    cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
      completions.push_back(ec);
    });
    cmd->send_to(fixture.session());

    assert_true(
      fixture.session().unit_test_api().deliver_response(
        couchbase::core::protocol::client_opcode::get_collection_id,
        static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_collection),
        cmd->opaque_.value()),
      "GetCollectionID response delivered");
    assert_eq(completions.size(), std::size_t{ 1 }, "command completes immediately");
    assert_eq(completions.front(),
              std::error_code{ couchbase::errc::common::collection_not_found },
              "fail_fast surfaces collection_not_found");
    assert_false(cmd->retry_backoff.is_constructed(), "no retry timer constructed");
    assert_eq(cmd->request.retries.retry_attempts(), std::size_t{ 0 }, "zero retries recorded");
    assert_true(cmd->request.retries.retry_reasons().empty(), "no retry reasons recorded");
  }

  // Path 2: document command with cached stale UID receives unknown_collection (0x88).
  {
    std::vector<std::error_code> completions{};
    std::optional<std::uint16_t> observed_status{};
    command_fixture fixture{};
    couchbase::core::operations::upsert_request request{
      named_collection_key(),
      {},
      {},
      {},
      {},
      {},
      couchbase::durability_level::none,
      {},
      { couchbase::make_fail_fast_retry_strategy() },
    };
    auto cmd = fixture.make_command(std::move(request));

    cmd->start(
      [&completions, &observed_status](std::error_code ec, std::optional<mcbp_message>&& msg) {
        completions.push_back(ec);
        if (msg) {
          observed_status = msg->header.status();
        }
      });
    fixture.session().update_collection_uid(cmd->request.id.collection_path(),
                                            resolved_collection_uid);
    cmd->send_to(fixture.session());

    assert_true(
      fixture.session().unit_test_api().deliver_response(
        couchbase::core::protocol::client_opcode::upsert,
        static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_collection),
        cmd->request.opaque),
      "upsert unknown_collection response delivered");
    assert_eq(completions.size(), std::size_t{ 1 }, "command completes immediately");
    assert_eq(completions.front(),
              std::error_code{ couchbase::errc::common::collection_not_found },
              "fail_fast surfaces collection_not_found");
    assert_true(observed_status.has_value(), "server response preserved for error context");
    assert_eq(
      *observed_status,
      static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_collection),
      "status code matches unknown_collection");
    assert_false(cmd->retry_backoff.is_constructed(), "no retry timer constructed");
    assert_false(cmd->request.id.is_collection_resolved(),
                 "declined document 0x88 clears resolved UID on request.id");
    assert_false(
      fixture.session().get_collection_uid(cmd->request.id.collection_path()).has_value(),
      "declined document 0x88 evicts stale UID from session cache");
  }
}

void
unknown_collection_with_short_timeout_retries_and_caps_backoff([[maybe_unused]] context& ctx)
{
  // Sub-500 ms timeout with default strategy schedules progressive short retries.
  {
    std::vector<std::error_code> completions{};
    command_fixture fixture{};
    couchbase::core::operations::upsert_request request{};
    request.id = named_collection_key();
    request.timeout = scaled_budget(std::chrono::milliseconds{ 200 });
    auto cmd = fixture.make_command(std::move(request));

    cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
      completions.push_back(ec);
    });
    cmd->session_ = fixture.session();

    const auto before = std::chrono::steady_clock::now();
    cmd->handle_unknown_collection();
    const auto after = std::chrono::steady_clock::now();

    assert_eq(completions.size(), std::size_t{ 0 }, "short timeout schedules a retry");
    assert_true(cmd->retry_backoff.expiry() >= before + std::chrono::milliseconds{ 1 } &&
                  cmd->retry_backoff.expiry() <= after + std::chrono::milliseconds{ 10 },
                "first retry scheduled with 1 ms backoff");
    cmd->cancel(couchbase::retry_reason::do_not_retry);
  }

  // Backoff exceeding remaining budget (including milliseconds::max()) is capped without overflow.
  for (const auto requested :
       { std::chrono::milliseconds{ 60'000 }, std::chrono::milliseconds::max() }) {
    std::vector<std::error_code> completions{};
    command_fixture fixture{};
    auto strategy = std::make_shared<recording_retry_strategy>(
      std::vector<std::chrono::milliseconds>{ requested });
    couchbase::core::operations::upsert_request request{
      named_collection_key(),
      {},
      {},
      {},
      {},
      {},
      couchbase::durability_level::none,
      std::chrono::milliseconds{ 5'000 },
      { strategy },
    };
    auto cmd = fixture.make_command(std::move(request));

    cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
      completions.push_back(ec);
    });
    cmd->session_ = fixture.session();

    const auto before = std::chrono::steady_clock::now();
    cmd->handle_unknown_collection();
    const auto after = std::chrono::steady_clock::now();
    assert_eq(completions.size(), std::size_t{ 0 }, "command waits for its deadline");
    const auto margin = cmd->retry_backoff.expiry() - cmd->deadline_expiry_;
    assert_true(margin >= std::chrono::milliseconds{ 0 } &&
                  margin <= (after - before) + std::chrono::milliseconds{ 5 },
                "backoff capped at deadline without overflow");
    cmd->cancel(couchbase::retry_reason::do_not_retry);
  }

  // Expired deadline (remaining <= 0) with milliseconds::max() cancels directly with timeout,
  // recording no retry attempt and constructing no timer.
  {
    std::vector<std::error_code> completions{};
    command_fixture fixture{};
    auto strategy = std::make_shared<recording_retry_strategy>(
      std::vector<std::chrono::milliseconds>{ std::chrono::milliseconds::max() });
    couchbase::core::operations::upsert_request request{
      named_collection_key(),
      {},
      {},
      {},
      {},
      {},
      couchbase::durability_level::none,
      std::chrono::milliseconds{ 5'000 },
      { strategy },
    };
    auto cmd = fixture.make_command(std::move(request));

    cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
      completions.push_back(ec);
    });
    cmd->session_ = fixture.session();
    cmd->deadline_expiry_ = std::chrono::steady_clock::now() - std::chrono::milliseconds{ 10 };

    cmd->handle_unknown_collection();
    assert_eq(completions.size(), std::size_t{ 1 }, "expired deadline completes immediately");
    assert_eq(completions.front(),
              std::error_code{ couchbase::errc::common::unambiguous_timeout },
              "expired deadline reports unambiguous_timeout");
    assert_eq(cmd->request.retries.retry_attempts(),
              std::size_t{ 0 },
              "expired deadline records no phantom retry attempt");
    assert_false(cmd->retry_backoff.is_constructed(),
                 "expired deadline constructs no backoff timer");
  }

  // Expired deadline in maybe_retry() cancels directly with timeout and records no retry attempt.
  {
    std::vector<std::error_code> completions{};
    command_fixture fixture{};
    couchbase::core::operations::upsert_request request{};
    request.id = named_collection_key();
    request.timeout = std::chrono::milliseconds{ 5'000 };
    auto cmd = fixture.make_command(std::move(request));

    cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
      completions.push_back(ec);
    });
    cmd->deadline_expiry_ = std::chrono::steady_clock::now() - std::chrono::milliseconds{ 10 };

    couchbase::core::io::retry_orchestrator::maybe_retry(
      fixture.manager(),
      cmd,
      couchbase::retry_reason::key_value_not_my_vbucket,
      couchbase::errc::common::temporary_failure);
    assert_eq(completions.size(), std::size_t{ 1 }, "expired maybe_retry completes immediately");
    assert_eq(completions.front(),
              std::error_code{ couchbase::errc::common::unambiguous_timeout },
              "expired maybe_retry reports unambiguous_timeout");
    assert_eq(cmd->request.retries.retry_attempts(),
              std::size_t{ 0 },
              "expired maybe_retry records no phantom retry attempt");
    assert_false(cmd->retry_backoff.is_constructed(),
                 "expired maybe_retry constructs no backoff timer");
  }

  // Negative strategy duration clamps to 0 ms and defers immediately without constructing a timer.
  {
    std::vector<std::error_code> completions{};
    command_fixture fixture{};
    auto strategy = std::make_shared<recording_retry_strategy>(
      std::vector<std::chrono::milliseconds>{ std::chrono::milliseconds{ -50 } });
    couchbase::core::operations::upsert_request request{
      named_collection_key(),
      {},
      {},
      {},
      {},
      {},
      couchbase::durability_level::none,
      std::chrono::milliseconds{ 5'000 },
      { strategy },
    };
    auto cmd = fixture.make_command(std::move(request));

    cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
      completions.push_back(ec);
    });
    cmd->session_ = fixture.session();

    cmd->handle_unknown_collection();
    assert_eq(completions.size(), std::size_t{ 0 }, "zero-backoff retry defers asynchronously");
    assert_eq(cmd->request.retries.retry_attempts(),
              std::size_t{ 1 },
              "zero-backoff retry records the attempt");
    assert_false(cmd->retry_backoff.is_constructed(),
                 "zero-backoff retry skips steady_timer construction");
    fixture.io().poll();
    assert_true(cmd->opaque_.has_value(), "deferred retry dispatched GetCollectionID on poll");
    cmd->cancel(couchbase::retry_reason::do_not_retry);
  }
}

void
unknown_collection_on_closed_bucket_cancels_without_arming_timer([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{};
  request.id = named_collection_key();
  auto cmd = fixture.make_command(std::move(request));

  fixture.close_bucket();
  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });
  cmd->session_ = fixture.session();

  cmd->handle_unknown_collection();

  assert_eq(completions.size(), std::size_t{ 1 }, "closed bucket cancels the command");
  assert_eq(completions.front(),
            std::error_code{ couchbase::errc::common::request_canceled },
            "closed bucket reports request_canceled");
  assert_eq(cmd->request.retries.retry_attempts(),
            std::size_t{ 0 },
            "closed bucket records no retry attempt");
  assert_false(cmd->retry_backoff.is_constructed(), "no retry timer armed on closed bucket");
}

void
unknown_collection_uses_bucket_default_retry_strategy_and_handles_null(
  [[maybe_unused]] context& ctx)
{
  // Cluster default strategy is consulted when request strategy is null.
  {
    std::vector<std::error_code> completions{};
    auto default_strategy =
      std::make_shared<recording_retry_strategy>(std::vector<std::chrono::milliseconds>{});
    command_fixture fixture{ true, default_strategy, true };
    couchbase::core::operations::upsert_request request{};
    request.id = named_collection_key();
    auto cmd = fixture.make_command(std::move(request));
    cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
      completions.push_back(ec);
    });
    cmd->session_ = fixture.session();

    cmd->handle_unknown_collection();
    assert_eq(
      default_strategy->observed().size(), std::size_t{ 1 }, "cluster default strategy consulted");
    assert_eq(completions.size(), std::size_t{ 1 }, "cluster default decline completes command");
    assert_eq(completions.front(),
              std::error_code{ couchbase::errc::common::collection_not_found },
              "cluster default decline returns collection_not_found");
  }

  // Per-operation strategy overrides cluster default fail_fast.
  {
    std::vector<std::error_code> completions{};
    command_fixture fixture{ true, couchbase::make_fail_fast_retry_strategy(), true };
    auto op_strategy = std::make_shared<recording_retry_strategy>(
      std::vector<std::chrono::milliseconds>{ std::chrono::milliseconds{ 15 } });
    couchbase::core::operations::upsert_request request{
      named_collection_key(), {}, {}, {}, {}, {}, couchbase::durability_level::none, {},
      { op_strategy },
    };
    auto cmd = fixture.make_command(std::move(request));
    cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
      completions.push_back(ec);
    });
    cmd->session_ = fixture.session();

    cmd->handle_unknown_collection();
    assert_eq(completions.size(), std::size_t{ 0 }, "per-op strategy overrides cluster default");
    assert_eq(op_strategy->observed().size(), std::size_t{ 1 }, "per-op strategy consulted");
    cmd->cancel(couchbase::retry_reason::do_not_retry);
  }

  // Both request and default strategies null returns collection_not_found without retrying.
  {
    std::vector<std::error_code> completions{};
    command_fixture fixture{ true, nullptr, true };
    couchbase::core::operations::upsert_request request{};
    request.id = named_collection_key();
    auto cmd = fixture.make_command(std::move(request));
    cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
      completions.push_back(ec);
    });
    cmd->session_ = fixture.session();

    cmd->handle_unknown_collection();
    assert_eq(completions.size(), std::size_t{ 1 }, "null strategies complete immediately");
    assert_eq(completions.front(),
              std::error_code{ couchbase::errc::common::collection_not_found },
              "null strategies return collection_not_found");
  }
}

void
always_retry_reason_caps_backoff_at_deadline([[maybe_unused]] context& ctx)
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{};
  request.id = named_collection_key();
  request.timeout = std::chrono::milliseconds{ 500 };
  auto cmd = fixture.make_command(std::move(request));
  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });
  // Advance to attempt 5 so controlled_backoff returns 1000 ms (> 500 ms timeout).
  for (int i = 0; i < 5; ++i) {
    cmd->request.retries.record_retry_attempt(couchbase::retry_reason::key_value_not_my_vbucket);
  }

  const auto before = std::chrono::steady_clock::now();
  const auto decision = couchbase::core::io::retry_orchestrator::decide_retry(
    fixture.manager(), cmd, couchbase::retry_reason::key_value_not_my_vbucket);
  const auto after = std::chrono::steady_clock::now();

  assert_true(decision.should_retry(), "always_retry reason schedules a retry");
  assert_true(decision.backoff <= std::chrono::milliseconds{ 505 },
              "always_retry backoff is capped to the remaining deadline");
  assert_true(after + decision.backoff >= cmd->deadline_expiry_ &&
                before + decision.backoff <= cmd->deadline_expiry_ + std::chrono::milliseconds{ 1 },
              "capped expiry aligns with deadline regardless of thread preemption");
  cmd->cancel(couchbase::retry_reason::do_not_retry);
}

void
unknown_collection_on_cancellable_replica_command_honours_strategy([[maybe_unused]] context& ctx)
{
  // Retrying replica read runs retry timer callback on strand and re-issues GetCollectionID.
  {
    std::vector<std::error_code> completions{};
    command_fixture fixture{};
    auto strategy = std::make_shared<recording_retry_strategy>(
      std::vector<std::chrono::milliseconds>{ std::chrono::milliseconds{ 1 } });
    couchbase::core::impl::with_cancellation<couchbase::core::operations::get_replica_request>
      request{
        { named_collection_key(), std::chrono::milliseconds{ 5'000 }, 0, 0, { strategy } },
      };
    auto cmd = fixture.make_command(std::move(request));
    cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
      completions.push_back(ec);
    });
    cmd->send_to(fixture.session());
    fixture.io().poll();

    const auto first_lookup = cmd->opaque_.value();
    assert_true(
      fixture.session().unit_test_api().deliver_response(
        couchbase::core::protocol::client_opcode::get_collection_id,
        static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_collection),
        first_lookup),
      "first GetCollectionID answer delivered");
    // Run until the 1 ms backoff fires and dispatches the second GetCollectionID on the strand.
    while (cmd->opaque_.value() == first_lookup &&
           fixture.io().run_one_for(std::chrono::seconds{ 1 }) > 0) {
    }
    assert_true(cmd->opaque_.value() != first_lookup,
                "replica command re-issued GetCollectionID after strategy backoff");
    assert_eq(strategy->observed().size(), std::size_t{ 1 }, "replica strategy consulted");
    cmd->cancel(couchbase::retry_reason::do_not_retry, false);
    fixture.io().run();
  }

  // fail_fast replica read completes immediately with collection_not_found.
  {
    std::vector<std::error_code> completions{};
    command_fixture fixture{};
    couchbase::core::impl::with_cancellation<couchbase::core::operations::get_replica_request>
      request{
        {
          named_collection_key(),
          std::chrono::milliseconds{ 5'000 },
          0,
          0,
          { couchbase::make_fail_fast_retry_strategy() },
        },
      };
    auto cmd = fixture.make_command(std::move(request));
    cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
      completions.push_back(ec);
    });
    cmd->send_to(fixture.session());
    fixture.io().poll();

    assert_true(
      fixture.session().unit_test_api().deliver_response(
        couchbase::core::protocol::client_opcode::get_collection_id,
        static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_collection),
        cmd->opaque_.value()),
      "GetCollectionID answer delivered");
    fixture.io().poll();
    assert_eq(completions.size(), std::size_t{ 1 }, "fail_fast replica completes immediately");
    assert_eq(completions.front(),
              std::error_code{ couchbase::errc::common::collection_not_found },
              "fail_fast replica reports collection_not_found");
  }
}

void
unknown_collection_evicts_stale_cached_uid_and_retries_through_manifest_lag(
  [[maybe_unused]] context& ctx)
{
  // Part A: stale cached UID is evicted and a subsequent GetCollectionID 0x88 still retries.
  {
    std::vector<std::error_code> completions{};
    command_fixture fixture{};
    auto strategy =
      std::make_shared<recording_retry_strategy>(std::vector<std::chrono::milliseconds>{
        std::chrono::milliseconds{ 1 }, std::chrono::milliseconds{ 1 } });
    couchbase::core::operations::upsert_request request{
      named_collection_key(), {}, {}, {}, {}, {}, couchbase::durability_level::none, {},
      { strategy },
    };
    auto cmd = fixture.make_command(std::move(request));
    cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
      completions.push_back(ec);
    });

    const auto path = cmd->request.id.collection_path();
    fixture.session().update_collection_uid(path, resolved_collection_uid);
    cmd->send_to(fixture.session());
    assert_true(cmd->request.id.is_collection_resolved(), "initial send used cached UID");

    // Stale UID rejected with unknown_collection (0x88).
    assert_true(
      fixture.session().unit_test_api().deliver_response(
        couchbase::core::protocol::client_opcode::upsert,
        static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_collection),
        cmd->request.opaque),
      "stale UID upsert answer delivered");
    assert_false(cmd->request.id.is_collection_resolved(),
                 "stale UID cleared from request on unknown_collection");
    assert_false(fixture.session().get_collection_uid(path).has_value(),
                 "stale UID evicted from session cache");

    // Backoff fires -> GetCollectionID sent -> server still lags and answers unknown_collection.
    const auto stale_opaque = cmd->opaque_.value();
    while (cmd->opaque_.value() == stale_opaque &&
           fixture.io().run_one_for(std::chrono::seconds{ 1 }) > 0) {
    }
    const auto lookup_opaque = cmd->opaque_.value();
    assert_true(
      fixture.session().unit_test_api().deliver_response(
        couchbase::core::protocol::client_opcode::get_collection_id,
        static_cast<std::uint16_t>(couchbase::core::key_value_status_code::unknown_collection),
        lookup_opaque),
      "lagging GetCollectionID answer delivered");
    assert_eq(
      completions.size(), std::size_t{ 0 }, "lagging GetCollectionID retries after drop+recreate");
    assert_eq(
      cmd->request.retries.retry_attempts(), std::size_t{ 2 }, "second retry attempt recorded");
    cmd->cancel(couchbase::retry_reason::do_not_retry);
  }

  // Part B: conditional eviction preserves a newer UID stored by a concurrent lookup.
  {
    command_fixture fixture{};
    const auto path = named_collection_key().collection_path();
    fixture.session().update_collection_uid(path, resolved_collection_uid + 1);
    fixture.session().erase_collection_uid(path, resolved_collection_uid);
    const auto current = fixture.session().get_collection_uid(path);
    assert_true(current.has_value(), "newer UID remains cached");
    assert_eq(*current, resolved_collection_uid + 1, "conditional erase keeps newer UID");
  }
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_mutation_that_times_out_during_collection_resolution_is_not_sent),
        {},
        timeout::fast },
      { CASE(a_cancelled_replica_read_does_not_resolve_its_collection), {}, timeout::fast },
      { CASE(an_unknown_collection_response_after_completion_arms_no_retry), {}, timeout::fast },
      { CASE(a_mutation_that_times_out_during_collection_resolution_is_unambiguous),
        {},
        timeout::fast },
      { CASE(a_mutation_that_times_out_after_it_was_written_is_ambiguous), {}, timeout::fast },
      { CASE(a_mutation_whose_collection_stays_unknown_until_its_deadline_is_unambiguous),
        {},
        timeout::fast },
      { CASE(a_mutation_rejected_for_its_collection_then_timed_out_is_unambiguous),
        {},
        timeout::fast },
      { CASE(a_rejected_retry_keeps_the_ambiguity_of_an_earlier_attempt), {}, timeout::fast },
      { CASE(an_idempotent_command_in_flight_when_its_bucket_closes_is_canceled),
        {},
        timeout::fast },
      { CASE(a_non_idempotent_command_in_flight_when_its_bucket_closes_is_canceled),
        {},
        timeout::fast },
      { CASE(constructing_mcbp_command_moves_request_value_buffer), {}, timeout::fast },
      { CASE(each_dispatch_of_a_command_is_encoded_afresh), {}, timeout::fast },
      { CASE(a_command_whose_handler_throws_is_released_before_its_deadline), {}, timeout::fast },
      { CASE(a_command_pending_when_its_bucket_closes_is_canceled), {}, timeout::fast },
      { CASE(a_timed_out_command_with_orphan_reporting_disabled_completes_cleanly),
        {},
        timeout::fast },
      { CASE(non_retried_command_never_constructs_retry_backoff_timer), {}, timeout::fast },
      { CASE(retried_command_constructs_and_cancels_retry_backoff_lazily), {}, timeout::fast },
      { CASE(unknown_collection_retries_follow_default_controlled_backoff), {}, timeout::fast },
      { CASE(unknown_collection_honours_custom_retry_strategy), {}, timeout::fast },
      { CASE(unknown_collection_with_fail_fast_strategy_completes_with_collection_not_found),
        {},
        timeout::fast },
      { CASE(unknown_collection_with_short_timeout_retries_and_caps_backoff), {}, timeout::fast },
      { CASE(unknown_collection_on_closed_bucket_cancels_without_arming_timer), {}, timeout::fast },
      { CASE(unknown_collection_uses_bucket_default_retry_strategy_and_handles_null),
        {},
        timeout::fast },
      { CASE(always_retry_reason_caps_backoff_at_deadline), {}, timeout::fast },
      { CASE(unknown_collection_on_cancellable_replica_command_honours_strategy),
        {},
        timeout::fast },
      { CASE(unknown_collection_evicts_stale_cached_uid_and_retries_through_manifest_lag),
        {},
        timeout::fast },
    },
  };
}

} // namespace couchbase::test
