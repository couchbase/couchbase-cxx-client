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

#include "benchmark/fake_server.hxx"
#include "utils/topology_fixtures.hxx"

#include "core/app_telemetry_meter.hxx"
#include "core/bucket.hxx"
#include "core/bucket_unit_test_api.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_label_listener.hxx"
#include "core/cluster_options.hxx"
#include "core/impl/with_cancellation.hxx"
#include "core/io/mcbp_command.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/io/mcbp_session_unit_test_api.hxx"
#include "core/logger/logger.hxx"
#include "core/mcbp/queue_request.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/operations/document_get.hxx"
#include "core/operations/document_get_replica.hxx"
#include "core/operations/document_upsert.hxx"
#include "core/origin.hxx"
#include "core/ping_reporter.hxx"
#include "core/stats/periodic_stats_collector.hxx"
#include "core/stats/stats_recorder.hxx"
#include "core/tls_context_provider.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"

#include <couchbase/best_effort_retry_strategy.hxx>
#include <couchbase/cluster.hxx>
#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/retry_reason.hxx>

#include <asio/io_context.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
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
using namespace std::chrono_literals;
using core::key_value_status_code;
using core::service_type;
using core::mcbp::queue_request;
using core::protocol::client_opcode;
using core::stats::interval_stats;
using core::stats::named_counts;
using core::stats::periodic_stats_collector;

// What the statistics of one cluster hold for the key-value service.
struct totals {
  std::uint64_t attempts{ 0 };
  std::uint64_t untimed{ 0 };
  std::uint64_t with_server_duration{ 0 };
  named_counts errors{};
  named_counts retries{};
  std::chrono::microseconds slowest{};
};

// The tracer is also its only span.
struct slow_tracer
  : core::tracing::noop_tracer
  , core::tracing::noop_span
  , std::enable_shared_from_this<slow_tracer> {
  std::chrono::steady_clock::time_point ended{};

  auto start_span(std::string /* name */, std::shared_ptr<tracing::request_span> /* parent */)
    -> std::shared_ptr<tracing::request_span> override
  {
    return shared_from_this();
  }
  void end() override
  {
    ended = std::chrono::steady_clock::now();
    std::this_thread::sleep_for(50ms);
  }
};

// A bucket with one node, whose session never bootstraps. A write stays in the session's buffer,
// and the test answers it.
class fixture
{
public:
  explicit fixture(bool configured = true,
                   bool enabled = true,
                   std::shared_ptr<tracing::request_tracer> tracer =
                     std::make_shared<core::tracing::noop_tracer>())
  {
    if (enabled) {
      collector_ = std::make_shared<periodic_stats_collector>(
        io_,
        "client-id",
        periodic_stats_options::built{ periodic_stats_mode::log, 1h, 1 },
        core::stats::collector_hooks{ {}, {}, [this](const interval_stats& stats) {
                                       emitted_.push_back(stats);
                                     } });
      collector_->start();
    }
    core::cluster_options options{};
    options.enable_lazy_connections = true;
    options.default_retry_strategy_ = make_best_effort_retry_strategy();
    const core::origin origin{
      core::cluster_credentials{ "user", "password" }, "127.0.0.1", 11210, options
    };
    const std::vector<core::protocol::hello_feature> features{
      core::protocol::hello_feature::collections
    };
    bucket_ = std::make_shared<core::bucket>(
      "client-id",
      io_,
      tls_,
      core::tracing::tracer_wrapper::create(std::move(tracer),
                                            std::make_shared<core::cluster_label_listener>()),
      core::metrics::meter_wrapper::create(std::make_shared<core::metrics::noop_meter>(),
                                           std::make_shared<core::cluster_label_listener>()),
      nullptr,
      std::make_shared<core::app_telemetry_meter>(),
      "default",
      origin,
      features,
      nullptr,
      collector_);
    session_.emplace(
      "client-id", "node-uuid", io_, origin, nullptr, "default", features, collector_);
    if (configured) {
      auto config = ::test::utils::config_with_vbmap(::test::utils::vbucket_map{ { 0 } }, 0, 1);
      config.rev = 1;
      config.nodes[0].hostname = "127.0.0.1";
      config.nodes[0].services_plain.key_value = 11210;
      session_->unit_test_api().update_configuration(config);
      bucket_->unit_test_api().add_session(0, *session_);
      bucket_->update_config(std::move(config));
    }
  }

  ~fixture()
  {
    bucket_->close();
    session_->stop(retry_reason::do_not_retry);
    if (collector_) {
      collector_->stop();
    }
    io_.restart();
    io_.run();
  }

  fixture(const fixture&) = delete;
  fixture(fixture&&) = delete;
  auto operator=(const fixture&) -> fixture& = delete;
  auto operator=(fixture&&) -> fixture& = delete;

  template<typename Request>
  void execute(Request request)
  {
    bucket_->execute(std::move(request), [this](auto&& response) {
      completions.push_back(response.ctx.ec());
    });
  }

  // A command that the test sends itself.
  template<typename Request>
  auto start_command(Request request)
  {
    auto command = std::make_shared<core::operations::mcbp_command<core::bucket, Request>>(
      io_, bucket_, std::move(request), 10s);
    command->start([this](std::error_code ec, std::optional<core::io::mcbp_message>&& /* msg */) {
      completions.push_back(ec);
    });
    return command;
  }

  // Answers the request that was written last. Returns false when nothing waits for the answer.
  auto answer(client_opcode opcode, key_value_status_code status, std::uint32_t opaque) -> bool
  {
    return session_->unit_test_api().deliver_response(
      opcode, static_cast<std::uint16_t>(status), opaque);
  }

  // The opaque of the last write. Uses one opaque up.
  auto last_opaque() -> std::uint32_t
  {
    return session_->next_opaque() - 1;
  }

  template<typename Predicate>
  void run_until(Predicate&& done)
  {
    const auto limit = std::chrono::steady_clock::now() + scaled_budget(5s);
    io_.restart();
    while (!done() && std::chrono::steady_clock::now() < limit) {
      io_.run_one_for(10ms);
    }
    assert_true(done(), "the awaited state is reached");
  }

  auto writes() -> std::size_t
  {
    return session_->unit_test_api().pending_opcodes().size();
  }

  // Ends the statistics and returns them.
  auto stop() -> totals
  {
    collector_->stop();
    const auto& total = emitted_.at(0).total;
    totals result{};
    result.retries = total.retries;
    if (const auto found = total.services.find(service_type::key_value);
        found != total.services.end()) {
      result.attempts = found->second.attempts.attempts();
      result.untimed = found->second.attempts.untimed_attempts;
      result.with_server_duration = found->second.attempts.srv.count();
      result.errors = found->second.errors;
      result.slowest =
        found->second.attempts.app.maximum.value_or(core::stats::latency_maximum{}).value;
    }
    return result;
  }

  auto io() -> asio::io_context&
  {
    return io_;
  }

  auto session() -> core::io::mcbp_session&
  {
    return *session_;
  }

  auto bucket() -> core::bucket&
  {
    return *bucket_;
  }

  auto collector() -> const std::shared_ptr<periodic_stats_collector>&
  {
    return collector_;
  }

  std::vector<std::error_code> completions{};

private:
  asio::io_context io_{};
  core::tls_context_provider tls_{};
  std::vector<interval_stats> emitted_{};
  std::shared_ptr<periodic_stats_collector> collector_{};
  std::shared_ptr<core::bucket> bucket_{};
  std::optional<core::io::mcbp_session> session_{};
};

auto
document(std::string collection = "_default") -> core::document_id
{
  return { "default", "_default", std::move(collection), "key" };
}

auto
get(std::chrono::milliseconds timeout = 10s) -> core::operations::get_request
{
  core::operations::get_request request{ document() };
  request.timeout = timeout;
  return request;
}

auto
scan_request(fixture& f, bool persistent, std::vector<std::error_code>& completions)
  -> std::shared_ptr<queue_request>
{
  auto request = std::make_shared<queue_request>(
    core::protocol::magic::client_request,
    persistent ? client_opcode::range_scan_continue : client_opcode::range_scan_create,
    [&completions](const auto& /* response */, const auto& /* request */, std::error_code ec) {
      completions.push_back(ec);
    });
  request->persistent_ = persistent;
  request->retry_strategy_ = make_best_effort_retry_strategy();
  request->stats_collector_ = f.collector();
  return request;
}

void
a_get_adds_one_attempt(context& /* ctx */)
{
  fixture f{};
  f.execute(get());
  assert_true(f.session().unit_test_api().deliver_response_with_server_duration(
                client_opcode::get, 0, f.last_opaque(), 100),
              "the get waits for an answer");
  f.execute(get());
  f.answer(client_opcode::get, key_value_status_code::success, f.last_opaque());
  const auto stats = f.stop();
  assert_eq(stats.attempts, std::uint64_t{ 2 }, "one for each get");
  assert_eq(stats.untimed, std::uint64_t{ 0 }, "each with a latency");
  assert_eq(
    stats.with_server_duration, std::uint64_t{ 1 }, "a missing server duration is not zero");
  assert_eq(stats.errors, named_counts{}, "no error");
  assert_eq(stats.retries, named_counts{}, "no retry");
}

void
a_latency_excludes_the_tracer(context& /* ctx */)
{
  const auto tracer = std::make_shared<slow_tracer>();
  fixture f{ /* configured = */ true, /* enabled = */ true, tracer };
  const auto start = std::chrono::steady_clock::now();
  f.execute(get());
  f.answer(client_opcode::get, key_value_status_code::success, f.last_opaque());
  assert_true(tracer->ended > start, "the dispatch span ended");
  assert_true(f.stop().slowest <= tracer->ended - start, "the attempt ends before its span");
}

void
a_retried_get_adds_two_attempts_and_one_retry(context& /* ctx */)
{
  fixture f{};
  f.execute(get());
  f.answer(client_opcode::get, key_value_status_code::temporary_failure, f.last_opaque());
  f.run_until([&] {
    return f.writes() == 2;
  });
  f.answer(client_opcode::get, key_value_status_code::success, f.last_opaque());
  assert_eq(f.completions, std::vector<std::error_code>{ {} }, "the retry succeeds");
  const auto stats = f.stop();
  assert_eq(stats.attempts, std::uint64_t{ 2 }, "both sends count");
  assert_eq(stats.untimed, std::uint64_t{ 0 }, "both were answered");
  assert_eq(stats.retries, named_counts{ { "KV_TEMPORARY_FAILURE", 1 } }, "one retry");
  assert_eq(stats.errors, named_counts{}, "a retried failure is not an error");
}

// The forward map sends the retry to another node, so each session records one of the attempts.
void
a_get_retried_through_the_forward_map_adds_two_attempts_and_one_retry(context& /* ctx */)
{
  fixture f{};
  const std::vector<core::protocol::hello_feature> features{
    core::protocol::hello_feature::collections
  };
  const core::origin origin{
    core::cluster_credentials{ "user", "password" }, "127.0.0.2", 11210, core::cluster_options{}
  };
  core::io::mcbp_session next_owner{ "client-id", "node-uuid-2", f.io(),   origin,
                                     nullptr,     "default",     features, f.collector() };
  auto config = ::test::utils::config_with_vbmap(::test::utils::vbucket_map{ { 0 } }, 0, 2);
  config.vbmap_forward = ::test::utils::vbucket_map{ { 1 } };
  config.rev = 2;
  config.nodes[0].hostname = "127.0.0.1";
  config.nodes[0].services_plain.key_value = 11210;
  config.nodes[1].hostname = "127.0.0.2";
  config.nodes[1].services_plain.key_value = 11210;
  next_owner.unit_test_api().update_configuration(config);
  f.bucket().unit_test_api().add_session(1, next_owner);
  f.bucket().update_config(config);

  f.execute(get());
  f.answer(client_opcode::get, key_value_status_code::not_my_vbucket, f.last_opaque());
  f.run_until([&] {
    return next_owner.unit_test_api().pending_opcodes().size() == 1;
  });
  assert_true(next_owner.unit_test_api().deliver_response(
                client_opcode::get, 0, next_owner.next_opaque() - 1),
              "the retry waits for an answer");
  assert_eq(f.completions, std::vector<std::error_code>{ {} }, "the retry succeeds");
  assert_eq(next_owner.stats_recorder()->harvest().attempts(),
            std::uint64_t{ 1 },
            "the retry counts in the session of the next owner");
  const auto stats = f.stop();
  next_owner.stop(retry_reason::do_not_retry);
  assert_eq(stats.attempts, std::uint64_t{ 1 }, "the refused attempt counts in the first one");
  assert_eq(stats.retries, named_counts{ { "KV_NOT_MY_VBUCKET", 1 } }, "one retry");
  assert_eq(stats.errors, named_counts{}, "no error");
}

void
an_unanswered_get_counts_one_attempt_and_one_timeout(context& /* ctx */)
{
  fixture f{};
  f.execute(get(20ms));
  f.run_until([&] {
    return !f.completions.empty();
  });
  const auto stats = f.stop();
  assert_eq(stats.attempts, std::uint64_t{ 1 }, "n=1");
  assert_eq(stats.untimed, std::uint64_t{ 1 }, "without a latency");
  assert_eq(stats.errors, named_counts{ { "UnambiguousTimeout", 1 } }, "one timeout");
}

void
a_timeout_before_any_dispatch_adds_no_attempt(context& /* ctx */)
{
  fixture f{ /* configured = */ false };
  f.execute(get(20ms));
  f.run_until([&] {
    return !f.completions.empty();
  });
  assert_eq(f.writes(), std::size_t{ 0 }, "nothing was sent");
  const auto stats = f.stop();
  assert_eq(stats.attempts, std::uint64_t{ 0 }, "so there is no attempt");
  assert_eq(stats.errors, named_counts{ { "UnambiguousTimeout", 1 } }, "one timeout");
}

void
a_timeout_during_a_retry_backoff_adds_no_attempt(context& /* ctx */)
{
  fixture f{};
  auto command = f.start_command(get());
  command->send_to(f.session());
  f.answer(client_opcode::get, key_value_status_code::temporary_failure, f.last_opaque());
  command->cancel(retry_reason::do_not_retry);
  const auto stats = f.stop();
  assert_eq(stats.attempts, std::uint64_t{ 1 }, "only the answered attempt");
  assert_eq(stats.untimed, std::uint64_t{ 0 }, "it has a latency");
  assert_eq(stats.errors, named_counts{ { "UnambiguousTimeout", 1 } }, "one timeout");
}

void
an_answer_that_races_the_timeout_is_counted_once(context& /* ctx */)
{
  fixture f{};
  auto command = f.start_command(get());
  command->send_to(f.session());
  const auto opaque = *command->opaque_;
  // The session has taken the response already, so cancel() finds no subscription to withdraw.
  command->opaque_ = opaque + 1000;
  command->cancel(retry_reason::do_not_retry);
  assert_true(f.answer(client_opcode::get, key_value_status_code::success, opaque), "late answer");
  const auto stats = f.stop();
  assert_eq(stats.attempts, std::uint64_t{ 1 }, "one attempt");
  assert_eq(stats.untimed, std::uint64_t{ 0 }, "which was answered");
  assert_eq(stats.errors, named_counts{ { "UnambiguousTimeout", 1 } }, "one timeout");
}

void
a_timeout_before_the_subscription_is_counted_once(context& /* ctx */)
{
  fixture f{};
  auto command = f.start_command(get());
  f.session().unit_test_api().on_before_subscribe([&](std::uint32_t /* opaque */) {
    command->cancel(retry_reason::do_not_retry);
  });
  command->send_to(f.session());
  const auto stats = f.stop();
  assert_eq(stats.attempts, std::uint64_t{ 1 }, "the write was committed before the timeout");
  assert_eq(stats.untimed, std::uint64_t{ 1 }, "and has no latency");
}

void
a_missing_document_is_not_an_error(context& /* ctx */)
{
  fixture f{};
  f.execute(get());
  f.answer(client_opcode::get, key_value_status_code::not_found, f.last_opaque());
  assert_eq(f.completions,
            std::vector<std::error_code>{ errc::key_value::document_not_found },
            "the document is missing");
  const auto stats = f.stop();
  assert_eq(stats.attempts, std::uint64_t{ 1 }, "the attempt counts");
  assert_eq(stats.untimed, std::uint64_t{ 0 }, "with its latency");
  assert_eq(stats.errors, named_counts{}, "no error");
}

void
a_losing_replica_read_is_not_an_error(context& /* ctx */)
{
  using read = core::impl::with_cancellation<core::operations::get_replica_request>;
  const std::vector<std::error_code> canceled{ errc::common::request_canceled };
  {
    fixture f{};
    read request{};
    request.id = document();
    const auto token = request.cancel_token;
    auto command = f.start_command(std::move(request));
    command->send_to(f.session());
    token->cancel();
    f.run_until([&] {
      return !f.completions.empty();
    });
    assert_eq(f.completions, canceled, "the read is cancelled");
    const auto stats = f.stop();
    assert_eq(stats.attempts, std::uint64_t{ 1 }, "its attempt counts");
    assert_eq(stats.untimed, std::uint64_t{ 1 }, "without a latency");
    assert_eq(stats.errors, named_counts{}, "no error");
  }
  {
    fixture f{};
    read request{};
    request.id = document();
    f.start_command(std::move(request));
    f.bucket().close();
    f.run_until([&] {
      return !f.completions.empty();
    });
    assert_eq(f.completions, canceled, "a closed bucket cancels the read as well");
    assert_eq(f.stop().errors, named_counts{ { "RequestCanceled", 1 } }, "which is an error");
  }
}

void
an_answered_replica_read_is_recorded_before_the_strand(context& /* ctx */)
{
  fixture f{};
  core::impl::with_cancellation<core::operations::get_replica_request> request{};
  request.id = document();
  auto command = f.start_command(std::move(request));
  command->send_to(f.session());
  assert_true(
    f.answer(client_opcode::get_replica, key_value_status_code::success, *command->opaque_),
    "the read waits for an answer");
  assert_true(f.completions.empty(), "the answer waits for the command strand");
  assert_eq(f.session().stats_recorder()->harvest().app.count(),
            std::uint64_t{ 1 },
            "its latency is already recorded");
  f.run_until([&] {
    return !f.completions.empty();
  });
  assert_eq(f.stop().attempts, std::uint64_t{ 0 }, "and not recorded again");
}

void
a_dropped_connection_cancels_with_an_error(context& /* ctx */)
{
  fixture f{};
  core::operations::upsert_request request{ document(), {} };
  f.execute(request);
  f.session().stop(retry_reason::socket_closed_while_in_flight);
  f.session().stop(retry_reason::do_not_retry);
  assert_eq(f.completions,
            std::vector<std::error_code>{ errc::common::request_canceled },
            "a mutation in flight is not retried");
  const auto stats = f.stop();
  assert_eq(stats.attempts, std::uint64_t{ 1 }, "one attempt");
  assert_eq(stats.untimed, std::uint64_t{ 1 }, "never answered");
  assert_eq(stats.errors, named_counts{ { "RequestCanceled", 1 } }, "one error");
}

void
a_collection_lookup_adds_no_attempt(context& /* ctx */)
{
  fixture f{};
  core::operations::get_request request{ document("airline") };
  auto command = f.start_command(std::move(request));
  command->send_to(f.session());
  assert_eq(f.session().unit_test_api().pending_opcodes().at(0),
            client_opcode::get_collection_id,
            "the collection is looked up first");
  f.answer(
    client_opcode::get_collection_id, key_value_status_code::unknown_collection, *command->opaque_);
  f.session().update_collection_uid(command->request.id.collection_path(), 8);
  command->send();
  f.answer(client_opcode::get, key_value_status_code::success, *command->opaque_);
  assert_eq(f.completions, std::vector<std::error_code>{ {} }, "the get succeeds");
  const auto stats = f.stop();
  assert_eq(stats.attempts, std::uint64_t{ 1 }, "only the get");
  assert_eq(stats.retries, named_counts{ { "KV_COLLECTION_OUTDATED", 1 } }, "one retry");
}

void
a_scan_continue_with_three_frames_adds_one_attempt(context& /* ctx */)
{
  std::vector<std::error_code> completions{};
  fixture f{};
  auto request = scan_request(f, /* persistent = */ true, completions);
  assert_success(f.bucket().direct_dispatch(request), "the request is written");
  const auto deliver = [&](key_value_status_code status) {
    assert_true(f.session().unit_test_api().deliver_response_with_server_duration(
                  client_opcode::range_scan_continue,
                  static_cast<std::uint16_t>(status),
                  request->opaque_,
                  100),
                "the request waits for a frame");
  };
  deliver(key_value_status_code::success);
  deliver(key_value_status_code::success);
  assert_eq(f.session().stats_recorder()->harvest().attempts(),
            std::uint64_t{ 0 },
            "the attempt is not over");
  deliver(key_value_status_code::range_scan_complete);
  request->internal_cancel();
  assert_eq(completions.size(), std::size_t{ 3 }, "each frame is delivered");
  const auto stats = f.stop();
  assert_eq(stats.attempts, std::uint64_t{ 1 }, "one attempt");
  assert_eq(stats.untimed, std::uint64_t{ 0 }, "with a latency");
  assert_eq(stats.with_server_duration, std::uint64_t{ 1 }, "and one server duration");
  assert_eq(stats.errors, named_counts{}, "no error");
}

void
a_retried_scan_request_adds_two_attempts_and_one_retry(context& /* ctx */)
{
  std::vector<std::error_code> completions{};
  fixture f{};
  auto request = scan_request(f, /* persistent = */ false, completions);
  assert_success(f.bucket().direct_dispatch(request), "the request is written");
  f.answer(
    client_opcode::range_scan_create, key_value_status_code::temporary_failure, request->opaque_);
  f.run_until([&] {
    return f.writes() == 2;
  });
  request->cancel(errc::common::unambiguous_timeout);
  request->cancel(errc::common::unambiguous_timeout);
  assert_eq(completions,
            std::vector<std::error_code>{ errc::common::unambiguous_timeout },
            "the retry is not answered");
  const auto stats = f.stop();
  assert_eq(stats.attempts, std::uint64_t{ 2 }, "both sends count");
  assert_eq(stats.untimed, std::uint64_t{ 1 }, "only the first was answered");
  assert_eq(stats.retries, named_counts{ { "KV_TEMPORARY_FAILURE", 1 } }, "one retry");
  assert_eq(stats.errors, named_counts{ { "UnambiguousTimeout", 1 } }, "one timeout");
}

void
an_unanswered_scan_attempt_is_recorded_by_the_next_one(context& /* ctx */)
{
  std::vector<std::error_code> completions{};
  fixture f{};
  auto request = scan_request(f, /* persistent = */ false, completions);
  const auto recorder = f.session().shared_stats_recorder();
  request->begin_attempt(recorder);
  request->begin_attempt(recorder);
  assert_eq(recorder->harvest().untimed_attempts, std::uint64_t{ 1 }, "the first one is over");
  request->cancel(errc::common::unambiguous_timeout);
  const auto stats = f.stop();
  assert_eq(stats.attempts, std::uint64_t{ 1 }, "the completion ends the second one");
  assert_eq(stats.untimed, std::uint64_t{ 1 }, "without a latency");
  assert_eq(stats.errors, named_counts{ { "UnambiguousTimeout", 1 } }, "one timeout");
}

// An answer and a new dispatch race the cancellation. Both sides start together, with an offset
// that changes in each round, so that the cancellation falls into every step of begin_attempt().
void
a_cancellation_that_races_a_scan_attempt_loses_and_repeats_nothing(context& /* ctx */)
{
  constexpr int rounds = 20'000;
  constexpr int offsets = 128;
  constexpr int spin_limit = 2'048;
  fixture f{};
  const auto recorder = f.session().shared_stats_recorder();
  const auto race = [&](auto&& action) {
    std::vector<std::shared_ptr<queue_request>> requests{};
    requests.reserve(static_cast<std::size_t>(rounds));
    for (int i = 0; i < rounds; ++i) {
      auto request = std::make_shared<queue_request>(
        core::protocol::magic::client_request,
        client_opcode::range_scan_create,
        [](const auto& /* response */, const auto& /* request */, std::error_code /* ec */) {
        });
      request->stats_collector_ = f.collector();
      request->begin_attempt(recorder);
      requests.push_back(std::move(request));
    }
    // Spin briefly while the peer is running on another core, then sleep on the condition variable
    // so notify_one() wakes the waiting thread under CPU contention. A thread halves its spin
    // budget after sleeping and restores it on a spin hit, avoiding wasted spin when only one
    // thread can run at a time (such as under Valgrind). The waiter writes waiters before reading
    // ready, and the arriver writes ready before reading waiters; both sides use seq_cst so at
    // least one observes the other and no wake is missed.
    std::atomic<int> ready{ 0 };
    std::atomic<int> waiters{ 0 };
    std::mutex barrier_mutex{};
    std::condition_variable barrier_cv{};
    const auto arrive = [&](int target, int& spin_budget) {
      if (ready.fetch_add(1, std::memory_order_seq_cst) + 1 >= target) {
        if (waiters.load(std::memory_order_seq_cst) > 0) {
          {
            const std::scoped_lock lock(barrier_mutex);
          }
          barrier_cv.notify_one();
        }
        return;
      }
      for (int waits = 0; waits < spin_budget; ++waits) {
        if (ready.load(std::memory_order_relaxed) >= target) {
          std::atomic_thread_fence(std::memory_order_acquire);
          spin_budget = spin_limit;
          return;
        }
      }
      spin_budget /= 2;
      waiters.fetch_add(1, std::memory_order_seq_cst);
      if (ready.load(std::memory_order_seq_cst) < target) {
        std::unique_lock lock(barrier_mutex);
        barrier_cv.wait(lock, [&] {
          return ready.load(std::memory_order_acquire) >= target;
        });
      }
      waiters.fetch_sub(1, std::memory_order_seq_cst);
    };
    const auto run = [&](int side, auto&& step) {
      int spin_budget = spin_limit;
      for (int i = 0; i < rounds; ++i) {
        if (spin_budget == 0 && (i % 64) == 0) {
          spin_budget = 64;
        }
        arrive(2 * (i + 1), spin_budget);
        // One side waits in the first half of the offsets, and the other one in the second half.
        const int offset = side * (i % offsets - offsets / 2);
        for (std::atomic<int> spin{ 0 }; spin < offset; ++spin) {
        }
        step(*requests[static_cast<std::size_t>(i)]);
      }
    };
    std::thread other{ [&] {
      run(1, action);
    } };
    run(-1, [](queue_request& request) {
      request.cancel(errc::common::unambiguous_timeout);
    });
    other.join();
    return recorder->harvest().attempts();
  };
  assert_eq(race([](queue_request& request) {
              request.record_dispatch_response({}, true);
            }),
            std::uint64_t{ rounds },
            "the answer or the cancellation records the attempt");
  assert_eq(race([&](queue_request& request) {
              request.begin_attempt(recorder);
            }),
            std::uint64_t{ 2 * rounds },
            "both attempts count, also one that begins after the cancellation");
}

void
a_scan_request_that_is_never_sent_fails_once(context& /* ctx */)
{
  std::vector<std::error_code> completions{};
  {
    fixture f{ /* configured = */ false };
    auto request = scan_request(f, /* persistent = */ false, completions);
    assert_success(f.bucket().direct_dispatch(request), "the request waits for a configuration");
    request->cancel(errc::common::unambiguous_timeout);
    const auto stats = f.stop();
    assert_eq(stats.attempts, std::uint64_t{ 0 }, "no attempt");
    assert_eq(stats.errors, named_counts{ { "UnambiguousTimeout", 1 } }, "one timeout");
  }
  {
    fixture f{};
    f.bucket().close();
    auto request = scan_request(f, /* persistent = */ false, completions);
    const auto ec = f.bucket().direct_dispatch(request);
    assert_eq(ec, std::error_code{ errc::network::bucket_closed }, "the bucket is closed");
    // The caller of the dispatch reports the returned error too.
    request->count_failure(ec);
    const auto stats = f.stop();
    assert_eq(stats.attempts, std::uint64_t{ 0 }, "no attempt");
    assert_eq(stats.errors.size(), std::size_t{ 1 }, "one kind of error");
    assert_eq(stats.errors.begin()->second, std::uint64_t{ 1 }, "counted once");
  }
}

void
disabled_statistics_create_no_recorder(context& /* ctx */)
{
  fixture f{ /* configured = */ true, /* enabled = */ false };
  assert_true(f.session().stats_recorder() == nullptr, "the session has none");
  f.execute(get());
  f.answer(client_opcode::get, key_value_status_code::success, f.last_opaque());
  f.execute(get(20ms));
  f.run_until([&] {
    return f.completions.size() == 2;
  });
}

void
requests_after_the_collector_stopped_are_harmless(context& /* ctx */)
{
  fixture f{};
  f.execute(get());
  const auto stats = f.stop();
  assert_eq(stats.attempts, std::uint64_t{ 0 }, "the get is in flight");
  f.answer(client_opcode::get, key_value_status_code::temporary_failure, f.last_opaque());
  f.bucket().close();
  f.run_until([&] {
    return !f.completions.empty();
  });
}

void
a_ping_that_a_session_cannot_send_counts_an_error(context& /* ctx */)
{
  struct recording_reporter : core::diag::ping_reporter {
    std::vector<core::diag::endpoint_ping_info> reports{};
    void report(core::diag::endpoint_ping_info&& info) override
    {
      reports.push_back(std::move(info));
    }
  };
  fixture f{};
  auto reporter = std::make_shared<recording_reporter>();
  f.session().ping(reporter, 5s);
  f.run_until([&] {
    return !reporter->reports.empty();
  });
  assert_true(reporter->reports.front().state == core::diag::ping_state::error, "not bootstrapped");
  assert_eq(f.stop().errors, named_counts{ { "ServiceNotAvailable", 1 } }, "the ping failed");
}

// Connection setup, configuration and collection lookups are written to the same sessions.
void
a_cluster_counts_its_operations_and_pings_only(context& /* ctx */)
{
  const bench::fake_server server{};
  std::mutex mutex{};
  std::string line{};
  core::logger::register_log_callback([&](std::string_view message, auto, auto) {
    if (const auto found = message.find("\nkv "); found != std::string_view::npos) {
      const std::scoped_lock lock(mutex);
      line = message.substr(found + 1);
    }
  });
  {
    cluster_options options{ server.username(), server.password() };
    // Intervals are aligned to the epoch. This one ends in 2069, so only the final one is reported.
    options.periodic_stats().mode(periodic_stats_mode::log).interval(24h * 36500);
    auto [err, cluster] = couchbase::cluster::connect(server.connection_string(), options).get();
    assert_success(err, "connect() succeeds");
    const auto bucket = cluster.bucket("default");
    const auto collection = bucket.default_collection();
    assert_success(collection.upsert("key", tao::json::value{ { "a", 1 } }).get().first, "upsert");
    assert_success(collection.get("key").get().first, "get");
    const auto ping = ping_options{}.service_types({ couchbase::service_type::key_value });
    assert_success(bucket.ping(ping).get().first, "ping");
    assert_success(bucket.ping(ping_options{ ping }.timeout(0ms)).get().first, "unsent ping");
    cluster.close().get();
  }
  core::logger::unregister_log_callback();
  assert_starts_with(line,
                     "kv    n=3 err=1(UnambiguousTimeout=1) ",
                     "upsert, get and ping, and an error for the ping that is too late to send");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_get_adds_one_attempt), {}, timeout::fast },
      { CASE(a_latency_excludes_the_tracer), {}, timeout::fast },
      { CASE(a_retried_get_adds_two_attempts_and_one_retry), {}, timeout::network },
      { CASE(a_get_retried_through_the_forward_map_adds_two_attempts_and_one_retry),
        {},
        timeout::network },
      { CASE(an_unanswered_get_counts_one_attempt_and_one_timeout), {}, timeout::network },
      { CASE(a_timeout_before_any_dispatch_adds_no_attempt), {}, timeout::network },
      { CASE(a_timeout_during_a_retry_backoff_adds_no_attempt), {}, timeout::fast },
      { CASE(an_answer_that_races_the_timeout_is_counted_once), {}, timeout::fast },
      { CASE(a_timeout_before_the_subscription_is_counted_once), {}, timeout::fast },
      { CASE(a_missing_document_is_not_an_error), {}, timeout::fast },
      { CASE(a_losing_replica_read_is_not_an_error), {}, timeout::network },
      { CASE(an_answered_replica_read_is_recorded_before_the_strand), {}, timeout::network },
      { CASE(a_dropped_connection_cancels_with_an_error), {}, timeout::fast },
      { CASE(a_collection_lookup_adds_no_attempt), {}, timeout::fast },
      { CASE(a_scan_continue_with_three_frames_adds_one_attempt), {}, timeout::fast },
      { CASE(a_retried_scan_request_adds_two_attempts_and_one_retry), {}, timeout::network },
      { CASE(an_unanswered_scan_attempt_is_recorded_by_the_next_one), {}, timeout::fast },
      { CASE(a_cancellation_that_races_a_scan_attempt_loses_and_repeats_nothing),
        {},
        timeout::network },
      { CASE(a_scan_request_that_is_never_sent_fails_once), {}, timeout::fast },
      { CASE(disabled_statistics_create_no_recorder), {}, timeout::network },
      { CASE(requests_after_the_collector_stopped_are_harmless), {}, timeout::network },
      { CASE(a_ping_that_a_session_cannot_send_counts_an_error), {}, timeout::fast },
      { CASE(a_cluster_counts_its_operations_and_pings_only), {}, timeout::network },
    },
  };
}
} // namespace couchbase::test
