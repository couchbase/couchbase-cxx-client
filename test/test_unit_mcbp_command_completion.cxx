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

#include "test_helper.hxx"

#include "core/app_telemetry_meter.hxx"
#include "core/bucket.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_label_listener.hxx"
#include "core/impl/bootstrap_state_listener.hxx"
#include "core/io/mcbp_command.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/operations/document_upsert.hxx"
#include "core/origin.hxx"
#include "core/orphan_reporter.hxx"
#include "core/protocol/hello_feature.hxx"
#include "core/tls_context_provider.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/error_codes.hxx>
#include <couchbase/retry_reason.hxx>

#include <asio/error.hpp>
#include <asio/io_context.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <vector>

// Drives a command over an unbootstrapped session: write_and_subscribe() queues and subscribes
// without a connection, so a subscription made after a marker opaque is a request written.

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
  command_fixture()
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
        std::make_shared<couchbase::core::orphan_reporter>(
          io_,
          couchbase::core::orphan_reporter_options{}),
        std::make_shared<couchbase::core::app_telemetry_meter>(),
        "default",
        couchbase::core::origin{},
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
} // namespace

TEST_CASE("unit: a mutation that times out during collection resolution is not sent", "[unit]")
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
  REQUIRE(completions.size() == 1);
  const auto completed_at = fixture.session().next_opaque();

  // What the GetCollectionID success branch does once its response arrives.
  fixture.session().update_collection_uid(cmd->request.id.collection_path(),
                                          resolved_collection_uid);
  cmd->request.id.collection_uid(resolved_collection_uid);
  cmd->send();

  // A write here is the upsert itself, applied by the server after the caller was told it timed
  // out.
  REQUIRE(fixture.requests_written_since(completed_at) == 0);
  REQUIRE(completions.size() == 1);
}

TEST_CASE("unit: a completed command writes no GetCollectionID", "[unit]")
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
  cmd->cancel(couchbase::retry_reason::do_not_retry, /* is_timeout = */ false);
  REQUIRE(completions.size() == 1);
  const auto marker = fixture.session().next_opaque();

  // The unknown-collection backoff firing after the command completed.
  cmd->request_collection_id();

  REQUIRE(fixture.requests_written_since(marker) == 0);
  REQUIRE(completions.size() == 1);
}

TEST_CASE("unit: an unknown collection response after completion arms no retry", "[unit]")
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
  // A cancellation that leaves the deadline far off, as a closed bucket's does. After the deadline
  // itself no backoff is armed, because less than its 500 ms remain.
  cmd->cancel(couchbase::retry_reason::do_not_retry);
  REQUIRE(completions.size() == 1);

  // An unknown-collection response that was queued behind the cancellation.
  cmd->handle_unknown_collection();

  // An armed backoff ends in request_collection_id(), and holds the command until it fires.
  REQUIRE(cmd->retry_backoff.cancel() == 0);
  REQUIRE(completions.size() == 1);
}

TEST_CASE("unit: a mutation that times out during collection resolution is unambiguous", "[unit]")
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

  REQUIRE(completions.size() == 1);
  REQUIRE(completions.front() == couchbase::errc::common::unambiguous_timeout);
}

TEST_CASE("unit: a mutation that times out after it was written is ambiguous", "[unit]")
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

  REQUIRE(completions.size() == 1);
  REQUIRE(completions.front() == couchbase::errc::common::ambiguous_timeout);
}

TEST_CASE("unit: a mutation whose collection stays unknown until its deadline is unambiguous",
          "[unit]")
{
  std::vector<std::error_code> completions{};
  command_fixture fixture{};
  couchbase::core::operations::upsert_request request{};
  request.id = named_collection_key();
  // Less than the 500 ms unknown-collection backoff, so the next unknown-collection answer ends the
  // command instead of retrying.
  request.timeout = std::chrono::milliseconds{ 100 };
  auto cmd = fixture.make_command(std::move(request));

  cmd->start([&completions](std::error_code ec, std::optional<mcbp_message>&& /* msg */) {
    completions.push_back(ec);
  });
  cmd->session_ = fixture.session();

  // What GetCollectionID's collection_not_found answer does; the upsert itself was never written.
  cmd->handle_unknown_collection();

  REQUIRE(completions.size() == 1);
  REQUIRE(completions.front() == couchbase::errc::common::unambiguous_timeout);
}

TEST_CASE("unit: a mutation rejected for its collection then timed out is unambiguous", "[unit]")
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

  REQUIRE(completions.size() == 1);
  REQUIRE(completions.front() == couchbase::errc::common::unambiguous_timeout);
}

TEST_CASE("unit: a rejected retry keeps the ambiguity of an earlier attempt", "[unit]")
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

  REQUIRE(completions.size() == 1);
  REQUIRE(completions.front() == couchbase::errc::common::ambiguous_timeout);
}
