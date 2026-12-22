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

#include "utils/integration_shortcuts.hxx"
#include "utils/integration_test_guard.hxx"
#include "utils/test_data.hxx"
#include "utils/wait_until.hxx"

#include "core/operations.hxx"
#include "core/operations/management/collection_create.hxx"
#include "core/operations/management/collection_drop.hxx"
#include "core/transactions.hxx"
#include "core/transactions/attempt_context_testing_hooks.hxx"
#include "core/transactions/cleanup_testing_hooks.hxx"
#include "core/transactions/internal/transactions_cleanup.hxx"

#include <couchbase/codec/default_json_transcoder.hxx>
#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/fork_event.hxx>
#include <couchbase/lookup_in_specs.hxx>

#include <tao/json/value.hpp>

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <tuple>

namespace couchbase::test
{
namespace
{
using namespace couchbase::core::transactions;
using namespace std::chrono_literals;

// notify_fork(prepare) arrives while the worker is between two steps of a committed attempt. The
// attempt is cleaned either before prepare returns or after notify_fork(parent).
void
fork_during_client_attempt_cleanup_keeps_the_attempt([[maybe_unused]] context& ctx)
{
  ::test::utils::integration_test_guard integration;
  ::test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  const core::document_id id{
    integration.ctx.bucket, "_default", "_default", ::test::utils::uniq_id("fork_cleanup")
  };
  const auto content =
    codec::default_json_transcoder::encode(tao::json::value{ { "some", "thing" } });

  auto hooks = std::make_shared<attempt_context_testing_hooks>();
  hooks->before_doc_committed =
    [](std::shared_ptr<attempt_context>,
       const std::string&,
       core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      handler(FAIL_HARD); // leaves the attempt COMMITTED with its document still staged
    };

  auto cleanup_hooks = std::make_shared<cleanup_testing_hooks>();
  std::promise<void> cleaning;
  std::promise<void> resume;
  auto resumed = resume.get_future().share();
  std::atomic_bool first{ true };
  cleanup_hooks->before_commit_doc =
    [&](const std::string&,
        core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      if (first.exchange(false)) {
        cleaning.set_value();
        resumed.wait();
      }
      handler({});
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_client_attempts(true);
  cfg.cleanup_config().cleanup_lost_attempts(false);
  cfg.test_factories(hooks, cleanup_hooks);
  auto [ec, created] =
    couchbase::core::transactions::transactions::create(integration.cluster, cfg).get();
  assert_success(ec, "create transactions");
  auto txns = std::move(created);

  try {
    txns->run([&](const std::shared_ptr<attempt_context>& attempt) {
      attempt->insert(id, content);
    });
  } catch (const transaction_exception&) {
    // whether the interrupted commit is reported as an error does not matter here
  }
  assert_eq(cleaning.get_future().wait_for(10s),
            std::future_status::ready,
            "the worker starts cleaning the attempt");

  std::thread preparing([&txns]() {
    txns->notify_fork(fork_event::prepare);
  });
  std::this_thread::sleep_for(200ms); // prepare has signalled the worker and waits to join it
  resume.set_value();
  preparing.join();
  txns->notify_fork(fork_event::parent);

  const auto committed = ::test::utils::wait_until(
    [&] {
      return !::test::utils::execute(integration.cluster, core::operations::get_request{ id })
                .ctx.ec();
    },
    10s);
  txns->close();
  assert_true(committed, "the staged insert is committed by cleanup");
}

// notify_fork(prepare) arrives while the worker finishes one attempt and another is queued. The
// worker pops the second attempt after the stop, so it returns the attempt to the queue uncleaned.
void
fork_between_client_attempt_cleanups_keeps_the_next_attempt([[maybe_unused]] context& ctx)
{
  ::test::utils::integration_test_guard integration;
  ::test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  const auto content =
    codec::default_json_transcoder::encode(tao::json::value{ { "some", "thing" } });

  auto hooks = std::make_shared<attempt_context_testing_hooks>();
  hooks->before_doc_committed =
    [](std::shared_ptr<attempt_context>,
       const std::string&,
       core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      handler(FAIL_HARD); // leaves the attempt COMMITTED with its document still staged
    };

  auto cleanup_hooks = std::make_shared<cleanup_testing_hooks>();
  transactions_cleanup* cleanup{ nullptr };
  std::promise<void> first_cleaned;
  std::atomic_bool first{ true };
  cleanup_hooks->on_cleanup_completed =
    [&](core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      if (first.exchange(false)) {
        first_cleaned.set_value();
        // Never completes: the wait ends when stop() is signalled, or at the deadline.
        const auto never_completes = [](auto&& /* callback */) {
        };
        std::ignore =
          cleanup->wait_for_kv_op<bool>(never_completes,
                                        transactions_cleanup::wait_mode::interrupt_on_stop,
                                        std::chrono::steady_clock::now() + 20s);
      }
      handler({});
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_client_attempts(true);
  cfg.cleanup_config().cleanup_lost_attempts(false);
  cfg.test_factories(hooks, cleanup_hooks);
  auto [ec, created] =
    couchbase::core::transactions::transactions::create(integration.cluster, cfg).get();
  assert_success(ec, "create transactions");
  auto txns = std::move(created);
  cleanup = &txns->cleanup();

  const auto leave_staged = [&](const std::string& key) {
    const core::document_id id{
      integration.ctx.bucket, "_default", "_default", ::test::utils::uniq_id(key)
    };
    try {
      txns->run([&](const std::shared_ptr<attempt_context>& attempt) {
        attempt->insert(id, content);
      });
    } catch (const transaction_exception&) {
      // whether the interrupted commit is reported as an error does not matter here
    }
    return id;
  };

  leave_staged("fork_cleanup_first");
  assert_eq(first_cleaned.get_future().wait_for(10s),
            std::future_status::ready,
            "the worker cleans the first attempt");
  const auto id = leave_staged("fork_cleanup_second");
  assert_eq(cleanup->cleanup_queue_length(), 1U, "the second attempt waits for the worker");

  txns->notify_fork(fork_event::prepare);
  assert_eq(cleanup->cleanup_queue_length(), 1U, "the second attempt is back on the queue");
  txns->notify_fork(fork_event::parent);

  const auto committed = ::test::utils::wait_until(
    [&] {
      return !::test::utils::execute(integration.cluster, core::operations::get_request{ id })
                .ctx.ec();
    },
    10s);
  txns->close();
  assert_true(committed, "the staged insert is committed by cleanup");
}

// The client record is registered in two collections and the first is dropped. close() cannot
// remove the first record, and still removes the second.
void
close_removes_client_record_after_a_dropped_collection([[maybe_unused]] context& ctx)
{
  ::test::utils::integration_test_guard integration;
  ::test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  const auto bucket = integration.ctx.bucket;
  const auto dropped = ::test::utils::uniq_id("dropped");
  {
    const auto resp = ::test::utils::execute(
      integration.cluster,
      core::operations::management::collection_create_request{ bucket, "_default", dropped });
    assert_success(resp.ctx.ec, "create collection");
    assert_true(::test::utils::wait_until_collection_manifest_propagated(
                  integration.cluster, bucket, resp.uid),
                "the collection manifest propagates");
  }

  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_client_attempts(false);
  cfg.cleanup_config().cleanup_lost_attempts(true);
  cfg.cleanup_config().add_collection({ bucket, "_default", dropped });
  auto [ec, created] =
    couchbase::core::transactions::transactions::create(integration.cluster, cfg).get();
  assert_success(ec, "create transactions");
  auto txns = std::move(created);

  const auto uuid = txns->cleanup().client_uuid();
  const auto registered_in = [&](const std::string& collection) {
    core::operations::lookup_in_request req{ core::document_id{
      bucket, "_default", collection, "_txn:client-record" } };
    req.specs = lookup_in_specs{ lookup_in_specs::get("records.clients." + uuid).xattr() }.specs();
    const auto resp = ::test::utils::execute(integration.cluster, req);
    return !resp.ctx.ec() && !resp.fields.empty() && resp.fields[0].exists;
  };
  assert_true(::test::utils::wait_until(
                [&] {
                  return registered_in(dropped);
                },
                20s),
              "the client registers in the first collection");
  txns->cleanup().add_collection({ bucket, "_default", "_default" });
  assert_true(::test::utils::wait_until(
                [&] {
                  return registered_in("_default");
                },
                20s),
              "the client registers in the second collection");

  const auto drop = ::test::utils::execute(
    integration.cluster,
    core::operations::management::collection_drop_request{ bucket, "_default", dropped });
  assert_success(drop.ctx.ec, "drop collection");
  assert_true(
    ::test::utils::wait_until_collection_manifest_propagated(integration.cluster, bucket, drop.uid),
    "the drop propagates");

  txns->close();
  assert_false(registered_in("_default"), "close() removes the record from the live collection");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(fork_during_client_attempt_cleanup_keeps_the_attempt), {}, timeout::slow },
      { CASE(fork_between_client_attempt_cleanups_keeps_the_next_attempt), {}, timeout::slow },
      { CASE(close_removes_client_record_after_a_dropped_collection), {}, timeout::slow },
    },
  };
}
} // namespace couchbase::test
