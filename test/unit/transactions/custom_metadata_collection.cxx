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

#include "benchmark/fake_server.hxx"

#include "core/cluster.hxx"
#include "core/document_id.hxx"
#include "core/origin.hxx"
#include "core/transactions.hxx"
#include "core/transactions/attempt_context_testing_hooks.hxx"
#include "core/transactions/cleanup_testing_hooks.hxx"
#include "core/transactions/error_class.hxx"
#include "core/transactions/internal/transactions_cleanup.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/codec/encoded_value.hxx>
#include <couchbase/transactions/transaction_keyspace.hxx>
#include <couchbase/transactions/transaction_options.hxx>
#include <couchbase/transactions/transactions_config.hxx>

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <future>
#include <memory>
#include <mutex>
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
using namespace std::chrono_literals;

using couchbase::core::transactions::attempt_context;
using couchbase::core::transactions::attempt_context_testing_hooks;
using couchbase::core::transactions::cleanup_testing_hooks;
using couchbase::core::transactions::error_class;
using couchbase::core::transactions::transaction_exception;

auto
make_encoded_json() -> codec::encoded_value
{
  const std::string payload = R"({"k":"v"})";
  std::vector<std::byte> bytes;
  bytes.reserve(payload.size());
  for (const char ch : payload) {
    bytes.push_back(static_cast<std::byte>(ch));
  }
  return { std::move(bytes), 0x02U << 24U };
}

struct core_cluster_fixture {
  bench::fake_server server{};
  asio::io_context io{};
  asio::executor_work_guard<asio::io_context::executor_type> guard{ asio::make_work_guard(io) };
  std::thread io_thread;
  core::cluster cluster;

  core_cluster_fixture()
    : io_thread([this] {
      io.run();
    })
    , cluster(io)
  {
    try {
      core::cluster_credentials auth{};
      auth.username = server.username();
      auth.password = server.password();
      core::cluster_options opts{};
      opts.bootstrap_timeout = scaled_budget(5s);
      opts.connect_timeout = scaled_budget(5s);
      const core::origin origin(
        std::move(auth), core::utils::parse_connection_string(server.connection_string(), opts));

      auto open_p = std::make_shared<std::promise<std::error_code>>();
      auto open_f = open_p->get_future();
      cluster.open(origin, [open_p](std::error_code ec) {
        open_p->set_value(ec);
      });
      assert_eq(open_f.wait_for(scaled_budget(5s)),
                std::future_status::ready,
                "core::cluster::open completes");
      assert_success(open_f.get(), "core::cluster::open succeeds");
    } catch (...) {
      tear_down();
      throw;
    }
  }

  ~core_cluster_fixture()
  {
    tear_down();
  }

  void tear_down() noexcept
  {
    auto close_p = std::make_shared<std::promise<void>>();
    auto close_f = close_p->get_future();
    cluster.close([close_p]() {
      close_p->set_value();
    });
    close_f.wait_for(scaled_budget(5s));
    guard.reset();
    if (io_thread.joinable()) {
      io_thread.join();
    }
  }
};

// Regression for CXXCBC-703: transactions::create() leaves the global metadata bucket unopened.
void
create_does_not_open_global_metadata_bucket([[maybe_unused]] context& ctx)
{
  core_cluster_fixture env;

  couchbase::transactions::transactions_config cfg{};
  cfg.metadata_collection(couchbase::transactions::transaction_keyspace{ "default" });
  cfg.cleanup_config().cleanup_lost_attempts(false);
  cfg.cleanup_config().cleanup_client_attempts(false);

  auto [ec, txns] = core::transactions::transactions::create(env.cluster, cfg).get();
  assert_success(ec, "transactions::create succeeds with global metadata_collection");
  assert_true(env.cluster.find_bucket_by_name("default") == nullptr,
              "transactions::create does not open the global metadata bucket");
  txns->close();
}

// Regression for CXXCBC-703: missing global metadata bucket starts cleanup and closes promptly.
void
missing_global_metadata_bucket_starts_and_closes_promptly([[maybe_unused]] context& ctx)
{
  core_cluster_fixture env;

  auto cleanup_hooks = std::make_shared<cleanup_testing_hooks>();
  auto get_seen_p = std::make_shared<std::promise<void>>();
  auto get_seen_f = get_seen_p->get_future();
  std::atomic<bool> get_signaled{ false };
  std::atomic<int> remove_calls{ 0 };

  cleanup_hooks->client_record_before_get =
    [&get_signaled,
     get_seen_p](const std::string& bucket,
                 core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      if (bucket == "nonexistent_meta" && !get_signaled.exchange(true)) {
        get_seen_p->set_value();
      }
      return cb(std::nullopt);
    };
  cleanup_hooks->client_record_before_remove_client =
    [&remove_calls](const std::string&,
                    core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      ++remove_calls;
      return cb(std::nullopt);
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.metadata_collection(couchbase::transactions::transaction_keyspace{ "nonexistent_meta" });
  cfg.cleanup_config().cleanup_lost_attempts(true);
  cfg.cleanup_config().cleanup_client_attempts(false);
  cfg.test_factories(std::make_shared<attempt_context_testing_hooks>(), cleanup_hooks);

  auto [ec, txns] = core::transactions::transactions::create(env.cluster, cfg).get();
  assert_success(ec, "transactions::create succeeds when global metadata bucket is missing");

  assert_eq(get_seen_f.wait_for(scaled_budget(5s)),
            std::future_status::ready,
            "lost-attempt cleanup starts for the configured global metadata collection");

  // Let the failed lookup enter backoff, then verify close() wakes it promptly.
  std::this_thread::sleep_for(50ms);
  const auto close_start = std::chrono::steady_clock::now();
  txns->close();
  const auto close_elapsed = std::chrono::steady_clock::now() - close_start;

  assert_true(close_elapsed < 800ms,
              "transactions::close interrupts lost-attempt cleanup backoff promptly");
  assert_eq(remove_calls.load(),
            0,
            "client record removal is skipped for a metadata bucket that never opened");
}

// Regression for CXXCBC-703: failed ATR pending skips registering a missing per-txn metadata
// bucket in lost-attempt cleanup.
void
failed_atr_pending_does_not_add_missing_per_txn_metadata_to_cleanup([[maybe_unused]] context& ctx)
{
  core_cluster_fixture env;

  auto cleanup_hooks = std::make_shared<cleanup_testing_hooks>();
  std::mutex seen_mu;
  std::vector<std::string> cleanup_buckets;
  cleanup_hooks->client_record_before_get =
    [&seen_mu,
     &cleanup_buckets](const std::string& bucket,
                       core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      {
        const std::scoped_lock<std::mutex> lock(seen_mu);
        cleanup_buckets.push_back(bucket);
      }
      return cb(std::nullopt);
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.timeout(scaled_budget(2s));
  cfg.cleanup_config().cleanup_lost_attempts(true);
  cfg.cleanup_config().cleanup_client_attempts(false);
  cfg.test_factories(std::make_shared<attempt_context_testing_hooks>(), cleanup_hooks);

  auto [ec, txns] = core::transactions::transactions::create(env.cluster, cfg).get();
  assert_success(ec, "transactions::create succeeds");

  couchbase::transactions::transaction_options per_txn_opts{};
  per_txn_opts.metadata_collection(
    couchbase::transactions::transaction_keyspace{ "nonexistent_per_txn_meta" });

  bool failed{ false };
  const core::document_id id{ "default", "_default", "_default", "doc-missing-meta" };
  try {
    txns->run(per_txn_opts, [id](std::shared_ptr<attempt_context> actx) {
      actx->insert(id, make_encoded_json());
    });
  } catch (const transaction_exception&) {
    failed = true;
  }

  assert_true(failed, "mutating transaction fails when per-transaction metadata bucket is missing");
  const auto registered_collections = txns->cleanup().collections();
  txns->close();

  assert_true(registered_collections.empty(),
              "failed ATR pending never adds the nonexistent bucket to cleanup collections");
  const std::scoped_lock<std::mutex> lock(seen_mu);
  assert_true(cleanup_buckets.empty(),
              "failed ATR pending never runs lost-attempt cleanup on the nonexistent bucket");
}

// Regression for CXXCBC-703: close() skips client record removal for a missing collection on an
// open bucket when get_active_clients() never issued a client-record write.
void
missing_collection_on_open_bucket_skips_client_record_removal([[maybe_unused]] context& ctx)
{
  core_cluster_fixture env;

  auto bkt_p = std::make_shared<std::promise<std::error_code>>();
  auto bkt_f = bkt_p->get_future();
  env.cluster.open_bucket("default", [bkt_p](std::error_code ec) {
    bkt_p->set_value(ec);
  });
  assert_eq(
    bkt_f.wait_for(scaled_budget(5s)), std::future_status::ready, "open_bucket(default) completes");
  assert_success(bkt_f.get(), "open_bucket(default) succeeds");

  auto cleanup_hooks = std::make_shared<cleanup_testing_hooks>();
  auto get_seen_p = std::make_shared<std::promise<void>>();
  auto get_seen_f = get_seen_p->get_future();
  std::atomic<bool> get_signaled{ false };
  std::atomic<int> remove_calls{ 0 };

  cleanup_hooks->client_record_before_get =
    [&get_signaled,
     get_seen_p](const std::string& bucket,
                 core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      if (bucket == "default" && !get_signaled.exchange(true)) {
        get_seen_p->set_value();
      }
      return cb(error_class::FAIL_OTHER);
    };
  cleanup_hooks->client_record_before_remove_client =
    [&remove_calls](const std::string&,
                    core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      ++remove_calls;
      return cb(std::nullopt);
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.metadata_collection(
    couchbase::transactions::transaction_keyspace{ "default", "_default", "i_dont_exist" });
  cfg.cleanup_config().cleanup_lost_attempts(true);
  cfg.cleanup_config().cleanup_client_attempts(false);
  cfg.test_factories(std::make_shared<attempt_context_testing_hooks>(), cleanup_hooks);

  auto [ec, txns] = core::transactions::transactions::create(env.cluster, cfg).get();
  assert_success(ec, "transactions::create succeeds with missing metadata collection");

  assert_eq(get_seen_f.wait_for(scaled_budget(5s)),
            std::future_status::ready,
            "lost-attempt cleanup probes the configured metadata collection");

  std::this_thread::sleep_for(50ms);
  const auto close_start = std::chrono::steady_clock::now();
  txns->close();
  const auto close_elapsed = std::chrono::steady_clock::now() - close_start;

  assert_true(close_elapsed < 800ms,
              "transactions::close skips stalling removal on a missing metadata collection");
  assert_eq(remove_calls.load(),
            0,
            "client record removal is skipped when no client record update was issued");
}

// Regression for CXXCBC-703: FAIL_PATH_ALREADY_EXISTS during SetATRPending registers the
// per-transaction metadata collection for lost-attempt cleanup.
void
path_already_exists_registers_per_txn_metadata_collection([[maybe_unused]] context& ctx)
{
  core_cluster_fixture env;

  auto bkt_p = std::make_shared<std::promise<std::error_code>>();
  auto bkt_f = bkt_p->get_future();
  env.cluster.open_bucket("default", [bkt_p](std::error_code ec) {
    bkt_p->set_value(ec);
  });
  assert_eq(
    bkt_f.wait_for(scaled_budget(5s)), std::future_status::ready, "open_bucket(default) completes");
  assert_success(bkt_f.get(), "open_bucket(default) succeeds");

  auto txn_hooks = std::make_shared<attempt_context_testing_hooks>();
  txn_hooks->before_atr_pending =
    [](std::shared_ptr<attempt_context>,
       core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      return cb(error_class::FAIL_PATH_ALREADY_EXISTS);
    };
  txn_hooks->before_staged_insert =
    [](std::shared_ptr<attempt_context>,
       const std::string&,
       core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      return cb(error_class::FAIL_HARD);
    };

  auto cleanup_hooks = std::make_shared<cleanup_testing_hooks>();
  cleanup_hooks->client_record_before_get =
    [](const std::string&, core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      return cb(error_class::FAIL_OTHER);
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.timeout(scaled_budget(2s));
  cfg.cleanup_config().cleanup_lost_attempts(true);
  cfg.cleanup_config().cleanup_client_attempts(false);
  cfg.test_factories(txn_hooks, cleanup_hooks);

  auto [ec, txns] = core::transactions::transactions::create(env.cluster, cfg).get();
  assert_success(ec, "transactions::create succeeds");

  const couchbase::transactions::transaction_keyspace custom_ks{ "default",
                                                                 "_default",
                                                                 "_default" };
  couchbase::transactions::transaction_options per_txn_opts{};
  per_txn_opts.metadata_collection(custom_ks);

  const core::document_id id{ "default", "_default", "_default", "doc-path-exists-meta" };
  try {
    txns->run(per_txn_opts, [id](std::shared_ptr<attempt_context> actx) {
      actx->insert(id, make_encoded_json());
    });
  } catch (const transaction_exception&) {
    // Expected from injected FAIL_HARD in before_staged_insert.
  }

  const auto registered_collections = txns->cleanup().collections();
  txns->close();

  bool found{ false };
  for (const auto& ks : registered_collections) {
    if (ks == custom_ks) {
      found = true;
    }
  }
  assert_true(found, "FAIL_PATH_ALREADY_EXISTS registers per-transaction metadata collection");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(create_does_not_open_global_metadata_bucket), {}, timeout::network },
      { CASE(missing_global_metadata_bucket_starts_and_closes_promptly), {}, timeout::network },
      { CASE(failed_atr_pending_does_not_add_missing_per_txn_metadata_to_cleanup),
        {},
        timeout::network },
      { CASE(missing_collection_on_open_bucket_skips_client_record_removal), {}, timeout::network },
      { CASE(path_already_exists_registers_per_txn_metadata_collection), {}, timeout::network },
    },
  };
}

} // namespace couchbase::test
