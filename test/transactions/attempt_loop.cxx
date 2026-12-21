/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2026. Couchbase, Inc.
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
#include "utils/test_context.hxx"
#include "utils/test_data.hxx"

#include "core/transactions.hxx"
#include "core/transactions/attempt_context_impl.hxx"
#include "core/transactions/attempt_context_testing_hooks.hxx"
#include "core/transactions/cleanup_testing_hooks.hxx"
#include "core/transactions/internal/transactions_cleanup.hxx"

#include <couchbase/codec/default_json_transcoder.hxx>
#include <couchbase/codec/tao_json_serializer.hxx>

#include <tao/json/value.hpp>

#include <atomic>
#include <future>
#include <memory>
#include <optional>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace couchbase::core::transactions;

struct environment {
  ::test::utils::integration_test_guard integration{};
  couchbase::core::document_id id{ integration.ctx.bucket,
                                   "_default",
                                   "_default",
                                   ::test::utils::uniq_id("txn") };
  couchbase::codec::encoded_value content{ couchbase::codec::default_json_transcoder::encode(
    tao::json::value{ { "some", "thing" } }) };

  environment()
  {
    ::test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  }
};

auto
create_transactions(environment& env,
                    const std::shared_ptr<attempt_context_testing_hooks>& hooks,
                    bool cleanup_client_attempts)
  -> std::shared_ptr<couchbase::core::transactions::transactions>
{
  couchbase::transactions::transactions_config cfg{};
  cfg.cleanup_config().cleanup_lost_attempts(false);
  cfg.cleanup_config().cleanup_client_attempts(cleanup_client_attempts);
  cfg.test_factories(hooks, std::make_shared<cleanup_testing_hooks>());
  auto created =
    couchbase::core::transactions::transactions::create(env.integration.cluster, cfg).get();
  assert_success(created.first, "transactions are created");
  return created.second;
}

// When atr_complete() ignores a non-FAIL_HARD error, commit() returns success while the attempt
// remains COMMITTED on the ATR. finalize() must enqueue the attempt for client cleanup on both
// implicit and explicit commit paths.
void
finalize_enqueues_client_cleanup_when_atr_complete_fails([[maybe_unused]] context& ctx)
{
  for (const bool explicit_commit : { false, true }) {
    environment env;
    auto hooks = std::make_shared<attempt_context_testing_hooks>();
    hooks->before_atr_complete =
      [](std::shared_ptr<attempt_context>,
         couchbase::core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
        handler(FAIL_TRANSIENT);
      };
    auto txns = create_transactions(env, hooks, true);
    // Stop the background cleanup worker so the queued entry can be asserted deterministically
    // and cleaned via force_cleanup_attempts().
    txns->cleanup().stop();

    auto res = txns->run([&](const std::shared_ptr<attempt_context>& attempt) {
      attempt->insert(env.id, env.content);
      if (explicit_commit) {
        attempt->commit();
      }
    });

    assert_false(res.unstaging_complete,
                 "ignored atr_complete failure leaves unstaging_complete=false");
    assert_eq(txns->cleanup().cleanup_queue_length(),
              std::size_t{ 1 },
              "finalize enqueues the incomplete COMMITTED attempt for client cleanup");

    std::vector<transactions_cleanup_attempt> attempts;
    txns->cleanup().force_cleanup_attempts(attempts);
    assert_eq(attempts.size(), std::size_t{ 1 }, "client cleanup processes the queued attempt");
    assert_true(attempts.front().success(), "client cleanup removes the COMMITTED ATR entry");
    assert_eq(
      attempts.front().state(), attempt_state::COMMITTED, "queued ATR entry is in COMMITTED state");

    txns->close();
  }

  // Async run() takes the same finalize() path and must also enqueue the COMMITTED attempt.
  {
    environment env;
    auto hooks = std::make_shared<attempt_context_testing_hooks>();
    hooks->before_atr_complete =
      [](std::shared_ptr<attempt_context>,
         couchbase::core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
        handler(FAIL_TRANSIENT);
      };
    auto txns = create_transactions(env, hooks, true);
    txns->cleanup().stop();

    std::promise<std::pair<std::optional<transaction_exception>,
                           std::optional<couchbase::transactions::transaction_result>>>
      done;
    txns->run(
      [&](const std::shared_ptr<async_attempt_context>& attempt) {
        attempt->insert(
          env.id, env.content, [](std::exception_ptr, std::optional<transaction_get_result>) {
          });
      },
      [&done](std::optional<transaction_exception> err,
              std::optional<couchbase::transactions::transaction_result> res) {
        done.set_value({ std::move(err), std::move(res) });
      });
    auto [err, res] = done.get_future().get();

    assert_false(err.has_value(), "async run succeeds when atr_complete ignores transient error");
    assert_true(res.has_value(), "async run returns transaction_result");
    assert_false(res->unstaging_complete, "async run reports unstaging_complete=false");
    assert_eq(txns->cleanup().cleanup_queue_length(),
              std::size_t{ 1 },
              "async finalize enqueues the incomplete COMMITTED attempt for client cleanup");

    std::vector<transactions_cleanup_attempt> attempts;
    txns->cleanup().force_cleanup_attempts(attempts);
    assert_eq(attempts.size(), std::size_t{ 1 }, "client cleanup processes the async attempt");
    assert_true(attempts.front().success(), "client cleanup removes the async COMMITTED ATR entry");

    txns->close();
  }

  // A normal COMPLETED commit must not enqueue anything for client cleanup.
  {
    environment env;
    auto txns = create_transactions(env, std::make_shared<attempt_context_testing_hooks>(), true);
    txns->cleanup().stop();

    auto res = txns->run([&](const std::shared_ptr<attempt_context>& attempt) {
      attempt->insert(env.id, env.content);
    });

    assert_true(res.unstaging_complete, "normal commit completes unstaging");
    assert_eq(txns->cleanup().cleanup_queue_length(),
              std::size_t{ 0 },
              "COMPLETED attempt is not enqueued for client cleanup");

    txns->close();
  }
}

// When atr_commit() receives FAIL_AMBIGUOUS after the server commits the ATR, the retry hits
// FAIL_PATH_ALREADY_EXISTS and resolves ambiguity by reading COMMITTED. The attempt state must
// transition to COMMITTED before unstaging begins.
void
atr_commit_ambiguity_resolution_sets_committed_state([[maybe_unused]] context& ctx)
{
  environment env;
  auto hooks = std::make_shared<attempt_context_testing_hooks>();

  std::atomic<int> after_atr_commit_calls{ 0 };
  hooks->after_atr_commit =
    [&after_atr_commit_calls](
      std::shared_ptr<attempt_context>,
      couchbase::core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      if (after_atr_commit_calls++ == 0) {
        return handler(FAIL_AMBIGUOUS);
      }
      handler(std::nullopt);
    };

  std::atomic<int> ambiguity_resolution_calls{ 0 };
  hooks->before_atr_commit_ambiguity_resolution =
    [&ambiguity_resolution_calls](
      std::shared_ptr<attempt_context>,
      couchbase::core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      ++ambiguity_resolution_calls;
      handler(std::nullopt);
    };

  std::optional<attempt_state> state_before_doc_committed;
  hooks->before_doc_committed =
    [&state_before_doc_committed](
      std::shared_ptr<attempt_context> attempt,
      const std::string&,
      couchbase::core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      auto impl = std::dynamic_pointer_cast<attempt_context_impl>(attempt);
      if (impl) {
        state_before_doc_committed = impl->state();
      }
      handler(std::nullopt);
    };

  // Fail atr_complete so the attempt does not advance past COMMITTED to COMPLETED.
  hooks->before_atr_complete =
    [](std::shared_ptr<attempt_context>,
       couchbase::core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      handler(FAIL_TRANSIENT);
    };

  auto txns = create_transactions(env, hooks, true);
  txns->cleanup().stop();

  std::optional<external_exception> post_commit_op_cause;
  auto res = txns->run([&](const std::shared_ptr<attempt_context>& attempt) {
    attempt->insert(env.id, env.content);
    attempt->commit();
    try {
      (void)attempt->get_optional(env.id);
    } catch (const transaction_operation_failed& e) {
      post_commit_op_cause = e.cause();
    }
  });

  assert_eq(ambiguity_resolution_calls.load(),
            1,
            "FAIL_PATH_ALREADY_EXISTS retry invokes atr_commit_ambiguity_resolution");
  assert_true(state_before_doc_committed.has_value(), "before_doc_committed hook ran");
  assert_eq(*state_before_doc_committed,
            attempt_state::COMMITTED,
            "ambiguity resolution sets attempt state to COMMITTED before unstaging");
  assert_true(post_commit_op_cause.has_value(), "operation after commit fails");
  assert_eq(*post_commit_op_cause,
            TRANSACTION_ALREADY_COMMITTED,
            "post-commit op reports TRANSACTION_ALREADY_COMMITTED rather than concurrent op");
  assert_false(res.unstaging_complete, "failed atr_complete reports unstaging_complete=false");
  assert_eq(txns->cleanup().cleanup_queue_length(),
            std::size_t{ 1 },
            "incomplete COMMITTED attempt is queued for cleanup");

  std::vector<transactions_cleanup_attempt> attempts;
  txns->cleanup().force_cleanup_attempts(attempts);
  assert_eq(attempts.size(), std::size_t{ 1 }, "client cleanup cleans the ambiguity-resolved ATR");
  assert_true(attempts.front().success(), "client cleanup succeeds");

  txns->close();
}

// Once BEGIN WORK hands ownership to the query service, client cleanup must not enqueue the
// attempt even if a prior KV write left in-memory state at PENDING.
void
query_mode_attempt_is_not_enqueued_for_client_cleanup([[maybe_unused]] context& ctx)
{
  environment env;
  auto hooks = std::make_shared<attempt_context_testing_hooks>();
  hooks->before_query =
    [](std::shared_ptr<attempt_context>,
       const std::string& statement,
       couchbase::core::utils::movable_function<void(std::optional<error_class>)>&& handler) {
      if (statement == "COMMIT" || statement == "ROLLBACK") {
        return handler(FAIL_HARD);
      }
      handler(std::nullopt);
    };

  auto txns = create_transactions(env, hooks, true);
  txns->cleanup().stop();

  bool caught{ false };
  try {
    (void)txns->run([&](const std::shared_ptr<attempt_context>& attempt) {
      attempt->insert(env.id, env.content);
      (void)attempt->query("SELECT 1");
    });
  } catch (const transaction_exception&) {
    caught = true;
  }

  assert_true(caught, "failed query commit throws transaction_exception");
  assert_eq(txns->cleanup().cleanup_queue_length(),
            std::size_t{ 0 },
            "query-mode attempt is not enqueued for client cleanup");

  txns->close();
}
} // namespace

auto
tests() -> test_suite
{
  const std::vector<requirement_ptr> cluster{ needs::real_cluster() };
  const std::vector<requirement_ptr> query_txn{ needs::real_cluster(),
                                                needs::service("n1ql"),
                                                needs::cluster_version(v7_1) };
  return {
    suite_name,
    {
      { CASE(finalize_enqueues_client_cleanup_when_atr_complete_fails),
        cluster,
        timeout::integration },
      { CASE(atr_commit_ambiguity_resolution_sets_committed_state), cluster, timeout::integration },
      { CASE(query_mode_attempt_is_not_enqueued_for_client_cleanup),
        query_txn,
        timeout::integration },
    },
  };
}

} // namespace couchbase::test
