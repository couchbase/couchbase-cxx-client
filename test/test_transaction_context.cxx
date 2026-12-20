/*
 *     Copyright 2022 Couchbase, Inc.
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

#include "test_helper_integration.hxx"

#include "core/transactions/attempt_context_impl.hxx"

#include "core/operations.hxx"
#include "core/transactions.hxx"
#include "core/transactions/attempt_context_testing_hooks.hxx"
#include "core/transactions/cleanup_testing_hooks.hxx"
#include "core/transactions/exceptions.hxx"
#include "core/transactions/internal/exceptions_internal.hxx"
#include "core/transactions/internal/transaction_context.hxx"
#include "core/transactions/internal/utils.hxx"
#include "core/utils/movable_function.hxx"

#include <atomic>
#include <exception>
#include <spdlog/spdlog.h>

#include <future>
#include <stdexcept>

using namespace couchbase::core::transactions;
static const tao::json::value tx_content{
  { "some", "thing" },
};
static const auto tx_content_json = couchbase::codec::default_json_transcoder::encode(tx_content);

void
txn_completed(std::exception_ptr err, std::shared_ptr<std::promise<void>> barrier)
{
  if (err) {
    barrier->set_exception(err);
  } else {
    barrier->set_value();
  }
}

// blocking txn logic wrapper
template<typename Handler>
couchbase::transactions::transaction_result
simple_txn_wrapper(std::shared_ptr<transaction_context> tx, Handler&& handler)
{
  size_t attempts{ 0 };
  while (attempts++ < 1000) {
    auto barrier =
      std::make_shared<std::promise<std::optional<couchbase::transactions::transaction_result>>>();
    auto f = barrier->get_future();
    tx->new_attempt_context();
    // in transactions.run, we currently handle exceptions that may come back
    // from the txn logic as well (using tx::handle_error).
    handler();
    tx->finalize([barrier](std::optional<transaction_exception> err,
                           std::optional<couchbase::transactions::transaction_result> result) {
      if (err) {
        return barrier->set_exception(std::make_exception_ptr(*err));
      }
      return barrier->set_value(result);
    });
    return *f.get();
  }
  throw std::runtime_error("exceeded max attempts and didn't timeout!");
}

TEST_CASE("transactions: can do simple transaction with transaction wrapper", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto cluster = integration.cluster;
  auto txns = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  tao::json::value new_content{
    { "some", "thing else" },
  };
  {
    couchbase::core::operations::upsert_request req{ id, tx_content_json.data };
    req.flags = tx_content_json.flags;
    req.durability_level = couchbase::durability_level::majority_and_persist_to_active;
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  auto tx = transaction_context::create(*txns);
  auto txn_logic = [&id, tx, new_content]() {
    tx->get(
      id, [tx, new_content](std::exception_ptr err, std::optional<transaction_get_result> res) {
        CHECK(err == nullptr);
        CHECK(res.has_value());
        tx->replace(*res,
                    couchbase::codec::default_json_transcoder::encode(new_content),
                    [](std::exception_ptr err, std::optional<transaction_get_result> replaced) {
                      CHECK(err == nullptr);
                      CHECK(replaced.has_value());
                    });
      });
  };
  auto result = simple_txn_wrapper(tx, txn_logic);
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(resp.value == couchbase::core::utils::json::generate_binary(new_content));
  }
}

TEST_CASE("transactions: can do simple transaction with finalize", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto cluster = integration.cluster;
  auto txns = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  tao::json::value new_content{
    { "some", "thing else" },
  };
  {
    couchbase::core::operations::upsert_request req{ id, tx_content_json.data };
    req.flags = tx_content_json.flags;
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  auto tx = transaction_context::create(*txns);

  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  tx->new_attempt_context();
  tx->get(id,
          [tx, &new_content](std::exception_ptr err, std::optional<transaction_get_result> res) {
            CHECK(res);
            CHECK_FALSE(err);
            tx->replace(*res,
                        couchbase::codec::default_json_transcoder::encode(new_content),
                        [](std::exception_ptr err, std::optional<transaction_get_result> replaced) {
                          CHECK(replaced);
                          CHECK_FALSE(err);
                        });
          });
  tx->finalize([&barrier](std::optional<transaction_exception> err,
                          std::optional<couchbase::transactions::transaction_result>) {
    if (err) {
      return barrier->set_exception(std::make_exception_ptr(*err));
    }
    return barrier->set_value();
  });
  f.get();
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(resp.value == couchbase::core::utils::json::generate_binary(new_content));
  }
}

TEST_CASE("transactions: can do simple transaction explicit commit", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto cluster = integration.cluster;
  auto txns = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  tao::json::value new_content{
    { "some", "thing else" },
  };
  {
    couchbase::core::operations::upsert_request req{ id, tx_content_json.data };
    req.flags = tx_content_json.flags;
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  auto tx = transaction_context::create(*txns);

  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  tx->new_attempt_context();
  tx->get(id,
          [tx, &new_content, &barrier](std::exception_ptr err,
                                       std::optional<transaction_get_result> res) {
            CHECK(res);
            CHECK_FALSE(err);
            tx->replace(*res,
                        couchbase::codec::default_json_transcoder::encode(new_content),
                        [tx, barrier](std::exception_ptr err,
                                      std::optional<transaction_get_result> replaced) {
                          CHECK(replaced);
                          CHECK_FALSE(err);
                          tx->commit([barrier](std::exception_ptr err) {
                            CHECK_FALSE(err);
                            txn_completed(err, barrier);
                          });
                        });
          });
  f.get();
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(resp.value == couchbase::core::utils::json::generate_binary(new_content));
  }
}

TEST_CASE("transactions: can do rollback simple transaction", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto cluster = integration.cluster;
  auto txns = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  tao::json::value new_content{
    { "some", "thing else" },
  };
  {
    couchbase::core::operations::upsert_request req{ id, tx_content_json.data };
    req.flags = tx_content_json.flags;
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  auto tx = transaction_context::create(*txns);

  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  tx->new_attempt_context();
  tx->get(id,
          [tx, &new_content, &barrier](std::exception_ptr err,
                                       std::optional<transaction_get_result> res) {
            CHECK(res);
            CHECK_FALSE(err);
            tx->replace(*res,
                        couchbase::codec::default_json_transcoder::encode(new_content),
                        [tx, barrier](std::exception_ptr err,
                                      std::optional<transaction_get_result> replaced) {
                          CHECK(replaced);
                          CHECK_FALSE(err);
                          // now rollback
                          tx->rollback([barrier](std::exception_ptr err) {
                            CHECK_FALSE(err); // no error rolling back
                            barrier->set_value();
                          });
                        });
          });
  f.get();
  // this should not throw, as errors should be empty.
  REQUIRE_NOTHROW(tx->existing_error());
}

TEST_CASE("transactions: can get insert errors", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto cluster = integration.cluster;
  auto txns = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  tao::json::value new_content{
    { "some", "thing else" },
  };
  {
    couchbase::core::operations::upsert_request req{ id, tx_content_json.data };
    req.flags = tx_content_json.flags;
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  auto tx = transaction_context::create(*txns);

  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  tx->new_attempt_context();

  tx->insert(id,
             couchbase::codec::default_json_transcoder::encode(tx_content),
             [barrier](std::exception_ptr err, std::optional<transaction_get_result> result) {
               // this should result in a transaction_operation_failed exception
               // since it already exists, so lets check it
               CHECK(err);
               CHECK_FALSE(result);
               if (err) {
                 barrier->set_exception(err);
               } else {
                 barrier->set_value();
               }
             });
  CHECK_THROWS_AS(f.get(), couchbase::core::transactions::document_exists);
  REQUIRE_NOTHROW(tx->existing_error());
}

TEST_CASE("transactions: can get remove errors", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto cluster = integration.cluster;
  auto txns = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  tao::json::value new_content{
    { "some", "thing else" },
  };
  {
    couchbase::core::operations::upsert_request req{ id, tx_content_json.data };
    req.flags = tx_content_json.flags;
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  auto tx = transaction_context::create(*txns);

  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  tx->new_attempt_context();
  tx->get(id, [tx, &barrier](std::exception_ptr err, std::optional<transaction_get_result> result) {
    // this should result in a transaction_operation_failed exception since it
    // already exists, so lets check it
    CHECK_FALSE(err);
    CHECK(result);
    // make a cas mismatch error
    result->cas(100);
    tx->remove(*result, [barrier](std::exception_ptr err) {
      CHECK(err);
      if (err) {
        barrier->set_exception(err);
      } else {
        barrier->set_value();
      }
    });
  });
  CHECK_THROWS_AS(f.get(), transaction_operation_failed);
  CHECK_THROWS_AS(tx->existing_error(), transaction_operation_failed);
}

TEST_CASE("transactions: can get replace errors", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto cluster = integration.cluster;
  auto txns = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  tao::json::value new_content{
    { "some", "thing else" },
  };
  {
    couchbase::core::operations::upsert_request req{ id, tx_content_json.data };
    req.flags = tx_content_json.flags;
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  auto tx = transaction_context::create(*txns);

  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  tx->new_attempt_context();

  tx->get(id, [tx, &barrier](std::exception_ptr err, std::optional<transaction_get_result> result) {
    // this should result in a transaction_operation_failed exception since it
    // already exists, so lets check it
    CHECK_FALSE(err);
    CHECK(result);
    // make a cas mismatch error
    result->cas(100);
    tx->replace(*result,
                couchbase::codec::default_json_transcoder::encode(tx_content),
                [barrier](std::exception_ptr err, std::optional<transaction_get_result> result) {
                  CHECK(err);
                  CHECK_FALSE(result);
                  if (err) {
                    barrier->set_exception(err);
                  } else {
                    barrier->set_value();
                  }
                });
  });
  CHECK_THROWS_AS(f.get(), transaction_operation_failed);
  CHECK_THROWS_AS(tx->existing_error(), transaction_operation_failed);
}

TEST_CASE("transactions: RYOW get after insert", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto cluster = integration.cluster;
  auto txns = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto tx = transaction_context::create(*txns);

  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  tx->new_attempt_context();

  auto logic = [barrier, tx, &id]() {
    tx->insert(
      id,
      couchbase::codec::default_json_transcoder::encode(tx_content),
      [tx, &id, barrier](std::exception_ptr err, std::optional<transaction_get_result> res) {
        CHECK_FALSE(err);
        CHECK(res);
        tx->get(id, [barrier](std::exception_ptr err, std::optional<transaction_get_result> res) {
          CHECK_FALSE(err);
          CHECK(couchbase::codec::default_json_transcoder::decode<tao::json::value>(
                  res->content()) == tx_content);
          barrier->set_value();
        });
      });
  };
  REQUIRE_NOTHROW(simple_txn_wrapper(tx, logic));
  REQUIRE_NOTHROW(tx->existing_error());
}

TEST_CASE("transactions: can get get errors", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto cluster = integration.cluster;
  auto txns = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto tx = transaction_context::create(*txns);

  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  tx->new_attempt_context();
  tx->get(id, [&barrier](std::exception_ptr err, std::optional<transaction_get_result> result) {
    // this should result in a transaction_operation_failed exception since it
    // already exists, so lets check it
    CHECK(err);
    CHECK_FALSE(result);
    if (err) {
      barrier->set_exception(err);
    } else {
      barrier->set_value();
    }
  });
  CHECK_THROWS_AS(f.get(), transaction_operation_failed);
  CHECK_THROWS_AS(tx->existing_error(), transaction_operation_failed);
}

TEST_CASE("transactions: can do query", "[transactions]")
{
  test::utils::integration_test_guard integration;

  if (!integration.cluster_version().supports_queries_in_transactions()) {
    SKIP("the server does not support queries inside transactions");
  }

  auto cluster = integration.cluster;
  auto txns = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  {
    couchbase::core::operations::upsert_request req{ id, tx_content_json.data };
    req.flags = tx_content_json.flags;
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  auto tx = transaction_context::create(*txns);

  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  tx->new_attempt_context();

  auto query = fmt::format("SELECT * FROM `{}` USE KEYS '{}'", id.bucket(), id.key());
  couchbase::transactions::transaction_query_options opts;
  tx->query(query,
            opts,
            [barrier](std::exception_ptr err,
                      std::optional<couchbase::core::operations::query_response> payload) {
              // this should result in a transaction_operation_failed exception since
              // the doc isn't there
              CHECK(payload);
              CHECK_FALSE(err);
              if (err) {
                barrier->set_exception(err);
              } else {
                barrier->set_value();
              }
            });
  REQUIRE_NOTHROW(f.get());
  REQUIRE_NOTHROW(tx->existing_error());
}

TEST_CASE("transactions: can see some query errors but no transactions failed", "[transactions]")
{
  test::utils::integration_test_guard integration;

  if (!integration.cluster_version().supports_queries_in_transactions()) {
    SKIP("the server does not support queries inside transactions");
  }

  auto cluster = integration.cluster;
  auto txns = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto tx = transaction_context::create(*txns);

  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  tx->new_attempt_context();
  couchbase::transactions::transaction_query_options opts;
  tx->query("jkjkjl;kjlk;  jfjjffjfj",
            opts,
            [&barrier](std::exception_ptr err,
                       std::optional<couchbase::core::operations::query_response> payload) {
              // this should result in a op_exception since the query isn't parseable.
              CHECK(err);
              CHECK_FALSE(payload);
              if (err) {
                barrier->set_exception(err);
              } else {
                barrier->set_value();
              }
            });
  try {
    f.get();
    FAIL("expected future to throw exception");
  } catch (const op_exception&) {
    // eat the expected op_exception
  } catch (...) {
    auto e = std::current_exception();
    INFO(fmt::format("got {}", typeid(e).name()));
    FAIL("expected op_exception to be thrown from the future");
  }
  REQUIRE_NOTHROW(tx->existing_error());
}

TEST_CASE("transactions: can set per transaction config", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto cluster = integration.cluster;
  auto txns = integration.transactions();

  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  couchbase::transactions::transaction_options per_txn_cfg;
  per_txn_cfg.scan_consistency(couchbase::query_scan_consistency::not_bounded)
    .timeout(std::chrono::milliseconds(1))
    .durability_level(couchbase::durability_level::none);
  auto tx = transaction_context::create(*txns, per_txn_cfg);
  REQUIRE(tx->config().level == per_txn_cfg.durability_level());
  REQUIRE(tx->config().timeout == per_txn_cfg.timeout());
  REQUIRE(tx->config().query_config.scan_consistency == per_txn_cfg.scan_consistency());
}

TEST_CASE("transactions: can not per transactions config", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto cluster = integration.cluster;
  auto txns = integration.transactions();

  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  auto tx = transaction_context::create(*txns);
  REQUIRE(tx->config().level == txns->config().level);
  REQUIRE(tx->config().timeout == txns->config().timeout);
  REQUIRE(tx->config().query_config.scan_consistency ==
          txns->config().query_config.scan_consistency);
}

// Regression guard for the FIT scenario
// states.SetATRAbortedTest/SetATRRolledBackTest.failOtherRepeatedly_ShouldExpire (and
// errorDuringExpiryOvertimeModeShouldBailOut): when an auto-rollback cannot complete because the
// attempt has entered expiry-overtime, the user-facing error must remain the ORIGINAL failure that
// provoked the rollback (surfaced here as failure_type::FAIL), not the rollback's own expiry
// (failure_type::EXPIRY). Surfacing the rollback's expiry here is the regression that previously
// broke these tests.
TEST_CASE("transactions: auto-rollback that expires raises the original failure, not expiry",
          "[transactions]")
{
  test::utils::integration_test_guard integration;
  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);

  auto hooks = std::make_shared<attempt_context_testing_hooks>();
  // Drop into expiry-overtime mode the moment the rollback reaches the ATR-abort stage...
  hooks->has_expired_client_side = [](std::shared_ptr<attempt_context>,
                                      const std::string& place,
                                      std::optional<const std::string>) {
    return place == STAGE_ATR_ABORT;
  };
  // ...and keep the ATR-abort failing so the rollback bails out while in overtime.
  hooks->before_atr_aborted =
    [](std::shared_ptr<attempt_context>,
       couchbase::core::utils::movable_function<void(std::optional<error_class>)>&& cb) {
      cb(error_class::FAIL_OTHER);
    };

  couchbase::transactions::transactions_config cfg{};
  cfg.timeout(std::chrono::seconds(2));
  cfg.test_factories(hooks, std::make_shared<cleanup_testing_hooks>());
  auto [ec, txns] =
    couchbase::core::transactions::transactions::create(integration.cluster, cfg).get();
  REQUIRE_FALSE(ec);

  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };

  std::optional<failure_type> raised{};
  try {
    txns->run([&id](const std::shared_ptr<attempt_context>& ctx) {
      ctx->insert(id, tx_content_json);
      // The application raises a rollback-able failure. In ExtSDKIntegration there is no
      // app-rollback, so this is an auto-rollback: the original failure must survive the rollback's
      // own expiry-overtime bailout.
      throw transaction_operation_failed(FAIL_OTHER, "force auto-rollback");
    });
  } catch (const transaction_exception& e) {
    raised = e.type();
  }

  REQUIRE(raised.has_value());
  REQUIRE(raised.value() == failure_type::FAIL);
}

TEST_CASE("transactions: a hook throwing in remove_staged_insert completes the remove callback",
          "[transactions]")
{
  test::utils::integration_test_guard integration;
  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);

  auto hooks = std::make_shared<attempt_context_testing_hooks>();
  hooks->has_expired_client_side = [](std::shared_ptr<attempt_context>,
                                      const std::string& place,
                                      std::optional<const std::string>) -> bool {
    if (place == STAGE_REMOVE_STAGED_INSERT) {
      throw std::runtime_error("injected remove_staged_insert failure");
    }
    return false;
  };
  couchbase::transactions::transactions_config cfg{};
  cfg.timeout(std::chrono::seconds(10));
  cfg.test_factories(hooks, std::make_shared<cleanup_testing_hooks>());
  auto [ec, txns] =
    couchbase::core::transactions::transactions::create(integration.cluster, cfg).get();
  REQUIRE_FALSE(ec);

  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto tx = transaction_context::create(*txns);
  tx->new_attempt_context();

  auto inserted = std::make_shared<std::promise<std::optional<transaction_get_result>>>();
  tx->insert(id,
             tx_content_json,
             [inserted](std::exception_ptr err, std::optional<transaction_get_result> res) {
               inserted->set_value(err ? std::nullopt : std::move(res));
             });
  auto doc = inserted->get_future().get();
  REQUIRE(doc.has_value());

  auto removed = std::make_shared<std::promise<std::exception_ptr>>();
  tx->remove(*doc, [removed](std::exception_ptr err) {
    removed->set_value(std::move(err));
  });
  auto remove_future = removed->get_future();
  REQUIRE(remove_future.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
  REQUIRE(remove_future.get() != nullptr);

  auto rolled_back = std::make_shared<std::promise<std::exception_ptr>>();
  tx->rollback([rolled_back](std::exception_ptr err) {
    rolled_back->set_value(std::move(err));
  });
  auto rollback_future = rolled_back->get_future();
  REQUIRE(rollback_future.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
  REQUIRE(rollback_future.get() == nullptr);
}

TEST_CASE("transactions: a hook throwing in create_staged_insert completes the insert callback",
          "[transactions]")
{
  test::utils::integration_test_guard integration;
  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);

  auto hooks = std::make_shared<attempt_context_testing_hooks>();
  auto armed = std::make_shared<std::atomic_bool>(false);
  hooks->has_expired_client_side = [armed](std::shared_ptr<attempt_context>,
                                           const std::string& place,
                                           std::optional<const std::string>) -> bool {
    if (armed->load(std::memory_order_acquire) && place == STAGE_CREATE_STAGED_INSERT) {
      throw std::runtime_error("injected create_staged_insert failure");
    }
    return false;
  };
  couchbase::transactions::transactions_config cfg{};
  cfg.timeout(std::chrono::seconds(10));
  cfg.test_factories(hooks, std::make_shared<cleanup_testing_hooks>());
  auto [ec, txns] =
    couchbase::core::transactions::transactions::create(integration.cluster, cfg).get();
  REQUIRE_FALSE(ec);

  auto make_id = [&] {
    return couchbase::core::document_id{
      integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
    };
  };
  auto tx = transaction_context::create(*txns);
  tx->new_attempt_context();

  // The first insert selects the ATR so the second invokes create_staged_insert() inline inside
  // select_atr_if_needed_unlocked().
  auto first = std::make_shared<std::promise<std::exception_ptr>>();
  tx->insert(make_id(), tx_content_json, [first](std::exception_ptr err, auto) {
    first->set_value(std::move(err));
  });
  REQUIRE(first->get_future().get() == nullptr);

  armed->store(true, std::memory_order_release);
  auto second = std::make_shared<std::promise<std::exception_ptr>>();
  tx->insert(make_id(), tx_content_json, [second](std::exception_ptr err, auto) {
    second->set_value(std::move(err));
  });
  auto second_future = second->get_future();
  REQUIRE(second_future.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
  auto second_err = second_future.get();
  REQUIRE(second_err != nullptr);
  try {
    std::rethrow_exception(second_err);
  } catch (const transaction_operation_failed& ex) {
    REQUIRE(ex.ec() == FAIL_OTHER);
  }

  armed->store(false, std::memory_order_release);
  auto rolled_back = std::make_shared<std::promise<std::exception_ptr>>();
  tx->rollback([rolled_back](std::exception_ptr err) {
    rolled_back->set_value(std::move(err));
  });
  auto rollback_future = rolled_back->get_future();
  REQUIRE(rollback_future.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
  REQUIRE(rollback_future.get() == nullptr);
}
