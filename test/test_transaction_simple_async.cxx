/*
 *     Copyright 2021 Couchbase, Inc.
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

#include "core/operations.hxx"
#include "core/transactions.hxx"
#include "core/transactions/attempt_context_impl.hxx"
#include "simple_object.hxx"

#include <asio/post.hpp>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <list>
#include <stdexcept>
#include <thread>

using namespace couchbase::core::transactions;

static const tao::json::value async_content{
  { "some", "thing" },
};

couchbase::transactions::transactions_config
get_conf()
{
  couchbase::transactions::transactions_config cfg{};
  cfg.timeout(std::chrono::seconds(1));
  return cfg;
}

static const auto async_content_json = couchbase::core::utils::json::generate_binary(async_content);

void
txn_completed(std::optional<transaction_exception> err,
              std::optional<couchbase::transactions::transaction_result> /* result */,
              std::shared_ptr<std::promise<void>> barrier)
{
  if (err) {
    barrier->set_exception(std::make_exception_ptr(*err));
  } else {
    barrier->set_value();
  }
}

TEST_CASE("transactions: async get", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  {
    couchbase::core::operations::upsert_request req{ id, async_content_json };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  auto cb_called = std::make_shared<std::atomic<bool>>(false);

  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  txn->run(
    [id, cb_called](std::shared_ptr<async_attempt_context> ctx) {
      ctx->get(id, [cb_called](std::exception_ptr err, std::optional<transaction_get_result> res) {
        if (!err) {
          cb_called->store(true);
          CHECK(res);
          CHECK(couchbase::codec::default_json_transcoder::decode<tao::json::value>(
                  res->content()) == async_content);
        }
      });
    },
    [cb_called, barrier](std::optional<transaction_exception> err,
                         std::optional<couchbase::transactions::transaction_result> res) {
      CHECK(cb_called->load());
      txn_completed(std::move(err), std::move(res), barrier);
    });
  f.get();
}

TEST_CASE("transactions: can't get from unopened bucket", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto txn = integration.transactions();
  couchbase::core::document_id bad_id{
    integration.ctx.other_bucket, "_default", "default", test::utils::uniq_id("txns")
  };
  auto cb_called = std::make_shared<std::atomic<bool>>(false);
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  txn->run(
    [&bad_id, cb_called, barrier](std::shared_ptr<async_attempt_context> ctx) {
      ctx->get(
        bad_id,
        [cb_called, barrier](std::exception_ptr err, std::optional<transaction_get_result> result) {
          cb_called->store(true);
          CHECK(err);
          CHECK_FALSE(result);
        });
    },
    [barrier, cb_called](std::optional<transaction_exception> err,
                         std::optional<couchbase::transactions::transaction_result> res) {
      CHECK(cb_called->load());
      txn_completed(std::move(err), std::move(res), barrier);
    });
  REQUIRE_THROWS_AS(f.get(), transaction_exception);
  REQUIRE(cb_called->load());
}

TEST_CASE("transactions: async get fail", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto cb_called = std::make_shared<std::atomic<bool>>(false);
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  try {
    txn->run(
      [cb_called, id](std::shared_ptr<async_attempt_context> ctx) {
        ctx->get(id, [cb_called](std::exception_ptr err, std::optional<transaction_get_result>) {
          // should be an error
          CHECK(err);
          cb_called->store(true);
        });
      },
      [barrier, cb_called](std::optional<transaction_exception> err,
                           std::optional<couchbase::transactions::transaction_result> res) {
        CHECK(cb_called->load());
        txn_completed(std::move(err), std::move(res), barrier);
      });
    f.get();
    FAIL("expected transaction_exception!");
  } catch (const transaction_exception& e) {
    // nothing to do here, but make sure cb was called, and the txn failed.
    REQUIRE(cb_called->load());
    REQUIRE(e.type() == failure_type::FAIL);
  } catch (const std::exception&) {
    FAIL("expected a transaction_failed exception, but got something else");
  }
}

TEST_CASE("transactions: async remove fail", "[transactions]")
{

  test::utils::integration_test_guard integration;

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  {
    couchbase::core::operations::upsert_request req{ id, async_content_json };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  auto cb_called = std::make_shared<std::atomic<bool>>(false);

  try {
    txn->run(
      [cb_called, id](std::shared_ptr<async_attempt_context> ctx) {
        ctx->get(
          id, [ctx, cb_called](std::exception_ptr err, std::optional<transaction_get_result> res) {
            // let's just change the cas to make it fail, which it should
            // do until timeout
            if (!err) {
              res->cas(100);
              ctx->remove(*res, [cb_called](std::exception_ptr err) {
                CHECK(err);
                cb_called->store(true);
              });
            }
          });
      },
      [barrier, cb_called](std::optional<transaction_exception> err,
                           std::optional<couchbase::transactions::transaction_result> res) {
        CHECK(cb_called->load());
        txn_completed(std::move(err), std::move(res), barrier);
      });
    f.get();
    FAIL("expected txn to fail until timeout, or error out during rollback");
  } catch (const transaction_exception&) {
    REQUIRE(cb_called->load());
  }
}

TEST_CASE("transactions: RYOW on insert", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto cb_called = std::make_shared<std::atomic<bool>>(false);
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  txn->run(
    [cb_called, id](std::shared_ptr<async_attempt_context> ctx) {
      ctx->insert(
        id,
        couchbase::codec::default_json_transcoder::encode(async_content),
        [ctx, cb_called, id](std::exception_ptr err, std::optional<transaction_get_result> res) {
          CHECK_FALSE(err);
          CHECK(res);
          ctx->get(
            id, [cb_called, id](std::exception_ptr err, std::optional<transaction_get_result> res) {
              CHECK_FALSE(err);
              CHECK(res);
              CHECK(couchbase::codec::default_json_transcoder::decode<tao::json::value>(
                      res->content()) == async_content);
              cb_called->store(res.has_value());
            });
        });
    },
    [barrier, cb_called](std::optional<transaction_exception> err,
                         std::optional<couchbase::transactions::transaction_result> res) {
      CHECK_FALSE(err);
      CHECK(res);
      CHECK(cb_called->load());
      txn_completed(err, std::move(res), barrier);
    });
  f.get();
  REQUIRE(cb_called->load());
}

TEST_CASE("transactions: async remove", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  {
    couchbase::core::operations::upsert_request req{ id, async_content_json };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  auto cb_called = std::make_shared<std::atomic<bool>>(false);
  txn->run(
    [cb_called, id](std::shared_ptr<async_attempt_context> ctx) {
      ctx->get(id,
               [ctx, cb_called](std::exception_ptr err, std::optional<transaction_get_result> res) {
                 if (!err) {
                   ctx->remove(*res, [cb_called](std::exception_ptr err) {
                     CHECK_FALSE(err);
                     cb_called->store(true);
                   });
                 }
               });
    },
    [barrier, cb_called](std::optional<transaction_exception> err,
                         std::optional<couchbase::transactions::transaction_result> res) {
      CHECK(cb_called->load());
      txn_completed(std::move(err), res, barrier);
    });
  f.get();
  REQUIRE(cb_called->load());
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE(resp.ctx.ec() == couchbase::errc::key_value::document_not_found);
  }
}

TEST_CASE("transactions: async replace", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  {
    couchbase::core::operations::upsert_request req{ id, async_content_json };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  auto cb_called = std::make_shared<std::atomic<bool>>(false);
  const tao::json::value new_content{
    { "shiny", "and new" },
  };
  txn->run(
    [cb_called, &new_content, id](std::shared_ptr<async_attempt_context> ctx) {
      ctx->get(id,
               [ctx, &new_content, cb_called](std::exception_ptr err,
                                              std::optional<transaction_get_result> res) {
                 if (!err) {
                   ctx->replace(*res,
                                couchbase::codec::default_json_transcoder::encode(new_content),
                                [old_cas = res->cas(),
                                 cb_called](std::exception_ptr err,
                                            std::optional<transaction_get_result> result) {
                                  // replace doesn't actually put the new content in the
                                  // result, but it does change the cas, so...
                                  CHECK_FALSE(err);
                                  CHECK(result->cas() != old_cas);
                                  cb_called->store(true);
                                });
                 }
               });
    },
    [barrier, cb_called](std::optional<transaction_exception> err,
                         std::optional<couchbase::transactions::transaction_result> res) {
      CHECK(cb_called->load());
      txn_completed(std::move(err), res, barrier);
    });
  f.get();
  REQUIRE(cb_called->load());
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(resp.value == couchbase::core::utils::json::generate_binary(new_content));
  }
}

TEST_CASE("transactions: async replace fail", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  {
    couchbase::core::operations::upsert_request req{ id, async_content_json };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  auto cb_called = std::make_shared<std::atomic<bool>>(false);
  const tao::json::value new_content{
    { "shiny", "and new" },
  };

  try {
    txn->run(
      [cb_called, &new_content, id](std::shared_ptr<async_attempt_context> ctx) {
        ctx->get(id,
                 [ctx, &new_content, cb_called](std::exception_ptr err,
                                                std::optional<transaction_get_result> res) {
                   if (!err) {
                     ctx->replace(
                       *res,
                       couchbase::codec::default_json_transcoder::encode(new_content),
                       [cb_called](std::exception_ptr err, std::optional<transaction_get_result>) {
                         if (!err) {
                           cb_called->store(true);
                           throw std::runtime_error("I wanna roll back");
                         }
                       });
                   }
                 });
      },
      [barrier, cb_called](std::optional<transaction_exception> err,
                           std::optional<couchbase::transactions::transaction_result> res) {
        CHECK(cb_called->load());
        txn_completed(std::move(err), res, barrier);
      });
    f.get();
    FAIL("expected exception");
  } catch (const transaction_exception&) {
    REQUIRE(cb_called->load());
    {
      couchbase::core::operations::get_request req{ id };
      auto resp = test::utils::execute(integration.cluster, req);
      REQUIRE_SUCCESS(resp.ctx.ec());
      REQUIRE(resp.value == async_content_json);
    }
  };
}

TEST_CASE("transactions: async insert", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  auto cb_called = std::make_shared<std::atomic<bool>>(false);

  txn->run(
    [cb_called, id](std::shared_ptr<async_attempt_context> ctx) {
      ctx->insert(id,
                  couchbase::codec::default_json_transcoder::encode(async_content),
                  [cb_called](std::exception_ptr err, std::optional<transaction_get_result> res) {
                    if (!err) {
                      CHECK_FALSE(res->cas().empty());
                      cb_called->store(true);
                    }
                  });
    },
    [barrier, cb_called](std::optional<transaction_exception> err,
                         std::optional<couchbase::transactions::transaction_result> res) {
      CHECK(cb_called->load());
      txn_completed(std::move(err), res, barrier);
    });
  f.get();
  REQUIRE(cb_called->load());
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(resp.value == async_content_json);
  }
}

TEST_CASE("transactions: async insert can be rolled back", "[transactions]")
{
  test::utils::integration_test_guard integration;

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  auto cb_called = std::make_shared<std::atomic<bool>>(false);

  try {
    txn->run(
      [cb_called, id, barrier](std::shared_ptr<async_attempt_context> ctx) {
        ctx->insert(id,
                    couchbase::codec::default_json_transcoder::encode(async_content),
                    [cb_called](std::exception_ptr err, std::optional<transaction_get_result>) {
                      if (!err) {
                        cb_called->store(true);
                        throw std::runtime_error("I wanna rollback");
                      }
                    });
      },
      [barrier](std::optional<transaction_exception> err,
                std::optional<couchbase::transactions::transaction_result> result) {
        CHECK(err);
        CHECK(err->type() == failure_type::FAIL);
        txn_completed(std::move(err), std::move(result), barrier);
      });
    f.get();
    FAIL("Expected exception");
  } catch (const transaction_exception&) {
    REQUIRE(cb_called->load());
    {
      couchbase::core::operations::get_request req{ id };
      auto resp = test::utils::execute(integration.cluster, req);
      REQUIRE(resp.ctx.ec() == couchbase::errc::key_value::document_not_found);
    }
  }
}
TEST_CASE("transactions: async query", "[transactions]")
{
  test::utils::integration_test_guard integration;

  if (!integration.cluster_version().supports_queries_in_transactions()) {
    SKIP("the server does not support queries inside transactions");
  }

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  auto cb_called = std::make_shared<std::atomic<bool>>(false);
  {
    couchbase::core::operations::upsert_request req{ id, async_content_json };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  auto query_called = std::make_shared<std::atomic<bool>>(false);
  txn->run(
    [query_called, id](std::shared_ptr<async_attempt_context> ctx) {
      auto query =
        fmt::format("UPDATE `{}` USE KEYS '{}' SET `some` = 'thing else'", id.bucket(), id.key());
      ctx->query(query,
                 [query_called](std::exception_ptr err,
                                std::optional<couchbase::core::operations::query_response>) {
                   if (!err) {
                     query_called->store(true);
                   }
                 });
    },
    [query_called, barrier](std::optional<transaction_exception> err,
                            std::optional<couchbase::transactions::transaction_result> result) {
      CHECK(query_called->load());
      CHECK_FALSE(err);
      txn_completed(std::move(err), std::move(result), barrier);
    });
  f.get();
  REQUIRE(query_called->load());
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(couchbase::core::utils::json::parse_binary(resp.value)["some"].as<std::string>() ==
            std::string("thing else"));
  }
}

TEST_CASE("transactions: multiple racing queries", "[transactions]")
{
  test::utils::integration_test_guard integration;

  if (!integration.cluster_version().supports_queries_in_transactions()) {
    SKIP("the server does not support queries inside transactions");
  }

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  auto cb_called = std::make_shared<std::atomic<bool>>(false);
  {
    couchbase::core::operations::upsert_request req{ id, async_content_json };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }

  auto query_called = std::make_shared<std::atomic<int>>(0);
  txn->run(
    [query_called, id](std::shared_ptr<async_attempt_context> ctx) {
      auto query =
        fmt::format("UPDATE `{}` USE KEYS '{}' SET `some` = 'thing else'", id.bucket(), id.key());
      ctx->query(query,
                 [query_called](std::exception_ptr err,
                                std::optional<couchbase::core::operations::query_response>) {
                   if (!err) {
                     ++(*query_called);
                   }
                 });
      ctx->query(query,
                 [query_called](std::exception_ptr err,
                                std::optional<couchbase::core::operations::query_response>) {
                   if (!err) {
                     ++(*query_called);
                   }
                 });
      ctx->query(query,
                 [query_called](std::exception_ptr err,
                                std::optional<couchbase::core::operations::query_response>) {
                   if (!err) {
                     ++(*query_called);
                   }
                 });
    },
    [query_called, barrier](std::optional<transaction_exception> err,
                            std::optional<couchbase::transactions::transaction_result> result) {
      CHECK(3 == query_called->load());
      CHECK_FALSE(err);
      txn_completed(std::move(err), std::move(result), barrier);
    });
  f.get();
  REQUIRE(3 == query_called->load());
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(couchbase::core::utils::json::parse_binary(resp.value)["some"].as<std::string>() ==
            std::string("thing else"));
  }
}

TEST_CASE("transactions: rollback async query", "[transactions]")
{
  test::utils::integration_test_guard integration;

  if (!integration.cluster_version().supports_queries_in_transactions()) {
    SKIP("the server does not support queries inside transactions");
  }

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  auto cb_called = std::make_shared<std::atomic<bool>>(false);
  {
    couchbase::core::operations::upsert_request req{ id, async_content_json };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }

  auto query_called = std::make_shared<std::atomic<bool>>(false);
  txn->run(
    [query_called, id](std::shared_ptr<async_attempt_context> ctx) {
      auto query =
        fmt::format("UPDATE `{}` USE KEYS '{}' SET `some` = 'thing else'", id.bucket(), id.key());
      ctx->query(query,
                 [query_called](std::exception_ptr err,
                                std::optional<couchbase::core::operations::query_response>) {
                   if (!err) {
                     query_called->store(true);
                     // now rollback by throwing arbitrary exception
                     throw 3;
                   }
                 });
    },
    [query_called, barrier](std::optional<transaction_exception> err,
                            std::optional<couchbase::transactions::transaction_result> result) {
      CHECK(query_called->load());
      CHECK(err);
      txn_completed(std::move(err), std::move(result), barrier);
    });
  CHECK_THROWS_AS(f.get(), transaction_exception);
  REQUIRE(query_called->load());
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(resp.value == async_content_json);
  }
}

TEST_CASE("transactions: async KV get", "[transactions]")
{
  test::utils::integration_test_guard integration;

  if (!integration.cluster_version().supports_queries_in_transactions()) {
    SKIP("the server does not support queries inside transactions");
  }

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  {
    couchbase::core::operations::upsert_request req{ id, async_content_json };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }

  auto get_called = std::make_shared<std::atomic<bool>>(false);
  txn->run(
    [get_called, &id](std::shared_ptr<async_attempt_context> ctx) {
      ctx->get(
        id, [get_called, &id, ctx](std::exception_ptr, std::optional<transaction_get_result>) {
          auto query = fmt::format(
            "UPDATE `{}` USE KEYS '{}' SET `some` = 'thing else'", id.bucket(), id.key());
          ctx->query(
            query,
            [get_called, &id, ctx](std::exception_ptr err,
                                   std::optional<couchbase::core::operations::query_response>) {
              if (!err) {
                ctx->get(
                  id, [get_called](std::exception_ptr err, std::optional<transaction_get_result>) {
                    if (!err) {
                      get_called->store(true);
                    }
                  });
              }
            });
        });
    },
    [get_called, barrier](std::optional<transaction_exception> err,
                          std::optional<couchbase::transactions::transaction_result> result) {
      CHECK(get_called->load());
      CHECK_FALSE(err);
      txn_completed(std::move(err), std::move(result), barrier);
    });
  f.get();
  REQUIRE(get_called->load());
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(couchbase::core::utils::json::parse_binary(resp.value)["some"].as<std::string>() ==
            std::string("thing else"));
  }
}

TEST_CASE("transactions: rollback async KV get", "[transactions]")
{
  test::utils::integration_test_guard integration;

  if (!integration.cluster_version().supports_queries_in_transactions()) {
    SKIP("the server does not support queries inside transactions");
  }

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  {
    couchbase::core::operations::upsert_request req{ id, async_content_json };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  auto get_called = std::make_shared<std::atomic<bool>>(false);
  txn->run(
    [get_called, &id](std::shared_ptr<async_attempt_context> ctx) {
      ctx->get(
        id, [ctx, get_called, &id](std::exception_ptr, std::optional<transaction_get_result>) {
          auto query = fmt::format(
            "UPDATE `{}` USE KEYS '{}' SET `some` = 'thing else'", id.bucket(), id.key());
          ctx->query(
            query,
            [ctx, get_called, &id](std::exception_ptr err,
                                   std::optional<couchbase::core::operations::query_response>) {
              if (!err) {
                ctx->get(
                  id, [get_called](std::exception_ptr err, std::optional<transaction_get_result>) {
                    if (!err) {
                      get_called->store(true);
                      throw 3;
                    }
                  });
              }
            });
        });
    },
    [&get_called, barrier](std::optional<transaction_exception> err,
                           std::optional<couchbase::transactions::transaction_result> result) {
      CHECK(get_called->load());
      CHECK(err);
      txn_completed(std::move(err), std::move(result), barrier);
    });
  REQUIRE_THROWS_AS(f.get(), transaction_exception);
  REQUIRE(get_called->load());
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(resp.value == async_content_json);
  }
}

TEST_CASE("transactions: async KV insert", "[transactions]")
{
  test::utils::integration_test_guard integration;

  if (!integration.cluster_version().supports_queries_in_transactions()) {
    SKIP("the server does not support queries inside transactions");
  }

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  auto insert_called = std::make_shared<std::atomic<bool>>(false);
  txn->run(
    [insert_called, id, barrier](std::shared_ptr<async_attempt_context> ctx) {
      ctx->query(
        "Select 'Yo' as greeting",
        [ctx, insert_called, id, barrier](
          std::exception_ptr err, std::optional<couchbase::core::operations::query_response>) {
          if (!err) {
            ctx->insert(
              id,
              couchbase::codec::default_json_transcoder::encode(async_content),
              [insert_called](std::exception_ptr err, std::optional<transaction_get_result>) {
                insert_called->store(!err);
              });
          }
        });
    },
    [insert_called, barrier](std::optional<transaction_exception> err,
                             std::optional<couchbase::transactions::transaction_result> res) {
      CHECK_FALSE(err);
      CHECK(insert_called->load());
      txn_completed(std::move(err), std::move(res), barrier);
    });
  f.get();
  REQUIRE(insert_called->load());
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(resp.value == async_content_json);
  }
}

TEST_CASE("transactions: rollback async KV insert", "[transactions]")
{
  test::utils::integration_test_guard integration;

  if (!integration.cluster_version().supports_queries_in_transactions()) {
    SKIP("the server does not support queries inside transactions");
  }

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  auto insert_called = std::make_shared<std::atomic<bool>>(false);
  txn->run(
    [insert_called, id, barrier](std::shared_ptr<async_attempt_context> ctx) {
      ctx->query(
        "Select 'Yo' as greeting",
        [insert_called, ctx, id, barrier](
          std::exception_ptr err, std::optional<couchbase::core::operations::query_response>) {
          if (!err) {
            ctx->insert(
              id,
              couchbase::codec::default_json_transcoder::encode(async_content),
              [insert_called](std::exception_ptr err, std::optional<transaction_get_result>) {
                insert_called->store(!err);
                // now roll it back
                throw 3;
              });
          }
        });
    },
    [insert_called, barrier](std::optional<transaction_exception> err,
                             std::optional<couchbase::transactions::transaction_result> res) {
      CHECK(err);
      CHECK(insert_called->load());
      txn_completed(std::move(err), std::move(res), barrier);
    });
  REQUIRE_THROWS_AS(f.get(), transaction_exception);
  REQUIRE(insert_called->load());
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE(resp.ctx.ec() == couchbase::errc::key_value::document_not_found);
  }
}

TEST_CASE("transactions: async KV replace", "[transactions]")
{
  test::utils::integration_test_guard integration;

  if (!integration.cluster_version().supports_queries_in_transactions()) {
    SKIP("the server does not support queries inside transactions");
  }

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  {
    couchbase::core::operations::upsert_request req{ id, async_content_json };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }

  tao::json::value new_content{
    { "some", "thing else" },
  };
  auto replace_called = std::make_shared<std::atomic<bool>>(false);
  txn->run(
    [replace_called, &id, &new_content](std::shared_ptr<async_attempt_context> ctx) {
      ctx->get(
        id,
        [replace_called, id, ctx, &new_content](std::exception_ptr err,
                                                std::optional<transaction_get_result> result) {
          // do a query just to move into query mode.
          if (!err) {
            CHECK(result);
            auto query = fmt::format("SELECT * FROM `{}` USE KEYS '{}'", id.bucket(), id.key());
            ctx->query(query,
                       [replace_called, ctx, &new_content, doc = *result](
                         std::exception_ptr err,
                         std::optional<couchbase::core::operations::query_response>) {
                         if (!err) {
                           ctx->replace(
                             doc,
                             couchbase::codec::default_json_transcoder::encode(new_content),
                             [replace_called](std::exception_ptr err,
                                              std::optional<transaction_get_result>) {
                               if (!err) {
                                 replace_called->store(true);
                               }
                             });
                         }
                       });
          }
        });
    },
    [&replace_called, barrier](std::optional<transaction_exception> err,
                               std::optional<couchbase::transactions::transaction_result> result) {
      CHECK(replace_called->load());
      CHECK_FALSE(err);
      txn_completed(std::move(err), std::move(result), barrier);
    });
  f.get();
  REQUIRE(replace_called->load());
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(resp.value == couchbase::core::utils::json::generate_binary(new_content));
  }
}

TEST_CASE("transactions: rollback async KV replace", "[transactions]")
{
  test::utils::integration_test_guard integration;

  if (!integration.cluster_version().supports_queries_in_transactions()) {
    SKIP("the server does not support queries inside transactions");
  }

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  {
    couchbase::core::operations::upsert_request req{ id, async_content_json };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }
  tao::json::value new_content{
    { "some", "thing else" },
  };
  auto replace_called = std::make_shared<std::atomic<bool>>(false);
  txn->run(
    [replace_called, &id, &new_content](std::shared_ptr<async_attempt_context> ctx) {
      ctx->get(
        id,
        [replace_called, ctx, &id, &new_content](std::exception_ptr err,
                                                 std::optional<transaction_get_result> result) {
          // do a query just to move into query mode.
          if (!err) {
            CHECK(result);
            auto query = fmt::format("SELECT * FROM `{}` USE KEYS '{}'", id.bucket(), id.key());
            ctx->query(query,
                       [replace_called, ctx, &new_content, doc = *result](
                         std::exception_ptr err,
                         std::optional<couchbase::core::operations::query_response>) {
                         if (!err) {
                           ctx->replace(
                             doc,
                             couchbase::codec::default_json_transcoder::encode(new_content),
                             [replace_called](std::exception_ptr err,
                                              std::optional<transaction_get_result>) {
                               if (!err) {
                                 replace_called->store(true);
                                 throw 3;
                               }
                             });
                         }
                       });
          }
        });
    },
    [&replace_called, barrier](std::optional<transaction_exception> err,
                               std::optional<couchbase::transactions::transaction_result> result) {
      CHECK(replace_called->load());
      CHECK(err);
      txn_completed(std::move(err), std::move(result), barrier);
    });
  REQUIRE_THROWS_AS(f.get(), transaction_exception);
  REQUIRE(replace_called->load());
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(resp.value == async_content_json);
  }
}

TEST_CASE("transactions: async KV remove", "[transactions]")
{

  test::utils::integration_test_guard integration;

  if (!integration.cluster_version().supports_queries_in_transactions()) {
    SKIP("the server does not support queries inside transactions");
  }

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  {
    couchbase::core::operations::upsert_request req{ id, async_content_json };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }

  auto remove_called = std::make_shared<std::atomic<bool>>(false);
  txn->run(
    [remove_called, &id](std::shared_ptr<async_attempt_context> ctx) {
      ctx->get(id,
               [remove_called, ctx, &id](std::exception_ptr err,
                                         std::optional<transaction_get_result> result) {
                 // do a query just to move into query mode.
                 if (!err) {
                   CHECK(result);
                   auto query =
                     fmt::format("SELECT * FROM `{}` USE KEYS '{}'", id.bucket(), id.key());
                   ctx->query(query,
                              [remove_called, ctx, doc = *result](
                                std::exception_ptr err,
                                std::optional<couchbase::core::operations::query_response>) {
                                if (!err) {
                                  ctx->remove(doc, [remove_called](std::exception_ptr err) {
                                    if (!err) {
                                      remove_called->store(true);
                                    }
                                  });
                                }
                              });
                 }
               });
    },
    [remove_called, barrier](std::optional<transaction_exception> err,
                             std::optional<couchbase::transactions::transaction_result> result) {
      CHECK(remove_called->load());
      CHECK_FALSE(err);
      txn_completed(std::move(err), std::move(result), barrier);
    });
  f.get();
  REQUIRE(remove_called->load());
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE(resp.ctx.ec() == couchbase::errc::key_value::document_not_found);
  }
}

TEST_CASE("transactions: rollback async KV remove", "[transactions]")
{
  test::utils::integration_test_guard integration;

  if (!integration.cluster_version().supports_queries_in_transactions()) {
    SKIP("the server does not support queries inside transactions");
  }

  auto txn = integration.transactions();

  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  {
    couchbase::core::operations::upsert_request req{ id, async_content_json };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
  }

  auto remove_called = std::make_shared<std::atomic<bool>>(false);
  txn->run(
    [remove_called, &id](std::shared_ptr<async_attempt_context> ctx) {
      ctx->get(id,
               [remove_called, &id, ctx](std::exception_ptr err,
                                         std::optional<transaction_get_result> result) {
                 // do a query just to move into query mode.
                 if (!err) {
                   CHECK(result);
                   auto query =
                     fmt::format("SELECT * FROM `{}` USE KEYS '{}'", id.bucket(), id.key());
                   ctx->query(query,
                              [remove_called, ctx, doc = *result](
                                std::exception_ptr err,
                                std::optional<couchbase::core::operations::query_response>) {
                                if (!err) {
                                  ctx->remove(doc, [remove_called](std::exception_ptr err) {
                                    REQUIRE_FALSE(err);
                                    remove_called->store(true);
                                    throw 3;
                                  });
                                }
                              });
                 }
               });
    },
    [&remove_called, barrier](std::optional<transaction_exception> err,
                              std::optional<couchbase::transactions::transaction_result> result) {
      CHECK(remove_called->load());
      CHECK(err);
      txn_completed(std::move(err), std::move(result), barrier);
    });
  REQUIRE_THROWS_AS(f.get(), transaction_exception);
  REQUIRE(remove_called->load());
  REQUIRE(remove_called->load());
  {
    couchbase::core::operations::get_request req{ id };
    auto resp = test::utils::execute(integration.cluster, req);
    REQUIRE_SUCCESS(resp.ctx.ec());
    REQUIRE(resp.value == async_content_json);
  }
}

// A KV insert queued behind a pending BEGIN WORK resumes on the I/O thread; rejecting binary
// content must deliver the error to the insert callback and complete the transaction.
TEST_CASE("transactions: binary insert queued behind BEGIN WORK fails the op", "[transactions]")
{
  test::utils::integration_test_guard integration;

  if (!integration.cluster_version().supports_queries_in_transactions()) {
    SKIP("the server does not support queries inside transactions");
  }

  auto txn = integration.transactions();
  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  auto insert_err = std::make_shared<std::promise<std::exception_ptr>>();
  auto insert_f = insert_err->get_future();
  txn->run(
    [id, insert_err](std::shared_ptr<async_attempt_context> ctx) {
      ctx->query(
        "SELECT 1",
        [](std::exception_ptr, std::optional<couchbase::core::operations::query_response>) {
        });
      ctx->insert(
        id,
        couchbase::codec::encoded_value{ { std::byte{ 'a' }, std::byte{ 'b' } },
                                         couchbase::codec::codec_flags::binary_common_flags },
        [insert_err](std::exception_ptr err, std::optional<transaction_get_result>) {
          insert_err->set_value(err);
        });
    },
    [barrier](std::optional<transaction_exception> err,
              std::optional<couchbase::transactions::transaction_result> result) {
      txn_completed(std::move(err), std::move(result), barrier);
    });
  REQUIRE(insert_f.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
  REQUIRE(insert_f.get() != nullptr);
  REQUIRE(f.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
  REQUIRE_THROWS_AS(f.get(), transaction_exception);
}

// Releasing a closed transactions instance when the last reference drops on the I/O thread must
// not block that thread.
TEST_CASE("transactions: releasing closed transactions on the I/O thread does not block it",
          "[transactions]")
{
  test::utils::integration_test_guard integration;
  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);

  auto txn = integration.transactions();
  std::weak_ptr<couchbase::core::transactions::transactions> weak_txn = txn;
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };

  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  txn->run(
    [id](std::shared_ptr<async_attempt_context> ctx) {
      ctx->insert(id,
                  couchbase::codec::default_json_transcoder::encode(async_content),
                  [](std::exception_ptr, std::optional<transaction_get_result>) {
                  });
    },
    [barrier](std::optional<transaction_exception> err,
              std::optional<couchbase::transactions::transaction_result> res) {
      txn_completed(std::move(err), std::move(res), barrier);
    });
  txn->close();
  txn.reset();

  REQUIRE(f.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
  REQUIRE_NOTHROW(f.get());

  auto probe = std::make_shared<std::promise<void>>();
  auto probe_f = probe->get_future();
  asio::post(integration.cluster.io_context(), [probe]() {
    probe->set_value();
  });
  if (probe_f.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
    // Unwinding would hang in ~integration_test_guard, which needs the I/O thread to close.
    std::fprintf(stderr, "I/O thread blocked after releasing a closed transactions instance\n");
    std::fflush(stderr);
    std::_Exit(EXIT_FAILURE);
  }
  REQUIRE(weak_txn.expired());
}

// A caller that waits for completion and then drops its transactions reference owns the final
// release on its own thread rather than running ~transactions on the I/O thread.
TEST_CASE(
  "transactions: releasing transactions after async completion does not block the I/O thread",
  "[transactions]")
{
  test::utils::integration_test_guard integration;
  test::utils::open_bucket(integration.cluster, integration.ctx.bucket);

  auto txn = integration.transactions();
  std::weak_ptr<couchbase::core::transactions::transactions> weak_txn = txn;
  couchbase::core::document_id id{
    integration.ctx.bucket, "_default", "_default", test::utils::uniq_id("txn")
  };

  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  txn->run(
    [id](std::shared_ptr<async_attempt_context> ctx) {
      ctx->insert(id,
                  couchbase::codec::default_json_transcoder::encode(async_content),
                  [](std::exception_ptr, std::optional<transaction_get_result>) {
                  });
    },
    [barrier](std::optional<transaction_exception> err,
              std::optional<couchbase::transactions::transaction_result> res) {
      txn_completed(std::move(err), std::move(res), barrier);
      // Keep the callback running until the caller below releases its reference.
      std::this_thread::sleep_for(std::chrono::milliseconds(500));
    });

  REQUIRE(f.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
  REQUIRE_NOTHROW(f.get());
  txn.reset();

  auto probe = std::make_shared<std::promise<void>>();
  auto probe_f = probe->get_future();
  asio::post(integration.cluster.io_context(), [probe]() {
    probe->set_value();
  });
  if (probe_f.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
    std::fprintf(stderr, "I/O thread blocked after caller released transactions on completion\n");
    std::fflush(stderr);
    std::_Exit(EXIT_FAILURE);
  }
  REQUIRE(weak_txn.expired());
}
