/*
 *     Copyright 2021-Present Couchbase, Inc.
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

#include "attempt_context_impl.hxx"

#include "core/cluster.hxx"
#include "core/impl/error.hxx"
#include "core/meta/version.hxx"
#include "core/transactions.hxx"

#include "couchbase/error_codes.hxx"
#include "internal/exceptions_internal.hxx"
#include "internal/logging.hxx"
#include "internal/transaction_context.hxx"
#include "internal/transactions_cleanup.hxx"
#include "internal/utils.hxx"

#include <couchbase/error.hxx>
#include <couchbase/fmt/error.hxx>

#include <system_error>
#include <utility>

namespace couchbase::core::transactions
{
transactions::transactions(core::cluster cluster,
                           const couchbase::transactions::transactions_config& config)
  : transactions(std::move(cluster), config.build())
{
}

transactions::transactions(core::cluster cluster,
                           couchbase::transactions::transactions_config::built config)
  : cluster_(std::move(cluster))
  , config_(std::move(config))
  , cleanup_(new transactions_cleanup(cluster_, config_))
{
}

transactions::~transactions() = default;

void
transactions::create(
  core::cluster cluster,
  const couchbase::transactions::transactions_config::built& config,
  utils::movable_function<void(std::error_code, std::shared_ptr<transactions>)>&& cb)
{
  if (config.metadata_collection) {
    // if the config specifies custom metadata collection, lets be sure to open that bucket
    // on the cluster before we start.  NOTE: we actually do call get_and_open_buckets which opens
    // all the buckets on the cluster (that we have permissions to open) in the cleanup.   However,
    // that is happening asynchronously so there's a chance we will fail to have opened the custom
    // metadata collection bucket before trying to make a transaction. We have to open this one
    // _now_.

    auto bucket_name = config.metadata_collection->bucket;
    return cluster.open_bucket(
      bucket_name, [cluster, config, bucket_name, cb = std::move(cb)](std::error_code ec) mutable {
        if (ec) {
          CB_TXN_LOG_ERROR("error opening metadata_collection bucket '{}' specified in the config!",
                           bucket_name);
          return cb(ec, {});
        }

        CB_TXN_LOG_DEBUG("couchbase transactions {} ({}) creating new transaction object",
                         couchbase::core::meta::sdk_id(),
                         couchbase::core::meta::os());
        return cb({}, std::make_shared<transactions>(std::move(cluster), config));
      });
  }

  return cb({}, std::make_shared<transactions>(std::move(cluster), config));
}

void
transactions::create(
  core::cluster cluster,
  const couchbase::transactions::transactions_config& config,
  utils::movable_function<void(std::error_code, std::shared_ptr<transactions>)>&& cb)
{
  return create(std::move(cluster), config.build(), std::move(cb));
}

auto
transactions::create(core::cluster cluster,
                     const couchbase::transactions::transactions_config::built& config)
  -> std::future<std::pair<std::error_code, std::shared_ptr<transactions>>>
{
  auto barrier =
    std::make_shared<std::promise<std::pair<std::error_code, std::shared_ptr<transactions>>>>();
  create(std::move(cluster), config, [barrier](auto ec, const auto& txns) mutable {
    barrier->set_value({ ec, txns });
  });
  return barrier->get_future();
}

auto
transactions::create(core::cluster cluster,
                     const couchbase::transactions::transactions_config& config)
  -> std::future<std::pair<std::error_code, std::shared_ptr<transactions>>>
{
  return create(std::move(cluster), config.build());
}

template<typename Handler>
auto
wrap_run(transactions& txns,
         const couchbase::transactions::transaction_options& config,
         std::size_t max_attempts,
         // TODO(CXXCBC-549)
         // NOLINTNEXTLINE(cppcoreguidelines-missing-std-forward)
         Handler&& fn) -> ::couchbase::transactions::transaction_result
{
  auto overall = transaction_context::create(txns, config);
  std::size_t attempts{ 0 };
  while (attempts++ < max_attempts) {
    // NOTE: new_attempt_context has the exponential backoff built in.  So, after
    // the first time it is called, it has a 1ms delay, then 2ms, etc... capped at 100ms
    // until (for now) a timeout is reached (2x the timeout).   Soon, will build in
    // a max attempts instead.  In any case, the timeout occurs in the logic - adding
    // a max attempts or timeout is just in case a bug prevents timeout, etc...
    overall->new_attempt_context();
    auto barrier =
      std::make_shared<std::promise<std::optional<couchbase::transactions::transaction_result>>>();
    auto f = barrier->get_future();
    auto finalize_handler =
      [&, barrier](std::optional<transaction_exception> err,
                   std::optional<couchbase::transactions::transaction_result> result) {
        if (result) {
          return barrier->set_value(std::move(result));
        }
        if (err) {
          return barrier->set_exception(std::make_exception_ptr(*err));
        }
        barrier->set_value({});
      };
    try {
      fn(overall->current_attempt_context());
    } catch (...) {
      overall->handle_error(std::current_exception(), finalize_handler);
      if (auto retval = f.get(); retval) {
        // no return value, no exception means retry.
        return *retval;
      }
      continue;
    }
    overall->finalize(finalize_handler);
    if (auto retval = f.get(); retval) {
      return *retval;
    }
  }
  // only thing to do here is return, but we really exceeded the max attempts
  return overall->get_transaction_result();
}

auto
transactions::run(const couchbase::transactions::transaction_options& config, logic&& code)
  -> ::couchbase::transactions::transaction_result
{
  return wrap_run(*this, config, max_attempts_, std::move(code));
}

auto
transactions::run(logic&& code) -> ::couchbase::transactions::transaction_result
{
  return run({}, std::move(code));
}

namespace
{
class async_run_state : public std::enable_shared_from_this<async_run_state>
{
public:
  async_run_state(std::shared_ptr<transactions> owner,
                  std::shared_ptr<transaction_context> overall,
                  async_logic&& code,
                  txn_complete_callback&& cb,
                  std::size_t max_attempts)
    : owner_{ std::move(owner) }
    , overall_{ std::move(overall) }
    , code_{ std::move(code) }
    , cb_{ std::move(cb) }
    , max_attempts_{ max_attempts }
  {
  }

  void next_attempt()
  {
    if (attempts_++ >= max_attempts_) {
      return complete(std::nullopt, overall_->get_transaction_result());
    }
    overall_->new_attempt_context([self =
                                     shared_from_this()](const std::exception_ptr& err) mutable {
      if (err) {
        return self->complete(self->map_new_attempt_error(err), std::nullopt);
      }
      auto finalize_handler =
        [self](std::optional<transaction_exception> exc,
               std::optional<couchbase::transactions::transaction_result> result) mutable {
          if (result) {
            return self->complete(std::nullopt, std::move(result));
          }
          if (exc) {
            return self->complete(std::move(exc), std::nullopt);
          }
          self->next_attempt();
        };
      try {
        self->code_(self->overall_->current_attempt_context());
      } catch (...) {
        return self->overall_->handle_error(std::current_exception(), std::move(finalize_handler));
      }
      self->overall_->finalize(std::move(finalize_handler));
    });
  }

private:
  auto map_new_attempt_error(const std::exception_ptr& err) -> transaction_exception
  {
    try {
      std::rethrow_exception(err);
    } catch (const transaction_exception& e) {
      return e;
    } catch (const transaction_operation_failed& e) {
      if (auto final = e.get_final_exception(*overall_); final) {
        return *final;
      }
      return transaction_operation_failed(FAIL_OTHER, e.what())
        .no_rollback()
        .get_final_exception(*overall_)
        .value();
    } catch (const retry_operation_timeout& e) {
      return transaction_operation_failed(FAIL_EXPIRY, e.what())
        .no_rollback()
        .expired()
        .get_final_exception(*overall_)
        .value();
    } catch (const std::exception& e) {
      return transaction_operation_failed(FAIL_OTHER, e.what())
        .no_rollback()
        .get_final_exception(*overall_)
        .value();
    } catch (...) {
      return transaction_operation_failed(FAIL_OTHER, "unexpected error starting attempt")
        .no_rollback()
        .get_final_exception(*overall_)
        .value();
    }
  }

  void complete(std::optional<transaction_exception> exc,
                std::optional<couchbase::transactions::transaction_result> result)
  {
    auto callback = std::move(cb_);
    // Release owner_ before signalling completion so any caller holding transactions across the run
    // owns the last reference and runs ~transactions on its own thread rather than the I/O thread.
    owner_.reset();
    if (callback) {
      callback(std::move(exc), std::move(result));
    }
  }

  std::shared_ptr<transactions> owner_;
  std::shared_ptr<transaction_context> overall_;
  async_logic code_;
  txn_complete_callback cb_;
  std::size_t max_attempts_;
  std::size_t attempts_{ 0 };
};
} // namespace

void
transactions::run(const couchbase::transactions::transaction_options& config,
                  async_logic&& code,
                  txn_complete_callback&& cb)
{
  auto owner = weak_from_this().lock();
  auto overall = transaction_context::create(*this, config);
  auto state = std::make_shared<async_run_state>(
    std::move(owner), std::move(overall), std::move(code), std::move(cb), max_attempts_);
  state->next_attempt();
}

void
transactions::run(async_logic&& code, txn_complete_callback&& cb)
{
  return run({}, std::move(code), std::move(cb));
}

void
transactions::notify_fork(fork_event event)
{
  if (event == fork_event::prepare) {
    cleanup_->stop();
  } else {
    cleanup_->start();
  }
}

void
transactions::close()
{
  CB_TXN_LOG_DEBUG("closing transactions");
  cleanup_->close();
  CB_TXN_LOG_DEBUG("transactions closed");
}
} // namespace couchbase::core::transactions
