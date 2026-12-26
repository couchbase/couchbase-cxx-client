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
#include "attempt_context_testing_hooks.hxx"
#include "uid_generator.hxx"

#include "core/transactions.hxx"
#include "exceptions_fmt.hxx"
#include "internal/logging.hxx"
#include "internal/transaction_attempt.hxx"
#include "internal/transaction_context.hxx"
#include "internal/transactions_cleanup.hxx"
#include "internal/utils.hxx"

#include <asio/steady_timer.hpp>
#include <limits>
#include <optional>
#include <utility>

namespace couchbase::core::transactions
{

auto
transaction_context::create(transactions& txns,
                            const couchbase::transactions::transaction_options& config)
  -> std::shared_ptr<transaction_context>
{
  // use empty wrapper to class to enable std::make_shared with private
  // constructor of transaction_context
  class transaction_context_wrapper : public transaction_context
  {
  public:
    transaction_context_wrapper(transactions& txns,
                                const couchbase::transactions::transaction_options& config)
      : transaction_context(txns, config)
    {
    }
  };
  return std::make_shared<transaction_context_wrapper>(txns, config);
}

transaction_context::transaction_context(transactions& txns,
                                         const couchbase::transactions::transaction_options& config)
  : transaction_id_(uid_generator::next())
  , start_time_client_(std::chrono::steady_clock::now())
  , cluster_(txns.cluster_ref())
  , config_(config.apply(txns.config()))
  , deferred_elapsed_(0)
  , cleanup_(txns.cleanup_ptr())
  , shutdown_registry_(txns.shutdown_registry_ptr())
  , delay_(std::make_unique<async_timed_exp_delay>(
      std::make_shared<asio::steady_timer>(cluster_.io_context()),
      std::chrono::milliseconds(1),
      std::chrono::milliseconds(100),
      2 * config_.timeout,
      shutdown_registry_))
{
  // Bound attempt count by transactions::max_attempts_ and expiry checks; keep delay_ capped only
  // by its timeout.
  delay_->max_retries = std::numeric_limits<std::size_t>::max();
}

transaction_context::~transaction_context() = default;

void
transaction_context::add_attempt()
{
  const transaction_attempt attempt{};
  const std::scoped_lock<std::mutex> lock(mutex_);
  attempts_.push_back(attempt);
}

[[nodiscard]] auto
transaction_context::remaining() const -> std::chrono::nanoseconds
{
  const auto& now = std::chrono::steady_clock::now();
  auto expired_nanos =
    std::chrono::duration_cast<std::chrono::nanoseconds>(now - start_time_client_) +
    deferred_elapsed_;
  return config_.timeout - expired_nanos;
}

auto
transaction_context::expiry_time() const -> std::chrono::steady_clock::time_point
{
  return start_time_client_ + config_.timeout;
}

[[nodiscard]] auto
transaction_context::has_expired_client_side() -> bool
{
  // repeat code above - nice for logging.  Ponder changing this.
  const auto& now = std::chrono::steady_clock::now();
  auto expired_nanos =
    std::chrono::duration_cast<std::chrono::nanoseconds>(now - start_time_client_) +
    deferred_elapsed_;
  auto expired_millis = std::chrono::duration_cast<std::chrono::milliseconds>(expired_nanos);
  const bool is_expired = expired_nanos > config_.timeout;
  if (is_expired) {
    CB_ATTEMPT_CTX_LOG_INFO(
      current_attempt_context_,
      "has expired client side (now={}ns, start={}ns, deferred_elapsed={}ns, "
      "expired={}ns ({}ms), "
      "config={}ms)",
      now.time_since_epoch().count(),
      start_time_client_.time_since_epoch().count(),
      deferred_elapsed_.count(),
      expired_nanos.count(),
      expired_millis.count(),
      std::chrono::duration_cast<std::chrono::milliseconds>(config_.timeout).count());
  }
  return is_expired;
}

void
transaction_context::after_delay(std::chrono::milliseconds delay,
                                 utils::movable_function<void(bool)>&& fn)
{
  if (is_closed()) {
    fn(true);
    return;
  }
  auto timer = std::make_shared<asio::steady_timer>(cluster_.io_context());
  arm_cancellable_wait(std::move(timer),
                       shutdown_registry_,
                       delay,
                       [fn = std::move(fn)](std::error_code, bool closed) mutable {
                         fn(closed);
                       });
}

void
transaction_context::new_attempt_context(async_attempt_context::VoidCallback&& cb)
{
  if (is_closed()) {
    cb(detail::cluster_closed_retry_error());
    return;
  }
  post_or_abort_on_close(
    cluster_.io_context(),
    shutdown_registry_,
    [self = shared_from_this(), cb = std::move(cb)](bool closed) mutable {
      if (closed || self->is_closed()) {
        return cb(detail::cluster_closed_retry_error());
      }
      // the first time we call the delay, it just records an end time.  After
      // that, it actually delays.
      (*self->delay_)([self, cb = std::move(cb)](const std::exception_ptr& err) mutable {
        if (err) {
          return cb(err);
        }
        if (self->is_closed()) {
          return cb(detail::cluster_closed_retry_error());
        }
        try {
          self->current_attempt_context_ = attempt_context_impl::create(self);
          CB_ATTEMPT_CTX_LOG_INFO(self->current_attempt_context_,
                                  "starting attempt {}/{}/{}/",
                                  self->num_attempts(),
                                  self->transaction_id(),
                                  self->current_attempt_context_->id());
          cb(nullptr);
        } catch (...) {
          cb(std::current_exception());
        }
      });
    });
}

auto
transaction_context::current_attempt_context() -> std::shared_ptr<attempt_context_impl>
{
  return current_attempt_context_;
}

void
transaction_context::get(const core::document_id& id, async_attempt_context::Callback&& cb)
{
  if (current_attempt_context_) {
    return current_attempt_context_->get(id, std::move(cb));
  }
  throw transaction_operation_failed(FAIL_OTHER, "no current attempt context");
}

void
transaction_context::get_replica_from_preferred_server_group(const core::document_id& id,
                                                             async_attempt_context::Callback&& cb)
{
  if (current_attempt_context_) {
    return current_attempt_context_->get_replica_from_preferred_server_group(id, std::move(cb));
  }
  throw transaction_operation_failed(FAIL_OTHER, "no current attempt context");
}

void
transaction_context::get_multi_replicas_from_preferred_server_group(
  const std::vector<core::document_id>& ids,
  transaction_get_multi_replicas_from_preferred_server_group_mode mode,
  async_attempt_context::GetMultiReplicasCallback&& cb)
{
  if (current_attempt_context_) {
    return current_attempt_context_->get_multi_replicas_from_preferred_server_group(
      ids, mode, std::move(cb));
  }
  throw transaction_operation_failed(FAIL_OTHER, "no current attempt context");
}

void
transaction_context::get_multi(const std::vector<core::document_id>& ids,
                               transaction_get_multi_mode mode,
                               async_attempt_context::GetMultiCallback&& cb)
{
  if (current_attempt_context_) {
    return current_attempt_context_->get_multi(ids, mode, std::move(cb));
  }
  throw transaction_operation_failed(FAIL_OTHER, "no current attempt context");
}

void
transaction_context::get_optional(const core::document_id& id, async_attempt_context::Callback&& cb)
{
  if (current_attempt_context_) {
    return current_attempt_context_->get_optional(id, std::move(cb));
  }
  throw transaction_operation_failed(FAIL_OTHER, "no current attempt context");
}

void
transaction_context::insert(const core::document_id& id,
                            codec::encoded_value content,
                            async_attempt_context::Callback&& cb)
{
  if (current_attempt_context_) {
    return current_attempt_context_->insert(id, std::move(content), std::move(cb));
  }
  throw transaction_operation_failed(FAIL_OTHER, "no current attempt context");
}

void
transaction_context::replace(const transaction_get_result& doc,
                             codec::encoded_value content,
                             async_attempt_context::Callback&& cb)
{
  if (current_attempt_context_) {
    return current_attempt_context_->replace(doc, std::move(content), std::move(cb));
  }
  throw transaction_operation_failed(FAIL_OTHER, "no current attempt context");
}

void
transaction_context::remove(const transaction_get_result& doc,
                            async_attempt_context::VoidCallback&& cb)
{
  if (current_attempt_context_) {
    return current_attempt_context_->remove(doc, std::move(cb));
  }
  throw transaction_operation_failed(FAIL_OTHER, "no current attempt context");
}

void
transaction_context::query(const std::string& statement,
                           const couchbase::transactions::transaction_query_options& opts,
                           std::optional<std::string> query_context,
                           async_attempt_context::QueryCallback&& cb)
{
  if (current_attempt_context_) {
    return current_attempt_context_->query(
      statement, opts, std::move(query_context), std::move(cb));
  }
  throw(transaction_operation_failed(FAIL_OTHER, "no current attempt context"));
}

void
transaction_context::query(const std::string& statement,
                           const couchbase::transactions::transaction_query_options& opts,
                           async_attempt_context::QueryCallback&& cb)
{
  query(statement, opts, {}, std::move(cb));
}
void
transaction_context::commit(async_attempt_context::VoidCallback&& cb)
{
  if (current_attempt_context_) {
    return current_attempt_context_->commit(std::move(cb));
  }
  throw transaction_operation_failed(FAIL_OTHER, "no current attempt context").no_rollback();
}

void
transaction_context::rollback(async_attempt_context::VoidCallback&& cb)
{
  if (current_attempt_context_) {
    return current_attempt_context_->rollback(std::move(cb));
  }
  throw transaction_operation_failed(FAIL_OTHER, "no current attempt context").no_rollback();
}

void
transaction_context::existing_error(bool previous_op_failed)
{
  if (current_attempt_context_) {
    return current_attempt_context_->existing_error(previous_op_failed);
  }
  throw transaction_operation_failed(FAIL_OTHER, "no current attempt context").no_rollback();
}

void
transaction_context::handle_error(const std::exception_ptr& err, txn_complete_callback&& callback)
{
  auto self = shared_from_this();
  auto auto_rollback = [self](std::function<void(std::optional<final_error>)>&& on_done) {
    auto done =
      std::make_shared<std::function<void(std::optional<final_error>)>>(std::move(on_done));
    auto finish = [done](std::optional<final_error> err) {
      if (auto fn = std::exchange(*done, nullptr)) {
        fn(err);
      }
    };
    try {
      self->current_attempt_context_->rollback([self, finish](const std::exception_ptr& rb_err) {
        if (!rb_err) {
          return finish(std::nullopt);
        }
        try {
          std::rethrow_exception(rb_err);
        } catch (const std::exception& e) {
          CB_ATTEMPT_CTX_LOG_ERROR(
            self->current_attempt_context_, "auto rollback failed: {}", e.what());
        } catch (...) {
          CB_ATTEMPT_CTX_LOG_ERROR(self->current_attempt_context_, "auto rollback failed");
        }
        return finish(self->current_attempt_context_->query_check_expired_ ? EXPIRED : FAILED);
      });
    } catch (const std::exception& e) {
      CB_ATTEMPT_CTX_LOG_ERROR(
        self->current_attempt_context_, "auto rollback failed: {}", e.what());
      return finish(self->current_attempt_context_->query_check_expired_ ? EXPIRED : FAILED);
    } catch (...) {
      CB_ATTEMPT_CTX_LOG_ERROR(self->current_attempt_context_, "auto rollback failed");
      return finish(self->current_attempt_context_->query_check_expired_ ? EXPIRED : FAILED);
    }
  };

  try {
    try {
      std::rethrow_exception(err);
    } catch (const op_exception& e) {
      throw transaction_operation_failed(FAIL_OTHER, e.what()).cause(e.cause());
    }
  } catch (const transaction_operation_failed& er) {
    CB_ATTEMPT_CTX_LOG_ERROR(current_attempt_context_,
                             "got transaction_operation_failed {}, cause={}, retry={}, rollback={}",
                             er.what(),
                             er.cause(),
                             er.should_retry(),
                             er.should_rollback());
    auto finish_after_rollback = [self, er](txn_complete_callback&& cb) mutable {
      self->cleanup().add_attempt(self->current_attempt_context_);
      if (er.should_retry()) {
        if (self->is_closed()) {
          return cb(make_hard_failure().get_final_exception(*self), std::nullopt);
        }
        bool expired_before_retry{ false };
        try {
          expired_before_retry =
            self->current_attempt_context_->has_expired_client_side(STAGE_BEFORE_RETRY, {});
        } catch (const transaction_operation_failed& hook_err) {
          auto final = hook_err.get_final_exception(*self);
          if (!final) {
            const auto fallback =
              transaction_operation_failed(FAIL_OTHER, hook_err.what()).no_rollback();
            final = transaction_exception{ fallback, *self, failure_type::FAIL };
          }
          return cb(std::move(final), std::nullopt);
        } catch (const std::exception& hook_err) {
          const auto cause =
            transaction_operation_failed(FAIL_OTHER, hook_err.what()).no_rollback();
          return cb(transaction_exception{ cause, *self, failure_type::FAIL }, std::nullopt);
        } catch (...) {
          const auto cause = transaction_operation_failed(
                               FAIL_OTHER, "unexpected error checking expiry before retry")
                               .no_rollback();
          return cb(transaction_exception{ cause, *self, failure_type::FAIL }, std::nullopt);
        }
        if (expired_before_retry) {
          CB_ATTEMPT_CTX_LOG_TRACE(self->current_attempt_context_,
                                   "expired before retry, not retrying");
          return cb(transaction_operation_failed(FAIL_EXPIRY, "expired before retry")
                      .no_rollback()
                      .expired()
                      .get_final_exception(*self),
                    std::nullopt);
        }
        CB_ATTEMPT_CTX_LOG_TRACE(self->current_attempt_context_,
                                 "got retryable exception, retrying");
        return cb(std::nullopt, std::nullopt);
      }
      auto final = er.get_final_exception(*self);
      std::optional<::couchbase::transactions::transaction_result> res;
      if (!final) {
        res = self->get_transaction_result();
      }
      return cb(final, res);
    };

    if (er.should_rollback() && !self->is_closed()) {
      CB_ATTEMPT_CTX_LOG_TRACE(current_attempt_context_,
                               "got rollback-able exception, rolling back");
      return auto_rollback([self,
                            er,
                            callback = std::move(callback),
                            finish_after_rollback = std::move(finish_after_rollback)](
                             std::optional<final_error> rollback_failed) mutable {
        if (rollback_failed) {
          self->cleanup().add_attempt(self->current_attempt_context_);
          // A failed auto-rollback raises the original error without retry, or EXPIRED in place of
          // FAILED.
          auto raised = er;
          if (rollback_failed == EXPIRED && raised.to_raise() == FAILED) {
            raised.expired();
          }
          auto final = raised.get_final_exception(*self);
          assert(final);
          return callback(final, std::nullopt);
        }
        return finish_after_rollback(std::move(callback));
      });
    }
    return finish_after_rollback(std::move(callback));
  } catch (const std::exception& ex) {
    CB_ATTEMPT_CTX_LOG_ERROR(current_attempt_context_, "got runtime error \"{}\"", ex.what());
    const std::string msg = ex.what();
    return auto_rollback([self, msg, callback = std::move(callback)](
                           std::optional<final_error> rollback_failed) mutable {
      self->cleanup().add_attempt(self->current_attempt_context_);
      auto op_failed = transaction_operation_failed(FAIL_OTHER, msg);
      if (rollback_failed == EXPIRED) {
        op_failed.expired();
      }
      return callback(op_failed.get_final_exception(*self), std::nullopt);
    });
  } catch (...) {
    CB_ATTEMPT_CTX_LOG_ERROR(current_attempt_context_, "got unexpected error, rolling back");
    return auto_rollback(
      [self, callback = std::move(callback)](std::optional<final_error> rollback_failed) mutable {
        self->cleanup().add_attempt(self->current_attempt_context_);
        auto op_failed = transaction_operation_failed(FAIL_OTHER, "Unexpected error");
        if (rollback_failed == EXPIRED) {
          op_failed.expired();
        }
        return callback(op_failed.get_final_exception(*self), std::nullopt);
      });
  }
}

void
transaction_context::finalize(txn_complete_callback&& cb)
{
  auto shared_cb = std::make_shared<txn_complete_callback>(std::move(cb));
  try {
    existing_error(false);
    if (current_attempt_context_->is_done()) {
      cleanup().add_attempt(current_attempt_context_);
      if (auto fn = std::exchange(*shared_cb, nullptr)) {
        return fn(std::nullopt, get_transaction_result());
      }
      return;
    }
    commit([self = shared_from_this(), shared_cb](const std::exception_ptr& err) {
      auto fn = std::exchange(*shared_cb, nullptr);
      if (!fn) {
        return;
      }
      if (err) {
        return self->handle_error(err, std::move(fn));
      }
      self->cleanup().add_attempt(self->current_attempt_context_);
      fn(std::nullopt, self->get_transaction_result());
    });
  } catch (...) {
    if (auto fn = std::exchange(*shared_cb, nullptr)) {
      return handle_error(std::current_exception(), std::move(fn));
    }
  }
}

void
transaction_context::current_attempt_state(attempt_state s)
{
  const std::scoped_lock<std::mutex> lock(mutex_);
  if (attempts_.empty()) {
    throw std::runtime_error("transaction_context has no attempts yet");
  }
  attempts_.back().state = s;
}

auto
transaction_context::cluster_ref() const -> const core::cluster&
{
  return cluster_;
}

auto
transaction_context::shutdown_registry_ptr() const -> const std::shared_ptr<shutdown_registry>&
{
  return shutdown_registry_;
}

auto
transaction_context::is_closed() const -> bool
{
  return cluster_.is_closed() || (shutdown_registry_ && shutdown_registry_->is_closed());
}

auto
transaction_context::config() const -> const couchbase::transactions::transactions_config::built&
{
  return config_;
}

auto
transaction_context::cleanup() -> transactions_cleanup&
{
  return *cleanup_;
}

auto
transaction_context::start_time_client() const -> std::chrono::time_point<std::chrono::steady_clock>
{
  return start_time_client_;
}

auto
transaction_context::atr_id() const -> const std::string&
{
  return atr_id_;
}

void
transaction_context::atr_id(const std::string& id)
{
  atr_id_ = id;
}

auto
transaction_context::atr_collection() const -> const std::string&
{
  return atr_collection_;
}

void
transaction_context::atr_collection(const std::string& coll)
{
  atr_collection_ = coll;
}

auto
transaction_context::get_transaction_result() const -> ::couchbase::transactions::transaction_result
{
  const std::scoped_lock<std::mutex> lock(mutex_);
  const bool unstaging_complete =
    !attempts_.empty() && attempts_.back().state == attempt_state::COMPLETED;
  return couchbase::transactions::transaction_result{ transaction_id_, unstaging_complete };
}

void
transaction_context::new_attempt_context()
{
  auto barrier = std::make_shared<std::promise<void>>();
  auto f = barrier->get_future();
  new_attempt_context([barrier](const std::exception_ptr& err) {
    if (err) {
      return barrier->set_exception(err);
    }
    return barrier->set_value();
  });
  f.get();
}

auto
transaction_context::current_attempt() const -> const transaction_attempt&
{
  const std::scoped_lock<std::mutex> lock(mutex_);
  if (attempts_.empty()) {
    throw std::runtime_error("transaction context has no attempts yet");
  }
  return attempts_.back();
}

auto
transaction_context::num_attempts() const -> std::size_t
{
  const std::scoped_lock<std::mutex> lock(mutex_);
  return attempts_.size();
}

auto
transaction_context::transaction_id() const -> const std::string&
{
  return transaction_id_;
}
} // namespace couchbase::core::transactions
