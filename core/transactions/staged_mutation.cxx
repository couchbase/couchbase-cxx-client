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

#include "staged_mutation.hxx"

#include "attempt_context_impl.hxx"
#include "attempt_context_testing_hooks.hxx"
#include "core/cluster.hxx"
#include "core/impl/subdoc/opcode.hxx"
#include "core/impl/subdoc/path_flags.hxx"
#include "core/logger/logger.hxx"
#include "core/operations.hxx"
#include "core/transactions/internal/logging.hxx"
#include "internal/transaction_context.hxx"
#include "internal/transaction_fields.hxx"
#include "internal/utils.hxx"
#include "result.hxx"
#include "result_fmt.hxx"

#include <asio/steady_timer.hpp>

#include <memory>

namespace couchbase::core::transactions
{
staged_mutation::staged_mutation(staged_mutation_type type,
                                 document_id doc_id,
                                 couchbase::cas cas,
                                 std::optional<codec::binary> staged_content,
                                 std::uint32_t staged_flags,
                                 std::uint32_t current_user_flags,
                                 std::optional<document_metadata> doc_metadata,
                                 std::string operation_id)
  : type_{ type }
  , doc_id_{ std::move(doc_id) }
  , cas_{ cas }
  , staged_content_{ std::move(staged_content) }
  , staged_flags_{ staged_flags }
  , current_user_flags_{ current_user_flags }
  , doc_metadata_{ std::move(doc_metadata) }
  , operation_id_{ std::move(operation_id) }
{
}

auto
staged_mutation::id() const -> const document_id&
{
  return doc_id_;
}

auto
staged_mutation::cas() const -> const couchbase::cas&
{
  return cas_;
}

auto
staged_mutation::type() const -> const staged_mutation_type&
{
  return type_;
}

auto
staged_mutation::is_staged_binary() const -> bool
{
  return codec::codec_flags::extract_common_flags(staged_flags_) ==
         codec::codec_flags::common_flags::binary;
}

auto
staged_mutation::staged_content() const -> const std::optional<codec::binary>&
{
  return staged_content_;
}

auto
staged_mutation::staged_flags() const -> std::uint32_t
{
  return staged_flags_;
}

auto
staged_mutation::current_user_flags() const -> std::uint32_t
{
  return current_user_flags_;
}

auto
staged_mutation::doc_metadata() const -> const std::optional<document_metadata>&
{
  return doc_metadata_;
}

auto
staged_mutation::operation_id() const -> const std::string&
{
  return operation_id_;
}

auto
staged_mutation::type_as_string() const -> std::string_view
{
  switch (type_) {
    case staged_mutation_type::INSERT:
      return "INSERT";
    case staged_mutation_type::REMOVE:
      return "REMOVE";
    case staged_mutation_type::REPLACE:
      return "REPLACE";
  }
  throw std::runtime_error("unknown type of staged mutation");
}

void
staged_mutation::cas(couchbase::cas cas)
{
  cas_ = cas;
}

namespace detail
{
namespace
{
auto
saturating_deadline(std::chrono::nanoseconds remaining) -> std::chrono::steady_clock::time_point
{
  const auto now = std::chrono::steady_clock::now();
  if (remaining <= std::chrono::nanoseconds::zero()) {
    return now;
  }
  const auto max_offset = std::chrono::steady_clock::time_point::max() - now;
  if (remaining >= max_offset) {
    return std::chrono::steady_clock::time_point::max();
  }
  return now + remaining;
}

class bounded_async_batch_runner : public std::enable_shared_from_this<bounded_async_batch_runner>
{
public:
  bounded_async_batch_runner(
    asio::io_context& io,
    std::size_t item_count,
    std::size_t max_parallelism,
    std::chrono::nanoseconds remaining,
    utils::movable_function<void(std::size_t, utils::movable_function<void(std::exception_ptr)>)>
      launch_item,
    utils::movable_function<std::exception_ptr()> make_timeout_error,
    utils::movable_function<void(std::exception_ptr)> callback,
    std::shared_ptr<shutdown_registry> shutdown)
    : io_{ io }
    , item_count_{ item_count }
    , max_parallelism_{ max_parallelism == 0 ? std::size_t{ 1 } : max_parallelism }
    , deadline_{ saturating_deadline(remaining) }
    , launch_item_{ std::move(launch_item) }
    , make_timeout_error_{ std::move(make_timeout_error) }
    , callback_{ std::move(callback) }
    , shutdown_{ std::move(shutdown) }
  {
  }

  void start()
  {
    if (item_count_ == 0) {
      auto cb = std::move(callback_);
      completed_ = true;
      cb({});
      return;
    }
    pump();
  }

private:
  void arm_timer()
  {
    auto timer = std::make_shared<asio::steady_timer>(io_);
    auto handle =
      arm_cancellable_wait(std::move(timer),
                           shutdown_,
                           deadline_,
                           [self = shared_from_this()](const std::error_code& ec, bool closed) {
                             if (closed) {
                               self->on_closed();
                               return;
                             }
                             if (ec == asio::error::operation_aborted) {
                               return;
                             }
                             self->on_timeout();
                           });
    bool already_completed{ false };
    {
      const std::scoped_lock lock(mutex_);
      if (completed_) {
        already_completed = true;
      } else {
        timer_handle_ = handle;
      }
    }
    if (already_completed) {
      handle.cancel();
    }
  }

  void abort_for_close_locked()
  {
    aborted_ = true;
    if (!first_error_) {
      first_error_ = detail::cluster_closed_retry_error();
    }
  }

  void on_closed()
  {
    {
      const std::scoped_lock lock(mutex_);
      if (completed_) {
        return;
      }
      abort_for_close_locked();
    }
    maybe_finish();
  }

  void on_timeout()
  {
    {
      const std::scoped_lock lock(mutex_);
      if (completed_) {
        return;
      }
      if (next_index_ < item_count_) {
        aborted_ = true;
      }
    }
    maybe_finish();
  }

  void on_item_done(std::exception_ptr err)
  {
    {
      const std::scoped_lock lock(mutex_);
      in_flight_--;
      if (err) {
        aborted_ = true;
        if (!first_error_) {
          first_error_ = std::move(err);
        }
      }
    }
    pump();
  }

  void on_launch_throw()
  {
    const std::scoped_lock lock(mutex_);
    in_flight_--;
    aborted_ = true;
  }

  void pump()
  {
    while (true) {
      std::size_t idx{ 0 };
      bool should_launch{ false };
      bool should_arm_timer{ false };
      {
        const std::scoped_lock lock(mutex_);
        if (pumping_) {
          return;
        }
        if (!aborted_ && next_index_ < item_count_ && in_flight_ < max_parallelism_) {
          if (shutdown_ && shutdown_->is_closed()) {
            abort_for_close_locked();
          } else if (timer_armed_ && std::chrono::steady_clock::now() >= deadline_) {
            aborted_ = true;
          } else {
            idx = next_index_++;
            in_flight_++;
            should_launch = true;
            pumping_ = true;
            if (!timer_armed_ && next_index_ < item_count_ && in_flight_ == max_parallelism_) {
              timer_armed_ = true;
              should_arm_timer = true;
            }
          }
        }
      }
      if (!should_launch) {
        maybe_finish();
        return;
      }
      if (should_arm_timer) {
        arm_timer();
      }
      try {
        launch_item_(idx, [self = shared_from_this()](std::exception_ptr err) mutable {
          self->on_item_done(std::move(err));
        });
      } catch (...) {
        on_launch_throw();
      }
      {
        const std::scoped_lock lock(mutex_);
        pumping_ = false;
      }
    }
  }

  void maybe_finish()
  {
    utils::movable_function<void(std::exception_ptr)> cb;
    std::exception_ptr result_err;
    cancellable_wait_handle timer_handle;
    {
      const std::scoped_lock lock(mutex_);
      if (completed_ || pumping_ || in_flight_ != 0) {
        return;
      }
      if (!aborted_ && next_index_ < item_count_) {
        return;
      }
      completed_ = true;
      timer_handle = std::exchange(timer_handle_, {});
      cb = std::move(callback_);
      if (first_error_) {
        result_err = std::move(first_error_);
      } else if (aborted_ && make_timeout_error_) {
        result_err = make_timeout_error_();
      }
    }
    timer_handle.cancel();
    if (cb) {
      cb(std::move(result_err));
    }
  }

  asio::io_context& io_;
  std::size_t item_count_;
  std::size_t max_parallelism_;
  std::chrono::steady_clock::time_point deadline_;
  utils::movable_function<void(std::size_t, utils::movable_function<void(std::exception_ptr)>)>
    launch_item_;
  utils::movable_function<std::exception_ptr()> make_timeout_error_;
  utils::movable_function<void(std::exception_ptr)> callback_;
  std::shared_ptr<shutdown_registry> shutdown_{};

  std::mutex mutex_{};
  std::size_t next_index_{ 0 };
  std::size_t in_flight_{ 0 };
  bool aborted_{ false };
  bool timer_armed_{ false };
  bool pumping_{ false };
  bool completed_{ false };
  std::exception_ptr first_error_{};
  cancellable_wait_handle timer_handle_{};
};
} // namespace

void
run_bounded_async_batch(
  asio::io_context& io,
  std::size_t item_count,
  std::size_t max_parallelism,
  std::chrono::nanoseconds remaining,
  utils::movable_function<void(std::size_t, utils::movable_function<void(std::exception_ptr)>)>
    launch_item,
  utils::movable_function<std::exception_ptr()> make_timeout_error,
  utils::movable_function<void(std::exception_ptr)> callback,
  std::shared_ptr<shutdown_registry> shutdown)
{
  auto runner = std::make_shared<bounded_async_batch_runner>(io,
                                                             item_count,
                                                             max_parallelism,
                                                             remaining,
                                                             std::move(launch_item),
                                                             std::move(make_timeout_error),
                                                             std::move(callback),
                                                             std::move(shutdown));
  runner->start();
}
} // namespace detail

auto
staged_mutation_queue::empty() -> bool
{
  const std::scoped_lock<std::mutex> lock(mutex_);
  return queue_.empty();
}

void
staged_mutation_queue::add(staged_mutation&& mutation)
{
  const std::scoped_lock<std::mutex> lock(mutex_);
  // Can only have one staged mutation per document.
  queue_.erase(std::remove_if(queue_.begin(),
                              queue_.end(),
                              [&mutation](const staged_mutation& item) {
                                return document_ids_equal(item.id(), mutation.id());
                              }),
               queue_.end());
  queue_.emplace_back(std::move(mutation));
}

void
staged_mutation_queue::extract_to(const std::string& prefix,
                                  core::operations::mutate_in_request& req)
{
  const std::scoped_lock<std::mutex> lock(mutex_);
  tao::json::value inserts = tao::json::empty_array;
  tao::json::value replaces = tao::json::empty_array;
  tao::json::value removes = tao::json::empty_array;

  for (const auto& mutation : queue_) {
    const tao::json::value doc{
      { ATR_FIELD_PER_DOC_ID, mutation.id().key() },
      { ATR_FIELD_PER_DOC_BUCKET, mutation.id().bucket() },
      { ATR_FIELD_PER_DOC_SCOPE, mutation.id().scope() },
      {
        ATR_FIELD_PER_DOC_COLLECTION,
        mutation.id().collection(),
      },
    };
    switch (mutation.type()) {
      case staged_mutation_type::INSERT:
        inserts.push_back(doc);
        break;
      case staged_mutation_type::REMOVE:
        removes.push_back(doc);
        break;
      case staged_mutation_type::REPLACE:
        replaces.push_back(doc);
        break;
    }
  }
  auto specs =
    couchbase::mutate_in_specs{
      couchbase::mutate_in_specs::upsert_raw(prefix + ATR_FIELD_DOCS_INSERTED,
                                             core::utils::json::generate_binary(inserts))
        .xattr()
        .create_path(),
      couchbase::mutate_in_specs::upsert_raw(prefix + ATR_FIELD_DOCS_REPLACED,
                                             core::utils::json::generate_binary(replaces))
        .xattr()
        .create_path(),
      couchbase::mutate_in_specs::upsert_raw(prefix + ATR_FIELD_DOCS_REMOVED,
                                             core::utils::json::generate_binary(removes))
        .xattr()
        .create_path(),
    }
      .specs();
  req.specs.insert(req.specs.end(), specs.begin(), specs.end());
}

void
staged_mutation_queue::remove_any(const core::document_id& id)
{
  const std::scoped_lock<std::mutex> lock(mutex_);
  auto new_end = std::remove_if(queue_.begin(), queue_.end(), [&id](const staged_mutation& item) {
    return document_ids_equal(item.id(), id);
  });
  queue_.erase(new_end, queue_.end());
}

auto
staged_mutation_queue::find_any(const core::document_id& id) -> staged_mutation*
{
  const std::scoped_lock<std::mutex> lock(mutex_);
  for (auto& item : queue_) {
    if (document_ids_equal(item.id(), id)) {
      return &item;
    }
  }
  return nullptr;
}

auto
staged_mutation_queue::find_replace(const core::document_id& id) -> staged_mutation*
{
  const std::scoped_lock<std::mutex> lock(mutex_);
  for (auto& item : queue_) {
    if (item.type() == staged_mutation_type::REPLACE && document_ids_equal(item.id(), id)) {
      return &item;
    }
  }
  return nullptr;
}

auto
staged_mutation_queue::find_insert(const core::document_id& id) -> staged_mutation*
{
  const std::scoped_lock<std::mutex> lock(mutex_);
  for (auto& item : queue_) {
    if (item.type() == staged_mutation_type::INSERT && document_ids_equal(item.id(), id)) {
      return &item;
    }
  }
  return nullptr;
}

auto
staged_mutation_queue::find_remove(const core::document_id& id) -> staged_mutation*
{
  const std::scoped_lock<std::mutex> lock(mutex_);
  for (auto& item : queue_) {
    if (item.type() == staged_mutation_type::REMOVE && document_ids_equal(item.id(), id)) {
      return &item;
    }
  }
  return nullptr;
}
void
staged_mutation_queue::iterate(const std::function<void(staged_mutation&)>& op)
{
  const std::scoped_lock<std::mutex> lock(mutex_);
  for (auto& item : queue_) {
    op(item);
  }
}

void
staged_mutation_queue::commit(const std::shared_ptr<attempt_context_impl>& ctx,
                              utils::movable_function<void(std::exception_ptr)> cb)
{
  CB_ATTEMPT_CTX_LOG_TRACE(ctx, "committing staged mutations...");
  // Operations are drained and blocked via wait_and_block_ops() before commit starts, so queue_
  // is not resized while unstaging runs and entries remain available for any later extract_to().
  std::size_t item_count{ 0 };
  {
    const std::scoped_lock<std::mutex> lock(mutex_);
    item_count = queue_.size();
  }

  detail::run_bounded_async_batch(
    ctx->cluster_ref().io_context(),
    item_count,
    MAX_PARALLELISM,
    ctx->overall()->remaining(),
    [this, ctx](std::size_t idx, utils::movable_function<void(std::exception_ptr)> done) {
      auto& item = queue_[idx];
      auto timer = std::make_shared<asio::steady_timer>(ctx->cluster_ref().io_context());
      auto delay = std::make_shared<async_constant_delay>(std::move(timer),
                                                          ctx->overall()->shutdown_registry_ptr());

      switch (item.type()) {
        case staged_mutation_type::REMOVE:
          remove_doc(ctx, item, std::move(delay), std::move(done));
          break;
        case staged_mutation_type::INSERT:
        case staged_mutation_type::REPLACE:
          commit_doc(ctx, item, std::move(delay), std::move(done));
          break;
      }
    },
    []() {
      return std::make_exception_ptr(transaction_operation_failed(FAIL_OTHER, "commit aborted")
                                       .no_rollback()
                                       .failed_post_commit());
    },
    std::move(cb),
    ctx->overall()->shutdown_registry_ptr());
}

void
staged_mutation_queue::rollback(const std::shared_ptr<attempt_context_impl>& ctx,
                                utils::movable_function<void(std::exception_ptr)> cb)
{
  CB_ATTEMPT_CTX_LOG_TRACE(ctx, "rolling back staged mutations...");
  std::size_t item_count{ 0 };
  {
    const std::scoped_lock<std::mutex> lock(mutex_);
    item_count = queue_.size();
  }

  detail::run_bounded_async_batch(
    ctx->cluster_ref().io_context(),
    item_count,
    MAX_PARALLELISM,
    ctx->overall()->remaining(),
    [this, ctx](std::size_t idx, utils::movable_function<void(std::exception_ptr)> done) {
      auto& item = queue_[idx];
      auto timer = std::make_shared<asio::steady_timer>(ctx->cluster_ref().io_context());
      auto delay = std::make_shared<async_exp_delay>(std::move(timer),
                                                     ctx->overall()->shutdown_registry_ptr());

      switch (item.type()) {
        case staged_mutation_type::INSERT:
          rollback_insert(ctx, item, std::move(delay), std::move(done));
          break;
        case staged_mutation_type::REMOVE:
        case staged_mutation_type::REPLACE:
          rollback_remove_or_replace(ctx, item, std::move(delay), std::move(done));
          break;
      }
    },
    []() {
      return std::make_exception_ptr(
        transaction_operation_failed(FAIL_OTHER, "rollback aborted").no_rollback());
    },
    std::move(cb),
    ctx->overall()->shutdown_registry_ptr());
}

namespace
{
auto
staged_close_error(bool post_commit) -> std::exception_ptr
{
  auto err = make_hard_failure();
  if (post_commit) {
    err.failed_post_commit();
  }
  return std::make_exception_ptr(std::move(err));
}

template<typename Fn>
void
post_staged_op(const std::shared_ptr<attempt_context_impl>& ctx,
               utils::movable_function<void(std::exception_ptr)> callback,
               bool post_commit,
               Fn&& fn)
{
  if (ctx->overall()->is_closed()) {
    callback(staged_close_error(post_commit));
    return;
  }
  post_or_abort_on_close(
    ctx->cluster_ref().io_context(),
    ctx->overall()->shutdown_registry_ptr(),
    [ctx, callback = std::move(callback), post_commit, fn = std::forward<Fn>(fn)](
      bool closed) mutable {
      if (closed || ctx->overall()->is_closed()) {
        callback(staged_close_error(post_commit));
        return;
      }
      fn(std::move(callback));
    });
}
} // namespace

void
staged_mutation_queue::rollback_insert(const std::shared_ptr<attempt_context_impl>& ctx,
                                       const staged_mutation& item,
                                       std::shared_ptr<async_exp_delay> delay,
                                       utils::movable_function<void(std::exception_ptr)> callback)
{
  CB_ATTEMPT_CTX_LOG_TRACE(
    ctx, "rolling back staged insert for {} with cas {}", item.id(), item.cas().value());

  post_staged_op(
    ctx,
    std::move(callback),
    false,
    [this, ctx, &item, delay = std::move(delay)](
      utils::movable_function<void(std::exception_ptr)> callback) mutable {
      auto handler = [this, callback = std::move(callback), ctx, &item, delay = std::move(delay)](
                       const std::optional<client_error>& e) mutable {
        if (e) {
          return handle_rollback_insert_error(
            e.value(), ctx, item, std::move(delay), std::move(callback));
        }
        return callback({});
      };

      auto ec = ctx->error_if_expired_and_not_in_overtime(STAGE_DELETE_INSERTED, item.id().key());
      if (ec) {
        return handler(client_error(*ec, "expired in rollback and not in overtime mode"));
      }

      return ctx->hooks_.before_rollback_delete_inserted(
        ctx,
        item.id().key(),
        [handler = std::move(handler), ctx, &item](std::optional<error_class> ec) mutable {
          if (ec) {
            return handler(client_error(*ec, "before_rollback_delete_insert hook threw error"));
          }
          core::operations::mutate_in_request req{ item.id() };
          req.specs =
            couchbase::mutate_in_specs{
              couchbase::mutate_in_specs::remove(TRANSACTION_INTERFACE_PREFIX_ONLY).xattr(),
            }
              .specs();
          req.access_deleted = true;
          req.cas = item.cas();
          wrap_durable_request(req, ctx->overall()->config());
          return ctx->cluster_ref().execute(
            req,
            [handler = std::move(handler), ctx, &item](
              const core::operations::mutate_in_response& resp) mutable {
              CB_ATTEMPT_CTX_LOG_TRACE(
                ctx, "mutate_in for {} with cas {}", item.id(), item.cas().value());

              auto res = result::create_from_subdoc_response(resp);
              return validate_rollback_insert_result(ctx, res, item, std::move(handler));
            });
        });
    });
}

void
staged_mutation_queue::rollback_remove_or_replace(
  const std::shared_ptr<attempt_context_impl>& ctx,
  const staged_mutation& item,
  std::shared_ptr<async_exp_delay> delay,
  utils::movable_function<void(std::exception_ptr)> callback)
{
  CB_ATTEMPT_CTX_LOG_TRACE(
    ctx, "rolling back staged remove/replace for {} with cas {}", item.id(), item.cas().value());

  post_staged_op(
    ctx,
    std::move(callback),
    false,
    [this, ctx, &item, delay = std::move(delay)](
      utils::movable_function<void(std::exception_ptr)> callback) mutable {
      auto handler = [this, callback = std::move(callback), ctx, &item, delay = std::move(delay)](
                       const std::optional<client_error>& e) mutable {
        if (e) {
          return handle_rollback_remove_or_replace_error(
            e.value(), ctx, item, std::move(delay), std::move(callback));
        }
        return callback({});
      };
      auto ec = ctx->error_if_expired_and_not_in_overtime(STAGE_ROLLBACK_DOC, item.id().key());
      if (ec) {
        return handler(
          client_error(*ec, "expired in rollback_remove_or_replace and not in expiry overtime"));
      }
      ctx->hooks_.before_doc_rolled_back(
        ctx,
        item.id().key(),
        [handler = std::move(handler), ctx, &item](std::optional<error_class> ec) mutable {
          if (ec) {
            return handler(client_error(*ec, "before_doc_rolled_back hook threw error"));
          }
          core::operations::mutate_in_request req{ item.id() };
          req.specs =
            couchbase::mutate_in_specs{
              couchbase::mutate_in_specs::remove(TRANSACTION_INTERFACE_PREFIX_ONLY).xattr(),
            }
              .specs();
          req.cas = item.cas();
          req.flags = item.current_user_flags();
          wrap_durable_request(req, ctx->overall()->config());
          return ctx->cluster_ref().execute(
            req,
            [handler = std::move(handler), ctx, &item](
              const core::operations::mutate_in_response& resp) mutable {
              auto res = result::create_from_subdoc_response(resp);
              return validate_rollback_remove_or_replace_result(ctx, res, item, std::move(handler));
            });
        });
    });
}

void
staged_mutation_queue::commit_doc(const std::shared_ptr<attempt_context_impl>& ctx,
                                  staged_mutation& item,
                                  std::shared_ptr<async_constant_delay> delay,
                                  utils::movable_function<void(std::exception_ptr)> callback,
                                  bool ambiguity_resolution_mode,
                                  bool cas_zero_mode)
{
  CB_ATTEMPT_CTX_LOG_TRACE(ctx,
                           "commit doc {}, cas_zero_mode {}, ambiguity_resolution_mode {}",
                           item.id(),
                           cas_zero_mode,
                           ambiguity_resolution_mode);

  post_staged_op(
    ctx,
    std::move(callback),
    true,
    [this, ctx, &item, delay = std::move(delay), cas_zero_mode, ambiguity_resolution_mode](
      utils::movable_function<void(std::exception_ptr)> callback) mutable {
      ctx->check_expiry_during_commit_or_rollback(
        STAGE_COMMIT_DOC, std::optional<const std::string>(item.id().key()));

      auto handler = [this, callback = std::move(callback), ctx, &item, delay = std::move(delay)](
                       const std::optional<client_error>& e,
                       bool ambiguity_resolution_mode,
                       bool cas_zero_mode) mutable {
        if (e) {
          return handle_commit_doc_error(e.value(),
                                         ctx,
                                         item,
                                         std::move(delay),
                                         ambiguity_resolution_mode,
                                         cas_zero_mode,
                                         std::move(callback));
        }
        callback({});
      };

      ctx->hooks_.before_doc_committed(
        ctx,
        item.id().key(),
        [handler = std::move(handler), ctx, &item, ambiguity_resolution_mode, cas_zero_mode](
          const std::optional<error_class> ec) mutable {
          if (ec) {
            return handler(client_error(*ec, "before_doc_committed hook threw error"),
                           ambiguity_resolution_mode,
                           cas_zero_mode);
          }
          // move staged content into doc
          CB_ATTEMPT_CTX_LOG_TRACE(ctx, "commit doc id {}, cas {}", item.id(), item.cas().value());

          if (item.type() == staged_mutation_type::INSERT && !cas_zero_mode) {
            if (item.staged_content().has_value()) {
              // We have stored the content for the staged mutation. This means that the cluster
              // does not support replace_body_with_xattr. Perform a regular KV insert.
              operations::insert_request req{ item.id(), item.staged_content().value() };
              req.flags = item.staged_flags();
              wrap_durable_request(req, ctx->overall()->config());
              return ctx->cluster_ref().execute(
                req,
                [handler = std::move(handler),
                 ctx,
                 &item,
                 ambiguity_resolution_mode,
                 cas_zero_mode](const core::operations::insert_response& resp) mutable {
                  auto res = result::create_from_mutation_response(resp);
                  return validate_commit_doc_result(
                    ctx,
                    res,
                    item,
                    [ambiguity_resolution_mode, cas_zero_mode, handler = std::move(handler)](
                      const auto& e) mutable {
                      if (e) {
                        return handler(e, ambiguity_resolution_mode, cas_zero_mode);
                      }
                      // Commit successful
                      return handler({}, {}, {});
                    });
                });
            }

            // We have not stored the content for the staged mutation. This means that the cluster
            // supports replace_body_with_xattr.
            operations::mutate_in_request req{ item.id() };
            req.specs = {
              impl::subdoc::command{
                impl::subdoc::opcode::replace_body_with_xattr,
                !item.is_staged_binary() ? STAGED_DATA : STAGED_BINARY_DATA,
                {},
                impl::subdoc::build_mutate_in_path_flags(
                  true, false, false, item.is_staged_binary()),
              },
              impl::subdoc::command{
                impl::subdoc::opcode::remove,
                TRANSACTION_INTERFACE_PREFIX_ONLY,
                {},
                impl::subdoc::build_mutate_in_path_flags(true, false, false, false),
              },
            };
            req.cas = couchbase::cas{ item.cas() };
            req.access_deleted = true;
            req.revive_document = true;
            req.flags = item.staged_flags();
            wrap_durable_request(req, ctx->overall()->config());

            return ctx->cluster_ref().execute(
              req,
              [handler = std::move(handler), ctx, &item, ambiguity_resolution_mode, cas_zero_mode](
                const operations::mutate_in_response& resp) mutable {
                auto res = result::create_from_mutation_response(resp);
                return validate_commit_doc_result(
                  ctx,
                  res,
                  item,
                  [ambiguity_resolution_mode, cas_zero_mode, handler = std::move(handler)](
                    const auto& e) mutable {
                    if (e) {
                      return handler(e, ambiguity_resolution_mode, cas_zero_mode);
                    }
                    // Commit successful
                    return handler({}, {}, {});
                  });
              });
          }

          if (item.staged_content().has_value()) {
            // We have stored the content for the staged mutation. This means that the cluster does
            // not support replace_body_with_xattr.
            operations::mutate_in_request req{ item.id() };
            req.specs =
              couchbase::mutate_in_specs{
                // TODO(SA): upsert null to "txn" to match Java implementation
                //
                // from CoreTransactionAttemptContext.java:
                // > Upsert this field to better handle illegal doc mutation.
                // > E.g. run shadowDocSameTxnKVInsert without this, fails
                // > at this point as path has been removed. Could also handle
                // > with a spec change to handle that.
                couchbase::mutate_in_specs::remove(TRANSACTION_INTERFACE_PREFIX_ONLY).xattr(),
                // subdoc::opcode::set_doc used in replace w/ empty path
                couchbase::mutate_in_specs::replace_raw("", item.staged_content().value()),
              }
                .specs();
            req.store_semantics = couchbase::store_semantics::replace;
            req.cas = couchbase::cas(cas_zero_mode ? 0 : item.cas().value());
            req.flags = item.staged_flags();
            wrap_durable_request(req, ctx->overall()->config());
            return ctx->cluster_ref().execute(
              req,
              [handler = std::move(handler), ctx, &item, ambiguity_resolution_mode, cas_zero_mode](
                const core::operations::mutate_in_response& resp) mutable {
                auto res = result::create_from_subdoc_response(resp);
                return validate_commit_doc_result(
                  ctx,
                  res,
                  item,
                  [ambiguity_resolution_mode, cas_zero_mode, handler = std::move(handler)](
                    const auto& e) mutable {
                    if (e) {
                      return handler(e, ambiguity_resolution_mode, cas_zero_mode);
                    }
                    // Commit successful
                    return handler({}, {}, {});
                  });
              });
          }

          // We have not stored the content for the staged mutation. This means that the cluster
          // supports replace_body_with_xattr.
          operations::mutate_in_request req{ item.id() };
          req.specs = {
            impl::subdoc::command{
              impl::subdoc::opcode::replace_body_with_xattr,
              !item.is_staged_binary() ? STAGED_DATA : STAGED_BINARY_DATA,
              {},
              impl::subdoc::build_mutate_in_path_flags(true, false, false, item.is_staged_binary()),
            },
            impl::subdoc::command{
              impl::subdoc::opcode::remove,
              TRANSACTION_INTERFACE_PREFIX_ONLY,
              {},
              impl::subdoc::build_mutate_in_path_flags(true, false, false, false),
            },
          };
          if (!cas_zero_mode) {
            req.cas = item.cas();
          }
          req.flags = item.staged_flags();
          wrap_durable_request(req, ctx->overall()->config());

          return ctx->cluster_ref().execute(
            req,
            [handler = std::move(handler), ctx, &item, ambiguity_resolution_mode, cas_zero_mode](
              const operations::mutate_in_response& resp) mutable {
              auto res = result::create_from_mutation_response(resp);
              return validate_commit_doc_result(
                ctx,
                res,
                item,
                [ambiguity_resolution_mode, cas_zero_mode, handler = std::move(handler)](
                  const auto& e) mutable {
                  if (e) {
                    return handler(e, ambiguity_resolution_mode, cas_zero_mode);
                  }
                  // Commit successful
                  return handler({}, {}, {});
                });
            });
        });
    });
}

void
staged_mutation_queue::remove_doc(const std::shared_ptr<attempt_context_impl>& ctx,
                                  const staged_mutation& item,
                                  std::shared_ptr<async_constant_delay> delay,
                                  utils::movable_function<void(std::exception_ptr)> callback)
{
  CB_ATTEMPT_CTX_LOG_TRACE(ctx, "remove doc {}", item.id());

  post_staged_op(
    ctx,
    std::move(callback),
    true,
    [this, ctx, &item, delay = std::move(delay)](
      utils::movable_function<void(std::exception_ptr)> callback) mutable {
      auto handler = [this, ctx, &item, delay = std::move(delay), callback = std::move(callback)](
                       const std::optional<client_error>& e) mutable {
        if (e) {
          return handle_remove_doc_error(
            e.value(), ctx, item, std::move(delay), std::move(callback));
        }
        return callback({});
      };

      ctx->check_expiry_during_commit_or_rollback(
        STAGE_REMOVE_DOC, std::optional<const std::string>(item.id().key()));
      return ctx->hooks_.before_doc_removed(
        ctx, item.id().key(), [ctx, &item, handler = std::move(handler)](auto ec) mutable {
          if (ec) {
            return handler(client_error(*ec, "before_doc_removed hook threw error"));
          }
          core::operations::remove_request req{ item.id() };
          wrap_durable_request(req, ctx->overall()->config());
          return ctx->cluster_ref().execute(
            req,
            [handler = std::move(handler), ctx, &item](
              const core::operations::remove_response& resp) mutable {
              auto res = result::create_from_mutation_response(resp);
              return validate_remove_doc_result(ctx, res, item, std::move(handler));
            });
        });
    });
}

void
staged_mutation_queue::validate_commit_doc_result(const std::shared_ptr<attempt_context_impl>& ctx,
                                                  result& res,
                                                  staged_mutation& item,
                                                  client_error_handler&& handler)
{
  try {
    validate_operation_result(res, true, ctx->overall()->is_closed());
  } catch (const client_error& e) {
    return handler(e);
  }
  CB_ATTEMPT_CTX_LOG_TRACE(ctx, "commit doc result {}", res);
  // TODO(SA): mutation tokens
  const auto key = item.id().key();
  ctx->hooks_.after_doc_committed_before_saving_cas(
    ctx, key, [ctx, res, key, &item, handler = std::move(handler)](auto ec) mutable {
      if (ec) {
        return handler(client_error(*ec, "after_doc_committed_before_saving_cas threw error"));
      }
      item.cas(couchbase::cas{ res.cas });
      return ctx->hooks_.after_doc_committed(
        ctx, key, [handler = std::move(handler)](auto ec) mutable {
          if (ec) {
            return handler(client_error(*ec, "after_doc_committed threw error"));
          }
          return handler({});
        });
    });
}

void
staged_mutation_queue::validate_remove_doc_result(const std::shared_ptr<attempt_context_impl>& ctx,
                                                  result& res,
                                                  const staged_mutation& item,
                                                  client_error_handler&& handler)
{
  try {
    validate_operation_result(res, true, ctx->overall()->is_closed());
  } catch (const client_error& e) {
    return handler(e);
  }
  CB_ATTEMPT_CTX_LOG_TRACE(ctx, "remove doc result {}", res);
  return ctx->hooks_.after_doc_removed_pre_retry(
    ctx, item.id().key(), [handler = std::move(handler)](auto ec) {
      if (ec) {
        return handler(client_error(*ec, "after_doc_removed_pre_retry threw error"));
      }
      return handler({});
    });
}

void
staged_mutation_queue::validate_rollback_insert_result(
  const std::shared_ptr<attempt_context_impl>& ctx,
  result& res,
  const staged_mutation& item,
  client_error_handler&& handler)
{
  try {
    validate_operation_result(res, true, ctx->overall()->is_closed());
  } catch (const client_error& e) {
    return handler(e);
  }
  CB_ATTEMPT_CTX_LOG_TRACE(ctx, "rollback insert result {}", res);
  return ctx->hooks_.after_rollback_delete_inserted(
    ctx, item.id().key(), [handler = std::move(handler)](auto ec) {
      if (ec) {
        return handler(client_error(*ec, "after_rollback_delete_insert hook threw error"));
      }
      return handler({});
    });
}

void
staged_mutation_queue::validate_rollback_remove_or_replace_result(
  const std::shared_ptr<attempt_context_impl>& ctx,
  result& res,
  const staged_mutation& item,
  client_error_handler&& handler)
{
  try {
    validate_operation_result(res, true, ctx->overall()->is_closed());
  } catch (const client_error& e) {
    return handler(e);
  }
  CB_ATTEMPT_CTX_LOG_TRACE(ctx, "rollback remove or replace result {}", res);
  return ctx->hooks_.after_rollback_replace_or_remove(
    ctx, item.id().key(), [handler = std::move(handler)](auto ec) {
      if (ec) {
        return handler(client_error(*ec, "after_rollback_replace_or_remove hook threw error"));
      }
      return handler({});
    });
}

void
staged_mutation_queue::handle_commit_doc_error(
  const client_error& e,
  const std::shared_ptr<attempt_context_impl>& ctx,
  staged_mutation& item,
  std::shared_ptr<async_constant_delay> delay,
  bool ambiguity_resolution_mode,
  bool cas_zero_mode,
  utils::movable_function<void(std::exception_ptr)> callback)
{
  const error_class ec = e.ec();
  try {
    if (ec == FAIL_HARD) {
      throw make_hard_failure(e.what()).failed_post_commit();
    }
    if (ctx->expiry_overtime_mode_.load()) {
      CB_ATTEMPT_CTX_LOG_TRACE(
        ctx, "commit_doc for {} error while in overtime mode {}", item.id(), e.what());
      throw transaction_operation_failed(FAIL_EXPIRY, "expired during commit")
        .no_rollback()
        .failed_post_commit();
    }
    CB_ATTEMPT_CTX_LOG_TRACE(ctx, "commit_doc for {} error {}", item.id(), e.what());
    switch (ec) {
      case FAIL_AMBIGUOUS:
        ambiguity_resolution_mode = true;
        throw retry_operation("FAIL_AMBIGUOUS in commit_doc");
      case FAIL_CAS_MISMATCH:
        if (ambiguity_resolution_mode) {
          throw transaction_operation_failed(ec, e.what()).no_rollback().failed_post_commit();
        }
        cas_zero_mode = true;
        throw retry_operation("FAIL_CAS_MISMATCH in commit_doc");
      case FAIL_DOC_ALREADY_EXISTS:
        if (ambiguity_resolution_mode) {
          throw transaction_operation_failed(ec, e.what()).no_rollback().failed_post_commit();
        }
        ambiguity_resolution_mode = true;
        cas_zero_mode = true;
        throw retry_operation("FAIL_DOC_ALREADY_EXISTS in commit_doc");
      default:
        throw transaction_operation_failed(ec, e.what()).no_rollback().failed_post_commit();
    }
  } catch (const retry_operation&) {
    (*delay)([this,
              callback = std::move(callback),
              ctx,
              &item,
              delay,
              ambiguity_resolution_mode,
              cas_zero_mode](const std::exception_ptr& exc) mutable {
      if (exc) {
        callback(exc);
        return;
      }
      CB_ATTEMPT_CTX_LOG_TRACE(ctx, "retrying commit_doc");
      commit_doc(
        ctx, item, std::move(delay), std::move(callback), ambiguity_resolution_mode, cas_zero_mode);
    });
  } catch (const transaction_operation_failed&) {
    callback(std::current_exception());
  }
}

void
staged_mutation_queue::handle_remove_doc_error(
  const client_error& e,
  const std::shared_ptr<attempt_context_impl>& ctx,
  const staged_mutation& item,
  std::shared_ptr<async_constant_delay> delay,
  utils::movable_function<void(std::exception_ptr)> callback)
{
  try {
    const auto ec = e.ec();
    if (ctx->expiry_overtime_mode_.load()) {
      CB_ATTEMPT_CTX_LOG_TRACE(
        ctx, "remove_doc for {} error while in overtime mode {}", item.id(), e.what());
      throw transaction_operation_failed(ec, e.what()).no_rollback().failed_post_commit();
    }
    CB_ATTEMPT_CTX_LOG_TRACE(ctx, "remove_doc for {} error {}", item.id(), e.what());
    switch (ec) {
      case FAIL_AMBIGUOUS:
        throw retry_operation("remove_doc got FAIL_AMBIGUOUS");
      default:
        throw transaction_operation_failed(ec, e.what()).no_rollback().failed_post_commit();
    }
  } catch (const retry_operation&) {
    (*delay)([this, callback = std::move(callback), ctx, &item, delay](
               const std::exception_ptr& exc) mutable {
      if (exc) {
        callback(exc);
        return;
      }
      CB_ATTEMPT_CTX_LOG_TRACE(ctx, "retrying remove_doc");
      remove_doc(ctx, item, std::move(delay), std::move(callback));
    });
  } catch (const transaction_operation_failed&) {
    callback(std::current_exception());
  }
}

void
staged_mutation_queue::handle_rollback_insert_error(
  const client_error& e,
  const std::shared_ptr<attempt_context_impl>& ctx,
  const staged_mutation& item,
  std::shared_ptr<async_exp_delay> delay,
  utils::movable_function<void(std::exception_ptr)> callback)
{
  try {
    if (e.ec() == FAIL_HARD) {
      throw make_hard_failure(e.what());
    }
    if (ctx->expiry_overtime_mode_.load()) {
      CB_ATTEMPT_CTX_LOG_TRACE(
        ctx, "rollback_insert for {} error while in overtime mode {}", item.id(), e.what());
      throw transaction_operation_failed(
        FAIL_EXPIRY, std::string("expired while rolling back insert with {} ") + e.what())
        .no_rollback()
        .expired();
    }
    CB_ATTEMPT_CTX_LOG_TRACE(ctx, "rollback_insert for {} error {}", item.id(), e.what());
    switch (const auto ec = e.ec(); ec) {
      case FAIL_CAS_MISMATCH:
        throw transaction_operation_failed(ec, e.what()).no_rollback();
      case FAIL_EXPIRY:
        ctx->expiry_overtime_mode_ = true;
        CB_ATTEMPT_CTX_LOG_TRACE(ctx, "rollback_insert in expiry overtime mode, retrying...");
        throw retry_operation("retry rollback_insert");
      case FAIL_DOC_NOT_FOUND:
      case FAIL_PATH_NOT_FOUND:
        // already cleaned up?
        callback({});
        return;
      default:
        throw retry_operation("retry rollback insert");
    }
  } catch (const retry_operation&) {
    (*delay)([this, callback = std::move(callback), ctx, &item, delay](
               const std::exception_ptr& exc) mutable {
      if (exc) {
        callback(exc);
        return;
      }
      CB_ATTEMPT_CTX_LOG_TRACE(ctx, "retrying rollback_insert");
      rollback_insert(ctx, item, std::move(delay), std::move(callback));
    });
  } catch (const transaction_operation_failed&) {
    callback(std::current_exception());
  }
}

void
staged_mutation_queue::handle_rollback_remove_or_replace_error(
  const client_error& e,
  const std::shared_ptr<attempt_context_impl>& ctx,
  const staged_mutation& item,
  std::shared_ptr<async_exp_delay> delay,
  utils::movable_function<void(std::exception_ptr)> callback)
{
  try {
    if (e.ec() == FAIL_HARD) {
      throw make_hard_failure(e.what());
    }
    if (ctx->expiry_overtime_mode_.load()) {
      CB_ATTEMPT_CTX_LOG_TRACE(
        ctx,
        "rollback_remove_or_replace_error for {} error while in overtime mode {}",
        item.id(),
        e.what());
      throw transaction_operation_failed(FAIL_EXPIRY,
                                         std::string("expired while handling ") + e.what())
        .no_rollback();
    }
    CB_ATTEMPT_CTX_LOG_TRACE(
      ctx, "rollback_remove_or_replace_error for {} error {}", item.id(), e.what());
    switch (const auto ec = e.ec(); ec) {
      case FAIL_DOC_NOT_FOUND:
      case FAIL_CAS_MISMATCH:
        throw transaction_operation_failed(ec, e.what()).no_rollback();
      case FAIL_EXPIRY:
        ctx->expiry_overtime_mode_ = true;
        CB_ATTEMPT_CTX_LOG_TRACE(ctx, "setting expiry overtime mode in {}", STAGE_ROLLBACK_DOC);
        throw retry_operation("retry rollback_remove_or_replace");
      case FAIL_PATH_NOT_FOUND:
        // already cleaned up?
        callback({});
        return;
      default:
        throw retry_operation("retry rollback_remove_or_replace");
    }
  } catch (const retry_operation&) {
    (*delay)([this, callback = std::move(callback), ctx, &item, delay](
               const std::exception_ptr& exc) mutable {
      if (exc) {
        callback(exc);
        return;
      }
      CB_ATTEMPT_CTX_LOG_TRACE(ctx, "retrying rollback_remove_or_replace");
      rollback_remove_or_replace(ctx, item, std::move(delay), std::move(callback));
    });
  } catch (const transaction_operation_failed&) {
    callback(std::current_exception());
  }
}
} // namespace couchbase::core::transactions
