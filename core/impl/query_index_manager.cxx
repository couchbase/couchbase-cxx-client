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

#include "core/cluster.hxx"

#include "core/impl/error.hxx"
#include "core/impl/observability_recorder.hxx"
#include "core/impl/watch_query_indexes.hxx"
#include "core/logger/logger.hxx"
#include "core/operations/management/query_index_build_deferred.hxx"
#include "core/operations/management/query_index_create.hxx"
#include "core/operations/management/query_index_drop.hxx"
#include "core/operations/management/query_index_get_all.hxx"
#include "core/operations/management/query_index_wait_for_online.hxx"
#include "core/tracing/constants.hxx"

#include <couchbase/collection_query_index_manager.hxx>
#include <couchbase/query_index_manager.hxx>

#include <asio/post.hpp>
#include <asio/steady_timer.hpp>

#include <algorithm>
#include <mutex>
#include <utility>

#include "couchbase/bucket.hxx"

namespace couchbase
{
namespace
{
[[nodiscard]] auto
create_query_suboperation_observability_recorder(
  const std::string& bucket_name,
  const std::string& scope_name,
  const std::string& collection_name,
  const std::unique_ptr<core::impl::observability_recorder>& parent_recorder)
  -> std::unique_ptr<core::impl::observability_recorder>
{
  auto rec = parent_recorder->record_tracing_suboperation(core::tracing::operation::query);
  rec->with_service(core::tracing::service::query);
  if (!collection_name.empty()) {
    rec->with_bucket_name(bucket_name);
    rec->with_scope_name(scope_name);
  }
  return rec;
}

[[nodiscard]] auto
create_watch_observability_recorder(const core::cluster& core,
                                    const std::string& bucket_name,
                                    const std::string& scope_name,
                                    const std::string& collection_name,
                                    const std::shared_ptr<tracing::request_span>& parent_span)
  -> std::unique_ptr<core::impl::observability_recorder>
{
  auto rec = core::impl::observability_recorder::create(
    core::tracing::operation::mgr_query_watch_indexes, parent_span, core.tracer(), core.meter());
  rec->with_service(core::tracing::service::query);
  rec->with_bucket_name(bucket_name);
  if (!collection_name.empty()) {
    rec->with_scope_name(scope_name);
    rec->with_collection_name(collection_name);
  }
  return rec;
}

class watch_context_base
{
public:
  watch_context_base(couchbase::core::cluster core,
                     std::string bucket_name,
                     std::string scope_name,
                     std::string collection_name,
                     std::chrono::milliseconds timeout,
                     std::unique_ptr<core::impl::observability_recorder> observability_recorder,
                     watch_query_indexes_handler&& handler)
    : core_(std::move(core))
    , bucket_name_(std::move(bucket_name))
    , scope_name_(std::move(scope_name))
    , collection_name_(std::move(collection_name))
    , handler_(std::move(handler))
    , observability_recorder_(std::move(observability_recorder))
    , timeout_(timeout)
  {
  }

  watch_context_base(const watch_context_base&) = delete;
  watch_context_base(watch_context_base&&) = delete;
  auto operator=(const watch_context_base&) -> watch_context_base& = delete;
  auto operator=(watch_context_base&&) -> watch_context_base& = delete;

  virtual ~watch_context_base()
  {
    // Fail closed if the io_context is torn down while a continuation is still queued. By the time
    // the destructor runs, the last shared_ptr is gone, so no other thread can run finish().
    if (!finished_) {
      try {
        observability_recorder_->finish(errc::network::cluster_closed);
      } catch (...) { // NOLINT(bugprone-empty-catch)
      }
      if (handler_) {
        auto handler = std::move(handler_);
        try {
          handler(couchbase::error{ errc::network::cluster_closed });
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
      }
    }
  }

  virtual void execute() = 0;

protected:
  void start_with_close_hook(const std::weak_ptr<watch_context_base>& weak_for_close,
                             std::shared_ptr<watch_context_base> self)
  {
    // Register a close hook before posting work: close() runs hooks synchronously before its
    // handler (which may stop the io_context), cancelling timers and delivering cluster_closed.
    // An already-closed cluster completes inline so a caller on a stopped io_context never hangs.
    if (!core_.add_close_hook(weak_for_close, [weak_for_close]() {
          if (auto locked = weak_for_close.lock(); locked) {
            locked->on_cluster_closed();
          }
        })) {
      on_cluster_closed();
      return;
    }
    asio::post(core_.io_context(), [ctx = std::move(self)]() {
      ctx->execute();
    });
  }

  virtual void on_cluster_closed()
  {
    finish(errc::network::cluster_closed);
  }

  virtual void on_finish_locked()
  {
  }

  [[nodiscard]] auto is_finished() const -> bool
  {
    const std::scoped_lock lock(mutex_);
    return finished_;
  }

  void finish(std::error_code ec, std::optional<std::size_t> retry_attempts = {})
  {
    core::error_context::http ctx{};
    ctx.ec = ec;
    finish(std::move(ctx), retry_attempts);
  }

  void finish(core::error_context::http ctx, std::optional<std::size_t> retry_attempts = {})
  {
    watch_query_indexes_handler handler{};
    {
      const std::scoped_lock lock(mutex_);
      if (finished_) {
        return;
      }
      finished_ = true;
      on_finish_locked();
      handler = std::move(handler_);
    }
    if (retry_attempts.has_value()) {
      ctx.retry_attempts = retry_attempts.value();
    }
    try {
      if (retry_attempts.has_value()) {
        observability_recorder_->finish(retry_attempts.value(), ctx.ec);
      } else {
        observability_recorder_->finish(ctx.ec);
      }
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }
    if (handler) {
      handler(core::impl::make_error(ctx));
    }
  }

  [[nodiscard]] auto remaining() const -> std::chrono::milliseconds
  {
    return timeout_ - std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - start_time_);
  }

  [[nodiscard]] auto create_suboperation_recorder(const std::string& subop_name,
                                                  bool tracing_only = false) const
    -> std::unique_ptr<core::impl::observability_recorder>
  {
    auto rec = tracing_only ? observability_recorder_->record_tracing_suboperation(subop_name)
                            : observability_recorder_->record_suboperation(subop_name);
    rec->with_service(core::tracing::service::query);
    rec->with_bucket_name(bucket_name_);
    if (!collection_name_.empty()) {
      rec->with_scope_name(scope_name_);
      rec->with_collection_name(collection_name_);
    }
    return rec;
  }

  couchbase::core::cluster core_;
  std::string bucket_name_;
  std::string scope_name_;
  std::string collection_name_;
  watch_query_indexes_handler handler_;
  std::unique_ptr<core::impl::observability_recorder> observability_recorder_;
  mutable std::mutex mutex_{};
  bool finished_{ false };
  std::chrono::steady_clock::time_point start_time_{ std::chrono::steady_clock::now() };
  std::chrono::milliseconds timeout_;
  std::size_t attempts_{ 0 };
};

class classic_watch_context final
  : public watch_context_base
  , public std::enable_shared_from_this<classic_watch_context>
{
public:
  classic_watch_context(couchbase::core::cluster core,
                        std::string bucket_name,
                        std::string scope_name,
                        std::string collection_name,
                        std::vector<std::string> index_names,
                        couchbase::watch_query_indexes_options::built options,
                        std::chrono::milliseconds timeout,
                        std::unique_ptr<core::impl::observability_recorder> observability_recorder,
                        watch_query_indexes_handler&& handler)
    : watch_context_base(std::move(core),
                         std::move(bucket_name),
                         std::move(scope_name),
                         std::move(collection_name),
                         timeout,
                         std::move(observability_recorder),
                         std::move(handler))
    , index_names_(std::move(index_names))
    , options_(std::move(options))
  {
  }

  void start()
  {
    start_with_close_hook(weak_from_this(), shared_from_this());
  }

  void execute() override
  {
    if (is_finished()) {
      return;
    }
    if (core_.is_closed()) {
      finish(errc::network::cluster_closed);
      return;
    }
    const auto left = remaining();
    if (left <= std::chrono::milliseconds::zero()) {
      finish(couchbase::errc::common::ambiguous_timeout);
      return;
    }

    auto get_all_obs_rec =
      create_suboperation_recorder(core::tracing::operation::mgr_query_get_all_indexes);
    auto query_obs_rec = create_query_suboperation_observability_recorder(
      bucket_name_, scope_name_, collection_name_, get_all_obs_rec);
    core::operations::management::query_index_get_all_request get_all_request{
      bucket_name_, scope_name_, collection_name_, {}, {}, left, query_obs_rec->operation_span(),
    };
    return core_.execute(std::move(get_all_request),
                         [ctx = shared_from_this(),
                          get_all_obs_rec = std::move(get_all_obs_rec),
                          query_obs_rec = std::move(query_obs_rec)](auto resp) {
                           query_obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
                           get_all_obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
                           if (ctx->is_finished()) {
                             return;
                           }
                           if (ctx->check(resp)) {
                             ctx->finish(std::move(resp.ctx));
                           } else {
                             ctx->poll(std::move(resp.ctx));
                           }
                         });
  }

protected:
  void on_finish_locked() override
  {
    timer_.cancel();
  }

private:
  auto check(couchbase::core::operations::management::query_index_get_all_response& resp) -> bool
  {
    if (resp.ctx.ec == couchbase::errc::network::cluster_closed ||
        (resp.ctx.ec && core_.is_closed())) {
      resp.ctx.ec = couchbase::errc::network::cluster_closed;
      return true;
    }
    if (resp.ctx.ec == couchbase::errc::common::ambiguous_timeout ||
        resp.ctx.ec == couchbase::errc::common::unambiguous_timeout) {
      return false;
    }
    if (resp.ctx.ec) {
      return true;
    }
    bool complete = true;

    for (const auto& name : index_names_) {
      const auto it = std::find_if(resp.indexes.begin(),
                                   resp.indexes.end(),
                                   [&](const couchbase::management::query_index& index) {
                                     return index.name == name;
                                   });
      if (it == resp.indexes.end()) {
        resp.ctx.ec = couchbase::errc::common::index_not_found;
        return true;
      }
      complete &= it->state == "online";
    }
    if (options_.watch_primary) {
      const auto it = std::find_if(resp.indexes.begin(),
                                   resp.indexes.end(),
                                   [&](const couchbase::management::query_index& index) {
                                     return index.is_primary;
                                   });
      complete &= it != resp.indexes.end() && it->state == "online";
    }
    return complete;
  }

  void poll(core::error_context::http ctx)
  {
    if (core_.is_closed()) {
      ctx.ec = couchbase::errc::network::cluster_closed;
      finish(std::move(ctx));
      return;
    }
    const auto left = remaining();
    if (left <= std::chrono::milliseconds::zero()) {
      ctx.ec = couchbase::errc::common::ambiguous_timeout;
      finish(std::move(ctx));
      return;
    }
    const auto delay =
      std::max(std::chrono::milliseconds::zero(), std::min(options_.polling_interval, left));
    const std::scoped_lock lock(mutex_);
    if (finished_) {
      return;
    }
    timer_.expires_after(delay);
    timer_.async_wait([ctx = shared_from_this()](asio::error_code ec) {
      if (ec) {
        return;
      }
      ctx->execute();
    });
  }

  std::vector<std::string> index_names_;
  couchbase::watch_query_indexes_options::built options_;
  asio::steady_timer timer_{ core_.io_context() };
};

class protostellar_watch_context final
  : public watch_context_base
  , public std::enable_shared_from_this<protostellar_watch_context>
{
public:
  protostellar_watch_context(
    couchbase::core::cluster core,
    std::string bucket_name,
    std::string scope_name,
    std::string collection_name,
    std::vector<std::string> index_names,
    bool watch_primary,
    std::chrono::milliseconds timeout,
    std::unique_ptr<core::impl::observability_recorder> observability_recorder,
    watch_query_indexes_handler&& handler)
    : watch_context_base(std::move(core),
                         std::move(bucket_name),
                         std::move(scope_name),
                         std::move(collection_name),
                         timeout,
                         std::move(observability_recorder),
                         std::move(handler))
  {
    targets_.reserve(index_names.size() + (watch_primary ? 1U : 0U));
    for (auto& name : index_names) {
      if (std::find(targets_.begin(), targets_.end(), name) == targets_.end()) {
        targets_.push_back(std::move(name));
      }
    }
    if (watch_primary &&
        std::find(targets_.begin(), targets_.end(), "#primary") == targets_.end()) {
      targets_.emplace_back("#primary");
    }
  }

  void start()
  {
    start_with_close_hook(weak_from_this(), shared_from_this());
  }

  void execute() override
  {
    wait_next(0);
  }

private:
  void wait_next(std::size_t index)
  {
    if (is_finished()) {
      return;
    }
    if (core_.is_closed()) {
      finish(errc::network::cluster_closed, attempts_);
      return;
    }
    if (index >= targets_.size()) {
      core::error_context::http ctx{};
      finish(std::move(ctx), attempts_);
      return;
    }
    const auto budget = remaining();
    if (budget <= std::chrono::milliseconds::zero()) {
      finish(errc::common::unambiguous_timeout, attempts_);
      return;
    }
    auto wait_obs_rec = create_suboperation_recorder(
      core::tracing::operation::mgr_query_wait_for_index_online, /* tracing_only = */ true);
    core::operations::management::query_index_wait_for_online_request request{
      bucket_name_,
      scope_name_,
      collection_name_,
      targets_[index],
      {},
      budget,
      wait_obs_rec->operation_span(),
    };
    core_.execute(
      std::move(request),
      [ctx = shared_from_this(), index, wait_obs_rec = std::move(wait_obs_rec)](
        core::operations::management::query_index_wait_for_online_response resp) mutable {
        wait_obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
        ctx->attempts_ += resp.ctx.retry_attempts;
        if (ctx->is_finished()) {
          return;
        }
        if (resp.ctx.ec == errc::network::cluster_closed ||
            (resp.ctx.ec && ctx->core_.is_closed())) {
          resp.ctx.ec = errc::network::cluster_closed;
          ctx->finish(std::move(resp.ctx), ctx->attempts_);
          return;
        }
        if (resp.ctx.ec) {
          ctx->finish(std::move(resp.ctx), ctx->attempts_);
          return;
        }
        ctx->wait_next(index + 1);
      });
  }

  std::vector<std::string> targets_{};
};

} // namespace

namespace core::impl
{
void
watch_query_indexes(core::cluster core,
                    std::string bucket_name,
                    std::string scope_name,
                    std::string collection_name,
                    std::vector<std::string> index_names,
                    watch_query_indexes_options::built options,
                    watch_query_indexes_handler&& handler)
{
  auto top_obs_rec = create_watch_observability_recorder(
    core, bucket_name, scope_name, collection_name, options.parent_span);
  const auto [origin_ec, origin] = core.origin();
  if (origin_ec) {
    top_obs_rec->finish(origin_ec);
    return handler(couchbase::error{ origin_ec });
  }
  const auto timeout = options.timeout.value_or(origin.options().query_timeout);
  if (origin.uses_protostellar()) {
    auto ctx = std::make_shared<protostellar_watch_context>(std::move(core),
                                                            std::move(bucket_name),
                                                            std::move(scope_name),
                                                            std::move(collection_name),
                                                            std::move(index_names),
                                                            options.watch_primary,
                                                            timeout,
                                                            std::move(top_obs_rec),
                                                            std::move(handler));
    ctx->start();
    return;
  }
  auto ctx = std::make_shared<classic_watch_context>(std::move(core),
                                                     std::move(bucket_name),
                                                     std::move(scope_name),
                                                     std::move(collection_name),
                                                     std::move(index_names),
                                                     std::move(options),
                                                     timeout,
                                                     std::move(top_obs_rec),
                                                     std::move(handler));
  ctx->start();
}
} // namespace core::impl

class query_index_manager_impl : public std::enable_shared_from_this<query_index_manager_impl>
{
public:
  explicit query_index_manager_impl(core::cluster core)
    : core_{ std::move(core) }
  {
  }

  void get_all_indexes(const std::string& bucket_name,
                       const std::string& scope_name,
                       const std::string& collection_name,
                       const get_all_query_indexes_options::built& options,
                       get_all_query_indexes_handler&& handler) const
  {
    auto obs_rec =
      create_observability_recorder(core::tracing::operation::mgr_query_get_all_indexes,
                                    bucket_name,
                                    scope_name,
                                    collection_name,
                                    options.parent_span);

    const auto [origin_ec, origin] = core_.origin();
    auto query_obs_rec = (origin_ec || origin.uses_protostellar())
                           ? nullptr
                           : create_query_suboperation_observability_recorder(
                               bucket_name, scope_name, collection_name, obs_rec);

    core::operations::management::query_index_get_all_request request{
      bucket_name,
      scope_name,
      collection_name,
      {},
      {},
      options.timeout,
      query_obs_rec ? query_obs_rec->operation_span() : obs_rec->operation_span(),
    };
    return core_.execute(std::move(request),
                         [obs_rec = std::move(obs_rec),
                          query_obs_rec = std::move(query_obs_rec),
                          handler = std::move(handler)](
                           const core::operations::management::query_index_get_all_response& resp) {
                           if (query_obs_rec) {
                             query_obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
                           }
                           obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
                           if (resp.ctx.ec) {
                             return handler(core::impl::make_error(resp.ctx), {});
                           }
                           handler(core::impl::make_error(resp.ctx), resp.indexes);
                         });
  }

  void create_index(const std::string& bucket_name,
                    const std::string& scope_name,
                    const std::string& collection_name,
                    std::string index_name,
                    std::vector<std::string> keys,
                    const create_query_index_options::built& options,
                    create_query_index_handler&& handler) const
  {
    auto obs_rec = create_observability_recorder(core::tracing::operation::mgr_query_create_index,
                                                 bucket_name,
                                                 scope_name,
                                                 collection_name,
                                                 options.parent_span);

    const auto [origin_ec, origin] = core_.origin();
    auto query_obs_rec = (origin_ec || origin.uses_protostellar())
                           ? nullptr
                           : create_query_suboperation_observability_recorder(
                               bucket_name, scope_name, collection_name, obs_rec);

    core::operations::management::query_index_create_request request{
      bucket_name,
      scope_name,
      collection_name,
      std::move(index_name),
      std::move(keys),
      {},
      false /* is_primary */,
      options.ignore_if_exists,
      options.condition,
      options.deferred,
      options.num_replicas,
      {},
      options.timeout,
      query_obs_rec ? query_obs_rec->operation_span() : obs_rec->operation_span(),
    };
    return core_.execute(std::move(request),
                         [obs_rec = std::move(obs_rec),
                          query_obs_rec = std::move(query_obs_rec),
                          handler = std::move(handler)](const auto& resp) {
                           if (query_obs_rec) {
                             query_obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
                           }
                           obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
                           handler(core::impl::make_error(resp.ctx));
                         });
  }

  void create_primary_index(const std::string& bucket_name,
                            const std::string& scope_name,
                            const std::string& collection_name,
                            const create_primary_query_index_options::built& options,
                            create_primary_query_index_handler&& handler) const
  {
    auto obs_rec =
      create_observability_recorder(core::tracing::operation::mgr_query_create_primary_index,
                                    bucket_name,
                                    scope_name,
                                    collection_name,
                                    options.parent_span);

    const auto [origin_ec, origin] = core_.origin();
    auto query_obs_rec = (origin_ec || origin.uses_protostellar())
                           ? nullptr
                           : create_query_suboperation_observability_recorder(
                               bucket_name, scope_name, collection_name, obs_rec);

    core::operations::management::query_index_create_request request{
      bucket_name,
      scope_name,
      collection_name,
      options.index_name.value_or(""),
      {},
      {},
      true /* is_primary */,
      options.ignore_if_exists,
      {},
      options.deferred,
      options.num_replicas,
      {},
      options.timeout,
      query_obs_rec ? query_obs_rec->operation_span() : obs_rec->operation_span(),
    };
    return core_.execute(std::move(request),
                         [obs_rec = std::move(obs_rec),
                          query_obs_rec = std::move(query_obs_rec),
                          handler = std::move(handler)](const auto& resp) {
                           if (query_obs_rec) {
                             query_obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
                           }
                           obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
                           handler(core::impl::make_error(resp.ctx));
                         });
  }

  void drop_index(const std::string& bucket_name,
                  const std::string& scope_name,
                  const std::string& collection_name,
                  std::string index_name,
                  const drop_query_index_options::built& options,
                  drop_query_index_handler&& handler) const
  {
    auto obs_rec = create_observability_recorder(core::tracing::operation::mgr_query_drop_index,
                                                 bucket_name,
                                                 scope_name,
                                                 collection_name,
                                                 options.parent_span);

    const auto [origin_ec, origin] = core_.origin();
    auto query_obs_rec = (origin_ec || origin.uses_protostellar())
                           ? nullptr
                           : create_query_suboperation_observability_recorder(
                               bucket_name, scope_name, collection_name, obs_rec);

    core::operations::management::query_index_drop_request request{
      bucket_name,
      scope_name,
      collection_name,
      std::move(index_name),
      {},
      false /* is_primary */,
      options.ignore_if_not_exists,
      {},
      options.timeout,
      query_obs_rec ? query_obs_rec->operation_span() : obs_rec->operation_span(),
    };
    return core_.execute(std::move(request),
                         [obs_rec = std::move(obs_rec),
                          query_obs_rec = std::move(query_obs_rec),
                          handler = std::move(handler)](const auto& resp) {
                           if (query_obs_rec) {
                             query_obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
                           }
                           obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
                           handler(core::impl::make_error(resp.ctx));
                         });
  }

  void drop_primary_index(const std::string& bucket_name,
                          const std::string& scope_name,
                          const std::string& collection_name,
                          const drop_primary_query_index_options::built& options,
                          drop_primary_query_index_handler&& handler) const
  {
    auto obs_rec =
      create_observability_recorder(core::tracing::operation::mgr_query_drop_primary_index,
                                    bucket_name,
                                    scope_name,
                                    collection_name,
                                    options.parent_span);

    const auto [origin_ec, origin] = core_.origin();
    auto query_obs_rec = (origin_ec || origin.uses_protostellar())
                           ? nullptr
                           : create_query_suboperation_observability_recorder(
                               bucket_name, scope_name, collection_name, obs_rec);

    core::operations::management::query_index_drop_request request{
      bucket_name,
      scope_name,
      collection_name,
      options.index_name.value_or(""),
      {},
      true,
      options.ignore_if_not_exists,
      {},
      options.timeout,
      query_obs_rec ? query_obs_rec->operation_span() : obs_rec->operation_span(),
    };
    return core_.execute(std::move(request),
                         [obs_rec = std::move(obs_rec),
                          query_obs_rec = std::move(query_obs_rec),
                          handler = std::move(handler)](
                           const core::operations::management::query_index_drop_response& resp) {
                           if (query_obs_rec) {
                             query_obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
                           }
                           obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
                           handler(core::impl::make_error(resp.ctx));
                         });
  }

  void build_deferred_indexes(const std::string& bucket_name,
                              const std::string& scope_name,
                              const std::string& collection_name,
                              const build_query_index_options::built& options,
                              build_deferred_query_indexes_handler&& handler) const
  {
    auto timeout = options.timeout;

    auto top_obs_rec =
      create_observability_recorder(core::tracing::operation::mgr_query_build_deferred_indexes,
                                    bucket_name,
                                    scope_name,
                                    collection_name,
                                    options.parent_span);

    // A closed cluster is the only thing origin() reports an error for, and it cannot be asked
    // which transport it is on. Report it here rather than routing on a state that could not be
    // read: the composite below would open a sub-operation span for a request it never sends.
    const auto [origin_ec, origin] = core_.origin();
    if (origin_ec) {
      top_obs_rec->finish(origin_ec);
      return handler(couchbase::error{ origin_ec });
    }

    // Over couchbase2 the gateway does server-side what the two round trips below do here:
    // BuildDeferredIndexes takes the keyspace and builds every deferred index in it. RFC 77 lists
    // it among the single operations rather than the composite ones -- only WatchIndexes is
    // composite there -- so it is dispatched as one request and carries no sub-operation spans.
    if (origin.uses_protostellar()) {
      core::operations::management::query_index_build_deferred_request request{
        bucket_name,
        scope_name.empty() ? std::optional<std::string>{}
                           : std::optional<std::string>{ scope_name },
        collection_name.empty() ? std::optional<std::string>{}
                                : std::optional<std::string>{ collection_name },
        {},
        {},
        timeout,
        top_obs_rec->operation_span(),
      };
      return core_.execute(
        std::move(request),
        [top_obs_rec = std::move(top_obs_rec), handler = std::move(handler)](const auto& resp) {
          top_obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
          handler(core::impl::make_error(resp.ctx));
        });
    }

    auto get_all_deferred_obs_rec = create_suboperation_observability_recorder(
      core::tracing::operation::mgr_query_get_all_deferred_indexes,
      bucket_name,
      scope_name,
      collection_name,
      top_obs_rec);
    auto get_all_query_obs_rec = create_query_suboperation_observability_recorder(
      bucket_name, scope_name, collection_name, get_all_deferred_obs_rec);

    core::operations::management::query_index_get_all_deferred_request get_all_deferred_request{
      bucket_name,
      scope_name,
      collection_name,
      {},
      {},
      options.timeout,
      get_all_query_obs_rec->operation_span(),
    };

    return core_.execute(
      std::move(get_all_deferred_request),
      [self = shared_from_this(),
       bucket = bucket_name,
       scope = scope_name,
       collection = collection_name,
       timeout,
       get_all_query_obs_rec = std::move(get_all_query_obs_rec),
       get_all_deferred_obs_rec = std::move(get_all_deferred_obs_rec),
       top_obs_rec = std::move(top_obs_rec),
       handler = std::move(handler)](auto list_resp) mutable {
        get_all_query_obs_rec->finish(list_resp.ctx.retry_attempts, list_resp.ctx.ec);
        get_all_deferred_obs_rec->finish(list_resp.ctx.retry_attempts, list_resp.ctx.ec);
        if (list_resp.ctx.ec) {
          top_obs_rec->finish(list_resp.ctx.ec);
          return handler(core::impl::make_error(list_resp.ctx));
        }
        if (list_resp.index_names.empty()) {
          top_obs_rec->finish(list_resp.ctx.ec);
          return handler(core::impl::make_error(list_resp.ctx));
        }
        auto build_obs_rec = self->create_suboperation_observability_recorder(
          core::tracing::operation::mgr_query_build_indexes,
          bucket,
          scope,
          collection,
          top_obs_rec);
        auto build_query_obs_rec = create_query_suboperation_observability_recorder(
          bucket, scope, collection, build_obs_rec);
        core::operations::management::query_index_build_request build_request{
          std::move(bucket),
          scope,
          collection,
          {},
          std::move(list_resp.index_names),
          {},
          timeout,
          build_query_obs_rec->operation_span(),
        };
        self->core_.execute(
          std::move(build_request),
          [top_obs_rec = std::move(top_obs_rec),
           build_obs_rec = std::move(build_obs_rec),
           build_query_obs_rec = std::move(build_query_obs_rec),
           handler = std::move(handler)](const auto& build_resp) {
            build_query_obs_rec->finish(build_resp.ctx.retry_attempts, build_resp.ctx.ec);
            build_obs_rec->finish(build_resp.ctx.retry_attempts, build_resp.ctx.ec);
            top_obs_rec->finish(build_resp.ctx.ec);
            return handler(core::impl::make_error(build_resp.ctx));
          });
      });
  }

  void watch_indexes(const std::string& bucket_name,
                     const std::string& scope_name,
                     const std::string& collection_name,
                     std::vector<std::string> index_names,
                     watch_query_indexes_options::built options,
                     watch_query_indexes_handler&& handler) const
  {
    core::impl::watch_query_indexes(core_,
                                    bucket_name,
                                    scope_name,
                                    collection_name,
                                    std::move(index_names),
                                    std::move(options),
                                    std::move(handler));
  }

private:
  [[nodiscard]] auto create_observability_recorder(
    const std::string& operation_name,
    const std::string& bucket_name,
    const std::string& scope_name,
    const std::string& collection_name,
    const std::shared_ptr<tracing::request_span>& parent_span) const
    -> std::unique_ptr<core::impl::observability_recorder>
  {
    auto rec = core::impl::observability_recorder::create(
      operation_name, parent_span, core_.tracer(), core_.meter());
    rec->with_service(core::tracing::service::query);
    rec->with_bucket_name(bucket_name);
    if (!collection_name.empty()) {
      rec->with_scope_name(scope_name);
      rec->with_collection_name(collection_name);
    }
    return rec;
  }

  [[nodiscard]] auto create_suboperation_observability_recorder(
    const std::string& subop_name,
    const std::string& bucket_name,
    const std::string& scope_name,
    const std::string& collection_name,
    const std::unique_ptr<core::impl::observability_recorder>& parent_recorder) const
    -> std::unique_ptr<core::impl::observability_recorder>
  {
    auto rec = parent_recorder->record_suboperation(subop_name);
    rec->with_service(core::tracing::service::query);
    rec->with_bucket_name(bucket_name);
    if (!collection_name.empty()) {
      rec->with_scope_name(scope_name);
      rec->with_collection_name(collection_name);
    }
    return rec;
  }

  core::cluster core_;
};

query_index_manager::query_index_manager(core::cluster core)
  : impl_(std::make_shared<query_index_manager_impl>(std::move(core)))
{
}

void
query_index_manager::get_all_indexes(const std::string& bucket_name,
                                     const get_all_query_indexes_options& options,
                                     get_all_query_indexes_handler&& handler) const
{
  return impl_->get_all_indexes(bucket_name, {}, {}, options.build(), std::move(handler));
}

auto
query_index_manager::get_all_indexes(const std::string& bucket_name,
                                     const get_all_query_indexes_options& options) const
  -> std::future<std::pair<error, std::vector<management::query_index>>>
{
  auto barrier =
    std::make_shared<std::promise<std::pair<error, std::vector<management::query_index>>>>();
  auto future = barrier->get_future();
  get_all_indexes(bucket_name, options, [barrier](auto err, const auto& resp) mutable {
    barrier->set_value({ std::move(err), resp });
  });
  return future;
}

void
query_index_manager::create_index(const std::string& bucket_name,
                                  std::string index_name,
                                  std::vector<std::string> keys,
                                  const create_query_index_options& options,
                                  create_query_index_handler&& handler) const
{
  return impl_->create_index(bucket_name,
                             {},
                             {},
                             std::move(index_name),
                             std::move(keys),
                             options.build(),
                             std::move(handler));
}

auto
query_index_manager::create_index(const std::string& bucket_name,
                                  std::string index_name,
                                  std::vector<std::string> keys,
                                  const create_query_index_options& options) const
  -> std::future<error>
{
  auto barrier = std::make_shared<std::promise<error>>();
  auto future = barrier->get_future();
  create_index(bucket_name, std::move(index_name), std::move(keys), options, [barrier](auto err) {
    barrier->set_value(std::move(err));
  });
  return future;
}

void
query_index_manager::create_primary_index(const std::string& bucket_name,
                                          const create_primary_query_index_options& options,
                                          create_query_index_handler&& handler) const
{
  return impl_->create_primary_index(bucket_name, {}, {}, options.build(), std::move(handler));
}

auto
query_index_manager::create_primary_index(const std::string& bucket_name,
                                          const create_primary_query_index_options& options) const
  -> std::future<error>
{
  auto barrier = std::make_shared<std::promise<error>>();
  auto future = barrier->get_future();
  create_primary_index(bucket_name, options, [barrier](auto err) {
    barrier->set_value(std::move(err));
  });
  return future;
}

void
query_index_manager::drop_primary_index(const std::string& bucket_name,
                                        const drop_primary_query_index_options& options,
                                        drop_query_index_handler&& handler) const
{
  return impl_->drop_primary_index(bucket_name, {}, {}, options.build(), std::move(handler));
}

auto
query_index_manager::drop_primary_index(const std::string& bucket_name,
                                        const drop_primary_query_index_options& options) const
  -> std::future<error>
{
  auto barrier = std::make_shared<std::promise<error>>();
  auto future = barrier->get_future();
  drop_primary_index(bucket_name, options, [barrier](auto err) {
    barrier->set_value(std::move(err));
  });
  return future;
}

void
query_index_manager::drop_index(const std::string& bucket_name,
                                std::string index_name,
                                const drop_query_index_options& options,
                                drop_query_index_handler&& handler) const
{
  return impl_->drop_index(
    bucket_name, {}, {}, std::move(index_name), options.build(), std::move(handler));
}

auto
query_index_manager::drop_index(const std::string& bucket_name,
                                std::string index_name,
                                const drop_query_index_options& options) const -> std::future<error>
{
  auto barrier = std::make_shared<std::promise<error>>();
  auto future = barrier->get_future();
  drop_index(bucket_name, std::move(index_name), options, [barrier](auto err) {
    barrier->set_value(std::move(err));
  });
  return future;
}

void
query_index_manager::build_deferred_indexes(const std::string& bucket_name,
                                            const build_query_index_options& options,
                                            build_deferred_query_indexes_handler&& handler) const
{
  return impl_->build_deferred_indexes(bucket_name, {}, {}, options.build(), std::move(handler));
}

auto
query_index_manager::build_deferred_indexes(const std::string& bucket_name,
                                            const build_query_index_options& options) const
  -> std::future<error>
{
  auto barrier = std::make_shared<std::promise<error>>();
  auto future = barrier->get_future();
  build_deferred_indexes(bucket_name, options, [barrier](auto err) {
    barrier->set_value(std::move(err));
  });
  return future;
}

void
query_index_manager::watch_indexes(const std::string& bucket_name,
                                   std::vector<std::string> index_names,
                                   const watch_query_indexes_options& options,
                                   watch_query_indexes_handler&& handler) const
{
  return impl_->watch_indexes(
    bucket_name, {}, {}, std::move(index_names), options.build(), std::move(handler));
}

auto
query_index_manager::watch_indexes(const std::string& bucket_name,
                                   std::vector<std::string> index_names,
                                   const watch_query_indexes_options& options) const
  -> std::future<error>
{
  auto barrier = std::make_shared<std::promise<error>>();
  auto future = barrier->get_future();
  watch_indexes(bucket_name, std::move(index_names), options, [barrier](auto err) {
    barrier->set_value(std::move(err));
  });
  return future;
}

collection_query_index_manager::collection_query_index_manager(core::cluster core,
                                                               std::string bucket_name,
                                                               std::string scope_name,
                                                               std::string collection_name)
  : impl_(std::make_shared<query_index_manager_impl>(std::move(core)))
  , bucket_name_(std::move(bucket_name))
  , scope_name_(std::move(scope_name))
  , collection_name_(std::move(collection_name))
{
}

void
collection_query_index_manager::get_all_indexes(const get_all_query_indexes_options& options,
                                                get_all_query_indexes_handler&& handler) const
{
  return impl_->get_all_indexes(
    bucket_name_, scope_name_, collection_name_, options.build(), std::move(handler));
}

auto
collection_query_index_manager::get_all_indexes(const get_all_query_indexes_options& options) const
  -> std::future<std::pair<error, std::vector<management::query_index>>>
{
  auto barrier =
    std::make_shared<std::promise<std::pair<error, std::vector<management::query_index>>>>();
  auto future = barrier->get_future();
  get_all_indexes(options, [barrier](auto err, const auto& resp) mutable {
    barrier->set_value({ std::move(err), resp });
  });
  return future;
}

void
collection_query_index_manager::create_index(std::string index_name,
                                             std::vector<std::string> keys,
                                             const create_query_index_options& options,
                                             create_query_index_handler&& handler) const
{
  return impl_->create_index(bucket_name_,
                             scope_name_,
                             collection_name_,
                             std::move(index_name),
                             std::move(keys),
                             options.build(),
                             std::move(handler));
}

auto
collection_query_index_manager::create_index(std::string index_name,
                                             std::vector<std::string> keys,
                                             const create_query_index_options& options) const
  -> std::future<error>
{
  auto barrier = std::make_shared<std::promise<error>>();
  auto future = barrier->get_future();
  create_index(std::move(index_name), std::move(keys), options, [barrier](auto err) {
    barrier->set_value(std::move(err));
  });
  return future;
}

void
collection_query_index_manager::create_primary_index(
  const create_primary_query_index_options& options,
  create_primary_query_index_handler&& handler) const
{
  return impl_->create_primary_index(
    bucket_name_, scope_name_, collection_name_, options.build(), std::move(handler));
}

auto
collection_query_index_manager::create_primary_index(
  const create_primary_query_index_options& options) const -> std::future<error>
{
  auto barrier = std::make_shared<std::promise<error>>();
  auto future = barrier->get_future();
  create_primary_index(options, [barrier](auto err) {
    barrier->set_value(std::move(err));
  });
  return future;
}

void
collection_query_index_manager::drop_primary_index(const drop_primary_query_index_options& options,
                                                   drop_primary_query_index_handler&& handler) const
{
  return impl_->drop_primary_index(
    bucket_name_, scope_name_, collection_name_, options.build(), std::move(handler));
}

auto
collection_query_index_manager::drop_primary_index(
  const drop_primary_query_index_options& options) const -> std::future<error>
{
  auto barrier = std::make_shared<std::promise<error>>();
  auto future = barrier->get_future();
  drop_primary_index(options, [barrier](auto err) {
    barrier->set_value(std::move(err));
  });
  return future;
}

void
collection_query_index_manager::drop_index(std::string index_name,
                                           const drop_query_index_options& options,
                                           drop_query_index_handler&& handler) const
{
  return impl_->drop_index(bucket_name_,
                           scope_name_,
                           collection_name_,
                           std::move(index_name),
                           options.build(),
                           std::move(handler));
}

auto
collection_query_index_manager::drop_index(std::string index_name,
                                           const drop_query_index_options& options) const
  -> std::future<error>
{
  auto barrier = std::make_shared<std::promise<error>>();
  auto future = barrier->get_future();
  drop_index(std::move(index_name), options, [barrier](auto err) {
    barrier->set_value(std::move(err));
  });
  return future;
}

void
collection_query_index_manager::build_deferred_indexes(
  const build_query_index_options& options,
  build_deferred_query_indexes_handler&& handler) const
{
  return impl_->build_deferred_indexes(
    bucket_name_, scope_name_, collection_name_, options.build(), std::move(handler));
}

auto
collection_query_index_manager::build_deferred_indexes(
  const build_query_index_options& options) const -> std::future<error>
{
  auto barrier = std::make_shared<std::promise<error>>();
  auto future = barrier->get_future();
  build_deferred_indexes(options, [barrier](auto err) {
    barrier->set_value(std::move(err));
  });
  return future;
}

void
collection_query_index_manager::watch_indexes(std::vector<std::string> index_names,
                                              const watch_query_indexes_options& options,
                                              watch_query_indexes_handler&& handler) const
{
  return impl_->watch_indexes(bucket_name_,
                              scope_name_,
                              collection_name_,
                              std::move(index_names),
                              options.build(),
                              std::move(handler));
}

auto
collection_query_index_manager::watch_indexes(std::vector<std::string> index_names,
                                              const watch_query_indexes_options& options) const
  -> std::future<error>
{
  auto barrier = std::make_shared<std::promise<error>>();
  auto future = barrier->get_future();
  watch_indexes(std::move(index_names), options, [barrier](auto err) {
    barrier->set_value(std::move(err));
  });
  return future;
}
} // namespace couchbase
