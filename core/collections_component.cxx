/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-2021 Couchbase, Inc.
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

#include "collections_component.hxx"

#include "collection_id_cache_entry.hxx"
#include "collections_component_unit_test_api.hxx"
#include "core/collections_options.hxx"
#include "core/io/steady_clock_utils.hxx"
#include "core/logger/logger.hxx"
#include "core/logger/redaction.hxx"
#include "core/mcbp/big_endian.hxx"
#include "core/pending_operation.hxx"
#include "core/protocol/client_opcode.hxx"
#include "core/protocol/client_opcode_fmt.hxx"
#include "core/protocol/magic.hxx"
#include "dispatcher.hxx"
#include "mcbp/operation_queue.hxx"
#include "mcbp/queue_request.hxx"
#include "mcbp/queue_response.hxx"
#include "retry_orchestrator.hxx"
#include "utils/binary.hxx"
#include "utils/json.hxx"

#include <couchbase/collection.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/retry_reason.hxx>
#include <couchbase/scope.hxx>

#include <asio/defer.hpp>
#include <asio/error.hpp>
#include <asio/io_context.hpp>
#include <asio/steady_timer.hpp>
#include <spdlog/fmt/fmt.h>
#include <tao/json/value.hpp>
#include <tao/pegtl/parse_error.hpp>
#include <tl/expected.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>

#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <vector>

namespace couchbase::core
{
namespace
{
auto
build_key(std::string_view scope_name, std::string_view collection_name) -> std::string
{
  return fmt::format("{}.{}", scope_name, collection_name);
}
} // namespace

class collection_id_cache_entry_impl
  : public std::enable_shared_from_this<collection_id_cache_entry_impl>
  , public collection_id_cache_entry
{
public:
  collection_id_cache_entry_impl(std::weak_ptr<collections_component_impl> manager,
                                 std::string scope_name,
                                 std::string collection_name,
                                 std::size_t max_queue_size,
                                 std::uint32_t id)
    : manager_{ std::move(manager) }
    , scope_name_{ std::move(scope_name) }
    , collection_name_{ std::move(collection_name) }
    , max_queue_size_{ max_queue_size }
    , id_{ id }
  {
  }

  [[nodiscard]] auto dispatch(std::shared_ptr<mcbp::queue_request> req) -> std::error_code override;

  void reset_id() override
  {
    const std::scoped_lock lock(mutex_);
    if (id_ != unknown_collection_id && id_ != pending_collection_id) {
      id_ = unknown_collection_id;
    }
  }

  void reset_id(std::uint32_t expected_id) override
  {
    const std::scoped_lock lock(mutex_);
    if (id_ == expected_id && id_ != unknown_collection_id && id_ != pending_collection_id) {
      id_ = unknown_collection_id;
    }
  }

  void set_id(std::uint32_t id)
  {
    const std::scoped_lock lock(mutex_);
    id_ = id;
  }

  [[nodiscard]] static auto assign_collection_id(const std::shared_ptr<mcbp::queue_request>& req,
                                                 std::uint32_t collection_id) -> std::error_code
  {
    if (req->command_ == protocol::client_opcode::range_scan_create) {
      tao::json::value body;
      try {
        body = utils::json::parse_binary(req->value_);
      } catch (const tao::pegtl::parse_error&) {
        return errc::common::parsing_failure;
      }
      body["collection"] = fmt::format("{:x}", collection_id);
      req->value_ = utils::json::generate_binary(body);
      req->resolved_collection_id_ = collection_id;
      return {};
    }
    req->collection_id_ = collection_id;
    req->resolved_collection_id_ = collection_id;
    return {};
  }

  [[nodiscard]] auto refresh_collection_id(const std::shared_ptr<mcbp::queue_request>& req)
    -> std::error_code;

  [[nodiscard]] auto swap_queue() -> std::unique_ptr<mcbp::operation_queue>
  {
    const std::scoped_lock lock(mutex_);
    if (closed_) {
      return {};
    }
    auto queue = std::make_unique<mcbp::operation_queue>();
    std::swap(queue_, queue);
    return queue;
  }

  [[nodiscard]] auto close_and_take_queue() -> std::unique_ptr<mcbp::operation_queue>
  {
    const std::scoped_lock lock(mutex_);
    closed_ = true;
    return std::move(queue_);
  }

private:
  // Using std::weak_ptr here as lifetime of the entry is bound to the lifetime
  // of the component, and we want to avoid memory leaks due to circular dependencies.
  const std::weak_ptr<collections_component_impl> manager_;
  const std::string scope_name_;
  const std::string collection_name_;
  const std::size_t max_queue_size_;
  std::uint32_t id_;
  bool closed_{ false };
  mutable std::recursive_mutex mutex_{};
  std::unique_ptr<mcbp::operation_queue> queue_{ std::make_unique<mcbp::operation_queue>() };
};

class collections_component_impl : public std::enable_shared_from_this<collections_component_impl>
{
public:
  collections_component_impl(asio::io_context& io,
                             dispatcher dispatcher,
                             const collections_component_options& options)
    : io_{ io }
    , dispatcher_(std::move(dispatcher))
    , max_queue_size_{ options.max_queue_size }
    , default_retry_strategy_{ options.default_retry_strategy }
  {
  }

  void register_close_hook()
  {
    if (!dispatcher_.add_close_hook(weak_from_this(), [weak = weak_from_this()]() {
          if (auto self = weak.lock()) {
            self->close();
          }
        })) {
      close();
    }
  }

  void close()
  {
    std::vector<std::shared_ptr<mcbp::queue_request>> retries_to_cancel{};
    {
      const std::scoped_lock lock(pending_retries_mutex_);
      if (closed_.exchange(true)) {
        return;
      }
      retries_to_cancel.reserve(pending_retries_.size());
      for (const auto& [_, weak_req] : pending_retries_) {
        if (auto req = weak_req.lock(); req != nullptr) {
          retries_to_cancel.push_back(std::move(req));
        }
      }
      pending_retries_.clear();
    }
    for (const auto& req : retries_to_cancel) {
      req->cancel(errc::common::request_canceled);
    }
    std::map<std::string, std::shared_ptr<collection_id_cache_entry_impl>, std::less<>> entries{};
    {
      const std::scoped_lock lock(cache_mutex_);
      entries.swap(cache_);
    }
    for (auto& [_, entry] : entries) {
      if (auto queue = entry->close_and_take_queue(); queue != nullptr) {
        queue->close();
        queue->drain([](const auto& request) {
          request->cancel(errc::common::request_canceled);
        });
      }
    }
  }

  auto get_and_maybe_insert(std::string scope_name, std::string collection_name, std::uint32_t id)
    -> std::shared_ptr<collection_id_cache_entry>
  {
    const std::scoped_lock lock(cache_mutex_);
    auto key = build_key(scope_name, collection_name);

    if (auto it = cache_.find(key); it != cache_.end()) {
      return it->second;
    }
    auto entry = std::make_shared<collection_id_cache_entry_impl>(
      shared_from_this(), std::move(scope_name), std::move(collection_name), max_queue_size_, id);
    cache_.try_emplace(key, entry);
    return entry;
  }

  void remove(std::string_view scope_name, std::string_view collection_name)
  {
    const std::scoped_lock lock(cache_mutex_);
    cache_.erase(build_key(scope_name, collection_name));
  }

  void reset_id(std::string_view scope_name,
                std::string_view collection_name,
                std::optional<std::uint32_t> expected_id = std::nullopt)
  {
    std::shared_ptr<collection_id_cache_entry_impl> entry;
    {
      const std::scoped_lock lock(cache_mutex_);
      if (auto it = cache_.find(build_key(scope_name, collection_name)); it != cache_.end()) {
        entry = it->second;
      }
    }
    if (entry) {
      if (expected_id.has_value()) {
        entry->reset_id(*expected_id);
      } else {
        entry->reset_id();
      }
    }
  }

  void upsert(std::string scope_name, std::string collection_name, std::uint32_t id)
  {
    std::shared_ptr<collection_id_cache_entry_impl> entry;
    {
      const std::scoped_lock lock(cache_mutex_);
      if (closed_.load(std::memory_order_acquire)) {
        return;
      }

      auto key = build_key(scope_name, collection_name);

      if (auto it = cache_.find(key); it != cache_.end()) {
        entry = it->second;
      } else {
        cache_.try_emplace(
          key,
          std::make_shared<collection_id_cache_entry_impl>(shared_from_this(),
                                                           std::move(scope_name),
                                                           std::move(collection_name),
                                                           max_queue_size_,
                                                           id));
        return;
      }
    }
    entry->set_id(id);
  }

  [[nodiscard]] auto handle_collection_unknown(const std::shared_ptr<mcbp::queue_request>& request)
    -> mcbp::unknown_collection_outcome
  {
    /*
     * We cannot retry requests with no collection information.
     * This also prevents the GetCollectionID requests from being automatically retried.
     */
    if (request->scope_name_.empty() || request->collection_name_.empty()) {
      return mcbp::unknown_collection_outcome::not_applicable;
    }
    if (request->is_cancelled()) {
      return mcbp::unknown_collection_outcome::declined;
    }
    if (closed_.load(std::memory_order_acquire)) {
      request->cancel(errc::common::request_canceled);
      return mcbp::unknown_collection_outcome::retried;
    }

    auto action = retry_orchestrator::should_retry(
      request, retry_reason::key_value_collection_outdated, default_retry_strategy_);
    if (!action.need_to_retry()) {
      if (const auto rejected_id = request->resolved_collection_id_; rejected_id.has_value()) {
        request->resolved_collection_id_.reset();
        reset_id(request->scope_name_, request->collection_name_, rejected_id);
      }
      return mcbp::unknown_collection_outcome::declined;
    }
    bool is_closed{ false };
    {
      const std::scoped_lock lock(pending_retries_mutex_);
      is_closed = closed_.load(std::memory_order_acquire);
      if (!is_closed) {
        pending_retries_[request.get()] = request;
      }
    }
    if (is_closed) {
      request->cancel(errc::common::request_canceled);
      return mcbp::unknown_collection_outcome::retried;
    }

    const auto backoff = action.duration();
    if (backoff <= std::chrono::milliseconds::zero()) {
      asio::defer(io_, [self = shared_from_this(), request]() {
        {
          const std::scoped_lock lock(self->pending_retries_mutex_);
          self->pending_retries_.erase(request.get());
        }
        if (self->closed_) {
          request->cancel(errc::common::request_canceled);
          return;
        }
        self->re_queue(request);
      });
      return mcbp::unknown_collection_outcome::retried;
    }
    auto timer = std::make_shared<asio::steady_timer>(io_);
    timer->expires_at(io::saturating_steady_expiry(backoff));
    timer->async_wait([self = shared_from_this(), request](auto error) {
      {
        const std::scoped_lock lock(self->pending_retries_mutex_);
        self->pending_retries_.erase(request.get());
      }
      if (error == asio::error::operation_aborted) {
        return;
      }
      if (self->closed_) {
        request->cancel(errc::common::request_canceled);
        return;
      }
      self->re_queue(request);
    });
    request->set_retry_backoff(timer);
    return mcbp::unknown_collection_outcome::retried;
  }

  void re_queue(const std::shared_ptr<mcbp::queue_request>& request)
  {
    if (request->is_cancelled()) {
      return;
    }
    if (closed_) {
      request->cancel(errc::common::request_canceled);
      return;
    }
    auto cache_entry =
      get_and_maybe_insert(request->scope_name_, request->collection_name_, unknown_collection_id);

    if (const auto rejected_id = request->resolved_collection_id_; rejected_id.has_value()) {
      request->resolved_collection_id_.reset();
      cache_entry->reset_id(*rejected_id);
    }

    if (auto ec = cache_entry->dispatch(request); ec) {
      request->try_callback({}, ec);
    }
  }

  [[nodiscard]] auto get_collection_id(std::string scope_name,
                                       std::string collection_name,
                                       const get_collection_id_options& options,
                                       get_collection_id_callback&& callback)
    -> tl::expected<std::shared_ptr<pending_operation>, std::error_code>
  {
    if (closed_) {
      return tl::unexpected(errc::network::cluster_closed);
    }
    auto handler = [self = shared_from_this(),
                    cb = std::move(callback)](const std::shared_ptr<mcbp::queue_response>& response,
                                              const std::shared_ptr<mcbp::queue_request>& request,
                                              std::error_code error) {
      if (error) {
        return cb(get_collection_id_result{}, error);
      }

      const std::uint64_t manifest_id = mcbp::big_endian::read_uint64(response->extras_, 0);
      const std::uint32_t collection_id = mcbp::big_endian::read_uint32(response->extras_, 8);

      self->upsert(request->scope_name_, request->collection_name_, collection_id);

      return cb(get_collection_id_result{ manifest_id, collection_id }, {});
    };

    auto req = std::make_shared<couchbase::core::mcbp::queue_request>(
      couchbase::core::protocol::magic::client_request,
      couchbase::core::protocol::client_opcode::get_collection_id,
      std::move(handler));
    req->scope_name_ = scope_name.empty() ? scope::default_name : std::move(scope_name);
    req->collection_name_ =
      collection_name.empty() ? collection::default_name : std::move(collection_name);
    req->value_ = utils::to_binary(fmt::format("{}.{}", req->scope_name_, req->collection_name_));
    req->retry_strategy_ =
      options.retry_strategy ? options.retry_strategy : default_retry_strategy_;
    req->parent_span_ = options.parent_span;

    if (lookup_interceptor_) {
      lookup_interceptor_(req);
    } else if (auto ec = dispatcher_.direct_dispatch(req); ec) {
      return tl::unexpected(ec);
    }

    if (options.timeout != std::chrono::milliseconds::zero()) {
      auto timer = std::make_shared<asio::steady_timer>(io_);
      timer->expires_at(io::saturating_steady_expiry(options.timeout));
      timer->async_wait([req](auto error) {
        if (error == asio::error::operation_aborted) {
          return;
        }
        req->cancel(errc::common::unambiguous_timeout);
      });
      req->set_deadline(timer);
    }

    return req;
  }

  auto direct_re_queue(std::shared_ptr<mcbp::queue_request> request, bool is_retry)
    -> std::error_code
  {
    if (closed_.load(std::memory_order_acquire)) {
      return errc::network::cluster_closed;
    }
    return dispatcher_.direct_re_queue(std::move(request), is_retry);
  }

  auto direct_dispatch(std::shared_ptr<mcbp::queue_request> request) -> std::error_code
  {
    if (closed_.load(std::memory_order_acquire)) {
      return errc::network::cluster_closed;
    }
    return dispatcher_.direct_dispatch(std::move(request));
  }

  auto dispatch(std::shared_ptr<mcbp::queue_request> request)
    -> tl::expected<std::shared_ptr<pending_operation>, std::error_code>
  {
    if (closed_) {
      request->count_failure(errc::network::cluster_closed);
      return tl::unexpected(errc::network::cluster_closed);
    }
    // GetCollectionID requests do not pass through here either, and are not counted.
    request->stats_collector_ = dispatcher_.stats_collector();

    // Give the KV response path a way to invalidate the cached collection id and re-resolve it
    // when the server reports unknown_collection (e.g. after a drop/recreate assigns a new id).
    // Capture weak pointers to both the manager and the request: storing a shared_ptr to the
    // request inside a std::function held ON that same request would form a self-referential cycle
    // and leak it. GetCollectionID resolution requests do not pass through here, so they never get
    // the hook and cannot recurse.
    request->on_unknown_collection_ = [weak_mgr = weak_from_this(),
                                       weak_req = std::weak_ptr<mcbp::queue_request>(
                                         request)]() -> mcbp::unknown_collection_outcome {
      auto mgr = weak_mgr.lock();
      auto req = weak_req.lock();
      return (mgr && req) ? mgr->handle_collection_unknown(req)
                          : mcbp::unknown_collection_outcome::declined;
    };

    bool bypass_cache = (request->collection_id_ > 0) ||
                        (request->collection_name_.empty() && request->scope_name_.empty());
    if (!bypass_cache) {
      // Normalize a single empty scope or collection name to "_default" to match
      // get_collection_id() cache keys and route ("", "_default") / ("_default", "") directly.
      if (request->scope_name_.empty()) {
        request->scope_name_ = scope::default_name;
      }
      if (request->collection_name_.empty()) {
        request->collection_name_ = collection::default_name;
      }
      bypass_cache = (request->collection_name_ == collection::default_name &&
                      request->scope_name_ == scope::default_name);
    }

    if (bypass_cache) {
      if (auto ec = dispatcher_.direct_dispatch(request); ec) {
        request->count_failure(ec);
        return tl::unexpected(ec);
      }
      return request;
    }

    auto cache_entry =
      get_and_maybe_insert(request->scope_name_, request->collection_name_, unknown_collection_id);
    if (auto ec = cache_entry->dispatch(request); ec) {
      request->count_failure(ec);
      return tl::unexpected(ec);
    }
    return request;
  }

  void intercept_collection_id_lookups(
    std::function<void(std::shared_ptr<mcbp::queue_request>)> interceptor)
  {
    lookup_interceptor_ = std::move(interceptor);
  }

private:
  asio::io_context& io_;
  const dispatcher dispatcher_;
  const std::size_t max_queue_size_;
  std::shared_ptr<retry_strategy> default_retry_strategy_;
  std::map<std::string, std::shared_ptr<collection_id_cache_entry_impl>, std::less<>> cache_{};
  mutable std::mutex cache_mutex_{};
  std::mutex pending_retries_mutex_{};
  std::unordered_map<mcbp::queue_request*, std::weak_ptr<mcbp::queue_request>> pending_retries_{};
  std::atomic_bool closed_{ false };
  // Set only through collections_component_unit_test_api, before any dispatch.
  std::function<void(std::shared_ptr<mcbp::queue_request>)> lookup_interceptor_{};
};

[[nodiscard]] auto
collection_id_cache_entry_impl::dispatch(std::shared_ptr<mcbp::queue_request> req)
  -> std::error_code
{
  /*
   * if the collection id is unknown then mark the request pending and refresh collection id first
   * if it is pending then queue request
   * otherwise send the request
   */
  std::uint32_t collection_id = unknown_collection_id;
  {
    const std::scoped_lock lock(mutex_);
    if (closed_) {
      return errc::network::cluster_closed;
    }
    switch (id_) {
      case unknown_collection_id:
        CB_LOG_DEBUG("collection {}.{} unknown. refreshing id",
                     logger::metadata(req->scope_name_),
                     logger::metadata(req->collection_name_));
        id_ = pending_collection_id;

        if (auto ec = refresh_collection_id(req); ec) {
          id_ = unknown_collection_id;
          return ec;
        }
        return {};

      case pending_collection_id:
        CB_LOG_DEBUG("collection {}.{} pending. queueing request OP={}",
                     logger::metadata(req->scope_name_),
                     logger::metadata(req->collection_name_),
                     req->command_);
        if (queue_ == nullptr) {
          return errc::network::cluster_closed;
        }
        return queue_->push(req, max_queue_size_);

      default:
        // Capture the resolved id under the same lock that validated the cache state.
        collection_id = id_;
        break;
    }
  }

  if (auto ec = assign_collection_id(req, collection_id); ec) {
    CB_LOG_DEBUG("failed to set collection ID \"{}.{}\" on request (OP={}): {}",
                 logger::metadata(req->scope_name_),
                 logger::metadata(req->collection_name_),
                 req->command_,
                 ec.message());
    return ec;
  }

  return manager_.lock()->direct_dispatch(std::move(req));
}

auto
collection_id_cache_entry_impl::refresh_collection_id(
  const std::shared_ptr<mcbp::queue_request>& req) -> std::error_code
{
  if (auto ec = queue_->push(req, max_queue_size_); ec) {
    return ec;
  }

  CB_LOG_DEBUG("refreshing collection ID for \"{}.{}\"",
               logger::metadata(req->scope_name_),
               logger::metadata(req->collection_name_));
  auto op = manager_.lock()->get_collection_id(
    req->scope_name_,
    req->collection_name_,
    get_collection_id_options{},
    [self = shared_from_this(), req](get_collection_id_result res, std::error_code ec) {
      if (ec) {
        if (ec == errc::common::collection_not_found) {
          // Retry every queued request. A request left in the queue waits for another request's
          // retry to start a refresh, and no lookup is in flight while that retry backs off.
          // Either the collection eventually comes online or each request times out.
          CB_LOG_DEBUG("collection \"{}.{}\" not found, attempting retry",
                       logger::metadata(req->scope_name_),
                       logger::metadata(req->collection_name_));
          self->set_id(unknown_collection_id);
          auto queue = self->swap_queue();
          if (queue == nullptr) {
            return;
          }
          queue->close();
          return queue->drain([self, ec](const auto& r) {
            if (self->manager_.lock()->handle_collection_unknown(r) !=
                mcbp::unknown_collection_outcome::retried) {
              r->try_callback({}, ec);
            }
          });
        }
        CB_LOG_DEBUG("collection id refresh failed: {}, opaque={}, collection_name=\"{}\"",
                     ec.message(),
                     req->opaque_,
                     logger::metadata(req->collection_name_));
        // There was an error getting this collection ID so lets remove the cache from the manager
        // and try to callback on all the queued requests.
        self->manager_.lock()->remove(req->scope_name_, req->collection_name_);
        auto queue = self->swap_queue();
        if (queue == nullptr) {
          return;
        }
        queue->close();
        return queue->drain([ec](const auto& r) {
          r->try_callback({}, ec);
        });
      }

      // Assign res.collection_id directly to every drained request so a concurrent invalidation
      // cannot substitute a sentinel id during drain.
      CB_LOG_DEBUG("collection \"{}.{}\" refresh succeeded cid={}, re-queuing requests",
                   logger::metadata(req->scope_name_),
                   logger::metadata(req->collection_name_),
                   res.collection_id);
      auto queue = self->swap_queue();
      if (queue == nullptr) {
        return;
      }
      queue->close();
      return queue->drain([self, collection_id = res.collection_id](const auto& r) {
        if (auto ec = assign_collection_id(r, collection_id); ec) {
          CB_LOG_DEBUG("failed to set collection ID \"{}.{}\" on request (OP={}): {}",
                       logger::metadata(r->scope_name_),
                       logger::metadata(r->collection_name_),
                       r->command_,
                       ec.message());
          r->try_callback({}, ec);
          return;
        }
        if (auto ec = self->manager_.lock()->direct_re_queue(r, false); ec) {
          r->try_callback({}, ec);
        }
      });
    });
#if defined(__clang__) && defined(__clang_analyzer__)
  // TODO(CXXCBC-549)
  [[clang::suppress]]
#endif
  if (op) {
    return {};
  }
  // The request was queued above so that the resolution could re-dispatch it. No
  // resolution was started, so nothing will ever drain that queue: take the
  // request back out and let the caller complete it with this error. Leaving it
  // queued strands it behind the cache entry, and its callback holds the agent
  // and the cluster graph behind it.
  if (queue_ != nullptr) {
    static_cast<void>(queue_->remove(req));
  }
  return op.error();
}

collections_component::collections_component(asio::io_context& io,
                                             dispatcher dispatcher,
                                             const collections_component_options& options)
  : impl_{ std::make_shared<collections_component_impl>(io, std::move(dispatcher), options) }
{
  impl_->register_close_hook();
}

void
collections_component::close()
{
  impl_->close();
}

auto
collections_component::get_collection_id(std::string scope_name,
                                         std::string collection_name,
                                         const get_collection_id_options& options,
                                         get_collection_id_callback callback)
  -> tl::expected<std::shared_ptr<pending_operation>, std::error_code>
{
  return impl_->get_collection_id(
    std::move(scope_name), std::move(collection_name), options, std::move(callback));
}

auto
collections_component::dispatch(std::shared_ptr<mcbp::queue_request> request)
  -> tl::expected<std::shared_ptr<pending_operation>, std::error_code>
{
  return impl_->dispatch(std::move(request));
}

collections_component_unit_test_api::collections_component_unit_test_api(
  std::shared_ptr<collections_component_impl> impl)
  : impl_{ std::move(impl) }
{
}

void
collections_component_unit_test_api::remove_collection_from_cache(std::string_view scope_name,
                                                                  std::string_view collection_name)
{
  impl_->remove(scope_name, collection_name);
}

void
collections_component_unit_test_api::reset_collection_id(std::string_view scope_name,
                                                         std::string_view collection_name)
{
  impl_->reset_id(scope_name, collection_name);
}

void
collections_component_unit_test_api::intercept_collection_id_lookups(
  std::function<void(std::shared_ptr<mcbp::queue_request>)> interceptor)
{
  impl_->intercept_collection_id_lookups(std::move(interceptor));
}

auto
collections_component::unit_test_api() -> collections_component_unit_test_api
{
  return collections_component_unit_test_api(impl_);
}
} // namespace couchbase::core
