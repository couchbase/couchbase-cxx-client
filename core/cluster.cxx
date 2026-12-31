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

#include <couchbase/build_config.hxx>

#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
#include "core/protostellar/component.hxx"
#include "core/protostellar/credentials.hxx"
#include "core/protostellar/error_utils.hxx"
#include "core/protostellar/tls_version.hxx"

#include <couchbase/retry_strategy.hxx>

#include <asio/steady_timer.hpp>

#include <unordered_map>
#endif

#define COUCHBASE_CXX_CLIENT_IGNORE_CORE_DEPRECATIONS
#include "cluster.hxx"

#include "core/operations/document_view.hxx"
#undef COUCHBASE_CXX_CLIENT_IGNORE_CORE_DEPRECATIONS

#include "bucket.hxx"
#include "capella.hxx"
#include "capella_ca.hxx"
#include "cluster_label_listener.hxx"
#include "core/analytics_stream_component.hxx"
#include "core/app_telemetry_meter.hxx"
#include "core/app_telemetry_reporter.hxx"
#include "core/config_listener.hxx"
#include "core/config_poll_policy.hxx"
#include "core/config_push_tracker.hxx"
#include "core/conversational_query/component.hxx"
#include "core/core_sdk_shim.hxx"
#include "core/diagnostics.hxx"
#include "core/error.hxx"
#include "core/http_component.hxx"
#include "core/impl/lookup_in_replica.hxx"
#include "core/impl/observe_seqno.hxx"
#include "core/io/configuration_belongs_to_session.hxx"
#include "core/io/http_command.hxx"
#include "core/io/http_message.hxx"
#include "core/io/http_session_manager.hxx"
#include "core/io/mcbp_session.hxx"
#include "core/io/mcbp_traits.hxx"
#include "core/io/reconnect_backoff.hxx"
#include "core/io/reconnect_schedule.hxx"
#include "core/io/steady_clock_utils.hxx"
#include "core/logger/logger.hxx"
#include "core/logger/redaction.hxx"
#include "core/management/analytics_link_azure_blob_external.hxx"
#include "core/management/analytics_link_couchbase_remote.hxx"
#include "core/management/analytics_link_s3_external.hxx"
#include "core/mcbp/queue_request.hxx"
#include "core/meta/version.hxx"
#include "core/metrics/logging_meter.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/metrics/noop_meter.hxx"
#include "core/operations/document_analytics.hxx"
#include "core/operations/document_append.hxx"
#include "core/operations/document_decrement.hxx"
#include "core/operations/document_exists.hxx"
#include "core/operations/document_get.hxx"
#include "core/operations/document_get_all_replicas.hxx"
#include "core/operations/document_get_and_lock.hxx"
#include "core/operations/document_get_and_touch.hxx"
#include "core/operations/document_get_any_replica.hxx"
#include "core/operations/document_get_projected.hxx"
#include "core/operations/document_get_replica.hxx"
#include "core/operations/document_increment.hxx"
#include "core/operations/document_insert.hxx"
#include "core/operations/document_lookup_in.hxx"
#include "core/operations/document_lookup_in_all_replicas.hxx"
#include "core/operations/document_lookup_in_any_replica.hxx"
#include "core/operations/document_mutate_in.hxx"
#include "core/operations/document_prepend.hxx"
#include "core/operations/document_query.hxx"
#include "core/operations/document_remove.hxx"
#include "core/operations/document_replace.hxx"
#include "core/operations/document_search.hxx"
#include "core/operations/document_touch.hxx"
#include "core/operations/document_unlock.hxx"
#include "core/operations/document_upsert.hxx"
#include "core/operations/http_noop.hxx"
#include "core/operations/management/analytics_dataset_create.hxx"
#include "core/operations/management/analytics_dataset_drop.hxx"
#include "core/operations/management/analytics_dataset_get_all.hxx"
#include "core/operations/management/analytics_dataverse_create.hxx"
#include "core/operations/management/analytics_dataverse_drop.hxx"
#include "core/operations/management/analytics_get_pending_mutations.hxx"
#include "core/operations/management/analytics_index_create.hxx"
#include "core/operations/management/analytics_index_drop.hxx"
#include "core/operations/management/analytics_index_get_all.hxx"
#include "core/operations/management/analytics_link_connect.hxx"
#include "core/operations/management/analytics_link_create.hxx"
#include "core/operations/management/analytics_link_disconnect.hxx"
#include "core/operations/management/analytics_link_drop.hxx"
#include "core/operations/management/analytics_link_get_all.hxx"
#include "core/operations/management/analytics_link_replace.hxx"
#include "core/operations/management/bucket_create.hxx"
#include "core/operations/management/bucket_describe.hxx"
#include "core/operations/management/bucket_drop.hxx"
#include "core/operations/management/bucket_flush.hxx"
#include "core/operations/management/bucket_get.hxx"
#include "core/operations/management/bucket_get_all.hxx"
#include "core/operations/management/bucket_update.hxx"
#include "core/operations/management/change_password.hxx"
#include "core/operations/management/cluster_describe.hxx"
#include "core/operations/management/cluster_developer_preview_enable.hxx"
#include "core/operations/management/collection_create.hxx"
#include "core/operations/management/collection_drop.hxx"
#include "core/operations/management/collection_update.hxx"
#include "core/operations/management/collections_manifest_get.hxx"
#include "core/operations/management/eventing_deploy_function.hxx"
#include "core/operations/management/eventing_drop_function.hxx"
#include "core/operations/management/eventing_get_all_functions.hxx"
#include "core/operations/management/eventing_get_function.hxx"
#include "core/operations/management/eventing_get_status.hxx"
#include "core/operations/management/eventing_pause_function.hxx"
#include "core/operations/management/eventing_resume_function.hxx"
#include "core/operations/management/eventing_undeploy_function.hxx"
#include "core/operations/management/eventing_upsert_function.hxx"
#include "core/operations/management/freeform.hxx"
#include "core/operations/management/group_drop.hxx"
#include "core/operations/management/group_get.hxx"
#include "core/operations/management/group_get_all.hxx"
#include "core/operations/management/group_upsert.hxx"
#include "core/operations/management/query_index_build.hxx"
#include "core/operations/management/query_index_build_deferred.hxx"
#include "core/operations/management/query_index_create.hxx"
#include "core/operations/management/query_index_drop.hxx"
#include "core/operations/management/query_index_get_all.hxx"
#include "core/operations/management/query_index_get_all_deferred.hxx"
#include "core/operations/management/query_index_wait_for_online.hxx"
#include "core/operations/management/role_get_all.hxx"
#include "core/operations/management/scope_create.hxx"
#include "core/operations/management/scope_drop.hxx"
#include "core/operations/management/scope_get_all.hxx"
#include "core/operations/management/search_get_stats.hxx"
#include "core/operations/management/search_index_analyze_document.hxx"
#include "core/operations/management/search_index_control_ingest.hxx"
#include "core/operations/management/search_index_control_plan_freeze.hxx"
#include "core/operations/management/search_index_control_query.hxx"
#include "core/operations/management/search_index_drop.hxx"
#include "core/operations/management/search_index_get.hxx"
#include "core/operations/management/search_index_get_all.hxx"
#include "core/operations/management/search_index_get_documents_count.hxx"
#include "core/operations/management/search_index_get_stats.hxx"
#include "core/operations/management/search_index_upsert.hxx"
#include "core/operations/management/user_drop.hxx"
#include "core/operations/management/user_get.hxx"
#include "core/operations/management/user_get_all.hxx"
#include "core/operations/management/user_upsert.hxx"
#include "core/operations/management/view_index_drop.hxx"
#include "core/operations/management/view_index_get.hxx"
#include "core/operations/management/view_index_get_all.hxx"
#include "core/operations/management/view_index_upsert.hxx"
#include "core/orphan_reporter.hxx"
#include "core/platform/uuid.h"
#include "core/protocol/client_request.hxx"
#include "core/protocol/cmd_get_cluster_config.hxx"
#include "core/protocol/hello_feature.hxx"
#include "core/query_stream_component.hxx"
#include "core/service_type.hxx"
#include "core/stats/periodic_stats_collector.hxx"
#include "core/tls_verify_mode.hxx"
#include "core/topology/capabilities.hxx"
#include "core/topology/configuration_log.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/threshold_logging_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/connection_string.hxx"
#include "core/utils/deadline.hxx"
#include "core/utils/instance_id.hxx"
#include "core/utils/jwt.hxx"
#include "core/utils/movable_function.hxx"
#include "crud_component.hxx"
#include "dispatcher.hxx"
#include "impl/dns_srv_tracker.hxx"
#include "mozilla_ca_bundle.hxx"
#include "ping_collector.hxx"
#include "ping_reporter.hxx"
#include "tls_context_provider.hxx"

#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/retry_reason.hxx>

#include <asio/executor_work_guard.hpp>
#include <asio/post.hpp>
#include <asio/ssl/verify_mode.hpp>

#include <spdlog/fmt/chrono.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <exception>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#ifdef COUCHBASE_CXX_CLIENT_TLS_KEY_LOG_FILE
#include <fstream>
#endif

#ifndef _WIN32
#include <sys/utsname.h>
#endif

namespace couchbase::core
{
class ping_collector_impl
  : public std::enable_shared_from_this<ping_collector_impl>
  , public diag::ping_reporter
  , public diag::ping_collector
{
  diag::ping_result res_;
  utils::movable_function<void(diag::ping_result)> handler_;
  std::atomic_int expected_{ 0 };
  std::mutex mutex_{};

public:
  /**
   * Counted like a reporter, so the ping cannot complete while pings are still being dispatched.
   * This prevents erroneously returning early when the in-flight pings momentarily drop to 0.
   */
  class dispatch_scope
  {
  public:
    explicit dispatch_scope(std::shared_ptr<ping_collector_impl> collector)
      : collector_{ std::move(collector) }
    {
    }

    dispatch_scope(const dispatch_scope&) = delete;
    dispatch_scope(dispatch_scope&&) = delete;
    auto operator=(const dispatch_scope&) -> dispatch_scope& = delete;
    auto operator=(dispatch_scope&&) -> dispatch_scope& = delete;

    ~dispatch_scope()
    {
      collector_->release();
    }

  private:
    std::shared_ptr<ping_collector_impl> collector_;
  };

  ping_collector_impl(std::string report_id,
                      utils::movable_function<void(diag::ping_result)>&& handler)
    : res_{ std::move(report_id), meta::sdk_id() }
    , handler_(std::move(handler))
  {
  }

  ping_collector_impl(const ping_collector_impl&) = delete;
  ping_collector_impl(ping_collector_impl&&) = delete;
  auto operator=(const ping_collector_impl&) -> ping_collector_impl& = delete;
  auto operator=(ping_collector_impl&&) -> ping_collector_impl& = delete;

  ~ping_collector_impl() override
  {
    invoke_handler();
  }

  [[nodiscard]] auto result() -> diag::ping_result&
  {
    return res_;
  }

  void report(diag::endpoint_ping_info&& info) override
  {
    {
      const std::scoped_lock lock(mutex_);
      res_.services[info.type].emplace_back(std::move(info));
    }
    release();
  }

  auto build_reporter() -> std::shared_ptr<diag::ping_reporter> override
  {
    ++expected_;
    return shared_from_this();
  }

  [[nodiscard]] auto begin_dispatch() -> std::shared_ptr<dispatch_scope>
  {
    ++expected_;
    return std::make_shared<dispatch_scope>(shared_from_this());
  }

private:
  void release()
  {
    if (--expected_ == 0) {
      invoke_handler();
    }
  }

  void invoke_handler()
  {
    utils::movable_function<void(diag::ping_result)> handler{};
    diag::ping_result res{};
    {
      const std::scoped_lock lock(mutex_);
      if (handler_ == nullptr) {
        return;
      }
      handler = std::move(handler_);
      handler_ = nullptr;
      res = std::move(res_);
    }
    handler(std::move(res));
  }
};

namespace
{
// RFC 0087 defines the connection string as system data. One that does not parse cleanly stays user
// data, because open() accepts it, and it can hold a misplaced username or password.
auto
tagged_connection_string(const origin& origin) -> std::string
{
  const auto parsed = utils::parse_connection_string(origin.connection_string());
  const auto text = origin.connection_string_for_log();
  // An origin built from a host and a port has no connection string, which is a parse error.
  if (!text.empty() && (parsed.error.has_value() || !parsed.warnings.empty())) {
    return fmt::format("{}", logger::user_data(text));
  }
  return fmt::format("{}", logger::system_data(text));
}

// Cluster objects open in this process. cluster_impl::open() adds one. close(), a failed open or
// the destructor takes it away again.
std::atomic_size_t open_cluster_count{ 0 };

// The operating system the process runs on, for the startup line.
auto
runtime_platform() -> std::string
{
#ifdef _WIN32
  // The system the SDK was built for: reading the running Windows version needs ntdll.
  return meta::os();
#else
  utsname info{};
  if (uname(&info) < 0) {
    return "unknown";
  }
  return fmt::format("{} {} {}", info.sysname, info.release, info.machine);
#endif
}

// A wait with an optional deadline, held by cluster_impl::defer_until_open() or
// cluster_impl::wait_until(). complete() runs on the IO thread; the destructor runs `resume` on
// whichever thread drops the last reference.
struct deferred_request {
  utils::movable_function<void(std::error_code)> resume{};
  std::mutex deadline_mutex_{};
  std::unique_ptr<asio::steady_timer> deadline{};
  std::atomic_bool completed{ false };
  // Where the entry sits in cluster_impl::deferred_until_open_, while it is there. Guarded by
  // deferred_until_open_mutex_.
  std::optional<std::list<std::shared_ptr<deferred_request>>::iterator> queued{};

  template<typename Handler>
  void arm_deadline(asio::io_context& ctx,
                    std::chrono::steady_clock::time_point expiry,
                    Handler&& on_fire)
  {
    const std::scoped_lock lock(deadline_mutex_);
    if (completed.load(std::memory_order_acquire)) {
      return;
    }
    deadline = std::make_unique<asio::steady_timer>(ctx, expiry);
    deadline->async_wait(std::forward<Handler>(on_fire));
  }

  void cancel_deadline()
  {
    const std::scoped_lock lock(deadline_mutex_);
    if (deadline) {
      deadline->cancel();
    }
  }

  void complete(std::error_code ec)
  {
    if (completed.exchange(true)) {
      return;
    }
    {
      const std::scoped_lock lock(deadline_mutex_);
      if (deadline) {
        // An armed timer keeps the entry and the io_context's work alive until it expires.
        deadline->cancel();
        // The deadline can pass while the IO thread is busy, before the timer callback runs. A
        // request resumed after it would be dispatched with remaining_until()'s floor.
        if (!ec && deadline->expiry() <= std::chrono::steady_clock::now()) {
          ec = errc::common::unambiguous_timeout;
        }
      }
    }
    auto handler = std::move(resume);
    handler(ec);
  }

  // complete() for a thread other than the IO thread: the timer is not touched, and is left to
  // expire or to be destroyed with its io_context.
  void complete_off_io_thread(std::error_code ec)
  {
    if (completed.exchange(true)) {
      return;
    }
    auto handler = std::move(resume);
    if (handler) {
      handler(ec);
    }
  }

  deferred_request() = default;
  deferred_request(const deferred_request&) = delete;
  deferred_request(deferred_request&&) = delete;
  auto operator=(const deferred_request&) -> deferred_request& = delete;
  auto operator=(deferred_request&&) -> deferred_request& = delete;

  // A stopped io_context drops the timer wait and any completion posted to it. The last reference
  // then goes here, and the request completes with cluster_closed rather than never. The timer is
  // not touched: its io_context may be shutting down.
  ~deferred_request()
  {
    try {
      complete_off_io_thread(errc::network::cluster_closed);
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }
  }
};

using utils::remaining_until;

// A durable mutation gets at least this long, counted from when it is issued.
constexpr std::chrono::milliseconds durability_timeout_floor{ 1'500 };

// Whether T has a client_context_id member: a request that can carry one, or a context that reports
// it.
template<typename T, typename = void>
struct has_client_context_id : std::false_type {
};

template<typename T>
struct has_client_context_id<T, std::void_t<decltype(std::declval<T&>().client_context_id)>>
  : std::true_type {
};

template<typename T, typename = void>
struct has_encoded_response_type : std::false_type {
};

template<typename T>
struct has_encoded_response_type<T, std::void_t<typename T::encoded_response_type>>
  : std::true_type {
};

template<typename Request>
auto
is_feature_supported(const Request& /* request */,
                     const configuration_capabilities& /* capabilities */,
                     const cluster_options& /* options */) -> bool
{
  return true;
}

auto
is_feature_supported(const operations::search_request& request,
                     const configuration_capabilities& capabilities,
                     const cluster_options& /* options */) -> bool
{
  if (request.scope_name && !capabilities.supports_scoped_search_indexes()) {
    return false;
  }
  if (request.vector_search && !capabilities.supports_vector_search()) {
    return false;
  }
  // "none" is not behind the score fusion capability
  if (is_score_fusion(request.scoring) && !capabilities.supports_score_fusion()) {
    return false;
  }
  // The capability is checked first, so that the query is only walked when it could be refused.
  if (!capabilities.supports_search_udf_query() && request.uses_custom_script_queries()) {
    return false;
  }

  return true;
}

auto
is_feature_supported(const operations::analytics_request& /*request*/,
                     const configuration_capabilities& capabilities,
                     const cluster_options& options) -> bool
{
  // cppcheck-suppress knownConditionTrueFalse
  if (operations::analytics_request::allow_enterprise_analytics) {
    return true;
  }
  return !capabilities.is_analytics_cluster(options);
}

auto
is_feature_supported(const operations::management::search_index_upsert_request& request,
                     const configuration_capabilities& capabilities,
                     const cluster_options& /* options */) -> bool
{
  return !request.index.is_vector_index() || capabilities.supports_vector_search();
}

#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
// Extract the error_code from a response's error context. KV responses carry a
// key_value_error_context or subdocument_error_context (ec() accessor); the
// query/analytics/search/view/management responses carry a plain error_context::* struct with an
// `ec` field.
inline auto
protostellar_response_ec(const key_value_error_context& ctx) -> std::error_code
{
  return ctx.ec();
}
inline auto
protostellar_response_ec(const subdocument_error_context& ctx) -> std::error_code
{
  return ctx.ec();
}
template<typename Context>
inline auto
protostellar_response_ec(const Context& ctx) -> std::error_code
{
  return ctx.ec;
}

// The cluster's configured timeouts, in the form the component and the retry loop both read them
// from. Assigned per field rather than brace-initialised positionally: every member has the same
// type, so a mis-ordering is not a compile error, and an omitted one silently takes the struct's
// own default instead of the value the caller configured.
inline auto
make_component_timeouts(const cluster_options& options) -> protostellar::component_timeouts
{
  protostellar::component_timeouts timeouts{};
  timeouts.key_value = options.key_value_timeout;
  timeouts.key_value_durable = options.key_value_durable_timeout;
  timeouts.query = options.query_timeout;
  timeouts.analytics = options.analytics_timeout;
  timeouts.search = options.search_timeout;
  timeouts.view = options.view_timeout;
  timeouts.management = options.management_timeout;
  return timeouts;
}

enum class protostellar_retry_wait_outcome {
  expired,
  closed,
  aborted,
};

// Tracks one couchbase2 retry-backoff timer so cluster_impl::finish_close() can cancel it and
// deliver cluster_closed immediately. The single atomic claim guarantees at most one caller
// touches `timer` or `on_complete` after async_wait() returns.
struct protostellar_retry_wait {
  std::optional<asio::steady_timer> timer;
  std::atomic_bool completed{ false };
  utils::movable_function<void(protostellar_retry_wait_outcome)> on_complete{};

  protostellar_retry_wait(asio::io_context& ctx, std::chrono::steady_clock::time_point when)
    : timer(std::in_place, ctx, when)
  {
  }

  protostellar_retry_wait(const protostellar_retry_wait&) = delete;
  protostellar_retry_wait(protostellar_retry_wait&&) = delete;
  auto operator=(const protostellar_retry_wait&) -> protostellar_retry_wait& = delete;
  auto operator=(protostellar_retry_wait&&) -> protostellar_retry_wait& = delete;
  ~protostellar_retry_wait() = default;
};

[[nodiscard]] auto
capped_retry_time(std::chrono::steady_clock::time_point now,
                  std::chrono::milliseconds delay,
                  std::chrono::steady_clock::time_point deadline)
  -> std::chrono::steady_clock::time_point
{
  if (delay <= std::chrono::milliseconds::zero()) {
    return std::min(now, deadline);
  }
  if (deadline <= now) {
    return deadline;
  }
  const auto remaining = io::saturating_steady_remaining(deadline, now);
  const auto remaining_ms = std::chrono::duration_cast<std::chrono::milliseconds>(remaining);
  if (delay > remaining_ms) {
    return deadline;
  }
  return std::min(io::saturating_steady_expiry(now, delay), deadline);
}

template<class Request>
auto
make_protostellar_kv_closed_response(const Request& request) -> typename Request::response_type
{
  return request.make_response(make_key_value_error_context(errc::network::cluster_closed,
                                                            request.id,
                                                            request.retries.retry_attempts(),
                                                            request.retries.retry_reasons()),
                               typename Request::encoded_response_type{});
}

template<class Request>
auto
make_protostellar_http_closed_response(Request& request, const retry_request& retries) ->
  typename Request::response_type
{
  using response_type = typename Request::response_type;
  using error_context_type = decltype(response_type::ctx);
  error_context_type ctx{};
  ctx.ec = errc::network::cluster_closed;
  ctx.retry_attempts = retries.retry_attempts();
  ctx.retry_reasons = retries.retry_reasons();
  if constexpr (has_client_context_id<Request>::value &&
                has_client_context_id<error_context_type>::value) {
    ctx.client_context_id = request.client_context_id.value_or(std::string{});
  }
  if constexpr (has_encoded_response_type<Request>::value) {
    return request.make_response(std::move(ctx), typename Request::encoded_response_type{});
  } else {
    return response_type{ std::move(ctx) };
  }
}
#endif
[[nodiscard]] auto
kv_nodes_from_config(const topology::configuration& config,
                     const std::string& network,
                     bool enable_tls) -> origin::node_list
{
  origin::node_list config_nodes;
  config_nodes.reserve(config.nodes.size());
  for (const auto& node : config.nodes) {
    const auto kv_port = node.port_or(network, service_type::key_value, enable_tls, 0);
    if (kv_port != 0) {
      config_nodes.emplace_back(node.hostname_for(network), std::to_string(kv_port));
    }
  }
  return config_nodes;
}
} // namespace

#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
// Whether the couchbase2 component can carry this request, answered by asking whether it has an
// execute() overload for it.
//
// The alternative -- a hand-maintained list of request types -- has to agree with the overload set
// and nothing checks that it does. A type in the list with no overload fails to compile, so that
// half is safe; an overload with no entry in the list is silently unreachable, and that is how
// query_index_build_deferred_request came to be wired to a gateway RPC that no caller could
// reach. Detecting the overload makes the list *be* the overload set.
template<typename Request, typename = void>
struct component_routes : std::false_type {
};

template<typename Request>
struct component_routes<
  Request,
  std::void_t<decltype(std::declval<protostellar::component&>().execute(
    std::declval<Request>(),
    std::declval<utils::movable_function<void(typename Request::response_type)>>()))>>
  : std::true_type {
};
#endif

class cluster_impl : public std::enable_shared_from_this<cluster_impl>
{
public:
  explicit cluster_impl(asio::io_context& ctx)
    : ctx_(ctx)
    , work_(asio::make_work_guard(ctx_))
    , session_manager_(std::make_shared<io::http_session_manager>(id_, ctx_, tls_, origin_))
    , gcccp_push_coordinator_(ctx_)
  {
  }

  cluster_impl(const cluster_impl&) = delete;
  cluster_impl(cluster_impl&&) = delete;
  auto operator=(const cluster_impl&) -> cluster_impl& = delete;
  auto operator=(cluster_impl&&) -> cluster_impl& = delete;

  // A cluster destroyed without close() is no longer open.
  ~cluster_impl()
  {
    release_open_count();
  }

  auto io_context() -> asio::io_context&
  {
    return ctx_;
  }

  void configure_tls_options(const cluster_options& options,
                             bool has_capella_host,
                             const std::shared_ptr<asio::ssl::context>& ctx) const
  {
    asio::ssl::context::options tls_options =
      asio::ssl::context::default_workarounds | // various bug workarounds that should be rather
                                                // harmless
      asio::ssl::context::no_sslv2 |            // published: 1995, deprecated: 2011
      asio::ssl::context::no_sslv3;             // published: 1996, deprecated: 2015
    if (options.tls_disable_deprecated_protocols) {
      tls_options |= asio::ssl::context::no_tlsv1 |  // published: 1999, deprecated: 2021
                     asio::ssl::context::no_tlsv1_1; // published: 2006, deprecated: 2021
    }
    if (options.tls_disable_v1_2 || has_capella_host) {
      tls_options |= asio::ssl::context::no_tlsv1_2; // published: 2008, still in use
    }
    ctx->set_options(tls_options);
    const auto effective_verify = effective_tls_verify_mode(options.tls_verify, has_capella_host);
    switch (effective_verify) {
      case tls_verify_mode::none:
        ctx->set_verify_mode(asio::ssl::verify_none);
        break;

      case tls_verify_mode::peer:
        ctx->set_verify_mode(asio::ssl::verify_peer);
        break;
    }

#ifdef COUCHBASE_CXX_CLIENT_TLS_KEY_LOG_FILE
    SSL_CTX_set_keylog_callback(ctx->native_handle(), [](const SSL* /* ssl */, const char* line) {
      std::ofstream keylog(COUCHBASE_CXX_CLIENT_TLS_KEY_LOG_FILE,
                           std::ios::out | std::ios::app | std::ios::binary);
      keylog << std::string_view(line) << '\n';
    });
    CB_LOG_CRITICAL("COUCHBASE_CXX_CLIENT_TLS_KEY_LOG_FILE was set to \"{}\" during build, all TLS "
                    "keys will be logged "
                    "for network analysis "
                    "(https://wiki.wireshark.org/TLS). DO NOT USE THIS BUILD IN PRODUCTION",
                    COUCHBASE_CXX_CLIENT_TLS_KEY_LOG_FILE);
#endif
  }

  auto configure_tls_context(const std::shared_ptr<asio::ssl::context>& ctx,
                             const cluster_options& options,
                             const cluster_credentials& credentials,
                             bool has_capella_host) const -> std::error_code
  {
    configure_tls_options(options, has_capella_host, ctx);

    if (options.trust_certificate.empty() && options.trust_certificate_value.empty()) {
      // trust certificate is not explicitly specified
      CB_LOG_DEBUG(R"([{}]: use default CA for TLS verify)", id_);
      std::error_code ec{};

      ctx->set_default_verify_paths(ec);
      if (ec) {
        CB_LOG_WARNING(R"([{}]: failed to load system CAs: {})", id_, ec.message());
      }

      ctx->add_certificate_authority(
        asio::const_buffer(couchbase::core::default_ca::capellaCaCert,
                           strlen(couchbase::core::default_ca::capellaCaCert)),
        ec);

      if (ec) {
        CB_LOG_WARNING("[{}]: unable to load default CAs: {}", id_, ec.message());
        // we don't consider this fatal and try to continue without it
      }

      if (const auto certificates = default_ca::mozilla_ca_certs();
          !options.disable_mozilla_ca_certificates && !certificates.empty()) {
        CB_LOG_DEBUG("[{}]: loading {} CA certificates from Mozilla bundle. Update date: \"{}\", "
                     "SHA256: \"{}\"",
                     id_,
                     certificates.size(),
                     default_ca::mozilla_ca_certs_date(),
                     default_ca::mozilla_ca_certs_sha256());
        for (const auto& cert : certificates) {
          ctx->add_certificate_authority(asio::const_buffer(cert.body.data(), cert.body.size()),
                                         ec);
          if (ec) {
            CB_LOG_WARNING("[{}]: unable to load CA \"{}\" from Mozilla bundle: {}",
                           id_,
                           cert.authority,
                           ec.message());
          }
        }
      }
    } else { // trust certificate is explicitly specified
      std::error_code ec{};
      // load only the explicit certificate
      // system and default capella certificates are not loaded
      if (!options.trust_certificate_value.empty()) {
        CB_LOG_DEBUG(R"([{}]: use TLS certificate passed through via options object)", id_);
        ctx->add_certificate_authority(asio::const_buffer(options.trust_certificate_value.data(),
                                                          options.trust_certificate_value.size()),
                                       ec);
        if (ec) {
          CB_LOG_WARNING(
            "[{}]: unable to load CA passed via options object: {}", id_, ec.message());
        }
      }
      if (!options.trust_certificate.empty()) {
        CB_LOG_DEBUG(R"([{}]: use TLS verify file: "{}")", id_, options.trust_certificate);
        ctx->load_verify_file(options.trust_certificate, ec);
        if (ec) {
          CB_LOG_ERROR("[{}]: unable to load verify file \"{}\": {}",
                       id_,
                       options.trust_certificate,
                       ec.message());
          return ec;
        }
      }
    }
    if (credentials.uses_certificate()) {
      std::error_code ec{};
      CB_LOG_DEBUG(R"([{}]: use TLS certificate chain: "{}")", id_, credentials.certificate_path);
      ctx->use_certificate_chain_file(credentials.certificate_path, ec);
      if (ec) {
        CB_LOG_ERROR("[{}]: unable to load certificate chain \"{}\": {}",
                     id_,
                     credentials.certificate_path,
                     ec.message());
        return ec;
      }
      CB_LOG_DEBUG(R"([{}]: use TLS private key: "{}")", id_, credentials.key_path);
      ctx->use_private_key_file(credentials.key_path, asio::ssl::context::file_format::pem, ec);
      if (ec) {
        CB_LOG_ERROR(
          "[{}]: unable to load private key \"{}\": {}", id_, credentials.key_path, ec.message());

        return ec;
      }
    }
    return {};
  }

  void open(couchbase::core::origin origin,
            utils::movable_function<void(std::error_code)>&& handler)
  {
    if (stopped_) {
      return handler(errc::network::cluster_closed);
    }
    if (origin.get_nodes().empty()) {
      mark_stopped_without_open();
      return handler(errc::common::invalid_argument);
    }
    if (const auto& options = origin.options().periodic_stats; !stats::is_valid(options)) {
      CB_LOG_ERROR("[{}]: invalid periodic statistics options: interval={}ms (minimum {}ms), "
                   "sub_windows={} (each at least 1s)",
                   id_,
                   options.interval.count(),
                   periodic_stats_options::minimum_interval.count(),
                   options.sub_windows);
      // Through close(), so that the handler runs on the io_context, which still has work then. The
      // public cluster posts its own teardown from the handler.
      return close([handler = std::move(handler)]() mutable {
        handler(errc::common::invalid_argument);
      });
    }

    {
      const std::scoped_lock lock(origin_mutex_);
      origin_ = std::move(origin);
    }
    apply_log_redaction();
    if (const auto& warning = origin_.options().logging_disabled_warning; !warning.empty()) {
      logger::warn_if_logging_disabled(warning);
    }
    io::warn_if_tcp_user_timeout_mismatches_keep_alive(
      io::make_tcp_socket_options(origin_.options()));
    const auto open_clusters = acquire_open_count();
    if (!open_clusters.has_value()) {
      return handler(errc::network::cluster_closed);
    }
    // RFC 0087 "SDK startup": the instance is id_, as the client half of the HELLO connection ID.
    const auto wrapper = meta::wrapper_sdk_id();
    const auto cpus = std::thread::hardware_concurrency();
    CB_LOG_INFO(R"(SDK started: {}couchbase-cxx-client {} ({}), os="{}", cpus={}, instance={}, )"
                R"(open_clusters={}, connection_string="{}", config={})",
                wrapper.empty() ? wrapper : wrapper + ", ",
                meta::sdk_semver(),
                meta::sdk_build_info_short(),
                runtime_platform(),
                cpus == 0 ? std::string{ "unknown" } : std::to_string(cpus),
                id_,
                open_clusters.value(),
                tagged_connection_string(origin_),
                logger::user_data(origin_.to_json()));
    if (const auto limit = origin_.options().max_allowed_instances;
        limit > 0 && open_clusters.value() > limit) {
      CB_LOG_WARNING(
        "[{}]: {} cluster objects are now open at once, above the warning limit of {}. "
        "This may be a resource leak: reuse a single cluster object, and close each "
        "one when it is no longer needed. If this many is intended, raise the limit "
        "with the max_allowed_instances option, or set it to 0 to disable this warning.",
        id_,
        open_clusters.value(),
        limit);
    }
    const auto warned_about_capella = warn_if_capella_without_tls();
    // The scheme is recognised in every build; only the ability to serve it is conditional. The
    // parser stays identical either way, so no API or ABI depends on the build mode -- a build
    // without couchbase2 support answers with a named error instead of attempting an MCBP handshake
    // against the gateway's gRPC port, which surfaced as an unrelated bootstrap timeout.
    if (origin_.uses_protostellar()) {
#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
      return open_protostellar(std::move(handler));
#else
      CB_LOG_ERROR(
        R"([{}]: cannot open "{}": this build has no couchbase2 support )"
        "(COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2 is off), so the couchbase2:// scheme cannot be "
        "served.",
        id_,
        tagged_connection_string(origin_));
      release_open_count();
      mark_stopped_without_open();
      return handler(errc::common::feature_not_available);
#endif
    }
    {
      const std::scoped_lock lock(deferred_until_open_mutex_);
      opening_ = true;
    }
    if (!setup_observability()) {
      run_deferred_until_open();
      return handler(errc::network::cluster_closed);
    }
    if (origin_.options().enable_dns_srv) {
      auto [hostname, port] = origin_.next_address();
      auto tracker = std::make_shared<impl::dns_srv_tracker>(
        ctx_, hostname, origin_.options().dns_config, origin_.options().enable_tls);
      tracker->set_current_seeds(origin_.get_node_addresses());
      tracker->on_refresh([weak_self = weak_from_this()](origin::node_list nodes) {
        if (auto self = weak_self.lock(); self != nullptr) {
          self->rebootstrap_from_seeds(std::move(nodes));
        }
      });
      utils::movable_function<void(std::error_code)> rejected{};
      {
        // close() completes the open itself rather than waiting out the lookup.
        const std::scoped_lock lock(dns_srv_open_handler_mutex_);
        if (stopped_.load(std::memory_order_acquire)) {
          rejected = std::move(handler);
        } else {
          dns_srv_tracker_ = tracker;
          dns_srv_open_handler_ = std::move(handler);
        }
      }
      if (rejected) {
        tracker->clear_refresh_callback();
        run_deferred_until_open();
        return rejected(errc::network::cluster_closed);
      }
      return asio::post(
        ctx_,
        [self = shared_from_this(),
         tracker = std::move(tracker),
         hostname = std::move(hostname),
         warned_about_capella]() mutable {
          return tracker->get_srv_nodes(
            [self, tracker, hostname = std::move(hostname), warned_about_capella](
              origin::node_list nodes, std::error_code /* ec */) mutable {
              auto open_handler = self->take_dns_srv_open_handler();
              if (!open_handler) {
                return;
              }
              // A lookup that finds nothing, times out or fails leaves `nodes` empty, and the
              // hostname from the connection string stays the seed node.
              if (!nodes.empty()) {
                const std::scoped_lock lock(self->origin_mutex_);
                self->origin_.set_nodes(std::move(nodes));
                tracker->set_current_seeds(self->origin_.get_node_addresses());
                CB_LOG_DEBUG(
                  "replace list of bootstrap nodes with addresses from DNS SRV of \"{}\": [{}]",
                  logger::system_data(hostname),
                  logger::system_data_list(self->origin_.get_node_addresses(),
                                           logger::list_entries::quoted));
              }
              // The records can name Capella hosts that the connection string does not.
              if (!warned_about_capella) {
                self->warn_if_capella_without_tls();
              }
              return self->do_open(std::move(open_handler));
            });
        });
    }
    do_open(std::move(handler));
  }

  // Runs `resume` once: with the error that `start` reports through the completion it is given, or
  // with unambiguous_timeout when `deadline` passes first. A success reported after `deadline` is a
  // timeout too. `resume` runs on the IO thread while the cluster is open. After close() the IO
  // thread may never run again, so a stopped cluster completes at once with cluster_closed, and a
  // wait that reports after close() runs `resume` on the thread that reports.
  template<typename Start>
  void wait_until(std::chrono::steady_clock::time_point deadline,
                  utils::movable_function<void(std::error_code)>&& resume,
                  Start&& start)
  {
    if (stopped_) {
      return resume(errc::network::cluster_closed);
    }
    auto entry = std::make_shared<deferred_request>();
    entry->resume = std::move(resume);
    entry->arm_deadline(ctx_, deadline, [entry](std::error_code ec) {
      if (ec != asio::error::operation_aborted) {
        entry->complete(errc::common::unambiguous_timeout);
      }
    });
    // Held weakly: `start` may keep this completion after the wait ends, as a bucket's queue of
    // configuration waiters does. The pending timer keeps the entry alive until it completes.
    std::forward<Start>(start)(
      [self = shared_from_this(),
       weak_entry = std::weak_ptr<deferred_request>(entry)](std::error_code ec) {
        auto entry = weak_entry.lock();
        if (!entry) {
          return;
        }
        if (self->ctx_.get_executor().running_in_this_thread()) {
          return entry->complete(ec);
        }
        // A wait that started just before close() can report after the IO thread has stopped, and
        // a stopped io_context keeps what is posted to it without running it.
        if (self->stopped_) {
          entry->complete_off_io_thread(ec);
          // The armed timer would keep the io_context busy until the deadline; dropped if it
          // stopped.
          return asio::post(self->ctx_, [entry] {
            entry->cancel_deadline();
          });
        }
        asio::post(self->ctx_, [entry, ec] {
          entry->complete(ec);
        });
      });
  }

  void open_bucket_until(const std::string& bucket_name,
                         std::chrono::steady_clock::time_point deadline,
                         utils::movable_function<void(std::error_code)>&& handler)
  {
    wait_until(deadline, std::move(handler), [&](auto&& done) {
      open_bucket(bucket_name, std::forward<decltype(done)>(done));
    });
  }

  void open_bucket(const std::string& bucket_name,
                   utils::movable_function<void(std::error_code)>&& handler)
  {
    if (stopped_) {
      return handler(errc::network::cluster_closed);
    }
    if (is_protostellar()) {
      // couchbase2 has no bucket bootstrap. Opening one would dial the gateway over MCBP, which it
      // does not serve, and fail with unambiguous_timeout only at bootstrap_timeout.
      return handler(errc::common::feature_not_available);
    }
    if (defer_until_open([&] {
          return [self = shared_from_this(), bucket_name, handler = std::move(handler)](
                   std::error_code /* no deadline */) mutable {
            self->open_bucket(bucket_name, std::move(handler));
          };
        })) {
      return;
    }
    if (find_bucket_by_name(bucket_name) != nullptr) {
      return handler({});
    }
    std::vector<protocol::hello_feature> known_features;
    couchbase::core::origin bucket_origin{};
    std::optional<topology::configuration> known_cluster_config{};
    std::uint64_t creds_epoch{ 0 };
    std::uint64_t snapshot_generation{ 0 };
    bool prefer_origin_seeds{ false };
    {
      const std::scoped_lock origin_lock(origin_mutex_);
      creds_epoch = credentials_epoch_.load(std::memory_order_acquire);
      bucket_origin = origin_;
      known_cluster_config = cluster_config_;
      snapshot_generation = rebootstrap_generation_;
      prefer_origin_seeds = pending_forced_reset_generation_ != 0 &&
                            pending_forced_reset_generation_ == rebootstrap_generation_;
    }
    std::optional<io::mcbp_session> cluster_session{};
    if (!prefer_origin_seeds) {
      const std::scoped_lock session_lock(update_credentials_mutex_);
      cluster_session = session_;
    }
    if (cluster_session && cluster_session->has_config()) {
      known_features = cluster_session->supported_features();
      if (const auto config = cluster_session->config(); config.has_value()) {
        bucket_origin = { bucket_origin, config.value() };
      }
    } else if (!prefer_origin_seeds && known_cluster_config.has_value()) {
      origin::node_list candidates{};
      std::set<std::string> seen_addrs{};
      auto append_candidate = [&](const std::string& host, const std::string& port_str) {
        if (seen_addrs.insert(fmt::format("{}:{}", host, port_str)).second) {
          candidates.emplace_back(host, port_str);
        }
      };
      const auto& network = bucket_origin.options().network;
      const bool enable_tls = bucket_origin.options().enable_tls;
      for (const auto& node : known_cluster_config->nodes) {
        const auto kv_port = node.port_or(network, service_type::key_value, enable_tls, 0);
        if (kv_port != 0) {
          append_candidate(node.hostname_for(network), std::to_string(kv_port));
        }
      }
      auto fallback = bucket_origin;
      fallback.restart();
      while (!fallback.exhausted()) {
        const auto [host, port_str] = fallback.next_address();
        append_candidate(host, port_str);
      }
      if (!candidates.empty()) {
        bucket_origin.set_nodes(std::move(candidates));
      }
    }

    auto new_bucket = std::make_shared<bucket>(id_,
                                               ctx_,
                                               tls_,
                                               tracer_,
                                               meter_,
                                               orphan_reporter_,
                                               app_telemetry_meter_,
                                               bucket_name,
                                               std::move(bucket_origin),
                                               std::move(known_features),
                                               dns_srv_tracker_,
                                               stats_collector_);
    new_bucket->on_configuration_update(std::make_shared<cluster_config_tracker>(weak_from_this()));
    new_bucket->on_config_push_router(make_config_push_router());

    std::shared_ptr<bucket> b{};
    bool cluster_stopped{ false };
    {
      const std::scoped_lock lock(buckets_mutex_);
      if (stopped_) {
        cluster_stopped = true;
      } else if (buckets_.try_emplace(bucket_name, new_bucket).second) {
        b = std::move(new_bucket);
      }
    }
    if (cluster_stopped) {
      return handler(errc::network::cluster_closed);
    }
    if (b == nullptr) {
      return handler({});
    }

    // Sync credentials when a rotation overlapped the snapshot; release origin_mutex_ before
    // updating the bucket.
    while (credentials_epoch_.load(std::memory_order_acquire) != creds_epoch) {
      cluster_credentials latest_creds{};
      {
        const std::scoped_lock origin_lock(origin_mutex_);
        creds_epoch = credentials_epoch_.load(std::memory_order_acquire);
        latest_creds = origin_.credentials();
      }
      b->update_credentials(std::move(latest_creds));
    }
    b->bootstrap([self = shared_from_this(),
                  b,
                  bucket_name,
                  snapshot_generation,
                  prefer_origin_seeds,
                  handler = std::move(handler)](std::error_code ec,
                                                const topology::configuration& config) mutable {
      if (ec) {
        bool removed{ false };
        {
          const std::scoped_lock lock(self->buckets_mutex_);
          if (auto it = self->buckets_.find(bucket_name);
              it != self->buckets_.end() && it->second == b) {
            self->buckets_.erase(it);
            self->closing_buckets_.insert(b);
            removed = true;
          }
        }
        if (removed) {
          self->fire_bucket_close_hooks(bucket_name);
          b->close([self, b]() {
            const std::scoped_lock lock(self->buckets_mutex_);
            self->closing_buckets_.erase(b);
          });
        }
      } else {
        // Fence bootstrap commits to the generation that built bucket_origin so an older-cluster
        // reply cannot consume a newer generation's pending forced reset.
        self->update_cluster_config(config,
                                    /* is_initial */ false,
                                    /* allow_forced_reset */ prefer_origin_seeds,
                                    /* expected_generation */ snapshot_generation);
      }
      handler(ec);
    });
  }

  void close_bucket(const std::string& bucket_name,
                    utils::movable_function<void(std::error_code)>&& handler)
  {
    if (stopped_) {
      return handler(errc::network::cluster_closed);
    }
    fire_bucket_close_hooks(bucket_name);
    std::shared_ptr<bucket> b{};
    {
      const std::scoped_lock lock(buckets_mutex_);

      if (auto ptr = buckets_.find(bucket_name); ptr != buckets_.end()) {
        b = std::move(ptr->second);
        buckets_.erase(ptr);
        closing_buckets_.insert(b);
      }
    }
    if (b != nullptr) {
      b->close([self = shared_from_this(), b, handler = std::move(handler)]() mutable {
        struct erase_guard {
          std::shared_ptr<cluster_impl> owner{};
          std::shared_ptr<bucket> entry{};
          ~erase_guard()
          {
            if (owner && entry) {
              const std::scoped_lock lock(owner->buckets_mutex_);
              owner->closing_buckets_.erase(entry);
            }
          }
        };
        const erase_guard guard{ std::move(self), std::move(b) };
        handler({});
      });
      return;
    }
    return handler({});
  }

  auto update_credentials(const cluster_credentials& auth) -> core::error
  {
    std::vector<io::mcbp_session> sessions_to_reauth{};
    bool verification_turned_off{ false };
    auto result = apply_credentials(auth, sessions_to_reauth, verification_turned_off);
    if (!result.ec) {
      // Before the reauthentication, so a line about its failure follows this one.
      log_credentials_updated(auth);
      if (verification_turned_off) {
        warn_verification_disabled();
      }
      for (auto& session : sessions_to_reauth) {
        session.reauthenticate();
      }
    }
    return result;
  }

  static auto describe_jwt_expiry(const std::string& token) -> std::string
  {
    constexpr auto unknown = "expiry unknown";
    const auto expiry = utils::jwt_expiry(token);
    if (!expiry.has_value()) {
      return unknown;
    }
    try {
      return fmt::format("expires {:%Y-%m-%dT%H:%M:%SZ}",
                         fmt::gmtime(std::chrono::system_clock::to_time_t(*expiry)));
    } catch (const fmt::format_error&) {
      // gmtime() fails for a time the platform cannot convert: on Windows, one before 1970 or after
      // the year 3000.
      return unknown;
    }
  }

  // The caller holds neither update_credentials_mutex_ nor origin_mutex_.
  void log_credentials_updated(const cluster_credentials& auth) const noexcept
  {
    try {
      if (auth.uses_jwt()) {
        CB_LOG_INFO(
          "[{}]: Credentials updated: JWT ({})", id_, describe_jwt_expiry(auth.jwt_token));
      } else if (auth.uses_certificate()) {
        CB_LOG_INFO("[{}]: Credentials updated: client certificate", id_);
      } else {
        CB_LOG_INFO("[{}]: Credentials updated: user [{}]", id_, logger::user_data(auth.username));
      }
    } catch (...) { // NOLINT(bugprone-empty-catch)
      // The update has been applied; a failure to describe it does not change its result.
    }
  }

  // Adds the sessions that the caller must reauthenticate to `sessions_to_reauth`. Sets
  // `verification_turned_off` when the caller must warn that verification is disabled.
  auto apply_credentials(const cluster_credentials& auth,
                         std::vector<io::mcbp_session>& sessions_to_reauth,
                         bool& verification_turned_off) -> core::error
  {
    cluster_options tls_options{};
    bool capella_host{ false };
    {
      // origin_mutex_ as well: while open() bootstraps, the IO thread writes origin_.
      const std::scoped_lock lock(update_credentials_mutex_, origin_mutex_);
      if (stopped_) {
        return { errc::network::cluster_closed, {} };
      }

      const auto old_credentials = origin_.credentials();
      if (!old_credentials.is_same_type(auth)) {
        return { errc::common::invalid_argument,
                 "Cannot change authenticator type when updating credentials" };
      }

#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
      if (is_protostellar()) {
        // gRPC binds mTLS client certificates to the channel at open time; only per-call
        // authorization metadata (password and JWT) updates live.
        if (auth.uses_certificate()) {
          return { errc::common::feature_not_available,
                   "Updating certificate credentials is not supported on couchbase2" };
        }
        origin_.update_credentials(auth);
        if (auto component = protostellar_component(); component) {
          component->update_credentials(auth);
        }
        return {};
      }
#endif

      if (!auth.requires_tls()) {
        origin_.update_credentials(auth);
        credentials_epoch_.fetch_add(1, std::memory_order_acq_rel);

        // Separately update bucket and mcbp sessions as they have their own copies of the origin
        for_each_bucket([&auth](const std::shared_ptr<bucket>& bucket) {
          bucket->update_credentials(auth);
        });
        for_each_mcbp_session([&auth](auto& session) {
          session.update_credentials(auth);
        });
        return {};
      }

      tls_options = origin_.options();
      capella_host = has_capella_host();
    }

    for (;;) {
      // Configure the TLS context unlocked so CA/cert loading and its log callbacks run outside
      // update_credentials_mutex_ and origin_mutex_.
      const auto new_ctx = std::make_shared<asio::ssl::context>(asio::ssl::context::tls_client);
      if (const auto ec = configure_tls_context(new_ctx, tls_options, auth, capella_host); ec) {
        return { ec, {} };
      }

      const std::scoped_lock lock(update_credentials_mutex_, origin_mutex_);
      if (stopped_) {
        return { errc::network::cluster_closed, {} };
      }
      if (const bool current_capella_host = has_capella_host();
          current_capella_host != capella_host) {
        capella_host = current_capella_host;
        continue;
      }

      origin_.update_credentials(auth);
      credentials_epoch_.fetch_add(1, std::memory_order_acq_rel);

      // Separately update bucket and mcbp sessions as they have their own copies of the origin
      for_each_bucket([&auth](const std::shared_ptr<bucket>& bucket) {
        bucket->update_credentials(auth);
      });
      for_each_mcbp_session([&auth, &sessions_to_reauth](auto& session) {
        session.update_credentials(auth);
        if (auth.uses_jwt()) {
          sessions_to_reauth.push_back(session);
        }
      });

      // Atomically swap the TLS context. KV sessions keep the one they connected with.
      tls_.set_ctx(new_ctx);
      // A pooled HTTP connection presents the certificate it was opened with. A password or JWT is
      // sent with each request.
      if (auth.uses_certificate()) {
        session_manager_->retire_sessions();
      }
      // The cluster configuration can replace the Capella hostnames that do_open() saw, and the new
      // context then does not verify.
      verification_turned_off =
        effective_tls_verify_mode(tls_options.tls_verify, capella_host) == tls_verify_mode::none &&
        verification_reported_enforced_.exchange(false);
      return {};
    }
  }

  void execute(
    operations::management::query_index_wait_for_online_request request,
    utils::movable_function<void(operations::management::query_index_wait_for_online_response)>&&
      handler)
  {
    if (stopped_) {
      operations::management::query_index_wait_for_online_response response{};
      response.ctx.client_context_id = request.client_context_id.value_or(std::string{});
      response.ctx.ec = errc::network::cluster_closed;
      return handler(std::move(response));
    }
#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
    if (is_protostellar()) {
      return execute_protostellar_http(std::move(request), std::move(handler));
    }
#endif
    operations::management::query_index_wait_for_online_response response{};
    response.ctx.client_context_id = request.client_context_id.value_or(std::string{});
    response.ctx.ec = errc::common::feature_not_available;
    asio::post(ctx_, [handler = std::move(handler), response = std::move(response)]() mutable {
      handler(std::move(response));
    });
  }

  template<class Request,
           class Handler,
           typename std::enable_if_t<
             !std::is_same_v<typename Request::encoded_request_type, io::http_request>,
             int> = 0>
  void execute(Request request, Handler&& handler)
  {
    using response_type = typename Request::encoded_response_type;
    if (stopped_) {
      return handler(request.make_response(
        make_key_value_error_context(errc::network::cluster_closed, request.id), response_type{}));
    }
#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
    if (is_protostellar()) {
      if constexpr (protostellar::component_supports_v<Request>) {
        execute_protostellar(std::move(request), std::forward<Handler>(handler));
        return;
      } else {
        return handler(request.make_response(
          make_key_value_error_context(errc::common::feature_not_available, request.id),
          response_type{}));
      }
    }
#endif
    auto timeout = request.timeout.value_or(default_timeout_for(service_type::key_value));
    if constexpr (io::mcbp_traits::supports_durability_v<Request>) {
      if (request.durability_level != durability_level::none) {
        if (!request.timeout) {
          timeout = origin_.options().key_value_durable_timeout;
        }
        if (timeout < durability_timeout_floor) {
          CB_LOG_DEBUG(
            R"(Timeout is too low for operation with durability, increasing to sensible value. key="{}", timeout={}ms, floor={}ms)",
            logger::document(request.id),
            timeout.count(),
            durability_timeout_floor.count());
          timeout = durability_timeout_floor;
        }
      }
    }
    execute_until(
      std::move(request), io::saturating_steady_expiry(timeout), std::forward<Handler>(handler));
  }

  // A key-value request's timeout counts from when it was issued: waiting for the bootstrap or for
  // the bucket to open spends it, and the command gets only what is left. Past `deadline` the
  // request gets unambiguous_timeout and is not dispatched.
  template<class Request, class Handler>
  void execute_until(Request request,
                     std::chrono::steady_clock::time_point deadline,
                     Handler&& handler)
  {
    using response_type = typename Request::encoded_response_type;
    if (stopped_) {
      return handler(request.make_response(
        make_key_value_error_context(errc::network::cluster_closed, request.id), response_type{}));
    }
    auto resume = [&] {
      return [self = shared_from_this(),
              deadline,
              request = std::move(request),
              handler = std::forward<Handler>(handler)](std::error_code ec) mutable {
        if (ec) {
          return handler(
            request.make_response(make_key_value_error_context(ec, request.id), response_type{}));
        }
        self->execute_until(std::move(request), deadline, std::move(handler));
      };
    };
    if (defer_until_open(resume, deadline)) {
      return;
    }
    if (auto bucket = find_bucket_by_name(request.id.bucket()); bucket != nullptr) {
      request.timeout = remaining_until(deadline);
      return bucket->execute(std::move(request), std::forward<Handler>(handler));
    }
    if (request.id.bucket().empty()) {
      return handler(request.make_response(
        make_key_value_error_context(errc::common::bucket_not_found, request.id), response_type{}));
    }
    auto bucket_name = request.id.bucket();
    open_bucket_until(bucket_name, deadline, resume());
  }

  template<class Request,
           class Handler,
           typename std::enable_if_t<
             std::is_same_v<typename Request::encoded_request_type, io::http_request>,
             int> = 0>
  void execute(Request request, Handler&& handler)
  {
    using response_type = typename Request::encoded_response_type;
    if (stopped_) {
      using full_response_type = typename Request::response_type;
      using error_context_type = decltype(full_response_type::ctx);
      error_context_type ctx{ errc::network::cluster_closed };
      if constexpr (has_client_context_id<Request>::value &&
                    has_client_context_id<error_context_type>::value) {
        ctx.client_context_id = request.client_context_id.value_or(std::string{});
      }
      return handler(request.make_response(std::move(ctx), response_type{}));
    }
#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
    if (is_protostellar()) {
      if constexpr (component_routes<Request>::value) {
        // Query/analytics/search/view/management requests carry no retry_context on the request, so
        // execute_protostellar_http supplies the retry state and re-dispatches a retryable
        // (service_not_available) response under the same overall-deadline bound as the KV path.
        execute_protostellar_http(std::move(request), std::forward<Handler>(handler));
        return;
      } else {
        // Remaining management ops over couchbase2 are not wired yet. Reject cleanly rather than
        // falling through to the MCBP session manager, which is never bootstrapped on this path.
        return handler(
          request.make_response({ errc::common::feature_not_available }, response_type{}));
      }
    }
#endif
    // The request's timeout counts from now, not from the end of the bootstrap.
    if (const auto deadline =
          io::saturating_steady_expiry(request.timeout.value_or(default_timeout_for(request.type)));
        defer_until_open(
          [&] {
            return [self = shared_from_this(),
                    deadline,
                    request = std::move(request),
                    handler = std::forward<Handler>(handler)](std::error_code ec) mutable {
              if (ec) {
                auto response = request.make_response({ ec }, response_type{});
                if constexpr (has_client_context_id<Request>::value &&
                              has_client_context_id<decltype(response.ctx)>::value) {
                  // The caller's id, or a generated one, as a dispatched request carries.
                  response.ctx.client_context_id = request.client_context_id.has_value()
                                                     ? *request.client_context_id
                                                     : uuid::to_string(uuid::random());
                }
                return handler(std::move(response));
              }
              request.timeout = remaining_until(deadline);
              self->execute(std::move(request), std::move(handler));
            };
          },
          deadline)) {
      return;
    }
    // cppcheck-suppress knownConditionTrueFalse
    if (!is_feature_supported(
          request, session_manager_->configuration_capabilities(), origin_.options())) {
      return handler(
        request.make_response({ errc::common::feature_not_available }, response_type{}));
    }
    if constexpr (operations::is_compound_operation_v<Request>) {
      return request.execute(shared_from_this(), std::forward<Handler>(handler));
    } else {
      return session_manager_->execute(std::move(request), std::forward<Handler>(handler));
    }
  }

  template<class Request,
           class Handler,
           typename std::enable_if_t<
             std::is_same_v<typename Request::encoded_request_type, io::http_request>,
             int> = 0>
  void execute_with_bucket_capability_check(Request request,
                                            bucket_capability cap,
                                            Handler&& handler)
  {
    // There is no bucket capability to read over couchbase2, and no MCBP connection to read it
    // over: open_bucket() below would bootstrap a session against a port the gateway does not
    // serve, so a request that only wants a capability checked would fail on the check rather
    // than on what it asked for. The gateway still validates the capability the request depends
    // on -- history retention needs a magma bucket wherever the request arrives from -- so
    // routing straight through refuses the same requests, one hop later and in the server's own
    // words.
    if (is_protostellar()) {
      return execute(std::move(request), std::forward<Handler>(handler));
    }
    // The waits for the bootstrap and for the bucket's configuration spend the request's timeout;
    // the request gets what is left. The timed hold comes first: open_bucket() would hold the
    // request without a deadline, and it would stay queued after timing out.
    const auto deadline =
      io::saturating_steady_expiry(request.timeout.value_or(default_timeout_for(request.type)));
    if (defer_until_open(
          [&] {
            return [self = shared_from_this(),
                    deadline,
                    cap,
                    request = std::move(request),
                    handler = std::forward<Handler>(handler)](std::error_code ec) mutable {
              if (ec) {
                return handler(request.make_response({ ec }, {}));
              }
              request.timeout = remaining_until(deadline);
              self->execute_with_bucket_capability_check(
                std::move(request), cap, std::move(handler));
            };
          },
          deadline)) {
      return;
    }
    auto bucket_name = request.bucket_name;
    return with_bucket_configuration(
      bucket_name,
      deadline,
      [self = shared_from_this(),
       deadline,
       cap,
       request = std::move(request),
       handler = std::forward<Handler>(handler)](
        std::error_code ec, const std::shared_ptr<topology::configuration>& config) mutable {
        if (ec) {
          handler(request.make_response({ ec }, {}));
          return;
        }
        if (!config->capabilities.has_bucket_capability(cap)) {
          handler(request.make_response({ errc::common::feature_not_available }, {}));
          return;
        }
        request.timeout = remaining_until(deadline);
        return self->execute(std::move(request), std::forward<Handler>(handler));
      });
  }

  auto find_bucket_by_name(const std::string& name) -> std::shared_ptr<bucket>
  {
    const std::scoped_lock lock(buckets_mutex_);

    auto bucket = buckets_.find(name);
    if (bucket == buckets_.end()) {
      return {};
    }
    return bucket->second;
  }

  // Caller holds update_credentials_mutex_.
  void for_each_mcbp_session(utils::movable_function<void(io::mcbp_session&)> handler)
  {
    if (session_) {
      handler(session_.value());
    }
    if (rebootstrap_session_) {
      handler(rebootstrap_session_.value());
    }
    if (gcccp_connecting_session_) {
      handler(gcccp_connecting_session_.value());
    }

    for_each_bucket([&handler](const std::shared_ptr<bucket>& bucket) {
      bucket->for_each_session([&handler](io::mcbp_session& session) {
        handler(session);
      });
    });
  }

  void for_each_bucket(utils::movable_function<void(std::shared_ptr<bucket>)> handler)
  {
    std::vector<std::shared_ptr<bucket>> buckets{};
    {
      const std::scoped_lock lock(buckets_mutex_);
      buckets.reserve(buckets_.size());
      for (const auto& [name, bucket] : buckets_) {
        buckets.push_back(bucket);
      }
    }
    for (const auto& bucket : buckets) {
      handler(bucket);
    }
  }

#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
  // couchbase2:// open path: the gateway does the routing, so there is no MCBP config bootstrap.
  // Build a single gRPC channel + KV component to the first endpoint and report success.
  void open_protostellar(utils::movable_function<void(std::error_code)>&& handler)
  {
    // next_address() dereferences the node iterator; a couchbase2:// string that parsed with no
    // bootstrap node would make it UB, so fail cleanly instead.
    if (origin_.get_nodes().empty()) {
      return handler(errc::common::invalid_argument);
    }
    auto [hostname, port] = origin_.next_address();
    auto endpoint = hostname + ":" + port;
    // Several nodes reach here from an origin assembled programmatically (set_nodes(), or the
    // hostname/port constructors), and from a connection string naming more than one host:
    // parse_connection_string() records that as an error on the connection_string, but open() does
    // not reject it, so the origin is built with every host regardless. Kept as a log rather
    // than a rejection: one endpoint is as good as another here, and since the node list is
    // shuffled unless preserve_bootstrap_nodes_order is set, the message is what says which one
    // this process picked.
    if (origin_.get_nodes().size() > 1) {
      CB_LOG_INFO("[{}]: couchbase2 uses a single gateway endpoint (\"{}\"); the remaining {} "
                  "node(s) on this origin are ignored (the gateway fronts the cluster).",
                  id_,
                  logger::system_data(endpoint),
                  origin_.get_nodes().size() - 1);
    }

    // Apply the same Capella safety clamp as the MCBP path (configure_tls_options): force peer
    // verification against the managed service even if tls_verify=none was requested, and surface
    // the same warnings. Without this the couchbase2 path would silently allow MITM on Capella.
    auto options = origin_.options();
    const auto requested_verify = options.tls_verify;
    options.tls_verify = effective_tls_verify_mode(requested_verify, is_capella_host(hostname));
    if (requested_verify == tls_verify_mode::none && options.tls_verify == tls_verify_mode::peer) {
      CB_LOG_WARNING(R"([{}]: tls_verify=none was requested but "{}" is a Capella endpoint; )"
                     "enforcing peer verification.",
                     id_,
                     logger::system_data(hostname));
    }
    if (protostellar::tls_peer_verification_disabled(options)) {
      warn_verification_disabled();
    }
    if (options.enable_tls && options.tls_disable_v1_2 && !protostellar::can_disable_tls_v1_2()) {
      CB_LOG_WARNING("[{}]: tls_disable_v1_2=true has no effect, and TLS 1.2 is still offered: "
                     "this library was built with gRPC older than 1.61.0.",
                     id_);
    }

    // Build the channel before starting observability. The two sibling failure paths in open()
    // (an origin with no nodes) latch stopped_ and release the work guard while nothing has been
    // started yet; doing the same after setup_observability() would leave its tracer, meter and
    // reporters running with close() short-circuiting on stopped_ and never stopping them.
    std::shared_ptr<grpc::Channel> channel;
    try {
      channel = protostellar::make_channel(endpoint, options, origin_.credentials());
    } catch (const std::exception& e) {
      CB_LOG_ERROR(R"([{}]: failed to establish couchbase2 channel: {})", id_, e.what());
      release_open_count();
      mark_stopped_without_open();
      return handler(errc::common::invalid_argument);
    }
    if (!setup_observability()) {
      return handler(errc::network::cluster_closed);
    }
    {
      // Written under the lock for symmetry with close(): the assignment itself happens before any
      // caller can reach execute() (the open handler has not fired yet), but leaving one access
      // unguarded is how the invariant gets lost later.
      const std::scoped_lock lock(protostellar_mutex_);
      if (stopped_.load(std::memory_order_acquire)) {
        return handler(errc::network::cluster_closed);
      }
      protostellar_ = std::make_shared<protostellar::component>(
        ctx_,
        protostellar::component_config{ std::move(channel),
                                        origin_.credentials(),
                                        make_component_timeouts(options),
                                        make_compression_settings(options),
                                        tracer_ });
    }
    CB_LOG_DEBUG(
      R"(open couchbase2 cluster, id: "{}", endpoint: "{}")", id_, logger::system_data(endpoint));
    return handler({});
  }
#endif

#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
  // The KV component, or nullptr when this cluster is not a couchbase2 one. Returns a copy under
  // the lock, in the same shape as find_bucket_by_name(): execute() runs on the caller's thread
  // while close() resets the member on the io thread, and reading a shared_ptr that another thread
  // is writing is a data race whatever the refcount does. Holding a copy also keeps the component
  // alive for the duration of the call that is about to use it.
  [[nodiscard]] auto protostellar_component() const -> std::shared_ptr<protostellar::component>
  {
    const std::scoped_lock lock(protostellar_mutex_);
    return protostellar_;
  }

  // Sends an unauthenticated grpc.health.v1.Health/Check unary RPC for couchbase2
  // wait_until_ready (SDK-RFC 77). Completes on the io_context.
  void protostellar_health_check(
    std::chrono::milliseconds timeout,
    utils::movable_function<void(protostellar_health_check_result)>&& handler)
  {
    const auto component = protostellar_component();
    if (stopped_ || component == nullptr) {
      asio::post(ctx_, [handler = std::move(handler)]() mutable {
        handler(protostellar_health_check_result{ errc::network::cluster_closed });
      });
      return;
    }
    component->health_check(timeout,
                            [self = shared_from_this(), handler = std::move(handler)](
                              protostellar::health_check_result raw) mutable {
                              protostellar_health_check_result result{};
                              if (self->stopped_ && raw.ec == errc::common::request_canceled) {
                                result.ec = errc::network::cluster_closed;
                              } else {
                                result.ec = raw.ec;
                                result.retryable = raw.retryable;
                                result.error_message = std::move(raw.error_message);
                                switch (raw.status) {
                                  case protostellar::health_status::serving:
                                    result.status = protostellar_health_status::serving;
                                    break;
                                  case protostellar::health_status::not_serving:
                                    result.status = protostellar_health_status::not_serving;
                                    break;
                                  case protostellar::health_status::service_unknown:
                                    result.status = protostellar_health_status::service_unknown;
                                    break;
                                  case protostellar::health_status::unknown:
                                  default:
                                    result.status = protostellar_health_status::unknown;
                                    break;
                                }
                              }
                              handler(std::move(result));
                            });
  }

  [[nodiscard]] auto protostellar_channel_failed() const -> bool
  {
    const auto component = protostellar_component();
    return !stopped_ && component != nullptr &&
           component->channel()->GetState(/* try_to_connect */ false) ==
             GRPC_CHANNEL_TRANSIENT_FAILURE;
  }
#endif

  // True when the cluster was configured with a couchbase2:// connection string and the build has
  // couchbase2 support, otherwise false -- a property of the origin, so it holds from construction
  // and stays true after close(). Compound / self-dispatching operations (replica reads, legacy
  // durability) check this to reject cleanly instead of falling through to the MCBP bootstrap path,
  // which does not exist on couchbase2.
  //
  // It answers "which transport was configured", never "is the transport usable". Most callers want
  // exactly the former and reject with feature_not_available, which is a capability statement and
  // is correct whether the cluster is open or closed. The callers that do need liveness test
  // stopped_ themselves, or route into a dispatch that re-reads the component under the lock.
  [[nodiscard]] auto is_protostellar() const -> bool
  {
#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
    return origin_.uses_protostellar();
#else
    return false;
#endif
  }

  // The configured scheme, in every build: a build without couchbase2 support still refuses the
  // operations couchbase2 does not carry.
  [[nodiscard]] auto uses_couchbase2_scheme() const -> bool
  {
    const std::scoped_lock lock(origin_mutex_);
    return origin_.uses_protostellar();
  }

#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
  // Execute a couchbase2 operation through the component with transport-level retry. Retryable
  // errors (see protostellar::retry_reason_for) consult the request's retry strategy (falling back
  // to the origin default), and on a positive decision the request is re-issued after a backoff.
  // Idempotency is enforced by the strategy, so ambiguous mutations are not replayed.
  //
  // The deadline is resolved here, before the first attempt, and every attempt is issued against
  // it. Falling back to the cluster's KV default when the request carries no timeout is what bounds
  // the loop at all: the public API leaves the per-operation timeout unset unless the caller asks
  // for one, and the strategy never refuses a retry for service_not_available, so a request issued
  // with default options against an unavailable gateway would otherwise retry until the process
  // ended -- never completing, and never reporting an error either.
  //
  // Which default applies is resolve_kv_timeout's rule, not a second copy of it: a durable mutation
  // is bounded by KvDurableTimeout and everything else by the standard KV timeout. It has to be
  // applied here, because dispatch_protostellar narrows request->timeout on every attempt including
  // the first -- so the component is always handed an engaged timeout and its own fallback never
  // selects for a request that arrives through this loop. Resolving with the standard default here
  // would cap a durable mutation at the budget the durable default exists to replace.
  template<class Request, class Handler>
  void execute_protostellar(Request request, Handler&& handler)
  {
    // The fallback below is a KV default, so routing anything else here would bound it with a
    // budget belonging to another service. Non-KV requests carry no retry_context and have their
    // own path.
    static_assert(protostellar::component_supports_v<Request>,
                  "execute_protostellar resolves the key-value timeout");
    const auto deadline = io::saturating_steady_expiry(
      protostellar::resolve_kv_timeout(request.timeout,
                                       protostellar::requested_durability(request),
                                       make_component_timeouts(origin_.options())));
    // Held by shared_ptr and re-issued from there. The request owns the document body for a
    // mutation, so copying it to keep a re-issue possible charged every operation on the data plane
    // for a retry that in normal operation never happens.
    dispatch_protostellar(
      std::make_shared<Request>(std::move(request)), std::forward<Handler>(handler), deadline);
  }

  // One attempt of the above, re-entered from the backoff timer for each retry.
  template<class Request, class Handler>
  void dispatch_protostellar(std::shared_ptr<Request> request,
                             Handler&& handler,
                             std::chrono::steady_clock::time_point deadline)
  {
    // Each attempt gets what is LEFT of the operation's budget rather than a fresh full-length one.
    // Without this an attempt started just inside the deadline would run for the whole timeout
    // again, so a retried operation could take roughly twice its nominal budget. Narrowing keeps
    // the request carrying a duration -- which is all the component accepts -- while making that
    // duration mean "until the operation's deadline". A non-positive remainder is not
    // special-cased, and is in fact how the loop ends: the component rejects an exhausted budget
    // as a timeout instead of dispatching a call with no deadline.
    request->timeout = std::chrono::duration_cast<std::chrono::milliseconds>(
      io::saturating_steady_remaining(deadline));
    // Re-read through the locked accessor on every attempt: a retry re-enters this
    // function from a timer, long after the caller checked.
    auto component = protostellar_component();
    if (stopped_ || !component) {
      return handler(make_protostellar_kv_closed_response(*request));
    }
    component->execute(
      *request,
      [self = shared_from_this(), request, handler = std::forward<Handler>(handler), deadline](
        auto response) mutable {
        if (auto reason = protostellar::retry_reason_for(protostellar_response_ec(response.ctx));
            reason.has_value()) {
          auto strategy = request->retries.strategy()
                            ? request->retries.strategy()
                            : self->origin_.options().default_retry_strategy_;
          if (strategy) {
            const auto action = strategy->retry_after(request->retries, reason.value());
            // The wait is capped at the deadline so the operation uses its whole budget and ends
            // on the deadline: the attempt scheduled at it gets a non-positive remainder above,
            // which the component answers as a timeout carrying the accumulated attempts and
            // reasons. That is terminal, so the loop cannot spin on it -- retry_reason_for does
            // not classify a timeout as retryable.
            const auto when =
              capped_retry_time(std::chrono::steady_clock::now(), action.duration(), deadline);
            if (action.need_to_retry()) {
              const auto reason_value = reason.value();
              self->schedule_protostellar_retry(
                when,
                [request, reason_value]() {
                  request->retries.record_retry_attempt(reason_value);
                },
                [self,
                 request,
                 handler = std::move(handler),
                 deadline,
                 response = std::move(response)](protostellar_retry_wait_outcome outcome) mutable {
                  switch (outcome) {
                    case protostellar_retry_wait_outcome::expired:
                      self->dispatch_protostellar(std::move(request), std::move(handler), deadline);
                      return;
                    case protostellar_retry_wait_outcome::closed:
                      handler(make_protostellar_kv_closed_response(*request));
                      return;
                    case protostellar_retry_wait_outcome::aborted:
                      handler(std::move(response));
                      return;
                  }
                });
              return;
            }
          }
        }
        // A declined retry reports the transport error even when the cluster is closing: the
        // strategy, not the close, is what ended the operation, and the caller gets the answer a
        // close-free run would have given. The close is reported only where it is the more specific
        // answer -- above, where a retry was due and will not happen, and at the top of this
        // function, where no attempt was made and there is no transport error to report.
        handler(std::move(response));
      });
  }

  template<typename Request>
  static auto timeout_for(const protostellar::component_timeouts& timeouts)
    -> std::chrono::milliseconds
  {
    if constexpr (std::is_same_v<Request, operations::query_request>) {
      return timeouts.query;
    } else if constexpr (std::is_same_v<Request, operations::analytics_request>) {
      return timeouts.analytics;
    } else if constexpr (std::is_same_v<Request, operations::search_request>) {
      return timeouts.search;
    } else if constexpr (std::is_same_v<Request, operations::document_view_request>) {
      return timeouts.view;
    } else {
      return timeouts.management;
    }
  }

  // Retry for non-KV couchbase2 operations (query/analytics/search/view/management). These
  // HTTP-shaped requests carry no retry_context, so a heap retry_context_base is threaded across
  // re-dispatches with the per-operation retry_strategy (falling back to the cluster default),
  // runtime idempotency derived from operation_kind_for(), and client_context_id as identifier.
  // Retries are bounded by the strategy and by an overall deadline stamped before the first
  // attempt.
  template<class Request, class Handler>
  void execute_protostellar_http(Request request, Handler&& handler)
  {
    const auto default_timeout = timeout_for<Request>(make_component_timeouts(origin_.options()));
    const auto deadline = io::saturating_steady_expiry(request.timeout.value_or(default_timeout));
    std::shared_ptr<retry_strategy> strategy{};
    if constexpr (io::http_traits::supports_retry_strategy_v<Request>) {
      strategy = request.retry_strategy;
    }
    if (!strategy) {
      strategy = origin_.options().default_retry_strategy_;
    }
    std::string identifier{};
    if constexpr (has_client_context_id<Request>::value) {
      if (request.client_context_id.has_value()) {
        identifier = *request.client_context_id;
      } else {
        identifier = uuid::to_string(uuid::random());
        if constexpr (std::is_same_v<Request, operations::query_request> ||
                      std::is_same_v<Request, operations::analytics_request>) {
          request.client_context_id = identifier;
        }
      }
    }
    const bool idempotent =
      protostellar::operation_kind_for(request) == protostellar::operation_kind::read_only;
    execute_protostellar_http(std::move(request),
                              std::forward<Handler>(handler),
                              std::make_shared<io::retry_context_base>(
                                std::move(strategy), std::move(identifier), idempotent),
                              deadline);
  }

  template<class Request, class Handler>
  void execute_protostellar_http(Request request,
                                 Handler&& handler,
                                 std::shared_ptr<io::retry_context_base> retries,
                                 std::chrono::steady_clock::time_point deadline)
  {
    // Re-read through the locked accessor on every attempt: a retry re-enters this
    // function from a timer, long after the caller checked.
    auto component = protostellar_component();
    if (stopped_ || !component) {
      return handler(make_protostellar_http_closed_response(request, *retries));
    }

    auto request_ptr = std::make_shared<Request>(std::move(request));
    const bool expired_on_entry = request_ptr->timeout.has_value() &&
                                  *request_ptr->timeout <= std::chrono::milliseconds::zero();
    component->execute(
      *request_ptr,
      [self = shared_from_this(),
       request_ptr,
       handler = std::forward<Handler>(handler),
       retries,
       deadline,
       expired_on_entry](auto response) mutable {
        if (expired_on_entry && retries->retry_attempts() > 0 &&
            protostellar::operation_kind_for(*request_ptr) ==
              protostellar::operation_kind::mutating &&
            response.ctx.ec == errc::common::unambiguous_timeout) {
          // At least one prior attempt reached the transport, so budget exhaustion for a mutating
          // operation is ambiguous even when the deadline passes between attempts.
          response.ctx.ec = errc::common::ambiguous_timeout;
        }
        if (auto reason = protostellar::retry_reason_for(protostellar_response_ec(response.ctx));
            reason.has_value()) {
          if (retries->strategy()) {
            const auto action = retries->strategy()->retry_after(*retries, reason.value());
            const auto when =
              capped_retry_time(std::chrono::steady_clock::now(), action.duration(), deadline);
            if (action.need_to_retry()) {
              const auto reason_value = reason.value();
              response.ctx.retry_attempts = retries->retry_attempts();
              response.ctx.retry_reasons = retries->retry_reasons();
              self->schedule_protostellar_retry(
                when,
                [retries, reason_value]() {
                  retries->record_retry_attempt(reason_value);
                },
                [self,
                 request_ptr = std::move(request_ptr),
                 handler = std::move(handler),
                 retries,
                 deadline,
                 response = std::move(response)](protostellar_retry_wait_outcome outcome) mutable {
                  switch (outcome) {
                    case protostellar_retry_wait_outcome::expired: {
                      auto next_request = *request_ptr;
                      next_request.timeout = std::chrono::duration_cast<std::chrono::milliseconds>(
                        io::saturating_steady_remaining(deadline));
                      self->execute_protostellar_http(
                        std::move(next_request), std::move(handler), std::move(retries), deadline);
                      return;
                    }
                    case protostellar_retry_wait_outcome::closed:
                      handler(make_protostellar_http_closed_response(*request_ptr, *retries));
                      return;
                    case protostellar_retry_wait_outcome::aborted:
                      handler(std::move(response));
                      return;
                  }
                });
              return;
            }
          }
        }
        // As in dispatch_protostellar(): a declined retry reports the transport error, because the
        // strategy rather than the close is what ended the operation.
        response.ctx.retry_attempts = retries->retry_attempts();
        response.ctx.retry_reasons = retries->retry_reasons();
        handler(std::move(response));
      });
  }

  // Arms a retry-backoff timer tracked by protostellar_retry_waits_. Registration and async_wait()
  // run under protostellar_retry_waits_mutex_ so finish_close() strictly observes and cancels
  // every wait armed before teardown, while any call arriving after teardown completes immediately
  // with closed without recording an unscheduled retry attempt.
  template<typename RecordAttempt>
  void schedule_protostellar_retry(
    std::chrono::steady_clock::time_point when,
    const RecordAttempt& record_attempt,
    utils::movable_function<void(protostellar_retry_wait_outcome)> on_complete)
  {
    std::shared_ptr<protostellar_retry_wait> entry{};
    utils::movable_function<void(protostellar_retry_wait_outcome)> immediate_close{};
    {
      const std::scoped_lock lock(protostellar_retry_waits_mutex_);
      if (!stopped_ && !protostellar_retry_waits_closed_) {
        entry = std::make_shared<protostellar_retry_wait>(ctx_, when);
        try {
          protostellar_retry_waits_.insert_or_assign(entry.get(), entry);
          if (entry->timer.has_value()) {
            entry->timer->async_wait(
              [weak_self = weak_from_this(), entry](const std::error_code& timer_ec) mutable {
                auto self = weak_self.lock();
                if (self) {
                  const std::scoped_lock inner_lock(self->protostellar_retry_waits_mutex_);
                  self->protostellar_retry_waits_.erase(entry.get());
                }
                if (entry->completed.exchange(true, std::memory_order_acq_rel)) {
                  return;
                }
                auto cb = std::move(entry->on_complete);
                if (!cb) {
                  return;
                }
                if (!self || self->stopped_) {
                  cb(protostellar_retry_wait_outcome::closed);
                } else if (!timer_ec) {
                  cb(protostellar_retry_wait_outcome::expired);
                } else {
                  cb(protostellar_retry_wait_outcome::aborted);
                }
              });
          }
          record_attempt();
          entry->on_complete = std::move(on_complete);
        } catch (...) {
          protostellar_retry_waits_.erase(entry.get());
          entry->completed.store(true, std::memory_order_release);
          if (entry->timer.has_value()) {
            entry->timer->cancel();
            entry->timer.reset();
          }
          throw;
        }
      } else {
        immediate_close = std::move(on_complete);
      }
    }
    if (immediate_close) {
      immediate_close(protostellar_retry_wait_outcome::closed);
    }
  }
#endif

  void do_open(utils::movable_function<void(std::error_code)> handler)
  {
    // After a DNS SRV lookup, close() may already have run; a bootstrap now would outlive it.
    if (stopped_) {
      return handler(errc::network::cluster_closed);
    }
    // Warn users if idle_http_connection_timeout is too close to server idle timeouts
    if (origin_.options().idle_http_connection_timeout > std::chrono::milliseconds(4'500)) {
      CB_LOG_INFO("[{}]: The SDK may produce trivial warnings due to the idle HTTP connection "
                  "timeout being set above the idle"
                  "timeout of various services",
                  id_);
    }

    {
      auto has_capella_host = this->has_capella_host();
      // Logged here, once per open and for the hosts it connects to: configure_tls_context() runs
      // again on each certificate or JWT update, and a DNS SRV lookup can replace the hosts.
      if (origin_.options().enable_tls && origin_.options().tls_verify == tls_verify_mode::none) {
        if (effective_tls_verify_mode(origin_.options().tls_verify, has_capella_host) ==
            tls_verify_mode::none) {
          warn_verification_disabled();
        } else {
          CB_LOG_WARNING(
            "[{}]: TLS certificate verification cannot be disabled when connecting to Couchbase "
            "Capella; enforcing peer verification (ignoring tls_verify=none).",
            id_);
          verification_reported_enforced_ = true;
        }
      }

      if (origin_.options().enable_tls /* TLS is enabled */
          && origin_.options()
               .trust_certificate.empty() /* No CA certificate (or other SDK-specific trust source) is specified */
          && origin_.options().trust_certificate_value.empty()     /* and certificate value has not been specified */
          && origin_.options().tls_verify != tls_verify_mode::none /* The user did not disable all TLS verification */
          &&
          !has_capella_host /* The connection string has a hostname that does NOT end in ".cloud.couchbase.com" */) {
        CB_LOG_WARNING("[{}] When TLS is enabled, the cluster options must specify certificate(s) "
                       "to trust or ensure that they are "
                       "available in system CA store. (Unless connecting to cloud.couchbase.com.)",
                       id_);
      }
    }

    std::optional<io::mcbp_session> initial_session{};
    if (origin_.options().enable_tls) {
      const auto ctx = tls_.get_ctx();
      std::error_code ec{};
      {
        // configure_tls_context() reads the credentials, which a forked child's
        // set_authenticator() can rewrite while its reopen runs.
        const std::scoped_lock lock(update_credentials_mutex_);
        if (!stopped_) {
          ec = configure_tls_context(
            ctx, origin_.options(), origin_.credentials(), has_capella_host());
          if (!ec) {
            session_ = io::mcbp_session(
              id_, {}, ctx_, tls_, origin_, dns_srv_tracker_, {}, {}, stats_collector_);
            initial_session = session_;
          }
        }
      }
      if (ec) {
#ifdef __clang_analyzer__
        // TODO(CXXCBC-549): clang-tidy-19 reports potential memory leak here
        [[clang::suppress]]
#endif
        return close([ec, handler = std::move(handler)]() mutable {
          return handler(ec);
        });
      }
    } else {
      const std::scoped_lock lock(update_credentials_mutex_);
      if (!stopped_) {
        session_ =
          io::mcbp_session(id_, {}, ctx_, origin_, dns_srv_tracker_, {}, {}, stats_collector_);
        initial_session = session_;
      }
    }
    if (!initial_session.has_value()) {
      return handler(errc::network::cluster_closed);
    }
    initial_session->on_config_push(make_config_push_router());
    initial_session->enable_missing_network_warning();
    initial_session->bootstrap(
      [self = shared_from_this(), initial_session = *initial_session, handler = std::move(handler)](
        std::error_code ec, const topology::configuration& config) mutable {
        if (!ec) {
          bool is_non_config_seed{ false };
          std::string resolved_network{};
          initial_bootstrap_lines lines{};
          {
            const std::scoped_lock origin_lock(self->origin_mutex_);
            is_non_config_seed =
              self->apply_initial_bootstrap_origin(initial_session, config, lines);
            resolved_network = self->origin_.options().network;
          }
          // These lines are formatted and written after the unlock, and a logging failure does not
          // fail the open.
          try {
            if (lines.selection.has_value()) {
              topology::log_network_selection(initial_session.log_prefix(), *lines.selection);
            }
            if (lines.replaced_network == "default") {
              CB_LOG_DEBUG(
                "replace list of bootstrap nodes with addresses from cluster configuration: [{}]",
                logger::system_data_list(lines.replaced_nodes, logger::list_entries::quoted, ","));
            } else if (!lines.replaced_network.empty()) {
              CB_LOG_DEBUG(
                "replace list of bootstrap nodes with addresses of alternative network "
                "\"{}\": [{}]",
                logger::system_data(lines.replaced_network),
                logger::system_data_list(lines.replaced_nodes, logger::list_entries::quoted, ","));
            }
          } catch (...) { // NOLINT(bugprone-empty-catch)
          }
          initial_session.set_network(resolved_network);
          self->attach_gcccp_session(std::move(initial_session),
                                     config,
                                     /* is_initial */ true,
                                     /* expected_generation */ std::nullopt,
                                     /* replace_existing */ true,
                                     is_non_config_seed);
          self->open_completed_.store(true, std::memory_order_release);
        }
        if (ec) {
#ifdef __clang_analyzer__
          // TODO(CXXCBC-549): clang-tidy-19 reports potential memory leak here
          [[clang::suppress]]
#endif
          return self->close([ec, handler = std::move(handler)]() mutable {
            handler(ec);
          });
        }
        // After the open handler, so a held request sees what the handler set up inline, such as
        // the transactions connect() creates when no metadata collection is configured.
        handler(ec);
        self->run_deferred_until_open();
      });
  }

  void rebootstrap_from_seeds(origin::node_list nodes)
  {
    if (stopped_ || !open_completed_.load(std::memory_order_acquire) || nodes.empty()) {
      return;
    }
    bool already_running{ false };
    std::optional<io::mcbp_session> new_session_opt{};
    std::optional<io::mcbp_session> prev_rebootstrap{};
    std::optional<io::mcbp_session> prev_gcccp_connecting{};
    std::uint64_t generation{ 0 };
    {
      const std::scoped_lock lock(update_credentials_mutex_, origin_mutex_);
      if (stopped_) {
        return;
      }
      // A running rebootstrap to the same nodes keeps its progress.
      already_running =
        rebootstrap_session_.has_value() && impl::same_nodes(nodes, rebootstrap_seeds_);
      if (!already_running) {
        couchbase::core::origin seed_origin = origin_;
        seed_origin.set_nodes(nodes);
        new_session_opt.emplace(
          seed_origin.options().enable_tls
            ? io::mcbp_session(
                id_, {}, ctx_, tls_, seed_origin, dns_srv_tracker_, {}, {}, stats_collector_)
            : io::mcbp_session(
                id_, {}, ctx_, seed_origin, dns_srv_tracker_, {}, {}, stats_collector_));
        generation = ++rebootstrap_generation_;
        prev_rebootstrap = std::exchange(rebootstrap_session_, *new_session_opt);
        rebootstrap_seeds_ = nodes;
        prev_gcccp_connecting = std::exchange(gcccp_connecting_session_, std::nullopt);
        if (gcccp_reconnect_timer_.has_value()) {
          gcccp_reconnect_timer_->cancel();
        }
      }
    }
    if (already_running) {
      CB_LOG_DEBUG("[{}]: DNS SRV returned the nodes of the running rebootstrap, keeping it", id_);
      return;
    }
    if (prev_rebootstrap) {
      prev_rebootstrap->stop(retry_reason::do_not_retry);
    }
    if (prev_gcccp_connecting) {
      prev_gcccp_connecting->stop(retry_reason::do_not_retry);
    }

    auto new_session = std::move(*new_session_opt);
    new_session.on_config_push(make_config_push_router());
    new_session.bootstrap(
      [self = shared_from_this(), new_session, generation, seeds = std::move(nodes)](
        std::error_code ec, topology::configuration config) mutable {
        bool left_for_close{ false };
        {
          const std::scoped_lock lock(self->update_credentials_mutex_);
          if (self->rebootstrap_session_ && self->rebootstrap_session_->id() == new_session.id()) {
            if (self->stopped_) {
              left_for_close = true;
            } else {
              self->rebootstrap_session_.reset();
            }
          }
        }
        if (left_for_close) {
          return;
        }
        if (self->stopped_ || ec == errc::common::request_canceled) {
          new_session.stop(retry_reason::do_not_retry);
          return;
        }
        origin::node_list bucket_seeds = seeds;
        if (!ec) {
          const bool has_gcccp = new_session.supports_gcccp();
          bool is_non_config_seed{ false };
          config.force = true;
          {
            const std::scoped_lock lock(self->update_credentials_mutex_, self->origin_mutex_);
            if (self->stopped_ || generation != self->rebootstrap_generation_) {
              new_session.stop(retry_reason::do_not_retry);
              return;
            }
            if (has_gcccp) {
              const auto network = self->origin_.options().network;
              const auto enable_tls = self->origin_.options().enable_tls;
              auto config_nodes = kv_nodes_from_config(config, network, enable_tls);
              if (!config_nodes.empty()) {
                self->origin_.set_nodes(config_nodes);
                bucket_seeds = std::move(config_nodes);
                is_non_config_seed = !config.has_node(network,
                                                      service_type::key_value,
                                                      enable_tls,
                                                      new_session.bootstrap_hostname(),
                                                      new_session.bootstrap_port());
              } else {
                self->origin_.set_nodes(seeds);
              }
            } else {
              self->origin_.set_nodes(seeds);
              self->pending_forced_reset_generation_ = generation;
            }
            if (self->dns_srv_tracker_ != nullptr) {
              self->dns_srv_tracker_->set_current_seeds(self->origin_.get_node_addresses());
            }
          }
          self->attach_gcccp_session(std::move(new_session),
                                     config,
                                     /* is_initial */ false,
                                     generation,
                                     /* replace_existing */ true,
                                     is_non_config_seed);
        } else {
          const auto failed_addr = new_session.bootstrap_address();
          new_session.stop(retry_reason::do_not_retry);
          std::optional<io::mcbp_session> old_session{};
          bool should_reconnect{ false };
          {
            const std::scoped_lock lock(self->update_credentials_mutex_, self->origin_mutex_);
            if (self->stopped_ || generation != self->rebootstrap_generation_) {
              return;
            }
            self->origin_.set_nodes(seeds);
            if (self->dns_srv_tracker_ != nullptr) {
              self->dns_srv_tracker_->set_current_seeds(self->origin_.get_node_addresses());
            }
            self->pending_forced_reset_generation_ = generation;
            old_session = std::exchange(self->session_, std::nullopt);
            self->gcccp_session_is_seed_ = false;
            if (self->gcccp_enabled_.load(std::memory_order_acquire)) {
              if (!failed_addr.empty()) {
                self->gcccp_reconnect_schedule_.session_lost(failed_addr,
                                                             std::chrono::steady_clock::now());
              }
              should_reconnect = true;
            }
          }
          if (old_session) {
            old_session->stop(retry_reason::do_not_retry, "replaced by DNS SRV rebootstrap");
          }
          if (should_reconnect) {
            self->ensure_gcccp_session(failed_addr);
          }
        }

        std::vector<std::shared_ptr<bucket>> open_buckets;
        {
          const std::scoped_lock lock(self->buckets_mutex_);
          open_buckets.reserve(self->buckets_.size());
          for (const auto& [_, b] : self->buckets_) {
            if (b != nullptr) {
              open_buckets.push_back(b);
            }
          }
        }
        for (const auto& b : open_buckets) {
          b->rebootstrap(bucket_seeds);
        }
      });
  }

  class cluster_config_tracker : public config_listener
  {
  public:
    explicit cluster_config_tracker(std::weak_ptr<cluster_impl> owner)
      : owner_{ std::move(owner) }
    {
    }

    void update_config(topology::configuration cfg) override
    {
      if (auto self = owner_.lock(); self != nullptr) {
        self->update_cluster_config(cfg);
      }
    }

  private:
    std::weak_ptr<cluster_impl> owner_;
  };

  // What apply_initial_bootstrap_origin() decided, for the caller to log after the origin mutex is
  // released.
  struct initial_bootstrap_lines {
    // Empty without a cluster configuration: the names would come from a placeholder.
    std::optional<topology::network_selection> selection{};
    std::string replaced_network{}; // empty: the bootstrap nodes were kept
    std::vector<std::string> replaced_nodes{};
  };

  // Detects the active network, replaces origin_ with config KV nodes when present, and returns
  // true when initial_session connected through a seed absent from config. Fills lines with the
  // selection and any node replacement, and hands replaced nodes to the DNS SRV tracker. Caller
  // holds origin_mutex_.
  [[nodiscard]] auto apply_initial_bootstrap_origin(const io::mcbp_session& initial_session,
                                                    const topology::configuration& config,
                                                    initial_bootstrap_lines& lines) -> bool
  {
    std::vector<topology::endpoint> seeds{};
    const auto& configured_seeds = origin_.endpoints();
    seeds.reserve(configured_seeds.size() + 1);
    seeds.emplace_back(initial_session.bootstrap_hostname(), initial_session.bootstrap_port());
    seeds.insert(seeds.end(), configured_seeds.begin(), configured_seeds.end());
    auto selection =
      config.select_network(origin_.options().network, seeds, origin_.options().enable_tls);
    origin_.options().network = selection.network;
    if (!initial_session.supports_gcccp()) {
      return false;
    }
    lines.selection = std::move(selection);
    const auto& network = origin_.options().network;
    if (network != "default" && !config.has_address_for(network)) {
      CB_LOG_ERROR(R"({} no node in initial configuration rev={} has an address on network "{}")",
                   initial_session.log_prefix(),
                   config.rev_str(),
                   network);
      return false;
    }
    const bool enable_tls = origin_.options().enable_tls;
    auto config_nodes = kv_nodes_from_config(config, network, enable_tls);
    if (config_nodes.empty()) {
      return false;
    }
    origin_.set_nodes(std::move(config_nodes));
    if (dns_srv_tracker_ != nullptr) {
      dns_srv_tracker_->set_current_seeds(origin_.get_node_addresses());
    }
    lines.replaced_network = network;
    lines.replaced_nodes = origin_.get_node_addresses();
    return !config.has_node(network,
                            service_type::key_value,
                            enable_tls,
                            initial_session.bootstrap_hostname(),
                            initial_session.bootstrap_port());
  }

  [[nodiscard]] auto current_session() -> std::optional<io::mcbp_session>
  {
    const std::scoped_lock lock(update_credentials_mutex_);
    return session_;
  }

  [[nodiscard]] auto current_gcccp_session() -> std::pair<std::optional<io::mcbp_session>, bool>
  {
    const std::scoped_lock lock(update_credentials_mutex_);
    return { session_, gcccp_session_is_seed_ };
  }

  [[nodiscard]] auto make_config_push_router() -> io::config_push_handler
  {
    return [weak_self = weak_from_this()](
             std::string_view key, std::optional<topology::configuration::revision_id> revision) {
      auto self = weak_self.lock();
      if (!self || self->stopped_) {
        return;
      }
      if (key.empty()) {
        self->handle_gcccp_config_push(revision);
        return;
      }
      if (auto b = self->find_bucket_by_name(std::string{ key }); b != nullptr) {
        b->handle_config_push(revision);
      }
    };
  }

  void handle_gcccp_config_push(std::optional<topology::configuration::revision_id> revision)
  {
    if (stopped_) {
      return;
    }
    bool start_now = false;
    {
      const std::scoped_lock lock(gcccp_poll_mutex_);
      if (stopped_) {
        return;
      }
      if (!gcccp_push_coordinator_.note_push_locked(revision,
                                                    cluster_applied_revision_->current())) {
        return;
      }
      start_now = !gcccp_poll_in_flight_;
    }
    if (start_now) {
      start_gcccp_fetch(/*from_push=*/true);
    }
  }

  [[nodiscard]] auto finish_gcccp_push_pass_locked(const config_push_tracker::pass_plan& plan,
                                                   bool unversioned_succeeded) -> bool
  {
    if (stopped_) {
      return false;
    }
    return gcccp_push_coordinator_.finish_pass_locked(
      plan,
      cluster_applied_revision_->current(),
      unversioned_succeeded,
      fmt::format("[{}]", id_),
      [weak_self = weak_from_this()](std::uint64_t token) {
        if (auto self = weak_self.lock(); self != nullptr && !self->stopped_) {
          self->start_gcccp_fetch(/*from_push=*/true, token);
        }
      });
  }

  void post_gcccp_push_followup()
  {
    asio::post(ctx_, [weak_self = weak_from_this()]() {
      if (auto self = weak_self.lock(); self != nullptr && !self->stopped_) {
        self->start_gcccp_fetch(/*from_push=*/true);
      }
    });
  }

  struct pending_consumer_update {
    topology::configuration config{};
    bool is_initial{ false };
    std::optional<cluster_options> initial_options{};
    bool update_consumers{ true };
  };

  void drain_consumer_updates(pending_consumer_update current)
  {
    struct dispatch_guard {
      cluster_impl* owner{ nullptr };
      bool active{ true };

      ~dispatch_guard()
      {
        if (active) {
          const std::scoped_lock lock(owner->origin_mutex_);
          if (owner->stopped_.load(std::memory_order_acquire)) {
            owner->pending_consumer_update_.reset();
          }
          owner->consumer_dispatch_running_ = false;
        }
      }
    } guard{ this };

    for (;;) {
      if (stopped_.load(std::memory_order_acquire)) {
        break;
      }
      std::shared_ptr<io::http_session_manager> session_manager{};
      {
        const std::scoped_lock lock(update_credentials_mutex_);
        session_manager = session_manager_;
      }
      if (session_manager) {
        if (current.is_initial && current.initial_options.has_value()) {
          session_manager->set_configuration(current.config, *current.initial_options);
        } else if (current.update_consumers) {
          session_manager->update_config(current.config);
        }
      }
      if (current.update_consumers) {
        if (app_telemetry_reporter_) {
          app_telemetry_reporter_->update_config(current.config);
        }
        if (cluster_label_listener_) {
          cluster_label_listener_->update_config(current.config);
        }
      }

      const std::scoped_lock lock(origin_mutex_);
      if (!pending_consumer_update_.has_value() || stopped_.load(std::memory_order_acquire)) {
        pending_consumer_update_.reset();
        consumer_dispatch_running_ = false;
        guard.active = false;
        return;
      }
      current = std::move(*pending_consumer_update_);
      pending_consumer_update_.reset();
    }
  }

  void enqueue_initial_options_locked(const topology::configuration& config,
                                      std::optional<pending_consumer_update>& to_drain)
  {
    if (pending_consumer_update_.has_value()) {
      pending_consumer_update_->is_initial = true;
      pending_consumer_update_->initial_options = origin_.options();
      return;
    }
    pending_consumer_update initial_only{
      config,
      /* is_initial */ true,
      origin_.options(),
      /* update_consumers */ false,
    };
    if (!consumer_dispatch_running_) {
      consumer_dispatch_running_ = true;
      to_drain.emplace(std::move(initial_only));
    } else {
      pending_consumer_update_.emplace(std::move(initial_only));
    }
  }

  void update_cluster_config(const topology::configuration& config,
                             bool is_initial = false,
                             bool allow_forced_reset = false,
                             std::optional<std::uint64_t> expected_generation = std::nullopt)
  {
    bool accepted = false;
    std::optional<topology::configuration> previous{};
    std::optional<topology::configuration::revision_id> current_revision{};
    std::optional<pending_consumer_update> to_drain{};
    const bool is_global = !config.bucket.has_value() || config.bucket->empty();
    {
      const std::scoped_lock lock(origin_mutex_);
      if (expected_generation.has_value() && *expected_generation != rebootstrap_generation_) {
        return;
      }
      const bool direct_gcccp_reset = is_global && expected_generation.has_value() &&
                                      config.force &&
                                      committed_rebootstrap_generation_ < rebootstrap_generation_;
      const bool deferred_generation_reset =
        (allow_forced_reset || config.force) && pending_forced_reset_generation_ != 0 &&
        pending_forced_reset_generation_ == rebootstrap_generation_ &&
        committed_rebootstrap_generation_ < rebootstrap_generation_;
      const bool effective_force = direct_gcccp_reset || deferred_generation_reset;

      // Defence in depth behind mcbp_session's config filter for cluster-level topology updates.
      if (!config.has_address_for(origin_.options().network)) {
        CB_LOG_ERROR(
          R"([{}] ignoring cluster configuration rev={} because no node has an address on network "{}")",
          id_,
          config.rev_str(),
          origin_.options().network);
        if (direct_gcccp_reset) {
          pending_forced_reset_generation_ = rebootstrap_generation_;
          cluster_applied_revision_->clear();
          const std::scoped_lock poll_lock(gcccp_poll_mutex_);
          gcccp_push_coordinator_.forget_locked();
        }
        if (is_initial) {
          enqueue_initial_options_locked(config, to_drain);
        }
      } else {
        topology::configuration effective_config = config;
        effective_config.force = effective_force;
        accepted = cluster_config_revision_tracker_.accept(effective_config);
        if (effective_force) {
          committed_rebootstrap_generation_ = rebootstrap_generation_;
          pending_forced_reset_generation_ = 0;
        }
        topology::configuration stored_config = effective_config;
        stored_config.force = false;
        if (is_global) {
          auto config_ptr = std::make_shared<const topology::configuration>(stored_config);
          if (effective_force) {
            cluster_applied_revision_->reset(stored_config.revision(), std::move(config_ptr));
            const std::scoped_lock poll_lock(gcccp_poll_mutex_);
            gcccp_push_coordinator_.forget_locked();
          } else {
            cluster_applied_revision_->advance(stored_config.revision(), std::move(config_ptr));
          }
        } else if (effective_force) {
          cluster_applied_revision_->clear();
          const std::scoped_lock poll_lock(gcccp_poll_mutex_);
          gcccp_push_coordinator_.forget_locked();
        }
        if (accepted) {
          previous = std::exchange(cluster_config_, std::move(stored_config));
          const bool merged_force = effective_force || (pending_consumer_update_.has_value() &&
                                                        pending_consumer_update_->config.force);
          const bool merged_initial = is_initial || (pending_consumer_update_.has_value() &&
                                                     pending_consumer_update_->is_initial);
          std::optional<cluster_options> merged_options{};
          if (is_initial) {
            merged_options = origin_.options();
          } else if (pending_consumer_update_.has_value()) {
            merged_options = pending_consumer_update_->initial_options;
          }
          effective_config.force = merged_force;
          pending_consumer_update next_update{
            std::move(effective_config),
            merged_initial,
            std::move(merged_options),
            /* update_consumers */ true,
          };
          if (!consumer_dispatch_running_) {
            consumer_dispatch_running_ = true;
            to_drain.emplace(std::move(next_update));
          } else {
            pending_consumer_update_.emplace(std::move(next_update));
          }
        } else {
          if (cluster_config_) {
            current_revision = cluster_config_->revision();
          }
          if (is_initial) {
            enqueue_initial_options_locked(config, to_drain);
          }
        }
      }
    }
    if (accepted) {
      topology::log_accepted_config(std::nullopt, previous ? &previous.value() : nullptr, config);
    } else if (current_revision && config.revision() < *current_revision) {
      topology::log_older_config(std::nullopt, *current_revision, config);
    }
    if (to_drain.has_value()) {
      drain_consumer_updates(std::move(*to_drain));
    }
  }

  void attach_gcccp_session(io::mcbp_session session,
                            const topology::configuration& config,
                            bool is_initial,
                            std::optional<std::uint64_t> expected_generation = std::nullopt,
                            bool replace_existing = true,
                            bool is_non_config_seed = false)
  {
    if (stopped_) {
      session.stop(retry_reason::do_not_retry, "cluster closed");
      return;
    }
    const bool supports_gcccp = session.supports_gcccp();
    std::optional<io::mcbp_session> old_session{};
    std::optional<io::mcbp_session> superseded_connecting{};
    {
      const std::scoped_lock lock(update_credentials_mutex_);
      if (stopped_ ||
          (expected_generation.has_value() && *expected_generation != rebootstrap_generation_) ||
          (!replace_existing && ((session_.has_value() && !gcccp_session_is_seed_) ||
                                 rebootstrap_session_.has_value()))) {
        session.stop(retry_reason::do_not_retry);
        return;
      }
      if (session_ && session_->id() != session.id()) {
        old_session = std::exchange(session_, session);
      } else {
        session_ = session;
      }
      gcccp_session_is_seed_ = is_non_config_seed;
      if (replace_existing && !is_initial) {
        superseded_connecting = std::exchange(gcccp_connecting_session_, std::nullopt);
      }
      gcccp_reconnect_schedule_.session_bootstrapped(session.bootstrap_address(),
                                                     std::chrono::steady_clock::now());
      if (supports_gcccp) {
        gcccp_enabled_.store(true, std::memory_order_release);
      }
    }
    if (supports_gcccp || is_initial) {
      update_cluster_config(config,
                            is_initial,
                            /* allow_forced_reset */ !is_initial && supports_gcccp,
                            expected_generation);
    } else {
      session.on_config_push({});
    }
    if (old_session) {
      old_session->stop(retry_reason::do_not_retry, "replaced by a new connection");
    }
    if (superseded_connecting) {
      superseded_connecting->stop(retry_reason::do_not_retry);
    }

    if (supports_gcccp || is_initial) {
      session.share_applied_revision(cluster_applied_revision_);
      session.on_configuration_update(std::make_shared<cluster_config_tracker>(weak_from_this()));
    }

    const auto session_id = session.id();
    const auto failed_addr = session.bootstrap_address();
    auto handle_stop = [weak_self = weak_from_this(), session_id, failed_addr]() {
      auto self = weak_self.lock();
      if (!self || self->stopped_) {
        return;
      }
      bool should_reconnect{ false };
      {
        const std::scoped_lock lock(self->update_credentials_mutex_);
        if (self->session_ && self->session_->id() == session_id) {
          self->session_.reset();
          self->gcccp_session_is_seed_ = false;
          self->gcccp_reconnect_schedule_.session_lost(failed_addr,
                                                       std::chrono::steady_clock::now());
          should_reconnect = self->gcccp_enabled_.load(std::memory_order_acquire);
        }
      }
      if (should_reconnect && !self->stopped_) {
        asio::post(self->ctx_, [weak = std::weak_ptr(self), failed_addr]() {
          if (auto locked = weak.lock(); locked != nullptr) {
            locked->ensure_gcccp_session(failed_addr);
          }
        });
      }
    };
    session.on_stop(handle_stop);
    // Cover the window where the session stopped before on_stop() was registered.
    if (session.is_stopped()) {
      handle_stop();
      return;
    }

    if (supports_gcccp) {
      start_gcccp_polling();
      if (is_non_config_seed) {
        CB_LOG_INFO(R"({} bootstrap seed "{}" is absent from cluster configuration; )"
                    "connecting GCCCP session to a configured KV node",
                    session.log_prefix(),
                    logger::system_data(failed_addr));
        ensure_gcccp_session({});
      }
    }
  }

  [[nodiscard]] auto gcccp_poll_interval() const -> std::optional<std::chrono::milliseconds>
  {
    return effective_config_poll_interval(origin_.options().config_poll_interval,
                                          origin_.options().config_poll_floor);
  }

  void start_gcccp_polling()
  {
    const auto interval = gcccp_poll_interval();
    if (!interval.has_value()) {
      return;
    }
    const std::scoped_lock lock(gcccp_poll_mutex_);
    if (stopped_ || gcccp_poll_timer_armed_) {
      return;
    }
    if (!gcccp_poll_timer_.has_value()) {
      gcccp_poll_timer_.emplace(ctx_);
    }
    gcccp_poll_timer_armed_ = true;
    gcccp_poll_timer_->expires_at(io::saturating_steady_expiry(*interval));
    gcccp_poll_timer_->async_wait([weak_self = weak_from_this()](std::error_code ec) {
      if (ec == asio::error::operation_aborted) {
        return;
      }
      if (auto self = weak_self.lock(); self != nullptr) {
        self->poll_gcccp_config();
      }
    });
  }

  void poll_gcccp_config()
  {
    if (stopped_) {
      return;
    }
    const auto interval = gcccp_poll_interval();
    if (!interval.has_value()) {
      const std::scoped_lock lock(gcccp_poll_mutex_);
      gcccp_poll_timer_armed_ = false;
      return;
    }
    {
      const std::scoped_lock lock(gcccp_poll_mutex_);
      if (stopped_) {
        gcccp_poll_timer_armed_ = false;
        return;
      }
      if (!gcccp_poll_timer_.has_value()) {
        gcccp_poll_timer_.emplace(ctx_);
      }
      gcccp_poll_timer_armed_ = true;
      gcccp_poll_timer_->expires_at(io::saturating_steady_expiry(*interval));
      gcccp_poll_timer_->async_wait([weak_self = weak_from_this()](std::error_code ec) {
        if (ec == asio::error::operation_aborted) {
          return;
        }
        if (auto self = weak_self.lock(); self != nullptr) {
          self->poll_gcccp_config();
        }
      });
      if (gcccp_poll_in_flight_) {
        return;
      }
    }
    start_gcccp_fetch(/*from_push=*/false);
  }

  void start_gcccp_fetch(bool from_push, std::optional<std::uint64_t> retry_token = std::nullopt)
  {
    if (stopped_) {
      return;
    }
    config_push_tracker::pass_plan push_plan{};
    {
      const std::scoped_lock lock(gcccp_poll_mutex_);
      if (stopped_ || gcccp_poll_in_flight_) {
        return;
      }
      auto plan = gcccp_push_coordinator_.begin_pass_locked(
        cluster_applied_revision_->current(), from_push, retry_token);
      if (!plan.has_value()) {
        return;
      }
      push_plan = *plan;
    }

    auto finish_without_session = [this, &push_plan]() {
      if (!push_plan.should_run) {
        return;
      }
      bool post_followup = false;
      {
        const std::scoped_lock lock(gcccp_poll_mutex_);
        post_followup = finish_gcccp_push_pass_locked(push_plan, /*unversioned_succeeded=*/false);
      }
      if (post_followup) {
        post_gcccp_push_followup();
      }
    };

    auto [session, is_non_config_seed] = current_gcccp_session();
    if (is_non_config_seed) {
      if (gcccp_enabled_.load(std::memory_order_acquire)) {
        ensure_gcccp_session({});
      }
      finish_without_session();
      return;
    }
    if (!session || !session->is_bootstrapped() || session->is_stopped()) {
      if (session && session->is_stopped()) {
        const auto stopped_id = session->id();
        const auto stopped_addr = session->bootstrap_address();
        bool cleared = false;
        {
          const std::scoped_lock lock(update_credentials_mutex_);
          if (session_ && session_->id() == stopped_id) {
            session_.reset();
            gcccp_session_is_seed_ = false;
            gcccp_reconnect_schedule_.session_lost(stopped_addr, std::chrono::steady_clock::now());
            cleared = true;
          }
        }
        if (cleared && gcccp_enabled_.load(std::memory_order_acquire)) {
          ensure_gcccp_session(stopped_addr);
        }
      } else if (!session && gcccp_enabled_.load(std::memory_order_acquire)) {
        ensure_gcccp_session({});
      }
      finish_without_session();
      return;
    }
    if (!session->supports_gcccp()) {
      finish_without_session();
      return;
    }

    const auto opaque = session->next_opaque();
    const auto known_version = cluster_applied_revision_->current();

    auto attempt_done = std::make_shared<std::atomic_bool>(false);
    const auto fetch_timeout = config_fetch_timeout(gcccp_poll_interval());
    {
      const std::scoped_lock lock(gcccp_poll_mutex_);
      if (stopped_ || gcccp_poll_in_flight_) {
        if (push_plan.should_run && push_plan.unversioned) {
          static_cast<void>(gcccp_push_coordinator_.note_push_locked(
            std::nullopt, cluster_applied_revision_->current()));
        }
        return;
      }
      gcccp_poll_in_flight_ = true;
    }

    // Subscribe before arming gcccp_fetch_timer_ so timeout or close() cannot discard before
    // the opaque is registered on the session.
    session->fetch_cluster_config(
      opaque,
      known_version,
      [weak_self = weak_from_this(), session = *session, opaque, attempt_done, push_plan](
        io::config_fetch_result result) mutable {
        if (attempt_done->exchange(true, std::memory_order_acq_rel)) {
          return;
        }
        auto self = weak_self.lock();
        if (!self) {
          return;
        }
        if (!result.ec && result.config.has_value() && !self->stopped_) {
          self->update_cluster_config(*result.config);
        }
        bool post_followup = false;
        {
          const std::scoped_lock lock(self->gcccp_poll_mutex_);
          if (self->gcccp_fetch_timer_.has_value()) {
            self->gcccp_fetch_timer_->cancel();
          }
          self->gcccp_poll_in_flight_ = false;
          self->gcccp_poll_session_.reset();
          self->gcccp_poll_opaque_ = 0;
          post_followup = self->finish_gcccp_push_pass_locked(push_plan, !result.ec);
        }
        if (result.ec && !self->stopped_) {
          CB_LOG_DEBUG(R"({} cluster GCCCP config poll failed (opaque={}, ec={}), failing over)",
                       session.log_prefix(),
                       opaque,
                       result.ec.message());
          session.stop(retry_reason::node_not_available,
                       fmt::format("config poll failed: {}", result.ec.message()));
        }
        if (post_followup) {
          self->post_gcccp_push_followup();
        }
      });

    bool discard_needed = false;
    {
      const std::scoped_lock lock(gcccp_poll_mutex_);
      if (attempt_done->load(std::memory_order_acquire)) {
        return;
      }
      if (stopped_) {
        gcccp_poll_in_flight_ = false;
        discard_needed = true;
      } else {
        gcccp_poll_session_ = session;
        gcccp_poll_opaque_ = opaque;
        if (!gcccp_fetch_timer_.has_value()) {
          gcccp_fetch_timer_.emplace(ctx_);
        }
        gcccp_fetch_timer_->expires_at(io::saturating_steady_expiry(fetch_timeout));
        gcccp_fetch_timer_->async_wait(
          [weak_self = weak_from_this(), session = *session, opaque, attempt_done, push_plan](
            std::error_code timer_ec) mutable {
            if (timer_ec == asio::error::operation_aborted) {
              return;
            }
            if (attempt_done->exchange(true, std::memory_order_acq_rel)) {
              return;
            }
            auto self = weak_self.lock();
            if (!self || self->stopped_) {
              return;
            }
            bool post_followup = false;
            {
              const std::scoped_lock lock(self->gcccp_poll_mutex_);
              self->gcccp_poll_in_flight_ = false;
              self->gcccp_poll_session_.reset();
              self->gcccp_poll_opaque_ = 0;
              post_followup =
                self->finish_gcccp_push_pass_locked(push_plan, /*unversioned_succeeded=*/false);
            }
            static_cast<void>(session.discard(opaque));
            CB_LOG_DEBUG(R"({} cluster GCCCP config poll timed out (opaque={}), failing over)",
                         session.log_prefix(),
                         opaque);
            session.stop(retry_reason::node_not_available, "config poll timed out");
            if (post_followup) {
              self->post_gcccp_push_followup();
            }
          });
      }
    }
    if (discard_needed) {
      static_cast<void>(session->discard(opaque));
    }
  }

  void ensure_gcccp_session(const std::string& failed_addr)
  {
    if (stopped_) {
      return;
    }

    const auto now = std::chrono::steady_clock::now();
    std::optional<io::mcbp_session> replacement_opt{};
    std::map<std::string, std::shared_ptr<std::atomic<std::size_t>>> connect_attempts{};
    std::uint64_t generation{ 0 };
    {
      const std::scoped_lock lock(update_credentials_mutex_, origin_mutex_);
      if (stopped_ || (session_.has_value() && !gcccp_session_is_seed_) ||
          gcccp_connecting_session_.has_value() || rebootstrap_session_.has_value()) {
        return;
      }

      couchbase::core::origin base_origin = origin_;
      const bool prefer_origin_seeds = pending_forced_reset_generation_ != 0 &&
                                       pending_forced_reset_generation_ == rebootstrap_generation_;

      origin::node_list candidates{};
      origin::node_list deferred_failed{};
      std::set<std::string> seen_addrs{};
      auto add_candidate = [&](const std::string& host, const std::string& port_str) {
        const auto addr = fmt::format("{}:{}", host, port_str);
        if (!seen_addrs.insert(addr).second) {
          return;
        }
        if (!failed_addr.empty() && addr == failed_addr) {
          deferred_failed.emplace_back(host, port_str);
        } else {
          candidates.emplace_back(host, port_str);
        }
      };
      auto append_known_config_nodes = [&]() {
        if (cluster_config_.has_value()) {
          const auto& network = base_origin.options().network;
          const bool enable_tls = base_origin.options().enable_tls;
          for (const auto& node : cluster_config_->nodes) {
            const auto kv_port = node.port_or(network, service_type::key_value, enable_tls, 0);
            if (kv_port == 0) {
              continue;
            }
            add_candidate(node.hostname_for(network), std::to_string(kv_port));
          }
        }
      };
      auto append_origin_nodes = [&]() {
        // Append deduplicated origin addresses so non-SRV clusters can recover to remaining
        // configured nodes even when cluster_config_ listed only the now-unreachable node.
        auto fallback = base_origin;
        fallback.restart();
        while (!fallback.exhausted()) {
          const auto [host, port_str] = fallback.next_address();
          add_candidate(host, port_str);
        }
      };
      if (prefer_origin_seeds) {
        append_origin_nodes();
      } else {
        append_known_config_nodes();
        append_origin_nodes();
      }
      candidates.insert(candidates.end(), deferred_failed.begin(), deferred_failed.end());

      origin::node_list ready_candidates{};
      std::optional<std::chrono::steady_clock::time_point> earliest_retry{};
      if (!candidates.empty()) {
        for (const auto& [host, port] : candidates) {
          const auto addr = fmt::format("{}:{}", host, port);
          const auto nb = gcccp_reconnect_schedule_.not_before(addr);
          if (nb <= now) {
            ready_candidates.emplace_back(host, port);
          } else if (!earliest_retry.has_value() || nb < *earliest_retry) {
            earliest_retry = nb;
          }
        }
        if (ready_candidates.empty()) {
          if (earliest_retry.has_value()) {
            if (!gcccp_reconnect_timer_.has_value()) {
              gcccp_reconnect_timer_.emplace(ctx_);
            }
            gcccp_reconnect_timer_->expires_at(*earliest_retry);
            gcccp_reconnect_timer_->async_wait([weak_self = weak_from_this()](std::error_code ec) {
              if (ec == asio::error::operation_aborted) {
                return;
              }
              if (auto self = weak_self.lock(); self != nullptr) {
                self->ensure_gcccp_session({});
              }
            });
          }
          return;
        }
        base_origin.set_nodes(std::move(ready_candidates));
      }

      generation = rebootstrap_generation_;
      replacement_opt.emplace(
        base_origin.options().enable_tls
          ? io::mcbp_session(
              id_, {}, ctx_, tls_, base_origin, dns_srv_tracker_, {}, {}, stats_collector_)
          : io::mcbp_session(
              id_, {}, ctx_, base_origin, dns_srv_tracker_, {}, {}, stats_collector_));
      gcccp_connecting_session_ = replacement_opt;
      for (const auto& address : base_origin.get_node_addresses()) {
        connect_attempts.emplace(address, gcccp_reconnect_schedule_.connect_attempts(address));
      }
    }

    auto replacement = std::move(*replacement_opt);
    replacement.on_config_push(make_config_push_router());
    auto on_bootstrap = [weak_self = weak_from_this(), replacement, generation](
                          std::error_code ec, topology::configuration config) mutable {
      auto self = weak_self.lock();
      if (!self) {
        replacement.stop(retry_reason::do_not_retry);
        return;
      }
      std::optional<io::mcbp_session> stale_seed{};
      bool superseded{ false };
      bool left_for_close{ false };
      {
        const std::scoped_lock inner_lock(self->update_credentials_mutex_);
        if (self->gcccp_connecting_session_ &&
            self->gcccp_connecting_session_->id() == replacement.id()) {
          if (self->stopped_) {
            left_for_close = true;
          } else {
            self->gcccp_connecting_session_.reset();
          }
        }
        superseded =
          self->stopped_ || (self->session_.has_value() && !self->gcccp_session_is_seed_) ||
          self->rebootstrap_session_.has_value() || generation != self->rebootstrap_generation_;
        if (!superseded && ec && self->session_.has_value() && self->gcccp_session_is_seed_) {
          stale_seed = std::exchange(self->session_, std::nullopt);
          self->gcccp_session_is_seed_ = false;
        }
      }
      if (left_for_close) {
        return;
      }
      if (stale_seed) {
        stale_seed->stop(retry_reason::do_not_retry);
      }
      if (superseded) {
        replacement.stop(retry_reason::do_not_retry);
        return;
      }
      if (ec) {
        const auto failed = replacement.bootstrap_address();
        replacement.stop(retry_reason::do_not_retry);
        {
          const std::scoped_lock inner_lock(self->update_credentials_mutex_);
          self->gcccp_reconnect_schedule_.session_lost(failed, std::chrono::steady_clock::now());
        }
        self->ensure_gcccp_session(failed);
        return;
      }
      self->attach_gcccp_session(std::move(replacement),
                                 config,
                                 /* is_initial */ false,
                                 generation,
                                 /* replace_existing */ false);
    };
    replacement.bootstrap(std::move(on_bootstrap), false, std::move(connect_attempts));
  }

  void with_bucket_configuration(
    const std::string& bucket_name,
    utils::movable_function<void(std::error_code, std::shared_ptr<topology::configuration>)>&&
      handler)
  {
    if (stopped_) {
      return handler(errc::network::cluster_closed, nullptr);
    }
    if (auto bucket = find_bucket_by_name(bucket_name); bucket != nullptr) {
      return bucket->with_configuration(std::move(handler));
    }
    return open_bucket(
      bucket_name,
      [self = shared_from_this(), bucket_name, handler = std::move(handler)](auto ec) mutable {
        if (ec) {
          // If the cluster was torn down while this open_bucket was parked in the bootstrap window,
          // the bucket bootstrap is aborted with request_canceled. Surface that to the caller as
          // cluster_closed so an in-flight operation parked here (e.g. a scan) observes the
          // cluster-close contract rather than a bare cancellation.
          if (self->stopped_) {
            return handler(errc::network::cluster_closed, nullptr);
          }
          return handler(ec, nullptr);
        }

        if (auto bucket = self->find_bucket_by_name(bucket_name); bucket != nullptr) {
          return bucket->with_configuration(std::move(handler));
        }
        return handler(errc::common::bucket_not_found, nullptr);
      });
  }

  // with_bucket_configuration(), or unambiguous_timeout with no configuration once `deadline`
  // passes.
  void with_bucket_configuration(
    const std::string& bucket_name,
    std::chrono::steady_clock::time_point deadline,
    utils::movable_function<void(std::error_code, std::shared_ptr<topology::configuration>)>&&
      handler)
  {
    // Written before the completion is dispatched, and read only after it ran.
    auto config = std::make_shared<std::shared_ptr<topology::configuration>>();
    wait_until(
      deadline,
      [config, handler = std::move(handler)](std::error_code ec) mutable {
        handler(ec, ec ? nullptr : std::move(*config));
      },
      [&](auto&& done) {
        with_bucket_configuration(
          bucket_name,
          [config, done = std::forward<decltype(done)>(done)](
            std::error_code ec, std::shared_ptr<topology::configuration> c) mutable {
            *config = std::move(c);
            done(ec);
          });
      });
  }

  void ping(std::optional<std::string> report_id,
            std::optional<std::string> bucket_name,
            std::set<service_type> services,
            std::optional<std::chrono::milliseconds> timeout,
            utils::movable_function<void(diag::ping_result)> handler)
  {
    if (!report_id) {
      report_id = std::make_optional(uuid::to_string(uuid::random()));
    }
    if (stopped_ || is_protostellar()) {
      return handler({ report_id.value(), meta::sdk_id() });
    }
    if (services.empty()) {
      services = {
        service_type::key_value, service_type::view,      service_type::query,
        service_type::search,    service_type::analytics, service_type::management,
        service_type::eventing,
      };
    }
    asio::post(ctx_,
               [cluster = shared_from_this(),
                report_id,
                bucket_name,
                services,
                timeout,
                handler = std::move(handler)]() mutable {
                 std::shared_ptr<io::http_session_manager> session_manager{};
                 {
                   const std::scoped_lock lock(cluster->update_credentials_mutex_);
                   if (!cluster->stopped_) {
                     session_manager = cluster->session_manager_;
                   }
                 }
                 if (!session_manager) {
                   return handler({ report_id.value(), meta::sdk_id() });
                 }
                 auto collector =
                   std::make_shared<ping_collector_impl>(report_id.value(), std::move(handler));
                 // Held until every endpoint this ping covers has taken a reporter. This prevents
                 // returning early when the number of in-flight pings momentarily drops to 0.
                 auto dispatch = collector->begin_dispatch();
                 if (bucket_name) {
                   if (services.find(service_type::key_value) != services.end()) {
                     if (auto bucket = cluster->find_bucket_by_name(bucket_name.value()); bucket) {
                       bucket->ping(collector, timeout);
                     } else {
                       // Capture a weak_ptr, not a strong cluster: open_bucket parks this callback
                       // in the bucket-bootstrap queue, which close() does not drain. A strong
                       // self-capture would form a cluster<->parked-callback cycle that pins the
                       // ping collector past cluster close, so its destructor -- the backstop that
                       // reports the ping result -- would never run and the caller would hang. With
                       // a weak capture the callback is released when the cluster is torn down, the
                       // collector is destroyed, and its destructor delivers the report.
                       //
                       // The dispatch scope rides along so that the KV sessions this callback adds
                       // are still covered by it.
                       cluster->open_bucket(
                         bucket_name.value(),
                         [collector, dispatch, weak = std::weak_ptr(cluster), bucket_name, timeout](
                           std::error_code ec) {
                           if (!ec) {
                             if (auto cluster = weak.lock()) {
                               if (auto bucket = cluster->find_bucket_by_name(bucket_name.value());
                                   bucket) {
                                 return bucket->ping(collector, timeout);
                               }
                             }
                           }
                         });
                     }
                   }
                   // Query, search, analytics, management, eventing and views are cluster-level
                   // services, not bucket-scoped. Ping them through the session manager just like
                   // the no-bucket path so a bucket-scoped ping -- and therefore
                   // bucket::wait_until_ready() -- reports the non-KV services too, rather than
                   // only key/value. The session manager pings only the HTTP services it owns and
                   // ignores key_value in the requested set.
                   session_manager->ping(services, timeout, collector);
                 } else {
                   if (services.find(service_type::key_value) != services.end()) {
                     if (auto session = cluster->current_session(); session) {
                       session->ping(collector->build_reporter(), timeout);
                     }
                     cluster->for_each_bucket([&collector, &timeout](const auto& bucket) {
                       bucket->ping(collector, timeout);
                     });
                   }
                   session_manager->ping(services, timeout, collector);
                 }
               });
  }

  void diagnostics(std::optional<std::string> report_id,
                   utils::movable_function<void(diag::diagnostics_result)>&& handler)
  {
    if (!report_id) {
      report_id = std::make_optional(uuid::to_string(uuid::random()));
    }
    if (stopped_ || is_protostellar()) {
      return handler({ report_id.value(), couchbase::core::meta::sdk_id() });
    }
    asio::post(ctx_,
               [self = shared_from_this(), report_id, handler = std::move(handler)]() mutable {
                 diag::diagnostics_result res{ report_id.value(), couchbase::core::meta::sdk_id() };
                 if (auto session = self->current_session(); session) {
                   res.services[service_type::key_value].emplace_back(session->diag_info());
                 }
                 self->for_each_bucket([&res](const auto& bucket) {
                   bucket->export_diag_info(res);
                 });
                 self->session_manager_->export_diag_info(res);
                 handler(std::move(res));
               });
  }

  [[nodiscard]] auto is_closed() const -> bool
  {
    return stopped_.load(std::memory_order_acquire);
  }

  // IMPORTANT — do not std::move observability members out of *self* below.
  //
  // The public-API cluster::notify_fork(fork_event::child) in
  // core/impl/public_cluster.cxx replaces the outer cluster_impl and drops
  // the old one; the old impl's destructor calls do_close() which lands
  // here. But user code that acquired a bucket/collection *before* the
  // fork holds its own copy of core::cluster — and core::cluster is a
  // shared_ptr<cluster_impl> wrapper — so the inner cluster_impl's
  // refcount stays > 0 and this object survives close().
  //
  // Anything moved out of `self->X_` becomes silently empty to those
  // still-live references on the next operation. tracer() and meter()
  // accessors return the member directly without checking stopped_, so an
  // empty shared_ptr there gets converted to an empty weak_ptr in
  // observability_recorder and then dereferenced as `this=nullptr` inside
  // tracer_wrapper::create_span. Same shape for the rest of the
  // observability/telemetry/orphan set.
  //
  // Their stop() destroys their timers. The io_context dies with the outer
  // cluster_impl, so a timer destroyed later would call into a freed timer service.
  //
  // Members whose accessor already gates on stopped_ (e.g. session_manager_
  // via http_session_manager()) are safe to move out and intentionally
  // remain that way — callers there get a clean errc::network::cluster_closed.
  struct countdown_barrier {
    std::atomic<std::size_t> remaining;
    utils::movable_function<void()> on_done;

    countdown_barrier(std::size_t count, utils::movable_function<void()> done)
      : remaining(count)
      , on_done(std::move(done))
    {
    }

    void arrive()
    {
      if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        if (auto fn = std::move(on_done); fn) {
          fn();
        }
      }
    }
  };

  void register_close_waiter(utils::movable_function<void()> waiter)
  {
    if (!waiter) {
      return;
    }
    {
      const std::scoped_lock lock(close_waiters_mutex_);
      if (!close_completed_) {
        close_waiters_.push_back(std::move(waiter));
        return;
      }
    }
    waiter();
  }

  void close(utils::movable_function<void()>&& handler)
  {
    if (stopped_.exchange(true, std::memory_order_acq_rel)) {
      register_close_waiter(std::move(handler));
      return;
    }
    register_close_waiter(std::move(handler));
    release_open_count();
    asio::post(ctx_, [self = shared_from_this()]() mutable {
      // Re-issued after stopped_ is set, so each deferred request completes with cluster_closed.
      self->run_deferred_until_open();
      if (auto open_handler = self->take_dns_srv_open_handler(); open_handler) {
        open_handler(errc::network::cluster_closed);
      }
      std::shared_ptr<impl::dns_srv_tracker> dns_tracker{};
      {
        const std::scoped_lock lock(self->dns_srv_open_handler_mutex_);
        dns_tracker = self->dns_srv_tracker_;
      }
      if (dns_tracker != nullptr) {
        dns_tracker->clear_refresh_callback();
      }
      std::optional<std::pair<io::mcbp_session, std::uint32_t>> poll_to_cancel{};
      {
        const std::scoped_lock lock(self->gcccp_poll_mutex_);
        self->gcccp_poll_timer_armed_ = false;
        if (self->gcccp_poll_timer_.has_value()) {
          self->gcccp_poll_timer_->cancel();
          self->gcccp_poll_timer_.reset();
        }
        if (self->gcccp_fetch_timer_.has_value()) {
          self->gcccp_fetch_timer_->cancel();
          self->gcccp_fetch_timer_.reset();
        }
        self->gcccp_push_coordinator_.close_locked();
        self->gcccp_poll_in_flight_ = false;
        if (self->gcccp_poll_session_.has_value()) {
          poll_to_cancel.emplace(*self->gcccp_poll_session_, self->gcccp_poll_opaque_);
          self->gcccp_poll_session_.reset();
          self->gcccp_poll_opaque_ = 0;
        }
      }
      if (poll_to_cancel.has_value()) {
        static_cast<void>(poll_to_cancel->first.discard(poll_to_cancel->second));
      }

      std::optional<io::mcbp_session> session{};
      std::optional<io::mcbp_session> rebootstrap_session{};
      std::optional<io::mcbp_session> gcccp_connecting_session{};
      std::shared_ptr<io::http_session_manager> session_manager{};
      {
        // update_credentials() uses both from the caller's thread.
        const std::scoped_lock lock(self->update_credentials_mutex_);
        if (self->gcccp_reconnect_timer_.has_value()) {
          self->gcccp_reconnect_timer_->cancel();
          self->gcccp_reconnect_timer_.reset();
        }
        session = std::exchange(self->session_, std::nullopt);
        self->gcccp_session_is_seed_ = false;
        rebootstrap_session = std::exchange(self->rebootstrap_session_, std::nullopt);
        gcccp_connecting_session = std::exchange(self->gcccp_connecting_session_, std::nullopt);
        session_manager = std::move(self->session_manager_);
      }
      std::vector<std::shared_ptr<bucket>> buckets_to_close{};
      {
        const std::scoped_lock lock(self->buckets_mutex_);
        buckets_to_close.reserve(self->buckets_.size() + self->closing_buckets_.size());
        for (auto& [_, b] : self->buckets_) {
          if (b != nullptr) {
            buckets_to_close.push_back(std::move(b));
          }
        }
        self->buckets_.clear();
        for (const auto& b : self->closing_buckets_) {
          if (b != nullptr) {
            buckets_to_close.push_back(b);
          }
        }
      }

      // Wait until every MCBP session, bucket (including any in-flight close_bucket()), and HTTP
      // session completes its strand teardown before running finish_close() so a caller may stop
      // the io_context as soon as close() completes on single-threaded or multi-threaded
      // io_contexts.
      const std::size_t pending_count = (session ? 1U : 0U) + (rebootstrap_session ? 1U : 0U) +
                                        (gcccp_connecting_session ? 1U : 0U) +
                                        buckets_to_close.size() + (session_manager ? 1U : 0U);
      if (pending_count == 0) {
        return self->finish_close();
      }

      auto barrier = std::make_shared<countdown_barrier>(pending_count, [self]() {
        self->finish_close();
      });
      auto invoke_participant = [&barrier](auto&& fn) {
        auto arrived = std::make_shared<std::atomic_bool>(false);
        auto on_done = [barrier, arrived]() {
          if (!arrived->exchange(true, std::memory_order_acq_rel)) {
            barrier->arrive();
          }
        };
        try {
          fn(std::move(on_done));
        } catch (const std::exception& e) {
          CB_LOG_WARNING("close participant threw exception: {}",
                         logger::user_data(std::string_view{ e.what() }));
          if (!arrived->exchange(true, std::memory_order_acq_rel)) {
            barrier->arrive();
          }
        } catch (...) {
          CB_LOG_WARNING("close participant threw unknown exception");
          if (!arrived->exchange(true, std::memory_order_acq_rel)) {
            barrier->arrive();
          }
        }
      };
      if (session) {
        invoke_participant([&session](auto done) {
          session->stop(retry_reason::do_not_retry, "cluster closed", std::move(done));
        });
      }
      if (rebootstrap_session) {
        invoke_participant([&rebootstrap_session](auto done) {
          rebootstrap_session->stop(retry_reason::do_not_retry, "cluster closed", std::move(done));
        });
      }
      if (gcccp_connecting_session) {
        invoke_participant([&gcccp_connecting_session](auto done) {
          gcccp_connecting_session->stop(
            retry_reason::do_not_retry, "cluster closed", std::move(done));
        });
      }
      for (const auto& bucket : buckets_to_close) {
        invoke_participant([&bucket](auto done) {
          bucket->close(std::move(done));
        });
      }
      if (session_manager) {
        invoke_participant([&session_manager](auto done) {
          session_manager->close(std::move(done));
        });
      }
    });
  }

  // Runs once every MCBP, bucket, and HTTP session has completed teardown.
  void finish_close()
  {
#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
    // Drop the reference under the lock, and destroy the component outside it: ~component
    // drains in-flight gRPC calls, and holding protostellar_mutex_ across that would block
    // concurrent execute() calls for the duration of the drain.
    std::shared_ptr<protostellar::component> component;
    {
      const std::scoped_lock lock(protostellar_mutex_);
      component = std::move(protostellar_);
      protostellar_.reset();
    }
    const bool had_protostellar = component != nullptr;

    // Drain and cancel all armed retry-backoff timers while protostellar_ is already detached.
    // Claiming completed before cancel() guarantees exactly-once delivery across IO threads.
    decltype(protostellar_retry_waits_) waits{};
    {
      const std::scoped_lock lock(protostellar_retry_waits_mutex_);
      protostellar_retry_waits_closed_ = true;
      waits.swap(protostellar_retry_waits_);
    }
    std::vector<utils::movable_function<void(protostellar_retry_wait_outcome)>> pending{};
    pending.reserve(waits.size());
    for (auto& [_, weak_entry] : waits) {
      if (auto entry = weak_entry.lock(); entry != nullptr) {
        if (!entry->completed.exchange(true, std::memory_order_acq_rel)) {
          if (entry->timer.has_value()) {
            entry->timer->cancel();
            entry->timer.reset();
          }
          if (entry->on_complete) {
            pending.push_back(std::move(entry->on_complete));
          }
        }
      }
    }
    waits.clear();

    // Cancel and drain in-flight gRPC calls directly so concurrent shared_ptr<component> holders on
    // caller threads cannot defer cancel_and_drain() past close(). Each drained completion posts
    // onto ctx_ before close() returns.
    if (component) {
      component->close();
    }
    component.reset();

    if (!pending.empty()) {
      auto barrier =
        std::make_shared<countdown_barrier>(pending.size(), [self = shared_from_this()]() {
          self->complete_close();
        });
      for (auto& cb : pending) {
        asio::post(ctx_, [cb = std::move(cb), barrier]() mutable {
          struct arrival_guard {
            std::shared_ptr<countdown_barrier> b{};
            bool finished{ false };
            void finish()
            {
              finished = true;
              b->arrive();
            }
            ~arrival_guard()
            {
              if (!finished && b) {
                try {
                  b->arrive();
                } catch (const std::exception& e) {
                  CB_LOG_WARNING("protostellar close barrier arrival threw during unwind: {}",
                                 logger::user_data(std::string_view{ e.what() }));
                } catch (...) {
                  CB_LOG_WARNING(
                    "protostellar close barrier arrival threw unknown exception during unwind");
                }
              }
            }
          };
          arrival_guard guard{ barrier };
          cb(protostellar_retry_wait_outcome::closed);
          guard.finish();
        });
      }
      return;
    }

    if (had_protostellar) {
      asio::post(ctx_, [self = shared_from_this()]() {
        self->complete_close();
      });
      return;
    }
#endif
    complete_close();
  }

  void mark_stopped_without_open()
  {
    if (!stopped_.exchange(true, std::memory_order_acq_rel)) {
      complete_close();
    }
  }

  void complete_close()
  {
    // Before notifying waiters: the caller may stop the io_context as soon as close() completes.
    finish_teardown();
    std::vector<utils::movable_function<void()>> waiters{};
    {
      const std::scoped_lock lock(close_waiters_mutex_);
      close_completed_ = true;
      waiters.swap(close_waiters_);
    }
    std::exception_ptr first_error{};
    for (auto& waiter : waiters) {
      try {
        waiter();
      } catch (...) {
        if (!first_error) {
          first_error = std::current_exception();
        }
      }
    }
    if (first_error) {
      std::rethrow_exception(first_error);
    }
  }

  void finish_teardown()
  {
    std::shared_ptr<tracing::tracer_wrapper> tracer{};
    std::shared_ptr<metrics::meter_wrapper> meter{};
    std::shared_ptr<app_telemetry_meter> app_telemetry_meter{};
    std::shared_ptr<app_telemetry_reporter> app_telemetry_reporter{};
    std::shared_ptr<orphan_reporter> orphan_reporter{};
    std::shared_ptr<stats::periodic_stats_collector> stats_collector{};
    {
      // Serialize with setup_observability() so concurrent open()/close() cannot race on
      // observability shared_ptrs or start background timers after teardown begins.
      const std::scoped_lock lock(observability_mutex_);
      if (teardown_finished_.exchange(true, std::memory_order_acq_rel)) {
        return;
      }
      // Snapshot local copies without std::move so member pointers remain valid across fork(child).
      tracer = tracer_;
      meter = meter_;
      app_telemetry_meter = app_telemetry_meter_;
      app_telemetry_reporter = app_telemetry_reporter_;
      orphan_reporter = orphan_reporter_;
      stats_collector = stats_collector_;
    }
    decltype(close_hooks_) hooks{};
    decltype(bucket_close_hooks_) bucket_hooks{};
    {
      const std::scoped_lock lock(close_hooks_mutex_);
      hooks = std::move(close_hooks_);
      close_hooks_.clear();
      bucket_hooks = std::move(bucket_close_hooks_);
      bucket_close_hooks_.clear();
    }
    for (auto& [owner, hook] : hooks) {
      if (!owner.expired()) {
        try {
          hook();
        } catch (const std::exception& e) {
          CB_LOG_WARNING("[{}] close hook threw exception: {}",
                         id_,
                         logger::user_data(std::string_view{ e.what() }));
        } catch (...) {
          CB_LOG_WARNING("[{}] close hook threw unknown exception", id_);
        }
      }
    }
    for (auto& [_, entries] : bucket_hooks) {
      for (auto& [owner, hook] : entries) {
        if (!owner.expired()) {
          try {
            hook();
          } catch (const std::exception& e) {
            CB_LOG_WARNING("[{}] bucket close hook threw exception: {}",
                           id_,
                           logger::user_data(std::string_view{ e.what() }));
          } catch (...) {
            CB_LOG_WARNING("[{}] bucket close hook threw unknown exception", id_);
          }
        }
      }
    }
    work_.reset();
    if (tracer) {
      tracer->stop();
    }
    if (meter) {
      meter->stop();
    }
    if (app_telemetry_meter) {
      app_telemetry_meter->disable();
    }
    if (app_telemetry_reporter) {
      app_telemetry_reporter->stop();
    }
    if (orphan_reporter) {
      orphan_reporter->stop();
    }
    // Reports the final interval, so it comes after everything above that completes requests.
    if (stats_collector) {
      stats_collector->stop();
    }
  }

  [[nodiscard]] auto stats_collector() const -> std::shared_ptr<stats::periodic_stats_collector>
  {
    return stats_collector_;
  }

  void silence_periodic_stats()
  {
    if (stats_collector_) {
      stats_collector_->silence();
    }
  }

  auto add_close_hook(std::weak_ptr<void> owner, utils::movable_function<void()>&& hook) -> bool
  {
    const std::scoped_lock lock(close_hooks_mutex_);
    // close() sets stopped_ before it posts the teardown, and finish_teardown() takes the hooks
    // under this mutex, so a hook that passes this check is called.
    if (stopped_) {
      return false;
    }
    close_hooks_.erase(std::remove_if(close_hooks_.begin(),
                                      close_hooks_.end(),
                                      [](const auto& entry) {
                                        return entry.first.expired();
                                      }),
                       close_hooks_.end());
    close_hooks_.emplace_back(std::move(owner), std::move(hook));
    return true;
  }

  auto add_bucket_close_hook(std::string bucket_name,
                             std::weak_ptr<void> owner,
                             utils::movable_function<void()>&& hook) -> bool
  {
    const std::scoped_lock lock(close_hooks_mutex_);
    if (stopped_) {
      return false;
    }
    auto& entries = bucket_close_hooks_[std::move(bucket_name)];
    entries.erase(std::remove_if(entries.begin(),
                                 entries.end(),
                                 [](const auto& entry) {
                                   return entry.first.expired();
                                 }),
                  entries.end());
    entries.emplace_back(std::move(owner), std::move(hook));
    return true;
  }

  void fire_bucket_close_hooks(std::string_view bucket_name)
  {
    std::vector<std::pair<std::weak_ptr<void>, utils::movable_function<void()>>> entries{};
    {
      const std::scoped_lock lock(close_hooks_mutex_);
      if (auto it = bucket_close_hooks_.find(bucket_name); it != bucket_close_hooks_.end()) {
        entries = std::move(it->second);
        bucket_close_hooks_.erase(it);
      }
    }
    for (auto& [owner, hook] : entries) {
      if (!owner.expired()) {
        try {
          hook();
        } catch (const std::exception& e) {
          CB_LOG_WARNING("[{}] bucket close hook threw exception: {}",
                         id_,
                         logger::user_data(std::string_view{ e.what() }));
        } catch (...) {
          CB_LOG_WARNING("[{}] bucket close hook threw unknown exception", id_);
        }
      }
    }
  }

  auto direct_dispatch(const std::string& bucket_name,
                       std::shared_ptr<couchbase::core::mcbp::queue_request> req) -> std::error_code
  {
    if (stopped_) {
      return errc::network::cluster_closed;
    }
    if (bucket_name.empty()) {
      return errc::common::invalid_argument;
    }
    if (auto bucket = find_bucket_by_name(bucket_name); bucket != nullptr) {
      return bucket->direct_dispatch(std::move(req));
    }

    open_bucket(
      bucket_name,
      [self = shared_from_this(), req = std::move(req), bucket_name](std::error_code ec) mutable {
        if (ec) {
          return req->cancel(ec);
        }
        // open_bucket()'s caller has already returned, so nothing reads this
        // error code and nothing else completes the request.
        if (const auto rc = self->direct_dispatch(bucket_name, req); rc) {
          req->try_callback({}, rc);
        }
      });
    return {};
  }

  auto direct_re_queue(const std::string& bucket_name,
                       std::shared_ptr<mcbp::queue_request> req,
                       bool is_retry) -> std::error_code
  {
    if (stopped_) {
      return errc::network::cluster_closed;
    }
    if (bucket_name.empty()) {
      return errc::common::invalid_argument;
    }
    if (auto bucket = find_bucket_by_name(bucket_name); bucket != nullptr) {
      return bucket->direct_re_queue(req, is_retry);
    }

    open_bucket(bucket_name,
                [self = shared_from_this(), bucket_name, req = std::move(req), is_retry](
                  std::error_code ec) mutable {
                  if (ec) {
                    return req->cancel(ec);
                  }
                  // As in direct_dispatch(): this error code has no other
                  // reader. Every error the bucket-level re-queue returns has
                  // already completed the request, so this is a backstop for a
                  // future path that does not -- try_callback() is idempotent.
                  if (const auto rc = self->direct_re_queue(bucket_name, req, is_retry); rc) {
                    req->try_callback({}, rc);
                  }
                });
    return {};
  }

  // A request issued while open() bootstraps would read origin_ and session_, which the IO thread
  // writes until the bootstrap ends. While that window is open, the request made by `make_resume`
  // is held and this returns true. `make_resume` is called only then, so a request that is not
  // held is not moved from.
  //
  // The held request resumes exactly once: with no error when run_deferred_until_open() closes the
  // window, or with unambiguous_timeout when `deadline` passes first.
  template<typename MakeResume>
  auto defer_until_open(MakeResume&& make_resume,
                        std::optional<std::chrono::steady_clock::time_point> deadline = {}) -> bool
  {
    const std::scoped_lock lock(deferred_until_open_mutex_);
    if (!opening_) {
      return false;
    }
    auto entry = std::make_shared<deferred_request>();
    entry->resume = std::forward<MakeResume>(make_resume)();
    if (deadline) {
      entry->arm_deadline(
        ctx_, deadline.value(), [weak_self = weak_from_this(), entry](std::error_code ec) {
          if (ec == asio::error::operation_aborted) {
            return;
          }
          // Removed now, or each request that times out during a slow bootstrap stays queued
          // until the bootstrap ends.
          if (auto self = weak_self.lock()) {
            const std::scoped_lock lock(self->deferred_until_open_mutex_);
            if (entry->queued) {
              self->deferred_until_open_.erase(*entry->queued);
              entry->queued.reset();
            }
          }
          entry->complete(errc::common::unambiguous_timeout);
        });
    }
    entry->queued = deferred_until_open_.insert(deferred_until_open_.end(), entry);
    return true;
  }

  // Closes the bootstrap window and resumes what it held. Runs on the IO thread, at the end of a
  // successful bootstrap or at the start of close(); a failed bootstrap reaches close() first.
  void run_deferred_until_open()
  {
    std::list<std::shared_ptr<deferred_request>> deferred{};
    {
      const std::scoped_lock lock(deferred_until_open_mutex_);
      opening_ = false;
      std::swap(deferred, deferred_until_open_);
      for (const auto& entry : deferred) {
        entry->queued.reset();
      }
    }
    for (const auto& entry : deferred) {
      entry->complete({});
    }
  }

  // A DNS SRV open's handler, taken by whichever of the lookup and close() finishes first.
  auto take_dns_srv_open_handler() -> utils::movable_function<void(std::error_code)>
  {
    const std::scoped_lock lock(dns_srv_open_handler_mutex_);
    auto handler = std::move(dns_srv_open_handler_);
    dns_srv_open_handler_ = nullptr;
    return handler;
  }

  // The timeouts are not among the fields the bootstrap rewrites, so no lock is needed.
  [[nodiscard]] auto default_timeout_for(service_type type) const -> std::chrono::milliseconds
  {
    return origin_.options().default_timeout_for(type);
  }

  // origin_ copied under origin_mutex_: the IO thread rewrites it while open() bootstraps.
  auto origin() const -> std::pair<std::error_code, couchbase::core::origin>
  {
    if (stopped_) {
      return { errc::network::cluster_closed, {} };
    }
    const std::scoped_lock lock(origin_mutex_);
    return { {}, origin_ };
  }

  auto http_session_manager()
    -> std::pair<std::error_code, std::shared_ptr<io::http_session_manager>>
  {
    if (stopped_) {
      return { errc::network::cluster_closed, {} };
    }
    return { {}, session_manager_ };
  }

  auto tracer() const -> const std::shared_ptr<tracing::tracer_wrapper>&
  {
    return tracer_;
  }

  auto meter() const -> const std::shared_ptr<metrics::meter_wrapper>&
  {
    return meter_;
  }

  auto cluster_label_listener() -> const std::shared_ptr<cluster_label_listener>&
  {
    return cluster_label_listener_;
  }

private:
  // Must be called from every open path, before the connection string is logged and before any
  // session or bucket is constructed, so that connection-context prefixes built later carry their
  // tags.
  //
  // Redaction state is process-wide while it is configured per cluster, so opening a cluster may
  // only turn it on, never off: one cluster must not silently disable redaction for another, or
  // for an application that enabled it directly.
  void apply_log_redaction() const
  {
    if (origin_.options().log_redaction) {
      logger::set_log_redaction(true);
    }
    // The warning has to test the state that is in effect rather than what this cluster asked for.
    // Redaction is process-wide, so another cluster or a direct set_log_redaction() call may have
    // turned it on, and a cluster opened with only dump_configuration would then write
    // unannotated dumps into a redacted log without saying so.
    if (origin_.options().dump_configuration && logger::is_log_redaction_enabled()) {
      CB_LOG_WARNING("log redaction is enabled, but so is dump_configuration: configuration dumps "
                     "are not annotated for redaction and may contain values that are annotated "
                     "elsewhere in the log");
    }
  }

  auto setup_observability() -> bool
  {
    std::shared_ptr<io::http_session_manager> session_manager{};
    {
      const std::scoped_lock lock(update_credentials_mutex_);
      if (stopped_.load(std::memory_order_acquire) || session_manager_ == nullptr) {
        return false;
      }
      session_manager = session_manager_;
    }
    const std::scoped_lock lock(observability_mutex_);
    if (stopped_.load(std::memory_order_acquire) ||
        teardown_finished_.load(std::memory_order_acquire)) {
      return false;
    }
    // ignore the enable_tracing flag if a tracer was passed in
    if (nullptr != origin_.options().tracer) {
      tracer_ = tracing::tracer_wrapper::create(origin_.options().tracer, cluster_label_listener_);
    } else {
      if (origin_.options().enable_tracing) {
        tracer_ =
          tracing::tracer_wrapper::create(std::make_shared<tracing::threshold_logging_tracer>(
                                            ctx_, origin_.options().tracing_options),
                                          cluster_label_listener_);
      } else {
        tracer_ = tracing::tracer_wrapper::create(std::make_shared<tracing::noop_tracer>(),
                                                  cluster_label_listener_);
      }
    }
    tracer_->start();
    // ignore the metrics options if a meter was passed in.
    if (nullptr != origin_.options().meter) {
      meter_ = metrics::meter_wrapper::create(origin_.options().meter, cluster_label_listener_);
    } else {
      if (origin_.options().enable_metrics) {
        meter_ = metrics::meter_wrapper::create(
          std::make_shared<metrics::logging_meter>(ctx_, origin_.options().metrics_options),
          cluster_label_listener_);
      } else {
        meter_ = metrics::meter_wrapper::create(std::make_shared<metrics::noop_meter>(),
                                                cluster_label_listener_);
      }
    }
    meter_->start();

    session_manager->set_tracer(tracer_);
    session_manager->set_meter(meter_);

    app_telemetry_meter_->update_agent(origin_.options().user_agent_extra);
    session_manager->set_app_telemetry_meter(app_telemetry_meter_);
    app_telemetry_reporter_ =
      std::make_shared<app_telemetry_reporter>(app_telemetry_meter_, origin_, ctx_, tls_);

    if (origin_.options().enable_orphan_reporting) {
      orphan_reporter_ = std::make_shared<orphan_reporter>(ctx_, origin_.options().orphan_options);
      orphan_reporter_->start();
    }

    if (origin_.options().periodic_stats.mode != periodic_stats_mode::disabled &&
        !origin_.uses_protostellar()) {
      stats_collector_ = std::make_shared<stats::periodic_stats_collector>(
        ctx_, id_, origin_.options().periodic_stats);
      stats_collector_->start();
      session_manager_->set_stats_collector(stats_collector_);
    }
    return true;
  }

  // Counts this cluster in open_cluster_count, once until release_open_count(), and returns the
  // count including it. Returns nothing, and counts nothing, once stopped_ is set. close() sets
  // stopped_ before it calls release_open_count(), so a close() that this check misses waits for
  // the mutex and then releases the count taken here.
  auto acquire_open_count() -> std::optional<std::size_t>
  {
    const std::scoped_lock lock(open_count_mutex_);
    if (stopped_) {
      return {};
    }
    if (std::exchange(counted_, true)) {
      return open_cluster_count.load();
    }
    return open_cluster_count.fetch_add(1) + 1;
  }

  void release_open_count()
  {
    const std::scoped_lock lock(open_count_mutex_);
    if (std::exchange(counted_, false)) {
      open_cluster_count.fetch_sub(1);
    }
  }

  void warn_verification_disabled() const noexcept
  {
    try {
      CB_LOG_WARNING("[{}]: server certificate verification is disabled (tls_verify=none), so the "
                     "SDK cannot detect a man-in-the-middle. Use this for testing only.",
                     id_);
    } catch (...) { // NOLINT(bugprone-empty-catch)
      // update_credentials() calls this after the update was applied and before its sessions
      // reauthenticate, so a logging failure must not leave here.
    }
  }

  // Returns whether it logged the warning.
  auto warn_if_capella_without_tls() const -> bool
  {
    if (origin_.options().enable_tls || !has_capella_host()) {
      return false;
    }
    CB_LOG_WARNING("[{}]: a bootstrap node has a Capella hostname, but TLS is not enabled "
                   "(enable_tls=false). Capella requires TLS, so connecting will fail. Use "
                   "couchbases:// to enable TLS.",
                   id_);
    return true;
  }

  auto has_capella_host() const -> bool
  {
    auto hostnames = origin_.get_hostnames();
    return std::any_of(hostnames.begin(), hostnames.end(), [](const std::string& host) {
      return is_capella_host(host);
    });
  }

  std::string id_{ utils::random_hex_id() };
  asio::io_context& ctx_;
  asio::executor_work_guard<asio::io_context::executor_type> work_;
  tls_context_provider tls_{};
  std::shared_ptr<io::http_session_manager> session_manager_;
  std::shared_ptr<app_telemetry_reporter> app_telemetry_reporter_{};
  std::optional<io::mcbp_session> session_{};
  bool gcccp_session_is_seed_{ false };
  std::optional<io::mcbp_session> rebootstrap_session_{};
  // The nodes that rebootstrap_session_ was started with. Guarded by update_credentials_mutex_.
  origin::node_list rebootstrap_seeds_{};
  // Written under (update_credentials_mutex_, origin_mutex_); read under either mutex.
  std::uint64_t rebootstrap_generation_{ 0 };
  // Guarded by origin_mutex_. Each rebootstrap generation commits at most one forced reset.
  std::uint64_t committed_rebootstrap_generation_{ 0 };
  std::uint64_t pending_forced_reset_generation_{ 0 };
  // Guarded by origin_mutex_. Serializes consumer fan-out outside all cluster mutexes.
  bool consumer_dispatch_running_{ false };
  std::optional<pending_consumer_update> pending_consumer_update_{};
  std::atomic_bool open_completed_{ false };
  // The log says that tls_verify=none is overridden.
  std::atomic_bool verification_reported_enforced_{ false };
  std::optional<io::mcbp_session> gcccp_connecting_session_{};
  std::atomic_bool gcccp_enabled_{ false };
  io::reconnect_schedule gcccp_reconnect_schedule_{ io::kv_reconnect_backoff,
                                                    io::kv_stable_session_age };
  std::optional<asio::steady_timer> gcccp_reconnect_timer_{};
  std::optional<topology::configuration> cluster_config_{};
  topology::configuration::revision_tracker cluster_config_revision_tracker_{};
  std::shared_ptr<io::applied_revision> cluster_applied_revision_{
    std::make_shared<io::applied_revision>()
  };
  std::mutex gcccp_poll_mutex_{};
  config_push_coordinator gcccp_push_coordinator_;
  std::optional<asio::steady_timer> gcccp_poll_timer_{};
  std::optional<asio::steady_timer> gcccp_fetch_timer_{};
  bool gcccp_poll_timer_armed_{ false };
  bool gcccp_poll_in_flight_{ false };
  std::optional<io::mcbp_session> gcccp_poll_session_{};
  std::uint32_t gcccp_poll_opaque_{ 0 };
  std::shared_ptr<impl::dns_srv_tracker> dns_srv_tracker_{};
  std::mutex buckets_mutex_{};
  // Orders update_credentials() against do_open() constructing session_, and against close() moving
  // session_ and session_manager_ out.
  std::atomic<std::uint64_t> credentials_epoch_{ 0 };
  std::mutex update_credentials_mutex_{};
  std::map<std::string, std::shared_ptr<bucket>> buckets_{};
  std::set<std::shared_ptr<bucket>> closing_buckets_{};
  couchbase::core::origin origin_{};
#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
  // Set when the cluster was opened with a couchbase2:// connection string; KV ops route here
  // instead of to the MCBP session manager. Guarded by protostellar_mutex_: execute() reads it on
  // the caller's thread while close() resets it on the io thread. Always reach it through
  // protostellar_component(). Mutable so the const observers can lock.
  mutable std::mutex protostellar_mutex_{};
  std::shared_ptr<protostellar::component> protostellar_{};
  // Active couchbase2 retry-backoff waits, cancelled and completed by finish_close(). Guarded by
  // protostellar_retry_waits_mutex_ so arming and drain are totally ordered.
  std::mutex protostellar_retry_waits_mutex_{};
  bool protostellar_retry_waits_closed_{ false };
  std::unordered_map<protostellar_retry_wait*, std::weak_ptr<protostellar_retry_wait>>
    protostellar_retry_waits_{};
#endif
  std::shared_ptr<class cluster_label_listener> cluster_label_listener_{
    std::make_shared<class cluster_label_listener>()
  };
  std::mutex observability_mutex_{};
  std::shared_ptr<tracing::tracer_wrapper> tracer_{ nullptr };
  std::shared_ptr<metrics::meter_wrapper> meter_{ nullptr };
  std::shared_ptr<orphan_reporter> orphan_reporter_{ nullptr };
  // Null when statistics are disabled.
  std::shared_ptr<stats::periodic_stats_collector> stats_collector_{ nullptr };
  std::atomic_bool stopped_{ false };
  std::atomic_bool teardown_finished_{ false };
  // Whether open_cluster_count includes this cluster. Guarded by open_count_mutex_.
  std::mutex open_count_mutex_{};
  bool counted_{ false };
  std::mutex close_hooks_mutex_{};
  std::vector<std::pair<std::weak_ptr<void>, utils::movable_function<void()>>> close_hooks_{};
  std::map<std::string,
           std::vector<std::pair<std::weak_ptr<void>, utils::movable_function<void()>>>,
           std::less<>>
    bucket_close_hooks_{};
  std::mutex close_waiters_mutex_{};
  bool close_completed_{ false };
  std::vector<utils::movable_function<void()>> close_waiters_{};
  std::mutex deferred_until_open_mutex_{};
  bool opening_{ false };
  // Each entry's resume holds this cluster until it runs, as session_'s bootstrap callback does.
  // close() runs them, so the io_context must outlive the cluster and still be running when
  // close() is called.
  std::list<std::shared_ptr<deferred_request>> deferred_until_open_{};
  std::mutex dns_srv_open_handler_mutex_{};
  utils::movable_function<void(std::error_code)> dns_srv_open_handler_{};
  // Taken by origin(), update_credentials() and the writes to origin_ that can overlap them: the
  // assignment in open(), and the DNS SRV and bootstrap callbacks.
  mutable std::mutex origin_mutex_{};
  std::shared_ptr<core::app_telemetry_meter> app_telemetry_meter_{
    std::make_shared<core::app_telemetry_meter>()
  };
};

namespace
{
// Holds a replica read issued while open() bootstraps, as cluster_impl::execute() holds a
// key-value request. These reach the bucket through open_bucket(), which carries no deadline.
// `make_error` builds the response for a request whose timeout passes first.
template<typename Request, typename Handler, typename MakeError>
auto
defer_replica_read(const cluster& self,
                   const std::shared_ptr<cluster_impl>& impl,
                   Request& request,
                   Handler& handler,
                   MakeError make_error) -> bool
{
  const auto deadline = io::saturating_steady_expiry(
    request.timeout.value_or(impl->default_timeout_for(service_type::key_value)));
  return impl->defer_until_open(
    [&] {
      return [self,
              deadline,
              request = std::move(request),
              handler = std::move(handler),
              make_error = std::move(make_error)](std::error_code ec) mutable {
        if (ec) {
          return handler(make_error(request, ec));
        }
        request.timeout = remaining_until(deadline);
        self.execute(std::move(request), std::move(handler));
      };
    },
    deadline);
}

// The response for a subdocument replica read that did not run.
template<typename Response, typename Request>
auto
subdocument_replica_error(const Request& request, std::error_code ec) -> Response
{
  return Response{ make_subdocument_error_context(
    make_key_value_error_context(ec, request.id), ec, {}, {}, false) };
}
} // namespace

cluster::cluster(asio::io_context& ctx)
  : impl_{ std::make_shared<cluster_impl>(ctx) }
{
}

cluster::cluster(std::shared_ptr<cluster_impl> impl)
  : impl_{ std::move(impl) }
{
}

auto
cluster::direct_dispatch(const std::string& bucket_name,
                         std::shared_ptr<couchbase::core::mcbp::queue_request> req) const
  -> std::error_code
{
  if (impl_) {
    return impl_->direct_dispatch(bucket_name, std::move(req));
  }
  return errc::network::cluster_closed;
}

auto
cluster::direct_re_queue(const std::string& bucket_name,
                         std::shared_ptr<mcbp::queue_request> req,
                         bool is_retry) const -> std::error_code
{
  if (impl_) {
    return impl_->direct_re_queue(bucket_name, std::move(req), is_retry);
  }
  return errc::network::cluster_closed;
}

void
cluster::close(utils::movable_function<void()>&& handler) const
{
  if (impl_) {
    impl_->close(std::move(handler));
  }
}

auto
cluster::is_closed() const -> bool
{
  return !impl_ || impl_->is_closed();
}

auto
cluster::stats_collector() const -> std::shared_ptr<stats::periodic_stats_collector>
{
  return impl_ ? impl_->stats_collector() : nullptr;
}

void
cluster::silence_periodic_stats() const
{
  if (impl_) {
    impl_->silence_periodic_stats();
  }
}

void
cluster::open_bucket(const std::string& bucket_name,
                     utils::movable_function<void(std::error_code)>&& handler) const
{
  if (impl_) {
    impl_->open_bucket(bucket_name, std::move(handler));
  }
}

void
cluster::open(couchbase::core::origin origin,
              utils::movable_function<void(std::error_code)>&& handler) const
{
  if (impl_) {
    impl_->open(std::move(origin), std::move(handler));
  }
}

void
cluster::diagnostics(std::optional<std::string> report_id,
                     utils::movable_function<void(diag::diagnostics_result)>&& handler) const
{
  if (impl_) {
    impl_->diagnostics(std::move(report_id), std::move(handler));
  }
}

void
cluster::ping(std::optional<std::string> report_id,
              std::optional<std::string> bucket_name,
              std::set<service_type> services,
              std::optional<std::chrono::milliseconds> timeout,
              utils::movable_function<void(diag::ping_result)>&& handler) const
{
  if (impl_) {
    impl_->ping(std::move(report_id),
                std::move(bucket_name),
                std::move(services),
                timeout,
                std::move(handler));
  }
}

void
cluster::with_bucket_configuration(
  const std::string& bucket_name,
  utils::movable_function<void(std::error_code, std::shared_ptr<topology::configuration>)>&&
    handler) const
{
  if (impl_) {
    impl_->with_bucket_configuration(bucket_name, std::move(handler));
  }
}

void
cluster::close_bucket(const std::string& bucket_name,
                      utils::movable_function<void(std::error_code)>&& handler) const
{
  if (impl_) {
    impl_->close_bucket(bucket_name, std::move(handler));
  }
}

auto
cluster::origin() const -> std::pair<std::error_code, couchbase::core::origin>
{
  if (impl_) {
    return impl_->origin();
  }
  return { errc::network::cluster_closed, {} };
}

auto
cluster::update_credentials(const core::cluster_credentials& auth) const -> core::error
{
  if (impl_) {
    return impl_->update_credentials(auth);
  }
  return { errc::network::cluster_closed, {} };
}

auto
cluster::io_context() const -> asio::io_context&
{
  return impl_->io_context();
}

void
cluster::execute(operations::append_request request,
                 utils::movable_function<void(operations::append_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::decrement_request request,
                 utils::movable_function<void(operations::decrement_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::exists_request request,
                 utils::movable_function<void(operations::exists_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::get_request request,
                 utils::movable_function<void(operations::get_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::get_all_replicas_request request,
  utils::movable_function<void(operations::get_all_replicas_response)>&& handler) const
{
  if (impl_->is_protostellar()) {
    return handler(operations::get_all_replicas_response{
      make_key_value_error_context(errc::common::feature_not_available, request.id) });
  }
  if (defer_replica_read(*this, impl_, request, handler, [](const auto& r, std::error_code ec) {
        return operations::get_all_replicas_response{ make_key_value_error_context(ec, r.id) };
      })) {
    return;
  }
  return request.execute(impl_, std::move(handler));
}

void
cluster::execute(operations::get_and_lock_request request,
                 utils::movable_function<void(operations::get_and_lock_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::get_and_touch_request request,
                 utils::movable_function<void(operations::get_and_touch_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::get_any_replica_request request,
  utils::movable_function<void(operations::get_any_replica_response)>&& handler) const
{
  if (impl_->is_protostellar()) {
    return handler(operations::get_any_replica_response{
      make_key_value_error_context(errc::common::feature_not_available, request.id) });
  }
  if (defer_replica_read(*this, impl_, request, handler, [](const auto& r, std::error_code ec) {
        return operations::get_any_replica_response{ make_key_value_error_context(ec, r.id) };
      })) {
    return;
  }
  return request.execute(impl_, std::move(handler));
}

void
cluster::execute(operations::get_projected_request request,
                 utils::movable_function<void(operations::get_projected_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::increment_request request,
                 utils::movable_function<void(operations::increment_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::insert_request request,
                 utils::movable_function<void(operations::insert_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::lookup_in_request request,
                 utils::movable_function<void(operations::lookup_in_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::lookup_in_any_replica_request request,
  utils::movable_function<void(operations::lookup_in_any_replica_response)>&& handler) const
{
  if (impl_->is_protostellar()) {
    return handler(operations::lookup_in_any_replica_response{ make_subdocument_error_context(
      make_key_value_error_context(errc::common::feature_not_available, request.id),
      errc::common::feature_not_available,
      {},
      {},
      false) });
  }
  if (defer_replica_read(*this, impl_, request, handler, [](const auto& r, std::error_code ec) {
        return subdocument_replica_error<operations::lookup_in_any_replica_response>(r, ec);
      })) {
    return;
  }
  return request.execute(impl_, std::move(handler));
}

void
cluster::execute(
  operations::lookup_in_all_replicas_request request,
  utils::movable_function<void(operations::lookup_in_all_replicas_response)>&& handler) const
{
  if (impl_->is_protostellar()) {
    return handler(operations::lookup_in_all_replicas_response{ make_subdocument_error_context(
      make_key_value_error_context(errc::common::feature_not_available, request.id),
      errc::common::feature_not_available,
      {},
      {},
      false) });
  }
  if (defer_replica_read(*this, impl_, request, handler, [](const auto& r, std::error_code ec) {
        return subdocument_replica_error<operations::lookup_in_all_replicas_response>(r, ec);
      })) {
    return;
  }
  return request.execute(impl_, std::move(handler));
}

void
cluster::execute(operations::mutate_in_request request,
                 utils::movable_function<void(operations::mutate_in_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::prepend_request request,
                 utils::movable_function<void(operations::prepend_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::query_request request,
                 utils::movable_function<void(operations::query_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::query_stream(operations::query_request request,
                      utils::movable_function<void(couchbase::core::query_stream,
                                                   error_context::query)>&& handler) const
{
  if (impl_->uses_couchbase2_scheme()) {
    error_context::query ctx{};
    ctx.ec = errc::common::feature_not_available;
    ctx.statement = request.statement;
    ctx.client_context_id = request.client_context_id.has_value() ? *request.client_context_id
                                                                  : uuid::to_string(uuid::random());
    ctx.method = "POST";
    ctx.path = "/query/service";
    return handler({}, std::move(ctx));
  }
  if (const auto deadline = io::saturating_steady_expiry(
        request.timeout.value_or(impl_->default_timeout_for(service_type::query)));
      impl_->defer_until_open(
        [&, self = *this] {
          return [self, deadline, request = std::move(request), handler = std::move(handler)](
                   std::error_code ec) mutable {
            if (ec) {
              error_context::query ctx{};
              ctx.ec = ec;
              ctx.statement = request.statement;
              ctx.client_context_id = request.client_context_id.has_value()
                                        ? *request.client_context_id
                                        : uuid::to_string(uuid::random());
              return handler({}, std::move(ctx));
            }
            request.timeout = remaining_until(deadline);
            self.query_stream(std::move(request), std::move(handler));
          };
        },
        deadline)) {
    return;
  }
  // Mirror operations::query_request::encode_to: use_replica is only honored when the cluster
  // advertises read-from-replica support, otherwise the request is rejected up front. Rejected here
  // means nothing was dispatched, so the context can only describe the request itself.
  if (request.use_replica.has_value()) {
    auto reject = [&request](std::error_code ec) {
      error_context::query ctx{};
      ctx.ec = ec;
      ctx.statement = request.statement;
      // Generate an id when the caller supplied none, the way every dispatched path does, so even
      // a request rejected before dispatch has a context that can be correlated with the logs.
      // Not value_or(): its argument is evaluated whether or not the optional is engaged, which
      // would generate and format a UUID only to discard it whenever the caller supplied an id.
      ctx.client_context_id = request.client_context_id.has_value()
                                ? *request.client_context_id
                                : uuid::to_string(uuid::random());
      ctx.method = "POST";
      ctx.path = "/query/service";
      return ctx;
    };
    auto [ec, manager] = impl_->http_session_manager();
    if (ec) {
      return handler({}, reject(ec));
    }
    if (!manager->configuration_capabilities().supports_read_from_replica()) {
      return handler({}, reject(errc::common::feature_not_available));
    }
  }

  auto cluster_opts = impl_->origin().second.options();
  auto default_timeout = cluster_opts.default_timeout_for(service_type::query);
  http_component http{ impl_->io_context(),
                       core_sdk_shim{ *this },
                       cluster_opts.default_retry_strategy_ };
  const query_stream_component component{
    impl_->io_context(), std::move(http), default_timeout, cluster_opts.streaming
  };
  component.execute(std::move(request), std::move(handler));
}

namespace
{
template<typename Request, typename Handler>
void
run_conversational(std::shared_ptr<cluster_impl> impl,
                   cluster self,
                   Request request,
                   Handler&& handler)
{
  if (impl->uses_couchbase2_scheme()) {
    return conversational_query::component::reject(
      request, errc::common::feature_not_available, std::forward<Handler>(handler));
  }
  const auto default_timeout = impl->default_timeout_for(service_type::query);
  if (const auto deadline =
        io::saturating_steady_expiry(request.controls.timeout.value_or(default_timeout));
      impl->defer_until_open(
        [&] {
          return [impl,
                  self,
                  deadline,
                  request = std::move(request),
                  handler = std::forward<Handler>(handler)](std::error_code ec) mutable {
            if (ec) {
              return conversational_query::component::reject(request, ec, std::move(handler));
            }
            request.controls.timeout = remaining_until(deadline);
            run_conversational(impl, self, std::move(request), std::move(handler));
          };
        },
        deadline)) {
    return;
  }
  const conversational_query::component component{
    impl->io_context(), self, default_timeout, impl->origin().second.options().streaming
  };
  component.execute(std::move(request), std::forward<Handler>(handler));
}
} // namespace

void
cluster::conversational_query(
  conversational_query::one_shot_request request,
  utils::movable_function<void(conversational_query::stream, error_context::conversational_query)>&&
    handler) const
{
  run_conversational(impl_, *this, std::move(request), std::move(handler));
}

void
cluster::conversational_query_ask(
  conversational_query::ask_request request,
  utils::movable_function<void(conversational_query::stream, error_context::conversational_query)>&&
    handler) const
{
  run_conversational(impl_, *this, std::move(request), std::move(handler));
}

void
cluster::conversational_query_begin_chat(
  conversational_query::begin_chat_request request,
  utils::movable_function<void(conversational_query::lifecycle_result)>&& handler) const
{
  run_conversational(impl_, *this, std::move(request), std::move(handler));
}

void
cluster::conversational_query_pause(
  conversational_query::pause_request request,
  utils::movable_function<void(conversational_query::lifecycle_result)>&& handler) const
{
  run_conversational(impl_, *this, std::move(request), std::move(handler));
}

void
cluster::conversational_query_resume(
  conversational_query::resume_request request,
  utils::movable_function<void(conversational_query::lifecycle_result)>&& handler) const
{
  run_conversational(impl_, *this, std::move(request), std::move(handler));
}

void
cluster::conversational_query_end(
  conversational_query::end_request request,
  utils::movable_function<void(conversational_query::lifecycle_result)>&& handler) const
{
  run_conversational(impl_, *this, std::move(request), std::move(handler));
}

void
cluster::analytics_query_stream(
  operations::analytics_request request,
  utils::movable_function<void(couchbase::core::analytics_stream, error_context::analytics)>&&
    handler) const
{
  if (impl_->uses_couchbase2_scheme()) {
    error_context::analytics ctx{};
    ctx.ec = errc::common::feature_not_available;
    ctx.statement = request.statement;
    ctx.client_context_id = request.client_context_id.has_value() ? *request.client_context_id
                                                                  : uuid::to_string(uuid::random());
    ctx.method = "POST";
    ctx.path = "/query/service";
    return handler({}, std::move(ctx));
  }
  if (const auto deadline = io::saturating_steady_expiry(
        request.timeout.value_or(impl_->default_timeout_for(service_type::analytics)));
      impl_->defer_until_open(
        [&, self = *this] {
          return [self, deadline, request = std::move(request), handler = std::move(handler)](
                   std::error_code ec) mutable {
            if (ec) {
              error_context::analytics ctx{};
              ctx.ec = ec;
              ctx.statement = request.statement;
              ctx.client_context_id = request.client_context_id.has_value()
                                        ? *request.client_context_id
                                        : uuid::to_string(uuid::random());
              return handler({}, std::move(ctx));
            }
            request.timeout = remaining_until(deadline);
            self.analytics_query_stream(std::move(request), std::move(handler));
          };
        },
        deadline)) {
    return;
  }
  auto cluster_opts = impl_->origin().second.options();
  auto default_timeout = cluster_opts.default_timeout_for(service_type::analytics);
  http_component http{ impl_->io_context(),
                       core_sdk_shim{ *this },
                       cluster_opts.default_retry_strategy_ };
  const analytics_stream_component component{
    impl_->io_context(), std::move(http), default_timeout, cluster_opts.streaming
  };
  component.execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::remove_request request,
                 utils::movable_function<void(operations::remove_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::replace_request request,
                 utils::movable_function<void(operations::replace_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::search_request request,
                 utils::movable_function<void(operations::search_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::touch_request request,
                 utils::movable_function<void(operations::touch_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::unlock_request request,
                 utils::movable_function<void(operations::unlock_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::upsert_request request,
                 utils::movable_function<void(operations::upsert_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::document_view_request request,
                 utils::movable_function<void(operations::document_view_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::http_noop_request request,
                 utils::movable_function<void(operations::http_noop_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_dataset_create_request request,
  utils::movable_function<void(operations::management::analytics_dataset_create_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_dataset_drop_request request,
  utils::movable_function<void(operations::management::analytics_dataset_drop_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_dataset_get_all_request request,
  utils::movable_function<void(operations::management::analytics_dataset_get_all_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_dataverse_create_request request,
  utils::movable_function<void(operations::management::analytics_dataverse_create_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_dataverse_drop_request request,
  utils::movable_function<void(operations::management::analytics_dataverse_drop_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_get_pending_mutations_request request,
  utils::movable_function<void(operations::management::analytics_get_pending_mutations_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_index_create_request request,
  utils::movable_function<void(operations::management::analytics_index_create_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_index_drop_request request,
  utils::movable_function<void(operations::management::analytics_index_drop_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_index_get_all_request request,
  utils::movable_function<void(operations::management::analytics_index_get_all_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_link_connect_request request,
  utils::movable_function<void(operations::management::analytics_link_connect_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_link_disconnect_request request,
  utils::movable_function<void(operations::management::analytics_link_disconnect_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_link_drop_request request,
  utils::movable_function<void(operations::management::analytics_link_drop_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_link_get_all_request request,
  utils::movable_function<void(operations::management::analytics_link_get_all_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::bucket_create_request request,
  utils::movable_function<void(operations::management::bucket_create_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::bucket_drop_request request,
  utils::movable_function<void(operations::management::bucket_drop_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::bucket_flush_request request,
  utils::movable_function<void(operations::management::bucket_flush_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::bucket_get_request request,
  utils::movable_function<void(operations::management::bucket_get_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::bucket_get_all_request request,
  utils::movable_function<void(operations::management::bucket_get_all_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::bucket_update_request request,
  utils::movable_function<void(operations::management::bucket_update_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::collection_create_request request,
  utils::movable_function<void(operations::management::collection_create_response)>&& handler) const
{
  if (request.history.has_value()) {
    return impl_->execute_with_bucket_capability_check(
      std::move(request), bucket_capability::non_deduped_history, std::move(handler));
  }
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::collection_update_request request,
  utils::movable_function<void(operations::management::collection_update_response)>&& handler) const
{
  if (request.history.has_value()) {
    return impl_->execute_with_bucket_capability_check(
      std::move(request), bucket_capability::non_deduped_history, std::move(handler));
  }
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::collection_drop_request request,
  utils::movable_function<void(operations::management::collection_drop_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::collections_manifest_get_request request,
  utils::movable_function<void(operations::management::collections_manifest_get_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::scope_create_request request,
  utils::movable_function<void(operations::management::scope_create_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::scope_drop_request request,
  utils::movable_function<void(operations::management::scope_drop_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::scope_get_all_request request,
  utils::movable_function<void(operations::management::scope_get_all_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::eventing_deploy_function_request request,
  utils::movable_function<void(operations::management::eventing_deploy_function_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::eventing_drop_function_request request,
  utils::movable_function<void(operations::management::eventing_drop_function_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::eventing_get_all_functions_request request,
  utils::movable_function<void(operations::management::eventing_get_all_functions_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::eventing_get_function_request request,
  utils::movable_function<void(operations::management::eventing_get_function_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::eventing_get_status_request request,
  utils::movable_function<void(operations::management::eventing_get_status_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::eventing_pause_function_request request,
  utils::movable_function<void(operations::management::eventing_pause_function_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::eventing_resume_function_request request,
  utils::movable_function<void(operations::management::eventing_resume_function_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::eventing_undeploy_function_request request,
  utils::movable_function<void(operations::management::eventing_undeploy_function_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::eventing_upsert_function_request request,
  utils::movable_function<void(operations::management::eventing_upsert_function_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::view_index_drop_request request,
  utils::movable_function<void(operations::management::view_index_drop_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::view_index_get_request request,
  utils::movable_function<void(operations::management::view_index_get_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::view_index_get_all_request request,
  utils::movable_function<void(operations::management::view_index_get_all_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::view_index_upsert_request request,
  utils::movable_function<void(operations::management::view_index_upsert_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::change_password_request request,
  utils::movable_function<void(operations::management::change_password_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::group_drop_request request,
  utils::movable_function<void(operations::management::group_drop_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::group_get_request request,
  utils::movable_function<void(operations::management::group_get_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::group_get_all_request request,
  utils::movable_function<void(operations::management::group_get_all_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::group_upsert_request request,
  utils::movable_function<void(operations::management::group_upsert_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::role_get_all_request request,
  utils::movable_function<void(operations::management::role_get_all_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::user_drop_request request,
  utils::movable_function<void(operations::management::user_drop_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::user_get_request request,
  utils::movable_function<void(operations::management::user_get_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::user_get_all_request request,
  utils::movable_function<void(operations::management::user_get_all_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::user_upsert_request request,
  utils::movable_function<void(operations::management::user_upsert_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::search_get_stats_request request,
  utils::movable_function<void(operations::management::search_get_stats_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::search_index_analyze_document_request request,
  utils::movable_function<void(operations::management::search_index_analyze_document_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::search_index_control_ingest_request request,
  utils::movable_function<void(operations::management::search_index_control_ingest_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::search_index_control_plan_freeze_request request,
  utils::movable_function<void(operations::management::search_index_control_plan_freeze_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::search_index_control_query_request request,
  utils::movable_function<void(operations::management::search_index_control_query_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::search_index_drop_request request,
  utils::movable_function<void(operations::management::search_index_drop_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::search_index_get_request request,
  utils::movable_function<void(operations::management::search_index_get_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::search_index_get_all_request request,
  utils::movable_function<void(operations::management::search_index_get_all_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::search_index_get_documents_count_request request,
  utils::movable_function<void(operations::management::search_index_get_documents_count_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::search_index_get_stats_request request,
  utils::movable_function<void(operations::management::search_index_get_stats_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::search_index_upsert_request request,
  utils::movable_function<void(operations::management::search_index_upsert_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::query_index_build_request request,
  utils::movable_function<void(operations::management::query_index_build_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::query_index_build_deferred_request request,
  utils::movable_function<void(operations::management::query_index_build_deferred_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::query_index_create_request request,
  utils::movable_function<void(operations::management::query_index_create_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::query_index_drop_request request,
  utils::movable_function<void(operations::management::query_index_drop_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::query_index_get_all_request request,
  utils::movable_function<void(operations::management::query_index_get_all_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::query_index_get_all_deferred_request request,
  utils::movable_function<void(operations::management::query_index_get_all_deferred_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::query_index_wait_for_online_request request,
  utils::movable_function<void(operations::management::query_index_wait_for_online_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::bucket_describe_request request,
  utils::movable_function<void(operations::management::bucket_describe_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::cluster_describe_request request,
  utils::movable_function<void(operations::management::cluster_describe_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::cluster_developer_preview_enable_request request,
  utils::movable_function<void(operations::management::cluster_developer_preview_enable_response)>&&
    handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::freeform_request request,
  utils::movable_function<void(operations::management::freeform_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::get_replica_request request,
                 utils::movable_function<void(operations::get_replica_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(impl::observe_seqno_request request,
                 utils::movable_function<void(impl::observe_seqno_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_link_replace_request<
    management::analytics::azure_blob_external_link> request,
  utils::movable_function<void(operations::management::analytics_link_replace_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_link_replace_request<
    management::analytics::couchbase_remote_link> request,
  utils::movable_function<void(operations::management::analytics_link_replace_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_link_replace_request<management::analytics::s3_external_link>
    request,
  utils::movable_function<void(operations::management::analytics_link_replace_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_link_create_request<
    management::analytics::azure_blob_external_link> request,
  utils::movable_function<void(operations::management::analytics_link_create_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_link_create_request<
    management::analytics::couchbase_remote_link> request,
  utils::movable_function<void(operations::management::analytics_link_create_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(
  operations::management::analytics_link_create_request<management::analytics::s3_external_link>
    request,
  utils::movable_function<void(operations::management::analytics_link_create_response)>&& handler)
  const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::analytics_request request,
                 utils::movable_function<void(operations::analytics_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::upsert_request_with_legacy_durability request,
                 utils::movable_function<void(operations::upsert_response)>&& handler) const
{
  if (impl_->is_protostellar()) {
    return handler(operations::upsert_response{
      make_key_value_error_context(errc::common::feature_not_available, request.id) });
  }
  return request.execute(*this, std::move(handler));
}

void
cluster::execute(operations::insert_request_with_legacy_durability request,
                 utils::movable_function<void(operations::insert_response)>&& handler) const
{
  if (impl_->is_protostellar()) {
    return handler(operations::insert_response{
      make_key_value_error_context(errc::common::feature_not_available, request.id) });
  }
  return request.execute(*this, std::move(handler));
}

void
cluster::execute(operations::append_request_with_legacy_durability request,
                 utils::movable_function<void(operations::append_response)>&& handler) const
{
  if (impl_->is_protostellar()) {
    return handler(operations::append_response{
      make_key_value_error_context(errc::common::feature_not_available, request.id) });
  }
  return request.execute(*this, std::move(handler));
}

void
cluster::execute(operations::prepend_request_with_legacy_durability request,
                 utils::movable_function<void(operations::prepend_response)>&& handler) const
{
  if (impl_->is_protostellar()) {
    return handler(operations::prepend_response{
      make_key_value_error_context(errc::common::feature_not_available, request.id) });
  }
  return request.execute(*this, std::move(handler));
}

void
cluster::execute(operations::replace_request_with_legacy_durability request,
                 utils::movable_function<void(operations::replace_response)>&& handler) const
{
  if (impl_->is_protostellar()) {
    return handler(operations::replace_response{
      make_key_value_error_context(errc::common::feature_not_available, request.id) });
  }
  return request.execute(*this, std::move(handler));
}

void
cluster::execute(operations::mutate_in_request_with_legacy_durability request,
                 utils::movable_function<void(operations::mutate_in_response)>&& handler) const
{
  if (impl_->is_protostellar()) {
    return handler(operations::mutate_in_response{ make_subdocument_error_context(
      make_key_value_error_context(errc::common::feature_not_available, request.id),
      errc::common::feature_not_available,
      {},
      {},
      false) });
  }
  return request.execute(*this, std::move(handler));
}

void
cluster::execute(operations::remove_request_with_legacy_durability request,
                 utils::movable_function<void(operations::remove_response)>&& handler) const
{
  if (impl_->is_protostellar()) {
    return handler(operations::remove_response{
      make_key_value_error_context(errc::common::feature_not_available, request.id) });
  }
  return request.execute(*this, std::move(handler));
}

void
cluster::execute(operations::increment_request_with_legacy_durability request,
                 utils::movable_function<void(operations::increment_response)>&& handler) const
{
  if (impl_->is_protostellar()) {
    return handler(operations::increment_response{
      make_key_value_error_context(errc::common::feature_not_available, request.id) });
  }
  return request.execute(*this, std::move(handler));
}

void
cluster::execute(operations::decrement_request_with_legacy_durability request,
                 utils::movable_function<void(operations::decrement_response)>&& handler) const
{
  if (impl_->is_protostellar()) {
    return handler(operations::decrement_response{
      make_key_value_error_context(errc::common::feature_not_available, request.id) });
  }
  return request.execute(*this, std::move(handler));
}

void
cluster::execute(impl::lookup_in_replica_request request,
                 utils::movable_function<void(impl::lookup_in_replica_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::lookup_in_replica_request_with_cancellation request,
                 utils::movable_function<void(impl::lookup_in_replica_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::lookup_in_request_with_cancellation request,
                 utils::movable_function<void(operations::lookup_in_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::get_replica_request_with_cancellation request,
                 utils::movable_function<void(operations::get_replica_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

void
cluster::execute(operations::get_request_with_cancellation request,
                 utils::movable_function<void(operations::get_response)>&& handler) const
{
  return impl_->execute(std::move(request), std::move(handler));
}

auto
cluster::http_session_manager() const
  -> std::pair<std::error_code, std::shared_ptr<io::http_session_manager>>
{
  return impl_->http_session_manager();
}

auto
cluster::to_string() const -> std::string
{
  return fmt::format(R"(#<cluster:{} impl={}, use_count={}>)",
                     static_cast<const void*>(this),
                     impl_ ? static_cast<const void*>(impl_.get()) : "(none)",
                     impl_ ? std::to_string(impl_.use_count()) : "(none)");
}

auto
cluster::tracer() const -> std::shared_ptr<tracing::tracer_wrapper>
{
  return impl_->tracer();
}

auto
cluster::meter() const -> std::shared_ptr<metrics::meter_wrapper>
{
  return impl_->meter();
}

auto
cluster::cluster_label_listener() const -> const std::shared_ptr<core::cluster_label_listener>&
{
  return impl_->cluster_label_listener();
}

auto
cluster::find_bucket_by_name(const std::string& name) const -> std::shared_ptr<bucket>
{
  return impl_->find_bucket_by_name(name);
}

auto
cluster::is_protostellar() const -> bool
{
#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
  if (impl_) {
    return impl_->is_protostellar();
  }
#endif
  return false;
}

void
cluster::finish_teardown() const
{
  if (impl_) {
    impl_->finish_teardown();
  }
}

auto
cluster::add_close_hook(std::weak_ptr<void> owner, utils::movable_function<void()>&& hook) const
  -> bool
{
  if (!impl_) {
    return false;
  }
  return impl_->add_close_hook(std::move(owner), std::move(hook));
}

auto
cluster::add_bucket_close_hook(std::string bucket_name,
                               std::weak_ptr<void> owner,
                               utils::movable_function<void()>&& hook) const -> bool
{
  if (!impl_) {
    return false;
  }
  return impl_->add_bucket_close_hook(std::move(bucket_name), std::move(owner), std::move(hook));
}

void
cluster::protostellar_health_check(
  [[maybe_unused]] std::chrono::milliseconds timeout,
  utils::movable_function<void(protostellar_health_check_result)>&& handler) const
{
#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
  if (impl_ && impl_->is_protostellar()) {
    impl_->protostellar_health_check(timeout, std::move(handler));
    return;
  }
#endif
  if (impl_) {
    asio::post(impl_->io_context(), [handler = std::move(handler)]() mutable {
      handler(protostellar_health_check_result{ errc::common::feature_not_available });
    });
    return;
  }
  handler(protostellar_health_check_result{ errc::common::feature_not_available });
}

auto
cluster::protostellar_channel_failed() const -> bool
{
#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
  if (impl_ && impl_->is_protostellar()) {
    return impl_->protostellar_channel_failed();
  }
#endif
  return false;
}

} // namespace couchbase::core
