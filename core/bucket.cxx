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

#include "bucket.hxx"

#include "bucket_unit_test_api.hxx"

#include "collection_id_cache_entry.hxx"
#include "core/app_telemetry_meter.hxx"
#include "core/cluster_options.hxx"
#include "core/config_listener.hxx"
#include "core/config_poll_policy.hxx"
#include "core/config_push_tracker.hxx"
#include "core/document_id.hxx"
#include "core/error_context/key_value_error_map_info.hxx"
#include "core/error_context/key_value_status_code.hxx"
#include "core/io/configuration_belongs_to_session.hxx"
#include "core/io/mcbp_message.hxx"
#include "core/io/reconnect_backoff.hxx"
#include "core/io/reconnect_schedule.hxx"
#include "core/io/steady_clock_utils.hxx"
#include "core/logger/logger.hxx"
#include "core/logger/redaction.hxx"
#include "core/mcbp/codec.hxx"
#include "core/metrics/meter_wrapper.hxx"
#include "core/protocol/client_opcode.hxx"
#include "core/protocol/client_request.hxx"
#include "core/protocol/hello_feature.hxx"
#include "core/response_handler.hxx"
#include "core/service_type.hxx"
#include "core/stats/periodic_stats_collector.hxx"
#include "core/topology/configuration_log.hxx"
#include "core/tracing/constants.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/crc32.hxx"
#include "core/utils/movable_function.hxx"
#include "dispatcher.hxx"
#include "impl/bootstrap_state_listener.hxx"
#include "mcbp/operation_queue.hxx"
#include "mcbp/queue_request.hxx"
#include "mcbp/queue_response.hxx"
#include "origin.hxx"
#include "ping_collector.hxx"
#include "protocol/cmd_get_cluster_config.hxx"
#include "retry_orchestrator.hxx"

#include <couchbase/build_config.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/retry_reason.hxx>
#include <couchbase/retry_strategy.hxx>

#include <asio/defer.hpp>
#include <asio/error.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/ssl/context.hpp>
#include <gsl/span>
#include <spdlog/fmt/fmt.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>

#include <exception>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <shared_mutex>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

namespace couchbase::core
{
namespace
{
class session_bootstrap_state_listener final : public impl::bootstrap_state_listener
{
public:
  explicit session_bootstrap_state_listener(
    std::shared_ptr<impl::bootstrap_state_listener> delegate)
    : delegate_{ std::move(delegate) }
  {
  }

  void report_bootstrap_error(const std::string& endpoint, std::error_code ec) override
  {
    if (delegate_ != nullptr) {
      delegate_->report_bootstrap_error(endpoint, ec);
    }
  }

  void report_bootstrap_success(const std::vector<std::string>& /* endpoints */) override
  {
    // Bucket membership is published from bucket_impl in configuration application order.
  }

  void register_config_listener(std::shared_ptr<config_listener> listener) override
  {
    if (delegate_ != nullptr) {
      delegate_->register_config_listener(std::move(listener));
    }
  }

  void unregister_config_listener(std::shared_ptr<config_listener> listener) override
  {
    if (delegate_ != nullptr) {
      delegate_->unregister_config_listener(std::move(listener));
    }
  }

private:
  std::shared_ptr<impl::bootstrap_state_listener> delegate_;
};
} // namespace

class bucket_impl
  : public std::enable_shared_from_this<bucket_impl>
  , public config_listener
  , public response_handler
{
public:
  bucket_impl(std::string client_id,
              std::string name,
              couchbase::core::origin origin,
              std::shared_ptr<tracing::tracer_wrapper> tracer,
              std::shared_ptr<metrics::meter_wrapper> meter,
              std::shared_ptr<orphan_reporter> orphan_reporter,
              std::shared_ptr<core::app_telemetry_meter> app_telemetry,
              std::vector<protocol::hello_feature> known_features,
              std::shared_ptr<impl::bootstrap_state_listener> state_listener,
              asio::io_context& ctx,
              tls_context_provider& tls,
              std::shared_ptr<stats::periodic_stats_collector> stats_collector)
    : client_id_{ std::move(client_id) }
    , name_{ std::move(name) }
    , log_prefix_{ fmt::format("[{}/{}]", client_id_, logger::metadata(name_)) }
    , tracer_{ std::move(tracer) }
    , meter_{ std::move(meter) }
    , orphan_reporter_{ std::move(orphan_reporter) }
    , app_telemetry_meter_{ std::move(app_telemetry) }
    , known_features_{ std::move(known_features) }
    , state_listener_{ std::move(state_listener) }
    , session_state_listener_{ state_listener_ != nullptr
                                 ? std::make_shared<session_bootstrap_state_listener>(
                                     state_listener_)
                                 : nullptr }
    , origin_{ std::move(origin) }
    , codec_{ { known_features_.begin(), known_features_.end() } }
    , ctx_{ ctx }
    , tls_{ tls }
    , stats_collector_{ std::move(stats_collector) }
    , heartbeat_timer_(ctx_)
    , push_coordinator_(ctx_)
    , restart_timer_(ctx_)
  {
  }

  auto resolve_response(const std::shared_ptr<mcbp::queue_request>& req,
                        const std::shared_ptr<mcbp::queue_response>& resp,
                        std::error_code ec,
                        retry_reason reason,
                        std::optional<key_value_error_map_info> error_info)
  {
    // TODO(SA): copy from mcbp_command, subject to refactor later
#ifdef COUCHBASE_CXX_CLIENT_CREATE_OPERATION_SPAN_IN_CORE
    metrics::metric_attributes attrs{
      tracing::service::key_value,
      fmt::format("{}", req->command_),
      metrics::standardized_error_type(ec),
      name_,
      req->scope_name_,
      req->collection_name_,
    };
    meter_->record_value(std::move(attrs), req->dispatched_time_);
#endif

    if (ec == asio::error::operation_aborted) {
      // TODO(SA): fix tracing
      //  self->span_->add_tag(tracing::attributes::orphan, "aborted");
      return req->try_callback(resp,
                               req->idempotent() ? errc::common::unambiguous_timeout
                                                 : errc::common::ambiguous_timeout);
    }
    if (ec == errc::common::request_canceled) {
      if (!req->idempotent() && !allows_non_idempotent_retry(reason)) {
        // TODO(SA): fix tracing
        // self->span_->add_tag(tracing::attributes::orphan, "canceled");
        return req->try_callback(resp, ec);
      }
      if (reason == retry_reason::key_value_not_my_vbucket ||
          (resp && resp->status_code_ == key_value_status_code::not_my_vbucket)) {
        req->refused_config_generation_ = req->dispatched_config_generation_;
      }
      if (!backoff_and_retry(req,
                             reason == retry_reason::do_not_retry ? retry_reason::node_not_available
                                                                  : reason)) {
        // The retry was refused, so nothing else will carry this request: complete it here, as
        // every other caller of backoff_and_retry() does.
        req->try_callback(resp, ec);
      }
      return;
    }
    key_value_status_code status{ key_value_status_code::unknown };
    if (resp) {
      status = resp->status_code_;
    }
    if (status == key_value_status_code::not_my_vbucket) {
      req->refused_config_generation_ = req->dispatched_config_generation_;
      reason = retry_reason::key_value_not_my_vbucket;
    }
    if (status == key_value_status_code::unknown && error_info &&
        error_info.value().has_retry_attribute()) {
      reason = retry_reason::key_value_error_map_retry_indicated;
    } else {
      switch (status) {
        case key_value_status_code::unknown_collection:
          /*
           * SDK-RFC 0049 (SDK3 Retry Handling), section "Response Code Retry List":
           * > Explicitly excluded here is the GetCollectionID KV command, since it returns 0x88 if
           * > the collection is not found.
           *
           * The request completes with collection_not_found.
           */
          if (req->command_ == protocol::client_opcode::get_collection_id ||
              req->command_ == protocol::client_opcode::range_scan_continue ||
              req->command_ == protocol::client_opcode::range_scan_cancel) {
            reason = retry_reason::do_not_retry;
            break;
          }
          /**
           * The server does not recognise the collection id we sent. This covers two cases:
           *
           *   1. The collection was dropped and recreated, so its id changed. The cached id we sent
           *      is now stale and re-sending it would loop forever. We must invalidate the cache
           *      and re-resolve the id via GetCollectionID before retrying.
           *   2. The node's collection manifest simply lags ns_server's view: the id is still valid
           *      but has not propagated to this particular KV node yet. Here re-sending the same id
           *      succeeds once the manifest catches up, bounded by the operation timeout.
           *
           * Prefer re-resolution: if the request was dispatched through the collection-id cache the
           * hook invalidates the cached id and schedules a re-resolution retry (covering case 1,
           * and case 2 too since GetCollectionID re-fetches). This matches the legacy mcbp_command
           * path, which handled both via handle_unknown_collection(); when KV ops were migrated to
           * this path that handling was dropped and the status surfaced directly as
           * collection_not_found, which consumers such as the range scan orchestrator treat as
           * fatal.
           *
           * If the hook declines, the request completes without consulting the retry strategy a
           * second time. If there is no hook (request bypassed the cid cache) or the hook returns
           * not_applicable, fall back to a bounded collection-outdated retry with the same id,
           * which still recovers case 2.
           */
          if (req->on_unknown_collection_) {
            switch (req->on_unknown_collection_()) {
              case mcbp::unknown_collection_outcome::retried:
                return;
              case mcbp::unknown_collection_outcome::declined:
                reason = retry_reason::do_not_retry;
                break;
              case mcbp::unknown_collection_outcome::not_applicable:
                reason = retry_reason::key_value_collection_outdated;
                break;
            }
            break;
          }
          reason = retry_reason::key_value_collection_outdated;
          break;
        case key_value_status_code::config_only:
          /**
           * The node has a configuration but is not serving data operations yet (e.g. during
           * warmup or rebalance). Mirror the legacy path: fetch a fresh configuration and retry so
           * the request is routed to a node that can serve it.
           */
          CB_LOG_DEBUG(
            "{} server returned config_only status, meaning that the node does not serve "
            "data operations, requesting new configuration and retrying",
            log_prefix_);
          fetch_config();
          reason = retry_reason::service_response_code_indicated;
          break;
        case key_value_status_code::locked:
          if (req->command_ != protocol::client_opcode::unlock) {
            /**
             * special case for unlock command, when it should not be retried, because it does not
             * make sense (someone else unlocked the document)
             */
            reason = retry_reason::key_value_locked;
          }
          break;
        case key_value_status_code::temporary_failure:
          reason = retry_reason::key_value_temporary_failure;
          break;
        case key_value_status_code::sync_write_in_progress:
          reason = retry_reason::key_value_sync_write_in_progress;
          break;
        case key_value_status_code::sync_write_re_commit_in_progress:
          reason = retry_reason::key_value_sync_write_re_commit_in_progress;
          break;
        default:
          break;
      }
    }
    if (reason == retry_reason::do_not_retry || !backoff_and_retry(req, reason)) {
      return req->try_callback(resp, ec);
    }
  }

  void handle_response(std::shared_ptr<mcbp::queue_request> req,
                       std::optional<io::mcbp_session> /* session */,
                       std::error_code error,
                       retry_reason reason,
                       io::mcbp_message msg,
                       std::optional<key_value_error_map_info> error_info) override
  {
    auto resp = decode_response(req, error, msg);
    resolve_response(req, resp, error, reason, std::move(error_info));
  }

  auto decode_response(const std::shared_ptr<mcbp::queue_request>& req,
                       std::error_code& error,
                       io::mcbp_message& msg) -> std::shared_ptr<mcbp::queue_response>
  {
    if (msg.header.magic == 0) {
      return nullptr;
    }
    auto header = msg.header_data();
    auto [packet, size, err] =
      codec_.decode_packet(gsl::span(header.data(), header.size()), msg.body);
    if (err) {
      error = errc::network::protocol_error;
      return nullptr;
    }
    req->record_dispatch_response(
      packet.server_duration_frame_.has_value()
        ? std::make_optional(packet.server_duration_frame_->server_duration)
        : std::nullopt,
      packet.status_code_ != key_value_status_code::success);
    return std::make_shared<mcbp::queue_response>(std::move(packet));
  }

  void start_dispatch_span(const std::shared_ptr<mcbp::queue_request>& req,
                           const io::mcbp_session& session)
  {
    if (!tracer_ || !req->parent_span_) {
      return;
    }
    auto span = tracer_->create_span(tracing::operation::step_dispatch, req->parent_span_);
    if (span->uses_tags()) {
      span->add_tag(tracing::attributes::dispatch::network_transport, "tcp");
      if (!span->try_set_dispatch_operation_id(req->opaque_)) {
        span->add_tag(tracing::attributes::dispatch::operation_id,
                      fmt::format("0x{:x}", req->opaque_));
      }
      if (!span->try_set_dispatch_local_id(session.id())) {
        span->add_tag(tracing::attributes::dispatch::local_id, session.id());
      }
    }
    req->set_dispatch_span(std::move(span),
                           session.remote_hostname(),
                           session.remote_port(),
                           session.canonical_hostname(),
                           session.canonical_port_number());
  }

  auto direct_dispatch(std::shared_ptr<mcbp::queue_request> req) -> std::error_code
  {
    const auto drain_generation = deferred_drain_generation();
    if (closed_) {
      req->cancel(errc::network::bucket_closed);
      return errc::network::bucket_closed;
    }
    if (!configured_) {
      return defer_command(drain_generation, [self = shared_from_this(), req](std::error_code ec) {
        if (ec == errc::common::request_canceled) {
          return req->cancel(ec);
        }
        // This runs after direct_dispatch() returned, so its error code has nobody left to report
        // to. Complete the request here rather than leave it to its deadline.
        if (auto rc = self->direct_dispatch(req); rc) {
          req->try_callback({}, rc);
        }
      });
    }

    req->dispatched_time_ = std::chrono::steady_clock::now();

    auto routed = route_request(req);
    if (!routed.session || !routed.session->has_config()) {
      if (!routed.connect_pending) {
        // No bootstrap was started for this node, and only a bootstrap
        // completion or a bucket close drains the deferred queue. Deferring
        // here would leave the request waiting for its deadline, so retry
        // instead: that re-routes against the current configuration.
        if (backoff_and_retry(req, retry_reason::node_not_available)) {
          return {};
        }
        return errc::common::service_not_available;
      }
      return defer_command(drain_generation, [self = shared_from_this(), req](std::error_code ec) {
        if (ec == errc::common::request_canceled) {
          return req->cancel(ec);
        }
        if (auto rc = self->direct_dispatch(req); rc) {
          req->try_callback({}, rc);
        }
      });
    }
    auto session = routed.session;
    if (session->is_stopped()) {
      if (backoff_and_retry(req, retry_reason::node_not_available)) {
        return {};
      }
      return errc::common::service_not_available;
    }
    req->opaque_ = session->next_opaque();
    start_dispatch_span(req, session.value());
    session->write_and_subscribe(req, shared_from_this());
    return {};
  }

  auto direct_re_queue(const std::shared_ptr<mcbp::queue_request>& req, bool is_retry)
    -> std::error_code
  {
    auto handle_error = [is_retry, req](std::error_code ec) {
      // We only want to log an error on retries if the error isn't cancelled.
      if (!is_retry || ec != errc::common::request_canceled) {
        CB_LOG_ERROR("reschedule failed, failing request ({})", ec.message());
      }

      req->try_callback({}, ec);
    };

    CB_LOG_DEBUG("request being re-queued. opaque={}, opcode={}", req->opaque_, req->command_);

    const auto drain_generation = deferred_drain_generation();
    auto routed = route_request(req);
    if (!routed.session || !routed.session->has_config()) {
      if (!routed.connect_pending) {
        // As in direct_dispatch(): no bootstrap is pending for this node, so a
        // deferred request would wait for its deadline instead of being sent.
        if (backoff_and_retry(req, retry_reason::node_not_available)) {
          return {};
        }
        // A re-queue is driven by a backoff timer that ignores what this
        // returns, so the request has to be completed here.
        handle_error(errc::common::service_not_available);
        return errc::common::service_not_available;
      }
      return defer_command(drain_generation,
                           [self = shared_from_this(), req, handle_error](std::error_code ec) {
                             if (ec == errc::common::request_canceled) {
                               return req->cancel(ec);
                             }
                             if (auto rc = self->direct_dispatch(req); rc) {
                               handle_error(rc);
                             }
                           });
    }
    auto session = routed.session;
    if (session->is_stopped()) {
      if (backoff_and_retry(req, retry_reason::node_not_available)) {
        return {};
      }
      handle_error(errc::common::service_not_available);
      return errc::common::service_not_available;
    }
    req->opaque_ = session->next_opaque();
    auto data = codec_.encode_packet(*req);
    if (!data) {
      CB_LOG_DEBUG("unable to encode packet. ec={}", data.error().message());
      handle_error(data.error());
      return data.error();
    }
    start_dispatch_span(req, session.value());
    if (req->stats_collector_) {
      req->begin_attempt(session->shared_stats_recorder());
    }
    session->write_and_subscribe(req->opaque_,
                                 std::move(data.value()),
                                 [self = shared_from_this(), req, session](
                                   std::error_code error,
                                   retry_reason reason,
                                   io::mcbp_message msg,
                                   std::optional<key_value_error_map_info> error_info) {
                                   auto resp = self->decode_response(req, error, msg);
                                   return self->resolve_response(
                                     req, resp, error, reason, std::move(error_info));
                                 });
    return {};
  }

  auto backoff_and_retry(const std::shared_ptr<mcbp::queue_request>& request, retry_reason reason)
    -> bool
  {
    auto action = retry_orchestrator::should_retry(request, reason);
    if (!action.need_to_retry()) {
      return false;
    }

    // Park the request where close() can reach it. The timer below is the only
    // thing that would re-dispatch it, and asio abandons a pending wait when the
    // io_context goes away rather than completing it, so a request reachable only
    // from that handler is neither completed nor released. A queue also lets
    // cancel() take it back out, since a request de-queues from whichever queue
    // holds it.
    if (auto ec = retry_backoff_queue_.push(request, 0); ec) {
      // Nothing will retry it: the bucket has closed, or it is already cancelled.
      request->try_callback({}, errc::common::request_canceled);
      return true;
    }

    const auto backoff = action.duration();
    if (backoff <= std::chrono::milliseconds::zero()) {
      asio::defer(ctx_, [self = shared_from_this(), request]() {
        if (!self->retry_backoff_queue_.remove(request)) {
          return;
        }
        self->direct_re_queue(request, true);
      });
      return true;
    }

    auto timer = std::make_shared<asio::steady_timer>(ctx_);
    timer->expires_at(io::saturating_steady_expiry(backoff));
    timer->async_wait([self = shared_from_this(), request](auto error) {
      if (!self->retry_backoff_queue_.remove(request)) {
        // close() completed it, or it was cancelled: either way it is done.
        return;
      }
      if (error == asio::error::operation_aborted) {
        request->try_callback({}, errc::common::request_canceled);
        return;
      }
      self->direct_re_queue(request, true);
    });
    request->set_retry_backoff(timer);
    return true;
  }

  struct routed_session {
    std::optional<io::mcbp_session> session{};

    /**
     * False when no session exists for the node and no bootstrap was started
     * for it, so nothing will drain the deferred queue. The caller must retry
     * rather than defer; see connect_session().
     *
     * The default is false. route_request() returns a default-constructed
     * value when the configuration names no server for the vbucket, and a
     * request deferred on that has nothing to wait for.
     */
    bool connect_pending{ false };
  };

  auto route_request(const std::shared_ptr<mcbp::queue_request>& req) -> routed_session
  {
    const bool has_key = !req->key_.empty();
    const std::uint32_t crc =
      has_key ? utils::hash_crc32(req->key_.data(), req->key_.size()) : std::uint32_t{ 0 };
    std::optional<std::size_t> server{};
    {
      const std::shared_lock lock(config_mutex_);
      if (!config_) {
        return {};
      }
      const auto gen = config_generation_;
      const bool use_forward_map =
        req->refused_config_generation_ != 0 && req->refused_config_generation_ == gen;
      req->dispatched_config_generation_ = gen;
      if (req->refused_config_generation_ != 0 && req->refused_config_generation_ != gen) {
        req->refused_config_generation_ = 0;
      }

      if (!has_key) {
        server = use_forward_map
                   ? config_->server_by_vbucket_with_forward(req->vbucket_, req->replica_index_)
                   : config_->server_by_vbucket(req->vbucket_, req->replica_index_);
      } else {
        auto [partition, mapped_server] =
          use_forward_map ? config_->map_key_by_hash_with_forward(crc, req->replica_index_)
                          : config_->map_key_by_hash(crc, req->replica_index_);
        if (mapped_server) {
          req->vbucket_ = partition;
          server = mapped_server;
        }
      }
    }
    if (server) {
      return find_or_connect_session_by_index(server.value());
    }
    return {};
  }

  [[nodiscard]] auto server_by_vbucket(std::uint16_t vbucket, std::size_t node_index)
    -> std::optional<std::size_t>
  {
    const std::shared_lock lock(config_mutex_);
    if (config_) {
      return config_->server_by_vbucket(vbucket, node_index);
    }
    return std::nullopt;
  }

  [[nodiscard]] auto map_id(const document_id& id)
    -> std::pair<std::uint16_t, std::optional<std::size_t>>
  {
    const std::uint32_t crc = utils::hash_crc32(id.key().data(), id.key().size());
    const std::shared_lock lock(config_mutex_);
    if (config_) {
      return config_->map_key_by_hash(crc, id.node_index());
    }
    return { 0, std::nullopt };
  }

  [[nodiscard]] auto map_id_for_dispatch(const document_id& id,
                                         std::uint32_t& dispatched_generation,
                                         std::uint32_t& refused_generation)
    -> std::pair<std::uint16_t, std::optional<std::size_t>>
  {
    const std::uint32_t crc = utils::hash_crc32(id.key().data(), id.key().size());
    const std::shared_lock lock(config_mutex_);
    if (!config_) {
      return { 0, std::nullopt };
    }
    const auto gen = config_generation_;
    const bool use_forward_map = refused_generation != 0 && refused_generation == gen;
    dispatched_generation = gen;
    if (refused_generation != 0 && refused_generation != gen) {
      refused_generation = 0;
    }
    return use_forward_map ? config_->map_key_by_hash_with_forward(crc, id.node_index())
                           : config_->map_key_by_hash(crc, id.node_index());
  }

  [[nodiscard]] auto config_snapshot() const -> std::shared_ptr<topology::configuration>
  {
    const std::shared_lock lock(config_mutex_);
    return config_;
  }

  [[nodiscard]] auto config_snapshot_with_generation() const
    -> std::pair<std::shared_ptr<topology::configuration>, std::uint32_t>
  {
    const std::shared_lock lock(config_mutex_);
    return { config_, config_generation_ };
  }

  auto config_rev() const -> std::string
  {
    const std::shared_lock lock(config_mutex_);
    if (config_) {
      return config_->rev_str();
    }
    return "<no-config>";
  }

  [[nodiscard]] auto map_id(const std::vector<std::byte>& key, std::size_t node_index)
    -> std::pair<std::uint16_t, std::optional<std::size_t>>
  {
    const std::uint32_t crc = utils::hash_crc32(key.data(), key.size());
    const std::shared_lock lock(config_mutex_);
    if (config_) {
      return config_->map_key_by_hash(crc, node_index);
    }
    return { 0, std::nullopt };
  }

  /**
   * A command deferred for this index is only ever dispatched or completed by
   * one of two events: a bootstrap finishing, or the bucket closing.
   *
   * @return true when one of them is coming. Either a bootstrap is now pending
   * for this index, or the bucket is closed and defer_command() completes the
   * command with a cancellation. False when neither is, in which case the
   * caller must retry: a command deferred now would wait for its deadline.
   */
  [[nodiscard]] auto connect_session(std::size_t index) -> bool
  {
    const std::scoped_lock lock(config_mutex_, sessions_mutex_);
    if (!config_) {
      return false;
    }
    if (closed_) {
      // Do not connect a session into a bucket that is being torn down: close() has already stopped
      // sessions_ and will not run again, so a session added here would never be stopped and would
      // strand the whole bucket/session graph as a pure cycle (see the closed_ guard in bootstrap()
      // and update_config()).
      return true;
    }
    if (auto it = sessions_.find(index); it != sessions_.end() && !it->second.is_stopped()) {
      return true;
    }

    const auto* target_node = config_->kv_node_by_server_index(index);
    if (target_node == nullptr) {
      // The index was resolved against an earlier configuration and the KV node it
      // named is no longer in the topology, so there is nothing to connect to.
      return false;
    }

    const auto& node = *target_node;

    const auto& hostname = node.hostname_for(origin_.options().network);
    auto port = node.port_or(
      origin_.options().network, service_type::key_value, origin_.options().enable_tls, 0);
    if (hostname.empty() || port == 0) {
      return false;
    }

    if (!may_connect(fmt::format("{}:{}", hostname, port))) {
      return false;
    }
    const couchbase::core::origin origin(origin_.credentials(), hostname, port, origin_.options());
    io::mcbp_session session = origin_.options().enable_tls
                                 ? io::mcbp_session(client_id_,
                                                    node.node_uuid,
                                                    ctx_,
                                                    tls_,
                                                    origin,
                                                    session_state_listener_,
                                                    name_,
                                                    known_features_,
                                                    stats_collector_)
                                 : io::mcbp_session(client_id_,
                                                    node.node_uuid,
                                                    ctx_,
                                                    origin,
                                                    session_state_listener_,
                                                    name_,
                                                    known_features_,
                                                    stats_collector_);
    CB_LOG_DEBUG(R"({} rev={}, connect idx={}, session="{}", address="{}")",
                 log_prefix_,
                 config_->rev_str(),
                 index,
                 session.id(),
                 logger::system_data(fmt::format("{}:{}", hostname, port)));
    const auto rollback_generation = rollback_generation_;
    session.on_config_push(make_session_push_handler(rollback_generation));
    session.bootstrap(
      [self = shared_from_this(), session, rollback_generation](
        std::error_code err, topology::configuration cfg) mutable -> void {
        if (err) {
          return self->remove_session(session.id());
        }
        self->finish_session_bootstrap(session, std::move(cfg), rollback_generation);
      },
      true,
      { { session.bootstrap_address(),
          reconnect_schedule_.connect_attempts(session.bootstrap_address()) } });
    sessions_.insert_or_assign(index, std::move(session));
    return true;
  }

  // Whether a session to `address` may start now. When it may not, arms restart_timer_ for that
  // moment unless it already expires earlier. Requires sessions_mutex_.
  auto may_connect(const std::string& address) -> bool
  {
    const auto now = std::chrono::steady_clock::now();
    const auto not_before = reconnect_schedule_.not_before(address);
    if (not_before <= now) {
      return true;
    }
    if (restart_timer_.expiry() <= now || restart_timer_.expiry() > not_before) {
      restart_timer_.expires_at(not_before);
      restart_timer_.async_wait([self = shared_from_this()](std::error_code ec) {
        if (ec == asio::error::operation_aborted) {
          return;
        }
        self->restart_sessions();
      });
    }
    return false;
  }

  [[nodiscard]] auto has_session_locked(const std::string& id) const -> bool
  {
    return std::any_of(sessions_.begin(), sessions_.end(), [&id](const auto& entry) {
      return entry.second.id() == id;
    });
  }

  void finish_session_bootstrap(io::mcbp_session& session,
                                topology::configuration cfg,
                                std::uint64_t expected_rollback_generation)
  {
    const auto session_id = session.id();
    const bool missing_vbmap =
      cfg.node_locator != topology::configuration::node_locator_type::ketama &&
      (!cfg.vbmap || cfg.vbmap->empty());
    bool active{ false };
    bool already_stopped{ false };
    {
      const std::scoped_lock lock(sessions_mutex_);
      if (!closed_ && expected_rollback_generation == rollback_generation_ &&
          has_session_locked(session_id)) {
        if (session.is_stopped()) {
          already_stopped = true;
        } else if (missing_vbmap) {
          active = true;
        } else {
          ++session_bootstrap_seq_;
          reconnect_schedule_.session_bootstrapped(session.bootstrap_address(),
                                                   std::chrono::steady_clock::now());
          session.on_configuration_update(
            make_session_config_listener(expected_rollback_generation));
          session.share_applied_revision(applied_revision_);
          session.on_stop([id = session_id, self = shared_from_this()]() {
            self->remove_session(id);
          });
          active = true;
        }
      }
    }
    if (already_stopped) {
      remove_session(session_id);
      return;
    }
    if (!active) {
      session.stop(retry_reason::do_not_retry, "session superseded");
      return;
    }
    if (missing_vbmap) {
      static_cast<void>(
        apply_config(std::move(cfg), std::nullopt, std::nullopt, expected_rollback_generation));
      session.stop(retry_reason::node_not_available, "configuration without a vbucket map");
      remove_session(session_id);
      return;
    }
    if (session.is_stopped()) {
      remove_session(session_id);
      return;
    }
    static_cast<void>(
      apply_config(std::move(cfg), std::nullopt, std::nullopt, expected_rollback_generation));
    publish_active_endpoints_for_session(session_id);
    drain_deferred_queue({});
  }

  void restart_sessions()
  {
    const std::scoped_lock lock(config_mutex_, sessions_mutex_);
    if (!config_) {
      return;
    }
    if (closed_) {
      // remove_session() posts restart_sessions() whenever a session drops. If that post is
      // serviced after close() has torn the bucket down, recreating sessions here would strand them
      // (nothing stops a session added after close()), leaking the whole bucket/session graph as a
      // pure cycle. close() sets closed_ before it swaps and stops sessions_, so bail out.
      return;
    }

    const auto kv_nodes = config_->kv_node_count();
    for (std::size_t kv_node_index = 0; kv_node_index < kv_nodes; ++kv_node_index) {
      const auto* node_ptr = config_->kv_node_by_server_index(kv_node_index);
      if (node_ptr == nullptr) {
        continue;
      }
      const auto& node = *node_ptr;

      const auto& hostname = node.hostname_for(origin_.options().network);
      auto port = node.port_or(
        origin_.options().network, service_type::key_value, origin_.options().enable_tls, 0);
      if (hostname.empty() || port == 0) {
        continue;
      }

      auto ptr =
        std::find_if(sessions_.begin(), sessions_.end(), [&hostname, &port](const auto& session) {
          return session.second.bootstrap_hostname() == hostname &&
                 session.second.bootstrap_port_number() == port;
        });
      if (ptr != sessions_.end()) {

        if (auto found_kv_node_index = ptr->first; found_kv_node_index != kv_node_index) {
          if (auto current = sessions_.find(kv_node_index); current == sessions_.end()) {
            CB_LOG_WARNING(
              R"({} KV node index mismatch: config rev={} states that address="{}" should be at idx={}, )"
              R"(but it is at idx={} ("{}"). Moving session to idx={}.)",
              log_prefix_,
              config_->rev_str(),
              logger::system_data(fmt::format("{}:{}", hostname, port)),
              kv_node_index,
              found_kv_node_index,
              ptr->second.id(),
              kv_node_index);
            sessions_.insert_or_assign(kv_node_index, std::move(ptr->second));
            sessions_.erase(ptr);
          } else {
            CB_LOG_WARNING(
              R"({} KV node index mismatch: config rev={} states that address="{}" should be at idx={}, )"
              R"(but it is at idx={} ("{}"). Slot with idx={} is holds session with address="{}" ("{}"), swapping them.)",
              log_prefix_,
              config_->rev_str(),
              logger::system_data(fmt::format("{}:{}", hostname, port)),
              kv_node_index,
              found_kv_node_index,
              ptr->second.id(),
              kv_node_index,
              logger::system_data(current->second.bootstrap_address()),
              current->second.id());
            std::swap(current->second, ptr->second);
          }
        }
        continue;
      }
      if (!may_connect(fmt::format("{}:{}", hostname, port))) {
        continue;
      }
      const couchbase::core::origin origin(
        origin_.credentials(), hostname, port, origin_.options());
      io::mcbp_session session = origin_.options().enable_tls
                                   ? io::mcbp_session(client_id_,
                                                      node.node_uuid,
                                                      ctx_,
                                                      tls_,
                                                      origin,
                                                      session_state_listener_,
                                                      name_,
                                                      known_features_,
                                                      stats_collector_)
                                   : io::mcbp_session(client_id_,
                                                      node.node_uuid,
                                                      ctx_,
                                                      origin,
                                                      session_state_listener_,
                                                      name_,
                                                      known_features_,
                                                      stats_collector_);
      CB_LOG_DEBUG(R"({} rev={}, restart idx={}, session="{}", address="{}")",
                   log_prefix_,
                   config_->rev_str(),
                   kv_node_index,
                   session.id(),
                   logger::system_data(fmt::format("{}:{}", hostname, port)));
      const auto rollback_generation = rollback_generation_;
      session.on_config_push(make_session_push_handler(rollback_generation));
      session.bootstrap(
        [self = shared_from_this(), session, rollback_generation](
          std::error_code err, topology::configuration cfg) mutable {
          if (err) {
            return self->remove_session(session.id());
          }
          self->finish_session_bootstrap(session, std::move(cfg), rollback_generation);
        },
        true,
        { { session.bootstrap_address(),
            reconnect_schedule_.connect_attempts(session.bootstrap_address()) } });
      sessions_.insert_or_assign(kv_node_index, std::move(session));
    }
  }

  void remove_session(const std::string& id)
  {
    bool found{ false };
    {
      const std::scoped_lock lock(sessions_mutex_);
      for (auto ptr = sessions_.cbegin(); ptr != sessions_.cend();) {
        if (ptr->second.id() == id) {
          CB_LOG_DEBUG(R"({} removed session id="{}", address="{}", bootstrap_address="{}")",
                       log_prefix_,
                       ptr->second.id(),
                       logger::system_data(ptr->second.remote_address()),
                       logger::system_data(ptr->second.bootstrap_address()));
          reconnect_schedule_.session_lost(ptr->second.bootstrap_address(),
                                           std::chrono::steady_clock::now());
          ptr = sessions_.erase(ptr);
          found = true;
        } else {
          ptr = std::next(ptr);
        }
      }
    }

    if (found && !closed_) {
      asio::post(ctx_, [self = shared_from_this()]() {
        self->restart_sessions();
        self->drain_deferred_queue({});
      });
    }
  }

  void bootstrap(utils::movable_function<void(std::error_code, topology::configuration)>&& handler)
  {
    if (closed_) {
      // The bucket was closed before this bootstrap even started -- e.g. the cluster was torn down
      // in the window between cluster_impl::open_bucket() inserting the bucket into buckets_ and
      // calling bootstrap() (the buckets_ lock is released in between). close() is one-shot and
      // will not run again, so registering a config listener or starting a session here would never
      // be undone: the session, its self-capturing bootstrap continuation, and this bucket would be
      // stranded as a pure cycle that LeakSanitizer/Valgrind report as leaked, and the continuation
      // (which a scan/ping/etc. may be parked behind) would never fire. Bail before touching any
      // shared state.
      return handler(errc::common::request_canceled, {});
    }
    if (state_listener_) {
      state_listener_->register_config_listener(shared_from_this());
    }
    io::mcbp_session new_session = origin_.options().enable_tls
                                     ? io::mcbp_session(client_id_,
                                                        {},
                                                        ctx_,
                                                        tls_,
                                                        origin_,
                                                        session_state_listener_,
                                                        name_,
                                                        known_features_,
                                                        stats_collector_)
                                     : io::mcbp_session(client_id_,
                                                        {},
                                                        ctx_,
                                                        origin_,
                                                        session_state_listener_,
                                                        name_,
                                                        known_features_,
                                                        stats_collector_);
    std::uint64_t initial_rollback_generation{ 0 };
    {
      // Publish the in-flight session so close() can stop it if the cluster is torn down before
      // this bootstrap completes; otherwise the continuation below (which captures new_session)
      // would keep it alive forever. See bootstrapping_session_.
      const std::scoped_lock lock(sessions_mutex_);
      if (closed_) {
        // close() ran concurrently after the entry check above (it sets closed_ before it swaps and
        // stops sessions_ under sessions_mutex_). Do not publish a session close() has already
        // swept past -- nothing would ever stop it. The bootstrap continuation is not registered
        // yet, so returning here strands nothing.
        return handler(errc::common::request_canceled, {});
      }
      bootstrapping_session_ = new_session;
      initial_rollback_generation = rollback_generation_;
    }
    new_session.on_config_push(make_session_push_handler(initial_rollback_generation));
    new_session.bootstrap([self = shared_from_this(),
                           new_session,
                           initial_rollback_generation,
                           h = std::move(handler)](std::error_code ec,
                                                   topology::configuration cfg) mutable {
      if (ec) {
        self->remove_session(new_session.id());
        {
          const std::scoped_lock lock(self->sessions_mutex_);
          if (!self->closed_) {
            self->bootstrapping_session_.reset();
          }
        }
        if (self->state_listener_ != nullptr) {
          self->state_listener_->unregister_config_listener(self);
        }
        // Deliver the failure inline rather than through the asio::post below: on cluster teardown
        // the io_context is stopped and any queued post is discarded, so a posted completion would
        // be dropped -- a std::future caller then observes broken_promise and a callback caller
        // hangs. On the error path the handler only reports the failure to the operation (it does
        // not re-enter the bucket under a held lock here), so completing it synchronously is safe.
        return h(ec, cfg);
      }
      {
        const bool missing_vbmap =
          cfg.node_locator != topology::configuration::node_locator_type::ketama &&
          (!cfg.vbmap || cfg.vbmap->empty());
        if (missing_vbmap) {
          self->log_dropped_config(cfg);
          bool stop_here{ true };
          {
            const std::scoped_lock lock(self->sessions_mutex_);
            if (self->closed_ && self->bootstrapping_session_.has_value()) {
              stop_here = false;
            } else {
              self->bootstrapping_session_.reset();
            }
          }
          if (stop_here) {
            new_session.stop(retry_reason::node_not_available,
                             "configuration without a vbucket map");
          }
          if (self->state_listener_ != nullptr) {
            self->state_listener_->unregister_config_listener(self);
          }
          return h(errc::network::configuration_not_available, cfg);
        }
        // Defence in depth behind mcbp_session's bootstrap filter for configs that omit active
        // network KV endpoints.
        if (!cfg.has_endpoint_for(self->origin_.options().network,
                                  service_type::key_value,
                                  self->origin_.options().enable_tls)) {
          CB_LOG_ERROR(
            R"({} will not initialize configuration rev={} because no node has a KV endpoint on network "{}")",
            self->log_prefix_,
            cfg.rev_str(),
            self->origin_.options().network);
          bool stop_here{ true };
          {
            const std::scoped_lock lock(self->sessions_mutex_);
            if (self->closed_ && self->bootstrapping_session_.has_value()) {
              stop_here = false;
            } else {
              self->bootstrapping_session_.reset();
            }
          }
          if (stop_here) {
            new_session.stop(retry_reason::do_not_retry);
          }
          if (self->state_listener_ != nullptr) {
            self->state_listener_->unregister_config_listener(self);
          }
          return h(errc::network::configuration_not_available, cfg);
        }
        std::size_t this_index = 0;
        try {
          this_index = new_session.index();
        } catch (const std::exception&) {
          self->log_dropped_config(cfg);
          bool stop_here{ true };
          {
            const std::scoped_lock lock(self->sessions_mutex_);
            if (self->closed_ && self->bootstrapping_session_.has_value()) {
              stop_here = false;
            } else {
              self->bootstrapping_session_.reset();
            }
          }
          if (stop_here) {
            new_session.stop(
              retry_reason::node_not_available,
              "the configuration does not mark this node as a KV node of the bucket");
          }
          if (self->state_listener_ != nullptr) {
            self->state_listener_->unregister_config_listener(self);
          }
          return h(errc::network::configuration_not_available, cfg);
        }
        bool established{ false };
        std::optional<io::mcbp_session> session_to_stop{};
        std::string stop_reason{};
        {
          // Establish the session and stop tracking it as bootstrapping in one critical section, so
          // a concurrent close() finds it in exactly one of the two containers (never neither).
          const std::scoped_lock lock(self->sessions_mutex_);
          if (self->closed_) {
            ec = errc::common::request_canceled;
            // Leave the session in bootstrapping_session_ when close() has not swapped it out yet
            // so close()'s drain barrier stops and awaits it. If close() already swapped it out,
            // stop it outside sessions_mutex_.
            if (!self->bootstrapping_session_.has_value()) {
              session_to_stop.emplace(std::move(new_session));
              stop_reason = "bucket closed";
            }
          } else if (initial_rollback_generation != self->rollback_generation_) {
            self->bootstrapping_session_.reset();
            session_to_stop.emplace(std::move(new_session));
            stop_reason = "session superseded";
          } else {
            self->bootstrapping_session_.reset();
            new_session.on_configuration_update(
              self->make_session_config_listener(initial_rollback_generation));
            new_session.share_applied_revision(self->applied_revision_);
            new_session.on_stop([id = new_session.id(), self]() {
              self->remove_session(id);
            });
            self->sessions_.insert_or_assign(this_index, std::move(new_session));
            established = true;
          }
        }
        if (session_to_stop.has_value()) {
          session_to_stop->stop(retry_reason::do_not_retry, std::move(stop_reason));
        }
        if (established) {
          static_cast<void>(
            self->apply_config(cfg, std::nullopt, std::nullopt, initial_rollback_generation));
          self->drain_deferred_queue({});
          self->start_config_polling();
        }
      }
      asio::post(self->ctx_, [h = std::move(h), ec, cfg = std::move(cfg)]() mutable {
        h(ec, cfg);
      });
    });
  }

  void rebootstrap(const origin::node_list& seeds)
  {
    if (closed_ || seeds.empty()) {
      return;
    }
    std::optional<io::mcbp_session> session_opt{};
    std::optional<io::mcbp_session> previous{};
    std::uint64_t generation{ 0 };
    {
      const std::scoped_lock lock(sessions_mutex_);
      if (closed_ || bootstrapping_session_.has_value()) {
        return;
      }
      origin seed_origin = origin_;
      seed_origin.set_nodes(seeds);
      session_opt.emplace(seed_origin.options().enable_tls
                            ? io::mcbp_session(client_id_,
                                               {},
                                               ctx_,
                                               tls_,
                                               seed_origin,
                                               session_state_listener_,
                                               name_,
                                               known_features_,
                                               stats_collector_)
                            : io::mcbp_session(client_id_,
                                               {},
                                               ctx_,
                                               seed_origin,
                                               session_state_listener_,
                                               name_,
                                               known_features_,
                                               stats_collector_));
      generation = ++rebootstrap_generation_;
      previous = std::exchange(rebootstrap_session_, *session_opt);
    }
    if (previous) {
      previous->stop(retry_reason::do_not_retry);
    }
    auto session = std::move(*session_opt);
    session.bootstrap([self = shared_from_this(), session, generation](
                        std::error_code ec, topology::configuration cfg) mutable {
      bool left_for_close{ false };
      {
        const std::scoped_lock lock(self->sessions_mutex_);
        if (self->rebootstrap_session_ && self->rebootstrap_session_->id() == session.id()) {
          if (self->closed_) {
            left_for_close = true;
          } else {
            self->rebootstrap_session_.reset();
          }
        }
      }
      if (left_for_close) {
        return;
      }
      if (const bool closed = self->closed_; ec || closed) {
        session.stop(retry_reason::do_not_retry, closed ? "bucket closed" : "no longer needed");
        return;
      }
      const bool missing_vbmap =
        cfg.node_locator != topology::configuration::node_locator_type::ketama &&
        (!cfg.vbmap || cfg.vbmap->empty());
      // The revisions of a recreated bucket can start lower.
      cfg.force = true;
      if (missing_vbmap) {
        self->log_dropped_config(cfg);
        CB_LOG_DEBUG(
          R"({} rebootstrap received bucket="{}" config without a vbucket map, ignoring)",
          session.log_prefix(),
          logger::metadata(self->name_));
        session.stop(retry_reason::node_not_available, "configuration without a vbucket map");
        return;
      }
      if (!self->apply_config(std::move(cfg), std::move(session), generation)) {
        return;
      }
      self->drain_deferred_queue({});
      self->start_config_polling();
    });
  }

  void with_configuration(
    utils::movable_function<void(std::error_code, std::shared_ptr<topology::configuration>)>&&
      handler)
  {
    const auto drain_generation = deferred_drain_generation();
    if (closed_) {
      return handler(errc::network::configuration_not_available, nullptr);
    }
    if (configured_) {
      std::shared_ptr<topology::configuration> config{};
      {
        const std::scoped_lock config_lock(config_mutex_);
        config = config_;
      }
      if (config) {
        return handler({}, config);
      }
      return handler(errc::network::configuration_not_available, nullptr);
    }
    // Park the continuation until the bucket is configured. defer_command re-checks closed_ under
    // deferred_commands_mutex_, so a continuation that races close() is either drained or completed
    // with request_canceled instead of being stranded. Stranding would leak the whole cluster
    // graph: the continuation strongly captures the cluster_impl (core), which owns this bucket,
    // which owns the deferred queue that would hold the orphaned continuation (CXXCBC-846).
    defer_command(
      drain_generation,
      [self = shared_from_this(), handler = std::move(handler)](std::error_code ec) mutable {
        if (ec == errc::common::request_canceled || self->closed_ || !self->configured_) {
          return handler(errc::network::configuration_not_available, nullptr);
        }

        std::shared_ptr<topology::configuration> config{};
        {
          const std::scoped_lock config_lock(self->config_mutex_);
          config = self->config_;
        }
        if (config) {
          return handler({}, config);
        }
        return handler(errc::network::configuration_not_available, nullptr);
      });
  }

  void drain_deferred_queue(std::error_code ec)
  {
    std::queue<utils::movable_function<void(std::error_code)>> commands{};
    {
      const std::scoped_lock lock(deferred_commands_mutex_);
      std::swap(deferred_commands_, commands);
      ++deferred_drain_generation_;
    }
    if (!commands.empty()) {
      CB_LOG_TRACE(
        R"({} draining deferred operation queue, size={})", log_prefix_, commands.size());
    }
    while (!commands.empty()) {
      commands.front()(ec);
      commands.pop();
    }
  }

  [[nodiscard]] auto current_poll_interval_locked() const
    -> std::optional<std::chrono::milliseconds>
  {
    return effective_config_poll_interval(
      origin_.options().config_poll_interval, origin_.options().config_poll_floor, rebalancing_);
  }

  void arm_heartbeat_timer_locked(std::chrono::steady_clock::time_point target, bool is_followup)
  {
    heartbeat_timer_armed_ = true;
    heartbeat_is_followup_ = is_followup;
    heartbeat_timer_.expires_at(target);
    heartbeat_timer_.async_wait([self = shared_from_this()](std::error_code e) {
      if (e == asio::error::operation_aborted) {
        return;
      }
      self->poll_config(e);
    });
  }

  void start_config_polling()
  {
    const std::scoped_lock lock(poll_mutex_);
    if (closed_ || heartbeat_timer_armed_) {
      return;
    }
    const auto interval = current_poll_interval_locked();
    if (!interval.has_value()) {
      return;
    }
    arm_heartbeat_timer_locked(io::saturating_steady_expiry(*interval), /*is_followup=*/false);
  }

  void update_poll_interval(bool rebalancing, std::uint64_t seq)
  {
    const std::scoped_lock lock(poll_mutex_);
    if (closed_ || seq < poll_config_generation_) {
      return;
    }
    poll_config_generation_ = seq;
    const bool was_rebalancing = rebalancing_;
    const auto previous_interval = current_poll_interval_locked();
    rebalancing_ = rebalancing;
    const auto interval = current_poll_interval_locked();
    if (!interval.has_value() || !heartbeat_timer_armed_) {
      return;
    }
    const auto target = io::saturating_steady_expiry(*interval);
    if (rebalancing) {
      if (heartbeat_timer_.expiry() > target) {
        arm_heartbeat_timer_locked(target, /*is_followup=*/false);
      }
    } else if (was_rebalancing && previous_interval != interval && !heartbeat_is_followup_) {
      arm_heartbeat_timer_locked(target, /*is_followup=*/false);
    }
  }

  struct failed_poll_attempt {
    std::string session_id{};
    std::string endpoint{};
    std::error_code ec{};
  };

  struct config_poll_state {
    asio::steady_timer timer;
    std::vector<io::mcbp_session> candidates{};
    std::size_t next_candidate{ 0 };
    std::optional<io::mcbp_session> active_session{};
    std::uint32_t active_opaque{ 0 };
    std::uint32_t config_generation{ 0 };
    std::uint64_t session_bootstrap_seq{ 0 };
    std::uint64_t rollback_generation{ 0 };
    config_push_tracker::pass_plan push_plan{};
    bool completed{ false };
    bool saw_answer{ false };
    bool saw_invalid_config{ false };
    bool saw_temporary_config_rejection{ false };
    bool saw_invalid_wire_config{ false };
    std::vector<failed_poll_attempt> failed_attempts{};

    explicit config_poll_state(asio::io_context& ctx)
      : timer(ctx)
    {
    }
  };

  class session_config_listener : public config_listener
  {
  public:
    session_config_listener(std::weak_ptr<bucket_impl> bucket, std::uint64_t rollback_generation)
      : bucket_{ std::move(bucket) }
      , rollback_generation_{ rollback_generation }
    {
    }

    void update_config(topology::configuration config) override
    {
      if (auto self = bucket_.lock(); self != nullptr) {
        static_cast<void>(
          self->apply_config(std::move(config), std::nullopt, std::nullopt, rollback_generation_));
      }
    }

  private:
    std::weak_ptr<bucket_impl> bucket_;
    std::uint64_t rollback_generation_;
  };

  [[nodiscard]] auto make_session_config_listener(std::uint64_t rollback_generation)
    -> std::shared_ptr<config_listener>
  {
    return std::make_shared<session_config_listener>(weak_from_this(), rollback_generation);
  }

  [[nodiscard]] auto is_poll_rollback_generation_current(std::uint64_t rollback_generation) -> bool
  {
    const std::scoped_lock lock(poll_mutex_);
    return !closed_ && rollback_generation == poll_rollback_generation_;
  }

  void on_config_push_router(io::config_push_handler router)
  {
    const std::scoped_lock lock(push_router_mutex_);
    push_router_ = std::move(router);
  }

  [[nodiscard]] auto make_session_push_handler(std::uint64_t rollback_generation)
    -> io::config_push_handler
  {
    return [weak_self = weak_from_this(), rollback_generation](
             std::string_view key, std::optional<topology::configuration::revision_id> revision) {
      auto self = weak_self.lock();
      if (!self || self->closed_) {
        return;
      }
      if (key == self->name_) {
        self->handle_config_push(revision, rollback_generation);
        return;
      }
      if (!self->is_poll_rollback_generation_current(rollback_generation)) {
        return;
      }
      io::config_push_handler router{};
      {
        const std::scoped_lock lock(self->push_router_mutex_);
        router = self->push_router_;
      }
      if (router) {
        router(key, revision);
      } else {
        CB_LOG_DEBUG(R"({} ignoring brief config push for key="{}" without cluster router)",
                     self->log_prefix_,
                     logger::metadata(key));
      }
    };
  }

  void handle_config_push(std::optional<topology::configuration::revision_id> revision,
                          std::optional<std::uint64_t> expected_rollback_generation = std::nullopt)
  {
    if (closed_) {
      return;
    }
    bool start_now = false;
    {
      const std::scoped_lock lock(poll_mutex_);
      if (closed_ || (expected_rollback_generation.has_value() &&
                      *expected_rollback_generation != poll_rollback_generation_)) {
        return;
      }
      if (!push_coordinator_.note_push_locked(revision, applied_revision_->current())) {
        return;
      }
      start_now = (active_poll_ == nullptr);
    }
    if (start_now) {
      start_config_poll_pass(/*request_followup=*/false, /*from_push=*/true);
    }
  }

  [[nodiscard]] auto finish_push_pass_locked(const config_push_tracker::pass_plan& plan,
                                             bool unversioned_succeeded) -> bool
  {
    if (closed_) {
      return false;
    }
    return push_coordinator_.finish_pass_locked(
      plan,
      applied_revision_->current(),
      unversioned_succeeded,
      log_prefix_,
      [weak_self = weak_from_this()](std::uint64_t token) {
        if (auto self = weak_self.lock(); self != nullptr && !self->closed_) {
          self->start_config_poll_pass(/*request_followup=*/false, /*from_push=*/true, token);
        }
      });
  }

  void post_push_fetch_followup()
  {
    asio::post(ctx_, [weak_self = weak_from_this()]() {
      if (auto self = weak_self.lock(); self != nullptr && !self->closed_) {
        self->start_config_poll_pass(/*request_followup=*/false, /*from_push=*/true);
      }
    });
  }

  void try_next_config_poll_candidate(const std::shared_ptr<config_poll_state>& state)
  {
    std::optional<io::mcbp_session> session{};
    std::vector<failed_poll_attempt> exhausted_failures{};
    bool post_push_followup = false;
    {
      const std::scoped_lock lock(poll_mutex_);
      if (closed_ || state->completed) {
        if (active_poll_ == state) {
          active_poll_.reset();
        }
        return;
      }
      while (state->next_candidate < state->candidates.size()) {
        auto candidate = state->candidates[state->next_candidate++];
        if (candidate.is_bootstrapped() && !candidate.is_stopped()) {
          session.emplace(std::move(candidate));
          break;
        }
      }
      if (!session) {
        bool schedule_followup = false;
        state->completed = true;
        state->active_session.reset();
        state->active_opaque = 0;
        if (active_poll_ == state) {
          active_poll_.reset();
          if (pending_followup_poll_ || (state->saw_invalid_config && !state->saw_answer)) {
            pending_followup_poll_ = false;
            schedule_followup = !closed_;
          }
        }
        if (!closed_ && !state->saw_answer && !state->saw_temporary_config_rejection &&
            !state->saw_invalid_wire_config) {
          exhausted_failures = std::move(state->failed_attempts);
        }
        state->failed_attempts.clear();
        post_push_followup = finish_push_pass_locked(state->push_plan, state->saw_answer);
        if (!state->saw_answer) {
          const auto next_interval = current_poll_interval_locked();
          if (next_interval.has_value()) {
            CB_LOG_DEBUG(R"({} config poll exhausted all candidate sessions, retry in {})",
                         log_prefix_,
                         *next_interval);
          } else {
            CB_LOG_DEBUG(
              R"({} config poll exhausted all candidate sessions, periodic polling disabled)",
              log_prefix_);
          }
        }
        if (schedule_followup) {
          const auto target = io::saturating_steady_expiry(
            followup_config_poll_delay(origin_.options().config_poll_floor));
          if (!heartbeat_timer_armed_ || heartbeat_timer_.expiry() > target) {
            arm_heartbeat_timer_locked(target, /*is_followup=*/true);
          }
        }
      }
    }

    if (!session) {
      if (post_push_followup) {
        post_push_fetch_followup();
      }
      if (state_listener_ != nullptr && !exhausted_failures.empty()) {
        auto is_eligible_poll_error = [](std::error_code ec) -> bool {
          return ec && ec != errc::common::request_canceled && ec != errc::common::bucket_not_found;
        };
        std::error_code poll_ec{};
        bool saw_excluded_failure = false;
        for (const auto& attempt : exhausted_failures) {
          if (is_eligible_poll_error(attempt.ec)) {
            if (!poll_ec) {
              poll_ec = attempt.ec;
            }
          } else {
            saw_excluded_failure = true;
          }
        }
        if (poll_ec) {
          std::vector<std::pair<std::string, std::error_code>> reports_to_send{};
          auto append_unique = [&reports_to_send](const std::string& ep, std::error_code ec) {
            if (ep.empty()) {
              return;
            }
            const bool already_present =
              std::any_of(reports_to_send.begin(), reports_to_send.end(), [&ep](const auto& item) {
                return item.first == ep;
              });
            if (!already_present) {
              reports_to_send.emplace_back(ep, ec);
            }
          };
          const std::scoped_lock publish_lock(state_listener_publish_mutex_);
          {
            const std::shared_lock config_lock(config_mutex_);
            const std::shared_lock sessions_lock(sessions_mutex_);
            if (config_ != nullptr && config_->kv_node_count() > 0 &&
                config_generation_ == state->config_generation &&
                session_bootstrap_seq_ == state->session_bootstrap_seq) {
              auto was_attempted = [&exhausted_failures](const std::string& session_id) {
                return std::any_of(exhausted_failures.begin(),
                                   exhausted_failures.end(),
                                   [&session_id](const auto& item) {
                                     return item.session_id == session_id;
                                   });
              };
              const bool has_unpolled_healthy_session = std::any_of(
                sessions_.begin(), sessions_.end(), [&was_attempted](const auto& entry) {
                  return entry.second.is_bootstrapped() && !entry.second.is_stopped() &&
                         !was_attempted(entry.second.id());
                });
              if (!has_unpolled_healthy_session) {
                const auto& network = origin_.options().network;
                const bool tls = origin_.options().enable_tls;
                const auto kv_nodes = config_->kv_node_count();
                reports_to_send.reserve(kv_nodes + exhausted_failures.size());
                for (const auto& attempt : exhausted_failures) {
                  if (is_eligible_poll_error(attempt.ec)) {
                    append_unique(attempt.endpoint, attempt.ec);
                  }
                }
                if (!saw_excluded_failure) {
                  for (std::size_t i = 0; i < kv_nodes; ++i) {
                    if (const auto* node = config_->kv_node_by_server_index(i); node != nullptr) {
                      if (const auto ep = node->endpoint(network, service_type::key_value, tls);
                          ep) {
                        append_unique(*ep, poll_ec);
                      }
                    }
                  }
                }
              }
            }
          }
          for (const auto& [endpoint, ec] : reports_to_send) {
            state_listener_->report_bootstrap_error(endpoint, ec);
          }
        }
      }
      return;
    }

    const auto opaque = session->next_opaque();
    const auto known_version = applied_revision_->current();
    const auto session_id = session->id();
    const auto endpoint = session->bootstrap_address();

    auto attempt_done = std::make_shared<std::atomic_bool>(false);
    // Subscribe before arming the fetch timer so timeout or close() cannot call discard()
    // before the opaque is registered on the session.
    session->fetch_cluster_config(
      opaque,
      known_version,
      [self = shared_from_this(), state, opaque, attempt_done, session_id, endpoint](
        io::config_fetch_result result) mutable {
        if (attempt_done->exchange(true, std::memory_order_acq_rel)) {
          return;
        }
        if (!result.ec && result.config.has_value() && !self->closed_) {
          static_cast<void>(self->apply_config(
            std::move(*result.config), std::nullopt, std::nullopt, state->rollback_generation));
        }
        bool schedule_followup = false;
        bool post_push_followup = false;
        bool continue_pass = false;
        {
          const std::scoped_lock lock(self->poll_mutex_);
          state->timer.cancel();
          state->active_session.reset();
          state->active_opaque = 0;
          if (!result.ec || self->closed_ || state->completed) {
            if (!result.ec) {
              state->saw_answer = true;
            }
            const auto current = self->applied_revision_->current();
            const bool target_unsatisfied =
              !result.ec && !self->closed_ && !state->completed && state->push_plan.should_run &&
              state->push_plan.target.has_value() &&
              (!current.has_value() || *current < *state->push_plan.target);
            if (target_unsatisfied) {
              continue_pass = true;
            } else {
              state->completed = true;
              if (self->active_poll_ == state) {
                self->active_poll_.reset();
                if (self->pending_followup_poll_) {
                  self->pending_followup_poll_ = false;
                  schedule_followup = !self->closed_;
                }
              }
              post_push_followup =
                self->finish_push_pass_locked(state->push_plan, state->saw_answer);
              if (schedule_followup) {
                const auto target = io::saturating_steady_expiry(
                  followup_config_poll_delay(self->origin_.options().config_poll_floor));
                if (!self->heartbeat_timer_armed_ || self->heartbeat_timer_.expiry() > target) {
                  self->arm_heartbeat_timer_locked(target, /*is_followup=*/true);
                }
              }
            }
          } else {
            if (result.wire_success && result.ec == errc::common::temporary_failure) {
              state->saw_temporary_config_rejection = true;
            } else if (result.wire_success && result.ec == errc::key_value::document_not_found) {
              state->saw_invalid_config = true;
              state->saw_invalid_wire_config = true;
            } else {
              if (result.ec == errc::key_value::document_not_found) {
                state->saw_invalid_config = true;
              }
              state->failed_attempts.push_back(
                failed_poll_attempt{ session_id, endpoint, result.ec });
            }
            continue_pass = true;
          }
        }
        if (post_push_followup) {
          self->post_push_fetch_followup();
        }
        if (!continue_pass) {
          return;
        }
        if (result.ec) {
          CB_LOG_DEBUG(R"({} config poll failed (opaque={}, ec={}), trying next session)",
                       self->log_prefix_,
                       opaque,
                       result.ec.message());
        }
        self->try_next_config_poll_candidate(state);
      });

    bool discard_needed = false;
    {
      const std::scoped_lock lock(poll_mutex_);
      if (attempt_done->load(std::memory_order_acquire)) {
        return;
      }
      if (closed_ || state->completed) {
        if (active_poll_ == state) {
          active_poll_.reset();
        }
        discard_needed = true;
      } else {
        state->active_session = session;
        state->active_opaque = opaque;
        const auto fetch_timeout = config_fetch_timeout(current_poll_interval_locked());
        state->timer.expires_at(io::saturating_steady_expiry(fetch_timeout));
        state->timer.async_wait(
          [self = shared_from_this(), state, session = *session, opaque, attempt_done](
            std::error_code timer_ec) mutable {
            if (timer_ec == asio::error::operation_aborted) {
              return;
            }
            if (attempt_done->exchange(true, std::memory_order_acq_rel)) {
              return;
            }
            {
              const std::scoped_lock lock(self->poll_mutex_);
              if (!self->closed_ && !state->completed) {
                state->failed_attempts.push_back(failed_poll_attempt{
                  session.id(), session.bootstrap_address(), errc::common::unambiguous_timeout });
              }
            }
            static_cast<void>(session.discard(opaque));
            CB_LOG_DEBUG(
              R"({} config poll timed out on session="{}" (opaque={}), trying next session)",
              self->log_prefix_,
              session.id(),
              opaque);
            self->try_next_config_poll_candidate(state);
          });
      }
    }
    if (discard_needed) {
      static_cast<void>(session->discard(opaque));
    }
  }

  void fetch_config(bool request_followup = true)
  {
    start_config_poll_pass(request_followup, /*from_push=*/false);
  }

  void start_config_poll_pass(bool request_followup,
                              bool from_push,
                              std::optional<std::uint64_t> retry_token = std::nullopt)
  {
    config_push_tracker::pass_plan push_plan{};
    std::uint64_t initial_poll_rollback_generation{ 0 };
    {
      const std::scoped_lock lock(poll_mutex_);
      if (closed_) {
        return;
      }
      if (active_poll_ != nullptr) {
        if (request_followup) {
          pending_followup_poll_ = true;
        }
        return;
      }
      auto plan =
        push_coordinator_.begin_pass_locked(applied_revision_->current(), from_push, retry_token);
      if (!plan.has_value()) {
        return;
      }
      push_plan = *plan;
      initial_poll_rollback_generation = poll_rollback_generation_;
    }
    std::vector<io::mcbp_session> candidates{};
    std::uint32_t poll_config_generation{ 0 };
    std::uint64_t poll_session_bootstrap_seq{ 0 };
    std::uint64_t poll_rollback_generation{ 0 };
    bool no_sessions{ false };
    {
      const std::shared_lock config_lock(config_mutex_);
      const std::shared_lock lock(sessions_mutex_);
      poll_config_generation = config_generation_;
      poll_session_bootstrap_seq = session_bootstrap_seq_;
      poll_rollback_generation = rollback_generation_;
      no_sessions = sessions_.empty();
      if (!no_sessions) {
        candidates.reserve(sessions_.size());
        for (const auto& [index, session] : sessions_) {
          if (session.is_bootstrapped() && !session.is_stopped()) {
            candidates.push_back(session);
          }
        }
        if (!candidates.empty()) {
          const std::size_t start = heartbeat_next_index_.fetch_add(1) % candidates.size();
          std::rotate(candidates.begin(),
                      candidates.begin() + static_cast<std::ptrdiff_t>(start),
                      candidates.end());
        }
      }
    }
    if (no_sessions) {
      if (configured_) {
        CB_LOG_DEBUG(
          R"({} unable to find connected session (sessions_ is empty), connecting a slot)",
          log_prefix_);
        static_cast<void>(connect_session(next_session_index()));
      }
      if (push_plan.should_run) {
        bool post_followup = false;
        {
          const std::scoped_lock lock(poll_mutex_);
          post_followup = finish_push_pass_locked(push_plan, /*unversioned_succeeded=*/false);
        }
        if (post_followup) {
          post_push_fetch_followup();
        }
      }
      return;
    }
    if (candidates.empty()) {
      std::optional<std::chrono::milliseconds> next_interval{};
      bool post_followup = false;
      {
        const std::scoped_lock lock(poll_mutex_);
        next_interval = current_poll_interval_locked();
        if (push_plan.should_run) {
          post_followup = finish_push_pass_locked(push_plan, /*unversioned_succeeded=*/false);
        }
      }
      if (post_followup) {
        post_push_fetch_followup();
      }
      if (next_interval.has_value()) {
        CB_LOG_DEBUG(R"({} unable to find bootstrapped session for config poll, retry in {})",
                     log_prefix_,
                     *next_interval);
      } else {
        CB_LOG_DEBUG(
          R"({} unable to find bootstrapped session for config poll, periodic polling disabled)",
          log_prefix_);
      }
      return;
    }

    auto state = std::make_shared<config_poll_state>(ctx_);
    state->candidates = std::move(candidates);
    state->config_generation = poll_config_generation;
    state->session_bootstrap_seq = poll_session_bootstrap_seq;
    state->rollback_generation = poll_rollback_generation;
    state->push_plan = push_plan;
    {
      const std::scoped_lock lock(poll_mutex_);
      if (closed_ || poll_rollback_generation != initial_poll_rollback_generation ||
          poll_rollback_generation != poll_rollback_generation_) {
        return;
      }
      if (active_poll_ != nullptr) {
        if (request_followup) {
          pending_followup_poll_ = true;
        }
        if (push_plan.should_run && push_plan.unversioned) {
          static_cast<void>(
            push_coordinator_.note_push_locked(std::nullopt, applied_revision_->current()));
        }
        return;
      }
      active_poll_ = state;
    }
    try_next_config_poll_candidate(state);
  }

  void schedule_config_poll(std::chrono::milliseconds delay)
  {
    const std::scoped_lock lock(poll_mutex_);
    if (closed_) {
      return;
    }
    if (active_poll_ != nullptr) {
      pending_followup_poll_ = true;
      return;
    }
    const auto target = io::saturating_steady_expiry(delay);
    if (heartbeat_timer_armed_ && heartbeat_timer_.expiry() <= target) {
      return;
    }
    arm_heartbeat_timer_locked(target, /*is_followup=*/true);
  }

  void poll_config(std::error_code ec)
  {
    if (ec == asio::error::operation_aborted || closed_) {
      return;
    }
    {
      const std::scoped_lock lock(poll_mutex_);
      if (closed_) {
        return;
      }
      if (heartbeat_timer_armed_ && heartbeat_timer_.expiry() > std::chrono::steady_clock::now()) {
        return;
      }
      if (const auto interval = current_poll_interval_locked(); interval.has_value()) {
        arm_heartbeat_timer_locked(io::saturating_steady_expiry(*interval),
                                   /*is_followup=*/false);
      } else {
        heartbeat_timer_armed_ = false;
        heartbeat_is_followup_ = false;
      }
    }

    fetch_config(/*request_followup=*/false);
  }

  void register_close_waiter(utils::movable_function<void()> on_stopped)
  {
    if (!on_stopped) {
      return;
    }
    {
      const std::scoped_lock lock(close_waiters_mutex_);
      if (!sessions_drained_) {
        close_waiters_.push_back(std::move(on_stopped));
        return;
      }
    }
    on_stopped();
  }

  void notify_close_waiters()
  {
    std::vector<utils::movable_function<void()>> waiters{};
    {
      const std::scoped_lock lock(close_waiters_mutex_);
      sessions_drained_ = true;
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

  void close(utils::movable_function<void()> on_stopped = {})
  {
    if (bool expected_state{ false }; !closed_.compare_exchange_strong(expected_state, true)) {
      register_close_waiter(std::move(on_stopped));
      return;
    }
    register_close_waiter(std::move(on_stopped));

    std::optional<std::pair<io::mcbp_session, std::uint32_t>> poll_to_cancel{};
    io::config_push_handler dropped_router{};
    {
      const std::scoped_lock lock(poll_mutex_);
      heartbeat_timer_armed_ = false;
      heartbeat_is_followup_ = false;
      heartbeat_timer_.cancel();
      push_coordinator_.close_locked();
      if (active_poll_ != nullptr) {
        active_poll_->completed = true;
        active_poll_->timer.cancel();
        if (active_poll_->active_session.has_value()) {
          poll_to_cancel.emplace(*active_poll_->active_session, active_poll_->active_opaque);
          active_poll_->active_session.reset();
          active_poll_->active_opaque = 0;
        }
        active_poll_.reset();
      }
    }
    {
      const std::scoped_lock lock(push_router_mutex_);
      dropped_router = std::move(push_router_);
    }
    if (poll_to_cancel.has_value()) {
      static_cast<void>(poll_to_cancel->first.discard(poll_to_cancel->second));
    }

    drain_deferred_queue(errc::common::request_canceled);

    // A request waiting for a retry backoff is only ever re-dispatched by its
    // timer, which a closed bucket never fires. Complete them here, for the same
    // reason the deferred queue is drained above.
    retry_backoff_queue_.close();
    retry_backoff_queue_.drain([](const auto& request) {
      request->try_callback({}, errc::common::request_canceled);
    });

    if (state_listener_ != nullptr) {
      state_listener_->unregister_config_listener(shared_from_this());
    }

    {
      const std::scoped_lock lock(config_listeners_mutex_);
      config_listeners_.clear();
    }

    std::map<size_t, io::mcbp_session> old_sessions;
    std::optional<io::mcbp_session> bootstrapping_session;
    std::optional<io::mcbp_session> rebootstrap_session;
    {
      const std::scoped_lock lock(sessions_mutex_);
      std::swap(old_sessions, sessions_);
      restart_timer_.cancel();
      std::swap(bootstrapping_session, bootstrapping_session_);
      std::swap(rebootstrap_session, rebootstrap_session_);
    }
    std::vector<io::mcbp_session> sessions_to_stop{};
    sessions_to_stop.reserve(old_sessions.size() + 2);
    for (auto& [_, session] : old_sessions) {
      sessions_to_stop.push_back(std::move(session));
    }
    // Stop the session that is still bootstrapping (if any): this completes its bootstrap with an
    // error, releasing the continuation so the session and this bucket are reclaimed.
    if (bootstrapping_session) {
      sessions_to_stop.push_back(std::move(*bootstrapping_session));
    }
    if (rebootstrap_session) {
      sessions_to_stop.push_back(std::move(*rebootstrap_session));
    }
    if (sessions_to_stop.empty()) {
      notify_close_waiters();
      return;
    }
    auto remaining = std::make_shared<std::atomic<std::size_t>>(sessions_to_stop.size());
    for (auto& session : sessions_to_stop) {
      auto arrived = std::make_shared<std::atomic_bool>(false);
      auto on_done = [self = shared_from_this(), remaining, arrived]() {
        if (!arrived->exchange(true, std::memory_order_acq_rel) &&
            remaining->fetch_sub(1, std::memory_order_acq_rel) == 1) {
          self->notify_close_waiters();
        }
      };
      try {
        session.stop(retry_reason::do_not_retry, "bucket closed", std::move(on_done));
      } catch (const std::exception& e) {
        CB_LOG_WARNING("{} session stop threw exception during bucket close: {}",
                       log_prefix_,
                       logger::user_data(std::string_view{ e.what() }));
        if (!arrived->exchange(true, std::memory_order_acq_rel) &&
            remaining->fetch_sub(1, std::memory_order_acq_rel) == 1) {
          notify_close_waiters();
        }
      } catch (...) {
        CB_LOG_WARNING("{} session stop threw unknown exception during bucket close", log_prefix_);
        if (!arrived->exchange(true, std::memory_order_acq_rel) &&
            remaining->fetch_sub(1, std::memory_order_acq_rel) == 1) {
          notify_close_waiters();
        }
      }
    }
  }

  /**
   * copies nodes from rhs that are not in lhs to output vector
   */
  void diff_nodes(const std::vector<topology::configuration::node>& lhs,
                  const std::vector<topology::configuration::node>& rhs,
                  std::vector<topology::configuration::node>& output)
  {
    for (const auto& re : rhs) {
      bool known = false;
      const auto& rhost = re.hostname_for(origin_.options().network);
      const auto rport = re.port_or(
        origin_.options().network, service_type::key_value, origin_.options().enable_tls, 0);
      for (const auto& le : lhs) {
        const auto& lhost = le.hostname_for(origin_.options().network);
        const auto lport = le.port_or(
          origin_.options().network, service_type::key_value, origin_.options().enable_tls, 0);
        if (rhost == lhost && rport == lport) {
          known = true;
          break;
        }
      }
      if (!known) {
        output.push_back(re);
      }
    }
  }

  void update_credentials(cluster_credentials credentials)
  {
    const std::scoped_lock lock(sessions_mutex_);
    origin_.update_credentials(std::move(credentials));
  }

  void update_config(topology::configuration config) override
  {
    static_cast<void>(apply_config(std::move(config), std::nullopt, std::nullopt));
  }

  // Logs a config that is about to be dropped, if applied_revision_ allows it. Call it without
  // holding a mutex, because a log callback can call the SDK.
  void log_dropped_config(const topology::configuration& config)
  {
    if (const auto claim = applied_revision_->record_dropped(config); claim.should_log) {
      topology::log_dropped_config(name_, claim.previous.get(), config);
    }
  }

  auto apply_config(topology::configuration config,
                    std::optional<io::mcbp_session> recovered_session,
                    std::optional<std::uint64_t> recovered_generation,
                    std::optional<std::uint64_t> expected_rollback_generation = std::nullopt)
    -> bool
  {
    std::vector<topology::configuration::node> added{};
    std::vector<topology::configuration::node> removed{};
    bool sequence_changed = false;
    bool missing_vbmap = false;
    bool missing_network = false;
    bool superseded = false;
    bool bucket_closed = false;
    std::shared_ptr<topology::configuration> previous_config{};
    io::applied_revision::drop_claim dropped{};
    std::optional<topology::configuration::revision_id> current_revision{};
    std::shared_ptr<topology::configuration> published_config{};
    std::uint64_t published_config_seq{ 0 };
    std::vector<std::string> applied_kv_endpoints{};
    std::vector<io::mcbp_session> dropped_sessions{};
    std::optional<std::pair<io::mcbp_session, std::uint32_t>> poll_to_cancel{};
    {
      const std::scoped_lock lock(config_mutex_, sessions_mutex_);
      // One read for the whole section. A close() that sets closed_ after this read swaps sessions_
      // only once the section releases sessions_mutex_, and stops them with "bucket closed".
      const bool closed = closed_;
      if (recovered_generation.has_value() &&
          (closed || *recovered_generation != rebootstrap_generation_)) {
        superseded = true;
        bucket_closed = closed;
        if (recovered_session) {
          dropped_sessions.push_back(std::move(*recovered_session));
          recovered_session.reset();
        }
      }
      if (!superseded && expected_rollback_generation.has_value() &&
          *expected_rollback_generation != rollback_generation_) {
        superseded = true;
        if (recovered_session) {
          dropped_sessions.push_back(std::move(*recovered_session));
          recovered_session.reset();
        }
      }
      const bool requires_vbmap =
        config.node_locator != topology::configuration::node_locator_type::ketama;
      if (!superseded && requires_vbmap && (!config.vbmap || config.vbmap->empty())) {
        dropped = applied_revision_->record_dropped(config);
        previous_config = config_;
        missing_vbmap = true;
      }
      const auto& network = origin_.options().network;
      if (!superseded && !missing_vbmap &&
          !config.has_endpoint_for(
            network, service_type::key_value, origin_.options().enable_tls)) {
        dropped = applied_revision_->record_dropped(config);
        previous_config = config_;
        if (recovered_session) {
          dropped_sessions.push_back(std::move(*recovered_session));
          recovered_session.reset();
        }
        missing_network = true;
      }
      if (!superseded && !missing_vbmap && !missing_network) {
        if (config_ && config.force) {
          CB_LOG_DEBUG("{} forced to accept configuration rev={}", log_prefix_, config.rev_str());
        } else if (config_ && !(*config_ < config)) {
          current_revision = config_->revision();
          if (recovered_session) {
            dropped_sessions.push_back(std::move(*recovered_session));
            recovered_session.reset();
          }
          superseded = true;
        }

        if (!superseded) {
          config.rebuild_kv_node_indices();
          if (network != "default" && network != "auto" && !network.empty()) {
            std::vector<std::string> unreachable_nodes{};
            for (const auto& node : config.nodes) {
              const auto kv_port =
                node.port_or(network, service_type::key_value, origin_.options().enable_tls, 0);
              if (!node.has_address_for(network) || (node.has_kv_service() && kv_port == 0)) {
                unreachable_nodes.push_back(
                  node.hostname.empty() ? fmt::format("node#{}", node.index) : node.hostname);
              }
            }
            if (!unreachable_nodes.empty()) {
              CB_LOG_ERROR(
                R"({} rev={}, nodes [{}] have no usable address on network "{}", leaving them unconnected)",
                log_prefix_,
                config.rev_str(),
                logger::system_data_list(unreachable_nodes, logger::list_entries::quoted, ", "),
                network);
            }
          }
          if (config_) {
            diff_nodes(config_->nodes, config.nodes, added);
            diff_nodes(config.nodes, config_->nodes, removed);
            if (added.empty() && removed.empty() && config.nodes.size() == config_->nodes.size()) {
              for (std::size_t i = 0; i < config.nodes.size(); ++i) {
                if (config.nodes[i] != config_->nodes[i]) {
                  sequence_changed = true;
                  break;
                }
              }
            } else {
              sequence_changed = true;
            }
          } else {
            sequence_changed = true;
            added = config.nodes;
          }
          previous_config = std::move(config_);
          config_ = std::make_shared<topology::configuration>(config);
          const bool revision_rolled_back = config.force && previous_config != nullptr &&
                                            config.revision() < previous_config->revision();
          if (revision_rolled_back) {
            ++rollback_generation_;
            reconnect_schedule_ =
              io::reconnect_schedule{ io::kv_reconnect_backoff, io::kv_stable_session_age };
            // Reset expiry alongside cancelling so may_connect() cannot treat a cancelled future
            // deadline as an armed restart wait.
            restart_timer_.expires_at(asio::steady_timer::time_point::min());
          }
          if (config.force) {
            applied_revision_->reset(config.revision(), config_);
            const std::scoped_lock poll_lock(poll_mutex_);
            push_coordinator_.forget_locked();
            if (revision_rolled_back) {
              poll_rollback_generation_ = rollback_generation_;
              pending_followup_poll_ = false;
              if (active_poll_ != nullptr) {
                active_poll_->completed = true;
                active_poll_->timer.cancel();
                if (active_poll_->active_session.has_value()) {
                  poll_to_cancel.emplace(*active_poll_->active_session,
                                         active_poll_->active_opaque);
                  active_poll_->active_session.reset();
                  active_poll_->active_opaque = 0;
                }
                active_poll_.reset();
              }
            }
          } else {
            applied_revision_->advance(config.revision(), config_);
          }
          ++config_generation_;
          if (config_generation_ == 0) {
            config_generation_ = 1;
          }
          published_config_seq = ++applied_config_seq_;
          published_config = config_;
          if (state_listener_ != nullptr &&
              (config.force || !added.empty() || !removed.empty() || sequence_changed)) {
            const auto kv_nodes = config.kv_node_count();
            const bool tls = origin_.options().enable_tls;
            applied_kv_endpoints.reserve(kv_nodes);
            for (std::size_t i = 0; i < kv_nodes; ++i) {
              if (const auto* node = config.kv_node_by_server_index(i); node != nullptr) {
                if (const auto ep = node->endpoint(network, service_type::key_value, tls); ep) {
                  applied_kv_endpoints.push_back(*ep);
                }
              }
            }
          }
          configured_ = true;

          if (!closed && (revision_rolled_back || recovered_session.has_value() || !added.empty() ||
                          !removed.empty() || sequence_changed)) {
            std::map<size_t, io::mcbp_session> new_sessions{};

            const auto kv_nodes = config.kv_node_count();
            for (std::size_t next_index = 0; next_index < kv_nodes; ++next_index) {
              const auto* node_ptr = config.kv_node_by_server_index(next_index);
              if (node_ptr == nullptr) {
                continue;
              }
              const auto& node = *node_ptr;
              const auto& hostname = node.hostname_for(origin_.options().network);
              auto port = node.port_or(origin_.options().network,
                                       service_type::key_value,
                                       origin_.options().enable_tls,
                                       0);
              if (hostname.empty() || port == 0) {
                continue;
              }

              const bool recovered_matches_node =
                recovered_session.has_value() &&
                (node.this_node || (recovered_session->bootstrap_hostname() == hostname &&
                                    recovered_session->bootstrap_port_number() == port));

              bool reused_session{ false };
              if (!revision_rolled_back) {
                for (auto it = sessions_.begin(); it != sessions_.end(); ++it) {
                  if (it->second.bootstrap_hostname() == hostname &&
                      it->second.bootstrap_port_number() == port) {
                    // When a recovered session targets this node, only keep an existing session if
                    // it is already bootstrapped and healthy; otherwise replace it with the
                    // recovered one.
                    if (recovered_matches_node &&
                        (!it->second.is_bootstrapped() || it->second.is_stopped())) {
                      continue;
                    }
                    CB_LOG_DEBUG(R"({} rev={}, preserve session="{}", address="{}", index={}->{})",
                                 log_prefix_,
                                 config.rev_str(),
                                 it->second.id(),
                                 logger::system_data(it->second.bootstrap_address()),
                                 it->first,
                                 next_index);
                    new_sessions.insert_or_assign(next_index, std::move(it->second));
                    reused_session = true;
                    sessions_.erase(it);
                    if (recovered_matches_node) {
                      dropped_sessions.push_back(std::move(*recovered_session));
                      recovered_session.reset();
                    }
                    break;
                  }
                }
              }
              if (reused_session) {
                continue;
              }

              if (recovered_matches_node) {
                auto session = std::move(*recovered_session);
                recovered_session.reset();
                *reconnect_schedule_.connect_attempts(fmt::format("{}:{}", hostname, port)) = 0;
                session.on_config_push(make_session_push_handler(rollback_generation_));
                session.on_configuration_update(make_session_config_listener(rollback_generation_));
                session.share_applied_revision(applied_revision_);
                session.on_stop([id = session.id(), self = shared_from_this()]() {
                  self->remove_session(id);
                });
                new_sessions.insert_or_assign(next_index, std::move(session));
                continue;
              }

              if (origin_.options().enable_lazy_connections ||
                  !may_connect(fmt::format("{}:{}", hostname, port))) {
                continue;
              }
              const couchbase::core::origin origin(
                origin_.credentials(), hostname, port, origin_.options());
              io::mcbp_session session = origin_.options().enable_tls
                                           ? io::mcbp_session(client_id_,
                                                              node.node_uuid,
                                                              ctx_,
                                                              tls_,
                                                              origin,
                                                              session_state_listener_,
                                                              name_,
                                                              known_features_,
                                                              stats_collector_)
                                           : io::mcbp_session(client_id_,
                                                              node.node_uuid,
                                                              ctx_,
                                                              origin,
                                                              session_state_listener_,
                                                              name_,
                                                              known_features_,
                                                              stats_collector_);
              CB_LOG_DEBUG(R"({} rev={}, add session="{}", address="{}", index={})",
                           log_prefix_,
                           config.rev_str(),
                           session.id(),
                           logger::system_data(fmt::format("{}:{}", hostname, port)),
                           next_index);
              const auto rollback_generation = rollback_generation_;
              session.on_config_push(make_session_push_handler(rollback_generation));
              session.bootstrap(
                [self = shared_from_this(), session, idx = next_index, rollback_generation](
                  std::error_code err, topology::configuration cfg) mutable {
                  if (err) {
                    CB_LOG_DEBUG(
                      R"({} failed to bootstrap session="{}", address="{}", index={}, ec={})",
                      session.log_prefix(),
                      session.id(),
                      logger::system_data(session.bootstrap_address()),
                      idx,
                      err.message());
                    return self->remove_session(session.id());
                  }
                  self->finish_session_bootstrap(session, std::move(cfg), rollback_generation);
                },
                true,
                { { session.bootstrap_address(),
                    reconnect_schedule_.connect_attempts(session.bootstrap_address()) } });
              new_sessions.insert_or_assign(next_index, std::move(session));
            }
            std::swap(sessions_, new_sessions);

            for (auto it = new_sessions.begin(); it != new_sessions.end(); ++it) {
              CB_LOG_DEBUG(R"({} rev={}, drop session="{}", address="{}", index={})",
                           log_prefix_,
                           config.rev_str(),
                           it->second.id(),
                           logger::system_data(it->second.bootstrap_address()),
                           it->first);
              dropped_sessions.push_back(std::move(it->second));
            }
          }
          if (config.force) {
            for (auto& [index, session] : sessions_) {
              static_cast<void>(index);
              session.share_applied_revision(applied_revision_);
            }
          }
          if (recovered_session) {
            dropped_sessions.push_back(std::move(*recovered_session));
            recovered_session.reset();
          }
        }
      }
    }
    if (dropped.should_log) {
      topology::log_dropped_config(name_, dropped.previous.get(), config);
    }
    if (missing_vbmap) {
      if (!previous_config) {
        CB_LOG_WARNING("{} will not initialize configuration rev={} because config has no "
                       "non-empty partition map",
                       log_prefix_,
                       config.rev_str());
      } else {
        CB_LOG_WARNING("{} will not update the configuration old={} -> new={}, because new "
                       "config has no non-empty partition map",
                       log_prefix_,
                       previous_config->rev_str(),
                       config.rev_str());
      }
    } else if (missing_network) {
      if (!previous_config) {
        CB_LOG_ERROR(
          R"({} will not initialize configuration rev={} because no node has a KV endpoint on network "{}")",
          log_prefix_,
          config.rev_str(),
          origin_.options().network);
      } else {
        CB_LOG_ERROR(
          R"({} will not update the configuration old={} -> new={}, because no node has a KV endpoint on network "{}")",
          log_prefix_,
          previous_config->rev_str(),
          config.rev_str(),
          origin_.options().network);
      }
    }
    if (published_config) {
      topology::log_accepted_config(name_, previous_config.get(), config);
    } else if (current_revision && config.revision() < *current_revision) {
      topology::log_older_config(name_, *current_revision, config);
    }
    if (poll_to_cancel.has_value()) {
      static_cast<void>(poll_to_cancel->first.discard(poll_to_cancel->second));
    }
    // Stop dropped sessions synchronously after releasing sessions_mutex_ (stop() fires on_stop ->
    // remove_session(), which re-acquires the mutex) so bucket-capturing handlers are cleared
    // immediately.
    for (auto& session : dropped_sessions) {
      const bool node_removed = std::any_of(removed.begin(), removed.end(), [&](const auto& node) {
        return node.hostname_for(origin_.options().network) == session.bootstrap_hostname() &&
               node.port_or(origin_.options().network,
                            service_type::key_value,
                            origin_.options().enable_tls,
                            0) == session.bootstrap_port_number();
      });
      session.stop(retry_reason::do_not_retry,
                   bucket_closed
                     ? "bucket closed"
                     : fmt::format("{} in revision {}",
                                   node_removed ? "node removed" : "connection not needed",
                                   topology::revision_text(config.revision())));
    }
    if (superseded || missing_network) {
      return false;
    }
    if (missing_vbmap) {
      schedule_config_poll(followup_config_poll_delay(origin_.options().config_poll_floor));
      return false;
    }
    if (!closed_ && state_listener_ != nullptr && !applied_kv_endpoints.empty()) {
      const std::scoped_lock publish_lock(state_listener_publish_mutex_);
      if (!closed_ && published_config_seq > published_state_listener_seq_) {
        published_state_listener_seq_ = published_config_seq;
        state_listener_->report_bootstrap_success(applied_kv_endpoints);
      }
    }
    if (published_config) {
      const bool has_forward_map =
        published_config->vbmap_forward.has_value() && !published_config->vbmap_forward->empty();
      update_poll_interval(has_forward_map, published_config_seq);
      std::vector<std::shared_ptr<config_listener>> listeners{};
      {
        const std::scoped_lock listeners_lock(config_listeners_mutex_);
        listeners = config_listeners_;
      }
      for (const auto& listener : listeners) {
        listener->update_config(*published_config);
      }
    }
    if (!closed_) {
      drain_deferred_queue({});
    }
    return true;
  }

  void publish_active_endpoints_for_session(const std::string& session_id)
  {
    if (closed_ || state_listener_ == nullptr) {
      return;
    }
    const std::scoped_lock publish_lock(state_listener_publish_mutex_);
    if (closed_) {
      return;
    }
    std::uint64_t active_seq{ 0 };
    std::vector<std::string> active_kv_endpoints{};
    {
      const std::shared_lock config_lock(config_mutex_);
      const std::shared_lock sessions_lock(sessions_mutex_);
      if (config_ == nullptr) {
        return;
      }
      const bool session_live =
        std::any_of(sessions_.begin(), sessions_.end(), [&session_id](const auto& entry) {
          return entry.second.id() == session_id && !entry.second.is_stopped();
        });
      if (!session_live) {
        return;
      }
      active_seq = applied_config_seq_;
      const auto& network = origin_.options().network;
      const bool tls = origin_.options().enable_tls;
      const auto kv_nodes = config_->kv_node_count();
      active_kv_endpoints.reserve(kv_nodes);
      for (std::size_t i = 0; i < kv_nodes; ++i) {
        if (const auto* node = config_->kv_node_by_server_index(i); node != nullptr) {
          if (const auto ep = node->endpoint(network, service_type::key_value, tls); ep) {
            active_kv_endpoints.push_back(*ep);
          }
        }
      }
    }
    if (!closed_ && !active_kv_endpoints.empty() && active_seq >= published_state_listener_seq_) {
      published_state_listener_seq_ = active_seq;
      state_listener_->report_bootstrap_success(active_kv_endpoints);
    }
  }

  [[nodiscard]] auto find_session_by_index(std::size_t index) const
    -> std::optional<io::mcbp_session>
  {
    const std::shared_lock lock(sessions_mutex_);
    if (auto ptr = sessions_.find(index); ptr != sessions_.end()) {
      return ptr->second;
    }
    return {};
  }

  [[nodiscard]] auto find_or_connect_session_by_index(std::size_t index) -> routed_session
  {
    if (auto session = find_session_by_index(index); session) {
      // A session exists, so it is safe to defer behind it. That holds even
      // if it is still bootstrapping: the completion that finishes it is what
      // drains the deferred queue.
      return { session, true };
    }
    return { {}, connect_session(index) };
  }

  void add_session(std::size_t index, io::mcbp_session session)
  {
    const std::scoped_lock lock(sessions_mutex_);
    sessions_.insert_or_assign(index, std::move(session));
  }

  [[nodiscard]] auto next_session_index() -> std::size_t
  {
    {
      const std::shared_lock lock(sessions_mutex_);
      if (!sessions_.empty()) {
        const auto offset = static_cast<std::ptrdiff_t>(
          round_robin_next_.fetch_add(1, std::memory_order_relaxed) % sessions_.size());
        return std::next(sessions_.begin(), offset)->first;
      }
    }
    const std::shared_lock config_lock(config_mutex_);
    if (!config_) {
      return 0;
    }
    std::vector<std::size_t> reachable_indices{};
    const auto& network = origin_.options().network;
    const bool tls = origin_.options().enable_tls;
    const auto kv_nodes = config_->kv_node_count();
    for (std::size_t kv_node_index = 0; kv_node_index < kv_nodes; ++kv_node_index) {
      const auto* node_ptr = config_->kv_node_by_server_index(kv_node_index);
      if (node_ptr == nullptr) {
        continue;
      }
      if (!node_ptr->hostname_for(network).empty() &&
          node_ptr->port_or(network, service_type::key_value, tls, 0) != 0) {
        reachable_indices.push_back(kv_node_index);
      }
    }
    if (reachable_indices.empty()) {
      return 0;
    }
    const auto offset =
      round_robin_next_.fetch_add(1, std::memory_order_relaxed) % reachable_indices.size();
    return reachable_indices[offset];
  }

  [[nodiscard]] auto default_timeout() const -> std::chrono::milliseconds
  {
    return origin_.options().default_timeout_for(service_type::key_value);
  }

  [[nodiscard]] auto name() const -> const std::string&
  {
    return name_;
  }

  [[nodiscard]] auto log_prefix() const -> const std::string&
  {
    return client_id_;
  }

  [[nodiscard]] auto is_closed() const -> bool
  {
    return closed_;
  }

  [[nodiscard]] auto is_configured() const -> bool
  {
    return configured_;
  }

  [[nodiscard]] auto tracer() const -> std::shared_ptr<tracing::tracer_wrapper>
  {
    return tracer_;
  }

  [[nodiscard]] auto meter() const -> std::shared_ptr<metrics::meter_wrapper>
  {
    return meter_;
  }

  [[nodiscard]] auto orphan_reporter() const -> std::shared_ptr<core::orphan_reporter>
  {
    return orphan_reporter_;
  }

  [[nodiscard]] auto app_telemetry_meter() const -> std::shared_ptr<core::app_telemetry_meter>
  {
    return app_telemetry_meter_;
  }

  void export_diag_info(diag::diagnostics_result& res) const
  {
    std::map<size_t, io::mcbp_session> sessions;
    {
      const std::shared_lock lock(sessions_mutex_);
      sessions = sessions_;
    }
    for (const auto& [index, session] : sessions) {
      res.services[service_type::key_value].emplace_back(session.diag_info());
    }
  }

  void ping(const std::shared_ptr<diag::ping_collector>& collector,
            std::optional<std::chrono::milliseconds> timeout)
  {
    std::shared_ptr<topology::configuration> config;
    {
      const std::shared_lock lock(config_mutex_);
      config = config_;
    }
    std::map<size_t, io::mcbp_session> sessions;
    {
      const std::shared_lock lock(sessions_mutex_);
      sessions = sessions_;
    }
    std::vector<std::shared_ptr<diag::ping_reporter>> missing_reporters;
    std::vector<std::string> missing_remotes;
    std::vector<std::size_t> missing_indices;
    if (config != nullptr) {
      const auto kv_nodes = config->kv_node_count();
      for (std::size_t kv_node_index = 0; kv_node_index < kv_nodes; ++kv_node_index) {
        const auto* node_ptr = config->kv_node_by_server_index(kv_node_index);
        if (node_ptr == nullptr) {
          continue;
        }
        const auto& hostname = node_ptr->hostname_for(origin_.options().network);
        const auto port = node_ptr->port_or(
          origin_.options().network, service_type::key_value, origin_.options().enable_tls, 0);
        if (hostname.empty() || port == 0) {
          continue;
        }
        if (sessions.find(kv_node_index) == sessions.end()) {
          missing_reporters.push_back(collector->build_reporter());
          missing_remotes.push_back(fmt::format("{}:{}", hostname, port));
          missing_indices.push_back(kv_node_index);
        }
      }
    }
    for (const auto idx : missing_indices) {
      static_cast<void>(connect_session(idx));
    }
    for (const auto& [index, session] : sessions) {
      session.ping(collector->build_reporter(), timeout);
    }
    for (std::size_t i = 0; i < missing_reporters.size(); ++i) {
      missing_reporters[i]->report({
        service_type::key_value,
        {},
        std::chrono::microseconds::zero(),
        missing_remotes[i],
        {},
        diag::ping_state::error,
        name_,
        "no active KV session",
      });
    }
  }

  auto default_retry_strategy() const -> std::shared_ptr<couchbase::retry_strategy>
  {
    return origin_.options().default_retry_strategy_;
  }

  void on_configuration_update(std::shared_ptr<config_listener> handler)
  {
    const std::scoped_lock lock(config_listeners_mutex_);
    config_listeners_.emplace_back(std::move(handler));
  }

  void on_before_defer(std::function<void()> hook)
  {
    before_defer_hook_ = std::move(hook);
  }

  [[nodiscard]] auto deferred_drain_generation() const -> std::uint64_t
  {
    return deferred_drain_generation_;
  }

  // drain_generation is deferred_drain_generation() read before the caller found the bucket or
  // session unconfigured. A drain since then may have been the last one due before this append, so
  // the command runs now and repeats its check.
  auto defer_command(std::uint64_t drain_generation,
                     utils::movable_function<void(std::error_code)> command) -> std::error_code
  {
    if (before_defer_hook_) {
      before_defer_hook_();
    }
    {
      const std::scoped_lock lock_for_deferred_commands(deferred_commands_mutex_);
      if (!closed_ && deferred_drain_generation_ == drain_generation) {
        deferred_commands_.emplace(std::move(command));
        return {};
      }
    }
    if (!closed_) {
      command({});
      return {};
    }
    // The bucket was closed (and its deferred queue already drained) before this command could be
    // parked. Enqueuing now would strand the command forever, leaking whatever its continuation
    // captures. Complete it with a cancellation instead so its state is released (CXXCBC-846).
    command(errc::common::request_canceled);
    return errc::common::request_canceled;
  }

  void for_each_session(utils::movable_function<void(io::mcbp_session&)> handler)
  {
    std::map<size_t, io::mcbp_session> sessions;
    std::optional<io::mcbp_session> bootstrapping_session;
    std::optional<io::mcbp_session> rebootstrap_session;
    {
      const std::shared_lock lock(sessions_mutex_);
      sessions = sessions_;
      bootstrapping_session = bootstrapping_session_;
      rebootstrap_session = rebootstrap_session_;
    }
    for (auto& [index, session] : sessions) {
      handler(session);
    }
    if (bootstrapping_session) {
      handler(*bootstrapping_session);
    }
    if (rebootstrap_session) {
      handler(*rebootstrap_session);
    }
  }

private:
  const std::string client_id_;
  const std::string name_;
  const std::string log_prefix_;
  const std::shared_ptr<tracing::tracer_wrapper> tracer_;
  const std::shared_ptr<metrics::meter_wrapper> meter_;
  const std::shared_ptr<core::orphan_reporter> orphan_reporter_;
  const std::shared_ptr<core::app_telemetry_meter> app_telemetry_meter_;
  const std::vector<protocol::hello_feature> known_features_;
  const std::shared_ptr<impl::bootstrap_state_listener> state_listener_;
  const std::shared_ptr<impl::bootstrap_state_listener> session_state_listener_;
  origin origin_;
  mcbp::codec codec_;

  asio::io_context& ctx_;
  tls_context_provider& tls_;
  // Null when periodic statistics are disabled.
  const std::shared_ptr<stats::periodic_stats_collector> stats_collector_;

  asio::steady_timer heartbeat_timer_;
  std::atomic_size_t heartbeat_next_index_{ 0 };
  bool heartbeat_timer_armed_{ false };
  bool heartbeat_is_followup_{ false };
  bool rebalancing_{ false };
  std::uint64_t poll_config_generation_{ 0 };
  // Mirrors rollback_generation_ under poll_mutex_ to linearize push/poll fencing with rollback.
  std::uint64_t poll_rollback_generation_{ 0 };
  bool pending_followup_poll_{ false };
  std::shared_ptr<config_poll_state> active_poll_{};
  config_push_coordinator push_coordinator_;
  std::mutex poll_mutex_{};
  std::mutex push_router_mutex_{};
  io::config_push_handler push_router_{};
  // When each KV node, keyed by bootstrap address, may be connected to again. Guarded by
  // sessions_mutex_.
  io::reconnect_schedule reconnect_schedule_{ io::kv_reconnect_backoff, io::kv_stable_session_age };
  // Calls restart_sessions() when the earliest not_before passes. Used under sessions_mutex_.
  asio::steady_timer restart_timer_;

  std::atomic_bool closed_{ false };
  std::atomic_bool configured_{ false };

  std::shared_ptr<topology::configuration> config_{};
  std::uint32_t config_generation_{ 0 };
  std::uint64_t applied_config_seq_{ 0 };
  mutable std::shared_mutex config_mutex_{};

  std::vector<std::shared_ptr<config_listener>> config_listeners_{};
  std::shared_ptr<io::applied_revision> applied_revision_{
    std::make_shared<io::applied_revision>()
  };
  std::mutex config_listeners_mutex_{};
  std::mutex state_listener_publish_mutex_{};
  std::uint64_t published_state_listener_seq_{ 0 };

  std::queue<utils::movable_function<void(std::error_code)>> deferred_commands_{};
  std::mutex deferred_commands_mutex_{};
  // Incremented by every drain under deferred_commands_mutex_.
  std::atomic_uint64_t deferred_drain_generation_{ 0 };
  // Set only through bucket_unit_test_api, before the bucket is used across threads.
  std::function<void()> before_defer_hook_{};

  // Requests waiting for a retry backoff, so that close() can complete them.
  mcbp::operation_queue retry_backoff_queue_{};

  std::map<size_t, io::mcbp_session> sessions_{};
  std::uint64_t session_bootstrap_seq_{ 0 };
  // The very first session is only moved into sessions_ once it finishes bootstrapping; until then
  // it lives solely inside its own bootstrap continuation (which captures a copy of the session and
  // this bucket). If the cluster is closed while that bootstrap is in flight (e.g. a bucket that
  // never opens), close() would otherwise never see the session, so its self-capture would strand
  // the session, the bucket, and the whole cluster graph. Track it here so close() can stop it and
  // let the continuation fire. Guarded by sessions_mutex_.
  std::optional<io::mcbp_session> bootstrapping_session_{};
  std::optional<io::mcbp_session> rebootstrap_session_{};
  std::uint64_t rebootstrap_generation_{ 0 };
  std::uint64_t rollback_generation_{ 0 };
  mutable std::shared_mutex sessions_mutex_{};
  std::atomic_size_t round_robin_next_{ 0 };

  std::mutex close_waiters_mutex_{};
  bool sessions_drained_{ false };
  std::vector<utils::movable_function<void()>> close_waiters_{};
};

bucket::bucket(std::string client_id,
               asio::io_context& ctx,
               tls_context_provider& tls,
               std::shared_ptr<tracing::tracer_wrapper> tracer,
               std::shared_ptr<metrics::meter_wrapper> meter,
               std::shared_ptr<core::orphan_reporter> orphan_reporter,
               std::shared_ptr<core::app_telemetry_meter> app_telemetry_meter,
               std::string name,
               couchbase::core::origin origin,
               std::vector<protocol::hello_feature> known_features,
               std::shared_ptr<impl::bootstrap_state_listener> state_listener,
               std::shared_ptr<stats::periodic_stats_collector> stats_collector)

  : ctx_(ctx)
  , stats_collector_{ std::move(stats_collector) }
  , impl_{ std::make_shared<bucket_impl>(std::move(client_id),
                                         std::move(name),
                                         std::move(origin),
                                         std::move(tracer),
                                         std::move(meter),
                                         std::move(orphan_reporter),
                                         std::move(app_telemetry_meter),
                                         std::move(known_features),
                                         std::move(state_listener),
                                         ctx,
                                         tls,
                                         stats_collector_) }
  , deadlines_{ std::make_shared<io::deadline_queue>(ctx) }
{
}

bucket::~bucket()
{
  impl_->close();
  deadlines_->stop();
}

void
bucket::export_diag_info(diag::diagnostics_result& res) const
{
  return impl_->export_diag_info(res);
}

void
bucket::ping(const std::shared_ptr<diag::ping_collector>& collector,
             std::optional<std::chrono::milliseconds> timeout)
{
  return impl_->ping(collector, timeout);
}

void
bucket::fetch_config()
{
  return impl_->fetch_config();
}

void
bucket::update_config(topology::configuration config)
{
  return impl_->update_config(std::move(config));
}

void
bucket::update_credentials(cluster_credentials credentials)
{
  return impl_->update_credentials(std::move(credentials));
}

auto
bucket::name() const -> const std::string&
{
  return impl_->name();
}

void
bucket::close()
{
  impl_->close();
  // Answers the commands that impl_->close() did not.
  deadlines_->stop();
}

void
bucket::close(utils::movable_function<void()> on_stopped)
{
  if (!on_stopped) {
    return close();
  }
  auto finish = [deadlines = deadlines_, on_stopped = std::move(on_stopped)]() mutable {
    std::exception_ptr stop_ex{};
    try {
      deadlines->stop();
    } catch (...) {
      stop_ex = std::current_exception();
    }
    on_stopped();
    if (stop_ex) {
      std::rethrow_exception(stop_ex);
    }
  };
  impl_->close(std::move(finish));
  // Answers the commands that impl_->close() did not.
  deadlines_->stop();
}

auto
bucket::deadlines() -> io::deadline_queue&
{
  return *deadlines_;
}

auto
bucket::log_prefix() const -> const std::string&
{
  return impl_->log_prefix();
}

auto
bucket::tracer() const -> std::shared_ptr<tracing::tracer_wrapper>
{
  return impl_->tracer();
}

auto
bucket::meter() const -> std::shared_ptr<metrics::meter_wrapper>
{
  return impl_->meter();
}

auto
bucket::orphan_reporter() const -> std::shared_ptr<core::orphan_reporter>
{
  return impl_->orphan_reporter();
}

auto
bucket::app_telemetry_meter() const -> std::shared_ptr<core::app_telemetry_meter>
{
  return impl_->app_telemetry_meter();
}

auto
bucket::default_retry_strategy() const -> std::shared_ptr<couchbase::retry_strategy>
{
  return impl_->default_retry_strategy();
}

void
bucket::on_configuration_update(std::shared_ptr<config_listener> handler)
{
  return impl_->on_configuration_update(std::move(handler));
}

void
bucket::on_config_push_router(io::config_push_handler router)
{
  return impl_->on_config_push_router(std::move(router));
}

void
bucket::handle_config_push(std::optional<topology::configuration::revision_id> revision)
{
  return impl_->handle_config_push(revision);
}

void
bucket::bootstrap(utils::movable_function<void(std::error_code, topology::configuration)>&& handler)
{
  return impl_->bootstrap(std::move(handler));
}

void
bucket::rebootstrap(const origin::node_list& seeds)
{
  return impl_->rebootstrap(seeds);
}

void
bucket::with_configuration(
  utils::movable_function<void(std::error_code, std::shared_ptr<topology::configuration>)>&&
    handler)
{
  return impl_->with_configuration(std::move(handler));
}

auto
bucket::is_closed() const -> bool
{
  return impl_->is_closed();
}

auto
bucket::is_configured() const -> bool
{
  return impl_->is_configured();
}

auto
bucket::deferred_drain_generation() const -> std::uint64_t
{
  return impl_->deferred_drain_generation();
}

void
bucket::defer_command(std::uint64_t drain_generation,
                      utils::movable_function<void(std::error_code)> command)
{
  impl_->defer_command(drain_generation, std::move(command));
}

void
bucket::for_each_session(utils::movable_function<void(io::mcbp_session&)> handler)
{
  impl_->for_each_session(std::move(handler));
}

auto
bucket::default_timeout() const -> std::chrono::milliseconds
{
  return impl_->default_timeout();
}

auto
bucket::find_session_by_index(std::size_t index) const -> std::optional<io::mcbp_session>
{
  return impl_->find_session_by_index(index);
}

auto
bucket::next_session_index() -> std::size_t
{
  return impl_->next_session_index();
}

auto
bucket::map_id(const document_id& id) -> std::pair<std::uint16_t, std::optional<std::size_t>>
{
  return impl_->map_id(id);
}

auto
bucket::map_id_for_dispatch(const document_id& id,
                            std::uint32_t& dispatched_generation,
                            std::uint32_t& refused_generation)
  -> std::pair<std::uint16_t, std::optional<std::size_t>>
{
  return impl_->map_id_for_dispatch(id, dispatched_generation, refused_generation);
}

auto
bucket::config_rev() const -> std::string
{
  return impl_->config_rev();
}

auto
bucket::config_snapshot() const -> std::shared_ptr<topology::configuration>
{
  return impl_->config_snapshot();
}

auto
bucket::config_snapshot_with_generation() const
  -> std::pair<std::shared_ptr<topology::configuration>, std::uint32_t>
{
  return impl_->config_snapshot_with_generation();
}

bucket_unit_test_api::bucket_unit_test_api(std::shared_ptr<bucket_impl> impl)
  : impl_{ std::move(impl) }
{
}

void
bucket_unit_test_api::resolve_response(const std::shared_ptr<mcbp::queue_request>& request,
                                       const std::shared_ptr<mcbp::queue_response>& response,
                                       std::error_code ec,
                                       retry_reason reason,
                                       std::optional<key_value_error_map_info> error_info)
{
  impl_->resolve_response(request, response, ec, reason, std::move(error_info));
}

auto
bucket_unit_test_api::next_session_index() -> std::size_t
{
  return impl_->next_session_index();
}

void
bucket_unit_test_api::add_session(std::size_t index, io::mcbp_session session)
{
  impl_->add_session(index, std::move(session));
}

auto
bucket_unit_test_api::find_session_by_index(std::size_t index) const
  -> std::optional<io::mcbp_session>
{
  return impl_->find_session_by_index(index);
}

void
bucket_unit_test_api::on_before_defer(std::function<void()> hook)
{
  impl_->on_before_defer(std::move(hook));
}

auto
bucket::unit_test_api() -> bucket_unit_test_api
{
  return bucket_unit_test_api(impl_);
}

auto
bucket::direct_dispatch(std::shared_ptr<mcbp::queue_request> req) -> std::error_code
{
  return impl_->direct_dispatch(std::move(req));
}

auto
bucket::direct_re_queue(const std::shared_ptr<mcbp::queue_request>& req, bool is_retry)
  -> std::error_code
{
  return impl_->direct_re_queue(req, is_retry);
}

auto
bucket::connect_session(std::size_t index) -> bool
{
  return impl_->connect_session(index);
}
} // namespace couchbase::core
