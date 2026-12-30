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

#pragma once

#include "config_listener.hxx"
#include "document_id_redaction.hxx"
#include "io/mcbp_command.hxx"
#include "logger/redaction.hxx"
#include "operations.hxx"
#include "origin.hxx"
#include "tls_context_provider.hxx"

#include <asio/dispatch.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/ssl.hpp>

#include <chrono>
#include <optional>
#include <utility>
#include <vector>

namespace couchbase::core
{
namespace mcbp
{
class queue_request;
} // namespace mcbp
namespace diag
{
class ping_collector;
struct diagnostics_result;
} // namespace diag
namespace tracing
{
class tracer_wrapper;
} // namespace tracing
namespace metrics
{
class meter_wrapper;
} // namespace metrics
namespace impl
{
class bootstrap_state_listener;
} // namespace impl

class app_telemetry_meter;

namespace stats
{
class periodic_stats_collector;
} // namespace stats

class bucket_impl;
class bucket_unit_test_api;
struct origin;

class bucket
  : public std::enable_shared_from_this<bucket>
  , public config_listener
{
public:
  bucket(std::string client_id,
         asio::io_context& ctx,
         tls_context_provider& tls,
         std::shared_ptr<tracing::tracer_wrapper> tracer,
         std::shared_ptr<metrics::meter_wrapper> meter,
         std::shared_ptr<orphan_reporter> orphan_reporter,
         std::shared_ptr<app_telemetry_meter> app_telemetry_meter,
         std::string name,
         couchbase::core::origin origin,
         std::vector<protocol::hello_feature> known_features,
         std::shared_ptr<impl::bootstrap_state_listener> state_listener,
         std::shared_ptr<stats::periodic_stats_collector> stats_collector = nullptr);
  ~bucket() override;

  template<typename Request, typename Handler>
  void execute(Request request, Handler&& handler)
  {
    if (is_closed()) {
      return;
    }
    auto cmd = std::make_shared<operations::mcbp_command<bucket, Request>>(
      ctx_, shared_from_this(), std::move(request), default_timeout());
    // Capture the command weakly. The completion is stored as cmd->handler_, so a strong capture
    // forms a cmd -> handler_ -> cmd cycle that is only broken when the handler runs. For
    // cancellable (replica fan-out) operations the completion is dispatched onto the command strand
    // and can be discarded by io_context teardown (close() followed by io_context::stop()) before
    // it runs, which would leak the command and everything it transitively holds (the bucket, its
    // topology configuration, error map and session buffers). The command's lifetime is anchored
    // independently by its deadline queue entry and session registration, so on any real completion
    // the weak pointer still locks; when it does not, the command has already been torn down and
    // the caller's response was going to be dropped regardless.
    cmd->start([weak_cmd = cmd->weak_from_this(), handler = std::forward<Handler>(handler)](
                 std::error_code ec, std::optional<io::mcbp_message>&& msg) mutable {
      auto cmd = weak_cmd.lock();
      if (!cmd) {
        return;
      }
      using encoded_response_type = typename Request::encoded_response_type;
      std::uint16_t status_code = msg ? msg->header.status() : 0xffffU;
      auto resp = msg ? encoded_response_type(std::move(*msg)) : encoded_response_type{};
      auto ctx = make_key_value_error_context(ec, status_code, cmd, resp);
      handler(cmd->request.make_response(std::move(ctx), std::move(resp)));
    });
    const auto drain_generation = deferred_drain_generation();
    if (is_configured()) {
      return map_and_send(cmd);
    }
    return defer_command(drain_generation, [self = shared_from_this(), cmd](std::error_code ec) {
      if (ec == errc::common::request_canceled) {
        return cmd->cancel(retry_reason::do_not_retry, /* is_timeout = */ false);
      }
      self->map_and_send(cmd);
    });
  }

  [[nodiscard]] auto connect_session(std::size_t index) -> bool;

  template<typename Request>
  void map_and_send(std::shared_ptr<operations::mcbp_command<bucket, Request>> cmd)
  {
    if constexpr (operations::is_cancellable_operation_v<Request>) {
      // Confine the dispatch path of cancellable (replica fan-out) commands to
      // the command strand, so writes to session_/opaque_ here cannot race a
      // sibling-triggered cancellation arriving on an IO thread. This covers
      // both the initial dispatch and retry re-entry via schedule_for_retry.
      if (!cmd->strand_.running_in_this_thread()) {
        return asio::dispatch(cmd->strand_, [self = shared_from_this(), cmd]() {
          self->map_and_send(cmd);
        });
      }
    }
    if (cmd->is_completed()) {
      // Completed. retry_backoff.cancel() in complete() does not recall a retry completion already
      // queued with the deadline, and no deadline remains to bound another lap.
      return;
    }
    if (is_closed()) {
      return cmd->cancel(retry_reason::do_not_retry, /* is_timeout = */ false);
    }
    const auto drain_generation = deferred_drain_generation();
    std::size_t index;
    if (cmd->request.id.use_any_session()) {
      // An explicit "any node" request is not subject to routing rules of any
      // kind.
      index = next_session_index();
    } else if constexpr (operations::resolves_own_route_v<Request>) {
      auto [config, config_gen] = config_snapshot_with_generation();
      if (!config) {
        return io::retry_orchestrator::maybe_retry(
          cmd->manager_, cmd, retry_reason::node_not_available, errc::common::request_canceled);
      }
      const bool use_forward_map = cmd->should_use_forward_map(config_gen);
      cmd->record_dispatched_config_generation(config_gen);

      // A request that resolves its own route may still decline to, in which
      // case it takes the vbucket-map routing below like every other request.
      std::optional<std::size_t> self_routed;
      // Resolution happens on every lap, so a topology that changed between
      // attempts is honoured.
      if (const auto decision = cmd->request.resolve_route(*config, use_forward_map);
          decision.has_value()) {
        // Keep the request's partition in step with the latest resolution on
        // every path, not only the one that dispatches.
        cmd->request.partition = decision->partition;
        if (decision->ec) {
          // Terminal, so the completion is invoked directly: the retry
          // orchestrator consults the request's retry strategy first, and a
          // strategy that retries do_not_retry would loop a condition that
          // cannot resolve itself.
          return cmd->invoke_handler(decision->ec);
        }
        if (!decision->server_index.has_value()) {
          CB_LOG_TRACE(R"([{}] unable to map key="{}" to the node, id={}, partition={}, rev={})",
                       log_prefix(),
                       logger::document(cmd->request.id),
                       cmd->id(),
                       decision->partition,
                       // The snapshot's own revision, not config_rev(): that
                       // reads config_ again and can name a configuration this
                       // decision was not taken against.
                       config->rev_str());
          return io::retry_orchestrator::maybe_retry(
            cmd->manager_, cmd, retry_reason::node_not_available, errc::common::request_canceled);
        }
        self_routed = decision->server_index;
      }
      if (self_routed.has_value()) {
        index = self_routed.value();
      } else {
        auto [partition, server] =
          use_forward_map
            ? config->map_key_with_forward(cmd->request.id.key(), cmd->request.id.node_index())
            : config->map_key(cmd->request.id.key(), cmd->request.id.node_index());
        if (!server.has_value()) {
          CB_LOG_TRACE(R"([{}] unable to map key="{}" to the node, id={}, partition={}, rev={})",
                       log_prefix(),
                       logger::document(cmd->request.id),
                       cmd->id(),
                       partition,
                       config->rev_str());
          return io::retry_orchestrator::maybe_retry(
            cmd->manager_, cmd, retry_reason::node_not_available, errc::common::request_canceled);
        }
        cmd->request.partition = partition;
        index = server.value();
      }
    } else {
      auto [partition, server] = map_id_for_dispatch(
        cmd->request.id, cmd->dispatched_config_generation_, cmd->refused_config_generation_);
      if (!server.has_value()) {
        CB_LOG_TRACE(R"([{}] unable to map key="{}" to the node, id={}, partition={}, rev={})",
                     log_prefix(),
                     logger::document(cmd->request.id),
                     cmd->id(),
                     partition,
                     config_rev());
        return io::retry_orchestrator::maybe_retry(
          cmd->manager_, cmd, retry_reason::node_not_available, errc::common::request_canceled);
      }
      cmd->request.partition = partition;
      index = server.value();
    }
    auto session = find_session_by_index(index);
    if (!session || !session->has_config()) {
      CB_LOG_TRACE(
        R"([{}] defer operation id="{}", key="{}", partition={}, index={}, session={}, address="{}", has_config={}, rev={})",
        log_prefix(),
        cmd->id(),
        logger::document(cmd->request.id),
        cmd->request.partition,
        index,
        session.has_value(),
        logger::system_data(session.has_value() ? session->bootstrap_address() : ""),
        session.has_value() && session->has_config(),
        config_rev());
      if (!session && !connect_session(index)) {
        // No bootstrap was started for this node, and only a bootstrap
        // completion or a bucket close drains the deferred queue. Deferring
        // the command here would leave it waiting for its deadline, so retry
        // instead: that re-routes against the current configuration.
        return io::retry_orchestrator::maybe_retry(
          cmd->manager_, cmd, retry_reason::node_not_available, errc::common::request_canceled);
      }
      return defer_command(drain_generation, [self = shared_from_this(), cmd](std::error_code ec) {
        if (ec == errc::common::request_canceled) {
          return cmd->cancel(retry_reason::do_not_retry, /* is_timeout = */ false);
        }
        self->map_and_send(cmd);
      });
    }
    if (session->is_stopped()) {
      CB_LOG_TRACE(
        R"([{}] the session has been found for idx={}, but it is stopped, retrying id={}, key="{}", partition={}, session={}, address="{}", rev={})",
        log_prefix(),
        index,
        cmd->id(),
        logger::document(cmd->request.id),
        cmd->request.partition,
        session->id(),
        logger::system_data(session->bootstrap_address()),
        config_rev());
      return io::retry_orchestrator::maybe_retry(
        cmd->manager_, cmd, retry_reason::node_not_available, errc::common::request_canceled);
    }
    CB_LOG_TRACE(
      R"({} send operation id="{}", key="{}", partition={}, index={}, address="{}", rev={})",
      session->log_prefix(),
      cmd->id(),
      logger::document(cmd->request.id),
      cmd->request.partition,
      index,
      logger::system_data(session->bootstrap_address()),
      config_rev());
    cmd->send_to(session.value());
  }

  template<typename Request>
  void schedule_for_retry(std::shared_ptr<operations::mcbp_command<bucket, Request>> cmd,
                          std::chrono::milliseconds duration)
  {
    if (cmd->is_completed()) {
      // Completed; arming the backoff would start a lap that no deadline bounds.
      return;
    }
    if (is_closed()) {
      return cmd->cancel(retry_reason::do_not_retry, /* is_timeout = */ false);
    }
    cmd->retry_backoff.schedule(duration,
                                [self = shared_from_this(), cmd](std::error_code ec) mutable {
                                  if (ec == asio::error::operation_aborted) {
                                    return;
                                  }
                                  self->map_and_send(cmd);
                                });
  }

  void fetch_config();
  void on_config_push_router(io::config_push_handler router);
  void handle_config_push(std::optional<topology::configuration::revision_id> revision);
  void update_config(topology::configuration config) override;
  void update_credentials(cluster_credentials credentials);
  void bootstrap(utils::movable_function<void(std::error_code, topology::configuration)>&& handler);
  void rebootstrap(const origin::node_list& seeds);
  void with_configuration(
    utils::movable_function<void(std::error_code, std::shared_ptr<topology::configuration>)>&&
      handler);

  void on_configuration_update(std::shared_ptr<config_listener> handler);
  void close();
  void close(utils::movable_function<void()> on_stopped);
  void export_diag_info(diag::diagnostics_result& res) const;
  void ping(const std::shared_ptr<diag::ping_collector>& collector,
            std::optional<std::chrono::milliseconds> timeout);
  // Runs the command instead of deferring it when the deferred queue was drained after
  // drain_generation was read from deferred_drain_generation(), and with request_canceled when the
  // bucket is closed.
  void defer_command(std::uint64_t drain_generation,
                     utils::movable_function<void(std::error_code)> command);
  [[nodiscard]] auto deferred_drain_generation() const -> std::uint64_t;
  void for_each_session(utils::movable_function<void(io::mcbp_session&)> handler);

  [[nodiscard]] auto name() const -> const std::string&;
  [[nodiscard]] auto log_prefix() const -> const std::string&;
  [[nodiscard]] auto tracer() const -> std::shared_ptr<tracing::tracer_wrapper>;
  [[nodiscard]] auto meter() const -> std::shared_ptr<metrics::meter_wrapper>;
  [[nodiscard]] auto orphan_reporter() const -> std::shared_ptr<orphan_reporter>;
  [[nodiscard]] auto app_telemetry_meter() const -> std::shared_ptr<app_telemetry_meter>;
  // Null when periodic statistics are disabled.
  [[nodiscard]] auto stats_collector() const -> stats::periodic_stats_collector*
  {
    return stats_collector_.get();
  }
  [[nodiscard]] auto default_retry_strategy() const -> std::shared_ptr<couchbase::retry_strategy>;
  [[nodiscard]] auto is_closed() const -> bool;
  [[nodiscard]] auto is_configured() const -> bool;

  [[nodiscard]] auto unit_test_api() -> bucket_unit_test_api;

  auto direct_dispatch(std::shared_ptr<mcbp::queue_request> req) -> std::error_code;
  auto direct_re_queue(const std::shared_ptr<mcbp::queue_request>& req, bool is_retry)
    -> std::error_code;

  // Deadlines of this bucket's pending KV commands. A pending command holds the bucket, and the
  // queue holds the command, so a pending command keeps the bucket alive until it expires,
  // completes, or close() answers it.
  [[nodiscard]] auto deadlines() -> io::deadline_queue&;

private:
  [[nodiscard]] auto default_timeout() const -> std::chrono::milliseconds;
  [[nodiscard]] auto next_session_index() -> std::size_t;
  [[nodiscard]] auto find_session_by_index(std::size_t index) const
    -> std::optional<io::mcbp_session>;
  [[nodiscard]] auto map_id(const document_id& id)
    -> std::pair<std::uint16_t, std::optional<std::size_t>>;
  [[nodiscard]] auto map_id_for_dispatch(const document_id& id,
                                         std::uint32_t& dispatched_generation,
                                         std::uint32_t& refused_generation)
    -> std::pair<std::uint16_t, std::optional<std::size_t>>;
  [[nodiscard]] auto config_rev() const -> std::string;
  [[nodiscard]] auto config_snapshot() const -> std::shared_ptr<topology::configuration>;
  [[nodiscard]] auto config_snapshot_with_generation() const
    -> std::pair<std::shared_ptr<topology::configuration>, std::uint32_t>;

  asio::io_context& ctx_;
  const std::shared_ptr<stats::periodic_stats_collector> stats_collector_;
  std::shared_ptr<bucket_impl> impl_;
  std::shared_ptr<io::deadline_queue> deadlines_;
};
} // namespace couchbase::core
