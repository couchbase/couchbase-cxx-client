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

#include <couchbase/build_config.hxx>

#include "core/cluster.hxx"

#include "analytics.hxx"
#include "conversational_query.hxx"
#include "core/agent_group.hxx"
#include "core/agent_group_config.hxx"
#include "core/cluster_options.hxx"
#include "core/core_sdk_shim.hxx"
#include "core/io/ip_protocol.hxx"
#include "core/io/streams.hxx"
#include "core/logger/logger.hxx"
#include "core/origin.hxx"
#include "core/tls_verify_mode.hxx"
#include "core/tracing/constants.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/transactions.hxx"
#include "core/utils/connection_string.hxx"
#include "core/utils/movable_function.hxx"
#include "diagnostics.hxx"
#include "error.hxx"
#include "internal_search_result.hxx"
#include "observability_recorder.hxx"
#include "public_cluster.hxx"
#include "query.hxx"
#include "search.hxx"
#include "wait_until_ready.hxx"

#include <couchbase/analytics_index_manager.hxx>
#include <couchbase/analytics_options.hxx>
#include <couchbase/analytics_result.hxx>
#include <couchbase/bucket.hxx>
#include <couchbase/bucket_manager.hxx>
#include <couchbase/cluster.hxx>
#include <couchbase/cluster_options.hxx>
#include <couchbase/diagnostics_options.hxx>
#include <couchbase/diagnostics_result.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/fmt/error.hxx>
#include <couchbase/fork_event.hxx>
#include <couchbase/ip_protocol.hxx>
#include <couchbase/ping_options.hxx>
#include <couchbase/ping_result.hxx>
#include <couchbase/query_index_manager.hxx>
#include <couchbase/query_options.hxx>
#include <couchbase/query_result.hxx>
#include <couchbase/search_index_manager.hxx>
#include <couchbase/search_options.hxx>
#include <couchbase/search_request.hxx>
#include <couchbase/tls_verify_mode.hxx>
#include <couchbase/transactions.hxx>

#include <asio/execution_context.hpp>
#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>

#include <gsl/assert>

#include <atomic>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>

namespace couchbase
{
cluster::cluster(std::shared_ptr<cluster_impl> impl)
  : impl_{ std::move(impl) }
{
}

namespace core::impl
{
auto
options_to_origin(const std::string& connection_string, couchbase::cluster_options::built opts)
  -> core::origin
{
  core::cluster_credentials auth;
  auth.username = std::move(opts.username);
  auth.password = std::move(opts.password);
  auth.certificate_path = std::move(opts.certificate_path);
  auth.key_path = std::move(opts.key_path);
  auth.jwt_token = std::move(opts.jwt_token);
  auth.allowed_sasl_mechanisms = std::move(opts.allowed_sasl_mechanisms);

  core::cluster_options user_options;

  if (opts.default_retry_strategy != nullptr) {
    user_options.default_retry_strategy_ = std::move(opts.default_retry_strategy);
  }
  user_options.bootstrap_timeout = opts.timeouts.bootstrap_timeout;
  user_options.resolve_timeout = opts.timeouts.resolve_timeout;
  user_options.connect_timeout = opts.timeouts.connect_timeout;
  user_options.key_value_timeout = opts.timeouts.key_value_timeout;
  user_options.key_value_durable_timeout = opts.timeouts.key_value_durable_timeout;
  user_options.key_value_scan_timeout = opts.timeouts.key_value_scan_timeout;
  user_options.view_timeout = opts.timeouts.view_timeout;
  user_options.query_timeout = opts.timeouts.query_timeout;
  user_options.analytics_timeout = opts.timeouts.analytics_timeout;
  user_options.search_timeout = opts.timeouts.search_timeout;
  user_options.management_timeout = opts.timeouts.management_timeout;

  user_options.enable_tls = opts.security.enabled;
  if (opts.security.enabled) {
    if (opts.security.trust_certificate.has_value()) {
      user_options.trust_certificate = opts.security.trust_certificate.value();
    }
    if (opts.security.trust_certificate_value.has_value()) {
      user_options.trust_certificate_value = opts.security.trust_certificate_value.value();
    }
    switch (opts.security.tls_verify) {
      case couchbase::tls_verify_mode::none:
        user_options.tls_verify = core::tls_verify_mode::none;
        break;
      case couchbase::tls_verify_mode::peer:
        user_options.tls_verify = core::tls_verify_mode::peer;
        break;
    }
    user_options.disable_mozilla_ca_certificates = opts.security.disable_mozilla_ca_certificates;
    user_options.tls_disable_deprecated_protocols = opts.security.disable_deprecated_protocols;
    user_options.tls_disable_v1_2 = opts.security.disable_tls_v1_2;
  }

  if (opts.dns.nameserver) {
    user_options.dns_config =
      core::io::dns::dns_config(opts.dns.nameserver.value(),
                                opts.dns.port.value_or(core::io::dns::dns_config::default_port),
                                opts.dns.timeout);
  }
  user_options.enable_clustermap_notification = opts.behavior.enable_clustermap_notification;
  user_options.show_queries = opts.behavior.show_queries;
  user_options.dump_configuration = opts.behavior.dump_configuration;
  user_options.enable_mutation_tokens = opts.behavior.enable_mutation_tokens;
  user_options.enable_unordered_execution = opts.behavior.enable_unordered_execution;
  user_options.user_agent_extra = opts.behavior.user_agent_extra;
  user_options.preserve_bootstrap_nodes_order = opts.behavior.preserve_bootstrap_nodes_order;

  user_options.server_group = opts.network.server_group;
  user_options.enable_tcp_keep_alive = opts.network.enable_tcp_keep_alive;
  user_options.tcp_keep_alive_interval = opts.network.tcp_keep_alive_interval;
  user_options.config_poll_interval = opts.network.config_poll_interval;
  user_options.idle_http_connection_timeout = opts.network.idle_http_connection_timeout;
  user_options.enable_lazy_connections = opts.network.enable_lazy_connections;
  if (opts.network.max_http_connections) {
    user_options.max_http_connections = opts.network.max_http_connections.value();
  }
  user_options.network = opts.network.network;
  if (user_options.network.empty()) {
    // this is deprecated option, but use it in case main options is empty
    user_options.network = opts.behavior.network;
  }
  switch (opts.network.ip_protocol) {
    case ip_protocol::any:
      user_options.use_ip_protocol = core::io::ip_protocol::any;
      break;
    case ip_protocol::force_ipv4:
      user_options.use_ip_protocol = core::io::ip_protocol::force_ipv4;
      break;
    case ip_protocol::force_ipv6:
      user_options.use_ip_protocol = core::io::ip_protocol::force_ipv6;
      break;
  }
  user_options.server_group = opts.network.server_group;

  user_options.enable_compression = opts.compression.enabled;
  user_options.compression_min_size = opts.compression.min_size;
  user_options.compression_min_ratio = opts.compression.min_ratio;

  user_options.enable_metrics = opts.metrics.enabled;
  if (opts.metrics.enabled) {
    user_options.meter = opts.metrics.meter;
    user_options.metrics_options.emit_interval = opts.metrics.emit_interval;
  }

  user_options.enable_tracing = opts.tracing.enabled;
  if (opts.tracing.enabled) {
    user_options.tracer = opts.tracing.tracer;

    user_options.tracing_options.threshold_emit_interval = opts.tracing.threshold_emit_interval;
    user_options.tracing_options.threshold_sample_size = opts.tracing.threshold_sample_size;
    user_options.tracing_options.key_value_threshold = opts.tracing.key_value_threshold;
    user_options.tracing_options.query_threshold = opts.tracing.query_threshold;
    user_options.tracing_options.view_threshold = opts.tracing.view_threshold;
    user_options.tracing_options.search_threshold = opts.tracing.search_threshold;
    user_options.tracing_options.analytics_threshold = opts.tracing.analytics_threshold;
    user_options.tracing_options.management_threshold = opts.tracing.management_threshold;
    user_options.tracing_options.eventing_threshold = opts.tracing.eventing_threshold;
  }

  user_options.enable_orphan_reporting = opts.orphan_reporting.enabled;
  user_options.orphan_options.emit_interval =
    opts.orphan_reporting.emit_interval.value_or(opts.tracing.orphaned_emit_interval);
  user_options.orphan_options.sample_size =
    opts.orphan_reporting.sample_size.value_or(opts.tracing.orphaned_sample_size);

  user_options.transactions = opts.transactions;

  user_options.enable_app_telemetry = opts.application_telemetry.enabled;
  if (opts.application_telemetry.enabled) {
    user_options.app_telemetry_endpoint = opts.application_telemetry.endpoint;
    user_options.app_telemetry_ping_interval = opts.application_telemetry.ping_interval;
    user_options.app_telemetry_ping_timeout = opts.application_telemetry.ping_timeout;
    user_options.app_telemetry_backoff_interval = opts.application_telemetry.backoff_interval;
  }

  // connection string might override some user options
  return { auth, core::utils::parse_connection_string(connection_string, user_options) };
}
} // namespace core::impl

namespace
{
constexpr auto
fork_event_to_asio(fork_event event) -> asio::execution_context::fork_event
{
  switch (event) {
    case fork_event::parent:
      return asio::execution_context::fork_parent;
    case fork_event::child:
      return asio::execution_context::fork_child;
    case fork_event::prepare:
      return asio::execution_context::fork_prepare;
  }
  return asio::execution_context::fork_prepare;
}

} // namespace

class cluster_impl : public std::enable_shared_from_this<cluster_impl>
{
public:
  cluster_impl(std::string connection_string, const cluster_options& options)
    : connection_string_{ std::move(connection_string) }
    , options_{ options.build() }
  {
  }

  cluster_impl(std::string connection_string, cluster_options::built options)
    : connection_string_{ std::move(connection_string) }
    , options_{ std::move(options) }
  {
  }

  cluster_impl(const cluster_impl&) = delete;
  cluster_impl(cluster_impl&&) = delete;
  auto operator=(const cluster_impl&) = delete;
  auto operator=(cluster_impl&&) = delete;

  [[nodiscard]] auto connection_string() const -> const std::string&
  {
    return connection_string_;
  }

  [[nodiscard]] auto options() const -> const cluster_options::built&
  {
    return options_;
  }

  ~cluster_impl()
  {
    // do_close() waits on core_.close(), which posts teardown onto io_. Destroying cluster_impl on
    // io_thread_ deadlocks io_thread_ against do_close().
    Expects(std::this_thread::get_id() != io_thread_.get_id());

    std::promise<void> barrier;
    auto future = barrier.get_future();

    // Spawn new thread to avoid joining IO thread from the same thread
    // We cannot use close() method here, as it is capturing self as a shared
    // pointer to extend lifetime for the user's callback. Here the reference
    // counter has reached zero already, so we can only capture `*this`.
    std::thread([this, barrier = std::move(barrier)]() mutable {
      do_close();
      barrier.set_value();
    }).detach();

    future.get();
  }

  static auto do_close_on_open(std::shared_ptr<cluster_impl>&& impl,
                               cluster_connect_handler&& handler,
                               std::error_code ec)
  {
    auto& io_context = impl->core_.io_context();
    asio::post(io_context, [ec, impl = std::move(impl), handler = std::move(handler)]() mutable {
      std::thread([ec, impl = std::move(impl), handler = std::move(handler)]() mutable {
        {
          auto tmp = std::move(impl);
          auto barrier = std::make_shared<std::promise<void>>();
          auto future = barrier->get_future();
          tmp->close([barrier] {
            barrier->set_value();
          });
          future.get();
        }
        handler(ec, {});
      }).detach();
    });
  }

  void open(cluster_connect_handler&& handler)
  {
    core_.open(
      core::impl::options_to_origin(connection_string_, options_),
      [impl = shared_from_this(), handler = std::move(handler)](std::error_code ec) mutable {
        if (ec) {
          return do_close_on_open(std::move(impl), std::move(handler), ec);
        }
        auto core = impl->core_;
        auto txns_options = impl->core_.origin().second.options().transactions;
        return core::transactions::transactions::create(
          std::move(core),
          txns_options,
          [impl = std::move(impl), handler = std::move(handler)](auto ec, auto txns) mutable {
            if (ec) {
              // Transactions need to open meta bucket, and this handler might be
              // called in the context of bootstrapping MCBP connection.
              // In case of error, we should be sure that the handler is scheduled
              // for execution after it returns from bootstrap, so that connection
              // will have chance to cleanup, and also we have to spawn separate
              // thread to actually deallocate the half-baked connection and stop
              // IO thread.
              return do_close_on_open(std::move(impl), std::move(handler), ec);
            }
            impl->transactions_ = std::move(txns);
            handler(ec, couchbase::cluster(std::move(impl)));
          });
      });
  }

  // The open notify_fork(child) starts and does not wait for. Requests issued meanwhile wait in the
  // core for the bootstrap. A failed open leaves the core closed, so they then get cluster_closed.
  //
  // The handler captures `this`. It runs inline when open() fails or succeeds without I/O, and
  // otherwise on the IO thread before do_close() joins it: do_close() closes the core first, which
  // completes a pending open.
  void reopen()
  {
    opened_future_ = opened_.get_future().share();
    core_.open(core::impl::options_to_origin(connection_string_, options_),
               [this](std::error_code ec) {
                 if (ec) {
                   CB_LOG_ERROR("Unable to reconnect instance after fork: {}", ec.message());
                 }
                 opened_.set_value();
               });
    // Created now, not after the bootstrap, so transactions() never sees it unset and nothing
    // writes it from the IO thread. The requests its cleanup issues wait in the core for the
    // bootstrap.
    transactions_ =
      std::make_shared<core::transactions::transactions>(core_, options_.transactions);
  }

  void query(std::string statement, query_options::built options, query_handler&& handler) const
  {
    auto obs_rec = create_observability_recorder(
      core::tracing::operation::query, core::service_type::query, options.parent_span);
    obs_rec->with_query_statement(statement, options);

    auto request = core::impl::build_query_request(
      std::move(statement), {}, std::move(options), obs_rec->operation_span());

    return core_.execute(
      std::move(request), [obs_rec = std::move(obs_rec), handler = std::move(handler)](auto resp) {
        obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
        return handler(core::impl::make_error(resp.ctx), core::impl::build_result(resp));
      });
  }

  void query_stream(std::string statement,
                    query_options::built options,
                    query_stream_handler&& handler) const
  {
    // Instrument the streaming operation exactly like the buffered query(): build the recorder,
    // thread its operation span into the request as parent_span, and hand the recorder to the
    // stream so it finishes (latency metric + span end) at the terminal.
    auto obs_rec = create_observability_recorder(
      core::tracing::operation::query, core::service_type::query, options.parent_span);
    obs_rec->with_query_statement(statement, options);
    auto request = core::impl::build_query_request(
      std::move(statement), {}, std::move(options), obs_rec->operation_span());
    core::impl::dispatch_query_stream(
      core_, std::move(request), std::move(obs_rec), std::move(handler));
  }

  void analytics_query(std::string statement,
                       analytics_options::built options,
                       analytics_handler&& handler) const
  {
    auto obs_rec = create_observability_recorder(
      core::tracing::operation::analytics, core::service_type::analytics, options.parent_span);
    obs_rec->with_query_statement(statement, options);

    auto request = core::impl::build_analytics_request(
      std::move(statement), std::move(options), {}, {}, obs_rec->operation_span());

    return core_.execute(
      std::move(request), [obs_rec = std::move(obs_rec), handler = std::move(handler)](auto resp) {
        obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
        return handler(core::impl::make_error(resp.ctx), core::impl::build_result(resp));
      });
  }

  void analytics_query_stream(std::string statement,
                              analytics_options::built options,
                              analytics_stream_handler&& handler) const
  {
    // Instrument the streaming operation exactly like the buffered analytics_query() (see
    // query_stream above for the recorder lifetime).
    auto obs_rec = create_observability_recorder(
      core::tracing::operation::analytics, core::service_type::analytics, options.parent_span);
    obs_rec->with_query_statement(statement, options);
    auto request = core::impl::build_analytics_request(
      std::move(statement), std::move(options), {}, {}, obs_rec->operation_span());
    core::impl::dispatch_analytics_stream(
      core_, std::move(request), std::move(obs_rec), std::move(handler));
  }

  void ping(const ping_options::built& options, ping_handler&& handler) const
  {
    auto obs_rec = create_observability_recorder(
      core::tracing::operation::ping, std::nullopt, options.parent_span);
#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
    if (core_.is_protostellar()) {
      // couchbase2 is a thin gRPC client with no per-service sessions to actively probe, and RFC 77
      // defines no ping semantics for it. Mirror Java/Go/.NET, which surface ping as
      // feature_not_available on this protocol, rather than returning a misleading empty report.
      obs_rec->finish(errc::common::feature_not_available);
      return handler(error{ errc::common::feature_not_available,
                            "ping is not supported over the couchbase2 protocol" },
                     {});
    }
#endif
    return core_.ping(
      options.report_id,
      {},
      core::impl::to_core_service_types(options.service_types),
      options.timeout,
      [obs_rec = std::move(obs_rec), handler = std::move(handler)](const auto& resp) mutable {
        obs_rec->finish({});
        return handler({}, core::impl::build_result(resp));
      });
  };

  void diagnostics(const diagnostics_options::built& options, diagnostics_handler&& handler) const
  {
    auto obs_rec = create_observability_recorder(
      core::tracing::operation::diagnostics, std::nullopt, options.parent_span);
#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
    if (core_.is_protostellar()) {
      // No per-service sessions exist to report on over couchbase2, and the RFC 77 Diagnostics
      // section is empty. Mirror Java/Go/.NET (feature_not_available) instead of an empty report.
      obs_rec->finish(errc::common::feature_not_available);
      return handler(error{ errc::common::feature_not_available,
                            "diagnostics is not supported over the couchbase2 protocol" },
                     {});
    }
#endif
    return core_.diagnostics(
      options.report_id,
      [obs_rec = std::move(obs_rec), handler = std::move(handler)](const auto& resp) mutable {
        obs_rec->finish({});
        return handler({}, core::impl::build_result(resp));
      });
  }

  void wait_until_ready(std::chrono::milliseconds timeout,
                        const wait_until_ready_options::built& options,
                        wait_until_ready_handler&& handler) const
  {
    return core::impl::wait_until_ready(core_,
                                        std::nullopt,
                                        timeout,
                                        options.desired_state,
                                        core::impl::to_core_service_types(options.service_types),
                                        std::move(handler));
  }

  void search(std::string index_name,
              couchbase::search_request request,
              const search_options::built& options,
              search_handler&& handler) const
  {
    auto obs_rec = create_observability_recorder(
      core::tracing::operation::search, core::service_type::search, options.parent_span);

    auto core_req = core::impl::build_search_request(
      std::move(index_name), std::move(request), options, {}, {}, obs_rec->operation_span());
    return core_.execute(
      std::move(core_req),
      [obs_rec = std::move(obs_rec), handler = std::move(handler)](const auto& resp) mutable {
        obs_rec->finish(resp.ctx.retry_attempts, resp.ctx.ec);
        return handler(core::impl::make_error(resp.ctx),
                       search_result{ internal_search_result{ resp } });
      });
  }

  auto set_authenticator(const core::cluster_credentials& auth) const -> error
  {
    auto e = core_.update_credentials(auth);
    if (e.ec) {
      return core::impl::make_error(e);
    }
    return {};
  }

  void notify_fork(fork_event event)
  {
    // asio requires notify_fork() to run with no thread inside io_context::run():
    //
    //   "This function must not be called while any other execution_context
    //    function, or any function on an I/O object associated with the
    //    execution_context, is being called in another thread."
    //                                       -- asio/execution_context.hpp
    //
    // That is not a formality for fork_child: epoll_reactor::notify_fork() closes
    // and recreates epoll_fd_, timer_fd_ and the interrupter, then rewrites every
    // descriptor registration. Running it against a live reactor makes the IO
    // thread epoll_wait() on a descriptor another thread is closing, and then
    // dereference whatever epoll reports as a descriptor_state.
    //
    // So the fixup goes in the window where the IO thread is not running: after
    // the join in fork_prepare, and before the restart that starts the new one.
    //
    // Waits for a do_close() in progress, which needs the IO thread that prepare stops. The
    // contract in cluster.hxx leaves no close running at fork(), so the child can take it too.
    const std::scoped_lock lock(fork_mutex_);
    if (event == fork_event::prepare) {
      // Quiesce the transactions cleanup threads BEFORE stopping the io_context.
      // transactions_cleanup::stop() joins workers that may be blocking on a KV
      // operation, and only the IO thread can complete those -- so stopping the
      // io_context first can leave that join waiting forever.
      if (transactions_) {
        transactions_->notify_fork(event);
      }
      io_.stop();
      // Guarded like do_close() below, and for the same reason: close() already
      // stopped the io_context and joined this thread, so a notify_fork(prepare)
      // afterwards has nothing left to join -- and join() on a thread that is not
      // joinable throws std::system_error, out of a void public API.
      if (io_thread_.joinable()) {
        io_thread_.join();
      }
    }

    // Our own IO thread is gone at this point, checkable in program order
    // rather than only by a sanitizer: fork_prepare has just joined it, and
    // fork_child/fork_parent inherit an already-joined one, because prepare runs
    // before fork() and only the forking thread survives into the child. If a
    // later change moves the restart back above this line, this fires
    // immediately instead of turning into an intermittent use-after-free.
    //
    // The transactions cleanup threads were stopped above, before io_.stop(), so
    // by here the only threads this cluster owned are gone.
    Expects(!io_thread_.joinable());

    fork_prepared_ = false;
    if (event == fork_event::prepare) {
      try {
        io_.notify_fork(fork_event_to_asio(event));
      } catch (...) {
        // Undo everything this prepare did, then report. The fork must not go ahead, but the
        // cluster stays usable and destructible.
        //
        // The io_context comes back first: restarting cleanup spawns workers that issue KV
        // operations, and only the IO thread completes those. Restoring cleanup matters as
        // much as restoring the thread -- it was stopped above, and leaving it stopped
        // would silently disable lost-attempts cleanup for the rest of the process while
        // this function claimed the cluster was fine.
        //
        // Note for the caller: do not try to compensate by calling notify_fork(parent)
        // after this throws. Prepare has already been undone here, and that call would
        // find a restarted IO thread and trip the precondition above.
        io_.restart();
        io_thread_ = std::thread{ [&io = io_] {
          io.run();
        } };
        if (transactions_) {
          transactions_->notify_fork(fork_event::parent);
        }
        throw;
      }
      fork_prepared_ = true;
    } else if (event == fork_event::parent) {
      io_.restart();
      try {
        io_.notify_fork(fork_event_to_asio(event));
      } catch (...) {
        // A service's notify_fork() threw. The io_context is unusable after that (asio says
        // to destroy it), but destruction itself needs a runner: do_close()
        // waits on a completion only the IO thread can deliver, so returning
        // from here stopped and threadless would hang ~cluster_impl instead of
        // surfacing the failure.
        io_thread_ = std::thread{ [&io = io_] {
          io.run();
        } };
        throw;
      }
      io_thread_ = std::thread{ [&io = io_] {
        io.run();
      } };
    } else {
      // The sockets of this io_context share open file descriptions with the parent, and their
      // pending reads, writes and timers belong to the parent's sessions. The child detaches every
      // registered stream and socket, then runs the inherited core's teardown to completion. The
      // teardown cannot reach the parent's connections through them.
      //
      // close() comes before the fixup. It sets stopped_, so if the fixup throws, ~cluster_impl
      // still completes without a runner.
      std::promise<void> closed;
      auto closed_future = closed.get_future();
      core_.close([closed = std::move(closed)]() mutable {
        closed.set_value();
      });
      // The fixup gives the child its own reactor, and on kqueue it is the only code that repairs
      // kqueue_fd_. It must come before the detach: releasing a socket removes it from the
      // reactor, and until the fixup that reactor is the parent's.
      io_.notify_fork(fork_event_to_asio(event));
      core::io::detach_inherited_sockets(io_);
      io_.restart();
      io_thread_ = std::thread{ [&io = io_] {
        io.run();
      } };
      closed_future.get();
      // Stop the inherited io_context before joining so unrelated inherited timers cannot delay
      // child notification, join the teardown IO thread, and stop any resolver thread started
      // during teardown so a surviving pre-fork handle leaves no threads behind across another
      // fork().
      io_.stop();
      if (io_thread_.joinable()) {
        io_thread_.join();
      }
      notify_io_fork_during_close(asio::execution_context::fork_prepare);
    }

    // prepare was handled above, before the io_context was stopped. The child does
    // not restart cleanup on this impl: it is about to be replaced, and the
    // replacement starts its own.
    if (event == fork_event::parent && transactions_) {
      transactions_->notify_fork(event);
    }
  }

  void close(core::utils::movable_function<void()> handler)
  {
    // Spawn new thread to avoid joining IO thread from the same thread
    std::thread([self = shared_from_this(), handler = std::move(handler)]() mutable {
      self->do_close();
      // Drop the reference before signalling completion, not after. handler() is what releases
      // the caller's wait, so anything this thread still owns afterwards outlives that wait. When
      // this is the last reference, releasing it later means ~cluster_impl -- which starts another
      // thread and joins the IO thread -- runs unsynchronised with the caller, and a caller that
      // returns from main() leaves those threads running while static destructors tear down the
      // gRPC and abseil singletons underneath them.
      self.reset();
      handler();
    }).detach();
  }

  [[nodiscard]] auto core() const -> const core::cluster&
  {
    return core_;
  }

  [[nodiscard]] auto core_transactions() const
    -> const std::shared_ptr<core::transactions::transactions>&
  {
    return transactions_;
  }

  [[nodiscard]] auto transactions() const -> std::shared_ptr<transactions::transactions>
  {
    return std::make_shared<transactions::transactions>(transactions_);
  }

  static auto wrap(std::shared_ptr<cluster_impl> impl) -> couchbase::cluster
  {
    return couchbase::cluster{ std::move(impl) };
  }

  [[nodiscard]] static auto use_count(const couchbase::cluster& c) -> long
  {
    return c.impl_.use_count();
  }

private:
  void do_close()
  {
    const std::scoped_lock lock(fork_mutex_);
    const bool prepared = fork_prepared_;
    if (prepared) {
      // prepare stopped the IO thread, and the waits below need one. The guard keeps run() going
      // until io_.stop().
      Expects(!io_thread_.joinable());
      // The resolver's work thread must run during the close and must not survive into fork().
      notify_io_fork_during_close(asio::execution_context::fork_parent);
      io_.restart();
      io_thread_ = std::thread{ [&io = io_, work = asio::make_work_guard(io_)] {
        io.run();
      } };
    }
    if (opened_future_.valid() &&
        opened_future_.wait_for(std::chrono::seconds::zero()) != std::future_status::ready) {
      // Closing the core fails the pending bootstrap and releases the requests the transactions
      // cleanup holds, so neither wait below runs to bootstrap_timeout. The second core_.close()
      // further down finds the core stopped and returns at once.
      std::promise<void> core_stopped;
      auto f = core_stopped.get_future();
      core_.close([core_stopped = std::move(core_stopped)]() mutable {
        core_stopped.set_value();
      });
      f.get();
      opened_future_.wait();
    }
    if (auto txns = std::move(transactions_); txns != nullptr) {
      // blocks until cleanup is finished
      txns->close();
    }
    std::promise<void> core_stopped;
    auto f = core_stopped.get_future();
    core_.close([core_stopped = std::move(core_stopped)]() mutable {
      core_stopped.set_value();
    });
    f.get();
    io_.stop();
    if (io_thread_.joinable()) {
      io_thread_.join();
    }
    // Stop asio's resolver work thread so a closed cluster whose cluster_impl is still held by
    // another handle leaves no live thread behind across a subsequent fork().
    notify_io_fork_during_close(asio::execution_context::fork_prepare);
  }

  // do_close() runs on a detached thread, where an exception terminates.
  void notify_io_fork_during_close(asio::execution_context::fork_event event) noexcept
  {
    // Only these two events are passed here.
    const auto* event_name =
      event == asio::execution_context::fork_parent ? "fork_parent" : "fork_prepare";
    try {
      io_.notify_fork(event);
    } catch (const std::exception& e) {
      CB_LOG_WARNING("Unable to notify io_context of {} during close: {}", event_name, e.what());
    } catch (...) {
      CB_LOG_WARNING("Unable to notify io_context of {} during close", event_name);
    }
  }

  [[nodiscard]] auto create_observability_recorder(
    const std::string& operation_name,
    const std::optional<core::service_type> service,
    const std::shared_ptr<tracing::request_span>& parent_span) const
    -> std::unique_ptr<core::impl::observability_recorder>
  {
    auto rec = core::impl::observability_recorder::create(
      operation_name, parent_span, core_.tracer(), core_.meter());
    if (service.has_value()) {
      rec->with_service(core::tracing::service_name_for_http_service(service.value()));
    }
    return rec;
  }

  std::string connection_string_;
  cluster_options::built options_;
  // One I/O thread drives io_, while external caller threads post work onto it.
  asio::io_context io_{ 1 };
  core::cluster core_{ io_ };
  std::shared_ptr<couchbase::core::transactions::transactions> transactions_{ nullptr };
  // Set by reopen(); fulfilled once its open has finished, either way. do_close() reads it.
  std::promise<void> opened_{};
  std::shared_future<void> opened_future_{};
  // Serialises notify_fork() and do_close().
  std::mutex fork_mutex_{};
  // Set between a successful notify_fork(prepare) and the next notify_fork().
  bool fork_prepared_{ false };
  std::thread io_thread_{ [&io = io_] {
    io.run();
  } };
};

/*
 * This function exists only for usage in the unit tests, and might be removed at any moment.
 * Avoid using it unless it is absolutely necessary.
 */
auto
extract_core_cluster(const couchbase::cluster& cluster) -> const core::cluster&
{
  static_assert(
    alignof(couchbase::cluster) == alignof(std::shared_ptr<cluster_impl>),
    "expected alignment of couchbase::cluster and std::shared_ptr<cluster_impl> to match");
  static_assert(sizeof(couchbase::cluster) == sizeof(std::shared_ptr<cluster_impl>),
                "expected size of couchbase::cluster and std::shared_ptr<cluster_impl> to match");
  return reinterpret_cast<const std::shared_ptr<cluster_impl>*>(&cluster)->get()->core();
}

/*
 * This function exists only for usage in the unit tests, and might be removed at any moment.
 * Avoid using it unless it is absolutely necessary.
 *
 * A cluster that is never opened: no bootstrap, so its operations wait for an open that never
 * comes.
 */
auto
make_unopened_cluster(std::string connection_string) -> couchbase::cluster
{
  return cluster_impl::wrap(std::make_shared<cluster_impl>(
    std::move(connection_string), cluster_options{ password_authenticator{ "", "" } }));
}

/*
 * This function exists only for usage in the unit tests, and might be removed at any moment.
 * Avoid using it unless it is absolutely necessary.
 */
auto
extract_core_transactions(const couchbase::cluster& cluster)
  -> const std::shared_ptr<core::transactions::transactions>&
{
  return reinterpret_cast<const std::shared_ptr<cluster_impl>*>(&cluster)
    ->get()
    ->core_transactions();
}

/*
 * This function exists only for usage in the unit tests, and might be removed at any moment.
 * Avoid using it unless it is absolutely necessary.
 */
auto
cluster_impl_use_count(const couchbase::cluster& cluster) -> long
{
  return cluster_impl::use_count(cluster);
}

/*
 * This function exists only for usage in the unit tests, and might be removed at any moment.
 * Avoid using it unless it is absolutely necessary.
 *
 * Starts cluster_impl::open() and drops this function's local shared_ptr. An asynchronous
 * completion waits for that drop before invoking handler, so handler sees only open()'s own
 * references.
 */
void
open_cluster_direct(std::string connection_string,
                    const cluster_options& options,
                    cluster_connect_handler&& handler)
{
  const auto caller_thread = std::this_thread::get_id();
  auto caller_released = std::make_shared<std::atomic_bool>(false);
  {
    auto impl = std::make_shared<cluster_impl>(std::move(connection_string), options);
    impl->open(
      [caller_thread, caller_released, handler = std::move(handler)](error err, cluster c) mutable {
        if (std::this_thread::get_id() != caller_thread) {
          while (!caller_released->load(std::memory_order_acquire)) {
            std::this_thread::yield();
          }
        }
        handler(std::move(err), std::move(c));
      });
  }
  caller_released->store(true, std::memory_order_release);
}

void
cluster::query(std::string statement, const query_options& options, query_handler&& handler) const
{
  return impl_->query(std::move(statement), options.build(), std::move(handler));
}

auto
cluster::query(std::string statement, const query_options& options) const
  -> std::future<std::pair<error, query_result>>
{
  auto barrier = std::make_shared<std::promise<std::pair<error, query_result>>>();
  auto future = barrier->get_future();
  query(std::move(statement), options, [barrier](auto err, auto result) {
    barrier->set_value({ std::move(err), std::move(result) });
  });
  return future;
}

void
cluster::query_stream(std::string statement,
                      const query_options& options,
                      query_stream_handler&& handler) const
{
  return impl_->query_stream(std::move(statement), options.build(), std::move(handler));
}

auto
cluster::query_stream(std::string statement, const query_options& options) const
  -> std::future<std::pair<error, query_stream_result>>
{
  auto barrier = std::make_shared<std::promise<std::pair<error, query_stream_result>>>();
  auto future = barrier->get_future();
  query_stream(std::move(statement), options, [barrier](auto err, auto result) {
    barrier->set_value({ std::move(err), std::move(result) });
  });
  return future;
}

void
cluster::analytics_query(std::string statement,
                         const analytics_options& options,
                         analytics_handler&& handler) const
{
  impl_->analytics_query(std::move(statement), options.build(), std::move(handler));
}

auto
cluster::analytics_query(std::string statement, const analytics_options& options) const
  -> std::future<std::pair<error, analytics_result>>
{
  auto barrier = std::make_shared<std::promise<std::pair<error, analytics_result>>>();
  auto future = barrier->get_future();
  analytics_query(std::move(statement), options, [barrier](auto err, auto result) {
    barrier->set_value({ std::move(err), std::move(result) });
  });
  return future;
}

void
cluster::analytics_query_stream(std::string statement,
                                const analytics_options& options,
                                analytics_stream_handler&& handler) const
{
  return impl_->analytics_query_stream(std::move(statement), options.build(), std::move(handler));
}

auto
cluster::analytics_query_stream(std::string statement, const analytics_options& options) const
  -> std::future<std::pair<error, analytics_stream_result>>
{
  auto barrier = std::make_shared<std::promise<std::pair<error, analytics_stream_result>>>();
  auto future = barrier->get_future();
  analytics_query_stream(std::move(statement), options, [barrier](auto err, auto result) {
    barrier->set_value({ std::move(err), std::move(result) });
  });
  return future;
}

void
cluster::ping(const couchbase::ping_options& options, couchbase::ping_handler&& handler) const
{
  return impl_->ping(options.build(), std::move(handler));
}

auto
cluster::ping(const couchbase::ping_options& options) const
  -> std::future<std::pair<error, ping_result>>
{
  auto barrier = std::make_shared<std::promise<std::pair<error, ping_result>>>();
  ping(options, [barrier](auto err, auto result) mutable {
    barrier->set_value({ std::move(err), std::move(result) });
  });
  return barrier->get_future();
}

void
cluster::diagnostics(const couchbase::diagnostics_options& options,
                     couchbase::diagnostics_handler&& handler) const
{
  return impl_->diagnostics(options.build(), std::move(handler));
}

auto
cluster::diagnostics(const couchbase::diagnostics_options& options) const
  -> std::future<std::pair<error, diagnostics_result>>
{
  auto barrier = std::make_shared<std::promise<std::pair<error, diagnostics_result>>>();
  diagnostics(options, [barrier](auto err, auto result) mutable {
    barrier->set_value({ std::move(err), std::move(result) });
  });
  return barrier->get_future();
}

void
cluster::wait_until_ready(std::chrono::milliseconds timeout,
                          const couchbase::wait_until_ready_options& options,
                          couchbase::wait_until_ready_handler&& handler) const
{
  return impl_->wait_until_ready(timeout, options.build(), std::move(handler));
}

auto
cluster::wait_until_ready(std::chrono::milliseconds timeout,
                          const couchbase::wait_until_ready_options& options) const
  -> std::future<error>
{
  auto barrier = std::make_shared<std::promise<error>>();
  wait_until_ready(timeout, options, [barrier](auto err) mutable {
    barrier->set_value(std::move(err));
  });
  return barrier->get_future();
}

void
cluster::search(std::string index_name,
                search_request request,
                const search_options& options,
                search_handler&& handler) const
{
  return impl_->search(
    std::move(index_name), std::move(request), options.build(), std::move(handler));
}

auto
cluster::search(std::string index_name, search_request request, const search_options& options) const
  -> std::future<std::pair<error, search_result>>
{
  auto barrier = std::make_shared<std::promise<std::pair<error, search_result>>>();
  search(
    std::move(index_name), std::move(request), options, [barrier](auto error, auto result) mutable {
      barrier->set_value(std::make_pair(std::move(error), std::move(result)));
    });
  return barrier->get_future();
}

auto
cluster::connect(const std::string& connection_string, const cluster_options& options)
  -> std::future<std::pair<error, cluster>>
{
  auto barrier = std::make_shared<std::promise<std::pair<error, cluster>>>();
  auto future = barrier->get_future();
  connect(connection_string, options, [barrier](auto err, auto c) {
    barrier->set_value({ std::move(err), std::move(c) });
  });
  return future;
}

void
cluster::connect(const std::string& connection_string,
                 const cluster_options& options,
                 cluster_connect_handler&& handler)
{
  // After connect() the process has SDK logs, has logging off by choice, or has been warned once.
  // The default logger never replaces logging an application or a wrapper chose.
  bool logging_off_by_choice{ false };
  try {
    logging_off_by_choice = core::logger::install_default_logger();
  } catch (...) { // NOLINT(bugprone-empty-catch)
    // a logger that cannot be created must not fail connect(); the warning below takes its place
  }
  // Not warn_if_logging_disabled(): that marks the process as having chosen its logging, and a
  // child forked later would then get neither a default logger nor the warning.
  if (!logging_off_by_choice) {
    core::logger::write_logging_disabled_warning(
      "couchbase-cxx-client: SDK logging is not enabled. Couchbase Support can diagnose issues "
      "more easily with SDK logs. Call couchbase::logger::initialize_console_logger() or "
      "initialize_file_logger() before cluster::connect(). See "
      "https://docs.couchbase.com/cxx-sdk/current/howtos/collecting-information-and-logging.html");
  }

  // Spawn new thread for connection to ensure that cluster_impl pointer will
  // not be deallocated in IO thread in case of error.
  std::thread([connection_string, options, handler = std::move(handler)]() {
    auto barrier = std::make_shared<std::promise<std::pair<error, cluster>>>();
    auto future = barrier->get_future();
    {
      auto impl = std::make_shared<cluster_impl>(connection_string, options);
      impl->open([barrier](auto err, auto c) {
        barrier->set_value({ std::move(err), std::move(c) });
      });
    }

    auto [err, c] = future.get();
    handler(std::move(err), std::move(c));
  }).detach();
}

auto
cluster::notify_fork(fork_event event) -> void
{
#if defined(_WIN32)
  // No fork(2) on Windows, so there is nothing to prepare for or recover from.
  // The function stays part of the API on every platform -- callers, the wrapper
  // SDKs especially, should not have to compile differently per platform -- but
  // here it does nothing. Doing the POSIX work instead would stop and restart the
  // io_context and re-bootstrap the cluster for no reason, and asio's IOCP
  // backend has no notify_fork to apply either.
  (void)event;
  return;
#else
  if (!impl_) {
    return;
  }
  impl_->notify_fork(event);
  if (event != fork_event::child) {
    return;
  }

  impl_ = std::make_shared<cluster_impl>(impl_->connection_string(), impl_->options());
  // Does not wait for the bootstrap: a cluster whose nodes do not answer would hold the child for
  // the bootstrap timeout. The child has one thread here, so nothing reads impl_ concurrently.
  impl_->reopen();
#endif
}

void
cluster::close(std::function<void()>&& handler)
{
  if (!impl_) {
    return handler();
  }
  impl_->close(std::move(handler));
}

auto
cluster::close() -> std::future<void>
{
  auto barrier = std::make_shared<std::promise<void>>();
  auto future = barrier->get_future();
  close([barrier] {
    barrier->set_value();
  });
  return future;
}

auto
cluster::set_authenticator(const password_authenticator& authenticator) -> couchbase::error
{
  core::cluster_credentials auth;
  auth.username = authenticator.username_;
  auth.password = authenticator.password_;
  if (authenticator.ldap_compatible_) {
    auth.allowed_sasl_mechanisms = { { "PLAIN" } };
  }

  return impl_->set_authenticator(auth);
}

auto
cluster::set_authenticator(const certificate_authenticator& authenticator) -> couchbase::error
{
  core::cluster_credentials auth;
  auth.certificate_path = authenticator.certificate_path_;
  auth.key_path = authenticator.key_path_;

  return impl_->set_authenticator(auth);
}

auto
cluster::set_authenticator(const jwt_authenticator& authenticator) -> error
{
  core::cluster_credentials auth;
  auth.jwt_token = authenticator.token_;

  return impl_->set_authenticator(auth);
}

auto
cluster::query_indexes() const -> query_index_manager
{
  return query_index_manager{ impl_->core() };
}

auto
cluster::analytics_indexes() const -> analytics_index_manager
{
  return analytics_index_manager{ impl_->core() };
}

auto
cluster::bucket(std::string_view bucket_name) const -> couchbase::bucket
{
  return { impl_->core(), bucket_name, impl_->options().crypto_manager };
}

auto
cluster::transactions() const -> std::shared_ptr<couchbase::transactions::transactions>
{
  return impl_->transactions();
}

auto
cluster::buckets() const -> bucket_manager
{
  return bucket_manager{ impl_->core() };
}

auto
cluster::search_indexes() const -> search_index_manager
{
  return search_index_manager{ impl_->core() };
}

auto
cluster::conversational_query() const -> couchbase::conversational_query
{
  return couchbase::conversational_query{ std::make_shared<core::impl::conversational_query_impl>(
    impl_->core(),
    core::utils::parse_connection_string(impl_->connection_string()).uses_protostellar()) };
}

namespace core
{
auto
get_core_cluster(couchbase::cluster public_api_cluster) -> core::cluster
{
  auto* impl_ptr = reinterpret_cast<std::shared_ptr<couchbase::cluster_impl>*>(&public_api_cluster);
  return (*impl_ptr)->core();
}

auto
make_agent_group(couchbase::cluster public_api_cluster) -> core::agent_group
{
  auto core_cluster = get_core_cluster(std::move(public_api_cluster));
  return { core_cluster.io_context(),
           core::agent_group_config{ core::core_sdk_shim{ core_cluster } } };
}

} // namespace core
} // namespace couchbase
