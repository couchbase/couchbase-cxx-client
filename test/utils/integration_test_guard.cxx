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

#include "integration_test_guard.hxx"

#include "core/logger/logger.hxx"
#include "core/operations/management/freeform.hxx"
#include "core/protocol/cmd_get_cluster_config.hxx"
#include "core/transactions.hxx"
#include "core/utils/connection_string.hxx"
#include "core/utils/join_strings.hxx"
#include "core/utils/json.hxx"
#include "logger.hxx"
#include "test_data.hxx"

#include <couchbase/wait_until_ready_options.hxx>

#include <spdlog/details/os.h>

#include <chrono>
#include <cmath>
#include <cstdlib>

namespace test::utils
{
static void
set_thread_name(const char* name)
{
#if defined(__APPLE__)
  ::pthread_setname_np(name);
#elif defined(__FreeBSD__)
  ::pthread_set_name_np(::pthread_self(), name);
#elif defined(__linux__)
  ::pthread_setname_np(::pthread_self(), name);
#elif defined(__NetBSD__)
  ::pthread_setname_np(::pthread_self(), "%s", name);
#else
  (void)name;
#endif
}

// Stop the io threads and join them. A constructor that throws leaves the destructor unrun, and
// destroying a joinable std::thread calls std::terminate: the process aborts instead of failing the
// test case, taking every remaining case in the binary with it.
static void
stop_io_threads(asio::io_context& io, std::vector<std::thread>& threads)
{
  io.stop();
  for (auto& thread : threads) {
    if (thread.joinable()) {
      thread.join();
    }
  }
  threads.clear();
}

static auto
spawn_io_threads(asio::io_context& io, std::size_t number_of_threads) -> std::vector<std::thread>
{
  std::vector<std::thread> threads;
  threads.reserve(number_of_threads);
  try {
    for (std::size_t i = 0; i < number_of_threads; i++) {
      threads.emplace_back([&io, i]() mutable {
        set_thread_name(fmt::format("cxx_io_{}", i).c_str());
        io.run();
      });
    }
  } catch (...) {
    // std::thread's constructor throws when the process cannot take another thread. Unwinding this
    // vector would then destroy the threads already running, which aborts for the same reason.
    stop_io_threads(io, threads);
    throw;
  }
  return threads;
}

static auto
readiness_timeout() -> std::chrono::seconds
{
  constexpr std::chrono::seconds base{ 30 };
  constexpr std::chrono::seconds max_timeout{ 180 };
  if (const auto raw = spdlog::details::os::getenv("CB_TEST_TIMEOUT_MULTIPLIER"); !raw.empty()) {
    char* end = nullptr;
    const double factor = std::strtod(raw.c_str(), &end);
    if (end != raw.c_str() && *end == '\0' && std::isfinite(factor) && factor >= 1.0) {
      const double product = std::ceil(static_cast<double>(base.count()) * factor);
      if (product >= static_cast<double>(max_timeout.count())) {
        return max_timeout;
      }
      return std::chrono::seconds{ static_cast<std::chrono::seconds::rep>(product) };
    }
  }
  if (spdlog::details::os::getenv("CB_SANITIZER") == "valgrind") {
    return max_timeout;
  }
  return base;
}

void
wait_for_bucket_kv_ready(const couchbase::core::cluster& cluster, const std::string& bucket_name)
{
  if (bucket_name.empty()) {
    return;
  }
  if (auto ec = wait_until_ready(cluster,
                                 bucket_name,
                                 readiness_timeout(),
                                 couchbase::cluster_state::online,
                                 { couchbase::core::service_type::key_value });
      ec) {
    CB_LOG_WARNING(
      "integration guard: bucket \"{}\" did not reach online state: {}", bucket_name, ec.message());
  }
}

void
wait_for_bucket_kv_ready(const couchbase::cluster& cluster, const std::string& bucket_name)
{
  if (bucket_name.empty()) {
    return;
  }
  couchbase::wait_until_ready_options options{};
  options.desired_state(couchbase::cluster_state::online);
  options.service_types({ couchbase::service_type::key_value });
  if (auto err = cluster.bucket(bucket_name).wait_until_ready(readiness_timeout(), options).get();
      err.ec()) {
    CB_LOG_WARNING("integration guard: bucket \"{}\" did not reach online state: {}",
                   bucket_name,
                   err.ec().message());
  }
}

static auto
build_origin(const test_context& ctx,
             const couchbase::core::cluster_credentials& auth,
             const couchbase::core::utils::connection_string& connstr) -> couchbase::core::origin
{
  couchbase::core::origin origin(auth, connstr);
  origin.options().dns_config = couchbase::core::io::dns::dns_config{
    ctx.dns_nameserver.value_or(couchbase::core::io::dns::dns_config::default_nameserver),
    ctx.dns_port.value_or(couchbase::core::io::dns::dns_config::default_port),
  };
  if (ctx.use_wan_development_profile) {
    origin.options().apply_profile("wan_development");
  }
  return origin;
}

integration_test_guard::integration_test_guard()
  : integration_test_guard(test_context::load_from_environment())
{
}

integration_test_guard::integration_test_guard(test_context context)
  : ctx(std::move(context))
  , io(static_cast<int>(ctx.number_of_io_threads))
  , cluster(couchbase::core::cluster(io))
{
  init_logger();
  auto connstr = couchbase::core::utils::parse_connection_string(ctx.connection_string);
  couchbase::core::cluster_credentials auth{};
  if (!ctx.certificate_path.empty()) {
    auth.certificate_path = ctx.certificate_path;
    auth.key_path = ctx.key_path;
  } else {
    auth.username = ctx.username;
    auth.password = ctx.password;
  }
  io_threads = spawn_io_threads(io, ctx.number_of_io_threads);
  try {
    origin = build_origin(ctx, auth, connstr);
    open_cluster(cluster, origin);
    wait_for_bucket_kv_ready(cluster, ctx.bucket);
  } catch (...) {
    tear_down();
    throw;
  }
}

integration_test_guard::integration_test_guard(const couchbase::core::cluster_options& opts)
  : ctx(test_context::load_from_environment())
  , io(static_cast<int>(ctx.number_of_io_threads))
  , cluster(couchbase::core::cluster(io))
{
  init_logger();
  auto auth = ctx.build_auth();
  auto connstr = couchbase::core::utils::parse_connection_string(ctx.connection_string);
  // for now, lets _only_ add a tracer or meter from the incoming options
  connstr.options.meter = opts.meter;
  connstr.options.tracer = opts.tracer;
  connstr.options.enable_mutation_tokens = opts.enable_mutation_tokens;
  origin = build_origin(ctx, auth, connstr);
  io_threads = spawn_io_threads(io, ctx.number_of_io_threads);
  try {
    open_cluster(cluster, origin);
    wait_for_bucket_kv_ready(cluster, ctx.bucket);
  } catch (...) {
    tear_down();
    throw;
  }
}

integration_test_guard::~integration_test_guard()
{
  tear_down();
}

void
integration_test_guard::tear_down()
{
  // Closing first leaves nothing for the sanitizers to report: the cluster graph is only released
  // once close() has run, and it needs the io threads to still be running to do that.
  try {
    close_cluster(cluster);
  } catch (...) {
    // A cluster that never opened has nothing to close, and on the constructor's error path the
    // exception being carried out is the one worth reporting.
  }
  stop_io_threads(io, io_threads);
}

auto
integration_test_guard::load_bucket_info(const std::string& bucket_name, bool refresh)
  -> const couchbase::core::operations::management::bucket_describe_response::bucket_info&
{
  if (info.count(bucket_name) > 0 && !refresh) {
    return info[bucket_name];
  }

  auto resp = execute(
    cluster, couchbase::core::operations::management::bucket_describe_request{ bucket_name });
  if (resp.ctx.ec == couchbase::errc::common::service_not_available) {
    open_bucket(cluster, ctx.bucket);
    resp = execute(cluster,
                   couchbase::core::operations::management::bucket_describe_request{ bucket_name });
  }
  if (resp.ctx.ec) {
    CB_LOG_CRITICAL(
      "unable to load info for bucket \"{}\": {}", bucket_name, resp.ctx.ec.message());
    throw std::system_error(resp.ctx.ec);
  }
  CB_LOG_DEBUG("Bucket Info, name=\"{}\": {}", bucket_name, resp.ctx.http_body);

  info[bucket_name] = resp.info;
  return info[bucket_name];
}

auto
integration_test_guard::load_cluster_info(bool refresh)
  -> const couchbase::core::operations::management::cluster_describe_response::cluster_info&
{
  if (cluster_info && !refresh) {
    return cluster_info.value();
  }

  auto req = couchbase::core::operations::management::cluster_describe_request{};
  auto resp = execute(cluster, req);
  if (resp.ctx.ec == couchbase::errc::common::service_not_available) {
    open_bucket(cluster, ctx.bucket);
    resp = execute(cluster, req);
  }
  if (resp.ctx.ec) {
    CB_LOG_CRITICAL("unable to load info for cluster: {}", resp.ctx.ec.message());
    throw std::system_error(resp.ctx.ec);
  }
  CB_LOG_DEBUG("Cluster Info: {}", resp.ctx.http_body);

  cluster_info.emplace(std::move(resp.info));

  return cluster_info.value();
}

auto
integration_test_guard::load_pools_info(bool refresh) -> pools_response
{
  if (pools_info && !refresh) {
    return pools_info.value();
  }

  couchbase::core::operations::management::freeform_request req{};
  req.type = couchbase::core::service_type::management;
  req.method = "GET";
  req.path = "/pools";
  auto resp = execute(cluster, req);
  if (resp.ctx.ec || resp.status != 200) {
    CB_LOG_CRITICAL("unable to load pools info for cluster: {}", resp.ctx.ec.message());
    throw std::system_error(resp.ctx.ec);
  }

  auto result = couchbase::core::utils::json::parse(resp.body);

  pools_response p_response{};
  if (auto* is_developer_preview = result.find("isDeveloperPreview");
      is_developer_preview != nullptr && is_developer_preview->is_boolean()) {
    p_response.is_developer_preview = is_developer_preview->get_boolean();
  }
  if (auto* config_profile = result.find("configProfile");
      config_profile != nullptr && config_profile->is_string()) {
    auto& config_profile_string = config_profile->get_string();
    if (config_profile_string == "serverless") {
      p_response.config_profile = server_config_profile::serverless;
    }
  }

  return p_response;
}

auto
integration_test_guard::number_of_nodes_with_service(std::string type) -> std::size_t
{
  const auto& ci = load_cluster_info();
  const auto result = std::count_if(ci.nodes.begin(), ci.nodes.end(), [type](const auto& node) {
    return std::find(node.services.begin(), node.services.end(), type) != node.services.end();
  });
  return static_cast<std::size_t>(result);
}

auto
integration_test_guard::cluster_version() -> server_version
{
  load_cluster_info();
  auto runtime_pools_info = load_pools_info();
  std::string runtime_version{};
  for (const auto& node : cluster_info->nodes) {
    if (runtime_version.empty()) {
      runtime_version = node.version;
    } else if (runtime_version != node.version) {
      /* mixed version cluster, ignore it and fall back to version from test context */
      runtime_version.clear();
      break;
    }
  }
  if (runtime_version.empty()) {
    return ctx.version;
  }
  auto parsed_version = server_version::parse(runtime_version, ctx.deployment);
  parsed_version.profile = runtime_pools_info.config_profile;
  parsed_version.developer_preview = runtime_pools_info.is_developer_preview;
  parsed_version.use_gocaves = ctx.version.use_gocaves;
  if (parsed_version.major == 0) {
    /* the build does not specify version properly */
    return ctx.version;
  }
  return parsed_version;
}

auto
integration_test_guard::server_groups() -> std::vector<std::string>
{
  auto bucket_info = load_bucket_info(ctx.bucket);
  std::vector<std::string> groups;
  for (const auto& [name, _] : bucket_info.server_groups) {
    groups.emplace_back(name);
  }
  return groups;
}

auto
integration_test_guard::generate_key_not_in_server_group(const std::string& group_name)
  -> std::string
{
  auto bucket_info = load_bucket_info(ctx.bucket);

  if (bucket_info.server_groups.count(group_name) == 0) {
    auto message = fmt::format("group {} does not exist on the server", group_name);
    throw std::runtime_error(message.c_str());
  }

  auto group = bucket_info.server_groups[group_name];

  std::set<std::uint16_t> local_vbuckets;
  for (const auto& node : group.nodes) {
    for (const auto& vbucket : node.active_vbuckets) {
      local_vbuckets.insert(vbucket);
    }
    for (const auto& vbucket : node.replica_vbuckets) {
      local_vbuckets.insert(vbucket);
    }
  }
  const auto config =
    couchbase::core::protocol::parse_config(bucket_info.config_json, "127.0.0.1", 11210);
  if (local_vbuckets.size() >= config.vbmap->size()) {
    auto message = fmt::format(
      "group {} covers all vbuckets, unable to generate key that is not in server group",
      group_name);
    throw std::runtime_error(message.c_str());
  }

  for (;;) {
    auto id = uniq_id(group_name);
    for (std::size_t idx = 0; idx < config.num_replicas.value_or(0) + 1; ++idx) {
      auto [vbid, server] = config.map_key(id, idx);
      if (server && local_vbuckets.count(vbid) == 0) {
        return id;
      }
    }
  }
}

auto
integration_test_guard::transactions() const
  -> std::shared_ptr<couchbase::core::transactions::transactions>
{
  couchbase::transactions::transactions_config cfg{};
  cfg.timeout(std::chrono::seconds(2));
  auto [ec, txns] = couchbase::core::transactions::transactions::create(cluster, cfg).get();
  if (ec) {
    CB_LOG_CRITICAL("unable to initialize transactions: {}", ec.message());
    throw std::runtime_error(fmt::format("unable to initialize transactions: {}", ec.message()));
  }
  return txns;
}

auto
integration_test_guard::public_cluster(
  std::function<void(couchbase::cluster_options&)> options_customizer,
  public_cluster_readiness readiness) const -> couchbase::cluster
{
  auto options = ctx.build_options();
  if (options_customizer) {
    options_customizer(options);
  }

  auto [err, c] = couchbase::cluster::connect(ctx.connection_string, options).get();
  if (err.ec()) {
    CB_LOG_CRITICAL("unable to connect to cluster (public API): {}", err.message());
    throw std::runtime_error(
      fmt::format("unable to connect to cluster (public API): {}", err.message()));
  }
  if (readiness == public_cluster_readiness::wait_for_configured_bucket_kv) {
    wait_for_bucket_kv_ready(c, ctx.bucket);
  }
  return c;
}

auto
integration_test_guard::public_cluster(public_cluster_readiness readiness) const
  -> couchbase::cluster
{
  return public_cluster(nullptr, readiness);
}
} // namespace test::utils
