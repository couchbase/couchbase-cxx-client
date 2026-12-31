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

#include "mcbp_session.hxx"
#include "mcbp_session_unit_test_api.hxx"

#include <couchbase/build_config.hxx>

#include "configuration_belongs_to_session.hxx"
#include "opaque_ring_table.hxx"
#include "steady_clock_utils.hxx"

#include "core/app_telemetry_meter.hxx"
#include "core/config_listener.hxx"
#include "core/diagnostics.hxx"
#include "core/impl/bootstrap_error.hxx"
#include "core/impl/bootstrap_state_listener.hxx"
#include "core/logger/logger.hxx"
#include "core/logger/redaction.hxx"
#include "core/mcbp/codec.hxx"
#include "core/mcbp/queue_request.hxx"
#include "core/meta/version.hxx"
#include "core/operation_map.hxx"
#include "core/origin.hxx"
#include "core/ping_reporter.hxx"
#include "core/protocol/client_request.hxx"
#include "core/protocol/cmd_cluster_map_change_notification.hxx"
#include "core/protocol/cmd_get.hxx"
#include "core/protocol/cmd_get_cluster_config.hxx"
#include "core/protocol/cmd_get_error_map.hxx"
#include "core/protocol/cmd_hello.hxx"
#include "core/protocol/cmd_noop.hxx"
#include "core/protocol/cmd_sasl_auth.hxx"
#include "core/protocol/cmd_sasl_list_mechs.hxx"
#include "core/protocol/cmd_sasl_step.hxx"
#include "core/protocol/cmd_select_bucket.hxx"
#include "core/protocol/hello_feature_fmt.hxx"
#include "core/protocol/server_request.hxx"
#include "core/sasl/client.h"
#include "core/sasl/error_fmt.h"
#include "core/stats/periodic_stats_collector.hxx"
#include "core/stats/record_response.hxx"
#include "core/topology/capabilities_fmt.hxx"
#include "core/topology/configuration_fmt.hxx"
#include "core/topology/configuration_log.hxx"
#include "core/utils/byteswap.hxx"
#include "core/utils/instance_id.hxx"
#include "mcbp_buffer_pool.hxx"
#include "mcbp_context.hxx"
#include "mcbp_message.hxx"
#include "mcbp_output_queue.hxx"
#include "mcbp_parser.hxx"
#include "reconnect_backoff.hxx"
#include "retry_orchestrator.hxx"
#include "streams.hxx"

#include <couchbase/error_codes.hxx>
#include <couchbase/fmt/retry_reason.hxx>

#include <asio/buffer.hpp>
#include <asio/defer.hpp>
#include <asio/dispatch.hpp>
#include <asio/error.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/ssl/error.hpp>
#include <asio/steady_timer.hpp>
#include <spdlog/fmt/bin_to_hex.h>
#include <spdlog/fmt/chrono.h>
#include <spdlog/fmt/ranges.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <cstring>
#include <exception>
#include <map>
#include <mutex>
#include <unordered_map>
#include <utility>

namespace
{
[[nodiscard]] auto
compute_features_mask(
  const std::vector<couchbase::core::protocol::hello_feature>& features) noexcept -> std::uint64_t
{
  std::uint64_t mask = 0;
  for (const auto f : features) {
    mask |= couchbase::core::feature_mask_bit(f);
  }
  return mask;
}

template<typename Container>
struct mcbp_header_view {
  const Container& buf_;

  explicit mcbp_header_view(const Container& buf)
    : buf_{ buf }
  {
  }
};

struct mcbp_header_layout {
  std::uint8_t magic;
  std::uint8_t opcode;
  union {
    std::uint16_t normal;
    struct {
      std::uint8_t framing_extras;
      std::uint8_t key;
    } alt;
  } keylen;
  std::uint8_t extlen;
  std::uint8_t datatype;
  std::uint16_t specific;
  std::uint32_t bodylen;
  std::uint32_t opaque;
  std::uint64_t cas;

  [[nodiscard]] constexpr auto specific_name() const -> std::string_view
  {
    if (magic == 0x18 || magic == 0x81) {
      return "status";
    }
    return "vbucket";
  }

  [[nodiscard]] constexpr auto key_length() const -> std::uint16_t
  {
    if (magic == 0x18 || magic == 0x08) {
      return keylen.alt.key;
    }
    return couchbase::core::utils::network_to_host(keylen.normal);
  }

  [[nodiscard]] constexpr auto framing_extras_length() const -> std::uint8_t
  {
    if (magic == 0x18 || magic == 0x08) {
      return keylen.alt.framing_extras;
    }
    return 0;
  }
};
} // namespace

template<typename Container>
struct fmt::formatter<mcbp_header_view<Container>> {
  template<typename ParseContext>
  constexpr auto parse(ParseContext& ctx)
  {
    return ctx.begin();
  }

  template<typename FormatContext>
  auto format(const mcbp_header_view<Container>& view, FormatContext& ctx) const
  {
    if (view.buf_.size() < sizeof(couchbase::core::io::binary_header)) {
      // Qualify fmt::format_to so ADL on spdlog::to_hex's std::vector iterator
      // cannot pull std::format_to into overload resolution in C++20.
      return fmt::format_to(ctx.out(), "{:n}", spdlog::to_hex(view.buf_));
    }

    const auto* header = reinterpret_cast<const mcbp_header_layout*>(view.buf_.data());
    return fmt::format_to(ctx.out(),
                          "{{magic=0x{:x}, opcode=0x{:x}, fextlen={}, keylen={}, extlen={}, "
                          "datatype={}, {}={}, bodylen={}, "
                          "opaque={}, cas={}}}",
                          header->magic,
                          header->opcode,
                          header->framing_extras_length(),
                          header->key_length(),
                          header->extlen,
                          header->datatype,
                          header->specific_name(),
                          couchbase::core::utils::network_to_host(header->specific),
                          couchbase::core::utils::network_to_host(header->bodylen),
                          couchbase::core::utils::network_to_host(header->opaque),
                          couchbase::core::utils::network_to_host(header->cas));
  }
};

namespace couchbase::core::io
{
namespace
{
// The source only feeds a log line, so a failure to build it leaves the config without one.
auto
with_source(topology::configuration config,
            const protocol::cmd_info& info,
            bool pushed,
            std::string_view raw) -> topology::configuration
{
  try {
    config.source = std::make_shared<const topology::config_source>(
      topology::config_source{ fmt::format("{}:{}", info.endpoint_address, info.endpoint_port),
                               pushed,
                               std::string{ raw } });
  } catch (...) { // NOLINT(bugprone-empty-catch)
  }
  return config;
}
} // namespace

struct connection_endpoints {
  connection_endpoints(asio::ip::tcp::endpoint remote_endpoint,
                       asio::ip::tcp::endpoint local_endpoint)
    : remote{ std::move(remote_endpoint) }
    , remote_address{ remote.address().to_string() }
    , remote_address_with_port{ remote.protocol() == asio::ip::tcp::v6()
                                  ? fmt::format("[{}]:{}", remote_address, remote.port())
                                  : fmt::format("{}:{}", remote_address, remote.port()) }
    , local{ std::move(local_endpoint) }
    , local_address{ local.address().to_string() }
    , local_address_with_port{ local.protocol() == asio::ip::tcp::v6()
                                 ? fmt::format("[{}]:{}", local_address, local.port())
                                 : fmt::format("{}:{}", local_address, local.port()) }
  {
  }

  asio::ip::tcp::endpoint remote;
  std::string remote_address{};
  std::string remote_address_with_port{};

  asio::ip::tcp::endpoint local;
  std::string local_address{};
  std::string local_address_with_port{};
};

namespace
{
// The status of a failed response, with the reference and the context that the server attached.
template<typename Response>
auto
describe_failed_response(const Response& resp) -> std::string
{
  auto text = fmt::format("{}", resp.status());
  if (const auto info = resp.error_info(); info.has_value()) {
    if (!info->reference().empty()) {
      text += fmt::format(", server ref {}", info->reference());
    }
    if (!info->context().empty()) {
      text += fmt::format(", context: {}", logger::user_data(info->context()));
    }
  }
  return text;
}

// RFC 0087 gives the status of an authentication failure as its protocol name, e.g. AUTH_ERROR.
template<typename Response>
auto
describe_failed_authentication(const Response& resp) -> std::string
{
  auto text = describe_failed_response(resp);
  for (auto& c : text) {
    if (c == ' ') {
      break;
    }
    c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  }
  return text;
}
} // namespace

// Resolved collection IDs for this session. mcbp_command::send() reads cid_map_ on caller
// threads while GET_COLLECTION_ID replies write it on the I/O thread. Every cid_map_ access
// holds mutex_, and update() publishes each entry with its ID via insert_or_assign().
// A plain std::mutex keeps lookup/insert short and avoids reader-preferring writer starvation
// on libstdc++'s std::shared_mutex.
class collection_cache
{
private:
  mutable std::mutex mutex_{};
  std::map<std::string, std::uint32_t> cid_map_{};
  // Read on every request to the default collection, so it stays out of the map and the lock.
  std::atomic<std::uint32_t> default_cid_{ 0 };

public:
  [[nodiscard]] auto get(const std::string& path) const -> std::optional<std::uint32_t>
  {
    Expects(!path.empty());
    if (path == "_default._default") {
      return default_cid_.load(std::memory_order_relaxed);
    }
    const std::scoped_lock lock(mutex_);
    if (auto ptr = cid_map_.find(path); ptr != cid_map_.end()) {
      return ptr->second;
    }
    return std::nullopt;
  }

  void update(const std::string& path, std::uint32_t id)
  {
    Expects(!path.empty());
    if (path == "_default._default") {
      default_cid_.store(id, std::memory_order_relaxed);
      return;
    }
    const std::scoped_lock lock(mutex_);
    cid_map_.insert_or_assign(path, id);
  }

  void erase(const std::string& path, std::uint32_t expected_id)
  {
    Expects(!path.empty());
    if (path == "_default._default") {
      return;
    }
    const std::scoped_lock lock(mutex_);
    if (auto it = cid_map_.find(path); it != cid_map_.end() && it->second == expected_id) {
      cid_map_.erase(it);
    }
  }

  void reset()
  {
    const std::scoped_lock lock(mutex_);
    cid_map_.clear();
    default_cid_.store(0, std::memory_order_relaxed);
  }
};

class mcbp_session_impl
  : public std::enable_shared_from_this<mcbp_session_impl>
  , public operation_map
{
  class bootstrap_handler
  {
  private:
    mcbp_session_impl* session_;
    sasl::ClientContext sasl_;
    std::atomic_bool stopped_{ false };
    impl::bootstrap_error last_bootstrap_error_;

  public:
    bootstrap_handler(const bootstrap_handler&) = delete;
    auto operator=(const bootstrap_handler&) -> bootstrap_handler& = delete;
    bootstrap_handler(bootstrap_handler&&) = delete;
    auto operator=(bootstrap_handler&&) -> bootstrap_handler& = delete;

    ~bootstrap_handler()
    {
      stop();
    }

    void stop()
    {
      bool expected_state{ false };
      stopped_.compare_exchange_strong(expected_state, true);
    }

    auto last_bootstrap_error() && -> impl::bootstrap_error
    {
      return std::move(last_bootstrap_error_);
    }

    [[nodiscard]] auto last_bootstrap_error() const& -> const impl::bootstrap_error&
    {
      return last_bootstrap_error_;
    }

    explicit bootstrap_handler(mcbp_session_impl* session)
      : session_(session)
      , sasl_(session_->new_sasl_context())
    {
      protocol::client_request<protocol::hello_request_body> hello_req;
      if (session_->origin_.options().enable_unordered_execution) {
        hello_req.body().enable_unordered_execution();
      }
      hello_req.body().enable_get_cluster_config_with_known_version();
      hello_req.body().enable_deduplicate_not_my_vbucket_clustermap();
      if (session_->origin_.options().enable_clustermap_notification) {
        hello_req.body().enable_clustermap_change_notification_brief();
      }
      if (session_->origin_.options().enable_compression) {
        hello_req.body().enable_compression();
      }
      if (session_->origin_.options().enable_mutation_tokens) {
        hello_req.body().enable_mutation_tokens();
      }
      hello_req.opaque(session_->next_opaque());
      const auto& user_agent_extra = session_->origin_.options().user_agent_extra;
      auto user_agent =
        meta::user_agent_for_mcbp(session_->client_id_, session_->id_, user_agent_extra, 250);
      hello_req.body().user_agent(user_agent);
      CB_LOG_DEBUG(
        "{} user_agent={}, requested_features=[{}]",
        session_->log_prefix_,
        // The blob folds in the application's user_agent_extra, and that is the only user data it
        // can hold: the rest is SDK, platform and TLS identity, and its "i" field is the client
        // and session id that log_prefix_ already prints in the clear on this same line. So it is
        // tagged only when there is an extra to protect, which keeps the version block readable in
        // the logs support actually receives.
        logger::user_data_if(!user_agent_extra.empty(), user_agent),
        // protocol feature names, not a document body
        logger::not_sensitive(utils::join_strings_fmt(hello_req.body().features(), ", ")));
      session_->write(hello_req.data());

      if (!session_->origin_.credentials().uses_certificate()) {
        protocol::client_request<protocol::sasl_list_mechs_request_body> list_req;
        list_req.opaque(session_->next_opaque());
        session_->write(list_req.data());

        protocol::client_request<protocol::sasl_auth_request_body> auth_req;
        auto [sasl_code, sasl_payload] = sasl_.start();
        auth_req.opaque(session_->next_opaque());
        auth_req.body().mechanism(sasl_.get_name());
        auth_req.body().sasl_data(sasl_payload);
        session_->write(auth_req.data());
      }

      session_->flush();
    }

    void complete(std::error_code ec)
    {
      if (bool expected_state{ false }; stopped_.compare_exchange_strong(expected_state, true)) {
        session_->invoke_bootstrap_handler(ec);
      }
    }

    void auth_failure(const std::string& reason)
    {
      session_->connection_lost(
        errc::common::authentication_failure,
        fmt::format("{} using {}: {}", session_->describe_identity(), sasl_.get_name(), reason));
      complete(errc::common::authentication_failure);
    }

    void auth_success()
    {
      session_->authenticated_ = true;
      const bool needs_error_map = session_->supports_feature(protocol::hello_feature::xerror);
      if (session_->bucket_name_) {
        session_->stage_ = connection_stage::select_bucket;
      } else if (needs_error_map) {
        session_->stage_ = connection_stage::hello;
      } else {
        session_->connection_ready();
      }
      if (needs_error_map) {
        protocol::client_request<protocol::get_error_map_request_body> errmap_req;
        errmap_req.opaque(session_->next_opaque());
        session_->write(errmap_req.data());
      }
      if (auto val = session_->bucket_name_; val) {
        protocol::client_request<protocol::select_bucket_request_body> sb_req;
        sb_req.opaque(session_->next_opaque());
        sb_req.body().bucket_name(val.value());
        session_->write(sb_req.data());
      }
      protocol::client_request<protocol::get_cluster_config_request_body> cfg_req;
      cfg_req.opaque(session_->next_opaque());
      session_->write(cfg_req.data());
      session_->flush();
    }

    void handle(mcbp_message&& msg)
    {
      if (stopped_ || session_ == nullptr) {
        return;
      }
      Expects(protocol::is_valid_magic(msg.header.magic));
      switch (auto magic = static_cast<protocol::magic>(msg.header.magic)) {
        case protocol::magic::client_response:
        case protocol::magic::alt_client_response:
          switch (auto status = static_cast<key_value_status_code>(msg.header.status())) {
            case key_value_status_code::rate_limited_max_commands:
            case key_value_status_code::rate_limited_max_connections:
            case key_value_status_code::rate_limited_network_egress:
            case key_value_status_code::rate_limited_network_ingress: {
              auto error_msg =
                fmt::format("unable to bootstrap MCBP session (bucket={}, opcode={}, status={}), "
                            "the user has reached rate limit",
                            session_->bucket_name_.value_or(""),
                            protocol::client_opcode(msg.header.opcode),
                            status);
              last_bootstrap_error_ = { errc::common::rate_limited,
                                        std::move(error_msg),
                                        session_->bootstrap_hostname(),
                                        session_->bootstrap_port() };
              session_->connection_lost(errc::common::rate_limited, fmt::format("{}", status));
              return complete(errc::common::rate_limited);
            }
            case key_value_status_code::scope_size_limit_exceeded: {
              auto error_msg =
                fmt::format("unable to bootstrap MCBP session (bucket={}, opcode={}, status={}), "
                            "the user has reached quota limit",
                            session_->bucket_name_.value_or(""),
                            protocol::client_opcode(msg.header.opcode),
                            status);
              last_bootstrap_error_ = { errc::common::quota_limited,
                                        std::move(error_msg),
                                        session_->bootstrap_hostname(),
                                        session_->bootstrap_port() };
              session_->connection_lost(errc::common::quota_limited, fmt::format("{}", status));
              return complete(errc::common::quota_limited);
            }
            default:
              break;
          }
          switch (auto opcode = static_cast<protocol::client_opcode>(msg.header.opcode)) {
            case protocol::client_opcode::hello: {
              protocol::client_response<protocol::hello_response_body> resp(std::move(msg));
              if (!resp.body().valid()) {
                session_->connection_lost(errc::network::protocol_error,
                                          "malformed HELLO response: the value has an odd size");
                return complete(errc::network::protocol_error);
              }
              if (resp.status() == key_value_status_code::success) {
                {
                  const std::scoped_lock lock(session_->session_info_mutex_);
                  session_->supported_features_ = resp.body().supported_features();
                  session_->supported_features_mask_.store(
                    compute_features_mask(session_->supported_features_),
                    std::memory_order_release);
                }
                CB_LOG_DEBUG("{} supported_features=[{}]",
                             session_->log_prefix_,
                             utils::join_strings_fmt(session_->supported_features_, ", "));
                session_->stage_ = connection_stage::auth;
                if (session_->origin_.credentials().uses_certificate()) {
                  CB_LOG_DEBUG("{} skip SASL authentication, because TLS certificate was specified",
                               session_->log_prefix_);
                  return auth_success();
                }
              } else {
                auto error_msg =
                  fmt::format("unexpected message status during bootstrap: {} (opaque={})",
                              resp.error_message(),
                              resp.opaque());
                last_bootstrap_error_ = { errc::network::handshake_failure,
                                          std::move(error_msg),
                                          session_->bootstrap_hostname(),
                                          session_->bootstrap_port() };
                session_->connection_lost(errc::network::handshake_failure,
                                          describe_failed_response(resp));
                return complete(errc::network::handshake_failure);
              }
            } break;
            case protocol::client_opcode::sasl_list_mechs: {
              const protocol::client_response<protocol::sasl_list_mechs_response_body> resp(
                std::move(msg));
              if (resp.status() != key_value_status_code::success) {
                auto error_msg = fmt::format(
                  "unexpected message status during bootstrap: {} (opaque={}, context={})",
                  resp.error_message(),
                  resp.opaque(),
                  resp.error_info() ? resp.error_info()->context() : "");
                last_bootstrap_error_ = { errc::common::authentication_failure,
                                          std::move(error_msg),
                                          session_->bootstrap_hostname(),
                                          session_->bootstrap_port() };
                return auth_failure(describe_failed_authentication(resp));
              }
            } break;
            case protocol::client_opcode::sasl_auth: {
              protocol::client_response<protocol::sasl_auth_response_body> resp(std::move(msg));
              if (resp.status() == key_value_status_code::success) {
                if (sasl_.get_name().rfind("SCRAM-", 0) == 0) {
                  auto error_msg = fmt::format(
                    "unable to authenticate: unexpected success status before SCRAM step "
                    "(opaque={}, context={})",
                    resp.opaque(),
                    resp.error_info() ? resp.error_info()->context() : "");
                  last_bootstrap_error_ = { errc::common::authentication_failure,
                                            std::move(error_msg),
                                            session_->bootstrap_hostname(),
                                            session_->bootstrap_port() };
                  return auth_failure("unexpected success status before SCRAM step");
                }
                return auth_success();
              }
              if (resp.status() == key_value_status_code::auth_continue) {
                auto [sasl_code, sasl_payload] = sasl_.step(resp.body().value());
                if (sasl_code == sasl::error::OK && sasl_.get_name().rfind("SCRAM-", 0) != 0) {
                  return auth_success();
                }
                if (sasl_code == sasl::error::CONTINUE) {
                  protocol::client_request<protocol::sasl_step_request_body> req;
                  req.opaque(session_->next_opaque());
                  req.body().mechanism(sasl_.get_name());
                  req.body().sasl_data(sasl_payload);
                  session_->write_and_flush(req.data());
                } else {
                  auto error_msg =
                    fmt::format("unable to authenticate: (sasl_code={}, opaque={}, context={})",
                                sasl_code,
                                resp.opaque(),
                                resp.error_info() ? resp.error_info()->context() : "");
                  last_bootstrap_error_ = { errc::common::authentication_failure,
                                            std::move(error_msg),
                                            session_->bootstrap_hostname(),
                                            session_->bootstrap_port() };
                  return auth_failure(fmt::format("sasl_code={}", sasl_code));
                }
              } else {
                auto error_msg = fmt::format(
                  "{} unexpected message status during bootstrap: {} (opaque={}, context={})",
                  session_->log_prefix_,
                  resp.error_message(),
                  resp.opaque(),
                  resp.error_info() ? resp.error_info()->context() : "");
                last_bootstrap_error_ = { errc::common::authentication_failure,
                                          std::move(error_msg),
                                          session_->bootstrap_hostname(),
                                          session_->bootstrap_port() };
                return auth_failure(describe_failed_authentication(resp));
              }
            } break;
            case protocol::client_opcode::sasl_step: {
              const protocol::client_response<protocol::sasl_step_response_body> resp(
                std::move(msg));
              if (resp.status() == key_value_status_code::success) {
                auto [sasl_code, sasl_payload] = sasl_.step(resp.body().value());
                if (sasl_code == sasl::error::OK) {
                  return auth_success();
                }
                auto error_msg =
                  fmt::format("unable to authenticate: (sasl_code={}, opaque={}, context={})",
                              sasl_code,
                              resp.opaque(),
                              resp.error_info() ? resp.error_info()->context() : "");
                last_bootstrap_error_ = { errc::common::authentication_failure,
                                          std::move(error_msg),
                                          session_->bootstrap_hostname(),
                                          session_->bootstrap_port() };
                return auth_failure(fmt::format("sasl_code={}", sasl_code));
              }
              auto error_msg =
                fmt::format("unable to authenticate (opcode={}, status={}, opaque={}, context={})",
                            opcode,
                            resp.status(),
                            resp.opaque(),
                            resp.error_info() ? resp.error_info()->context() : "");
              last_bootstrap_error_ = { errc::common::authentication_failure,
                                        std::move(error_msg),
                                        session_->bootstrap_hostname(),
                                        session_->bootstrap_port() };
              return auth_failure(describe_failed_authentication(resp));
            }
            case protocol::client_opcode::get_error_map: {
              protocol::client_response<protocol::get_error_map_response_body> resp(std::move(msg));
              if (resp.status() == key_value_status_code::success) {
                session_->error_map_.emplace(resp.body().errmap());
                if (!session_->bucket_name_) {
                  session_->connection_ready();
                }
              } else {
                auto error_msg =
                  fmt::format("unexpected message status during bootstrap: {} (opaque={}, {:n})",
                              resp.error_message(),
                              resp.opaque(),
                              spdlog::to_hex(resp.header()));
                last_bootstrap_error_ = { errc::network::protocol_error,
                                          std::move(error_msg),
                                          session_->bootstrap_hostname(),
                                          session_->bootstrap_port() };
                session_->stage_ = connection_stage::hello;
                session_->connection_lost(errc::network::protocol_error,
                                          describe_failed_response(resp));
                return complete(errc::network::protocol_error);
              }
            } break;
            case protocol::client_opcode::select_bucket: {
              protocol::client_response<protocol::select_bucket_response_body> resp(std::move(msg));
              if (resp.status() == key_value_status_code::success) {
                CB_LOG_DEBUG("{} selected bucket: {}",
                             session_->log_prefix_,
                             logger::metadata(session_->bucket_name_.value_or("")));
                session_->bucket_selected_ = true;
                session_->connection_ready();
              } else if (resp.status() == key_value_status_code::not_found) {
                auto error_msg =
                  fmt::format("kv_engine node does not have configuration propagated yet "
                              "(opcode={}, status={}, opaque={})",
                              opcode,
                              resp.status(),
                              resp.opaque());
                last_bootstrap_error_ = { errc::network::configuration_not_available,
                                          std::move(error_msg),
                                          session_->bootstrap_hostname(),
                                          session_->bootstrap_port() };
                session_->connection_lost(errc::network::configuration_not_available,
                                          describe_failed_response(resp));
                return complete(errc::network::configuration_not_available);
              } else if (resp.status() == key_value_status_code::no_access) {
                auto error_msg =
                  fmt::format("unable to select bucket: {}, probably the bucket does not exist",
                              session_->bucket_name_.value_or(""));
                last_bootstrap_error_ = { errc::common::bucket_not_found,
                                          std::move(error_msg),
                                          session_->bootstrap_hostname(),
                                          session_->bootstrap_port() };
                session_->connection_lost(errc::common::bucket_not_found,
                                          describe_failed_response(resp));
                session_->bucket_selected_ = false;
                return complete(errc::common::bucket_not_found);
              } else {
                auto error_msg =
                  fmt::format("unexpected message status during bootstrap: {} (opaque={}, {:n})",
                              resp.error_message(),
                              resp.opaque(),
                              spdlog::to_hex(resp.header()));
                last_bootstrap_error_ = { errc::common::bucket_not_found,
                                          std::move(error_msg),
                                          session_->bootstrap_hostname(),
                                          session_->bootstrap_port() };
                session_->connection_lost(errc::network::protocol_error,
                                          describe_failed_response(resp));
                return complete(errc::common::bucket_not_found);
              }
            } break;
            case protocol::client_opcode::get_cluster_config: {
              protocol::cmd_info info{ session_->bootstrap_hostname_,
                                       session_->bootstrap_port_number_ };
              protocol::client_response<protocol::get_cluster_config_response_body> resp(
                std::move(msg), info);
              if (session_->origin_.options().dump_configuration) {
                if (const auto& text = resp.body().config_text(); text.has_value()) {
                  CB_LOG_TRACE("{} configuration from get_cluster_config request (bootstrap, "
                               "size={}, endpoint=\"{}\"), {}",
                               session_->log_prefix_,
                               text.value().size(),
                               logger::system_data(
                                 fmt::format("{}:{}", info.endpoint_address, info.endpoint_port)),
                               // an opt-in dump, it exists to show the exact bytes. That is the
                               // "none at all" case of the rule in redaction.hxx.
                               logger::not_redacted(text.value()));
                }
              }
              if (resp.status() == key_value_status_code::success) {
                if (const auto& error = resp.body().parse_error(); error.has_value()) {
                  topology::log_unparsable_config(
                    session_->bucket_name_,
                    info.endpoint_address,
                    info.endpoint_port,
                    false,
                    error.value(),
                    resp.body().config_text().value_or(std::string_view{}));
                  session_->connection_lost(
                    errc::network::protocol_error,
                    "the server sent a cluster configuration that could not be parsed");
                  return complete(errc::network::protocol_error);
                }
                if (!resp.body().config_text().has_value()) {
                  session_->connection_lost(errc::network::protocol_error,
                                            "the server sent no cluster configuration");
                  return complete(errc::network::protocol_error);
                }
                const auto& cfg = resp.body().config();
                // MB-60405 fixes this for 7.6.2, but for earlier versions we need to protect
                // against using a config that has an empty vbucket map.  Ideally we don't timeout
                // if we retry here, but a timeout would be more acceptable than a crash and if we
                // do timeout, we have a clear indication of the problem (i.e. it is a server bug
                // and we cannot use a config w/ an empty vbucket map).
                if (const auto vbmap = cfg.vbmap; vbmap.has_value() && vbmap->empty()) {
                  session_->log_dropped_bootstrap_configuration(with_source(
                    cfg, info, false, resp.body().config_text().value_or(std::string_view{})));
                  session_->connection_lost(errc::network::configuration_not_available,
                                            "the server sent an empty vbucket map");
                  return complete(errc::network::configuration_not_available);
                }
                if (!session_->has_usable_network_address(cfg)) {
                  session_->log_dropped_bootstrap_configuration(with_source(
                    cfg, info, false, resp.body().config_text().value_or(std::string_view{})));
                  session_->warn_missing_network(cfg);
                  auto error_msg = fmt::format(
                    R"(bootstrap configuration rev={} has no usable address on network "{}", available networks: [{}])",
                    cfg.rev_str(),
                    session_->network(),
                    fmt::join(cfg.network_names(), ", "));
                  last_bootstrap_error_ = { errc::network::configuration_not_available,
                                            std::move(error_msg),
                                            session_->bootstrap_hostname(),
                                            session_->bootstrap_port() };
                  session_->connection_lost(errc::network::configuration_not_available,
                                            last_bootstrap_error_.error_message);
                  return complete(errc::network::configuration_not_available);
                }
                session_->update_configuration(with_source(
                  cfg, info, false, resp.body().config_text().value_or(std::string_view{})));
                complete({});
              } else if (resp.status() == key_value_status_code::not_found) {
                auto error_msg =
                  fmt::format("kv_engine node does not have configuration propagated yet "
                              "(opcode={}, status={}, opaque={})",
                              opcode,
                              resp.status(),
                              resp.opaque());
                last_bootstrap_error_ = { errc::network::configuration_not_available,
                                          std::move(error_msg),
                                          session_->bootstrap_hostname(),
                                          session_->bootstrap_port() };
                session_->connection_lost(
                  errc::network::configuration_not_available,
                  fmt::format("get_cluster_config: {}", describe_failed_response(resp)));
                return complete(errc::network::configuration_not_available);
              } else if (resp.status() == key_value_status_code::no_bucket &&
                         !session_->bucket_name_) {
                // bucket-less session, but the server wants bucket
                session_->supports_gcccp_ = false;
                CB_LOG_WARNING("{} this server does not support GCCCP, open bucket before making "
                               "any cluster-level command",
                               session_->log_prefix_);
                session_->update_configuration(
                  topology::make_blank_configuration(
                    session_->bootstrap_hostname_, session_->bootstrap_port_number_, 0),
                  /* allow_blank_network */ true);
                complete({});
              } else {
                auto error_msg =
                  fmt::format("unexpected message status during bootstrap: {} (opaque={}, {:n})",
                              resp.error_message(),
                              resp.opaque(),
                              spdlog::to_hex(resp.header()));
                last_bootstrap_error_ = { errc::network::protocol_error,
                                          std::move(error_msg),
                                          session_->bootstrap_hostname(),
                                          session_->bootstrap_port() };
                session_->connection_lost(
                  errc::network::protocol_error,
                  fmt::format("get_cluster_config: {}", describe_failed_response(resp)));
                return complete(errc::network::protocol_error);
              }
            } break;
            default:
              auto error_msg = fmt::format("unexpected message during bootstrap: {}", opcode);
              last_bootstrap_error_ = { errc::network::protocol_error,
                                        std::move(error_msg),
                                        session_->bootstrap_hostname(),
                                        session_->bootstrap_port() };
              session_->connection_lost(errc::network::protocol_error,
                                        last_bootstrap_error_.error_message);
              return complete(errc::network::protocol_error);
          }
          break;
        case protocol::magic::server_request:
          switch (static_cast<protocol::server_opcode>(msg.header.opcode)) {
            case protocol::server_opcode::cluster_map_change_notification:
              if (session_ != nullptr) {
                session_->handle_cluster_map_change_notification(std::move(msg));
              }
              break;
            default:
              CB_LOG_WARNING("{} unexpected server request: opcode={:x}, opaque={}{:a}",
                             session_->log_prefix_,
                             msg.header.opcode,
                             utils::network_to_host(msg.header.opaque),
                             // No need to dump the body here, CB_LOG_PROTOCOL has the raw bytes.
                             spdlog::to_hex(msg.header_data()));
          }
          break;
        case protocol::magic::client_request:
        case protocol::magic::alt_client_request:
        case protocol::magic::server_response:
        case protocol::magic::invalid:
          CB_LOG_WARNING("{} unexpected magic: {} (opcode={:x}, opaque={}){:a}",
                         session_->log_prefix_,
                         magic,
                         msg.header.opcode,
                         utils::network_to_host(msg.header.opaque),
                         // No need to dump the body here, CB_LOG_PROTOCOL has the raw bytes.
                         spdlog::to_hex(msg.header_data()));
          break;
      }
    }
  };

  class message_handler
  {
  private:
    mcbp_session_impl* session_;
    std::atomic_bool stopped_{ false };

  public:
    explicit message_handler(mcbp_session_impl* session)
      : session_(session)
    {
    }

    message_handler(const message_handler&) = delete;
    auto operator=(const message_handler&) -> message_handler& = delete;
    message_handler(message_handler&&) = delete;
    auto operator=(message_handler&&) -> message_handler& = delete;

    ~message_handler()
    {
      stop();
    }

    void start()
    {
    }

    void stop()
    {
    }

    void handle(mcbp_message&& msg)
    {
      if (stopped_ || session_ == nullptr) {
        return;
      }
      Expects(protocol::is_valid_magic(msg.header.magic));
      switch (auto magic = static_cast<protocol::magic>(msg.header.magic)) {
        case protocol::magic::client_response:
        case protocol::magic::alt_client_response:
          switch (auto opcode = static_cast<protocol::client_opcode>(msg.header.opcode)) {
            case protocol::client_opcode::get_cluster_config: {
              const std::uint16_t status = utils::network_to_host(msg.header.specific);
              const std::uint32_t opaque = utils::network_to_host(msg.header.opaque);
              if (session_->close_if_opcode_differs(opcode, opaque)) {
                return;
              }
              io::mcbp_message reply_msg{};
              reply_msg.header = msg.header;
              std::shared_ptr<std::optional<topology::configuration>> fetch_slot{};
              {
                const std::scoped_lock lock(session_->command_handlers_mutex_);
                if (auto it = session_->config_fetch_results_.find(opaque);
                    it != session_->config_fetch_results_.end()) {
                  fetch_slot = std::move(it->second);
                  session_->config_fetch_results_.erase(it);
                }
              }
              protocol::cmd_info info{ session_->bootstrap_hostname_,
                                       session_->bootstrap_port_number_ };
              protocol::client_response<protocol::get_cluster_config_response_body> resp(
                std::move(msg), info);
              if (session_->origin_.options().dump_configuration) {
                if (const auto& text = resp.body().config_text(); text.has_value()) {
                  CB_LOG_TRACE("{} configuration from get_cluster_config response (size={}, "
                               "endpoint=\"{}\"), {}",
                               session_->log_prefix_,
                               text.value().size(),
                               logger::system_data(
                                 fmt::format("{}:{}", info.endpoint_address, info.endpoint_port)),
                               // an opt-in dump, it exists to show the exact bytes. That is the
                               // "none at all" case of the rule in redaction.hxx.
                               logger::not_redacted(text.value()));
                }
              }
              bool valid_config{ false };
              bool report_temporary_failure{ false };
              if (resp.status() == key_value_status_code::success) {
                if (resp.body().empty_reply() &&
                    session_->supports_feature(
                      protocol::hello_feature::get_cluster_config_with_known_version)) {
                  valid_config = true;
                } else if (const auto& error = resp.body().parse_error();
                           session_ != nullptr && error.has_value()) {
                  topology::log_unparsable_config(
                    session_->bucket_name_,
                    info.endpoint_address,
                    info.endpoint_port,
                    false,
                    error.value(),
                    resp.body().config_text().value_or(std::string_view{}));
                } else if (session_ != nullptr && resp.body().config_text().has_value()) {
                  const auto& cfg = resp.body().config();
                  const bool missing_bucket_vbmap =
                    session_->bucket_name_.has_value() &&
                    cfg.node_locator != topology::configuration::node_locator_type::ketama &&
                    (!cfg.vbmap || cfg.vbmap->empty());
                  const bool empty_vbmap = cfg.vbmap && cfg.vbmap->empty();
                  if (!missing_bucket_vbmap && !empty_vbmap) {
                    if (session_->bucket_name_.has_value() &&
                        (!session_->has_usable_network_address(cfg) ||
                         session_->is_newer_with_different_vbucket_count(cfg))) {
                      report_temporary_failure = true;
                    } else {
                      valid_config = true;
                    }
                    auto accepted = session_->update_configuration(
                      with_source(
                        cfg, info, false, resp.body().config_text().value_or(std::string_view{})),
                      /*allow_blank_network=*/false,
                      /*notify_listeners=*/fetch_slot == nullptr);
                    if (fetch_slot != nullptr && valid_config && accepted.has_value()) {
                      *fetch_slot = std::move(accepted);
                    }
                  } else {
                    session_->log_dropped_configuration(with_source(
                      cfg, info, false, resp.body().config_text().value_or(std::string_view{})));
                  }
                }
              } else if (resp.status() == key_value_status_code::auth_stale) {
                session_->connection_lost(
                  errc::common::authentication_failure,
                  fmt::format("{} in response to {}", resp.status(), resp.opcode()));
                session_->stop(retry_reason::do_not_retry);
                return;
              } else if (session_->bucket_name_.has_value() &&
                         (resp.status() == key_value_status_code::no_bucket ||
                          session_->is_conn_state_invalidated(status))) {
                session_->invalidate_and_stop(opcode, status, opaque, std::move(reply_msg));
                return;
              } else {
                CB_LOG_WARNING("{} unexpected message status: {} (opaque={})",
                               session_->log_prefix_,
                               resp.error_message(),
                               resp.opaque());
              }
              if (session_ != nullptr) {
                // Report missing active-network endpoints, or a newer config with a different
                // number of vbuckets, as temporary_failure so the bucket poller tries the next
                // candidate session without tightening the next round to config_poll_floor.
                auto effective_status = status;
                if (resp.status() == key_value_status_code::success && !valid_config) {
                  effective_status = static_cast<std::uint16_t>(
                    report_temporary_failure ? key_value_status_code::temporary_failure
                                             : key_value_status_code::not_found);
                }
                static_cast<void>(
                  session_->handle_request(opcode, effective_status, opaque, std::move(reply_msg)));
              }
            } break;
            case protocol::client_opcode::noop:
            case protocol::client_opcode::get_collections_manifest:
            case protocol::client_opcode::get_collection_id:
            case protocol::client_opcode::get:
            case protocol::client_opcode::get_and_lock:
            case protocol::client_opcode::get_and_touch:
            case protocol::client_opcode::get_meta:
            case protocol::client_opcode::get_replica:
            case protocol::client_opcode::touch:
            case protocol::client_opcode::insert:
            case protocol::client_opcode::replace:
            case protocol::client_opcode::upsert:
            case protocol::client_opcode::append:
            case protocol::client_opcode::prepend:
            case protocol::client_opcode::remove:
            case protocol::client_opcode::observe_seqno:
            case protocol::client_opcode::unlock:
            case protocol::client_opcode::increment:
            case protocol::client_opcode::range_scan_create:
            case protocol::client_opcode::range_scan_continue:
            case protocol::client_opcode::range_scan_cancel:
            case protocol::client_opcode::decrement:
            case protocol::client_opcode::subdoc_multi_lookup:
            case protocol::client_opcode::subdoc_multi_mutation:
            case protocol::client_opcode::sasl_auth: {
              const std::uint16_t status = utils::network_to_host(msg.header.specific);
              const std::uint32_t opaque = utils::network_to_host(msg.header.opaque);
              if ((status == static_cast<std::uint16_t>(key_value_status_code::not_my_vbucket) ||
                   status == static_cast<std::uint16_t>(key_value_status_code::auth_stale)) &&
                  session_->close_if_opcode_differs(opcode, opaque)) {
                return;
              }
              if (status == static_cast<std::uint16_t>(key_value_status_code::not_my_vbucket)) {
                session_->handle_not_my_vbucket(msg);
              }
              if (status == static_cast<std::uint16_t>(key_value_status_code::auth_stale)) {
                session_->connection_lost(
                  errc::common::authentication_failure,
                  fmt::format("{} in response to {}", key_value_status_code::auth_stale, opcode));
                session_->stop(retry_reason::do_not_retry);
                return;
              }

              if (status != static_cast<std::uint16_t>(key_value_status_code::success) &&
                  session_->bucket_name_.has_value() &&
                  (status == static_cast<std::uint16_t>(key_value_status_code::no_bucket) ||
                   session_->is_conn_state_invalidated(status))) {
                session_->invalidate_and_stop(opcode, status, opaque, std::move(msg));
                return;
              }

              if (session_->handle_request(opcode, status, opaque, std::move(msg))) {
                CB_LOG_TRACE("{} MCBP invoked operation handler: opcode={}, opaque={}, status={}",
                             session_->log_prefix_,
                             opcode,
                             opaque,
                             protocol::status_to_string(status));
              } else {
                CB_LOG_DEBUG("{} unexpected orphan response: opcode={}, opaque={}, status={}",
                             session_->log_prefix_,
                             opcode,
                             opaque,
                             protocol::status_to_string(status));
              }
            } break;
            default:
              CB_LOG_WARNING("{} unexpected client response: opcode={}, opaque={}{:a})",
                             session_->log_prefix_,
                             opcode,
                             msg.header.opaque,
                             // No need to dump the body here, CB_LOG_PROTOCOL has the raw bytes.
                             spdlog::to_hex(msg.header_data()));
              // Closes the connection if a request with another opcode waits for this opaque.
              session_->handle_request(opcode,
                                       utils::network_to_host(msg.header.specific),
                                       utils::network_to_host(msg.header.opaque),
                                       std::move(msg));
          }
          break;
        case protocol::magic::server_request:
          switch (static_cast<protocol::server_opcode>(msg.header.opcode)) {
            case protocol::server_opcode::cluster_map_change_notification:
              if (session_ != nullptr) {
                session_->handle_cluster_map_change_notification(std::move(msg));
              }
              break;
            default:
              CB_LOG_WARNING("{} unexpected server request: opcode={:x}, opaque={}{:a}",
                             session_->log_prefix_,
                             msg.header.opcode,
                             msg.header.opaque,
                             // No need to dump the body here, CB_LOG_PROTOCOL has the raw bytes.
                             spdlog::to_hex(msg.header_data()));
          }
          break;
        case protocol::magic::client_request:
        case protocol::magic::alt_client_request:
        case protocol::magic::server_response:
        case protocol::magic::invalid:
          CB_LOG_WARNING("{} unexpected magic: {} (opcode={:x}, opaque={}){:a}",
                         session_->log_prefix_,
                         magic,
                         msg.header.opcode,
                         msg.header.opaque,
                         // No need to dump the body here, CB_LOG_PROTOCOL has the raw bytes.
                         spdlog::to_hex(msg.header_data()));
          break;
      }
    }
  };

public:
  mcbp_session_impl() = delete;
  mcbp_session_impl(std::string_view client_id,
                    std::string_view node_uuid,
                    asio::io_context& ctx,
                    std::unique_ptr<stream_impl> stream,
                    couchbase::core::origin origin,
                    std::shared_ptr<impl::bootstrap_state_listener> state_listener,
                    std::optional<std::string> bucket_name = {},
                    std::vector<protocol::hello_feature> known_features = {},
                    std::shared_ptr<stats::periodic_stats_collector> stats_collector = nullptr)
    : client_id_(client_id)
    , node_uuid_(node_uuid)
    , ctx_(ctx)
    , stream_(std::move(stream))
    , resolver_(stream_->get_executor())
    , bootstrap_deadline_(stream_->get_executor())
    , resolve_deadline_(stream_->get_executor())
    , connection_deadline_(stream_->get_executor())
    , reauth_deadline_(stream_->get_executor())
    , retry_backoff_(stream_->get_executor())
    , origin_{ std::move(origin) }
    , bucket_name_{ std::move(bucket_name) }
    , supported_features_{ std::move(known_features) }
    , supported_features_mask_{ compute_features_mask(supported_features_) }
    , is_tls_{ stream_->is_tls() }
    , state_listener_{ std::move(state_listener) }
    , codec_{ { supported_features_.begin(), supported_features_.end() } }
    , stats_collector_{ std::move(stats_collector) }
    , stats_recorder_{ stats_collector_ ? stats_collector_->make_recorder(service_type::key_value)
                                        : nullptr }
  {
    init_bootstrap_address();
    log_prefix_ = fmt::format(
      "[{}/{}/{}/{}]", client_id_, id_, stream_->log_prefix(), log_prefix_bucket_name());
  }

  static auto create_plain(std::string_view client_id,
                           std::string_view node_uuid,
                           asio::io_context& ctx,
                           couchbase::core::origin origin,
                           std::shared_ptr<impl::bootstrap_state_listener> state_listener,
                           std::optional<std::string> bucket_name,
                           std::vector<protocol::hello_feature> known_features,
                           std::shared_ptr<stats::periodic_stats_collector> stats_collector)
    -> std::shared_ptr<mcbp_session_impl>
  {
    const auto sock_opts = make_tcp_socket_options(origin.options());
    return std::make_shared<mcbp_session_impl>(client_id,
                                               node_uuid,
                                               ctx,
                                               std::make_unique<plain_stream_impl>(ctx, sock_opts),
                                               std::move(origin),
                                               std::move(state_listener),
                                               std::move(bucket_name),
                                               std::move(known_features),
                                               std::move(stats_collector));
  }

  static auto create_tls(std::string_view client_id,
                         std::string_view node_uuid,
                         asio::io_context& ctx,
                         tls_context_provider& tls,
                         couchbase::core::origin origin,
                         std::shared_ptr<impl::bootstrap_state_listener> state_listener,
                         std::optional<std::string> bucket_name,
                         std::vector<protocol::hello_feature> known_features,
                         std::shared_ptr<stats::periodic_stats_collector> stats_collector)
    -> std::shared_ptr<mcbp_session_impl>
  {
    const auto sock_opts = make_tcp_socket_options(origin.options());
    return std::make_shared<mcbp_session_impl>(
      client_id,
      node_uuid,
      ctx,
      std::make_unique<tls_stream_impl>(ctx, tls, sock_opts),
      std::move(origin),
      std::move(state_listener),
      std::move(bucket_name),
      std::move(known_features),
      std::move(stats_collector));
  }

  void init_bootstrap_address()
  {
    if (!origin_.exhausted()) {
      auto preview = origin_;
      std::tie(bootstrap_hostname_, bootstrap_port_) = preview.next_address();
      bootstrap_port_number_ =
        gsl::narrow_cast<std::uint16_t>(std::stoul(bootstrap_port_, nullptr, 10));
      bootstrap_address_ = fmt::format("{}:{}", bootstrap_hostname_, bootstrap_port_);
    }
  }

  mcbp_session_impl(const mcbp_session_impl&) = delete;
  auto operator=(const mcbp_session_impl&) -> mcbp_session_impl& = delete;
  mcbp_session_impl(mcbp_session_impl&&) = delete;
  auto operator=(mcbp_session_impl&&) -> mcbp_session_impl& = delete;

  ~mcbp_session_impl() override
  {
    CB_LOG_DEBUG("{} destroy MCBP connection", log_prefix_);
    stop(retry_reason::do_not_retry);
  }

  [[nodiscard]] auto log_prefix() const -> std::string
  {
    if (bootstrapped_.load(std::memory_order_acquire)) {
      return log_prefix_;
    }
    const std::scoped_lock lock(session_info_mutex_);
    return log_prefix_;
  }

  [[nodiscard]] auto stats_recorder() const -> const std::shared_ptr<stats::stats_recorder>&
  {
    return stats_recorder_;
  }

  auto remote_address() const -> std::string
  {
    if (bootstrapped_.load(std::memory_order_acquire)) {
      return connection_endpoints_.remote_address_with_port;
    }
    const std::scoped_lock lock(session_info_mutex_);
    return connection_endpoints_.remote_address_with_port;
  }

  auto remote_hostname() const -> std::string
  {
    if (bootstrapped_.load(std::memory_order_acquire)) {
      return connection_endpoints_.remote_address;
    }
    const std::scoped_lock lock(session_info_mutex_);
    return connection_endpoints_.remote_address;
  }

  auto remote_port() const -> std::uint16_t
  {
    if (bootstrapped_.load(std::memory_order_acquire)) {
      return connection_endpoints_.remote.port();
    }
    const std::scoped_lock lock(session_info_mutex_);
    return connection_endpoints_.remote.port();
  }

  auto local_address() const -> std::string
  {
    if (bootstrapped_.load(std::memory_order_acquire)) {
      return connection_endpoints_.local_address_with_port;
    }
    const std::scoped_lock lock(session_info_mutex_);
    return connection_endpoints_.local_address_with_port;
  }

  [[nodiscard]] auto diag_info() const -> diag::endpoint_diag_info
  {
    const auto last_active_rep = last_active_.load(std::memory_order_relaxed);
    std::string remote{};
    std::string local{};
    if (bootstrapped_.load(std::memory_order_acquire)) {
      remote = connection_endpoints_.remote_address_with_port;
      local = connection_endpoints_.local_address_with_port;
    } else {
      const std::scoped_lock lock(session_info_mutex_);
      remote = connection_endpoints_.remote_address_with_port;
      local = connection_endpoints_.local_address_with_port;
    }
    return { service_type::key_value,
             id_,
             last_active_rep == 0
               ? std::nullopt
               : std::make_optional(std::chrono::duration_cast<std::chrono::microseconds>(
                   std::chrono::steady_clock::now() -
                   std::chrono::steady_clock::time_point{
                     std::chrono::steady_clock::duration{ last_active_rep } })),
             std::move(remote),
             std::move(local),
             state_,
             bucket_name_ };
  }

  auto new_sasl_context() -> sasl::ClientContext
  {
    return { [this] {
              return origin_.username();
            },
             [this] {
               auto credentials = origin_.credentials();
               if (credentials.uses_jwt()) {
                 return credentials.jwt_token;
               }
               return credentials.password;
             },
             origin_.credentials().sasl_mechanisms(is_tls_) };
  }

  void ping(const std::shared_ptr<diag::ping_reporter>& handler,
            std::optional<std::chrono::milliseconds> timeout)
  {
    const auto start = std::chrono::steady_clock::now();
    const auto deadline =
      saturating_steady_expiry(start, timeout.value_or(origin_.options().key_value_timeout));
    asio::dispatch(
      stream_->get_executor(), [self = this->shared_from_this(), handler, start, deadline]() {
        if (!self->bootstrapped_ || self->stopped_) {
          if (self->stats_collector_) {
            self->stats_collector_->count_error(service_type::key_value,
                                                self->last_bootstrap_error_.has_value()
                                                  ? self->last_bootstrap_error_->ec
                                                  : errc::common::service_not_available);
          }
          handler->report({
            service_type::key_value,
            self->id_,
            std::chrono::microseconds(0),
            self->remote_address(),
            self->local_address(),
            diag::ping_state::error,
            self->bucket_name_,
            self->last_bootstrap_error_.has_value()
              ? self->last_bootstrap_error_.value().error_message
              : "Bootstrap incomplete, cannot perform ping.",
          });
          return;
        }
        const auto now = std::chrono::steady_clock::now();
        if (deadline <= now) {
          const std::error_code ec = errc::common::unambiguous_timeout;
          if (self->stats_collector_) {
            self->stats_collector_->count_error(service_type::key_value, ec);
          }
          handler->report({
            service_type::key_value,
            self->id_,
            std::chrono::duration_cast<std::chrono::microseconds>(now - start),
            self->remote_address(),
            self->local_address(),
            diag::ping_state::timeout,
            self->bucket_name_,
            fmt::format("code={}, message={}, reason={}",
                        ec.value(),
                        ec.message(),
                        retry_reason::do_not_retry),
          });
          return;
        }
        protocol::client_request<protocol::mcbp_noop_request_body> req;
        const auto opaque = self->next_opaque();
        req.opaque(opaque);
        auto [it, _] = self->ping_timers_.try_emplace(opaque, self->stream_->get_executor());
        auto& timer = it->second;
        timer.expires_at(deadline);
        timer.async_wait([self, opaque](std::error_code ec) {
          const auto erased = self->ping_timers_.erase(opaque);
          if (ec == asio::error::operation_aborted || self->stopped_ || erased == 0) {
            return;
          }
          static_cast<void>(
            self->cancel(opaque, errc::common::unambiguous_timeout, retry_reason::do_not_retry));
        });
        self->write_and_subscribe(
          opaque,
          req.data(false),
          [start, sent = now, self, handler, opaque](
            std::error_code ec,
            retry_reason reason,
            io::mcbp_message&& msg,
            const std::optional<key_value_error_map_info>& /* error_info */) {
            asio::dispatch(self->stream_->get_executor(), [self, opaque]() {
              if (auto it = self->ping_timers_.find(opaque); it != self->ping_timers_.end()) {
                it->second.cancel();
                self->ping_timers_.erase(it);
              }
            });
            const auto completed = std::chrono::steady_clock::now();
            if (self->stats_recorder_) {
              stats::record_response(*self->stats_recorder_, msg, sent, completed);
              self->stats_collector_->count_error(service_type::key_value, ec);
            }
            diag::ping_state state = diag::ping_state::ok;
            std::optional<std::string> error{};
            if (ec) {
              if (ec == errc::common::unambiguous_timeout ||
                  ec == errc::common::ambiguous_timeout) {
                state = diag::ping_state::timeout;
              } else {
                state = diag::ping_state::error;
              }
              error.emplace(
                fmt::format("code={}, message={}, reason={}", ec.value(), ec.message(), reason));
            }
            handler->report({
              service_type::key_value,
              self->id_,
              std::chrono::duration_cast<std::chrono::microseconds>(completed - start),
              self->remote_address(),
              self->local_address(),
              state,
              self->bucket_name_,
              error,
            });
          });
      });
  }

  [[nodiscard]] auto context() const noexcept -> mcbp_context
  {
    return { supported_features_mask_.load(std::memory_order_acquire) };
  }

  void reauthenticate()
  {
    asio::dispatch(stream_->get_executor(), [self = shared_from_this()]() {
      if (!self->bootstrapped_ || self->stopped_) {
        CB_LOG_DEBUG("{} Cannot reauthenticate as trying to reauthenticate on non-bootstrapped or "
                     "stopped session",
                     self->log_prefix_);
        return;
      }

      if (self->reauth_in_progress_) {
        CB_LOG_DEBUG("{} Attempted to reauthenticate but reauthentication already in progress",
                     self->log_prefix_);
        return;
      }

      self->reauth_in_progress_ = true;

      auto sasl = self->new_sasl_context();
      protocol::client_request<protocol::sasl_auth_request_body> req;
      auto [sasl_code, sasl_payload] = sasl.start();
      req.opaque(self->next_opaque());
      req.body().mechanism(sasl.get_name());
      req.body().sasl_data(sasl_payload);

      CB_LOG_TRACE("{} starting reauthentication (opaque={}).", self->log_prefix_, req.opaque());

      const auto gen = ++self->reauth_gen_;
      self->reauth_deadline_.expires_at(
        saturating_steady_expiry(self->origin_.options().key_value_timeout));
      self->reauth_deadline_.async_wait([self, opaque = req.opaque(), gen](std::error_code ec) {
        if (ec == asio::error::operation_aborted || self->stopped_ || !self->reauth_in_progress_ ||
            gen != self->reauth_gen_) {
          return;
        }
        CB_LOG_DEBUG("{} Reauthentication timed out (opaque={}).", self->log_prefix_, opaque);
        if (self->cancel(opaque, errc::common::ambiguous_timeout, retry_reason::do_not_retry)) {
          return;
        }
        // No attempt is in flight: the request waits in retry_backoff_ and would be resent with no
        // deadline.
        self->connection_lost(
          errc::common::ambiguous_timeout,
          self->describe_reauthentication_failure(errc::common::ambiguous_timeout, {}));
        self->retry_backoff_.cancel();
        self->reauth_in_progress_ = false;
        self->stop(retry_reason::do_not_retry);
      });
      self->initiate_reauthenticate(std::move(req), gen);
    });
  }

  void initiate_reauthenticate(protocol::client_request<protocol::sasl_auth_request_body> req,
                               std::uint64_t gen)
  {
    auto opaque = req.opaque();
    auto data = req.data();
    write_and_subscribe(
      opaque,
      std::move(data),
      [self = shared_from_this(), req = std::move(req), gen](
        std::error_code ec,
        retry_reason reason,
        io::mcbp_message&& msg,
        const std::optional<key_value_error_map_info>& /* error_info */) -> void {
        if (ec == asio::error::operation_aborted || ec == errc::common::request_canceled) {
          self->reauth_in_progress_ = false;
          return;
        }

        key_value_status_code status = key_value_status_code::invalid;
        std::optional<key_value_error_map_info> error_code;
        if (protocol::is_valid_status(msg.header.status())) {
          status = static_cast<key_value_status_code>(msg.header.status());
        } else {
          error_code = self->decode_error_code(msg.header.status());
        }

        // A timeout completes the request with an empty message, whose status reads as success.
        if (!ec && status == key_value_status_code::success) {
          self->reauth_deadline_.cancel();
          self->reauth_in_progress_ = false;
          CB_LOG_DEBUG(
            "{} reauthentication succeeded (opaque={})", self->log_prefix_, req.opaque());
          return;
        }

        if (status == key_value_status_code::auth_continue) {
          self->reauth_deadline_.cancel();
          self->reauth_in_progress_ = false;
          CB_LOG_DEBUG("{} reauthentication received unexpected auth_continue (opaque={})",
                       self->log_prefix_,
                       req.opaque());
          return;
        }

        if (error_code && error_code.value().has_retry_attribute()) {
          reason = retry_reason::key_value_error_map_retry_indicated;
        } else {
          switch (status) {
            case key_value_status_code::temporary_failure:
              reason = retry_reason::key_value_temporary_failure;
            default:
              break;
          }
        }

        if (reason == retry_reason::do_not_retry || reason == retry_reason::unknown) {
          self->connection_lost(ec, self->describe_reauthentication_failure(ec, std::move(msg)));
          self->reauth_deadline_.cancel();
          self->reauth_in_progress_ = false;
          self->stop(retry_reason::do_not_retry);
          return;
        }

        CB_LOG_DEBUG("{} reauthentication failed (code={}, reason={}, opaque={}), scheduling retry",
                     self->log_prefix_,
                     ec.value(),
                     reason,
                     req.opaque());

        auto backoff = std::chrono::milliseconds(300);
        self->retry_backoff_.expires_at(saturating_steady_expiry(backoff));
        self->retry_backoff_.async_wait([self, req = req, gen](std::error_code ec) -> void {
          if (ec == asio::error::operation_aborted || self->stopped_ ||
              !self->reauth_in_progress_ || gen != self->reauth_gen_) {
            return;
          }
          self->initiate_reauthenticate(req, gen);
        });
      });
  }

  void update_credentials(cluster_credentials credentials)
  {
    origin_.update_credentials(std::move(credentials));
  }

  void set_network(std::string network)
  {
    const std::scoped_lock lock(config_mutex_);
    origin_.options().network = std::move(network);
  }

  [[nodiscard]] auto network() const -> std::string
  {
    const std::scoped_lock lock(config_mutex_);
    return origin_.options().network;
  }

  [[nodiscard]] auto has_usable_network_address(const topology::configuration& config) const -> bool
  {
    const std::scoped_lock lock(config_mutex_);
    return has_usable_network_address_locked(config);
  }

  // update_configuration() drops a config whose number of vbuckets differs from config_. A config
  // that the session or its bucket already covers is not newer.
  [[nodiscard]] auto is_newer_with_different_vbucket_count(
    const topology::configuration& config) const -> bool
  {
    const std::scoped_lock lock(config_mutex_);
    return config_ && config_->vbmap && config.vbmap &&
           config_->vbmap->size() != config.vbmap->size() && *config_ < config &&
           !applied_revision_->covers(config.revision());
  }

  void bootstrap(
    utils::movable_function<void(std::error_code, topology::configuration)>&& callback,
    bool retry_on_bucket_not_found = false,
    std::map<std::string, std::shared_ptr<std::atomic<std::size_t>>> connect_attempts = {})
  {
    connect_attempts_by_address_ = std::move(connect_attempts);
    {
      std::unique_lock lock(bootstrap_callback_mutex_);
      if (stopped_) {
        lock.unlock();
        if (callback) {
          callback(errc::common::request_canceled, {});
        }
        return;
      }
      bootstrap_callback_ = std::move(callback);
    }
    const auto deadline = saturating_steady_expiry(origin_.options().bootstrap_timeout);
    asio::dispatch(
      stream_->get_executor(), [self = shared_from_this(), retry_on_bucket_not_found, deadline]() {
        if (self->stopped_) {
          return;
        }
        self->retry_bootstrap_on_bucket_not_found_ = retry_on_bucket_not_found;
        self->bootstrap_deadline_.expires_at(deadline);
        self->bootstrap_deadline_.async_wait([self](std::error_code ec) {
          if (ec == asio::error::operation_aborted || self->stopped_ || self->bootstrapped_) {
            return;
          }
          if (!ec) {
            ec = errc::common::unambiguous_timeout;
          }
          if (self->state_listener_) {
            self->state_listener_->report_bootstrap_error(
              fmt::format("{}:{}", self->bootstrap_hostname_, self->bootstrap_port_), ec);
          }
          self->connection_lost(errc::common::unambiguous_timeout);
          if (auto h = self->take_bootstrap_callback(); h) {
            h(ec, {});
          }
          self->stop(retry_reason::do_not_retry);
        });
        self->initiate_bootstrap();
      });
  }

  void initiate_bootstrap()
  {
    if (stopped_) {
      return;
    }
    const auto gen = ++attempt_gen_;
    bootstrapped_ = false;
    if (auto handler = std::move(bootstrap_handler_); handler) {
      last_bootstrap_error_ = handler->last_bootstrap_error();
    }
    state_ = diag::endpoint_state::connecting;
    if (stream_->is_open()) {
      return stream_->close(
        [self = shared_from_this(), old_id = stream_->id(), gen](std::error_code) {
          if (self->stopped_ || gen != self->attempt_gen_) {
            return;
          }
          CB_LOG_DEBUG(R"({} reopened socket connection "{}" -> "{}", host="{}", port={})",
                       self->log_prefix_,
                       old_id,
                       self->stream_->id(),
                       logger::system_data(self->bootstrap_hostname_),
                       logger::system_data(self->bootstrap_port_));
          return self->initiate_bootstrap();
        });
    }
    if (origin_.exhausted()) {
      const auto backoff = kv_reconnect_backoff(reconnect_attempts_++);
      CB_LOG_DEBUG("{} reached the end of list of bootstrap nodes, waiting for {}ms before restart",
                   log_prefix_,
                   backoff.count());
      retry_backoff_.expires_at(saturating_steady_expiry(backoff));
      retry_backoff_.async_wait([self = shared_from_this(), gen](std::error_code ec) mutable {
        if (ec == asio::error::operation_aborted || self->stopped_ || gen != self->attempt_gen_) {
          return;
        }
        self->origin_.restart();
        self->initiate_bootstrap();
      });
      return;
    }
    auto [next_hostname, next_port] = origin_.next_address();
    {
      const std::scoped_lock lock(session_info_mutex_);
      if (next_hostname != bootstrap_hostname_ || next_port != bootstrap_port_) {
        bootstrap_hostname_ = std::move(next_hostname);
        bootstrap_port_ = std::move(next_port);
        bootstrap_port_number_ =
          gsl::narrow_cast<std::uint16_t>(std::stoul(bootstrap_port_, nullptr, 10));
        bootstrap_address_ = fmt::format("{}:{}", bootstrap_hostname_, bootstrap_port_);
      }
      log_prefix_ = fmt::format("[{}/{}/{}/{}] <{}>",
                                client_id_,
                                id_,
                                stream_->log_prefix(),
                                log_prefix_bucket_name(),
                                logger::system_data(bootstrap_address_));
    }
    CB_LOG_DEBUG("{} attempt to establish MCBP connection", log_prefix_);
    auto& counter = connect_attempts_by_address_[bootstrap_address_];
    if (!counter) {
      counter = std::make_shared<std::atomic<std::size_t>>(0);
    }
    connect_attempts_ = counter;
    attempt_ = ++*connect_attempts_;
    stage_ = connection_stage::tcp;
    stage_since_ = std::chrono::steady_clock::now();

    resolve_deadline_.expires_at(saturating_steady_expiry(origin_.options().resolve_timeout));
    resolve_deadline_.async_wait([self = shared_from_this(), gen](const auto ec) {
      if (ec == asio::error::operation_aborted || self->stopped_ || gen != self->attempt_gen_) {
        return;
      }
      self->resolver_.cancel();
      if (self->state_listener_) {
        self->state_listener_->report_bootstrap_error(
          fmt::format("{}:{}", self->bootstrap_hostname_, self->bootstrap_port_),
          errc::common::unambiguous_timeout);
      }
      self->connection_lost(errc::common::unambiguous_timeout, "address resolution timed out");
      self->initiate_bootstrap();
    });
    async_resolve(origin_.options().use_ip_protocol,
                  resolver_,
                  bootstrap_hostname_,
                  bootstrap_port_,
                  [self = shared_from_this(), gen](auto ec, const auto& endpoints) {
                    self->on_resolve(ec, endpoints, gen);
                  });
  }

  [[nodiscard]] auto id() const -> const std::string&
  {
    return id_;
  }

  [[nodiscard]] auto node_uuid() const -> std::string
  {
    if (configured_.load(std::memory_order_acquire)) {
      return node_uuid_;
    }
    const std::scoped_lock lock(session_info_mutex_);
    return node_uuid_;
  }

  auto app_telemetry_recorder(app_telemetry_meter& meter, const std::string& bucket_name)
    -> std::shared_ptr<app_telemetry_value_recorder>
  {
    if (configured_.load(std::memory_order_acquire)) {
      return app_telemetry_recorder_cache_.value_recorder(meter, node_uuid_, bucket_name);
    }
    return app_telemetry_recorder_cache_.value_recorder(meter, node_uuid(), bucket_name);
  }

  [[nodiscard]] auto is_stopped() const -> bool
  {
    return stopped_;
  }

  [[nodiscard]] auto is_bootstrapped() const -> bool
  {
    return bootstrapped_;
  }

  void on_stop(utils::movable_function<void()> handler)
  {
    const std::scoped_lock lock(session_info_mutex_);
    on_stop_handler_ = std::move(handler);
  }

  void register_stop_waiter(utils::movable_function<void()> on_stopped)
  {
    if (!on_stopped) {
      return;
    }
    {
      const std::scoped_lock lock(stop_waiters_mutex_);
      if (!(strand_stopped_ && sync_stopped_)) {
        stop_waiters_.push_back(std::move(on_stopped));
        return;
      }
    }
    on_stopped();
  }

  void mark_stop_phase_done(bool strand_phase)
  {
    std::vector<utils::movable_function<void()>> waiters{};
    {
      const std::scoped_lock lock(stop_waiters_mutex_);
      if (strand_phase) {
        strand_stopped_ = true;
      } else {
        sync_stopped_ = true;
      }
      if (strand_stopped_ && sync_stopped_) {
        waiters.swap(stop_waiters_);
      }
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

  // close_reason completes the log line of a connection that is ready. With do_not_retry the line
  // says that the SDK closed it, with any other reason that it was lost.
  void stop(retry_reason reason,
            std::string close_reason = "no longer needed",
            utils::movable_function<void()> on_stopped = {})
  {
    if (stopped_) {
      register_stop_waiter(std::move(on_stopped));
      return;
    }

    if (reason == retry_reason::socket_closed_while_in_flight && !bootstrapped_ && !on_stopped) {
      // Dispatch close through the stream's strand to serialize with any in-flight on_connect
      // that may be reading plain_stream_impl::stream_ concurrently.
      return asio::dispatch(stream_->get_executor(), [self = shared_from_this()]() mutable -> void {
        if (self->stopped_) {
          return;
        }
        const auto gen = ++self->attempt_gen_;
        self->connection_deadline_.cancel();
        auto old_id = self->stream_->id();
        self->stream_->close(
          [self, old_id = std::move(old_id), gen](std::error_code) mutable -> void {
            if (self->stopped_ || gen != self->attempt_gen_) {
              return;
            }
            CB_LOG_DEBUG(
              R"({} reopened socket connection due to IO error, "{}" -> "{}", host="{}", port={})",
              self->log_prefix_,
              old_id,
              self->stream_->id(),
              logger::system_data(self->bootstrap_hostname_),
              logger::system_data(self->bootstrap_port_));
            return self->initiate_bootstrap();
          });
      });
    }

    if (stopped_.exchange(true)) {
      register_stop_waiter(std::move(on_stopped));
      return;
    }
    auto keep_alive = weak_from_this().lock();
    register_stop_waiter(std::move(on_stopped));
    struct sync_stop_guard {
      mcbp_session_impl* owner{ nullptr };
      bool finished{ false };
      void finish()
      {
        finished = true;
        owner->mark_stop_phase_done(/* strand_phase = */ false);
      }
      ~sync_stop_guard()
      {
        if (!finished && owner != nullptr) {
          try {
            owner->mark_stop_phase_done(/* strand_phase = */ false);
          } catch (const std::exception& e) {
            CB_LOG_WARNING("session stop completion threw during stack unwind: {}", e.what());
          } catch (...) {
            CB_LOG_WARNING("session stop completion threw unknown exception during stack unwind");
          }
        }
      }
    };
    sync_stop_guard sync_guard{ this };

    state_ = diag::endpoint_state::disconnecting;
    std::string stop_log_prefix;
    {
      const std::scoped_lock lock(session_info_mutex_);
      stop_log_prefix = log_prefix_;
    }
    CB_LOG_DEBUG("{} stop MCBP connection, reason={}", stop_log_prefix, reason);
    // Serialize timer cancellation, resolver cancellation, handler teardown, and stream close on
    // the stream strand.
    if (keep_alive) {
      asio::dispatch(stream_->get_executor(),
                     [self = keep_alive, reason, why = std::move(close_reason)]() -> void {
                       if (self->stage_ == connection_stage::ready) {
                         self->log_connection_end(reason != retry_reason::do_not_retry, why);
                       }
                       self->stage_ = connection_stage::none;
                       ++self->attempt_gen_;
                       ++self->reauth_gen_;
                       self->reauth_in_progress_ = false;
                       self->bootstrap_deadline_.cancel();
                       self->resolve_deadline_.cancel();
                       self->connection_deadline_.cancel();
                       self->reauth_deadline_.cancel();
                       self->retry_backoff_.cancel();
                       for (auto& [_, timer] : self->ping_timers_) {
                         timer.cancel();
                       }
                       self->ping_timers_.clear();
                       self->resolver_.cancel();
                       if (auto h = std::move(self->bootstrap_handler_); h) {
                         h->stop();
                       }
                       if (auto h = std::move(self->handler_); h) {
                         h->stop();
                       }
                       self->stream_->close([self](std::error_code) -> void {
                         self->mark_stop_phase_done(/* strand_phase = */ true);
                       });
                     });
    } else {
      mark_stop_phase_done(/* strand_phase = */ true);
    }
    const std::error_code ec = errc::common::request_canceled;
    if (!bootstrapped_) {
      if (auto h = take_bootstrap_callback(); h) {
        h(ec, {});
      }
    }
    {
      // Drain under the lock, then invoke the handlers after releasing it: a command handler may
      // re-enter the session (as cancel() documents), so running one while holding
      // command_handlers_mutex_ could deadlock during shutdown.
      auto cancelled = [this] {
        const std::scoped_lock lock(command_handlers_mutex_);
        config_fetch_results_.clear();
        return command_handlers_.drain();
      }();
      for (auto& [opaque, handler] : cancelled) {
        if (handler) {
          CB_LOG_DEBUG("{} MCBP cancel operation during session close, opaque={}, ec={}",
                       stop_log_prefix,
                       opaque,
                       ec.message());
          auto fun = std::move(handler);
          fun(ec, reason, {}, {});
        }
      }
    }
    {
      // Drain under operations_mutex_ and release it before invoking handlers: handle_response()
      // acquires queue_request::processing_mutex_ (and invokes retry_strategy::retry_after() and
      // user callbacks), while queue_request::internal_cancel() acquires processing_mutex_ before
      // calling remove_request() (operations_mutex_).
      auto operations = [this] {
        const std::scoped_lock lock(operations_mutex_);
        return std::exchange(operations_, {});
      }();
      auto self_snapshot = weak_from_this().lock();
      for (auto& [opaque, operation] : operations) {
        auto& [request, handler] = operation;
        if (request) {
          operation_map* expected = this;
          request->waiting_in_.compare_exchange_strong(expected, nullptr);
        }
        if (handler) {
          CB_LOG_DEBUG("{} MCBP cancel operation during session close, opaque={}, ec={}",
                       stop_log_prefix,
                       opaque,
                       ec.message());
          auto session_opt = self_snapshot
                               ? std::optional<io::mcbp_session>{ std::in_place, self_snapshot }
                               : std::nullopt;
          handler->handle_response(std::move(request), std::move(session_opt), ec, reason, {}, {});
        }
      }
    }
    utils::movable_function<void()> on_stop{};
    std::vector<std::weak_ptr<applied_revision::pending_claim>> pending_claims{};
    config_push_handler dropped_push_handler{};
    {
      const std::scoped_lock lock(session_info_mutex_);
      config_listeners_.clear();
      dropped_push_handler = std::move(config_push_handler_);
      pending_claims = std::move(pending_revision_claims_);
      on_stop = std::move(on_stop_handler_);
    }
    for (const auto& weak_claim : pending_claims) {
      if (auto claim = weak_claim.lock(); claim != nullptr) {
        claim->release();
      }
    }
    state_ = diag::endpoint_state::disconnected;
    if (on_stop) {
      on_stop();
    }
    sync_guard.finish();
  }

  void write(std::vector<std::byte>&& buf)
  {
    if (stopped_) {
      return;
    }
    CB_LOG_TRACE("{} MCBP send {}", log_prefix_, mcbp_header_view(buf));
    output_queue_.stage(std::move(buf));
  }

  void write_priority(std::vector<std::byte>&& buf)
  {
    if (stopped_) {
      return;
    }
    CB_LOG_TRACE("{} MCBP send (priority) {}", log_prefix_, mcbp_header_view(buf));
    output_queue_.stage_priority(std::move(buf));
  }

  void flush()
  {
    if (stopped_) {
      return;
    }
    // Only post when the queue was idle; while a write is scheduled or in flight the completion
    // handler re-drives do_write, so an extra post would be wasted work on the hot path.
    if (output_queue_.mark_for_dispatch()) {
      asio::post(stream_->get_executor(), [self = shared_from_this()]() {
        self->do_write();
      });
    }
  }

  void write_and_flush(std::vector<std::byte>&& buf)
  {
    if (stopped_) {
      return;
    }
    CB_LOG_TRACE("{} MCBP send {}", log_prefix(), mcbp_header_view(buf));
    // Stage the buffer and post do_write only on the idle -> scheduled transition (single lock).
    if (output_queue_.enqueue(std::move(buf))) {
      asio::post(stream_->get_executor(), [self = shared_from_this()]() {
        self->do_write();
      });
    }
  }

  void write_priority_and_flush(std::vector<std::byte>&& buf)
  {
    if (stopped_) {
      return;
    }
    CB_LOG_TRACE("{} MCBP send (priority) {}", log_prefix(), mcbp_header_view(buf));
    if (output_queue_.enqueue_priority(std::move(buf))) {
      asio::post(stream_->get_executor(), [self = shared_from_this()]() {
        self->do_write();
      });
    }
  }

  void remove_request(std::shared_ptr<mcbp::queue_request> request) override
  {
    const std::scoped_lock lock(operations_mutex_);
    if (auto iter = operations_.find(request->opaque_); iter != operations_.end()) {
      operations_.erase(iter);
    }
  }

  [[nodiscard]] auto enqueue_request(std::uint32_t opaque,
                                     const std::shared_ptr<mcbp::queue_request>& request,
                                     const std::shared_ptr<response_handler>& handler) -> bool
  {
    const std::scoped_lock lock(operations_mutex_);
    if (stopped_.load(std::memory_order_acquire)) {
      return false;
    }
    request->waiting_in_ = this;
    operations_.try_emplace(opaque, request, handler);
    return true;
  }

  // A response carries the opcode of its request. If it does not, the responses on this connection
  // can no longer be matched to requests.
  void close_on_opcode_mismatch(protocol::client_opcode actual, protocol::client_opcode expected)
  {
    connection_lost(errc::network::protocol_error,
                    fmt::format("{} in response to {}", actual, expected));
    stop(retry_reason::socket_closed_while_in_flight);
  }

  // Call it before acting on a status that affects the whole session. stop() completes the request
  // that waits for the opaque.
  [[nodiscard]] auto close_if_opcode_differs(protocol::client_opcode opcode, std::uint32_t opaque)
    -> bool
  {
    std::optional<protocol::client_opcode> expected{};
    {
      const std::scoped_lock lock(command_handlers_mutex_);
      expected = command_handlers_.find_tag(opaque);
    }
    if (!expected) {
      const std::scoped_lock lock(operations_mutex_);
      if (auto it = operations_.find(opaque); it != operations_.end() && it->second.first) {
        expected = it->second.first->command_;
      }
    }
    if (!expected || *expected == opcode) {
      return false;
    }
    close_on_opcode_mismatch(opcode, *expected);
    return true;
  }

  auto handle_request(protocol::client_opcode opcode,
                      std::uint16_t status,
                      std::uint32_t opaque,
                      mcbp_message&& msg) -> bool
  {
    // On a mismatch the request stays registered, and stop() completes it.
    std::optional<protocol::client_opcode> expected{};
    // handle request old style
    command_handler fun{};
    {
      const std::scoped_lock lock(command_handlers_mutex_);
      expected = command_handlers_.find_tag(opaque);
      if (expected == opcode) {
        fun = command_handlers_.take(opaque);
      }
    }

    auto reason = status == static_cast<std::uint16_t>(key_value_status_code::not_my_vbucket)
                    ? retry_reason::key_value_not_my_vbucket
                    : retry_reason::do_not_retry;
    if (fun) {
      fun(protocol::map_status_code(opcode, status),
          reason,
          std::move(msg),
          decode_error_code(status));
      return true;
    }

    // handle request new style
    std::shared_ptr<mcbp::queue_request> request{};
    std::shared_ptr<response_handler> handler{};
    {
      const std::scoped_lock lock(operations_mutex_);
      if (auto pair = operations_.find(opaque); pair != operations_.end() && pair->second.first) {
        expected = pair->second.first->command_;
        if (expected == opcode) {
          request = pair->second.first;
          handler = pair->second.second;
          if (!request->persistent_) {
            operations_.erase(pair);
            operation_map* expected_map = this;
            request->waiting_in_.compare_exchange_strong(expected_map, nullptr);
          }
        }
      }
    }
    if (request) {
      handler->handle_response(std::move(request),
                               io::mcbp_session(shared_from_this()),
                               protocol::map_status_code(opcode, status),
                               reason,
                               std::move(msg),
                               decode_error_code(status));
      return true;
    }
    if (expected && *expected != opcode) {
      close_on_opcode_mismatch(opcode, *expected);
      return true;
    }
    return false;
  }

  void write_and_subscribe(const std::shared_ptr<mcbp::queue_request>& request,
                           const std::shared_ptr<response_handler>& handler)
  {
    auto opaque = request->opaque_;
    auto data = codec_.encode_packet(*request);
    if (!data) {
      CB_LOG_DEBUG("unable to encode packet. opaque={}, ec={}", opaque, data.error().message());
      request->try_callback({}, data.error());
      return;
    }

    if (stopped_.load(std::memory_order_acquire)) {
      CB_LOG_WARNING("cancel operation while trying to write to closed mcbp session, opaque={}",
                     opaque);
      handler->handle_response(request,
                               io::mcbp_session(shared_from_this()),
                               errc::common::request_canceled,
                               retry_reason::socket_closed_while_in_flight,
                               {},
                               {});
      return;
    }
    if (request->stats_collector_) {
      request->begin_attempt(stats_recorder_);
    }
    if (!enqueue_request(opaque, request, handler)) {
      CB_LOG_WARNING("cancel operation while trying to write to closed mcbp session, opaque={}",
                     opaque);
      handler->handle_response(request,
                               io::mcbp_session(shared_from_this()),
                               errc::common::request_canceled,
                               retry_reason::socket_closed_while_in_flight,
                               {},
                               {});
      return;
    }
    if (bootstrapped_ && stream_->is_open()) {
      write_and_flush(std::move(data.value()));
    } else {
      CB_LOG_DEBUG("{} the stream is not ready yet, put the message into pending buffer, opaque={}",
                   log_prefix(),
                   opaque);
      const std::scoped_lock lock(pending_buffer_mutex_);
      if (bootstrapped_ && stream_->is_open()) {
        write_and_flush(std::move(data.value()));
      } else {
        pending_buffer_.emplace_back(data.value());
      }
    }
  }

  void write_and_subscribe(std::uint32_t opaque,
                           std::vector<std::byte>&& data,
                           command_handler&& handler,
                           bool priority = false)
  {
    if (stopped_.load(std::memory_order_acquire)) {
      CB_LOG_WARNING("{} MCBP cancel operation, while trying to write to closed session, opaque={}",
                     log_prefix(),
                     opaque);
      handler(errc::common::request_canceled, retry_reason::socket_closed_while_in_flight, {}, {});
      return;
    }
    if (!bootstrapped_ && before_subscribe_) {
      before_subscribe_(opaque);
    }
    command_handler rejected{};
    const auto request_opcode = static_cast<protocol::client_opcode>(data.at(1));
    {
      const std::scoped_lock lock(command_handlers_mutex_);
      if (stopped_.load(std::memory_order_acquire)) {
        rejected = std::move(handler);
      } else {
        command_handlers_.insert(opaque, std::move(handler), request_opcode);
      }
    }
    if (rejected) {
      CB_LOG_WARNING("{} MCBP cancel operation, while trying to write to closed session, opaque={}",
                     log_prefix(),
                     opaque);
      rejected(errc::common::request_canceled, retry_reason::socket_closed_while_in_flight, {}, {});
      return;
    }
    auto send = [this, priority](std::vector<std::byte>&& frame) {
      if (priority) {
        write_priority_and_flush(std::move(frame));
      } else {
        write_and_flush(std::move(frame));
      }
    };
    if (bootstrapped_ && stream_->is_open()) {
      send(std::move(data));
    } else {
      CB_LOG_DEBUG("{} the stream is not ready yet, put the message into pending buffer, opaque={}",
                   log_prefix(),
                   opaque);
      const std::scoped_lock lock(pending_buffer_mutex_);
      if (bootstrapped_ && stream_->is_open()) {
        send(std::move(data));
      } else if (priority) {
        pending_priority_buffer_.emplace_back(std::move(data));
      } else {
        pending_buffer_.emplace_back(std::move(data));
      }
    }
  }

  void fetch_cluster_config(std::uint32_t opaque,
                            std::optional<topology::configuration::revision_id> known_version,
                            config_fetch_handler&& handler)
  {
    protocol::client_request<protocol::get_cluster_config_request_body> req;
    req.opaque(opaque);
    if (known_version.has_value() &&
        supports_feature(protocol::hello_feature::get_cluster_config_with_known_version)) {
      req.body().known_version(*known_version);
    }
    if (stopped_) {
      CB_LOG_WARNING("{} MCBP cancel operation, while trying to write to closed session, opaque={}",
                     log_prefix(),
                     opaque);
      handler(config_fetch_result{ errc::common::request_canceled, false, std::nullopt });
      return;
    }
    auto slot = std::make_shared<std::optional<topology::configuration>>();
    bool inserted{ false };
    {
      const std::scoped_lock lock(command_handlers_mutex_);
      if (!stopped_.load(std::memory_order_acquire)) {
        config_fetch_results_.insert_or_assign(opaque, slot);
        inserted = true;
      }
    }
    if (!inserted) {
      CB_LOG_WARNING("{} MCBP cancel operation, while trying to write to closed session, opaque={}",
                     log_prefix(),
                     opaque);
      handler(config_fetch_result{ errc::common::request_canceled, false, std::nullopt });
      return;
    }
    write_and_subscribe(
      opaque,
      req.data(),
      [handler = std::move(handler), slot = std::move(slot)](
        std::error_code ec,
        retry_reason /* reason */,
        io::mcbp_message&& msg,
        const std::optional<key_value_error_map_info>& /* error_info */) mutable {
        const bool wire_success =
          msg.header.magic != 0 &&
          msg.header.status() == static_cast<std::uint16_t>(key_value_status_code::success);
        handler(config_fetch_result{ ec, wire_success, std::move(*slot) });
      },
      /*priority=*/true);
  }

  [[nodiscard]] auto discard(std::uint32_t opaque) -> bool
  {
    std::unique_lock lock(command_handlers_mutex_);
    config_fetch_results_.erase(opaque);
    auto fun = command_handlers_.take(opaque);
    // Destroyed after the lock is released: the handler's captures may re-enter the session.
    lock.unlock();
    return static_cast<bool>(fun);
  }

  [[nodiscard]] auto cancel(std::uint32_t opaque, std::error_code ec, retry_reason reason) -> bool
  {
    if (stopped_) {
      return false;
    }
    std::unique_lock lock(command_handlers_mutex_);
    config_fetch_results_.erase(opaque);
    auto fun = command_handlers_.take(opaque);
    if (!fun) {
      return false;
    }
    CB_LOG_DEBUG("{} MCBP cancel operation, opaque={}, ec={} ({})",
                 log_prefix(),
                 opaque,
                 ec.value(),
                 ec.message());
    // Release before invoking the handler: it must not run while holding the command-handlers
    // lock (it may re-enter the session), and the unique_lock guarantees the mutex is freed on
    // every path -- including an early return or an exception before this point.
    lock.unlock();
    fun(ec, reason, {}, {});
    return true;
  }

  [[nodiscard]] auto supports_feature(protocol::hello_feature feature) -> bool
  {
    const auto mask = supported_features_mask_.load(std::memory_order_acquire);
    return (mask & feature_mask_bit(feature)) != 0;
  }

  void on_before_subscribe(std::function<void(std::uint32_t)> hook)
  {
    before_subscribe_ = std::move(hook);
  }

  [[nodiscard]] auto pending_frames() -> std::vector<std::vector<std::byte>>
  {
    const std::scoped_lock lock(pending_buffer_mutex_);
    std::vector<std::vector<std::byte>> frames;
    frames.reserve(pending_priority_buffer_.size() + pending_buffer_.size());
    frames.insert(frames.end(), pending_priority_buffer_.begin(), pending_priority_buffer_.end());
    frames.insert(frames.end(), pending_buffer_.begin(), pending_buffer_.end());
    return frames;
  }

  [[nodiscard]] auto pending_opcodes() -> std::vector<protocol::client_opcode>
  {
    const std::scoped_lock lock(pending_buffer_mutex_);
    std::vector<protocol::client_opcode> opcodes;
    opcodes.reserve(pending_priority_buffer_.size() + pending_buffer_.size());
    for (const auto& buffer : pending_priority_buffer_) {
      // The second byte of a request header is its opcode.
      opcodes.push_back(static_cast<protocol::client_opcode>(buffer.at(1)));
    }
    for (const auto& buffer : pending_buffer_) {
      // The second byte of a request header is its opcode.
      opcodes.push_back(static_cast<protocol::client_opcode>(buffer.at(1)));
    }
    return opcodes;
  }

  [[nodiscard]] auto supported_features() const -> std::vector<protocol::hello_feature>
  {
    const std::scoped_lock lock(session_info_mutex_);
    return supported_features_;
  }

  [[nodiscard]] auto supports_gcccp() const -> bool
  {
    return supports_gcccp_;
  }

  auto config() const -> std::optional<topology::configuration>
  {
    const std::scoped_lock lock(config_mutex_);
    if (config_) {
      return *config_;
    }
    return std::nullopt;
  }

  [[nodiscard]] auto has_config() const -> bool
  {
    return configured_;
  }

  [[nodiscard]] auto config() -> topology::configuration
  {
    const std::scoped_lock lock(config_mutex_);
    if (config_) {
      return *config_;
    }
    return {};
  }

  [[nodiscard]] auto index() const -> std::size_t
  {
    const std::scoped_lock lock(config_mutex_);
    Expects(config_ != nullptr);
    return config_->index_for_this_node();
  }

  [[nodiscard]] auto bootstrap_address() const -> std::string
  {
    if (bootstrapped_.load(std::memory_order_acquire)) {
      return bootstrap_address_;
    }
    const std::scoped_lock lock(session_info_mutex_);
    return bootstrap_address_;
  }

  void set_bootstrap_address(std::string address)
  {
    const std::scoped_lock lock(session_info_mutex_);
    bootstrap_address_ = std::move(address);
  }

  [[nodiscard]] auto bootstrap_hostname() const -> std::string
  {
    if (bootstrapped_.load(std::memory_order_acquire)) {
      return bootstrap_hostname_;
    }
    const std::scoped_lock lock(session_info_mutex_);
    return bootstrap_hostname_;
  }

  [[nodiscard]] auto bootstrap_port() const -> std::string
  {
    if (bootstrapped_.load(std::memory_order_acquire)) {
      return bootstrap_port_;
    }
    const std::scoped_lock lock(session_info_mutex_);
    return bootstrap_port_;
  }

  [[nodiscard]] auto bootstrap_port_number() const -> std::uint16_t
  {
    if (bootstrapped_.load(std::memory_order_acquire)) {
      return bootstrap_port_number_;
    }
    const std::scoped_lock lock(session_info_mutex_);
    return bootstrap_port_number_;
  }

  [[nodiscard]] auto canonical_hostname() const -> std::string
  {
    if (configured_.load(std::memory_order_acquire)) {
      return canonical_hostname_;
    }
    const std::scoped_lock lock(session_info_mutex_);
    return canonical_hostname_;
  }

  [[nodiscard]] auto canonical_port_number() const -> std::uint16_t
  {
    if (configured_.load(std::memory_order_acquire)) {
      return canonical_port_number_;
    }
    const std::scoped_lock lock(session_info_mutex_);
    return canonical_port_number_;
  }

  [[nodiscard]] auto next_opaque() -> std::uint32_t
  {
    return ++opaque_;
  }

  auto decode_error_code(std::uint16_t code) -> std::optional<key_value_error_map_info>
  {
    if (error_map_) {
      auto info = error_map_->errors.find(code);
      if (info != error_map_->errors.end()) {
        return info->second;
      }
    }
    return {};
  }

  [[nodiscard]] auto is_conn_state_invalidated(std::uint16_t status) -> bool
  {
    if (status == static_cast<std::uint16_t>(key_value_status_code::success)) {
      return false;
    }
    const auto info = decode_error_code(status);
    return info.has_value() && info->has_conn_state_invalidated_attribute();
  }

  void invalidate_and_stop(protocol::client_opcode opcode,
                           std::uint16_t status,
                           std::uint32_t opaque,
                           io::mcbp_message&& msg)
  {
    if (close_if_opcode_differs(opcode, opaque)) {
      return;
    }
    // Extract the affected operation before stop() so stop() removes this dead session from the
    // bucket first and cancels unrelated in-flight operations with socket_closed_while_in_flight.
    // NO_BUCKET means no bucket was selected on this connection, so retrying on a fresh session is
    // safe; other conn-state-invalidated responses preserve their wire status and error-map
    // attributes so normal retry rules decide.
    command_handler fun{};
    {
      const std::scoped_lock lock(command_handlers_mutex_);
      fun = command_handlers_.take(opaque);
    }
    std::shared_ptr<mcbp::queue_request> request{};
    std::shared_ptr<response_handler> handler{};
    if (!fun) {
      const std::scoped_lock lock(operations_mutex_);
      if (auto pair = operations_.find(opaque); pair != operations_.end() && pair->second.first) {
        request = pair->second.first;
        handler = pair->second.second;
        operations_.erase(pair);
        operation_map* expected = this;
        request->waiting_in_.compare_exchange_strong(expected, nullptr);
      }
    }
    const auto error_info = decode_error_code(status);
    if (opcode == protocol::client_opcode::sasl_auth) {
      // A copy, because msg is passed on to the handler below.
      io::mcbp_message copy{};
      copy.header = msg.header;
      copy.body = msg.body;
      connection_lost(errc::network::protocol_error,
                      describe_reauthentication_failure({}, std::move(copy)));
    } else {
      connection_lost(
        errc::network::protocol_error,
        fmt::format("{} in response to {}", protocol::status_to_string(status), opcode));
    }
    stop(retry_reason::socket_closed_while_in_flight);
    const bool is_no_bucket =
      status == static_cast<std::uint16_t>(key_value_status_code::no_bucket);
    const auto ec =
      is_no_bucket ? errc::common::request_canceled : protocol::map_status_code(opcode, status);
    const auto reason =
      is_no_bucket ? retry_reason::socket_not_available : retry_reason::do_not_retry;
    if (fun) {
      fun(ec,
          reason,
          is_no_bucket ? io::mcbp_message{} : std::move(msg),
          is_no_bucket ? std::nullopt : error_info);
    } else if (request && handler) {
      handler->handle_response(std::move(request),
                               io::mcbp_session(shared_from_this()),
                               ec,
                               reason,
                               is_no_bucket ? io::mcbp_message{} : std::move(msg),
                               is_no_bucket ? std::nullopt : error_info);
    }
  }

  void on_configuration_update(std::shared_ptr<config_listener> handler)
  {
    const std::scoped_lock lock(session_info_mutex_);
    config_listeners_.emplace_back(std::move(handler));
  }

  void on_config_push(config_push_handler handler)
  {
    const std::scoped_lock lock(session_info_mutex_);
    if (stopped_) {
      return;
    }
    config_push_handler_ = std::move(handler);
  }

  void handle_cluster_map_change_notification(mcbp_message&& msg)
  {
    if (stopped_) {
      return;
    }
    const protocol::cmd_info info{ bootstrap_hostname_, bootstrap_port_number_ };
    protocol::server_request<protocol::cluster_map_change_notification_request_body> req(
      std::move(msg), info);
    if (!req.body().valid()) {
      CB_LOG_DEBUG("{} ignoring malformed cluster_map_change_notification frame", log_prefix_);
      return;
    }
    if (const auto& text = req.body().config_text(); text.has_value()) {
      if (origin_.options().dump_configuration) {
        CB_LOG_TRACE(
          "{} configuration from cluster_map_change_notification request "
          "(size={}, endpoint=\"{}\"), {}",
          log_prefix_,
          text->size(),
          logger::system_data(fmt::format("{}:{}", info.endpoint_address, info.endpoint_port)),
          // an opt-in dump, it exists to show the exact bytes. That is the
          // "none at all" case of the rule in redaction.hxx.
          logger::not_redacted(*text));
      }
      if (accepts_pushed_configuration(req.body())) {
        std::optional<topology::configuration> config = req.body().config();
        if (config.has_value() && configuration_belongs_to_session(config->bucket, bucket_name_)) {
          static_cast<void>(
            update_configuration(with_source(std::move(config.value()), info, true, *text)));
        } else if (config.has_value()) {
          log_dropped_configuration(with_source(std::move(config.value()), info, true, *text));
          CB_LOG_DEBUG("{} received a pushed configuration that does not name the bucket "
                       "of its notification, ignoring",
                       log_prefix_);
        } else if (const auto& error = req.body().parse_error(); error.has_value()) {
          topology::log_unparsable_config(
            bucket_name_, info.endpoint_address, info.endpoint_port, true, error.value(), *text);
        }
      }
      return;
    }

    config_push_handler handler{};
    {
      const std::scoped_lock lock(session_info_mutex_);
      handler = config_push_handler_;
    }
    if (handler) {
      handler(req.body().bucket(), req.body().revision());
    }
  }

  void share_applied_revision(std::shared_ptr<applied_revision> revision)
  {
    const std::scoped_lock lock(config_mutex_);
    applied_revision_ = revision ? std::move(revision) : std::make_shared<applied_revision>();
    applied_revision_generation_ = applied_revision_->generation();
  }

  // Checked before the body is parsed, because parsing a cluster map is what costs the I/O
  // thread time.
  [[nodiscard]] auto accepts_pushed_configuration(
    const protocol::cluster_map_change_notification_request_body& body) const -> bool
  {
    // Full push frames with 16-byte extras carry (epoch, rev) directly; legacy 4-byte full push
    // frames carry protocol_revision, so revision extraction defers to the JSON body.
    auto rev = (body.extras_size() == 16) ? body.revision()
                                          : std::optional<topology::configuration::revision_id>{};
    if (!rev.has_value() && body.config_text().has_value()) {
      const auto notification_bucket =
        body.bucket().empty() ? std::optional<std::string>{} : std::optional{ body.bucket() };
      if (configuration_belongs_to_session(notification_bucket, bucket_name_)) {
        const std::optional<std::string_view> expected_bucket =
          bucket_name_.has_value() ? std::optional<std::string_view>{ *bucket_name_ }
                                   : std::nullopt;
        rev = protocol::scan_config_revision(body.config_text().value(), expected_bucket);
      }
    }
    bool may_apply = false;
    {
      const std::scoped_lock lock(config_mutex_);
      may_apply = pushed_configuration_may_apply(body.bucket(), rev, bucket_name_, config_.get()) &&
                  !applied_revision_->covers(rev);
    }
    if (!may_apply) {
      CB_LOG_TRACE("{} ignoring pushed configuration without parsing it (bucket=\"{}\", rev={})",
                   log_prefix_,
                   logger::metadata(body.bucket()),
                   rev ? topology::revision_text(*rev) : "(none)");
    } else {
      CB_LOG_TRACE("{} parsing pushed configuration (bucket=\"{}\", rev={})",
                   log_prefix_,
                   logger::metadata(body.bucket()),
                   rev ? topology::revision_text(*rev) : "(none)");
    }
    return may_apply;
  }

  void log_dropped_configuration(const topology::configuration& config)
  {
    if (stopped_) {
      return;
    }
    log_dropped_configuration(std::unique_lock(config_mutex_), config);
  }

  // Logs a config that makes the bootstrap fail. It is not compared with config_, which can hold a
  // config that the server pushed during the bootstrap and that no listener received.
  void log_dropped_bootstrap_configuration(const topology::configuration& config)
  {
    if (stopped_) {
      return;
    }
    std::unique_lock lock(config_mutex_);
    const auto claim = applied_revision_->record_dropped(config, applied_revision_generation_);
    // Release the lock before logging, because a log callback can call the SDK.
    lock.unlock();
    if (claim.should_log) {
      topology::log_dropped_config(bucket_name_, claim.previous.get(), config);
    }
  }

  void enable_missing_network_warning()
  {
    warn_missing_network_ = true;
  }

  // RFC 0087 "Network type selection". The bootstrap repeats, so only a config newer than the last
  // one warned about logs the line. A logging failure does not change how the bootstrap ends.
  void warn_missing_network(const topology::configuration& config)
  {
    if (!warn_missing_network_ || stopped_) {
      return;
    }
    {
      const auto rev = config.revision();
      const std::scoped_lock lock(config_mutex_);
      if (last_missing_network_rev_ && !(*last_missing_network_rev_ < rev)) {
        return;
      }
      last_missing_network_rev_ = rev;
    }
    try {
      const auto setting = network();
      const auto names = config.network_names();
      topology::log_network_selection(log_prefix_,
                                      { setting,
                                        setting,
                                        topology::network_selection_reason::not_in_config,
                                        { names.begin(), names.end() } });
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }
  }

  auto update_configuration(topology::configuration config,
                            bool allow_blank_network = false,
                            bool notify_listeners = true) -> std::optional<topology::configuration>
  {
    if (stopped_) {
      return std::nullopt;
    }
    std::unique_lock lock(config_mutex_);
    // MB-60405 fixes this for 7.6.2, but for earlier versions we need to protect against using a
    // config that has an empty vbucket map.  We should be okay to ignore at this point b/c we
    // should already have a config w/ a non-empty vbucket map (bootstrap will not complete
    // successfully unless we have a config w/ a non-empty vbucket map).
    if (config.vbmap && config.vbmap->empty()) {
      log_dropped_configuration(std::move(lock), config);
      CB_LOG_DEBUG("{} received a configuration with an empty vbucket map, ignoring", log_prefix_);
      return std::nullopt;
    }
    // The bucket can use a config only with a vbucket map, or with the ketama locator. A config
    // that it can use replaces a stored one that it cannot, even if the revision is not newer.
    // Pushed and not_my_vbucket configs that are not newer are dropped before they are parsed.
    const auto usable = [](const topology::configuration& c) {
      return c.node_locator == topology::configuration::node_locator_type::ketama || c.vbmap;
    };
    if (bucket_name_ && config_ && !usable(*config_) && usable(config)) {
      CB_LOG_DEBUG("{} replacing a configuration without a vbucket map (new={}, old={})",
                   log_prefix_,
                   config.rev_str(),
                   config_->rev_str());
    } else if (config_) {
      if (config_->vbmap && config.vbmap && config_->vbmap->size() != config.vbmap->size()) {
        log_dropped_configuration(std::move(lock), config);
        CB_LOG_DEBUG("{} received a configuration with a different number of vbuckets, ignoring",
                     log_prefix_);
        return std::nullopt;
      }
      if (config == *config_) {
        CB_LOG_TRACE(
          "{} received a configuration with identical revision (new={}, old={}), ignoring",
          log_prefix_,
          config.rev_str(),
          config_->rev_str());
        return std::nullopt;
      }
      if (config < *config_) {
        CB_LOG_DEBUG("{} received a configuration with older revision (new={}, old={}), ignoring",
                     log_prefix_,
                     config.rev_str(),
                     config_->rev_str());
        return std::nullopt;
      }
    }
    if (!allow_blank_network && !has_usable_network_address_locked(config)) {
      const auto rev = config.revision();
      const bool repeated = last_rejected_network_rev_ == rev;
      last_rejected_network_rev_ = rev;
      const auto network = origin_.options().network;
      log_dropped_configuration(std::move(lock), config);
      if (!repeated) {
        CB_LOG_ERROR(
          R"({} ignoring configuration rev={} because no node has a usable address on network "{}")",
          log_prefix_,
          config.rev_str(),
          network);
      } else {
        CB_LOG_DEBUG(
          R"({} ignoring configuration rev={} because no node has a usable address on network "{}")",
          log_prefix_,
          config.rev_str(),
          network);
      }
      return std::nullopt;
    }
    const auto rev = config.revision();
    // Claim the revision only while listener delivery is in flight and only when the bucket can
    // apply the map (ketama or non-empty vbmap). An empty map was rejected above.
    const bool bucket_applicable = usable(config);
    // Keep config_ on a bucket session when an inapplicable mapless config arrives, so a valid
    // config of the same revision still passes the checks above. Deliver each newer mapless
    // revision once so the bucket rejects it and schedules a poll.
    const bool keep_existing_map =
      config_ && bucket_name_.has_value() && usable(*config_) && !bucket_applicable;
    if (keep_existing_map) {
      if (!notify_listeners) {
        return std::nullopt;
      }
      if (last_mapless_rev_ && !(*last_mapless_rev_ < rev)) {
        const auto rev_str = config.rev_str();
        lock.unlock();
        CB_LOG_TRACE("{} received a configuration without a vbucket map again (rev={}), ignoring",
                     log_prefix_,
                     rev_str);
        return std::nullopt;
      }
    }
    bool this_node_found = false;
    for (auto& node : config.nodes) {
      if (node.hostname.empty()) {
        node.hostname = bootstrap_hostname_;
      }
      if (node.this_node) {
        this_node_found = true;
      }
    }
    if (!this_node_found) {
      const auto& resolved_address = connection_endpoints_.remote_address;
      const auto resolved_port = connection_endpoints_.remote.port();
      for (auto& node : config.nodes) {
        const bool matches_bootstrap = node.hostname == bootstrap_hostname_ &&
                                       (node.services_plain.key_value == bootstrap_port_number_ ||
                                        node.services_tls.key_value == bootstrap_port_number_);
        const bool matches_resolved = !resolved_address.empty() &&
                                      node.hostname == resolved_address && resolved_port != 0 &&
                                      (node.services_plain.key_value == resolved_port ||
                                       node.services_tls.key_value == resolved_port);
        if (matches_bootstrap || matches_resolved) {
          node.this_node = true;
          break;
        }
      }
    }
    const topology::configuration* delivered{ nullptr };
    if (keep_existing_map) {
      delivered = &config;
    } else {
      config_ = std::make_shared<const topology::configuration>(std::move(config));
      last_rejected_network_rev_.reset();
      last_mapless_rev_.reset();
      delivered = config_.get();
    }
    const auto applied = applied_revision_;
    const auto applied_gen = applied_revision_generation_;
    if (!configured_.load(std::memory_order_relaxed)) {
      const std::scoped_lock info_lock(session_info_mutex_);
      for (const auto& node : delivered->nodes) {
        if (node.this_node) {
          if (node_uuid_.empty()) {
            node_uuid_ = node.node_uuid;
          }
          if (canonical_hostname_.empty()) {
            canonical_hostname_ = node.hostname;
          }
          if (canonical_port_number_ == 0) {
            canonical_port_number_ = node.port_or(service_type::key_value, is_tls_, 0);
          }
          break;
        }
      }
      if (!bucket_name_.has_value() || bucket_applicable) {
        // The bucket sends operations to a session once has_config() is true. It stops a session
        // that bootstraps with a config it cannot apply, and the stop cancels the operations sent
        // to it.
        configured_.store(true, std::memory_order_release);
      }
    }
    if (!notify_listeners) {
      return *delivered;
    }
    {
      const std::scoped_lock listeners_lock(session_info_mutex_);
      if (!stopped_) {
        if (keep_existing_map && !config_listeners_.empty()) {
          last_mapless_rev_ = rev;
        }
        pending_revision_claims_.erase(std::remove_if(pending_revision_claims_.begin(),
                                                      pending_revision_claims_.end(),
                                                      [](const auto& entry) {
                                                        return entry.expired();
                                                      }),
                                       pending_revision_claims_.end());
        for (const auto& listener : config_listeners_) {
          auto claim = bucket_applicable ? applied->claim_pending(applied, rev, applied_gen)
                                         : std::shared_ptr<applied_revision::pending_claim>{};
          if (claim != nullptr) {
            pending_revision_claims_.emplace_back(claim);
          }
          asio::post(ctx_,
                     [weak_self = weak_from_this(),
                      listener,
                      c = *delivered,
                      claim = std::move(claim)]() mutable {
                       if (auto self = weak_self.lock(); self != nullptr && !self->stopped_) {
                         listener->update_config(std::move(c));
                       }
                       if (claim != nullptr) {
                         claim->release();
                       }
                     });
        }
      }
    }
    return *delivered;
  }

  void handle_not_my_vbucket(const io::mcbp_message& msg)
  {
    if (stopped_) {
      return;
    }
    Expects(msg.header.magic == static_cast<std::uint8_t>(protocol::magic::alt_client_response) ||
            msg.header.magic == static_cast<std::uint8_t>(protocol::magic::client_response));
    if (protocol::has_json_datatype(msg.header.datatype)) {
      auto magic = static_cast<protocol::magic>(msg.header.magic);
      const std::uint8_t extras_size = msg.header.extlen;
      std::uint8_t framing_extras_size = 0;
      std::uint16_t key_size = utils::network_to_host(msg.header.keylen);
      if (magic == protocol::magic::alt_client_response) {
        const auto sizes = msg.header.alt_sizes();
        framing_extras_size = sizes.framing_extras;
        key_size = sizes.key;
      }

      const std::size_t offset = static_cast<std::size_t>(framing_extras_size) +
                                 static_cast<std::size_t>(key_size) +
                                 static_cast<std::size_t>(extras_size);
      if (offset < msg.body.size()) {
        const std::string_view config_text{ reinterpret_cast<const char*>(msg.body.data()) + offset,
                                            msg.body.size() - offset };
        if (origin_.options().dump_configuration) {
          CB_LOG_TRACE(
            "{} configuration from not_my_vbucket response (size={}, endpoint=\"{}\"), {}",
            log_prefix_,
            config_text.size(),
            logger::system_data(fmt::format("{}:{}", bootstrap_hostname_, bootstrap_port_number_)),
            // an opt-in dump, it exists to show the exact bytes. That is the
            // "none at all" case of the rule in redaction.hxx.
            logger::not_redacted(config_text));
        }
        std::optional<topology::configuration::revision_id> current_revision;
        std::shared_ptr<applied_revision> applied;
        {
          const std::scoped_lock lock(config_mutex_);
          if (config_ != nullptr) {
            current_revision = config_->revision();
          }
          applied = applied_revision_;
        }
        if (current_revision.has_value()) {
          const std::optional<std::string_view> expected_bucket =
            bucket_name_.has_value() ? std::optional<std::string_view>{ *bucket_name_ }
                                     : std::nullopt;
          if (const auto scanned = protocol::scan_config_revision(config_text, expected_bucket);
              scanned.has_value()) {
            const bool session_covers = !(*current_revision < *scanned);
            const bool shared_covers = !session_covers && applied->covers(scanned);
            if (session_covers || shared_covers) {
              const auto shared_rev = shared_covers ? applied->current() : std::nullopt;
              CB_LOG_TRACE(
                "{} ignoring not_my_vbucket configuration without parsing it (opcode={}, "
                "opaque={}, new={}, current={}, shared={})",
                log_prefix_,
                protocol::client_opcode(msg.header.opcode),
                utils::network_to_host(msg.header.opaque),
                topology::revision_text(*scanned),
                topology::revision_text(*current_revision),
                shared_rev ? topology::revision_text(*shared_rev) : "none");
              return;
            }
          }
        }
        std::optional<topology::configuration> config{};
        try {
          config = with_source(
            protocol::parse_config(config_text, bootstrap_hostname_, bootstrap_port_number_),
            protocol::cmd_info{ bootstrap_hostname_, bootstrap_port_number_ },
            false,
            config_text);
          CB_LOG_DEBUG(
            "{} received not_my_vbucket status for {}, opaque={} with config rev={} in the payload",
            log_prefix_,
            protocol::client_opcode(msg.header.opcode),
            utils::network_to_host(msg.header.opaque),
            config->rev_str());
        } catch (const std::exception& e) {
          topology::log_unparsable_config(bucket_name_,
                                          bootstrap_hostname_,
                                          bootstrap_port_number_,
                                          false,
                                          e.what(),
                                          config_text);
        }
        if (config) {
          update_configuration(std::move(*config));
        }
      }
    }
  }

  auto get_collection_uid(const std::string& collection_path) -> std::optional<std::uint32_t>
  {
    return collection_cache_.get(collection_path);
  }

  void update_collection_uid(const std::string& path, std::uint32_t uid)
  {
    if (stopped_) {
      return;
    }
    collection_cache_.update(path, uid);
  }

  void erase_collection_uid(const std::string& path, std::uint32_t expected_uid)
  {
    if (stopped_) {
      return;
    }
    collection_cache_.erase(path, expected_uid);
  }

private:
  // Logs a dropped config that is newer than config_, if applied_revision_ allows it. Takes the
  // lock of config_mutex_ and releases it before logging, because a log callback can call the SDK.
  void log_dropped_configuration(std::unique_lock<std::mutex> lock,
                                 const topology::configuration& config)
  {
    if (config_ && !(*config_ < config)) {
      return;
    }
    const auto claim = applied_revision_->record_dropped(config, applied_revision_generation_);
    // Another session of the bucket can have delivered a config newer than config_.
    const auto previous = claim.previous ? claim.previous : config_;
    lock.unlock();
    if (claim.should_log) {
      topology::log_dropped_config(bucket_name_, previous.get(), config);
    }
  }

  [[nodiscard]] auto has_usable_network_address_locked(const topology::configuration& config) const
    -> bool
  {
    const auto& net = origin_.options().network;
    if (bucket_name_.has_value()) {
      return config.has_endpoint_for(net, service_type::key_value, is_tls_);
    }
    return config.has_address_for(net);
  }

  /**
   * The bucket name for the log prefix, or an untagged "-" when the session is not bound to a
   * bucket.
   */
  [[nodiscard]] auto log_prefix_bucket_name() const -> std::string
  {
    if (!bucket_name_.has_value()) {
      return "-";
    }
    return fmt::format("{}", logger::metadata(bucket_name_.value()));
  }

  [[nodiscard]] auto describe_identity() const -> std::string
  {
    if (origin_.credentials().uses_jwt()) {
      return "JWT";
    }
    return fmt::format("user [{}]", logger::user_data(origin_.username()));
  }

  // The reason for a rejected or unanswered reauthentication. A bucket session reports a NO_BUCKET
  // or conn-state-invalidated status from invalidate_and_stop(), all others from the
  // reauthentication handler.
  [[nodiscard]] auto describe_reauthentication_failure(std::error_code ec, io::mcbp_message&& msg)
    -> std::string
  {
    return fmt::format(
      "reauthentication failed for {} using {}: {}",
      describe_identity(),
      new_sasl_context().get_name(),
      ec == errc::common::ambiguous_timeout
        ? "timed out"
        : describe_failed_authentication(
            protocol::client_response<protocol::sasl_auth_response_body>(std::move(msg))));
  }

  // The addresses, the bucket and the connection ID that HELLO sends. The local address and the ID
  // are absent until TCP has connected.
  [[nodiscard]] auto describe_connection(std::string_view tls) const -> std::string
  {
    auto remote = bootstrap_address_;
    auto local = connection_endpoints_.local_address_with_port;
    if (stage_ >= connection_stage::hello) {
      remote = connection_endpoints_.remote_address_with_port;
      if (bootstrap_hostname_ != connection_endpoints_.remote_address) {
        remote = fmt::format("{}/{}", bootstrap_hostname_, remote);
      }
    } else if (stage_ == connection_stage::tls) {
      local = connection_endpoints{ {}, stream_->local_endpoint() }.local_address_with_port;
    }
    auto text = fmt::format("{} ({})", logger::system_data(remote), tls);
    if (bucket_name_) {
      text += fmt::format(" for bucket [{}]", logger::metadata(bucket_name_.value()));
    }
    if (stage_ > connection_stage::tcp) {
      text += fmt::format(", local {}, id {}/{}", logger::system_data(local), client_id_, id_);
    }
    return text;
  }

  // RFC 0087 lowers the level for a node that has left the topology. this_node is set by the server
  // for the node that sent the configuration, or else by update_configuration() for the node with
  // the host name and port of this session. Without either, the node is not in the configuration.
  [[nodiscard]] auto level_of_connection_loss() const -> logger::level
  {
    const std::scoped_lock lock(config_mutex_);
    const bool node_left =
      config_ && std::none_of(config_->nodes.begin(), config_->nodes.end(), [](const auto& node) {
        return node.this_node;
      });
    return node_left ? logger::level::info : logger::level::warn;
  }

  [[nodiscard]] auto since_stage_start() const -> std::chrono::milliseconds
  {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() -
                                                                 stage_since_);
  }

  // TCP, TLS, HELLO, authentication and select bucket are complete, as applicable. RFC 0087 does
  // not count fetching the configuration.
  void connection_ready()
  {
    stage_ = connection_stage::ready;
    log_connection_event(
      logger::level::info,
      fmt::format("Connected to KV {}, attempt {} in {}ms",
                  describe_connection(is_tls_ ? stream_->tls_session() : "no TLS"),
                  attempt_,
                  since_stage_start().count()));
    *connect_attempts_ = 0;
    stage_since_ = std::chrono::steady_clock::now();
  }

  void log_connection_end(bool unexpected, const std::string& reason)
  {
    const auto connection = describe_connection(is_tls_ ? "TLS" : "no TLS");
    const auto uptime = static_cast<double>(since_stage_start().count()) / 1000;
    if (unexpected) {
      return log_connection_event(
        level_of_connection_loss(),
        fmt::format("KV connection to {}, disconnected unexpectedly after {:.1f}s: {}",
                    connection,
                    uptime,
                    reason));
    }
    log_connection_event(
      logger::level::info,
      fmt::format("Closed KV connection to {}, after {:.1f}s: {}", connection, uptime, reason));
  }

  // Logs that the running attempt failed, or that the ready connection was lost. Call it on the
  // strand, before the stream is closed. After stop() the SDK has decided to close the connection,
  // and stop() logs the outcome.
  void connection_lost(std::error_code ec, std::string error = {})
  {
    if (stopped_ || stage_ == connection_stage::none) {
      return;
    }
    if (error.empty()) {
      if (ec == errc::common::unambiguous_timeout) {
        error = stage_ == connection_stage::ready
                  ? "timed out waiting for the cluster configuration"
                  : "connect timed out";
      } else if (ec == asio::error::eof || ec == asio::ssl::error::stream_truncated) {
        error = "closed by server";
      } else {
        error = ec.message();
      }
    }
    if (stage_ == connection_stage::ready) {
      log_connection_end(true, error);
    } else {
      if (stage_ == connection_stage::tcp && is_tls_ && stream_->local_endpoint().port() != 0) {
        stage_ = connection_stage::tls;
      }
      const auto failure = classify_connect_failure(ec, stage_);
      log_connection_event(
        failure == connect_failure::bucket_not_on_node ? logger::level::debug
                                                       : level_of_connection_loss(),
        fmt::format("Failed to connect to KV {}, attempt {} after {}ms, at stage "
                    "{}: {} ({})",
                    describe_connection(is_tls_ ? "TLS" : "no TLS"),
                    attempt_,
                    since_stage_start().count(),
                    to_string(stage_),
                    to_string(failure),
                    error));
    }
    stage_ = connection_stage::none;
  }

  void invoke_bootstrap_handler(std::error_code ec)
  {
    ++attempt_gen_;
    connection_deadline_.cancel();
    retry_backoff_.cancel();

    if (ec && state_listener_) {
      state_listener_->report_bootstrap_error(
        fmt::format("{}:{}", bootstrap_hostname_, bootstrap_port_), ec);
    }
    if (ec == errc::network::configuration_not_available) {
      return initiate_bootstrap();
    }
    if (retry_bootstrap_on_bucket_not_found_ && ec == errc::common::bucket_not_found) {
      CB_LOG_DEBUG(R"({} server returned {} ({}), it must be transient condition, retrying)",
                   log_prefix_,
                   ec.value(),
                   ec.message());
      return initiate_bootstrap();
    }
    if (!origin_.exhausted() && ec == errc::common::authentication_failure) {
      CB_LOG_DEBUG(
        R"({} server returned authentication_failure, but the bootstrap list is not exhausted yet. It must be transient condition, retrying)",
        log_prefix_);
      return initiate_bootstrap();
    }

    std::shared_ptr<const topology::configuration> cfg{};
    std::string network{};
    {
      const std::scoped_lock lock(config_mutex_);
      cfg = config_;
      network = origin_.options().network;
    }

    if (!bootstrapped_) {
      if (auto h = take_bootstrap_callback(); h) {
        bootstrap_deadline_.cancel();
        if (cfg && state_listener_) {
          std::vector<std::string> endpoints;
          endpoints.reserve(cfg->nodes.size());
          for (const auto& node : cfg->nodes) {
            if (auto endpoint = node.endpoint(network, service_type::key_value, is_tls_);
                endpoint) {
              endpoints.push_back(endpoint.value());
            }
          }
          state_listener_->report_bootstrap_success(endpoints);
        }
        h(ec, cfg ? *cfg : topology::configuration{});
      }
    }
    if (ec) {
      return stop(retry_reason::node_not_available);
    }
    if (stopped_) {
      return;
    }
    state_ = diag::endpoint_state::connected;
    const std::scoped_lock lock(pending_buffer_mutex_);
    if (auto h = std::move(bootstrap_handler_); h) {
      h->stop();
    }
    handler_ = std::make_shared<message_handler>(this);
    handler_->start();
    const bool has_pending = !pending_priority_buffer_.empty() || !pending_buffer_.empty();
    if (has_pending) {
      for (auto& buf : pending_priority_buffer_) {
        write_priority(std::move(buf));
      }
      pending_priority_buffer_.clear();
      for (auto& buf : pending_buffer_) {
        write(std::move(buf));
      }
      pending_buffer_.clear();
    }
    // Publish readiness after staging pre-bootstrap frames so concurrent fast-path writes append
    // behind them, and before flush() posts do_write().
    bootstrapped_ = true;
    if (has_pending) {
      flush();
    }
  }

  void record_last_active() noexcept
  {
    last_active_.store(std::chrono::steady_clock::now().time_since_epoch().count(),
                       std::memory_order_relaxed);
  }

  void on_resolve(const std::error_code& ec,
                  const asio::ip::tcp::resolver::results_type& endpoints,
                  std::uint64_t gen)
  {
    if (ec == asio::error::operation_aborted || stopped_ || gen != attempt_gen_) {
      return;
    }
    ++attempt_gen_;
    resolve_deadline_.cancel();
    record_last_active();
    if (ec) {
      connection_lost(ec);
      last_bootstrap_error_ = { ec, ec.message(), bootstrap_hostname_, bootstrap_port_ };
      if (state_listener_) {
        state_listener_->report_bootstrap_error(
          fmt::format("{}:{}", bootstrap_hostname_, bootstrap_port_), ec);
      }
      return initiate_bootstrap();
    }
    endpoints_ = endpoints;
    CB_LOG_TRACE("{} resolved \"{}\" to {} endpoint(s)",
                 log_prefix_,
                 logger::system_data(bootstrap_address_),
                 endpoints_.size());
    do_connect(endpoints_.begin());
  }

  void do_connect(const asio::ip::tcp::resolver::results_type::iterator& it)
  {
    if (stopped_) {
      return;
    }
    const auto gen = ++attempt_gen_;
    record_last_active();
    if (it != endpoints_.end()) {
      auto hostname = it->endpoint().address().to_string();
      auto port = it->endpoint().port();
      CB_LOG_DEBUG("{} connecting to {} (\"{}\"), timeout={}ms",
                   log_prefix_,
                   logger::system_data(fmt::format("{}:{}", hostname, port)),
                   logger::system_data(bootstrap_address_),
                   origin_.options().connect_timeout.count());
      connection_deadline_.expires_at(saturating_steady_expiry(origin_.options().connect_timeout));
      connection_deadline_.async_wait(
        [self = shared_from_this(), hostname, port, gen](const auto timer_ec) {
          if (timer_ec == asio::error::operation_aborted || self->stopped_ ||
              gen != self->attempt_gen_) {
            return;
          }
          CB_LOG_DEBUG("{} unable to connect to {} (\"{}\") in time, reconnecting",
                       self->log_prefix_,
                       logger::system_data(fmt::format("{}:{}", hostname, port)),
                       logger::system_data(self->bootstrap_address_));
          if (self->state_listener_) {
            self->state_listener_->report_bootstrap_error(
              fmt::format("{}:{}", self->bootstrap_hostname_, self->bootstrap_port_),
              errc::common::unambiguous_timeout);
          }
          self->connection_lost(errc::common::unambiguous_timeout);
          self->initiate_bootstrap();
        });
      stream_->async_connect_staggered(it->endpoint(),
                                       bootstrap_hostname_,
                                       staggered_connect_options{
                                         staggered_connect_options::default_max_attempts,
                                         staggered_connect_options::default_interval,
                                         origin_.options().connect_timeout,
                                       },
                                       [self = shared_from_this(), it, gen](auto&& ec) {
                                         self->on_connect(std::forward<decltype(ec)>(ec), it, gen);
                                       });
    } else {
      auto error_msg =
        fmt::format("no more endpoints left to connect to \"{}:{}\", will try another address",
                    bootstrap_hostname_,
                    bootstrap_port_);
      last_bootstrap_error_ = {
        errc::network::no_endpoints_left, std::move(error_msg), bootstrap_hostname_, bootstrap_port_
      };
      connection_lost(errc::network::no_endpoints_left);
      if (state_listener_) {
        state_listener_->report_bootstrap_error(
          fmt::format("{}:{}", bootstrap_hostname_, bootstrap_port_),
          errc::network::no_endpoints_left);
      }
      return initiate_bootstrap();
    }
  }

  void on_connect(const std::error_code& ec,
                  asio::ip::tcp::resolver::results_type::iterator it,
                  std::uint64_t gen)
  {
    if (ec == asio::error::operation_aborted || stopped_ || gen != attempt_gen_) {
      return;
    }
    const auto login_gen = ++attempt_gen_;
    connection_deadline_.cancel();
    record_last_active();
    if (!stream_->is_open() || ec) {
#ifdef COUCHBASE_CXX_CLIENT_STATIC_BORINGSSL
      auto error_message = (ec.category() == asio::error::ssl_category)
                             ? ERR_error_string(static_cast<std::uint32_t>(ec.value()), nullptr)
                             : ec.message();
#else
      auto error_message = (ec.category() == asio::error::ssl_category)
                             ? ERR_error_string(static_cast<unsigned long>(ec.value()), nullptr)
                             : ec.message();
#endif
      CB_LOG_DEBUG("{} unable to connect to {}: {} ({}){}. is_open={}",
                   log_prefix_,
                   logger::system_data(fmt::format(
                     "{}:{}", it->endpoint().address().to_string(), it->endpoint().port())),
                   ec.value(),
                   error_message,
                   (ec == asio::error::connection_refused)
                     ? ", check server ports and cluster encryption setting"
                     : "",
                   stream_->is_open());
      // The attempt covers every address of the host, so it fails with the last one.
      if (std::next(it) == endpoints_.end()) {
        connection_lost(ec, error_message);
      }
      if (stream_->is_open()) {
        stream_->close([self = shared_from_this(), next_address = ++it, login_gen](
                         std::error_code ec) {
          if (self->stopped_ || login_gen != self->attempt_gen_) {
            return;
          }
          if (ec) {
            if (next_address != self->endpoints_.end()) {
              CB_LOG_WARNING(
                "{} unable to close socket, but continue connecting attempt to {}: {}",
                self->log_prefix_,
                logger::system_data(fmt::format("{}:{}",
                                                next_address->endpoint().address().to_string(),
                                                next_address->endpoint().port())),
                ec.value());
            } else {
              CB_LOG_WARNING("{} unable to close socket after exhausting endpoints for \"{}\": {}",
                             self->log_prefix_,
                             logger::system_data(self->bootstrap_address_),
                             ec.value());
            }
          }
          self->do_connect(next_address);
        });
      } else {
        do_connect(++it);
      }
    } else {
      connection_endpoints updated_endpoints{ it->endpoint(), stream_->local_endpoint() };
      {
        const std::scoped_lock lock(session_info_mutex_);
        connection_endpoints_ = std::move(updated_endpoints);
        const auto endpoints = fmt::format("{}:{}/{}:{}",
                                           connection_endpoints_.local.port(),
                                           bootstrap_hostname_,
                                           connection_endpoints_.remote_address,
                                           connection_endpoints_.remote.port());
        log_prefix_ = fmt::format("[{}/{}/{}/{}] <{}>",
                                  client_id_,
                                  id_,
                                  stream_->log_prefix(),
                                  log_prefix_bucket_name(),
                                  logger::system_data(endpoints));
      }
      CB_LOG_DEBUG("{} connected to {}",
                   log_prefix_,
                   logger::system_data(fmt::format("{}:{}:{}",
                                                   connection_endpoints_.local.port(),
                                                   connection_endpoints_.remote_address,
                                                   connection_endpoints_.remote.port())));
      parser_.reset();
      output_queue_.reset();
      reading_ = false;
      // cppcheck-suppress knownConditionTrueFalse
      if (stopped_) {
        return;
      }
      stage_ = connection_stage::hello;
      bootstrap_handler_ = std::make_shared<bootstrap_handler>(this);

      // Bound on HELLO to GET_CLUSTER_CONFIG. On the first pass it is key_value_timeout, so an
      // address that accepts TCP but never answers leaves time for the rest within
      // bootstrap_timeout. On later passes, this address and the ones after it share what is left
      // of bootstrap_timeout equally, clamped to [key_value_timeout, max(connect_timeout,
      // key_value_timeout)]. A login slower than key_value_timeout can then complete at any
      // position in the list.
      auto login_bound = origin_.options().key_value_timeout;
      if (reconnect_attempts_ > 0) {
        const auto left =
          std::chrono::duration_cast<std::chrono::milliseconds>(saturating_steady_remaining(
            bootstrap_deadline_.expiry(), std::chrono::steady_clock::now()));
        const auto share = left / static_cast<std::int64_t>(origin_.remaining_addresses() + 1);
        login_bound = std::clamp(
          share,
          origin_.options().key_value_timeout,
          std::max(origin_.options().connect_timeout, origin_.options().key_value_timeout));
      }
      connection_deadline_.expires_at(saturating_steady_expiry(login_bound));
      connection_deadline_.async_wait([self = shared_from_this(), login_gen](const auto timer_ec) {
        if (timer_ec == asio::error::operation_aborted || self->stopped_ || self->bootstrapped_ ||
            login_gen != self->attempt_gen_) {
          return;
        }
        CB_LOG_DEBUG("{} unable to bootstrap single node at {} (\"{}\") in time, reconnecting",
                     self->log_prefix_,
                     logger::system_data(fmt::format("{}:{}:{}",
                                                     self->connection_endpoints_.local.port(),
                                                     self->connection_endpoints_.remote_address,
                                                     self->connection_endpoints_.remote.port())),
                     logger::system_data(self->bootstrap_address_));
        self->connection_lost(errc::common::unambiguous_timeout);
        return self->initiate_bootstrap();
      });
    }
  }

  void do_read()
  {
    if (stopped_ || reading_ || !stream_->is_open()) {
      return;
    }
    reading_ = true;
    if (input_buffer_.use_count() > 1) {
      input_buffer_ = std::make_shared<std::array<std::byte, 16384>>();
    }
    auto read_buf = input_buffer_;
    const auto read_span = asio::buffer(*read_buf);
    auto on_read = [self = shared_from_this(),
                    stream_gen = stream_->generation(),
                    read_buf = std::move(read_buf)](std::error_code ec,
                                                    std::size_t bytes_transferred) mutable {
      if (stream_gen != self->stream_->generation()) {
        CB_LOG_DEBUG(
          R"({} ignore stale read completion: {} ({}), bytes={}, old_gen={}, new_gen={})",
          self->log_prefix_,
          ec.value(),
          ec.message(),
          bytes_transferred,
          stream_gen,
          self->stream_->generation());
        return;
      }
      if (ec == asio::error::operation_aborted || self->stopped_) {
        self->reading_ = false;
        CB_LOG_PROTOCOL("[MCBP, IN] host=\"{}\", sport={}, dport={}, rc={}, bytes_received={}",
                        self->connection_endpoints_.remote_address,
                        self->connection_endpoints_.local.port(),
                        self->connection_endpoints_.remote.port(),
                        ec ? ec.message() : "ok",
                        bytes_transferred);
        return;
      }
      CB_LOG_PROTOCOL(
        "[MCBP, IN] host=\"{}\", sport={}, dport={}, rc={}, bytes_received={}{:a}",
        self->connection_endpoints_.remote_address,
        self->connection_endpoints_.local.port(),
        self->connection_endpoints_.remote.port(),
        ec ? ec.message() : "ok",
        bytes_transferred,
        spdlog::to_hex(read_buf->data(),
                       read_buf->data() + static_cast<std::ptrdiff_t>(bytes_transferred)));

      self->record_last_active();
      if (ec) {
        self->reading_ = false;
        self->connection_lost(ec);
        return self->stop(retry_reason::socket_closed_while_in_flight);
      }
      self->parser_.feed(read_buf->data(),
                         read_buf->data() + static_cast<std::ptrdiff_t>(bytes_transferred));
      // Release the handle before re-arming do_read() so steady-state reads reuse input_buffer_.
      read_buf.reset();

      for (;;) {
        mcbp_message msg{};
        // Start from a recycled buffer (if any) and tag the message with the pool so the frame
        // buffer is returned when the decoded response is destroyed on this IO thread.
        msg.body = tls_response_body_pool().acquire();
        msg.recycle_body = true;
        switch (self->parser_.next(msg)) {
          case mcbp_parser::result::ok: {
            if (self->stopped_) {
              tls_response_body_pool().release(std::move(msg.body));
              return;
            }
            CB_LOG_TRACE("{} MCBP recv {}", self->log_prefix_, mcbp_header_view(msg.header_data()));
            // Copy the handler's shared_ptr into a local before dispatching.
            // handle() can trigger a nested stop() (e.g. reauth failure) that
            // releases the session's own strong ref to the handler; the local
            // copy keeps it alive for the duration of the call so it is not
            // freed mid-dispatch (CXXCBC-842).
            if (self->bootstrapped_) {
              if (auto h = self->handler_; h) {
                h->handle(std::move(msg));
              }
            } else if (auto h = self->bootstrap_handler_; h) {
              h->handle(std::move(msg));
            }
            if (self->stopped_) {
              return;
            }
          } break;
          case mcbp_parser::result::need_data:
            // The frame is incomplete, so next() did not consume the buffer we handed it; return
            // it to the pool instead of letting this partial-read iteration drain the pool.
            tls_response_body_pool().release(std::move(msg.body));
            self->reading_ = false;
            if (!self->stopped_ && self->stream_->is_open()) {
              self->do_read();
            }
            return;
          case mcbp_parser::result::failure:
            tls_response_body_pool().release(std::move(msg.body));
            self->connection_lost(errc::network::protocol_error, "malformed response");
            // The server may have applied the requests in flight. With this reason the
            // non-idempotent ones are not sent again. During the bootstrap, the session connects
            // again.
            return self->stop(retry_reason::socket_closed_while_in_flight);
        }
      }
    };
    static_assert(sizeof(on_read) <= 48,
                  "do_read completion handler must fit inline in movable_function SBO");
    stream_->async_read_some(read_span, std::move(on_read));
  }

  void do_write()
  {
    if (stopped_ || !stream_->is_open()) {
      return;
    }
    auto payloads = output_queue_.begin_writing_batch();
    if (!payloads) {
      return;
    }
    if (!write_batch_ || write_batch_.use_count() > 1) {
      write_batch_ = std::make_shared<write_batch>();
    }
    auto batch = write_batch_;
    batch->payloads = std::move(payloads);
    batch->spans.clear();
    batch->spans.reserve(batch->payloads->size());
    for (const auto& buf : *batch->payloads) {
      CB_LOG_PROTOCOL("[MCBP, OUT] host=\"{}\", sport={}, dport={}, buffer_size={}{:a}",
                      connection_endpoints_.remote_address,
                      connection_endpoints_.local.port(),
                      connection_endpoints_.remote.port(),
                      buf.size(),
                      spdlog::to_hex(buf));
      batch->spans.emplace_back(asio::buffer(buf));
    }
    const const_buffer_span span{ batch->spans.data(), batch->spans.size() };
    auto on_write =
      [self = shared_from_this(), stream_gen = stream_->generation(), batch = std::move(batch)](
        std::error_code ec, std::size_t bytes_transferred) mutable {
        CB_LOG_PROTOCOL("[MCBP, OUT] host=\"{}\", sport={}, dport={}, rc={}, bytes_sent={}",
                        self->connection_endpoints_.remote_address,
                        self->connection_endpoints_.local.port(),
                        self->connection_endpoints_.remote.port(),
                        ec ? ec.message() : "ok",
                        bytes_transferred);
        batch->payloads.reset();
        batch.reset();
        if (stream_gen != self->stream_->generation()) {
          return;
        }
        if (ec == asio::error::operation_aborted || self->stopped_) {
          return;
        }
        self->record_last_active();

        if (ec) {
          self->connection_lost(ec);
          return self->stop(retry_reason::socket_closed_while_in_flight);
        }
        if (!self->reading_) {
          self->do_read();
        }
        if (self->output_queue_.finish_writing()) {
          asio::defer(self->stream_->get_executor(), [self]() {
            self->do_write();
          });
        }
      };
    static_assert(sizeof(on_write) <= 48,
                  "do_write completion handler must fit inline in movable_function SBO");
    stream_->async_write(span, std::move(on_write));
  }

  auto take_bootstrap_callback()
    -> utils::movable_function<void(std::error_code, const topology::configuration&)>
  {
    const std::scoped_lock lock(bootstrap_callback_mutex_);
    return std::move(bootstrap_callback_);
  }

  const std::string client_id_;
  std::string node_uuid_;
  app_telemetry_recorder_cache app_telemetry_recorder_cache_{};
  const std::string id_{ utils::random_hex_id() };
  asio::io_context& ctx_;
  std::unique_ptr<stream_impl> stream_;
  asio::ip::tcp::resolver resolver_;
  asio::steady_timer bootstrap_deadline_;
  asio::steady_timer resolve_deadline_;
  asio::steady_timer connection_deadline_;
  asio::steady_timer reauth_deadline_;
  asio::steady_timer retry_backoff_;
  std::unordered_map<std::uint32_t, asio::steady_timer> ping_timers_{};
  // Strand-local generation incremented on each bootstrap/connect phase transition so queued
  // completions from an earlier attempt or cancelled timer are discarded.
  std::uint64_t attempt_gen_{ 0 };
  std::uint64_t reauth_gen_{ 0 };
  couchbase::core::origin origin_;
  std::optional<std::string> bucket_name_;
  mcbp_parser parser_;
  std::shared_ptr<bootstrap_handler> bootstrap_handler_{ nullptr };
  std::optional<impl::bootstrap_error> last_bootstrap_error_;
  std::shared_ptr<message_handler> handler_{ nullptr };
  std::mutex bootstrap_callback_mutex_{};
  utils::movable_function<void(std::error_code, const topology::configuration&)>
    bootstrap_callback_{};
  std::mutex command_handlers_mutex_{};
  // The tag is the opcode of the request.
  opaque_ring_table<command_handler, protocol::client_opcode> command_handlers_{};
  std::unordered_map<std::uint32_t, std::shared_ptr<std::optional<topology::configuration>>>
    config_fetch_results_{};
  std::vector<std::shared_ptr<config_listener>> config_listeners_{};
  config_push_handler config_push_handler_{};
  std::vector<std::weak_ptr<applied_revision::pending_claim>> pending_revision_claims_{};
  utils::movable_function<void()> on_stop_handler_{};

  std::atomic_bool bootstrapped_{ false };
  std::atomic_bool stopped_{ false };
  std::atomic_bool reauth_in_progress_{ false };
  bool authenticated_{ false };
  bool bucket_selected_{ false };
  bool supports_gcccp_{ true };
  bool retry_bootstrap_on_bucket_not_found_{ false };
  // Completed passes over the bootstrap addresses, each followed by a kv_reconnect_backoff wait.
  std::size_t reconnect_attempts_{ 0 };

  std::atomic<std::uint32_t> opaque_{ 0 };

  struct write_batch {
    std::shared_ptr<const std::vector<std::vector<std::byte>>> payloads{};
    std::vector<asio::const_buffer> spans{};
  };

  // Reused across reads on the strand when unshared so steady-state reads keep their completion
  // handler within movable_function SBO and avoid heap allocations while cancelled reads retain
  // their own buffer across reconnect.
  std::shared_ptr<std::array<std::byte, 16384>> input_buffer_{
    std::make_shared<std::array<std::byte, 16384>>()
  };
  mcbp_output_queue output_queue_{};
  // Reused across write batches on the strand when unshared so steady-state writes keep their
  // completion handler within movable_function SBO and avoid heap allocations while cancelled
  // writes retain their descriptors and payloads across reconnect.
  std::shared_ptr<write_batch> write_batch_{ std::make_shared<write_batch>() };
  std::vector<std::vector<std::byte>> pending_priority_buffer_{};
  std::vector<std::vector<std::byte>> pending_buffer_{};
  std::mutex pending_buffer_mutex_{};
  std::string bootstrap_hostname_{};
  std::string bootstrap_port_{};
  std::string bootstrap_address_{};
  std::uint16_t bootstrap_port_number_{};
  connection_endpoints connection_endpoints_{ {}, {} };
  asio::ip::tcp::resolver::results_type endpoints_;
  mutable std::mutex session_info_mutex_{};
  std::vector<protocol::hello_feature> supported_features_;
  std::atomic<std::uint64_t> supported_features_mask_{ 0 };
  std::shared_ptr<const topology::configuration> config_{};
  mutable std::mutex config_mutex_{};
  std::shared_ptr<applied_revision> applied_revision_{ std::make_shared<applied_revision>() };
  std::uint64_t applied_revision_generation_{ 0 };
  std::atomic_bool configured_{ false };
  std::atomic_bool warn_missing_network_{ false };
  std::optional<error_map> error_map_;
  collection_cache collection_cache_;

  // Only used for tracing & metrics. They represent the address of the node as given in the config.
  std::string canonical_hostname_{};
  std::uint16_t canonical_port_number_{};

  const bool is_tls_;
  std::shared_ptr<impl::bootstrap_state_listener> state_listener_{ nullptr };

  mcbp::codec codec_;
  std::recursive_mutex operations_mutex_{};
  std::map<std::uint32_t,
           std::pair<std::shared_ptr<mcbp::queue_request>, std::shared_ptr<response_handler>>>
    operations_{};

  std::atomic_bool reading_{ false };

  std::string log_prefix_{};
  std::atomic<std::chrono::steady_clock::rep> last_active_{ 0 };
  std::atomic<diag::endpoint_state> state_{ diag::endpoint_state::disconnected };
  std::optional<topology::configuration::revision_id> last_rejected_network_rev_{};
  std::optional<topology::configuration::revision_id> last_mapless_rev_{};
  std::optional<topology::configuration::revision_id> last_missing_network_rev_{};
  std::function<void(std::uint32_t)> before_subscribe_{};

  // Both are null when periodic statistics are disabled.
  const std::shared_ptr<stats::periodic_stats_collector> stats_collector_;
  const std::shared_ptr<stats::stats_recorder> stats_recorder_;

  // State of the connection for its log lines, used on the strand only.
  connection_stage stage_{ connection_stage::none };
  // Start of the attempt, and once the connection is ready, the time it became so.
  std::chrono::steady_clock::time_point stage_since_{};
  // Attempts to bootstrap_address_ since its connection was last ready, selected from
  // connect_attempts_by_address_ per attempt. The owner can share a count between sessions.
  std::shared_ptr<std::atomic<std::size_t>> connect_attempts_{
    std::make_shared<std::atomic<std::size_t>>(0)
  };
  std::map<std::string, std::shared_ptr<std::atomic<std::size_t>>> connect_attempts_by_address_{};
  // The number of the running attempt, taken when it starts: another session sharing the counter
  // may reset it before this attempt logs its outcome.
  std::size_t attempt_{};

  std::mutex stop_waiters_mutex_{};
  bool strand_stopped_{ false };
  bool sync_stopped_{ false };
  std::vector<utils::movable_function<void()>> stop_waiters_{};
};

mcbp_session::mcbp_session(const std::string& client_id,
                           const std::string& node_uuid,
                           asio::io_context& ctx,
                           core::origin origin,
                           std::shared_ptr<impl::bootstrap_state_listener> state_listener,
                           std::optional<std::string> bucket_name,
                           std::vector<protocol::hello_feature> known_features,
                           std::shared_ptr<stats::periodic_stats_collector> stats_collector)
  : impl_{ mcbp_session_impl::create_plain(client_id,
                                           node_uuid,
                                           ctx,
                                           std::move(origin),
                                           std::move(state_listener),
                                           std::move(bucket_name),
                                           std::move(known_features),
                                           std::move(stats_collector)) }
{
}

mcbp_session::mcbp_session(const std::string& client_id,
                           const std::string& node_uuid,
                           asio::io_context& ctx,
                           tls_context_provider& tls,
                           core::origin origin,
                           std::shared_ptr<impl::bootstrap_state_listener> state_listener,
                           std::optional<std::string> bucket_name,
                           std::vector<protocol::hello_feature> known_features,
                           std::shared_ptr<stats::periodic_stats_collector> stats_collector)
  : impl_{ mcbp_session_impl::create_tls(client_id,
                                         node_uuid,
                                         ctx,
                                         tls,
                                         std::move(origin),
                                         std::move(state_listener),
                                         std::move(bucket_name),
                                         std::move(known_features),
                                         std::move(stats_collector)) }
{
}

mcbp_session::mcbp_session(std::shared_ptr<mcbp_session_impl> impl)
  : impl_{ std::move(impl) }
{
}

auto
mcbp_session::log_prefix() const -> std::string
{
  return impl_->log_prefix();
}

auto
mcbp_session::cancel(std::uint32_t opaque, std::error_code ec, retry_reason reason) -> bool
{
  return impl_->cancel(opaque, ec, reason);
}

auto
mcbp_session::discard(std::uint32_t opaque) -> bool
{
  return impl_->discard(opaque);
}

auto
mcbp_session::is_stopped() const -> bool
{
  return impl_->is_stopped();
}

auto
mcbp_session::is_bootstrapped() const -> bool
{
  return impl_->is_bootstrapped();
}

auto
mcbp_session::next_opaque() -> std::uint32_t
{
  return impl_->next_opaque();
}

auto
mcbp_session::get_collection_uid(const std::string& collection_path) -> std::optional<std::uint32_t>
{
  return impl_->get_collection_uid(collection_path);
}

auto
mcbp_session::context() const -> mcbp_context
{
  return impl_->context();
}

auto
mcbp_session::supports_feature(protocol::hello_feature feature) -> bool
{
  return impl_->supports_feature(feature);
}

auto
mcbp_session::id() const -> const std::string&
{
  return impl_->id();
}

auto
mcbp_session::node_uuid() const -> std::string
{
  return impl_->node_uuid();
}

auto
mcbp_session::app_telemetry_recorder(app_telemetry_meter& meter,
                                     const std::string& bucket_name) const
  -> std::shared_ptr<app_telemetry_value_recorder>
{
  return impl_->app_telemetry_recorder(meter, bucket_name);
}

auto
mcbp_session::bootstrap_address() const -> std::string
{
  return impl_->bootstrap_address();
}

auto
mcbp_session::stats_recorder() const -> stats::stats_recorder*
{
  return impl_->stats_recorder().get();
}

auto
mcbp_session::shared_stats_recorder() const -> std::shared_ptr<stats::stats_recorder>
{
  return impl_->stats_recorder();
}

auto
mcbp_session::remote_address() const -> std::string
{
  return impl_->remote_address();
}

auto
mcbp_session::remote_hostname() const -> std::string
{
  return impl_->remote_hostname();
}

auto
mcbp_session::remote_port() const -> std::uint16_t
{
  return impl_->remote_port();
}

auto
mcbp_session::local_address() const -> std::string
{
  return impl_->local_address();
}

auto
mcbp_session::bootstrap_hostname() const -> std::string
{
  return impl_->bootstrap_hostname();
}

auto
mcbp_session::bootstrap_port() const -> std::string
{
  return impl_->bootstrap_port();
}

auto
mcbp_session::bootstrap_port_number() const -> std::uint16_t
{
  return impl_->bootstrap_port_number();
}

auto
mcbp_session::canonical_hostname() const -> std::string
{
  return impl_->canonical_hostname();
}

auto
mcbp_session::canonical_port_number() const -> std::uint16_t
{
  return impl_->canonical_port_number();
}

void
mcbp_session::write_and_subscribe(std::uint32_t opaque,
                                  std::vector<std::byte>&& data,
                                  command_handler&& handler)
{
  return impl_->write_and_subscribe(opaque, std::move(data), std::move(handler), false);
}

void
mcbp_session::write_priority_and_subscribe(std::uint32_t opaque,
                                           std::vector<std::byte>&& data,
                                           command_handler&& handler)
{
  return impl_->write_and_subscribe(opaque, std::move(data), std::move(handler), true);
}

void
mcbp_session::fetch_cluster_config(
  std::uint32_t opaque,
  std::optional<topology::configuration::revision_id> known_version,
  config_fetch_handler&& handler)
{
  return impl_->fetch_cluster_config(opaque, known_version, std::move(handler));
}

void
mcbp_session::bootstrap(
  utils::movable_function<void(std::error_code, topology::configuration)>&& handler,
  bool retry_on_bucket_not_found,
  std::map<std::string, std::shared_ptr<std::atomic<std::size_t>>> connect_attempts)
{
  return impl_->bootstrap(
    std::move(handler), retry_on_bucket_not_found, std::move(connect_attempts));
}

void
mcbp_session::reauthenticate()
{
  return impl_->reauthenticate();
}

void
mcbp_session::update_credentials(cluster_credentials credentials)
{
  return impl_->update_credentials(std::move(credentials));
}

void
mcbp_session::set_network(std::string network)
{
  return impl_->set_network(std::move(network));
}

void
mcbp_session::enable_missing_network_warning()
{
  return impl_->enable_missing_network_warning();
}

void
mcbp_session::on_stop(utils::movable_function<void()> handler)
{
  return impl_->on_stop(std::move(handler));
}

void
mcbp_session::stop(retry_reason reason,
                   std::string close_reason,
                   utils::movable_function<void()> on_stopped)
{
  return impl_->stop(reason, std::move(close_reason), std::move(on_stopped));
}

auto
mcbp_session::index() const -> std::size_t
{
  return impl_->index();
}

auto
mcbp_session::config() const -> std::optional<topology::configuration>
{
  return impl_->config();
}

auto
mcbp_session::has_config() const -> bool
{
  return impl_->has_config();
}

auto
mcbp_session::diag_info() const -> diag::endpoint_diag_info
{
  return impl_->diag_info();
}

void
mcbp_session::on_configuration_update(std::shared_ptr<config_listener> handler)
{
  return impl_->on_configuration_update(std::move(handler));
}

void
mcbp_session::on_config_push(config_push_handler handler)
{
  return impl_->on_config_push(std::move(handler));
}

void
mcbp_session::share_applied_revision(std::shared_ptr<applied_revision> revision)
{
  return impl_->share_applied_revision(std::move(revision));
}

auto
mcbp_session::supported_features() const -> std::vector<protocol::hello_feature>
{
  return impl_->supported_features();
}

auto
mcbp_session::unit_test_api() const -> mcbp_session_unit_test_api
{
  return mcbp_session_unit_test_api(impl_);
}

auto
mcbp_session_unit_test_api::make_session_with_stream(
  const std::string& client_id,
  const std::string& node_uuid,
  asio::io_context& ctx,
  std::unique_ptr<stream_impl> stream,
  couchbase::core::origin origin,
  std::shared_ptr<impl::bootstrap_state_listener> state_listener,
  std::optional<std::string> bucket_name,
  std::vector<protocol::hello_feature> known_features) -> mcbp_session
{
  return mcbp_session{ std::make_shared<mcbp_session_impl>(client_id,
                                                           node_uuid,
                                                           ctx,
                                                           std::move(stream),
                                                           std::move(origin),
                                                           std::move(state_listener),
                                                           std::move(bucket_name),
                                                           std::move(known_features)) };
}

mcbp_session_unit_test_api::mcbp_session_unit_test_api(std::shared_ptr<mcbp_session_impl> impl)
  : impl_{ std::move(impl) }
{
}

auto
mcbp_session_unit_test_api::pending_opcodes() const -> std::vector<protocol::client_opcode>
{
  return impl_->pending_opcodes();
}

auto
mcbp_session_unit_test_api::pending_frames() const -> std::vector<std::vector<std::byte>>
{
  return impl_->pending_frames();
}

void
mcbp_session_unit_test_api::update_configuration(topology::configuration config) const
{
  impl_->update_configuration(std::move(config));
}

void
mcbp_session_unit_test_api::set_bootstrap_address(std::string address) const
{
  impl_->set_bootstrap_address(std::move(address));
}

auto
mcbp_session_unit_test_api::deliver_response(protocol::client_opcode opcode,
                                             std::uint16_t status,
                                             std::uint32_t opaque) const -> bool
{
  mcbp_message msg{};
  msg.header.magic = static_cast<std::uint8_t>(protocol::magic::client_response);
  msg.header.opcode = static_cast<std::uint8_t>(opcode);
  // Multi-byte header fields are in network order, as on the wire; keylen, bodylen and cas are
  // zero.
  msg.header.specific = utils::host_to_network(status);
  msg.header.opaque = utils::host_to_network(opaque);
  return impl_->handle_request(opcode, status, opaque, std::move(msg));
}

auto
mcbp_session_unit_test_api::deliver_response_with_server_duration(
  protocol::client_opcode opcode,
  std::uint16_t status,
  std::uint32_t opaque,
  std::uint16_t encoded_duration) const -> bool
{
  mcbp_message msg{};
  msg.header.magic = static_cast<std::uint8_t>(protocol::magic::alt_client_response);
  msg.header.opcode = static_cast<std::uint8_t>(opcode);
  msg.header.specific = utils::host_to_network(status);
  msg.header.opaque = utils::host_to_network(opaque);
  // One framing extra: frame id 0 (server duration), two bytes long. In this format byte 2 of the
  // header is the framing extras length and byte 3 the key length.
  const std::array<std::byte, 2> sizes{ std::byte{ 3 }, std::byte{ 0 } };
  std::memcpy(&msg.header.keylen, sizes.data(), sizes.size());
  const auto network_duration = utils::host_to_network(encoded_duration);
  std::array<std::byte, 2> duration_bytes{};
  std::memcpy(duration_bytes.data(), &network_duration, duration_bytes.size());
  msg.body = { std::byte{ 0x02 }, duration_bytes[0], duration_bytes[1] };
  msg.header.bodylen = utils::host_to_network(static_cast<std::uint32_t>(msg.body.size()));
  return impl_->handle_request(opcode, status, opaque, std::move(msg));
}

void
mcbp_session_unit_test_api::on_before_subscribe(std::function<void(std::uint32_t)> hook) const
{
  impl_->on_before_subscribe(std::move(hook));
}

void
mcbp_session::ping(const std::shared_ptr<diag::ping_reporter>& handler,
                   std::optional<std::chrono::milliseconds> timeout) const
{
  return impl_->ping(handler, timeout);
}

auto
mcbp_session::supports_gcccp() const -> bool
{
  return impl_->supports_gcccp();
}

auto
mcbp_session::decode_error_code(std::uint16_t code) -> std::optional<key_value_error_map_info>
{
  return impl_->decode_error_code(code);
}

void
mcbp_session::handle_not_my_vbucket(const mcbp_message& msg) const
{
  return impl_->handle_not_my_vbucket(msg);
}

void
mcbp_session::update_collection_uid(const std::string& path, std::uint32_t uid)
{
  return impl_->update_collection_uid(path, uid);
}

void
mcbp_session::erase_collection_uid(const std::string& path, std::uint32_t expected_uid)
{
  return impl_->erase_collection_uid(path, expected_uid);
}

void
mcbp_session::write_and_subscribe(const std::shared_ptr<mcbp::queue_request>& request,
                                  const std::shared_ptr<response_handler>& handler)
{
  return impl_->write_and_subscribe(request, handler);
}

void
mcbp_session::write_and_flush(std::vector<std::byte>&& buffer)
{
  return impl_->write_and_flush(std::move(buffer));
}

} // namespace couchbase::core::io
