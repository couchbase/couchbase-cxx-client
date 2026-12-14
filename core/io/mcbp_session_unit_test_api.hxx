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

#pragma once

#include "core/protocol/client_opcode.hxx"
#include "core/protocol/hello_feature.hxx"

#include <asio/fwd.hpp>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace couchbase::core
{
struct origin;

namespace impl
{
class bootstrap_state_listener;
} // namespace impl

namespace topology
{
struct configuration;
} // namespace topology
} // namespace couchbase::core

namespace couchbase::core::io
{
class mcbp_session;
class mcbp_session_impl;
class stream_impl;

class mcbp_session_unit_test_api
{
public:
  // Constructs a session backed by a caller-supplied stream_impl so tests can drive transport
  // errors deterministically on the session's own strand.
  [[nodiscard]] static auto make_session_with_stream(
    const std::string& client_id,
    const std::string& node_uuid,
    asio::io_context& ctx,
    std::unique_ptr<stream_impl> stream,
    couchbase::core::origin origin,
    std::shared_ptr<impl::bootstrap_state_listener> state_listener,
    std::optional<std::string> bucket_name = {},
    std::vector<protocol::hello_feature> known_features = {}) -> mcbp_session;
  // The opcodes of the requests written before the session bootstrapped, in the order written. A
  // request stays here whatever happens to its subscription, so a test can count writes that a
  // cancellation has already withdrawn.
  [[nodiscard]] auto pending_opcodes() const -> std::vector<protocol::client_opcode>;

  // The requests written before the session bootstrapped, as wire frames, in the order written.
  [[nodiscard]] auto pending_frames() const -> std::vector<std::vector<std::byte>>;

  // Installs a configuration as the server's would, so that has_config() holds without a bootstrap.
  void update_configuration(topology::configuration config) const;

  // Sets the address bootstrap_address() reports, which a bootstrap assigns, without starting one.
  // Set before the session is used across threads.
  void set_bootstrap_address(std::string address) const;

  // Routes a response frame with this opcode, status and opaque to its subscription, as the read
  // loop does for a frame from the socket. Returns false when nothing is subscribed under opaque.
  [[nodiscard]] auto deliver_response(protocol::client_opcode opcode,
                                      std::uint16_t status,
                                      std::uint32_t opaque) const -> bool;

  // As deliver_response(), as an alternative-format frame whose framing extras carry this encoded
  // server duration.
  [[nodiscard]] auto deliver_response_with_server_duration(protocol::client_opcode opcode,
                                                           std::uint16_t status,
                                                           std::uint32_t opaque,
                                                           std::uint16_t encoded_duration) const
    -> bool;

  // Runs before a non-bootstrapped session inserts a subscription in write_and_subscribe(). Set
  // before the session is used across threads.
  void on_before_subscribe(std::function<void(std::uint32_t)> hook) const;

private:
  friend class mcbp_session;

  explicit mcbp_session_unit_test_api(std::shared_ptr<mcbp_session_impl> impl);

  std::shared_ptr<mcbp_session_impl> impl_;
};
} // namespace couchbase::core::io
