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

#include "cmd_info.hxx"
#include "core/io/mcbp_message.hxx"
#include "core/topology/configuration.hxx"
#include "server_opcode.hxx"

namespace couchbase::core::protocol
{

class cluster_map_change_notification_request_body
{
public:
  static const inline server_opcode opcode = server_opcode::cluster_map_change_notification;

private:
  bool valid_{ false };
  std::uint8_t extras_size_{ 0 };
  std::uint32_t protocol_revision_{};
  std::optional<topology::configuration::revision_id> revision_{};
  std::string bucket_{};
  std::optional<std::string_view> config_text_;
  cmd_info info_{};
  // Written by config(), which is const because it parses on each call.
  mutable std::optional<std::string> parse_error_{};

public:
  [[nodiscard]] auto valid() const -> bool
  {
    return valid_;
  }

  [[nodiscard]] auto extras_size() const -> std::uint8_t
  {
    return extras_size_;
  }

  [[nodiscard]] auto protocol_revision() const -> std::uint32_t
  {
    return protocol_revision_;
  }

  /// The (epoch, rev) from 16-byte extras (with rev >= 0) or (0, u32) from 4-byte extras;
  /// std::nullopt for any other extras form.
  [[nodiscard]] auto revision() const -> const std::optional<topology::configuration::revision_id>&
  {
    return revision_;
  }

  /// The bucket named by the key; empty for the global configuration.
  [[nodiscard]] auto bucket() const -> const std::string&
  {
    return bucket_;
  }

  /// Parses the configuration text on each call; std::nullopt if absent or invalid. Reads the
  /// body given to parse(), which must still be alive.
  [[nodiscard]] auto config() const -> std::optional<topology::configuration>;

  [[nodiscard]] auto config_text() const -> const std::optional<std::string_view>&
  {
    return config_text_;
  }

  /** Set by config() when it could not parse config_text(). */
  [[nodiscard]] auto parse_error() const -> const std::optional<std::string>&
  {
    return parse_error_;
  }

  auto parse(const header_buffer& header, const std::vector<std::byte>& body, const cmd_info& info)
    -> bool;
};

} // namespace couchbase::core::protocol
