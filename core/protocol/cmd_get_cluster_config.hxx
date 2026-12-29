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

#include "client_opcode.hxx"
#include "cmd_info.hxx"
#include "core/io/mcbp_message.hxx"
#include "core/topology/configuration.hxx"
#include "status.hxx"

#include <string_view>

namespace couchbase::core::protocol
{

auto
parse_config(std::string_view input, std::string_view endpoint_address, std::uint16_t endpoint_port)
  -> topology::configuration;

/**
 * Extracts the top-level (revEpoch, rev) revision from a JSON cluster configuration when its
 * top-level "name" field matches @p expected_bucket (or is absent / null when @p expected_bucket
 * is empty).
 *
 * Scans top-level object members iteratively with zero heap allocations and stops once "name",
 * "rev", and "revEpoch" are all read. Top-level keys are assumed unique: a key repeated after
 * that point is not read, while parse_config() keeps its last occurrence. Returns std::nullopt
 * when "rev" is absent, the bucket name does not match, "rev", "revEpoch", or "name" repeats
 * before that point, or any scanned token is malformed or unsupported so callers can fall back
 * to parse_config().
 */
[[nodiscard]] auto
scan_config_revision(std::string_view input,
                     std::optional<std::string_view> expected_bucket) noexcept
  -> std::optional<topology::configuration::revision_id>;

class get_cluster_config_response_body
{
public:
  static const inline client_opcode opcode = client_opcode::get_cluster_config;

private:
  topology::configuration config_{};
  std::optional<std::string_view> config_text_;
  std::optional<std::string> parse_error_{};
  bool empty_reply_{ false };

public:
  [[nodiscard]] auto config() -> const topology::configuration&
  {
    return config_;
  }

  [[nodiscard]] auto config_text() const -> const std::optional<std::string_view>&
  {
    return config_text_;
  }

  /** Set, along with config_text(), when the config could not be parsed. */
  [[nodiscard]] auto parse_error() const -> const std::optional<std::string>&
  {
    return parse_error_;
  }

  /** True when a success response carried an empty value (0x1d known-version unchanged reply). */
  [[nodiscard]] auto empty_reply() const -> bool
  {
    return empty_reply_;
  }

  auto parse(key_value_status_code status,
             const header_buffer& header,
             std::uint8_t framing_extras_size,
             std::uint16_t key_size,
             std::uint8_t extras_size,
             const std::vector<std::byte>& body,
             const cmd_info& info) -> bool;
};

class get_cluster_config_request_body
{
public:
  using response_body_type = get_cluster_config_response_body;
  static const inline client_opcode opcode = client_opcode::get_cluster_config;

  /**
   * Attaches the 16-byte big-endian (epoch, rev) extras payload for known-version
   * GET_CLUSTER_CONFIG (0x1d). Leaves extras empty when rev < 1 or epoch is outside
   * kv_engine's accepted range (epoch >= 1, or absent / -1 for uninitialised epoch).
   */
  void known_version(const topology::configuration::revision_id& revision);

  [[nodiscard]] auto key() const -> const std::string&
  {
    return empty_string;
  }

  [[nodiscard]] auto framing_extras() const -> const auto&
  {
    return empty_buffer;
  }

  [[nodiscard]] auto extras() const -> const std::vector<std::byte>&
  {
    return extras_;
  }

  [[nodiscard]] auto value() const -> const auto&
  {
    return empty_buffer;
  }

  [[nodiscard]] auto size() const -> std::size_t
  {
    return extras_.size();
  }

private:
  std::vector<std::byte> extras_{};
};

} // namespace couchbase::core::protocol
