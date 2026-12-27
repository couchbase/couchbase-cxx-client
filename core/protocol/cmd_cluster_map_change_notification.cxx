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

#include "cmd_cluster_map_change_notification.hxx"
#include "cmd_get_cluster_config.hxx"
#include "core/topology/configuration_json.hxx"
#include "core/utils/byteswap.hxx"
#include "core/utils/json.hxx"

#include <gsl/assert>

#include <cstddef>
#include <cstring>

namespace couchbase::core::protocol
{
auto
cluster_map_change_notification_request_body::parse(const header_buffer& header,
                                                    const std::vector<std::byte>& body,
                                                    const cmd_info& info) -> bool
{
  Expects(header[1] == static_cast<std::byte>(opcode));

  const auto ext_size = std::to_integer<std::uint8_t>(header[4]);
  std::uint16_t key_size = 0;
  memcpy(&key_size, header.data() + 2, sizeof(key_size));
  key_size = utils::network_to_host(key_size);
  const std::size_t prefix_size =
    static_cast<std::size_t>(ext_size) + static_cast<std::size_t>(key_size);
  if (prefix_size > body.size()) {
    valid_ = false;
    return false;
  }

  std::size_t offset = ext_size;
  extras_size_ = ext_size;
  revision_.reset();
  if (ext_size == 4) {
    memcpy(&protocol_revision_, body.data(), sizeof(protocol_revision_));
    protocol_revision_ = utils::network_to_host(protocol_revision_);
    revision_ = topology::configuration::revision_id{
      std::int64_t{ 0 },
      static_cast<std::int64_t>(protocol_revision_),
    };
  } else if (ext_size == 16) {
    std::uint64_t field = 0;
    memcpy(&field, body.data(), sizeof(field));
    const auto epoch = static_cast<std::int64_t>(utils::network_to_host(field));
    memcpy(&field, body.data() + sizeof(field), sizeof(field));
    const auto rev = static_cast<std::int64_t>(utils::network_to_host(field));
    if (rev >= 0) {
      // A negative epoch is uninitialised: kept absent, as for a configuration without revEpoch.
      revision_ =
        topology::configuration::revision_id{ epoch < 0 ? std::nullopt : std::optional{ epoch },
                                              rev };
    }
  }
  const auto* data_ptr = reinterpret_cast<const char*>(body.data());
  bucket_.assign(data_ptr + offset, data_ptr + offset + key_size);
  offset += key_size;
  if (body.size() > offset) {
    config_text_.emplace(data_ptr + offset, body.size() - offset);
  } else {
    config_text_.reset();
  }
  info_ = info;
  valid_ = true;
  return true;
}

auto
cluster_map_change_notification_request_body::config() const
  -> std::optional<topology::configuration>
{
  if (!config_text_) {
    return std::nullopt;
  }
  try {
    return parse_config(config_text_.value(), info_.endpoint_address, info_.endpoint_port);
  } catch (const std::exception& e) {
    parse_error_.emplace(e.what());
    return std::nullopt;
  }
}
} // namespace couchbase::core::protocol
