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

#include "mcbp_parser.hxx"

#include "core/logger/logger.hxx"
#include "core/protocol/datatype.hxx"
#include "core/protocol/magic.hxx"
#include "core/utils/byteswap.hxx"

#include <snappy.h>
#include <spdlog/fmt/bin_to_hex.h>

#include <algorithm>
#include <cstring>
#include <limits>

namespace couchbase::core::io
{
// Returns the largest uncompressed Snappy payload length permitted for this frame, combining:
// 1. the parser's configured cap,
// 2. the remaining room before std::vector::max_size() and 32-bit MCBP bodylen, and
// 3. Snappy's format ceiling (at most 64 output bytes per 3-byte copy-2 tag).
auto
mcbp_parser::max_allowed_snappy_uncompressed_length(std::size_t compressed_size,
                                                    std::size_t prefix_size,
                                                    std::size_t max_body_capacity,
                                                    std::size_t configured_limit) -> std::size_t
{
  const std::size_t max_body_size =
    std::min<std::size_t>(max_body_capacity, std::numeric_limits<std::uint32_t>::max());
  const std::size_t effective_limit = std::min(configured_limit, max_body_size - prefix_size);

  constexpr std::size_t max_snappy_copy_bytes{ 64 };
  constexpr std::size_t min_snappy_copy_tag_bytes{ 3 };
  const std::size_t copy_tags = compressed_size / min_snappy_copy_tag_bytes;
  if (copy_tags >= effective_limit / max_snappy_copy_bytes) {
    return effective_limit;
  }
  return std::min(effective_limit, (copy_tags + 1U) * max_snappy_copy_bytes);
}

auto
mcbp_parser::next(mcbp_message& msg) -> mcbp_parser::result
{
  static const std::size_t header_size = 24;
  const std::size_t avail{ buf.size() - read_offset_ };
  if (avail < header_size) {
    if (read_offset_ != 0) {
      buf.erase(buf.begin(), buf.begin() + static_cast<std::ptrdiff_t>(read_offset_));
      read_offset_ = 0;
    }
    return result::need_data;
  }
  const auto* frame = buf.data() + read_offset_;
  std::memcpy(&msg.header, frame, header_size);
  const std::uint32_t body_size = utils::network_to_host(msg.header.bodylen);
  if (body_size > 0 && avail - header_size < body_size) {
    if (read_offset_ != 0) {
      buf.erase(buf.begin(), buf.begin() + static_cast<std::ptrdiff_t>(read_offset_));
      read_offset_ = 0;
    }
    return result::need_data;
  }
  msg.body.clear();
  std::uint32_t key_size = utils::network_to_host(msg.header.keylen);
  std::uint32_t prefix_size = static_cast<std::uint32_t>(msg.header.extlen) + key_size;
  if (msg.header.magic == static_cast<std::uint8_t>(protocol::magic::alt_client_response) ||
      msg.header.magic == static_cast<std::uint8_t>(protocol::magic::alt_client_request)) {
    const auto sizes = msg.header.alt_sizes();
    key_size = sizes.key;
    prefix_size = static_cast<std::uint32_t>(sizes.framing_extras) +
                  static_cast<std::uint32_t>(msg.header.extlen) + key_size;
  }
  // The prefix (framing extras + extras + key) must lie within the body that bodylen advertised.
  // extlen and keylen are header fields separate from bodylen, so a frame can claim
  // prefix_size > body_size. On the Snappy path "body_size - prefix_size" would underflow and the
  // prefix copy would read past the body. On the raw path the body would be shorter than the
  // extras and key that the response handlers skip by these sizes.
  if (prefix_size > body_size) {
    CB_LOG_WARNING("rejecting malformed frame: prefix_size ({}) exceeds body_size ({}), "
                   "magic={:x}, opcode={:x}, extlen={}, keylen={}",
                   prefix_size,
                   body_size,
                   msg.header.magic,
                   msg.header.opcode,
                   msg.header.extlen,
                   key_size);
    reset();
    return result::failure;
  }

  const bool is_compressed =
    protocol::has_flag(static_cast<std::byte>(msg.header.datatype), protocol::datatype::snappy);
  bool use_raw_value = true;
  if (is_compressed) {
    const auto* compressed_data = reinterpret_cast<const char*>(frame + header_size + prefix_size);
    const std::size_t compressed_size{ body_size - prefix_size };
    std::size_t uncompressed_length{ 0 };
    if (snappy::GetUncompressedLength(compressed_data, compressed_size, &uncompressed_length)) {
      const std::size_t limit = max_allowed_snappy_uncompressed_length(
        compressed_size, prefix_size, msg.body.max_size(), max_uncompressed_size_);
      if (uncompressed_length > limit) {
        CB_LOG_WARNING(
          "rejecting malformed frame: Snappy uncompressed length ({}) exceeds limit ({}), "
          "compressed_size={}, prefix_size={}, magic={:x}, opcode={:x}",
          uncompressed_length,
          limit,
          compressed_size,
          prefix_size,
          msg.header.magic,
          msg.header.opcode);
        reset();
        return result::failure;
      }
      const std::size_t initial_capacity = msg.body.capacity();
      msg.body.resize(prefix_size + uncompressed_length);
      if (prefix_size > 0) {
        std::memcpy(msg.body.data(), frame + header_size, prefix_size);
      }
      if (snappy::RawUncompress(compressed_data,
                                compressed_size,
                                reinterpret_cast<char*>(msg.body.data() + prefix_size))) {
        use_raw_value = false;
        // patch header with new body size
        msg.header.bodylen =
          utils::host_to_network(static_cast<std::uint32_t>(prefix_size + uncompressed_length));
      } else if (msg.body.capacity() > initial_capacity && msg.body.capacity() > body_size) {
        std::vector<std::byte>{}.swap(msg.body);
      } else {
        msg.body.clear();
      }
    }
  }
  if (use_raw_value) {
    msg.body.insert(msg.body.end(), frame + header_size, frame + header_size + body_size);
  }
  read_offset_ += header_size + body_size;
  if (read_offset_ == buf.size()) {
    buf.clear();
    read_offset_ = 0;
  } else if (!protocol::is_valid_magic(std::to_integer<std::uint8_t>(buf[read_offset_]))) {
    CB_LOG_WARNING(
      "parsed frame for magic={:x}, opcode={:x}, opaque={}, body_len={}. Invalid "
      "magic of the next frame: {:x}, {} "
      "bytes to parse{}",
      msg.header.magic,
      msg.header.opcode,
      msg.header.opaque,
      body_size,
      buf[read_offset_],
      buf.size() - read_offset_,
      spdlog::to_hex(buf.begin() + static_cast<std::ptrdiff_t>(read_offset_), buf.end()));
    reset();
  }
  return result::ok;
}
} // namespace couchbase::core::io
