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

#include "cmd_get_cluster_config.hxx"

#include "core/topology/configuration_json.hxx"
#include "core/utils/byteswap.hxx"
#include "core/utils/json.hxx"

#include <gsl/assert>
#include <tao/json/value.hpp>

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace couchbase::core::protocol
{
namespace
{
class top_level_config_scanner
{
public:
  explicit top_level_config_scanner(std::string_view input) noexcept
    : input_(input)
  {
  }

  [[nodiscard]] auto scan(std::optional<std::string_view> expected_bucket) noexcept
    -> std::optional<topology::configuration::revision_id>
  {
    skip_ws();
    if (eof() || peek() != '{') {
      return std::nullopt;
    }
    ++pos_;
    skip_ws();
    if (eof() || peek() == '}') {
      return std::nullopt;
    }

    bool saw_rev = false;
    std::int64_t rev = 0;
    bool saw_epoch = false;
    std::int64_t epoch = 0;
    bool saw_name = false;

    while (true) {
      key_kind kind = key_kind::other;
      if (!read_key(kind)) {
        return std::nullopt;
      }
      skip_ws();
      if (eof() || peek() != ':') {
        return std::nullopt;
      }
      ++pos_;
      skip_ws();

      switch (kind) {
        case key_kind::rev:
          if (saw_rev || !parse_non_negative_int64(rev)) {
            return std::nullopt;
          }
          saw_rev = true;
          break;
        case key_kind::rev_epoch:
          if (saw_epoch || !parse_non_negative_int64(epoch)) {
            return std::nullopt;
          }
          saw_epoch = true;
          break;
        case key_kind::name:
          if (saw_name) {
            return std::nullopt;
          }
          saw_name = true;
          if (expected_bucket.has_value()) {
            if (!match_string(expected_bucket.value())) {
              return std::nullopt;
            }
          } else {
            if (!consume_literal("null")) {
              return std::nullopt;
            }
          }
          break;
        case key_kind::other:
          if (!skip_value()) {
            return std::nullopt;
          }
          break;
      }

      skip_ws();
      if (eof()) {
        return std::nullopt;
      }

      const char delim = peek();
      if (delim != ',' && delim != '}') {
        return std::nullopt;
      }

      if (saw_rev && saw_epoch && saw_name) {
        if (delim == '}') {
          ++pos_;
          skip_ws();
          if (!eof()) {
            return std::nullopt;
          }
        }
        return topology::configuration::revision_id{ epoch, rev };
      }

      ++pos_;
      skip_ws();
      if (delim == '}') {
        if (!eof()) {
          return std::nullopt;
        }
        break;
      }
      if (eof()) {
        return std::nullopt;
      }
    }

    if (!saw_rev || (expected_bucket.has_value() && !saw_name)) {
      return std::nullopt;
    }
    return topology::configuration::revision_id{
      saw_epoch ? std::optional<std::int64_t>{ epoch } : std::nullopt,
      rev,
    };
  }

private:
  enum class key_kind : std::uint8_t {
    other,
    name,
    rev,
    rev_epoch,
  };

  enum class container_state : std::uint8_t {
    array_start,
    array_after_value,
    array_after_comma,
    object_start,
    object_after_value,
    object_after_comma,
  };

  static constexpr std::size_t max_skip_depth{ 128 };

  [[nodiscard]] auto eof() const noexcept -> bool
  {
    return pos_ >= input_.size();
  }

  [[nodiscard]] auto peek() const noexcept -> char
  {
    return input_[pos_];
  }

  void skip_ws() noexcept
  {
    while (pos_ < input_.size()) {
      const char ch = input_[pos_];
      if (ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r') {
        ++pos_;
      } else {
        break;
      }
    }
  }

  [[nodiscard]] static auto hex_value(char ch) noexcept -> int
  {
    if (ch >= '0' && ch <= '9') {
      return ch - '0';
    }
    if (ch >= 'a' && ch <= 'f') {
      return 10 + (ch - 'a');
    }
    if (ch >= 'A' && ch <= 'F') {
      return 10 + (ch - 'A');
    }
    return -1;
  }

  [[nodiscard]] auto read_hex4(std::uint16_t& out) noexcept -> bool
  {
    if (input_.size() - pos_ < 4) {
      return false;
    }
    std::uint32_t value = 0;
    for (std::size_t i = 0; i < 4; ++i) {
      const int digit = hex_value(input_[pos_ + i]);
      if (digit < 0) {
        return false;
      }
      value = (value << 4U) | static_cast<std::uint32_t>(digit);
    }
    pos_ += 4;
    out = static_cast<std::uint16_t>(value);
    return true;
  }

  [[nodiscard]] static auto encode_utf8(std::uint32_t cp, std::array<char, 4>& buf) noexcept
    -> std::size_t
  {
    if (cp <= 0x7fU) {
      buf[0] = static_cast<char>(cp);
      return 1;
    }
    if (cp <= 0x7ffU) {
      buf[0] = static_cast<char>(0xc0U | (cp >> 6U));
      buf[1] = static_cast<char>(0x80U | (cp & 0x3fU));
      return 2;
    }
    if (cp <= 0xffffU) {
      buf[0] = static_cast<char>(0xe0U | (cp >> 12U));
      buf[1] = static_cast<char>(0x80U | ((cp >> 6U) & 0x3fU));
      buf[2] = static_cast<char>(0x80U | (cp & 0x3fU));
      return 3;
    }
    buf[0] = static_cast<char>(0xf0U | (cp >> 18U));
    buf[1] = static_cast<char>(0x80U | ((cp >> 12U) & 0x3fU));
    buf[2] = static_cast<char>(0x80U | ((cp >> 6U) & 0x3fU));
    buf[3] = static_cast<char>(0x80U | (cp & 0x3fU));
    return 4;
  }

  template<typename EmitFn>
  [[nodiscard]] auto read_string(EmitFn emit) noexcept -> bool
  {
    if (eof() || peek() != '"') {
      return false;
    }
    ++pos_;

    while (pos_ < input_.size()) {
      const std::size_t chunk_start = pos_;
      while (pos_ < input_.size()) {
        const auto byte = static_cast<unsigned char>(input_[pos_]);
        if (byte == '"' || byte == '\\') {
          break;
        }
        if (byte < 0x20U) {
          return false;
        }
        ++pos_;
      }
      if (pos_ > chunk_start) {
        emit(input_.substr(chunk_start, pos_ - chunk_start));
      }
      if (eof()) {
        return false;
      }
      if (peek() == '"') {
        ++pos_;
        return true;
      }

      // Escape sequence starting at '\'.
      ++pos_;
      if (eof()) {
        return false;
      }
      const char esc = input_[pos_++];
      char single = 0;
      switch (esc) {
        case '"':
          single = '"';
          break;
        case '\\':
          single = '\\';
          break;
        case '/':
          single = '/';
          break;
        case 'b':
          single = '\b';
          break;
        case 'f':
          single = '\f';
          break;
        case 'n':
          single = '\n';
          break;
        case 'r':
          single = '\r';
          break;
        case 't':
          single = '\t';
          break;
        case 'u': {
          std::uint16_t u1 = 0;
          if (!read_hex4(u1)) {
            return false;
          }
          std::uint32_t cp = u1;
          if (u1 >= 0xdc00U && u1 <= 0xdfffU) {
            return false;
          }
          if (u1 >= 0xd800U && u1 <= 0xdbffU) {
            if (input_.size() - pos_ < 2 || input_[pos_] != '\\' || input_[pos_ + 1] != 'u') {
              return false;
            }
            pos_ += 2;
            std::uint16_t u2 = 0;
            if (!read_hex4(u2) || u2 < 0xdc00U || u2 > 0xdfffU) {
              return false;
            }
            cp = 0x10000U + (((u1 - 0xd800U) << 10U) | (u2 - 0xdc00U));
          }
          std::array<char, 4> utf8{};
          const std::size_t utf8_len = encode_utf8(cp, utf8);
          emit(std::string_view{ utf8.data(), utf8_len });
          continue;
        }
        default:
          return false;
      }
      emit(std::string_view{ &single, 1 });
    }
    return false;
  }

  [[nodiscard]] auto read_key(key_kind& out) noexcept -> bool
  {
    std::array<char, 8> buf{};
    std::size_t total_len = 0;
    const bool ok = read_string([&](std::string_view chunk) noexcept {
      if (total_len < buf.size()) {
        const std::size_t copy_len = std::min(chunk.size(), buf.size() - total_len);
        for (std::size_t i = 0; i < copy_len; ++i) {
          buf[total_len + i] = chunk[i];
        }
      }
      total_len += chunk.size();
    });
    if (!ok) {
      return false;
    }
    if (total_len <= buf.size()) {
      const std::string_view key{ buf.data(), total_len };
      if (key == "rev") {
        out = key_kind::rev;
        return true;
      }
      if (key == "revEpoch") {
        out = key_kind::rev_epoch;
        return true;
      }
      if (key == "name") {
        out = key_kind::name;
        return true;
      }
    }
    out = key_kind::other;
    return true;
  }

  [[nodiscard]] auto match_string(std::string_view expected) noexcept -> bool
  {
    std::size_t matched = 0;
    bool equal = true;
    const bool ok = read_string([&](std::string_view chunk) noexcept {
      if (!equal) {
        return;
      }
      if (chunk.size() > expected.size() - matched ||
          expected.substr(matched, chunk.size()) != chunk) {
        equal = false;
        return;
      }
      matched += chunk.size();
    });
    return ok && equal && matched == expected.size();
  }

  [[nodiscard]] auto skip_string() noexcept -> bool
  {
    return read_string([](std::string_view) noexcept {
    });
  }

  [[nodiscard]] auto consume_literal(std::string_view literal) noexcept -> bool
  {
    if (input_.size() - pos_ < literal.size() || input_.substr(pos_, literal.size()) != literal) {
      return false;
    }
    pos_ += literal.size();
    return true;
  }

  [[nodiscard]] static auto is_digit(char ch) noexcept -> bool
  {
    return ch >= '0' && ch <= '9';
  }

  [[nodiscard]] auto parse_non_negative_int64(std::int64_t& out) noexcept -> bool
  {
    if (eof() || !is_digit(peek())) {
      return false;
    }
    const std::size_t start = pos_;
    if (peek() == '0') {
      ++pos_;
      if (!eof() && is_digit(peek())) {
        return false;
      }
    } else {
      while (!eof() && is_digit(peek())) {
        ++pos_;
      }
    }
    if (!eof() && (peek() == '.' || peek() == 'e' || peek() == 'E')) {
      return false;
    }
    const auto [ptr, ec] = std::from_chars(input_.data() + start, input_.data() + pos_, out);
    return ec == std::errc{} && ptr == input_.data() + pos_;
  }

  [[nodiscard]] auto skip_number() noexcept -> bool
  {
    if (!eof() && peek() == '-') {
      ++pos_;
    }
    if (eof() || !is_digit(peek())) {
      return false;
    }
    if (peek() == '0') {
      ++pos_;
      if (!eof() && is_digit(peek())) {
        return false;
      }
    } else {
      while (!eof() && is_digit(peek())) {
        ++pos_;
      }
    }
    if (!eof() && peek() == '.') {
      ++pos_;
      if (eof() || !is_digit(peek())) {
        return false;
      }
      while (!eof() && is_digit(peek())) {
        ++pos_;
      }
    }
    if (!eof() && (peek() == 'e' || peek() == 'E')) {
      ++pos_;
      if (!eof() && (peek() == '+' || peek() == '-')) {
        ++pos_;
      }
      if (eof() || !is_digit(peek())) {
        return false;
      }
      while (!eof() && is_digit(peek())) {
        ++pos_;
      }
    }
    return true;
  }

  [[nodiscard]] auto skip_scalar() noexcept -> bool
  {
    if (eof()) {
      return false;
    }
    switch (peek()) {
      case '"':
        return skip_string();
      case 't':
        return consume_literal("true");
      case 'f':
        return consume_literal("false");
      case 'n':
        return consume_literal("null");
      default:
        return skip_number();
    }
  }

  [[nodiscard]] auto skip_value() noexcept -> bool
  {
    if (eof()) {
      return false;
    }
    const char first = peek();
    if (first != '{' && first != '[') {
      return skip_scalar();
    }

    std::array<container_state, max_skip_depth> stack{};
    std::size_t depth = 0;
    stack[depth++] = (first == '{') ? container_state::object_start : container_state::array_start;
    ++pos_;

    while (depth > 0) {
      skip_ws();
      if (eof()) {
        return false;
      }
      auto& top = stack[depth - 1];
      switch (top) {
        case container_state::array_start:
          if (peek() == ']') {
            ++pos_;
            --depth;
            continue;
          }
          top = container_state::array_after_value;
          break;
        case container_state::array_after_comma:
          top = container_state::array_after_value;
          break;
        case container_state::array_after_value:
          if (peek() == ']') {
            ++pos_;
            --depth;
            continue;
          }
          if (peek() == ',') {
            ++pos_;
            top = container_state::array_after_comma;
            continue;
          }
          return false;
        case container_state::object_start:
          if (peek() == '}') {
            ++pos_;
            --depth;
            continue;
          }
          if (!skip_string()) {
            return false;
          }
          skip_ws();
          if (eof() || peek() != ':') {
            return false;
          }
          ++pos_;
          skip_ws();
          top = container_state::object_after_value;
          break;
        case container_state::object_after_comma:
          if (!skip_string()) {
            return false;
          }
          skip_ws();
          if (eof() || peek() != ':') {
            return false;
          }
          ++pos_;
          skip_ws();
          top = container_state::object_after_value;
          break;
        case container_state::object_after_value:
          if (peek() == '}') {
            ++pos_;
            --depth;
            continue;
          }
          if (peek() == ',') {
            ++pos_;
            top = container_state::object_after_comma;
            continue;
          }
          return false;
      }

      if (eof()) {
        return false;
      }
      const char val = peek();
      if (val == '{' || val == '[') {
        if (depth >= max_skip_depth) {
          return false;
        }
        stack[depth++] =
          (val == '{') ? container_state::object_start : container_state::array_start;
        ++pos_;
      } else if (!skip_scalar()) {
        return false;
      }
    }
    return true;
  }

  std::string_view input_;
  std::size_t pos_{ 0 };
};
} // namespace

auto
scan_config_revision(std::string_view input,
                     std::optional<std::string_view> expected_bucket) noexcept
  -> std::optional<topology::configuration::revision_id>
{
  return top_level_config_scanner{ input }.scan(expected_bucket);
}

auto
parse_config(std::string_view input, std::string_view endpoint_address, std::uint16_t endpoint_port)
  -> topology::configuration
{
  auto config = utils::json::parse(input).as<topology::configuration>();
  for (auto& node : config.nodes) {
    if (node.hostname == "$HOST") {
      node.hostname = endpoint_address;
    }
    for (auto& [net, alt_addr] : node.alt) {
      if (alt_addr.hostname == "$HOST") {
        alt_addr.hostname = endpoint_address;
      }
    }
  }

  // workaround for servers which don't specify this_node
  {
    bool has_this_node = false;
    for (const auto& node : config.nodes) {
      if (node.this_node) {
        has_this_node = true;
        break;
      }
    }

    if (!has_this_node) {
      for (auto& node : config.nodes) {
        auto kv_port = node.port_or(couchbase::core::service_type::key_value, false, 0);
        auto kv_tls_port = node.port_or(couchbase::core::service_type::key_value, true, 0);
        if (node.hostname == endpoint_address &&
            (kv_port == endpoint_port || kv_tls_port == endpoint_port)) {
          node.this_node = true;
          break;
        }
      }
    }
  }

  return config;
}

auto
get_cluster_config_response_body::parse(key_value_status_code status,
                                        const header_buffer& header,
                                        std::uint8_t framing_extras_size,
                                        std::uint16_t key_size,
                                        std::uint8_t extras_size,
                                        const std::vector<std::byte>& body,
                                        const cmd_info& info) -> bool
{
  Expects(header[1] == static_cast<std::byte>(opcode));
  if (status == key_value_status_code::success) {
    const std::size_t offset = static_cast<std::size_t>(framing_extras_size) +
                               static_cast<std::size_t>(key_size) +
                               static_cast<std::size_t>(extras_size);
    if (offset > body.size()) {
      return false;
    }
    const std::string_view config_text{ reinterpret_cast<const char*>(body.data()) + offset,
                                        body.size() - offset };
    if (config_text.empty()) {
      empty_reply_ = true;
      return true;
    }
    try {
      config_ = parse_config(config_text, info.endpoint_address, info.endpoint_port);
      config_text_.emplace(config_text);
    } catch (const std::exception& e) {
      config_text_.emplace(config_text);
      parse_error_.emplace(e.what());
      return false;
    }
    return true;
  }
  return false;
}

void
get_cluster_config_request_body::known_version(const topology::configuration::revision_id& revision)
{
  extras_.clear();
  if (!revision.rev.has_value() || *revision.rev < 1) {
    return;
  }
  const std::int64_t epoch = revision.epoch.value_or(-1);
  if (epoch < 1 && epoch != -1) {
    return;
  }
  extras_.resize(16);
  const auto wire_epoch = utils::host_to_network(static_cast<std::uint64_t>(epoch));
  const auto wire_rev = utils::host_to_network(static_cast<std::uint64_t>(*revision.rev));
  std::memcpy(extras_.data(), &wire_epoch, sizeof(wire_epoch));
  std::memcpy(extras_.data() + sizeof(wire_epoch), &wire_rev, sizeof(wire_rev));
}
} // namespace couchbase::core::protocol
