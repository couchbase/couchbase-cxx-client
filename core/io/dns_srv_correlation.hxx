/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2026-Present Couchbase, Inc.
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

#include "dns_message.hxx"

#include <asio/ip/address.hpp>
#include <asio/ip/udp.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace couchbase::core::io::dns
{
enum class srv_reply_status {
  accepted,
  truncated,
  mismatched_id,
  unexpected_header,
  mismatched_question,
  mismatched_owner,
};

[[nodiscard]] inline auto
ascii_equal_case_insensitive(std::string_view lhs, std::string_view rhs) -> bool
{
  if (lhs.size() != rhs.size()) {
    return false;
  }
  for (std::size_t i = 0; i < lhs.size(); ++i) {
    const auto a = static_cast<unsigned char>(lhs[i]);
    const auto b = static_cast<unsigned char>(rhs[i]);
    const auto lower_a = (a >= 'A' && a <= 'Z') ? static_cast<unsigned char>(a - 'A' + 'a') : a;
    const auto lower_b = (b >= 'A' && b <= 'Z') ? static_cast<unsigned char>(b - 'A' + 'a') : b;
    if (lower_a != lower_b) {
      return false;
    }
  }
  return true;
}

[[nodiscard]] inline auto
names_equal_case_insensitive(const resource_name& lhs, const resource_name& rhs) -> bool
{
  if (lhs.labels.size() != rhs.labels.size()) {
    return false;
  }
  for (std::size_t i = 0; i < lhs.labels.size(); ++i) {
    if (!ascii_equal_case_insensitive(lhs.labels[i], rhs.labels[i])) {
      return false;
    }
  }
  return true;
}

[[nodiscard]] inline auto
is_valid_dns_label(std::string_view label) -> bool
{
  constexpr std::size_t max_label_len{ 63 };
  if (label.empty() || label.size() > max_label_len) {
    return false;
  }
  return std::all_of(label.begin(), label.end(), [](char ch) {
    const auto byte = static_cast<unsigned char>(ch);
    return byte > 0x20U && byte != 0x7fU && ch != '.';
  });
}

// Builds and validates an RFC 1035 / RFC 2782 SRV question (`<service>._tcp.<name>`).
// Strips a single trailing root dot on `name`, and rejects invalid labels, labels > 63 octets,
// or wire names exceeding 255 octets.
[[nodiscard]] inline auto
build_srv_question(std::string_view name, std::string_view service)
  -> std::optional<question_record>
{
  constexpr std::size_t max_wire_name_len{ 255 };
  constexpr std::string_view protocol{ "_tcp" };

  if (!is_valid_dns_label(service)) {
    return std::nullopt;
  }
  if (!name.empty() && name.back() == '.') {
    name.remove_suffix(1);
  }
  if (name.empty()) {
    return std::nullopt;
  }

  question_record qr{};
  qr.klass = resource_class::in;
  qr.type = resource_type::srv;
  qr.name.labels.emplace_back(service);
  qr.name.labels.emplace_back(protocol);

  std::size_t wire_len = (1U + service.size()) + (1U + protocol.size()) + 1U; // includes root 0x00
  std::size_t pos = 0;
  while (pos <= name.size()) {
    const auto dot = name.find('.', pos);
    const auto end = (dot == std::string_view::npos) ? name.size() : dot;
    const auto label = name.substr(pos, end - pos);
    if (!is_valid_dns_label(label)) {
      return std::nullopt;
    }
    wire_len += 1U + label.size();
    if (wire_len > max_wire_name_len) {
      return std::nullopt;
    }
    qr.name.labels.emplace_back(label);
    if (dot == std::string_view::npos) {
      break;
    }
    pos = dot + 1U;
  }

  return qr;
}

[[nodiscard]] inline auto
normalize_ip_address(const asio::ip::address& addr) -> asio::ip::address
{
  if (addr.is_v6() && addr.to_v6().is_v4_mapped()) {
    return asio::ip::make_address_v4(asio::ip::v4_mapped, addr.to_v6());
  }
  return addr;
}

[[nodiscard]] inline auto
is_expected_udp_sender(const asio::ip::udp::endpoint& sender,
                       const asio::ip::address& expected_address,
                       std::uint16_t expected_port) -> bool
{
  return expected_port != 0 && sender.port() == expected_port &&
         normalize_ip_address(sender.address()) == normalize_ip_address(expected_address);
}

// Resolves the canonical owner name for SRV answers by following any IN CNAME chain rooted at
// `qname`. Returns nullptr if the chain contains a cycle or ambiguous CNAMEs for the same owner.
[[nodiscard]] inline auto
resolve_srv_owner_name(const resource_name& qname, const std::vector<cname_record>& cnames)
  -> const resource_name*
{
  const resource_name* current = &qname;
  std::vector<const resource_name*> visited;
  visited.reserve(cnames.size() + 1U);
  visited.push_back(current);

  for (std::size_t step = 0; step < cnames.size(); ++step) {
    const resource_name* next = nullptr;
    for (const auto& cname : cnames) {
      if (names_equal_case_insensitive(cname.name, *current)) {
        if (next != nullptr) {
          return nullptr;
        }
        next = &cname.target;
      }
    }
    if (next == nullptr) {
      return current;
    }
    const bool seen =
      std::any_of(visited.begin(), visited.end(), [next](const resource_name* prev) {
        return names_equal_case_insensitive(*prev, *next);
      });
    if (seen) {
      return nullptr;
    }
    visited.push_back(next);
    current = next;
  }

  for (const auto& cname : cnames) {
    if (names_equal_case_insensitive(cname.name, *current)) {
      return nullptr;
    }
  }
  return current;
}

[[nodiscard]] inline auto
correlate_srv_reply(const dns_message& message,
                    std::uint16_t expected_id,
                    const question_record& expected_question,
                    bool allow_truncation) -> srv_reply_status
{
  if (message.header.id != expected_id) {
    return srv_reply_status::mismatched_id;
  }
  if (message.header.flags.qr != message_type::response ||
      message.header.flags.opcode != opcode::standard_query) {
    return srv_reply_status::unexpected_header;
  }
  if (message.questions.size() != 1) {
    return srv_reply_status::mismatched_question;
  }
  const auto& question = message.questions.front();
  if (question.type != expected_question.type || question.klass != expected_question.klass ||
      !names_equal_case_insensitive(question.name, expected_question.name)) {
    return srv_reply_status::mismatched_question;
  }
  if (allow_truncation && message.header.flags.tc == truncation::yes) {
    return srv_reply_status::truncated;
  }
  const resource_name* expected_owner =
    resolve_srv_owner_name(expected_question.name, message.cnames);
  if (expected_owner == nullptr) {
    return srv_reply_status::mismatched_owner;
  }
  const bool owners_match = std::all_of(
    message.answers.begin(), message.answers.end(), [expected_owner](const srv_record& answer) {
      return names_equal_case_insensitive(answer.name, *expected_owner);
    });
  if (!owners_match) {
    return srv_reply_status::mismatched_owner;
  }
  return srv_reply_status::accepted;
}
} // namespace couchbase::core::io::dns
