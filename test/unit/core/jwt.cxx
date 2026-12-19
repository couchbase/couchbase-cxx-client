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

#include "framework/context.hxx"
#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "core/utils/jwt.hxx"

#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

auto
at(std::int64_t seconds) -> std::chrono::system_clock::time_point
{
  return std::chrono::system_clock::time_point{
    std::chrono::duration_cast<std::chrono::system_clock::duration>(std::chrono::seconds{ seconds })
  };
}

auto
base64url(std::string_view input) -> std::string
{
  constexpr std::string_view alphabet{
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
  };
  std::string out;
  std::size_t i = 0;
  for (; i + 2 < input.size(); i += 3) {
    const auto n = (static_cast<unsigned>(static_cast<unsigned char>(input[i])) << 16U) |
                   (static_cast<unsigned>(static_cast<unsigned char>(input[i + 1])) << 8U) |
                   static_cast<unsigned>(static_cast<unsigned char>(input[i + 2]));
    out += alphabet[(n >> 18U) & 63U];
    out += alphabet[(n >> 12U) & 63U];
    out += alphabet[(n >> 6U) & 63U];
    out += alphabet[n & 63U];
  }
  if (const auto rest = input.size() - i; rest > 0) {
    auto n = static_cast<unsigned>(static_cast<unsigned char>(input[i])) << 16U;
    if (rest == 2) {
      n |= static_cast<unsigned>(static_cast<unsigned char>(input[i + 1])) << 8U;
    }
    out += alphabet[(n >> 18U) & 63U];
    out += alphabet[(n >> 12U) & 63U];
    if (rest == 2) {
      out += alphabet[(n >> 6U) & 63U];
    }
  }
  return out;
}

auto
token_with_payload(std::string_view payload_json) -> std::string
{
  return base64url(R"({"alg":"none"})") + "." + base64url(payload_json) + ".signature";
}

void
exp_claim_is_returned([[maybe_unused]] context& ctx)
{
  const auto expiry =
    core::utils::jwt_expiry(token_with_payload(R"({"sub":"a","exp":1796295600})"));
  assert_true(expiry.has_value(), "exp is found");
  assert_true(*expiry == at(1796295600), "exp is seconds since the epoch");
  assert_true(core::utils::jwt_expiry(token_with_payload(R"({"exp":0})")) == at(0), "the epoch");
  assert_true(core::utils::jwt_expiry(token_with_payload(R"({"exp":-1})")) == at(-1),
              "before the epoch");
  assert_true(core::utils::jwt_expiry(token_with_payload(R"({"exp":1000.5})")) == at(1000) + 500ms,
              "a fraction of a second");
}

void
payload_needing_url_safe_alphabet_and_padding_is_decoded([[maybe_unused]] context& ctx)
{
  // The values put '-' and '_' through the decoder; their lengths vary the padding.
  for (const auto* name : { "", "?", "??", "???", ">>>>" }) {
    const auto json = std::string{ R"({"n":")" } + name + R"(","exp":1000})";
    const auto expiry = core::utils::jwt_expiry(token_with_payload(json));
    assert_true(expiry.has_value(), std::string{ "payload decodes: " } + json);
    assert_true(*expiry == at(1000), "exp");
  }
}

void
missing_or_non_numeric_exp_is_nullopt([[maybe_unused]] context& ctx)
{
  assert_true(!core::utils::jwt_expiry(token_with_payload(R"({"sub":"a"})")).has_value(), "no exp");
  assert_true(!core::utils::jwt_expiry(token_with_payload(R"({"exp":"soon"})")).has_value(),
              "exp is a string");
  assert_true(!core::utils::jwt_expiry(token_with_payload(R"({"exp":true})")).has_value(),
              "exp is a boolean");
  assert_true(!core::utils::jwt_expiry(token_with_payload(R"({"exp":null})")).has_value(),
              "exp is null");
  assert_true(!core::utils::jwt_expiry(token_with_payload(R"({"exp":1e300})")).has_value(),
              "exp out of range");
  // The period of system_clock::duration differs between standard libraries.
  using std::chrono::duration_cast;
  using std::chrono::seconds;
  using std::chrono::system_clock;
  const auto past_max = duration_cast<seconds>(system_clock::duration::max()).count() + 1;
  const auto past_min = duration_cast<seconds>(system_clock::duration::min()).count() - 1;
  assert_true(
    !core::utils::jwt_expiry(token_with_payload(R"({"exp":)" + std::to_string(past_max) + "}"))
       .has_value(),
    "exp beyond system_clock::duration");
  assert_true(
    !core::utils::jwt_expiry(token_with_payload(R"({"exp":)" + std::to_string(past_min) + "}"))
       .has_value(),
    "negative exp beyond system_clock::duration");
}

void
malformed_tokens_are_nullopt([[maybe_unused]] context& ctx)
{
  assert_true(!core::utils::jwt_expiry("onesegment").has_value(), "one segment");
  assert_true(!core::utils::jwt_expiry("a." + base64url(R"({"exp":1000})")).has_value(),
              "two segments");
  assert_true(!core::utils::jwt_expiry("").has_value(), "empty");
  assert_true(!core::utils::jwt_expiry("a.!!!!.c").has_value(), "invalid base64");
  assert_true(!core::utils::jwt_expiry("a.\x80\xa0\xff\xfe.c").has_value(), "bytes outside ASCII");
  assert_true(!core::utils::jwt_expiry("a.x.c").has_value(), "a truncated base64 group");
  assert_true(!core::utils::jwt_expiry("a." + base64url("not json") + ".c").has_value(),
              "payload is not JSON");
  assert_true(!core::utils::jwt_expiry("a." + base64url("[1,2]") + ".c").has_value(),
              "payload is not an object");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(exp_claim_is_returned), {}, timeout::fast },
      { CASE(payload_needing_url_safe_alphabet_and_padding_is_decoded), {}, timeout::fast },
      { CASE(missing_or_non_numeric_exp_is_nullopt), {}, timeout::fast },
      { CASE(malformed_tokens_are_nullopt), {}, timeout::fast },
    },
  };
}

} // namespace couchbase::test
