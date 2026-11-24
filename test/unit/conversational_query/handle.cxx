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

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "core/conversational_query/handle.hxx"

#include <couchbase/error_codes.hxx>

namespace couchbase::test
{
namespace
{
namespace cq = couchbase::core::conversational_query;

void
handle_round_trips([[maybe_unused]] context& ctx)
{
  for (const auto& owner : { std::optional<std::string>{}, std::optional<std::string>{ "n-1" } }) {
    cq::chat_handle original{ "chat \"1\"", owner };
    auto [ec, parsed] = cq::chat_handle_from_json(cq::to_json(original));
    assert_success(ec, "round trip parses");
    assert_eq(parsed.chat_id, original.chat_id);
    assert_true(parsed.owner == original.owner, "owner is preserved");
  }
}

void
handle_from_json_accepts_null_owner_and_ignores_unknown_fields([[maybe_unused]] context& ctx)
{
  auto [ec, parsed] = cq::chat_handle_from_json(R"({"chatId":"c","owner":null,"x":1})");
  assert_success(ec, "null owner with an unknown field");
  assert_eq(parsed.chat_id, std::string{ "c" });
  assert_true(!parsed.owner.has_value(), "owner is empty");
}

void
handle_from_json_rejects_malformed_missing_or_mistyped([[maybe_unused]] context& ctx)
{
  for (const auto* text : { "{",
                            R"({"owner":null})",
                            R"({"chatId":"c"})",
                            R"({"chatId":1,"owner":null})",
                            R"({"chatId":"c","owner":5})" }) {
    assert_error(
      cq::chat_handle_from_json(text).first, couchbase::errc::common::invalid_argument, text);
  }
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(handle_round_trips) },
      { CASE(handle_from_json_accepts_null_owner_and_ignores_unknown_fields) },
      { CASE(handle_from_json_rejects_malformed_missing_or_mistyped) },
    },
  };
}
} // namespace couchbase::test
