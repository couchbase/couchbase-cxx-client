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

#include "handle.hxx"

#include <couchbase/error_codes.hxx>

#include <tao/json/value.hpp>

#include <exception>
#include <utility>

#include "core/utils/json.hxx"

namespace couchbase::core::conversational_query
{
namespace
{
auto
invalid() -> std::pair<std::error_code, chat_handle>
{
  return { errc::common::invalid_argument, {} };
}
} // namespace

auto
to_json(const chat_handle& handle) -> std::string
{
  const tao::json::value object{
    { "chatId", handle.chat_id },
    { "owner", handle.owner ? tao::json::value(*handle.owner) : tao::json::null },
  };
  return utils::json::generate(object);
}

auto
chat_handle_from_json(std::string_view text) -> std::pair<std::error_code, chat_handle>
{
  try {
    const auto value = utils::json::parse(text);
    if (!value.is_object()) {
      return invalid();
    }
    const auto* chat_id = value.find("chatId");
    if (chat_id == nullptr || !chat_id->is_string()) {
      return invalid();
    }
    chat_handle handle{ chat_id->get_string(), {} };
    const auto* owner = value.find("owner");
    if (owner == nullptr || !(owner->is_null() || owner->is_string())) {
      return invalid();
    }
    if (owner->is_string()) {
      handle.owner = owner->get_string();
    }
    return std::make_pair(std::error_code{}, std::move(handle));
  } catch (const std::exception&) {
    return invalid();
  }
}
} // namespace couchbase::core::conversational_query
