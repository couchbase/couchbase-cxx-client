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

#include "core/error_context/query.hxx"

#include <spdlog/fmt/bundled/core.h>

#include <optional>
#include <string>

namespace couchbase::core::error_context
{
struct conversational_query {
  /** `parameters` is the request body without `natural_cred` and `natural_config`. */
  query base{};
  std::optional<std::string> chat_id{};
  std::optional<std::string> owner{};
  /** One of "query", "begin_chat", "ask", "pause", "resume", "end". */
  std::string operation{};
};
} // namespace couchbase::core::error_context

/** Formats the context as JSON. */
template<>
struct fmt::formatter<couchbase::core::error_context::conversational_query> {
  constexpr auto parse(format_parse_context& ctx) -> format_parse_context::iterator
  {
    return ctx.begin();
  }

  auto format(const couchbase::core::error_context::conversational_query& ctx,
              format_context& out) const -> format_context::iterator;
};
