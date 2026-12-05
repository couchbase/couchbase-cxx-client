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

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

#include <tao/json/value.hpp>

namespace couchbase::core::conversational_query
{
struct token_usage {
  std::optional<std::uint64_t> prompt_tokens{};
  std::optional<std::uint64_t> completion_tokens{};
  std::optional<std::uint64_t> total_tokens{};
};

struct response_fields {
  std::optional<std::string> generated_statement{};
  std::optional<token_usage> request_tokens{};
  std::optional<token_usage> chat_tokens{};
  std::optional<std::string> chat_id{};
  std::optional<std::chrono::nanoseconds> natural_language_processing_time{};
  std::optional<bool> generated_statement_executed{};
};

/**
 * Reads the conversational fields of a Query response object (a body, or the part of it before or
 * after the rows). A field that is absent, has an unexpected JSON type, or is a negative count or
 * an unparseable duration leaves `into` unchanged. A field already set in `into` is kept.
 */
void
read_response_fields(const tao::json::value& object, response_fields& into);
} // namespace couchbase::core::conversational_query
