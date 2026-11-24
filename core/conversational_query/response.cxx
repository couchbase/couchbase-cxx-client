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

#include "response.hxx"

#include "core/utils/duration_parser.hxx"

#include <chrono>
#include <optional>
#include <string>
#include <utility>

namespace couchbase::core::conversational_query
{
namespace
{
auto
unsigned_field(const tao::json::value& object, const char* name) -> std::optional<std::uint64_t>
{
  const auto* v = object.find(name);
  if (v == nullptr || (!v->is_unsigned() && (!v->is_signed() || v->get_signed() < 0))) {
    return {};
  }
  return v->as<std::uint64_t>();
}

auto
read_tokens(const tao::json::value& object, const char* name) -> std::optional<token_usage>
{
  const auto* v = object.find(name);
  if (v == nullptr || !v->is_object()) {
    return {};
  }
  return token_usage{
    unsigned_field(*v, "promptTokens"),
    unsigned_field(*v, "completionTokens"),
    unsigned_field(*v, "totalTokens"),
  };
}

// Empty for a duration that does not parse.
auto
duration_field(const std::string& text) -> std::optional<std::chrono::nanoseconds>
{
  try {
    return utils::parse_duration(text);
  } catch (const utils::duration_parse_error&) {
    return {};
  }
}

template<typename T, typename V>
void
keep_first(std::optional<T>& target, V&& value)
{
  if (!target.has_value()) {
    target = std::forward<V>(value);
  }
}
} // namespace

void
read_response_fields(const tao::json::value& object, response_fields& into)
{
  if (!object.is_object()) {
    return;
  }
  if (const auto* v = object.find("generated_statement"); v != nullptr && v->is_string()) {
    keep_first(into.generated_statement, v->get_string());
  }
  keep_first(into.request_tokens, read_tokens(object, "requestTokens"));
  keep_first(into.chat_tokens, read_tokens(object, "chatTokens"));
  if (const auto* v = object.find("chatId"); v != nullptr && v->is_string()) {
    keep_first(into.chat_id, v->get_string());
  }
  if (const auto* m = object.find("metrics"); m != nullptr && m->is_object()) {
    if (const auto* v = m->find("naturalLanguageProcessingTime"); v != nullptr && v->is_string()) {
      if (const auto duration = duration_field(v->get_string()); duration.has_value()) {
        keep_first(into.natural_language_processing_time, duration);
      }
    }
    if (const auto* v = m->find("generatedStatementExecuted"); v != nullptr && v->is_boolean()) {
      keep_first(into.generated_statement_executed, v->get_boolean());
    }
  }
}
} // namespace couchbase::core::conversational_query
