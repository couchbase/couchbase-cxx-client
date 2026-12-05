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

#include "core/conversational_query/types.hxx"

#include <spdlog/fmt/bundled/core.h>

#include <string>
#include <string_view>

// Credentials and raw option values never reach a log line or an error message.
template<>
struct fmt::formatter<couchbase::core::conversational_query::model_credential> {
  constexpr auto parse(format_parse_context& ctx) -> format_parse_context::iterator
  {
    return ctx.begin();
  }

  auto format(const couchbase::core::conversational_query::model_credential& /* credential */,
              format_context& ctx) const -> format_context::iterator
  {
    return fmt::format_to(ctx.out(), "<redacted>");
  }
};

template<>
struct fmt::formatter<couchbase::core::conversational_query::model_options> {
  constexpr auto parse(format_parse_context& ctx) -> format_parse_context::iterator
  {
    return ctx.begin();
  }

  auto format(const couchbase::core::conversational_query::model_options& options,
              format_context& ctx) const -> format_context::iterator
  {
    std::string_view moderation{ "<unset>" };
    if (options.moderation.has_value()) {
      moderation = options.moderation.value() ? "true" : "false";
    }
    return fmt::format_to(ctx.out(),
                          "{{provider={}, name={}, endpoint={}, output_token_limit={}, "
                          "moderation={}, raw=<redacted>}}",
                          options.provider.value_or("<unset>"),
                          options.name.value_or("<unset>"),
                          options.endpoint.has_value() ? "<redacted>" : "<unset>",
                          options.output_token_limit.has_value()
                            ? std::to_string(options.output_token_limit.value())
                            : "<unset>",
                          moderation);
  }
};
