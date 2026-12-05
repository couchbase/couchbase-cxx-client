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

#include <string>
#include <string_view>
#include <system_error>
#include <utility>

namespace couchbase::core::conversational_query
{
/**
 * Serialises a handle as `{"chatId":...,"owner":...|null}`.
 */
[[nodiscard]] auto
to_json(const chat_handle& handle) -> std::string;

/**
 * Parses a handle. `chatId` must be a string. `owner` must be present, as a string or null. Unknown
 * fields are ignored. Anything else is `invalid_argument`.
 */
[[nodiscard]] auto
chat_handle_from_json(std::string_view text) -> std::pair<std::error_code, chat_handle>;
} // namespace couchbase::core::conversational_query
