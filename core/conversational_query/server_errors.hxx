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

#include <cstdint>

/**
 * Conversational query error codes reported by the Query service, named after the server symbols
 * (the `E_NL_` prefix dropped).
 */
namespace couchbase::core::conversational_query::server_error
{
constexpr std::uint64_t nl_too_many_waiters = 19220;
constexpr std::uint64_t nl_timeout = 19221;
constexpr std::uint64_t nl_model_without_vendor = 19226;
constexpr std::uint64_t nl_vendor_not_supported = 19228;
constexpr std::uint64_t nl_invalid_chat_timeout = 19246;
constexpr std::uint64_t nl_vendor_model_required = 19257;
constexpr std::uint64_t nl_req_feat_disabled = 19222;
constexpr std::uint64_t nl_no_such_chat = 19236;
constexpr std::uint64_t nl_chat_cache_full = 19240;
constexpr std::uint64_t nl_chat_wrong_user = 19241;
constexpr std::uint64_t nl_chat_resume_failed = 19243;
constexpr std::uint64_t nl_chat_already_active = 19255;
} // namespace couchbase::core::conversational_query::server_error
