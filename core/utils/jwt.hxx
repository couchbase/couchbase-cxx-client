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
#include <optional>
#include <string_view>

namespace couchbase::core::utils
{
/**
 * The `exp` claim of a JWT. The signature is not examined. Never throws.
 *
 * @return the expiry, or `std::nullopt` when the token has fewer than three segments, its payload
 *         is not a base64url-encoded JSON object, or `exp` is missing, not a number, or outside the
 *         range of `std::chrono::system_clock::duration`.
 */
auto
jwt_expiry(std::string_view token) -> std::optional<std::chrono::system_clock::time_point>;
} // namespace couchbase::core::utils
