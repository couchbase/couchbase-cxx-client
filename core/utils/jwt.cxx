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

#include "jwt.hxx"

#include "core/platform/base64.h"
#include "json.hxx"

#include <tao/json/value.hpp>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <string>

namespace couchbase::core::utils
{
auto
jwt_expiry(std::string_view token) -> std::optional<std::chrono::system_clock::time_point>
{
  try {
    const auto first_dot = token.find('.');
    if (first_dot == std::string_view::npos) {
      return {};
    }
    const auto payload_begin = first_dot + 1;
    const auto second_dot = token.find('.', payload_begin);
    if (second_dot == std::string_view::npos) {
      return {};
    }

    std::string payload{ token.substr(payload_begin, second_dot - payload_begin) };
    std::replace(payload.begin(), payload.end(), '-', '+');
    std::replace(payload.begin(), payload.end(), '_', '/');
    while (payload.size() % 4 != 0) {
      payload.push_back('=');
    }

    const auto decoded = base64::decode_to_string(payload);
    const auto claims = json::parse(std::string_view{ decoded });
    if (!claims.is_object()) {
      return {};
    }
    const auto* exp = claims.find("exp");
    if (exp == nullptr || !exp->is_number()) {
      return {};
    }
    const auto seconds = exp->as<double>();
    // The value must fit in system_clock::duration, or the conversion below overflows.
    using clock_seconds = std::chrono::duration<double>;
    constexpr auto max_seconds =
      std::chrono::duration_cast<clock_seconds>(std::chrono::system_clock::duration::max()).count();
    constexpr auto min_seconds =
      std::chrono::duration_cast<clock_seconds>(std::chrono::system_clock::duration::min()).count();
    if (!std::isfinite(seconds) || seconds >= max_seconds || seconds <= min_seconds) {
      return {};
    }
    return std::chrono::system_clock::time_point{
      std::chrono::duration_cast<std::chrono::system_clock::duration>(
        std::chrono::duration<double>(seconds))
    };
  } catch (const std::exception&) {
    return {};
  }
}
} // namespace couchbase::core::utils
