/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2026. Couchbase, Inc.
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
#include <random>
#include <string>

namespace couchbase::core::utils
{
/**
 * 16 upper-case hexadecimal digits from 64 random bits, the format of the connection ID in
 * SDK-RFC 0087 ("SDK startup"). Two of them joined by '/' take 33 bytes, the longest connection ID
 * the server keeps whole.
 */
inline auto
random_hex_id() -> std::string
{
  std::random_device device;
  auto value = (static_cast<std::uint64_t>(device()) << 32U) | device();
  std::string id(16, '0');
  for (auto it = id.rbegin(); it != id.rend(); ++it, value >>= 4U) {
    *it = "0123456789ABCDEF"[value & 0xFU];
  }
  return id;
}
} // namespace couchbase::core::utils
