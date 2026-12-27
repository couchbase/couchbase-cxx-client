/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-2021 Couchbase, Inc.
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

#include <optional>
#include <string>
#include <vector>

namespace couchbase::core
{
struct cluster_credentials {
  std::string username{};
  std::string password{};
  std::string certificate_path{};
  std::string key_path{};
  std::string jwt_token{};
  std::optional<std::vector<std::string>> allowed_sasl_mechanisms{};

  [[nodiscard]] auto uses_certificate() const -> bool;
  [[nodiscard]] auto requires_tls() const -> bool;
  [[nodiscard]] auto uses_jwt() const -> bool;
  [[nodiscard]] auto uses_password() const -> bool;
  // The SASL mechanisms a KV session may use. Ignored when uses_certificate() is true.
  [[nodiscard]] auto sasl_mechanisms(bool is_tls) const -> std::vector<std::string>;
  [[nodiscard]] auto is_same_type(const cluster_credentials& other) const -> bool;
};

} // namespace couchbase::core
