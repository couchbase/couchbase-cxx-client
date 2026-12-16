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

#include "core/cluster_options_fwd.hxx"
#include "query_cache.hxx"

#include <cstdint>
#include <exception>
#include <memory>
#include <string>

namespace couchbase::core
{
enum class cluster_capability;
class cluster_capabilities_holder;

namespace topology
{
struct configuration;
} // namespace topology

[[nodiscard]] auto
make_cluster_capabilities_holder() -> std::shared_ptr<cluster_capabilities_holder>;

void
update_cluster_capabilities(cluster_capabilities_holder& holder,
                            const topology::configuration& config) noexcept;

struct http_context {
  std::shared_ptr<const cluster_capabilities_holder> capabilities;
  const cluster_options& options;
  query_cache& cache;
  std::string hostname;
  std::uint16_t port;
  std::string canonical_hostname;
  std::uint16_t canonical_port;

  http_context(std::shared_ptr<const cluster_capabilities_holder> caps,
               const cluster_options& opts,
               query_cache& qcache,
               std::string host,
               std::uint16_t p,
               std::string canonical_host,
               std::uint16_t canonical_p);

  http_context(const topology::configuration& cfg,
               const cluster_options& opts,
               query_cache& qcache,
               std::string host,
               std::uint16_t p,
               std::string canonical_host,
               std::uint16_t canonical_p);

  [[nodiscard]] auto supports_cluster_capability(cluster_capability cap) const noexcept -> bool;
};

namespace priv
{
class retry_http_request : public std::exception
{
};
} // namespace priv
} // namespace couchbase::core
