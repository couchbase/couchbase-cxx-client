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

#include "http_context.hxx"

#include "core/topology/capabilities.hxx"
#include "core/topology/configuration.hxx"

#include <atomic>
#include <cstdint>
#include <limits>
#include <set>
#include <utility>

namespace couchbase::core
{
namespace
{
inline constexpr auto cluster_capability_mask_width = std::numeric_limits<std::uint64_t>::digits;

[[nodiscard]] constexpr auto
cluster_capability_mask_bit(cluster_capability cap) noexcept -> std::uint64_t
{
  const auto bit = static_cast<std::uint16_t>(cap);
  return bit < cluster_capability_mask_width ? (std::uint64_t{ 1 } << bit) : 0;
}

[[nodiscard]] auto
compute_cluster_capabilities_mask(const std::set<cluster_capability>& capabilities) noexcept
  -> std::uint64_t
{
  std::uint64_t mask = 0;
  for (const auto cap : capabilities) {
    mask |= cluster_capability_mask_bit(cap);
  }
  return mask;
}
} // namespace

class cluster_capabilities_holder
{
public:
  cluster_capabilities_holder() noexcept = default;

  explicit cluster_capabilities_holder(const topology::configuration& config) noexcept
    : mask_{ compute_cluster_capabilities_mask(config.capabilities.cluster) }
  {
  }

  [[nodiscard]] auto supports(cluster_capability cap) const noexcept -> bool
  {
    return (mask_.load(std::memory_order_acquire) & cluster_capability_mask_bit(cap)) != 0;
  }

  void update(const topology::configuration& config) noexcept
  {
    mask_.store(compute_cluster_capabilities_mask(config.capabilities.cluster),
                std::memory_order_release);
  }

private:
  std::atomic<std::uint64_t> mask_{ 0 };
};

auto
make_cluster_capabilities_holder() -> std::shared_ptr<cluster_capabilities_holder>
{
  return std::make_shared<cluster_capabilities_holder>();
}

void
update_cluster_capabilities(cluster_capabilities_holder& holder,
                            const topology::configuration& config) noexcept
{
  holder.update(config);
}

http_context::http_context(std::shared_ptr<const cluster_capabilities_holder> caps,
                           const cluster_options& opts,
                           query_cache& qcache,
                           std::string host,
                           std::uint16_t p,
                           std::string canonical_host,
                           std::uint16_t canonical_p)
  : capabilities{ std::move(caps) }
  , options{ opts }
  , cache{ qcache }
  , hostname{ std::move(host) }
  , port{ p }
  , canonical_hostname{ std::move(canonical_host) }
  , canonical_port{ canonical_p }
{
}

http_context::http_context(const topology::configuration& cfg,
                           const cluster_options& opts,
                           query_cache& qcache,
                           std::string host,
                           std::uint16_t p,
                           std::string canonical_host,
                           std::uint16_t canonical_p)
  : capabilities{ std::make_shared<cluster_capabilities_holder>(cfg) }
  , options{ opts }
  , cache{ qcache }
  , hostname{ std::move(host) }
  , port{ p }
  , canonical_hostname{ std::move(canonical_host) }
  , canonical_port{ canonical_p }
{
}

auto
http_context::supports_cluster_capability(cluster_capability cap) const noexcept -> bool
{
  return capabilities ? capabilities->supports(cap) : false;
}
} // namespace couchbase::core
