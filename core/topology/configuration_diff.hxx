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

#include "configuration.hxx"

#include <vector>

namespace couchbase::core::topology
{
/**
 * Categories by which two configs are compared.  Enumerators are in the order in which diff()
 * reports them.
 */
enum class config_change {
  nodes,
  cluster_capabilities,
  cluster_identity,
  bucket_capabilities,
  locator,
  bucket_type,
  bucket_uuid,
  fast_forward_map,
  num_replicas,
  num_partitions,
  partition_map,
  collections_manifest,
};

/**
 * Returns the categories in which @p next differs from @p previous.  The bucket categories are
 * compared only when at least one of the configs is a bucket config.
 */
auto
diff(const configuration& previous, const configuration& next) -> std::vector<config_change>;

/**
 * False for an empty list and for a list holding only partition_map and collections_manifest, which
 * change on every rebalance and every scope or collection change.
 */
auto
is_meaningful(const std::vector<config_change>& changes) -> bool;
} // namespace couchbase::core::topology
