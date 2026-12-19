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

#include "configuration_diff.hxx"

#include <spdlog/fmt/bundled/core.h>

template<>
struct fmt::formatter<couchbase::core::topology::config_change> {
  template<typename ParseContext>
  constexpr auto parse(ParseContext& ctx)
  {
    return ctx.begin();
  }

  template<typename FormatContext>
  auto format(couchbase::core::topology::config_change change, FormatContext& ctx) const
  {
    string_view name = "UNKNOWN";
    switch (change) {
      case couchbase::core::topology::config_change::nodes:
        name = "NODES";
        break;
      case couchbase::core::topology::config_change::cluster_capabilities:
        name = "CLUSTER_CAPABILITIES";
        break;
      case couchbase::core::topology::config_change::cluster_identity:
        name = "CLUSTER_IDENTITY";
        break;
      case couchbase::core::topology::config_change::bucket_capabilities:
        name = "BUCKET_CAPABILITIES";
        break;
      case couchbase::core::topology::config_change::locator:
        name = "LOCATOR";
        break;
      case couchbase::core::topology::config_change::bucket_type:
        name = "BUCKET_TYPE";
        break;
      case couchbase::core::topology::config_change::bucket_uuid:
        name = "BUCKET_UUID";
        break;
      case couchbase::core::topology::config_change::fast_forward_map:
        name = "FAST_FORWARD_MAP";
        break;
      case couchbase::core::topology::config_change::num_replicas:
        name = "NUM_REPLICAS";
        break;
      case couchbase::core::topology::config_change::num_partitions:
        name = "NUM_PARTITIONS";
        break;
      case couchbase::core::topology::config_change::partition_map:
        name = "PARTITION_MAP";
        break;
      case couchbase::core::topology::config_change::collections_manifest:
        name = "COLLECTIONS_MANIFEST";
        break;
    }
    return format_to(ctx.out(), "{}", name);
  }
};
