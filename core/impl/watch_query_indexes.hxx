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

#include "core/cluster.hxx"

#include <couchbase/watch_query_indexes_options.hxx>

#include <string>
#include <vector>

namespace couchbase::core::impl
{
/**
 * Polls query index state until every named index (and the primary index when requested) is online,
 * or until the watch timeout expires or the cluster closes.
 *
 * Exposed for direct core::cluster unit tests alongside wait_until_ready().
 */
void
watch_query_indexes(core::cluster core,
                    std::string bucket_name,
                    std::string scope_name,
                    std::string collection_name,
                    std::vector<std::string> index_names,
                    watch_query_indexes_options::built options,
                    watch_query_indexes_handler&& handler);
} // namespace couchbase::core::impl
