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

#include <couchbase/build_config.hxx>

namespace couchbase::core::protostellar
{
// Returns whether this build's gRPC library can enforce TLS 1.3 for couchbase2 (gRPC 1.61.0 or
// later). Kept free of gRPC headers so translation units built without couchbase2 support can
// call it.
#ifdef COUCHBASE_CXX_CLIENT_BUILD_COUCHBASE2
[[nodiscard]] auto
can_disable_tls_v1_2() -> bool;
#else
[[nodiscard]] constexpr auto
can_disable_tls_v1_2() -> bool
{
  return false;
}
#endif
} // namespace couchbase::core::protostellar
