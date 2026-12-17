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

namespace couchbase::core::io
{
struct mcbp_message;
} // namespace couchbase::core::io

namespace couchbase::core::stats
{
class stats_recorder;

// Records one attempt when its response handler runs. Only a message read from the wire has a
// nonzero magic. Any other one means that the attempt was cancelled, so it has no latency.
// RFC 0087 does not say how to measure such an attempt.
//
// Not inline, so that the code of every request type stays small while statistics are disabled.
void
record_response(stats_recorder& recorder,
                const io::mcbp_message& msg,
                std::chrono::steady_clock::time_point sent,
                std::chrono::steady_clock::time_point completed);
} // namespace couchbase::core::stats
