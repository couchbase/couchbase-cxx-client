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
#include "record_response.hxx"

#include "core/io/mcbp_message.hxx"
#include "core/protocol/client_response.hxx"
#include "stats_recorder.hxx"

#include <cstdint>
#include <optional>

namespace couchbase::core::stats
{
void
record_response(stats_recorder& recorder,
                const io::mcbp_message& msg,
                std::chrono::steady_clock::time_point sent,
                std::chrono::steady_clock::time_point completed)
{
  if (msg.header.magic == 0) {
    return recorder.record_untimed_attempt();
  }
  std::optional<std::chrono::microseconds> srv{};
  if (const auto server_duration_us = protocol::parse_server_duration(msg); server_duration_us) {
    srv.emplace(static_cast<std::int64_t>(*server_duration_us));
  }
  recorder.record_attempt(
    std::chrono::duration_cast<std::chrono::microseconds>(completed - sent), srv, completed);
}
} // namespace couchbase::core::stats
