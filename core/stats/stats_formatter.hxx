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

#include "core/service_type.hxx"
#include "stats_recorder.hxx"

#include <couchbase/retry_reason.hxx>

#include <chrono>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <system_error>

namespace couchbase::core::stats
{
using named_counts = std::map<std::string, std::uint64_t>;

struct connection_counts {
  std::uint64_t connected{ 0 };
  named_counts connect_failures{};
  std::uint64_t unexpected_disconnects{ 0 };
  std::uint64_t planned_closes{ 0 };
  // The planned closes of idle connections.
  std::uint64_t idle_closes{ 0 };
};

struct service_stats {
  recorder_delta attempts{};
  named_counts errors{};
  // Empty when connections are not counted. The line then has no connection fields.
  std::optional<connection_counts> connections{};
};

// What was collected in one sub-window, or in several merged ones.
struct stats_window {
  std::map<service_type, service_stats> services{};
  named_counts retries{};

  void merge(const stats_window& other);
};

struct interval_stats {
  std::string client_id{};
  // One instant on both clocks. They convert the completion time of a maximum to wall-clock time.
  std::chrono::system_clock::time_point ended{};
  std::chrono::steady_clock::time_point ended_steady{};
  stats_window total{};
};

// The RFC 0058 name, such as UnambiguousTimeout. An error that is not defined by this library gives
// its category and value.
[[nodiscard]] auto
error_name(std::error_code ec) -> std::string;

// The RFC 0049 name, such as KV_NOT_MY_VBUCKET.
[[nodiscard]] auto
retry_reason_name(retry_reason reason) -> std::string;

// A header with the client ID, then one line for each service that was active. Times are local, as
// in the log. The text has no trailing newline.
[[nodiscard]] auto
format_interval(const interval_stats& interval) -> std::string;
} // namespace couchbase::core::stats
