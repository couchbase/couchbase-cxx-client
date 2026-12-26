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
#include "stats_formatter.hxx"

#include "latency_histogram.hxx"

#include <spdlog/details/os.h>
#include <spdlog/fmt/fmt.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <cstddef>
#include <numeric>
#include <string_view>
#include <utility>
#include <vector>

namespace couchbase::core::stats
{
namespace
{
// U+00B7 in UTF-8.
constexpr std::string_view separator{ " \xC2\xB7 " };

void
add(named_counts& counts, const named_counts& other)
{
  for (const auto& [name, count] : other) {
    counts[name] += count;
  }
}

auto
sum(const named_counts& counts) -> std::uint64_t
{
  return std::accumulate(
    counts.begin(), counts.end(), std::uint64_t{ 0 }, [](auto total, const auto& entry) {
      return total + entry.second;
    });
}

// 999, 8.1k, 240k, 1.2M.
auto
format_count(std::uint64_t count) -> std::string
{
  if (count < 1000) {
    return std::to_string(count);
  }
  constexpr std::array units{ "k", "M", "G", "T", "P", "E" };
  auto scaled = static_cast<double>(count) / 1000.0;
  std::size_t unit = 0;
  while (scaled >= 999.5 && unit + 1 < units.size()) {
    scaled /= 1000.0;
    ++unit;
  }
  return fmt::format("{:.{}f}{}", scaled, scaled < 9.95 ? 1 : 0, units.at(unit));
}

// 0.4, 6, 2500.
auto
format_milliseconds(std::chrono::microseconds value) -> std::string
{
  const auto milliseconds = static_cast<double>(value.count()) / 1000.0;
  if (milliseconds >= 9.95) {
    return fmt::format("{:.0f}", milliseconds);
  }
  auto text = fmt::format("{:.1f}", milliseconds);
  if (text.back() == '0') {
    text.resize(text.size() - 2);
  }
  return text;
}

// The total and, when it is not zero, its parts: 3(ConnectTimeout=2 ConnectionRefused=1).
auto
format_breakdown(const named_counts& counts) -> std::string
{
  const auto total = sum(counts);
  auto text = format_count(total);
  if (total == 0) {
    return text;
  }
  std::vector<std::pair<std::string, std::uint64_t>> parts(counts.begin(), counts.end());
  std::stable_sort(parts.begin(), parts.end(), [](const auto& lhs, const auto& rhs) {
    return lhs.second > rhs.second;
  });
  char opening = '(';
  for (const auto& [name, count] : parts) {
    text += fmt::format("{}{}={}", opening, name, format_count(count));
    opening = ' ';
  }
  return text + ")";
}

auto
format_percentile(const latency_delta& latencies, double percentile) -> std::string
{
  auto value = latencies.value_at_percentile(percentile);
  if (!value) {
    return "-";
  }
  if (const auto& maximum = latencies.maximum; maximum && *value > maximum->value) {
    // A bucket's midpoint exceeds any value in it by at most this much. A larger difference means
    // that the maximum of these latencies is in another window.
    constexpr std::int64_t error_divisor = 2 * latency_histogram::sub_bucket_count;
    if (*value - maximum->value <= maximum->value / error_divisor) {
      value = maximum->value;
    }
  }
  return format_milliseconds(*value);
}

auto
format_maximum(const latency_delta& latencies) -> std::string
{
  // A maximum can be harvested one window before its latency is counted.
  if (!latencies.maximum || latencies.count() == 0) {
    return "-";
  }
  return format_milliseconds(latencies.maximum->value);
}

auto
format_latencies(service_type service, const service_stats& stats, const interval_stats& interval)
  -> std::string
{
  const auto& app = stats.attempts.app;
  // Server durations without a counted application latency belong to an attempt that the next
  // window counts.
  const latency_delta none{ {}, {} };
  const auto& srv = app.count() == 0 ? none : stats.attempts.srv;
  const bool has_srv = service == service_type::key_value;
  const auto prefix = [&](const std::string& value) {
    return has_srv ? value + "/" : std::string{};
  };

  auto text = fmt::format("{}ms p50={}{} p99={}{} max={}{}",
                          has_srv ? "srv/app " : "",
                          prefix(format_percentile(srv, 50)),
                          format_percentile(app, 50),
                          prefix(format_percentile(srv, 99)),
                          format_percentile(app, 99),
                          prefix(format_maximum(srv)),
                          format_maximum(app));
  if (app.maximum && app.count() != 0) {
    const auto completed =
      interval.ended - std::chrono::duration_cast<std::chrono::system_clock::duration>(
                         interval.ended_steady - app.maximum->completed);
    const auto time =
      spdlog::details::os::localtime(std::chrono::system_clock::to_time_t(completed));
    text += fmt::format("@{:02}:{:02}:{:02}", time.tm_hour, time.tm_min, time.tm_sec);
  }
  return text;
}

auto
format_connections(const connection_counts& connections) -> std::string
{
  auto text = fmt::format("{}connect ok={} fail={}{}disconnect unexpected={} closed={}",
                          separator,
                          format_count(connections.connected),
                          format_breakdown(connections.connect_failures),
                          separator,
                          format_count(connections.unexpected_disconnects),
                          format_count(connections.planned_closes));
  if (connections.idle_closes != 0) {
    text += fmt::format("(idle={})", format_count(connections.idle_closes));
  }
  return text;
}

auto
is_active(const service_stats& stats) -> bool
{
  if (stats.attempts.attempts() != 0 || sum(stats.errors) != 0) {
    return true;
  }
  const auto& connections = stats.connections;
  return connections &&
         (connections->connected != 0 || sum(connections->connect_failures) != 0 ||
          connections->unexpected_disconnects != 0 || connections->planned_closes != 0);
}

// The order of the lines and the RFC 0067 service names.
constexpr std::array<std::pair<service_type, std::string_view>, 7> service_names{ {
  { service_type::key_value, "kv" },
  { service_type::query, "query" },
  { service_type::search, "search" },
  { service_type::analytics, "analytics" },
  { service_type::view, "views" },
  { service_type::management, "management" },
  { service_type::eventing, "eventing" },
} };
} // namespace

void
stats_window::merge(const stats_window& other)
{
  for (const auto& [service, from] : other.services) {
    auto& to = services[service];
    to.attempts.merge(from.attempts);
    add(to.errors, from.errors);
    if (from.connections) {
      if (!to.connections) {
        to.connections.emplace();
      }
      to.connections->connected += from.connections->connected;
      add(to.connections->connect_failures, from.connections->connect_failures);
      to.connections->unexpected_disconnects += from.connections->unexpected_disconnects;
      to.connections->planned_closes += from.connections->planned_closes;
      to.connections->idle_closes += from.connections->idle_closes;
    }
  }
  add(retries, other.retries);
}

auto
error_name(std::error_code ec) -> std::string
{
  // The categories of this library return messages such as "unambiguous_timeout (14)".
  const auto message = ec.message();
  const auto end = message.find(" (");
  const auto identifier = std::string_view{ message }.substr(0, end);
  if (end == std::string::npos ||
      identifier.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") !=
        std::string_view::npos) {
    return fmt::format("{}:{}", ec.category().name(), ec.value());
  }
  if (identifier == "request_cancelled") {
    return "RequestCanceled";
  }
  std::string name{};
  bool capitalize = true;
  for (const char character : identifier) {
    if (character == '_') {
      capitalize = true;
      continue;
    }
    name += capitalize ? static_cast<char>(std::toupper(static_cast<unsigned char>(character)))
                       : character;
    capitalize = false;
  }
  return name;
}

auto
retry_reason_name(retry_reason reason) -> std::string
{
  switch (reason) {
    case retry_reason::do_not_retry:
      return "DO_NOT_RETRY";
    case retry_reason::unknown:
      return "UNKNOWN";
    case retry_reason::socket_not_available:
      return "SOCKET_NOT_AVAILABLE";
    case retry_reason::service_not_available:
      return "SERVICE_NOT_AVAILABLE";
    case retry_reason::node_not_available:
      return "NODE_NOT_AVAILABLE";
    case retry_reason::key_value_not_my_vbucket:
      return "KV_NOT_MY_VBUCKET";
    case retry_reason::key_value_collection_outdated:
      return "KV_COLLECTION_OUTDATED";
    case retry_reason::key_value_error_map_retry_indicated:
      return "KV_ERROR_MAP_RETRY_INDICATED";
    case retry_reason::key_value_locked:
      return "KV_LOCKED";
    case retry_reason::key_value_temporary_failure:
      return "KV_TEMPORARY_FAILURE";
    case retry_reason::key_value_sync_write_in_progress:
      return "KV_SYNC_WRITE_IN_PROGRESS";
    case retry_reason::key_value_sync_write_re_commit_in_progress:
      return "KV_SYNC_WRITE_RE_COMMIT_IN_PROGRESS";
    case retry_reason::service_response_code_indicated:
      return "SERVICE_RESPONSE_CODE_INDICATED";
    case retry_reason::socket_closed_while_in_flight:
      return "SOCKET_CLOSED_WHILE_IN_FLIGHT";
    case retry_reason::circuit_breaker_open:
      return "CIRCUIT_BREAKER_OPEN";
    case retry_reason::query_prepared_statement_failure:
      return "QUERY_PREPARED_STATEMENT_FAILURE";
    case retry_reason::query_index_not_found:
      return "QUERY_INDEX_NOT_FOUND";
    case retry_reason::analytics_temporary_failure:
      return "ANALYTICS_TEMPORARY_FAILURE";
    case retry_reason::search_too_many_requests:
      return "SEARCH_TOO_MANY_REQUESTS";
    case retry_reason::views_temporary_failure:
      return "VIEWS_TEMPORARY_FAILURE";
    case retry_reason::views_no_active_partition:
      return "VIEWS_NO_ACTIVE_PARTITION";
  }
  return "UNKNOWN";
}

auto
format_interval(const interval_stats& interval) -> std::string
{
  auto text = fmt::format("[{}]: periodic stats", interval.client_id);
  for (const auto& [service, name] : service_names) {
    const auto found = interval.total.services.find(service);
    if (found == interval.total.services.end() || !is_active(found->second)) {
      continue;
    }
    const auto& stats = found->second;
    text += fmt::format("\n{:<5} n={} err={} {}{}",
                        name,
                        format_count(stats.attempts.attempts()),
                        format_breakdown(stats.errors),
                        format_latencies(service, stats, interval),
                        stats.connections ? format_connections(*stats.connections) : "");
  }
  return text;
}
} // namespace couchbase::core::stats
