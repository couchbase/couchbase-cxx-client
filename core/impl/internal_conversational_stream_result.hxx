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

#include <couchbase/conversational_meta_data.hxx>
#include <couchbase/conversational_stream_result.hxx>

#include "core/conversational_query/stream.hxx"
#include "stream_gate.hxx"

#include <atomic>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

namespace couchbase::core::impl
{
class observability_recorder;
} // namespace couchbase::core::impl

namespace couchbase
{
/**
 * The shared state behind conversational_stream_result. The recorder finishes once, when the
 * stream reaches its terminal or is cancelled.
 */
class internal_conversational_stream_result
  : public std::enable_shared_from_this<internal_conversational_stream_result>
{
public:
  internal_conversational_stream_result(
    core::conversational_query::stream stream,
    std::unique_ptr<core::impl::observability_recorder> recorder);
  internal_conversational_stream_result(const internal_conversational_stream_result&) = delete;
  internal_conversational_stream_result(internal_conversational_stream_result&&) = delete;
  auto operator=(const internal_conversational_stream_result&)
    -> internal_conversational_stream_result& = delete;
  auto operator=(internal_conversational_stream_result&&)
    -> internal_conversational_stream_result& = delete;

  ~internal_conversational_stream_result();

  /** Ends the stream with cluster_closed when `cluster` closes. */
  void close_with(const core::cluster& cluster);
  void next(conversational_row_handler&& handler);
  void cancel();
  [[nodiscard]] auto fields() const -> core::conversational_query::response_fields;
  [[nodiscard]] auto meta_data() -> std::future<std::pair<error, conversational_meta_data>>;

private:
  void resolve(std::error_code ec);

  using gate =
    core::impl::stream_gate<core::conversational_query::stream, std::optional<std::string>>;

  // Shared with the close hook of the cluster, which releases the stream before the io_context
  // goes.
  std::shared_ptr<gate> stream_;
  std::unique_ptr<core::impl::observability_recorder> recorder_;
  std::atomic_bool pull_in_flight_{ false };
  mutable std::mutex mutex_{};
  bool terminal_reached_{ false };
  std::pair<error, conversational_meta_data> terminal_value_{};
  // The fields at the terminal, readable after the stream is gone.
  core::conversational_query::response_fields terminal_fields_{};
  std::vector<std::promise<std::pair<error, conversational_meta_data>>> pending_{};
};
} // namespace couchbase
