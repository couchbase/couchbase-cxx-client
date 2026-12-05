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
#include "core/conversational_query/stream.hxx"
#include "core/conversational_query/types.hxx"
#include "core/row_streamer_options.hxx"
#include "core/utils/movable_function.hxx"

#include <chrono>
#include <system_error>

namespace asio
{
class io_context;
} // namespace asio

namespace couchbase::core::conversational_query
{
using stream_handler = utils::movable_function<void(stream, error_context::conversational_query)>;
using lifecycle_handler = utils::movable_function<void(lifecycle_result)>;

/**
 * Encodes, routes and dispatches conversational query operations over the cluster's Query
 * sessions.
 *
 * - A chat operation is pinned to the node `plan_chat_route()` selects from the session manager's
 *   configuration. No configuration yet fails with `service_not_available`, and nothing is sent.
 * - A pinned node that leaves before the request is written fails begin and resume with
 *   `service_not_available`, and ask, pause and end with
 *   `conversational_chat_currently_unavailable`.
 * - One-shot is read-only and unpinned.
 * - A lifecycle result carries `next_handle`. It is the request handle unchanged when the request
 *   never reached a connection, and otherwise follows `next_owner`.
 * - A timeout before the request reached a connection is `unambiguous_timeout`.
 */
class component
{
public:
  component(asio::io_context& io,
            core::cluster cluster,
            std::chrono::milliseconds default_timeout,
            row_streamer_options streaming_options = {});

  void execute(one_shot_request request, stream_handler&& handler) const;
  void execute(ask_request request, stream_handler&& handler) const;
  void execute(begin_chat_request request, lifecycle_handler&& handler) const;
  void execute(pause_request request, lifecycle_handler&& handler) const;
  void execute(resume_request request, lifecycle_handler&& handler) const;
  void execute(end_request request, lifecycle_handler&& handler) const;

  /** Completes `handler` with `ec` and nothing sent. */
  static void reject(const one_shot_request& request, std::error_code ec, stream_handler&& handler);
  static void reject(const ask_request& request, std::error_code ec, stream_handler&& handler);
  static void reject(const begin_chat_request& request,
                     std::error_code ec,
                     lifecycle_handler&& handler);
  static void reject(const pause_request& request, std::error_code ec, lifecycle_handler&& handler);
  static void reject(const resume_request& request,
                     std::error_code ec,
                     lifecycle_handler&& handler);
  static void reject(const end_request& request, std::error_code ec, lifecycle_handler&& handler);

private:
  asio::io_context& io_;
  core::cluster cluster_;
  std::chrono::milliseconds default_timeout_;
  row_streamer_options streaming_options_;
};
} // namespace couchbase::core::conversational_query
