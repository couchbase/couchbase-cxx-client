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

#include "core/conversational_query/response.hxx"
#include "core/conversational_query/types.hxx"
#include "core/error_context/conversational_query.hxx"
#include "core/operations/document_query.hxx"
#include "core/query_stream.hxx"
#include "core/utils/movable_function.hxx"

#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <vector>

namespace couchbase::core::conversational_query
{
class stream_impl;

/**
 * Rows of a one-shot query or an ask. Errors are mapped by `map_conversational_error`.
 */
class stream
{
public:
  /**
   * An empty handle: the outcome of a request that did not start, delivered with an error in the
   * context. It has no rows, empty fields, meta-data and context, and cancel() does nothing.
   */
  stream() = default;

  /** Wraps a started query stream. `ctx` is the context the dispatch delivered with it. */
  stream(core::query_stream inner,
         std::optional<chat_operation> op,
         error_context::conversational_query ctx);

  /** The stream reaches its handler with the preamble parsed, so this completes at once. */
  void start(utils::movable_function<void(std::error_code)>&& on_ready);

  /** The fields before the rows after start(), merged with the fields after them at the end. */
  [[nodiscard]] auto fields() const -> response_fields;

  /** As core::query_stream::next_row(). */
  void next_row(
    utils::movable_function<void(std::optional<std::string>, std::error_code)>&& handler);

  /** As core::query_stream::next_rows(). */
  void next_rows(
    std::size_t max_rows,
    utils::movable_function<void(std::vector<std::string>, std::error_code)>&& handler);

  /** Valid once the stream has ended with a parsed trailer. */
  [[nodiscard]] auto meta_data() const
    -> std::optional<operations::query_response::query_meta_data>;

  /** The dispatch context, with the terminal error and its diagnostics once the stream ended. */
  [[nodiscard]] auto context() const -> error_context::conversational_query;

  void cancel();

private:
  std::shared_ptr<stream_impl> impl_;
};

/**
 * Reads the conversational fields of a response section's JSON text into `into`, as
 * read_response_fields() does. Text that is not JSON leaves `into` unchanged.
 */
void
merge_response_fields(const std::string& text, response_fields& into);

struct buffered_result {
  std::vector<std::string> rows{};
  operations::query_response::query_meta_data meta{};
  response_fields fields{};
  error_context::conversational_query ctx{};
};

struct lifecycle_result {
  chat_handle next_handle{};
  operations::query_response::query_meta_data meta{};
  response_fields fields{};
  error_context::conversational_query ctx{};
};

/** Reads every row of `s`. `ctx.base.ec` is the terminal error. */
void
drain(stream s, utils::movable_function<void(buffered_result)>&& handler);
} // namespace couchbase::core::conversational_query
