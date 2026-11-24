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
#include <couchbase/conversational_row.hxx>
#include <couchbase/conversational_token_usage.hxx>
#include <couchbase/error.hxx>

#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <utility>

namespace couchbase
{
#ifndef COUCHBASE_CXX_CLIENT_DOXYGEN
class internal_conversational_stream_result;
#endif

/**
 * A streaming result of a conversational query or a chat turn.
 *
 * The fields before the rows (the generated statement and the token counters) are available as
 * soon as the result is delivered. Rows are pulled one at a time with next(), and meta_data()
 * resolves once the stream has ended. Copies share one stream.
 *
 * @since 1.6.0
 * @committed
 */
class conversational_stream_result
{
public:
  /**
   * An empty result: no rows, and empty meta-data.
   *
   * @since 1.6.0
   * @internal
   */
  conversational_stream_result() = default;

  /**
   * @since 1.6.0
   * @internal
   */
  explicit conversational_stream_result(
    std::shared_ptr<internal_conversational_stream_result> internal);

  /**
   * Fetches the next row. The handler receives `({}, row)` for a row, `({}, {})` at the end of
   * the stream, and `(error, {})` when the stream ended with an error. Only one call may be
   * outstanding at a time.
   *
   * @since 1.6.0
   * @committed
   */
  void next(conversational_row_handler&& handler) const;

  /**
   * Fetches the next row. Blocks in `get()`, so it must not be waited on from an SDK completion
   * handler.
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto next() const
    -> std::future<std::pair<error, std::optional<conversational_row>>>;

  /**
   * @return the statement the model generated, empty when the Query service reported none
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto generated_statement() const -> std::optional<std::string>;

  /**
   * @return the model tokens used by this request
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto request_tokens() const -> std::optional<conversational_token_usage>;

  /**
   * @return the model tokens used by the chat so far, present for chat turns
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto chat_tokens() const -> std::optional<conversational_token_usage>;

  /**
   * Resolves after the last row has been pulled or the stream was cancelled, with the terminal
   * error, if any. Waiting on it in `get()` blocks until then, so it must not be waited on from
   * an SDK completion handler.
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto meta_data() const -> std::future<std::pair<error, conversational_meta_data>>;

  /**
   * Cancels the stream and closes its connection. A later next() reports
   * errc::common::request_canceled.
   *
   * @since 1.6.0
   * @committed
   */
  void cancel() const;

private:
  std::shared_ptr<internal_conversational_stream_result> internal_{};
};

/**
 * The signature for the handler of conversational_query#query_stream() and
 * conversational_query_chat#ask_stream().
 *
 * @since 1.6.0
 * @committed
 */
using conversational_stream_handler = std::function<void(error, conversational_stream_result)>;
} // namespace couchbase
