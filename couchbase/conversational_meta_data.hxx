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

#include <couchbase/conversational_token_usage.hxx>
#include <couchbase/error.hxx>
#include <couchbase/query_meta_data.hxx>

#include <chrono>
#include <functional>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace couchbase
{
/**
 * The non-row part of a conversational query response.
 *
 * @since 1.6.0
 * @committed
 */
class conversational_meta_data
{
public:
  /**
   * @since 1.6.0
   * @internal
   */
  conversational_meta_data() = default;

  /**
   * @since 1.6.0
   * @internal
   */
  conversational_meta_data(query_meta_data query,
                           std::optional<conversational_token_usage> request_tokens,
                           std::optional<conversational_token_usage> chat_tokens,
                           std::optional<std::chrono::nanoseconds> processing_time,
                           std::optional<bool> generated_statement_executed)
    : query_{ std::move(query) }
    , request_tokens_{ request_tokens }
    , chat_tokens_{ chat_tokens }
    , processing_time_{ processing_time }
    , generated_statement_executed_{ generated_statement_executed }
  {
  }

  /**
   * @return the request identifier assigned by the Query service
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto request_id() const -> const std::string&
  {
    return query_.request_id();
  }

  /**
   * @return the client context identifier of the request
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto client_context_id() const -> const std::string&
  {
    return query_.client_context_id();
  }

  /**
   * @return the execution status reported by the Query service
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto status() const -> query_status
  {
    return query_.status();
  }

  /**
   * @return the warnings reported by the Query service
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto warnings() const -> const std::vector<query_warning>&
  {
    return query_.warnings();
  }

  /**
   * @return the execution metrics, present when a one-shot query or an ask set `metrics(true)`.
   * begin_chat(), pause(), resume() and end() send `"metrics":false`, so they never report them.
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto metrics() const -> const std::optional<query_metrics>&
  {
    return query_.metrics();
  }

  /**
   * @return the profile, present when the request set a profile mode
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto profile() const -> const std::optional<codec::binary>&
  {
    return query_.profile();
  }

  /**
   * @return the model tokens used by this request
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto request_tokens() const -> const std::optional<conversational_token_usage>&
  {
    return request_tokens_;
  }

  /**
   * @return the model tokens used by the chat so far, present for chat turns
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto chat_tokens() const -> const std::optional<conversational_token_usage>&
  {
    return chat_tokens_;
  }

  /**
   * The time the Query service spent on natural language processing. The service reports it only
   * when a one-shot query or an ask set `metrics(true)`, so it is empty otherwise. begin_chat(),
   * pause(), resume() and end() send `"metrics":false`, so it is always empty for them.
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto natural_language_processing_time() const
    -> const std::optional<std::chrono::nanoseconds>&
  {
    return processing_time_;
  }

  /**
   * Whether the Query service executed the generated statement. The service reports it only when
   * a one-shot query or an ask set `metrics(true)`, so it is empty otherwise.
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto generated_statement_executed() const -> const std::optional<bool>&
  {
    return generated_statement_executed_;
  }

private:
  query_meta_data query_{};
  std::optional<conversational_token_usage> request_tokens_{};
  std::optional<conversational_token_usage> chat_tokens_{};
  std::optional<std::chrono::nanoseconds> processing_time_{};
  std::optional<bool> generated_statement_executed_{};
};

/**
 * The signature for the handler of conversational_query_chat#pause(),
 * conversational_query_chat#resume() and conversational_query_chat#end().
 *
 * @since 1.6.0
 * @committed
 */
using conversational_meta_data_handler = std::function<void(error, conversational_meta_data)>;
} // namespace couchbase
