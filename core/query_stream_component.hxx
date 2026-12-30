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

#include "error_context/query.hxx"
#include "io/http_retry.hxx"
#include "operations/document_query.hxx"
#include "query_stream.hxx"
#include "utils/movable_function.hxx"

#include <asio/fwd.hpp>

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <system_error>
#include <utility>

namespace couchbase::core
{
class http_component;
class http_request;

// Optional overrides for free-form streaming query callers (such as conversational query) that
// supply their own preamble retry classifier and per-attempt timeout body encoder.
struct query_stream_retry_policy {
  std::function<io::http_retry_classification(
    const operations::query_response::query_meta_data& meta,
    std::uint32_t http_status,
    bool empty_body)>
    classify_preamble{};
  std::function<std::pair<std::error_code, std::string>(
    std::chrono::milliseconds remaining_timeout)>
    encode_body{};
};

/**
 * Dispatches a classic N1QL query as a streaming HTTP request and resolves to a query_stream
 * handle once the response preamble (signature + upfront errors) has been parsed.
 *
 * Unlike the buffered query() path this never materialises the full response body. Retryable
 * pre-header transport failures and preamble errors are retried according to the request's
 * retry_strategy; mid-stream errors after preamble delivery are never retried. Prepared statements
 * are routed to the buffered path by the public layer.
 */
class query_stream_component
{
public:
  // The context carries the error code (error_context::query::ec) alongside the diagnostics the
  // buffered path reports — statement, parameters, the service's first error, HTTP status and body,
  // and where the request was dispatched — so a streaming failure is as diagnosable as a buffered
  // one. It is delivered on both outcomes: when the stream fails to start it describes that
  // failure, and when it starts it describes the request and its dispatch, for the consumer to
  // report a terminal error against later. Only `ec` differs between the two: falsy means the
  // stream started.
  using handler_type = utils::movable_function<void(query_stream, error_context::query)>;

  query_stream_component(asio::io_context& io,
                         http_component http,
                         std::chrono::milliseconds default_timeout,
                         row_streamer_options streaming_options = {});

  void execute(operations::query_request request, handler_type&& handler) const;

  /**
   * Dispatches a request whose body, timeout, client context id and read-only flag are already
   * set. The context reports `parameters` as the request parameters, never the body, so a body
   * that carries credentials does not reach it. The stream keeps its raw preamble and trailer text.
   * A failure after the request was handed to a connection sets `last_dispatched_to`, which is
   * otherwise empty on failure.
   */
  void execute(http_request request,
               std::string parameters,
               handler_type&& handler,
               query_stream_retry_policy retry_policy = {}) const;

private:
  std::shared_ptr<class query_stream_component_impl> impl_;
};
} // namespace couchbase::core
