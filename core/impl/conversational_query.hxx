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
#include "core/conversational_query/component.hxx"
#include "core/conversational_query/response.hxx"
#include "core/conversational_query/types.hxx"
#include "core/error_context/conversational_query.hxx"
#include "core/operations/document_query.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/movable_function.hxx"

#include <couchbase/conversational_attach_chat_options.hxx>
#include <couchbase/conversational_begin_chat_options.hxx>
#include <couchbase/conversational_keyspace.hxx>
#include <couchbase/conversational_meta_data.hxx>
#include <couchbase/conversational_model_credential.hxx>
#include <couchbase/conversational_query_chat.hxx>
#include <couchbase/conversational_query_chat_handle.hxx>
#include <couchbase/conversational_query_options.hxx>
#include <couchbase/error.hxx>
#include <couchbase/tracing/request_span.hxx>

#include <future>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace couchbase::core::impl
{
class chat_state;
class observability_recorder;

/** What the public conversational_query and its chats run on. */
class conversational_query_impl
{
public:
  /**
   * `couchbase2` refuses every operation with `feature_not_available` before any I/O. `tracer`,
   * when set, replaces the cluster's tracer for operation spans.
   */
  conversational_query_impl(core::cluster core,
                            bool couchbase2,
                            std::shared_ptr<tracing::tracer_wrapper> tracer = {});

  [[nodiscard]] auto core() const -> const core::cluster&;
  [[nodiscard]] auto couchbase2() const -> bool;

  /** A recorder for the operation span, which requests carry as `parent_span`. */
  [[nodiscard]] auto recorder(const std::string& operation_name,
                              const std::shared_ptr<couchbase::tracing::request_span>& parent) const
    -> std::unique_ptr<observability_recorder>;

private:
  core::cluster core_;
  bool couchbase2_;
  std::shared_ptr<tracing::tracer_wrapper> tracer_;
};

struct model_credential_access {
  static auto to_core(const conversational_model_credential& credential)
    -> conversational_query::model_credential;
};

struct chat_handle_access {
  static auto to_core(const conversational_query_chat_handle& handle)
    -> conversational_query::chat_handle;
  static auto from_core(conversational_query::chat_handle handle)
    -> conversational_query_chat_handle;
};

struct chat_access {
  static auto state(const conversational_query_chat& c) -> std::shared_ptr<chat_state>;
};

auto
build_model_inputs(const conversational_begin_chat_options::built& options)
  -> conversational_query::model_inputs;

auto
build_model_inputs(const conversational_attach_chat_options::built& options)
  -> conversational_query::model_inputs;

auto
build_request(std::string prompt,
              const std::vector<conversational_keyspace>& keyspaces,
              const conversational_query_options::built& options,
              std::shared_ptr<couchbase::tracing::request_span> span)
  -> conversational_query::one_shot_request;

auto
build_request(const std::vector<conversational_keyspace>& keyspaces,
              const conversational_begin_chat_options::built& options,
              std::shared_ptr<couchbase::tracing::request_span> span)
  -> conversational_query::begin_chat_request;

auto
build_request(conversational_query::chat_handle handle,
              conversational_query::model_inputs model,
              std::string prompt,
              const conversational_ask_options::built& options,
              std::shared_ptr<couchbase::tracing::request_span> span)
  -> conversational_query::ask_request;

auto
build_request(conversational_query::chat_handle handle,
              conversational_query::model_inputs model,
              const conversational_pause_options::built& options,
              std::shared_ptr<couchbase::tracing::request_span> span)
  -> conversational_query::pause_request;

auto
build_request(conversational_query::chat_handle handle,
              const conversational_resume_options::built& options,
              std::shared_ptr<couchbase::tracing::request_span> span)
  -> conversational_query::resume_request;

auto
build_request(conversational_query::chat_handle handle,
              const conversational_end_options::built& options,
              std::shared_ptr<couchbase::tracing::request_span> span)
  -> conversational_query::end_request;

/** As make_error() for a query context, with the operation, chat id and owner added. */
auto
make_error(const error_context::conversational_query& ctx) -> couchbase::error;

auto
build_meta_data(operations::query_response::query_meta_data meta,
                const conversational_query::response_fields& fields) -> conversational_meta_data;

auto
to_public(const conversational_query::token_usage& usage) -> conversational_token_usage;

/** Runs `operation` with a handler that fulfils the returned future. */
template<typename T, typename Operation>
auto
as_future(Operation operation) -> std::future<std::pair<couchbase::error, T>>
{
  const auto barrier = std::make_shared<std::promise<std::pair<couchbase::error, T>>>();
  operation([barrier](couchbase::error err, T result) {
    barrier->set_value({ std::move(err), std::move(result) });
  });
  return barrier->get_future();
}

/** Sends a one-shot query or an ask, given the handler for the stream the core delivers. */
using stream_dispatch = utils::movable_function<void(conversational_query::stream_handler&&)>;

/** Dispatches, then drains the stream into a buffered result. `recorder` finishes at the end. */
void
run_buffered(std::unique_ptr<observability_recorder> recorder,
             stream_dispatch&& dispatch,
             conversational_handler&& handler);

/** Dispatches, then hands the stream to the handler. `recorder` finishes at the stream's end. */
void
run_streamed(const core::cluster& core,
             std::unique_ptr<observability_recorder> recorder,
             stream_dispatch&& dispatch,
             conversational_stream_handler&& handler);
} // namespace couchbase::core::impl
