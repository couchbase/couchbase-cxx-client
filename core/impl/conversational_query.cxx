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

#include "conversational_query.hxx"

#include "chat_state.hxx"
#include "core/conversational_query/encoding.hxx"
#include "core/conversational_query/stream.hxx"
#include "core/error_context/query_json.hxx"
#include "core/tracing/constants.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/binary.hxx"
#include "core/utils/name_codec.hxx"
#include "internal_conversational_stream_result.hxx"
#include "internal_error_context.hxx"
#include "observability_recorder.hxx"
#include "query.hxx"

#include <couchbase/conversational_query.hxx>
#include <couchbase/error_codes.hxx>

#include <tao/json/value.hpp>

#include <future>
#include <utility>
#include <variant>

namespace couchbase::core::impl
{
namespace cq = couchbase::core::conversational_query;

namespace
{
auto
to_core(conversational_output output) -> cq::output
{
  switch (output) {
    case conversational_output::sqlpp:
      return cq::output::sqlpp;
    case conversational_output::fts_sqlpp:
      return cq::output::fts_sqlpp;
    case conversational_output::js_udf:
      return cq::output::js_udf;
  }
  return cq::output::sqlpp;
}

auto
to_core(const conversational_model_options::built& options) -> cq::model_options
{
  cq::model_options model{};
  model.provider = options.provider;
  model.name = options.name;
  model.endpoint = options.endpoint;
  model.output_token_limit = options.output_token_limit;
  model.moderation = options.moderation;
  for (const auto& [name, value] : options.raw) {
    model.raw.emplace(name, json_string{ value });
  }
  return model;
}

auto
to_model_inputs(const std::optional<conversational_model_options::built>& model,
                const std::optional<conversational_model_credential>& credential)
  -> cq::model_inputs
{
  cq::model_inputs inputs{};
  if (model) {
    inputs.model = to_core(model.value());
  }
  if (credential) {
    inputs.credential = model_credential_access::to_core(credential.value());
  }
  return inputs;
}

template<typename Built>
auto
to_query_controls(const Built& options, std::shared_ptr<couchbase::tracing::request_span> span)
  -> cq::query_controls
{
  cq::query_controls controls{};
  controls.scan_consistency = options.scan_consistency;
  controls.mutation_state = options.mutation_state;
  controls.scan_wait = options.scan_wait;
  controls.use_replica = options.use_replica;
  controls.client_context_id = options.client_context_id;
  controls.metrics = options.metrics;
  controls.profile = options.profile;
  controls.timeout = options.timeout;
  for (const auto& [name, value] : options.raw) {
    controls.raw.emplace(name, json_string{ value });
  }
  controls.parent_span = std::move(span);
  controls.retry_strategy = options.retry_strategy;
  return controls;
}

template<typename Built>
auto
to_lifecycle_controls(const Built& options, std::shared_ptr<couchbase::tracing::request_span> span)
  -> cq::lifecycle_controls
{
  return { options.timeout, std::move(span), options.retry_strategy };
}

auto
to_keyspaces(const std::vector<conversational_keyspace>& keyspaces) -> std::vector<cq::keyspace>
{
  std::vector<cq::keyspace> out{};
  out.reserve(keyspaces.size());
  for (const auto& k : keyspaces) {
    out.push_back({ k.bucket_name(), k.scope_name(), k.collection_name() });
  }
  return out;
}

auto
to_rows(std::vector<std::string> rows) -> std::vector<codec::binary>
{
  std::vector<codec::binary> out{};
  out.reserve(rows.size());
  for (const auto& row : rows) {
    out.emplace_back(utils::to_binary(row));
  }
  return out;
}
} // namespace

conversational_query_impl::conversational_query_impl(
  core::cluster core,
  bool couchbase2,
  std::shared_ptr<tracing::tracer_wrapper> tracer)
  : core_{ std::move(core) }
  , couchbase2_{ couchbase2 }
  , tracer_{ std::move(tracer) }
{
}

auto
conversational_query_impl::core() const -> const core::cluster&
{
  return core_;
}

auto
conversational_query_impl::couchbase2() const -> bool
{
  return couchbase2_;
}

auto
conversational_query_impl::recorder(const std::string& operation_name,
                                    const std::shared_ptr<couchbase::tracing::request_span>& parent)
  const -> std::unique_ptr<observability_recorder>
{
  auto tracer = tracer_ ? tracer_ : core_.tracer();
  if (!tracer) {
    // A cluster that has not opened has no tracer, and an operation refused locally still records
    // its span. The recorder holds the tracer weakly, so the fallback lives for the process.
    static const auto noop =
      tracing::tracer_wrapper::create(std::make_shared<tracing::noop_tracer>(), nullptr);
    tracer = noop;
  }
  auto rec = observability_recorder::create(operation_name, parent, tracer, core_.meter());
  rec->with_service(tracing::service_name_for_http_service(service_type::query));
  return rec;
}

auto
model_credential_access::to_core(const conversational_model_credential& credential)
  -> cq::model_credential
{
  using kind = conversational_model_credential::kind;
  switch (credential.kind_) {
    case kind::capella:
      return cq::capella_credential{ credential.first_, credential.second_, credential.third_ };
    case kind::credential_store:
      return cq::credential_store_credential{ credential.first_ };
    case kind::api_key:
      return cq::api_key_credential{ credential.first_ };
  }
  return cq::api_key_credential{ credential.first_ };
}

auto
build_model_inputs(const conversational_begin_chat_options::built& options) -> cq::model_inputs
{
  return to_model_inputs(options.model, options.credential);
}

auto
build_model_inputs(const conversational_attach_chat_options::built& options) -> cq::model_inputs
{
  return to_model_inputs(options.model, options.credential);
}

auto
build_request(std::string prompt,
              const std::vector<conversational_keyspace>& keyspaces,
              const conversational_query_options::built& options,
              std::shared_ptr<couchbase::tracing::request_span> span) -> cq::one_shot_request
{
  cq::one_shot_request request{ std::move(prompt) };
  request.keyspaces = to_keyspaces(keyspaces);
  request.model = to_model_inputs(options.model, options.credential);
  request.hint = options.hint;
  request.execute = options.execute;
  if (options.output) {
    request.output_kind = to_core(options.output.value());
  }
  request.use_knowledge = options.use_knowledge;
  request.controls = to_query_controls(options, std::move(span));
  return request;
}

auto
build_request(const std::vector<conversational_keyspace>& keyspaces,
              const conversational_begin_chat_options::built& options,
              std::shared_ptr<couchbase::tracing::request_span> span) -> cq::begin_chat_request
{
  cq::begin_chat_request request{};
  request.keyspaces = to_keyspaces(keyspaces);
  request.inactivity_timeout = options.inactivity_timeout;
  request.use_knowledge = options.use_knowledge;
  request.controls = to_lifecycle_controls(options, std::move(span));
  return request;
}

auto
build_request(cq::chat_handle handle,
              cq::model_inputs model,
              std::string prompt,
              const conversational_ask_options::built& options,
              std::shared_ptr<couchbase::tracing::request_span> span) -> cq::ask_request
{
  cq::ask_request request{ std::move(handle), std::move(model), std::move(prompt) };
  request.hint = options.hint;
  request.execute = options.execute;
  if (options.output) {
    request.output_kind = to_core(options.output.value());
  }
  request.controls = to_query_controls(options, std::move(span));
  return request;
}

auto
build_request(cq::chat_handle handle,
              cq::model_inputs model,
              const conversational_pause_options::built& options,
              std::shared_ptr<couchbase::tracing::request_span> span) -> cq::pause_request
{
  return { std::move(handle),
           std::move(model),
           options.summarize,
           to_lifecycle_controls(options, std::move(span)) };
}

auto
build_request(cq::chat_handle handle,
              const conversational_resume_options::built& options,
              std::shared_ptr<couchbase::tracing::request_span> span) -> cq::resume_request
{
  return { std::move(handle), to_lifecycle_controls(options, std::move(span)) };
}

auto
build_request(cq::chat_handle handle,
              const conversational_end_options::built& options,
              std::shared_ptr<couchbase::tracing::request_span> span) -> cq::end_request
{
  return { std::move(handle), to_lifecycle_controls(options, std::move(span)) };
}

auto
make_error(const error_context::conversational_query& ctx) -> couchbase::error
{
  if (!ctx.base.ec) {
    return {};
  }
  tao::json::value context = ctx.base;
  context["operation"] = ctx.operation;
  if (ctx.chat_id) {
    context["chat_id"] = ctx.chat_id.value();
  }
  if (ctx.owner) {
    context["owner"] = ctx.owner.value();
  }
  return { ctx.base.ec, {}, internal_error_context::build_error_context(context) };
}

auto
to_public(const cq::token_usage& usage) -> conversational_token_usage
{
  return { usage.prompt_tokens, usage.completion_tokens, usage.total_tokens };
}

auto
build_meta_data(operations::query_response::query_meta_data meta, const cq::response_fields& fields)
  -> conversational_meta_data
{
  operations::query_response response{};
  response.meta = std::move(meta);
  std::optional<conversational_token_usage> request_tokens{};
  if (fields.request_tokens) {
    request_tokens = to_public(fields.request_tokens.value());
  }
  std::optional<conversational_token_usage> chat_tokens{};
  if (fields.chat_tokens) {
    chat_tokens = to_public(fields.chat_tokens.value());
  }
  return { build_result(response).meta_data(),
           request_tokens,
           chat_tokens,
           fields.natural_language_processing_time,
           fields.generated_statement_executed };
}

void
run_buffered(std::unique_ptr<observability_recorder> recorder,
             stream_dispatch&& dispatch,
             conversational_handler&& handler)
{
  dispatch(
    cq::stream_handler{ [recorder = std::move(recorder), handler = std::move(handler)](
                          cq::stream stream, error_context::conversational_query ctx) mutable {
      if (ctx.base.ec) {
        recorder->finish(ctx.base.retry_attempts, ctx.base.ec);
        return handler(make_error(ctx), {});
      }
      cq::drain(std::move(stream),
                [recorder = std::move(recorder),
                 handler = std::move(handler)](cq::buffered_result result) mutable {
                  recorder->finish(result.ctx.base.retry_attempts, result.ctx.base.ec);
                  auto meta = build_meta_data(std::move(result.meta), result.fields);
                  handler(make_error(result.ctx),
                          conversational_result{ std::move(meta),
                                                 to_rows(std::move(result.rows)),
                                                 std::move(result.fields.generated_statement) });
                });
    } });
}

void
run_streamed(const core::cluster& core,
             std::unique_ptr<observability_recorder> recorder,
             stream_dispatch&& dispatch,
             conversational_stream_handler&& handler)
{
  dispatch(
    cq::stream_handler{ [core, recorder = std::move(recorder), handler = std::move(handler)](
                          cq::stream stream, error_context::conversational_query ctx) mutable {
      if (ctx.base.ec) {
        recorder->finish(ctx.base.retry_attempts, ctx.base.ec);
        return handler(make_error(ctx), {});
      }
      stream.start([core, stream, recorder = std::move(recorder), handler = std::move(handler)](
                     std::error_code /* always empty */) mutable {
        auto internal = std::make_shared<internal_conversational_stream_result>(
          std::move(stream), std::move(recorder));
        internal->close_with(core);
        handler({}, conversational_stream_result{ std::move(internal) });
      });
    } });
}
} // namespace couchbase::core::impl

namespace couchbase
{
namespace cq = couchbase::core::conversational_query;
using core::impl::conversational_query_impl;

namespace
{
// feature_not_available on couchbase2, then the model check.
auto
check_locally(const conversational_query_impl& impl, const cq::model_inputs& inputs)
  -> std::error_code
{
  if (impl.couchbase2()) {
    return errc::common::feature_not_available;
  }
  return cq::validate(inputs);
}

// As above, with the keyspace list checked before the request waits for the cluster to open.
auto
check_locally(const conversational_query_impl& impl,
              const std::vector<conversational_keyspace>& keyspaces,
              const cq::model_inputs& inputs) -> std::error_code
{
  if (impl.couchbase2()) {
    return errc::common::feature_not_available;
  }
  if (keyspaces.empty()) {
    return errc::common::invalid_argument;
  }
  for (const auto& k : keyspaces) {
    if (!core::utils::query::all_path_components_valid(
          { k.bucket_name(), k.scope_name(), k.collection_name() })) {
      return errc::common::invalid_argument;
    }
  }
  return cq::validate(inputs);
}
} // namespace

conversational_query::conversational_query(std::shared_ptr<conversational_query_impl> impl)
  : impl_{ std::move(impl) }
{
}

void
conversational_query::query(std::string prompt,
                            std::vector<conversational_keyspace> keyspaces,
                            const conversational_query_options& options,
                            conversational_handler&& handler) const
{
  const auto built = options.build();
  auto recorder =
    impl_->recorder(core::tracing::operation::conversational_query, built.parent_span);
  auto request =
    core::impl::build_request(std::move(prompt), keyspaces, built, recorder->operation_span());
  if (const auto ec = check_locally(*impl_, keyspaces, request.model); ec) {
    recorder->finish(ec);
    return handler(error{ ec }, {});
  }
  core::impl::run_buffered(
    std::move(recorder),
    [core = impl_->core(), request = std::move(request)](cq::stream_handler&& h) mutable {
      core.conversational_query(std::move(request), std::move(h));
    },
    std::move(handler));
}

auto
conversational_query::query(std::string prompt,
                            std::vector<conversational_keyspace> keyspaces,
                            const conversational_query_options& options) const
  -> std::future<std::pair<error, conversational_result>>
{
  return core::impl::as_future<conversational_result>([&](conversational_handler&& handler) {
    query(std::move(prompt), std::move(keyspaces), options, std::move(handler));
  });
}

void
conversational_query::query_stream(std::string prompt,
                                   std::vector<conversational_keyspace> keyspaces,
                                   const conversational_query_options& options,
                                   conversational_stream_handler&& handler) const
{
  const auto built = options.build();
  auto recorder =
    impl_->recorder(core::tracing::operation::conversational_query, built.parent_span);
  auto request =
    core::impl::build_request(std::move(prompt), keyspaces, built, recorder->operation_span());
  if (const auto ec = check_locally(*impl_, keyspaces, request.model); ec) {
    recorder->finish(ec);
    return handler(error{ ec }, {});
  }
  core::impl::run_streamed(
    impl_->core(),
    std::move(recorder),
    [core = impl_->core(), request = std::move(request)](cq::stream_handler&& h) mutable {
      core.conversational_query(std::move(request), std::move(h));
    },
    std::move(handler));
}

auto
conversational_query::query_stream(std::string prompt,
                                   std::vector<conversational_keyspace> keyspaces,
                                   const conversational_query_options& options) const
  -> std::future<std::pair<error, conversational_stream_result>>
{
  return core::impl::as_future<conversational_stream_result>(
    [&](conversational_stream_handler&& handler) {
      query_stream(std::move(prompt), std::move(keyspaces), options, std::move(handler));
    });
}

void
conversational_query::begin_chat(std::vector<conversational_keyspace> keyspaces,
                                 const conversational_begin_chat_options& options,
                                 conversational_query_chat_handler&& handler) const
{
  const auto built = options.build();
  auto recorder =
    impl_->recorder(core::tracing::operation::conversational_query_begin_chat, built.parent_span);
  auto inputs = core::impl::build_model_inputs(built);
  if (const auto ec = check_locally(*impl_, keyspaces, inputs); ec) {
    recorder->finish(ec);
    return handler(error{ ec }, {});
  }
  auto request = core::impl::build_request(keyspaces, built, recorder->operation_span());
  impl_->core().conversational_query_begin_chat(
    std::move(request),
    [impl = impl_,
     inputs = std::move(inputs),
     recorder = std::move(recorder),
     handler = std::move(handler)](cq::lifecycle_result result) mutable {
      recorder->finish(result.ctx.base.retry_attempts, result.ctx.base.ec);
      if (result.ctx.base.ec) {
        return handler(core::impl::make_error(result.ctx), {});
      }
      handler({},
              conversational_query_chat{ std::move(impl),
                                         std::make_shared<core::impl::chat_state>(
                                           std::move(result.next_handle), std::move(inputs)) });
    });
}

auto
conversational_query::begin_chat(std::vector<conversational_keyspace> keyspaces,
                                 const conversational_begin_chat_options& options) const
  -> std::future<std::pair<error, conversational_query_chat>>
{
  return core::impl::as_future<conversational_query_chat>(
    [&](conversational_query_chat_handler&& handler) {
      begin_chat(std::move(keyspaces), options, std::move(handler));
    });
}

auto
conversational_query::attach_chat(const conversational_query_chat_handle& handle,
                                  const conversational_attach_chat_options& options) const
  -> std::pair<error, conversational_query_chat>
{
  auto core_handle = core::impl::chat_handle_access::to_core(handle);
  auto inputs = core::impl::build_model_inputs(options.build());
  if (const auto ec = check_locally(*impl_, inputs); ec) {
    return { error{ ec }, {} };
  }
  if (core_handle.chat_id.empty()) {
    return { error{ errc::common::invalid_argument }, {} };
  }
  return { {},
           conversational_query_chat{ impl_,
                                      std::make_shared<core::impl::chat_state>(
                                        std::move(core_handle), std::move(inputs)) } };
}
} // namespace couchbase
