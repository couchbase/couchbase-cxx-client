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
#include "../exceptions.hxx"
#include "common.hxx"
#include "query.hxx"

#include <core/meta/features.hxx>
#include <core/utils/json.hxx>

#include <google/protobuf/util/time_util.h>

#include <chrono>
#include <string_view>
#include <utility>
#include <vector>

namespace fit_cxx::commands::conversational_query
{
namespace proto = protocol::sdk::cluster::conversational_query;

void
chat_store::put(const std::string& chat_ref, couchbase::conversational_query_chat chat)
{
  const std::scoped_lock lock(mutex_);
  chats_.insert_or_assign(chat_ref, std::move(chat));
}

auto
chat_store::get(const std::string& chat_ref) -> couchbase::conversational_query_chat
{
  const std::scoped_lock lock(mutex_);
  if (auto it = chats_.find(chat_ref); it != chats_.end()) {
    return it->second;
  }
  throw performer_exception::invalid_argument("no chat with chat_ref " + chat_ref);
}

namespace
{
auto
to_keyspaces(const google::protobuf::RepeatedPtrField<protocol::shared::Collection>& keyspaces)
  -> std::vector<couchbase::conversational_keyspace>
{
  std::vector<couchbase::conversational_keyspace> out;
  out.reserve(static_cast<std::size_t>(keyspaces.size()));
  for (const auto& k : keyspaces) {
    out.emplace_back(k.bucket_name(), k.scope_name(), k.collection_name());
  }
  return out;
}

auto
to_model(const proto::ModelOptions& m) -> couchbase::conversational_model_options
{
  couchbase::conversational_model_options model{};
  if (m.has_provider()) {
    model.provider(m.provider());
  }
  if (m.has_name()) {
    model.name(m.name());
  }
  if (m.has_endpoint()) {
    model.endpoint(m.endpoint());
  }
  if (m.has_output_token_limit()) {
    model.output_token_limit(static_cast<std::uint64_t>(m.output_token_limit()));
  }
  if (m.has_moderation()) {
    model.moderation(m.moderation());
  }
  for (const auto& [key, json] : m.raw()) {
    model.raw(key, couchbase::core::utils::json::parse(std::string_view{ json }));
  }
  return model;
}

auto
to_credential(const proto::ModelCredential& c) -> couchbase::conversational_model_credential
{
  switch (c.credential_case()) {
    case proto::ModelCredential::kCapella:
      return couchbase::conversational_model_credential::capella(
        c.capella().email(), c.capella().password(), c.capella().organization_id());
    case proto::ModelCredential::kCredentialStore:
      return couchbase::conversational_model_credential::credential_store(c.credential_store());
    case proto::ModelCredential::kApiKey:
      return couchbase::conversational_model_credential::api_key(c.api_key());
    default:
      throw performer_exception::invalid_argument("ModelCredential sets no credential");
  }
}

auto
to_output(proto::ConversationalQueryOutput output) -> couchbase::conversational_output
{
  switch (output) {
    case proto::SQLPP:
      return couchbase::conversational_output::sqlpp;
    case proto::FTS_SQLPP:
      return couchbase::conversational_output::fts_sqlpp;
    case proto::JS_UDF:
      return couchbase::conversational_output::js_udf;
    default:
      throw performer_exception::unimplemented("conversational query output not recognised");
  }
}

// Every options message with these fields: all but AttachChatOptions.
template<typename ProtoOptions, typename Options>
void
apply_timeout_and_span(const ProtoOptions& o,
                       Options& options,
                       [[maybe_unused]] observability::span_owner* spans)
{
  if (o.has_timeout_millis()) {
    options.timeout(std::chrono::milliseconds{ o.timeout_millis() });
  }
#ifdef COUCHBASE_CXX_CLIENT_PUBLIC_API_PARENT_SPAN
  if (o.has_parent_span_id()) {
    options.parent_span(spans->get_span(o.parent_span_id()));
  }
#endif
}

// ConversationalQueryOptions, BeginChatOptions and AttachChatOptions.
template<typename ProtoOptions, typename Options>
void
apply_model(const ProtoOptions& o, Options& options)
{
  if (o.has_model()) {
    options.model(to_model(o.model()));
  }
  if (o.has_credential()) {
    options.credential(to_credential(o.credential()));
  }
}

// ConversationalQueryOptions and AskOptions, which map to conversational_common_options.
template<typename ProtoOptions, typename Options>
void
apply_common(const ProtoOptions& o, Options& options, observability::span_owner* spans)
{
  if (o.has_hint()) {
    options.hint(o.hint());
  }
  if (o.has_execute()) {
    options.execute(o.execute());
  }
  if (o.has_output()) {
    options.output(to_output(o.output()));
  }
  if (o.has_scan_consistency()) {
    switch (o.scan_consistency()) {
      case protocol::shared::REQUEST_PLUS:
        options.scan_consistency(couchbase::query_scan_consistency::request_plus);
        break;
      case protocol::shared::NOT_BOUNDED:
        options.scan_consistency(couchbase::query_scan_consistency::not_bounded);
        break;
      default:
        throw performer_exception::unimplemented("query scan consistency type not recognised");
    }
  }
  if (o.has_consistent_with()) {
    couchbase::mutation_state state{};
    for (const auto& t : o.consistent_with().tokens()) {
      couchbase::mutation_token token{ static_cast<std::uint64_t>(t.partition_uuid()),
                                       static_cast<std::uint64_t>(t.sequence_number()),
                                       static_cast<std::uint16_t>(t.partition_id()),
                                       t.bucket_name() };
      state.add(couchbase::mutation_result{ couchbase::cas{ 0 }, token });
    }
    options.consistent_with(state);
  }
  if (o.has_scan_wait_millis()) {
    options.scan_wait(std::chrono::milliseconds{ o.scan_wait_millis() });
  }
  if (o.has_use_replica()) {
    options.use_replica(o.use_replica());
  }
  if (o.has_client_context_id()) {
    options.client_context_id(o.client_context_id());
  }
  if (o.has_metrics()) {
    options.metrics(o.metrics());
  }
  if (o.has_profile()) {
    if (o.profile() == "off") {
      options.profile(couchbase::query_profile::off);
    } else if (o.profile() == "phases") {
      options.profile(couchbase::query_profile::phases);
    } else if (o.profile() == "timings") {
      options.profile(couchbase::query_profile::timings);
    } else {
      throw performer_exception::unimplemented("query profile type not recognised");
    }
  }
  for (const auto& [key, json] : o.raw_parameters()) {
    options.raw(key, couchbase::core::utils::json::parse(std::string_view{ json }));
  }
  apply_timeout_and_span(o, options, spans);
}

void
convert_tokens(const couchbase::conversational_token_usage& tokens, proto::TokenUsage* out)
{
  if (tokens.prompt_tokens()) {
    out->set_prompt_tokens(static_cast<std::int64_t>(*tokens.prompt_tokens()));
  }
  if (tokens.completion_tokens()) {
    out->set_completion_tokens(static_cast<std::int64_t>(*tokens.completion_tokens()));
  }
  if (tokens.total_tokens()) {
    out->set_total_tokens(static_cast<std::int64_t>(*tokens.total_tokens()));
  }
}

void
convert_meta_data(const couchbase::conversational_meta_data& meta,
                  proto::ConversationalQueryMetaData* out)
{
  out->set_request_id(meta.request_id());
  out->set_client_context_id(meta.client_context_id());
  out->set_status(query::to_query_status(meta.status()));
  for (const auto& warning : meta.warnings()) {
    query::convert_query_warning(warning, out->add_warnings());
  }
  if (meta.metrics()) {
    query::convert_query_metrics(*meta.metrics(), out->mutable_metrics());
  }
  if (meta.profile()) {
    out->set_profile(reinterpret_cast<const char*>(meta.profile()->data()), meta.profile()->size());
  }
  if (meta.request_tokens()) {
    convert_tokens(*meta.request_tokens(), out->mutable_request_tokens());
  }
  if (meta.chat_tokens()) {
    convert_tokens(*meta.chat_tokens(), out->mutable_chat_tokens());
  }
  if (meta.natural_language_processing_time()) {
    *out->mutable_natural_language_processing_time() =
      google::protobuf::util::TimeUtil::NanosecondsToDuration(
        meta.natural_language_processing_time()->count());
  }
  if (meta.generated_statement_executed()) {
    out->set_generated_statement_executed(*meta.generated_statement_executed());
  }
}

void
convert_result(const couchbase::conversational_result& result,
               const protocol::shared::ContentAs& content_as,
               proto::ConversationalQueryResult* out)
{
  if (result.generated_statement()) {
    out->set_generated_statement(*result.generated_statement());
  }
  query::add_rows(result, content_as, out->mutable_content());
  convert_meta_data(result.meta_data(), out->mutable_meta_data());
}

auto
set_handle(const couchbase::conversational_query_chat& chat, proto::Result& out) -> couchbase::error
{
  auto [err, handle] = chat.handle();
  if (!err.ec()) {
    out.set_handle_json(handle.to_json());
  }
  return err;
}

auto
execute_query(const couchbase::conversational_query& cq,
              const proto::Query& q,
              const command_args& args,
              proto::Result& out) -> couchbase::error
{
  couchbase::conversational_query_options options{};
  if (q.has_options()) {
    apply_model(q.options(), options);
    apply_common(q.options(), options, args.spans);
    if (q.options().has_use_knowledge()) {
      options.use_knowledge(q.options().use_knowledge());
    }
  }
  auto [err, result] = cq.query(q.prompt(), to_keyspaces(q.keyspaces()), options).get();
  if (!err.ec() && args.return_result) {
    convert_result(result, q.content_as(), out.mutable_query_result());
  }
  return err;
}

auto
execute_begin_chat(const couchbase::conversational_query& cq,
                   const proto::BeginChat& b,
                   const command_args& args,
                   proto::Result& out) -> couchbase::error
{
  couchbase::conversational_begin_chat_options options{};
  if (b.has_options()) {
    apply_model(b.options(), options);
    apply_timeout_and_span(b.options(), options, args.spans);
    if (b.options().has_inactivity_timeout_millis()) {
      options.inactivity_timeout(
        std::chrono::milliseconds{ b.options().inactivity_timeout_millis() });
    }
    if (b.options().has_use_knowledge()) {
      options.use_knowledge(b.options().use_knowledge());
    }
  }
  auto [err, chat] = cq.begin_chat(to_keyspaces(b.keyspaces()), options).get();
  if (err.ec()) {
    return err;
  }
  args.chats->put(b.chat_ref(), chat);
  return set_handle(chat, out);
}

auto
execute_attach_chat(const couchbase::conversational_query& cq,
                    const proto::AttachChat& a,
                    const command_args& args,
                    proto::Result& out) -> couchbase::error
{
  auto [handle_err, handle] =
    couchbase::conversational_query_chat_handle::from_json(a.handle_json());
  if (handle_err.ec()) {
    return handle_err;
  }
  couchbase::conversational_attach_chat_options options{};
  if (a.has_options()) {
    apply_model(a.options(), options);
  }
  auto [err, chat] = cq.attach_chat(handle, options);
  if (err.ec()) {
    return err;
  }
  args.chats->put(a.chat_ref(), chat);
  return set_handle(chat, out);
}

auto
execute_chat_command(const proto::ChatCommand& c, const command_args& args, proto::Result& out)
  -> couchbase::error
{
  auto chat = args.chats->get(c.chat_ref());
  switch (c.command_case()) {
    case proto::ChatCommand::kAsk: {
      couchbase::conversational_ask_options options{};
      if (c.ask().has_options()) {
        apply_common(c.ask().options(), options, args.spans);
      }
      auto [err, result] = chat.ask(c.ask().prompt(), options).get();
      if (!err.ec() && args.return_result) {
        convert_result(result, c.ask().content_as(), out.mutable_query_result());
      }
      return err;
    }
    case proto::ChatCommand::kPause: {
      couchbase::conversational_pause_options options{};
      if (c.pause().has_options()) {
        apply_timeout_and_span(c.pause().options(), options, args.spans);
        if (c.pause().options().has_summarize()) {
          options.summarize(c.pause().options().summarize());
        }
      }
      auto [err, meta] = chat.pause(options).get();
      if (!err.ec()) {
        convert_meta_data(meta, out.mutable_meta_data());
      }
      return err;
    }
    case proto::ChatCommand::kResume: {
      couchbase::conversational_resume_options options{};
      if (c.resume().has_options()) {
        apply_timeout_and_span(c.resume().options(), options, args.spans);
      }
      auto [err, meta] = chat.resume(options).get();
      if (!err.ec()) {
        convert_meta_data(meta, out.mutable_meta_data());
      }
      return err;
    }
    case proto::ChatCommand::kEnd: {
      couchbase::conversational_end_options options{};
      if (c.end().has_options()) {
        apply_timeout_and_span(c.end().options(), options, args.spans);
      }
      auto [err, meta] = chat.end(options).get();
      if (!err.ec()) {
        convert_meta_data(meta, out.mutable_meta_data());
      }
      return err;
    }
    case proto::ChatCommand::kHandle:
      return set_handle(chat, out);
    default:
      throw performer_exception::unimplemented("conversational query chat command not recognised");
  }
}
} // namespace

protocol::run::Result
execute_command(const proto::Command& cmd, const command_args& args)
{
  auto proto_res = common::create_new_result();
  auto cq = args.cluster->conversational_query();
  proto::Result out{};
  couchbase::error err{};
  auto start = std::chrono::steady_clock::now();
  switch (cmd.command_case()) {
    case proto::Command::kQuery:
      err = execute_query(cq, cmd.query(), args, out);
      break;
    case proto::Command::kBeginChat:
      err = execute_begin_chat(cq, cmd.begin_chat(), args, out);
      break;
    case proto::Command::kAttachChat:
      err = execute_attach_chat(cq, cmd.attach_chat(), args, out);
      break;
    case proto::Command::kChat:
      err = execute_chat_command(cmd.chat(), args, out);
      break;
    default:
      throw performer_exception::unimplemented("conversational query command not recognised");
  }
  proto_res.set_elapsednanos(
    std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start)
      .count());
  if (err.ec()) {
    common::convert_error(err, proto_res.mutable_sdk()->mutable_exception());
  } else if (args.return_result) {
    *proto_res.mutable_sdk()->mutable_conversational_query_result() = std::move(out);
  } else {
    proto_res.mutable_sdk()->set_success(true);
  }
  return proto_res;
}
} // namespace fit_cxx::commands::conversational_query
