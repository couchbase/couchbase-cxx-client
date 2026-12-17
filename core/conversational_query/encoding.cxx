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

#include "encoding.hxx"

#include "core/operations/document_query.hxx"
#include "core/utils/json.hxx"
#include "core/utils/name_codec.hxx"

#include <couchbase/error_codes.hxx>

#include <spdlog/fmt/bundled/format.h>
#include <tao/json/value.hpp>

#include <exception>
#include <variant>

namespace couchbase::core::conversational_query
{
namespace
{
using encoded = std::pair<std::error_code, std::string>;

auto
fail() -> encoded
{
  return { errc::common::invalid_argument, {} };
}

auto
keyspaces_json(const std::vector<keyspace>& keyspaces) -> tao::json::value
{
  std::vector<tao::json::value> paths;
  paths.reserve(keyspaces.size());
  for (const auto& ks : keyspaces) {
    paths.emplace_back(utils::query::quote_keyspace_path(ks.bucket, ks.scope, ks.collection));
  }
  return paths;
}

auto
output_name(output kind) -> const char*
{
  switch (kind) {
    case output::sqlpp:
      return "SQL";
    case output::fts_sqlpp:
      return "FTSSQL";
    case output::js_udf:
      return "JSUDF";
  }
  return "SQL";
}

// The Capella credential, or null when the inputs select the direct path.
auto
capella_credential_of(const model_inputs& inputs) -> const capella_credential*
{
  if (!inputs.credential.has_value()) {
    return nullptr;
  }
  return std::get_if<capella_credential>(&inputs.credential.value());
}

// Typed options overwrite raw entries; cred_id and api_key are added last.
auto
natural_config(const model_inputs& inputs) -> tao::json::value
{
  tao::json::value config = tao::json::empty_object;
  if (const auto& options = inputs.model; options.has_value()) {
    for (const auto& [name, value] : options->raw) {
      config[name] = utils::json::parse(value);
    }
    if (options->provider) {
      config["provider"] = options->provider.value();
    }
    if (options->name) {
      config["model"] = options->name.value();
    }
    if (options->endpoint) {
      config["endpoint"] = options->endpoint.value();
    }
    if (options->output_token_limit) {
      config["output_token_limit"] = options->output_token_limit.value();
    }
    if (options->moderation) {
      config["moderation"] = options->moderation.value();
    }
  }
  if (inputs.credential) {
    if (const auto* store = std::get_if<credential_store_credential>(&inputs.credential.value())) {
      config["cred_id"] = store->name;
    } else if (const auto* key = std::get_if<api_key_credential>(&inputs.credential.value())) {
      config["api_key"] = key->key;
    }
  }
  return config;
}

// The inputs must already have passed validate().
void
add_model_parameters(tao::json::value& body, const model_inputs& inputs)
{
  if (const auto* credential = capella_credential_of(inputs); credential != nullptr) {
    body["natural_cred"] = fmt::format("{}:{}", credential->email, credential->password);
    body["natural_orgid"] = credential->organization_id;
    if (inputs.model && inputs.model->provider) {
      body["natural_vendor"] = inputs.model->provider.value();
    }
    if (inputs.model && inputs.model->name) {
      body["natural_model"] = inputs.model->name.value();
    }
    return;
  }
  auto config = natural_config(inputs);
  if (!config.get_object().empty()) {
    body["natural_config"] = std::move(config);
  }
}

// Statements that always carry WITH (USING AI) use WITH {} when there are no fields.
auto
with_clause(const tao::json::value& with, bool always) -> std::string
{
  if (with.get_object().empty() && !always) {
    return {};
  }
  return " WITH " + utils::json::generate(with);
}

void
add_common_fields(tao::json::value& body,
                  std::string statement,
                  const std::string& client_context_id,
                  std::chrono::milliseconds timeout)
{
  // The server deadline is shorter than the client one so that the server's own timeout response
  // arrives before the client gives up.
  auto server_timeout = timeout;
  if (server_timeout > std::chrono::milliseconds(5'000)) {
    server_timeout -= std::chrono::milliseconds(500);
  }
  body["client_context_id"] = client_context_id;
  body["statement"] = std::move(statement);
  body["timeout"] = fmt::format("{}ms", server_timeout.count());
}

auto
query_body(const query_controls& controls) -> std::pair<std::error_code, tao::json::value>
{
  operations::query_request plain{};
  plain.scan_consistency = controls.scan_consistency;
  plain.mutation_state = controls.mutation_state;
  plain.scan_wait = controls.scan_wait;
  plain.use_replica = controls.use_replica;
  plain.metrics = controls.metrics;
  plain.profile = controls.profile;
  plain.raw = controls.raw;
  tao::json::value body = tao::json::empty_object;
  const auto ec = operations::encode_query_options(body, plain);
  return { ec, std::move(body) };
}

// Lifecycle operations have no metrics option, so their bodies carry "metrics":false.
auto
lifecycle_body() -> std::pair<std::error_code, tao::json::value>
{
  tao::json::value body = tao::json::empty_object;
  const auto ec = operations::encode_query_options(body, operations::query_request{});
  return { ec, std::move(body) };
}

void
add_prompt_options(tao::json::value& with,
                   const std::optional<std::string>& hint,
                   const std::optional<bool>& execute,
                   const std::optional<output>& output_kind)
{
  if (hint) {
    with["hint"] = hint.value();
  }
  if (execute) {
    with["execute"] = execute.value();
  }
  if (output_kind) {
    with["output"] = output_name(output_kind.value());
  }
}

auto
finish(std::error_code ec, const tao::json::value& body) -> encoded
{
  if (ec) {
    return { ec, {} };
  }
  return { {}, utils::json::generate(body) };
}
} // namespace

auto
validate(const model_inputs& inputs) -> std::error_code
{
  if (inputs.model.has_value()) {
    const auto& options = inputs.model.value();
    if (capella_credential_of(inputs) != nullptr &&
        (options.endpoint || options.output_token_limit || options.moderation ||
         !options.raw.empty())) {
      return errc::common::invalid_argument;
    }
    for (const auto& [name, value] : options.raw) {
      if (name.empty() || name == "cred_id" || name == "api_key") {
        return errc::common::invalid_argument;
      }
      try {
        (void)utils::json::parse(value);
      } catch (const std::exception&) {
        return errc::common::invalid_argument;
      }
    }
  }
  return {};
}

auto
validate(const std::vector<keyspace>& keyspaces) -> std::error_code
{
  if (keyspaces.empty()) {
    return errc::common::invalid_argument;
  }
  for (const auto& ks : keyspaces) {
    if (!utils::query::all_path_components_valid({ ks.bucket, ks.scope, ks.collection })) {
      return errc::common::invalid_argument;
    }
  }
  return {};
}

auto
encode(const one_shot_request& request,
       const std::string& client_context_id,
       std::chrono::milliseconds timeout) -> encoded
{
  if (validate(request.keyspaces) || validate(request.model)) {
    return fail();
  }
  auto [ec, body] = query_body(request.controls);
  // A one-shot statement must not modify data, so readonly is set after the raw options, which
  // then cannot clear it.
  body["readonly"] = true;
  tao::json::value with = tao::json::empty_object;
  with["keyspaces"] = keyspaces_json(request.keyspaces);
  if (request.use_knowledge) {
    with["knowledge"] = request.use_knowledge.value();
  }
  add_prompt_options(with, request.hint, request.execute, request.output_kind);
  add_model_parameters(body, request.model);
  add_common_fields(
    body, "USING AI" + with_clause(with, true) + " " + request.prompt, client_context_id, timeout);
  return finish(ec, body);
}

auto
encode(const begin_chat_request& request,
       const std::string& client_context_id,
       std::chrono::milliseconds timeout) -> encoded
{
  if (validate(request.keyspaces)) {
    return fail();
  }
  auto [ec, body] = lifecycle_body();
  tao::json::value with = tao::json::empty_object;
  with["keyspaces"] = keyspaces_json(request.keyspaces);
  if (request.use_knowledge) {
    with["knowledge"] = request.use_knowledge.value();
  }
  if (request.inactivity_timeout) {
    const auto ms = request.inactivity_timeout.value().count();
    with["timeout"] = (ms / 1000) + (ms % 1000 > 0 ? 1 : 0);
  }
  add_common_fields(body, "BEGIN CHAT" + with_clause(with, false), client_context_id, timeout);
  return finish(ec, body);
}

auto
encode(const ask_request& request,
       const std::string& client_context_id,
       std::chrono::milliseconds timeout) -> encoded
{
  if (validate(request.model)) {
    return fail();
  }
  auto [ec, body] = query_body(request.controls);
  tao::json::value with = tao::json::empty_object;
  add_prompt_options(with, request.hint, request.execute, request.output_kind);
  add_model_parameters(body, request.model);
  body["natural_chatid"] = request.handle.chat_id;
  add_common_fields(
    body, "USING AI" + with_clause(with, true) + " " + request.prompt, client_context_id, timeout);
  return finish(ec, body);
}

auto
encode(const pause_request& request,
       const std::string& client_context_id,
       std::chrono::milliseconds timeout) -> encoded
{
  if (validate(request.model)) {
    return fail();
  }
  auto [ec, body] = lifecycle_body();
  tao::json::value with = tao::json::empty_object;
  if (request.summarize) {
    with["summarize"] = request.summarize.value();
  }
  if (request.summarize.value_or(true)) {
    add_model_parameters(body, request.model);
  }
  body["natural_chatid"] = request.handle.chat_id;
  add_common_fields(body, "PAUSE CHAT" + with_clause(with, false), client_context_id, timeout);
  return finish(ec, body);
}

auto
encode(const resume_request& request,
       const std::string& client_context_id,
       std::chrono::milliseconds timeout) -> encoded
{
  auto [ec, body] = lifecycle_body();
  body["natural_chatid"] = request.handle.chat_id;
  add_common_fields(body, "RESUME CHAT", client_context_id, timeout);
  return finish(ec, body);
}

auto
encode(const end_request& request,
       const std::string& client_context_id,
       std::chrono::milliseconds timeout) -> encoded
{
  auto [ec, body] = lifecycle_body();
  body["natural_chatid"] = request.handle.chat_id;
  add_common_fields(body, "END CHAT", client_context_id, timeout);
  return finish(ec, body);
}
} // namespace couchbase::core::conversational_query
