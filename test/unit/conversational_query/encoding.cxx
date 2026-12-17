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

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "core/conversational_query/encoding.hxx"
#include "core/conversational_query/types_fmt.hxx"
#include "core/operations/document_query.hxx"
#include "core/utils/json.hxx"

#include <couchbase/error_codes.hxx>

#include <spdlog/fmt/bundled/format.h>
#include <tao/json/value.hpp>

#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
namespace cq = couchbase::core::conversational_query;
namespace json = couchbase::core::utils::json;
using couchbase::core::json_string;
using std::chrono_literals::operator""ms;
using std::chrono_literals::operator""s;

const std::string ccid{ "ccid-1" };

auto
parse_json(std::string_view text) -> tao::json::value
{
  return json::parse(text);
}

auto
body_of(const std::pair<std::error_code, std::string>& encoded) -> tao::json::value
{
  assert_success(encoded.first, "the request encodes");
  return parse_json(encoded.second);
}

auto
statement_of(const tao::json::value& body) -> std::string
{
  return body.at("statement").get_string();
}

// Splits `<lead>{...}<rest>` into the parsed WITH object and the text after it. The object's end is
// found by balancing braces outside string literals, so the remainder can hold anything.
struct with_split {
  tao::json::value with;
  std::string rest;
};

auto
split_with(const std::string& statement, const std::string& lead) -> with_split
{
  assert_true(statement.rfind(lead, 0) == 0, "statement starts with " + lead + ": " + statement);
  const auto begin = lead.size();
  std::size_t depth = 0;
  bool in_string = false;
  for (std::size_t i = begin; i < statement.size(); ++i) {
    const char c = statement[i];
    if (in_string) {
      if (c == '\\') {
        ++i;
      } else if (c == '"') {
        in_string = false;
      }
    } else if (c == '"') {
      in_string = true;
    } else if (c == '{') {
      ++depth;
    } else if (c == '}' && --depth == 0) {
      return { parse_json(statement.substr(begin, i + 1 - begin)), statement.substr(i + 1) };
    }
  }
  throw std::runtime_error("no complete WITH object in: " + statement);
}

auto
hotel() -> std::vector<cq::keyspace>
{
  return { cq::keyspace{ "travel-sample", "inventory", "hotel" } };
}

auto
capella() -> cq::model_inputs
{
  cq::model_inputs inputs;
  inputs.credential = cq::capella_credential{ "e@x", "pw", "org" };
  return inputs;
}

auto
has_key(const tao::json::value& object, const std::string& key) -> bool
{
  return object.find(key) != nullptr;
}

void
one_shot_statement_and_with_fields([[maybe_unused]] context& ctx)
{
  cq::one_shot_request request;
  request.prompt = "Find hotels in Paris";
  request.keyspaces = hotel();
  request.execute = false;
  request.output_kind = cq::output::sqlpp;
  auto body = body_of(cq::encode(request, ccid, 30s));

  auto [with, rest] = split_with(statement_of(body), "USING AI WITH ");
  assert_eq(rest, std::string{ " Find hotels in Paris" }, "the prompt follows the WITH object");
  assert_eq(with.at("keyspaces").get_array().size(), std::size_t{ 1 }, "one keyspace");
  assert_eq(with.at("keyspaces").get_array().front().get_string(),
            std::string{ "`travel-sample`.`inventory`.`hotel`" },
            "the keyspace path");
  assert_false(with.at("execute").get_boolean(), "execute");
  assert_eq(with.at("output").get_string(), std::string{ "SQL" }, "output");
  assert_eq(with.get_object().size(), std::size_t{ 3 }, "no other WITH fields");
}

void
output_kinds_map_to_server_names([[maybe_unused]] context& ctx)
{
  const std::vector<std::pair<cq::output, std::string>> expected{
    { cq::output::sqlpp, "SQL" },
    { cq::output::fts_sqlpp, "FTSSQL" },
    { cq::output::js_udf, "JSUDF" },
  };
  for (const auto& [kind, name] : expected) {
    cq::ask_request request;
    request.handle.chat_id = "c";
    request.prompt = "p";
    request.output_kind = kind;
    auto with =
      split_with(statement_of(body_of(cq::encode(request, ccid, 30s))), "USING AI WITH ").with;
    assert_eq(with.at("output").get_string(), name, "output name");
  }
}

void
using_ai_without_options_sends_empty_with([[maybe_unused]] context& ctx)
{
  cq::ask_request request;
  request.handle.chat_id = "c";
  request.prompt = "hello";
  auto body = body_of(cq::encode(request, ccid, 30s));
  assert_eq(statement_of(body), std::string{ "USING AI WITH {} hello" }, "empty WITH is kept");
}

void
prompt_starting_with_brace_follows_the_with_object([[maybe_unused]] context& ctx)
{
  cq::ask_request request;
  request.handle.chat_id = "c";
  request.prompt = R"({"a":1} WITH {x})";
  request.hint = "h";
  auto body = body_of(cq::encode(request, ccid, 30s));
  auto [with, rest] = split_with(statement_of(body), "USING AI WITH ");
  assert_eq(with.at("hint").get_string(), std::string{ "h" }, "the WITH object is the first one");
  assert_eq(with.get_object().size(), std::size_t{ 1 }, "the prompt adds no WITH field");
  assert_eq(rest, std::string{ R"( {"a":1} WITH {x})" }, "the prompt is verbatim");
}

void
keyspace_components_preserve_special_characters_verbatim([[maybe_unused]] context& ctx)
{
  cq::begin_chat_request request;
  request.keyspaces = { cq::keyspace{ R"(b\k)", "s-1", "c.d" } };
  auto body = body_of(cq::encode(request, ccid, 30s));
  auto with = split_with(statement_of(body), "BEGIN CHAT WITH ").with;
  assert_eq(with.at("keyspaces").get_array().front().get_string(),
            std::string{ R"(`b\k`.`s-1`.`c.d`)" },
            "each component is quoted verbatim with no backslash escaping and no namespace prefix");
}

void
keyspace_names_with_backticks_are_rejected([[maybe_unused]] context& ctx)
{
  const std::vector<std::vector<cq::keyspace>> cases{
    { cq::keyspace{ "b`k", "s", "c" } },
    { cq::keyspace{ "b", "s`1", "c" } },
    { cq::keyspace{ "b", "s", "c`1" } },
    { cq::keyspace{ "`travel-sample`", "inventory", "hotel" } },
    { cq::keyspace{ "`", "s", "c" } },
    { cq::keyspace{ "travel-sample", "inventory", "hotel" }, cq::keyspace{ "b", "s`2", "c" } },
  };
  for (const auto& keyspaces : cases) {
    assert_error(cq::validate(keyspaces), couchbase::errc::common::invalid_argument, "validate");

    cq::one_shot_request one_shot;
    one_shot.prompt = "p";
    one_shot.keyspaces = keyspaces;
    assert_error(
      cq::encode(one_shot, ccid, 30s).first, couchbase::errc::common::invalid_argument, "one-shot");

    cq::begin_chat_request begin;
    begin.keyspaces = keyspaces;
    assert_error(
      cq::encode(begin, ccid, 30s).first, couchbase::errc::common::invalid_argument, "begin");
  }
}

void
keyspace_with_empty_component_is_rejected([[maybe_unused]] context& ctx)
{
  const std::vector<cq::keyspace> cases{
    cq::keyspace{ "", "s", "c" },
    cq::keyspace{ "b", "", "c" },
    cq::keyspace{ "b", "s", "" },
  };
  for (const auto& ks : cases) {
    assert_error(cq::validate({ ks }), couchbase::errc::common::invalid_argument, "validate");

    cq::one_shot_request one_shot;
    one_shot.prompt = "p";
    one_shot.keyspaces = { ks };
    assert_error(
      cq::encode(one_shot, ccid, 30s).first, couchbase::errc::common::invalid_argument, "one-shot");

    cq::begin_chat_request begin;
    begin.keyspaces = { ks };
    assert_error(
      cq::encode(begin, ccid, 30s).first, couchbase::errc::common::invalid_argument, "begin");
  }
}

void
dotted_bucket_name_stays_one_quoted_name([[maybe_unused]] context& ctx)
{
  cq::begin_chat_request request;
  request.keyspaces = { cq::keyspace{ "tenant.eu", "inventory", "hotel" } };
  auto body = body_of(cq::encode(request, ccid, 30s));
  auto with = split_with(statement_of(body), "BEGIN CHAT WITH ").with;
  assert_eq(with.at("keyspaces").get_array().front().get_string(),
            std::string{ "`tenant.eu`.`inventory`.`hotel`" },
            "the dot in the bucket name is inside its quotes");
}

void
begin_chat_sends_keyspaces_knowledge_and_rounded_timeout([[maybe_unused]] context& ctx)
{
  cq::begin_chat_request request;
  request.keyspaces = hotel();
  request.inactivity_timeout = 3600001ms;
  request.use_knowledge = true;
  auto body = body_of(cq::encode(request, ccid, 30s));
  auto with = split_with(statement_of(body), "BEGIN CHAT WITH ").with;
  assert_eq(with.at("timeout").get_unsigned(), std::uint64_t{ 3601 }, "seconds, rounded up");
  assert_true(with.at("knowledge").get_boolean(), "knowledge");
  assert_eq(with.at("keyspaces").get_array().size(), std::size_t{ 1 }, "keyspaces");
  assert_false(has_key(body, "natural_chatid"), "BEGIN has no chat id");
  for (const auto* key :
       { "natural_config", "natural_cred", "natural_orgid", "natural_vendor", "natural_model" }) {
    assert_false(has_key(body, key), std::string{ "BEGIN sends no model parameter " } + key);
  }

  request.inactivity_timeout = 3600000ms;
  with = split_with(statement_of(body_of(cq::encode(request, ccid, 30s))), "BEGIN CHAT WITH ").with;
  assert_eq(with.at("timeout").get_unsigned(), std::uint64_t{ 3600 }, "exact seconds are kept");

  request.inactivity_timeout = std::chrono::milliseconds::max();
  with = split_with(statement_of(body_of(cq::encode(request, ccid, 30s))), "BEGIN CHAT WITH ").with;
  assert_eq(with.at("timeout").get_unsigned(),
            std::uint64_t{ 9'223'372'036'854'776 },
            "the largest timeout rounds up without overflow");
}

void
pause_with_summarize_false_omits_model_inputs([[maybe_unused]] context& ctx)
{
  cq::pause_request request;
  request.handle.chat_id = "c";
  request.model = capella();
  request.summarize = false;
  auto body = body_of(cq::encode(request, ccid, 30s));
  assert_eq(statement_of(body), std::string{ R"(PAUSE CHAT WITH {"summarize":false})" }, "stmt");
  for (const auto* key : { "natural_config", "natural_cred", "natural_orgid" }) {
    assert_false(has_key(body, key), std::string{ "no model parameter " } + key);
  }
}

void
direct_path_pause_with_summarize_false_omits_natural_config([[maybe_unused]] context& ctx)
{
  cq::pause_request request;
  request.handle.chat_id = "c";
  cq::model_inputs inputs;
  inputs.model = cq::model_options{};
  inputs.model->provider = "slm";
  inputs.model->name = "m";
  inputs.credential = cq::api_key_credential{ "k" };
  request.model = inputs;
  request.summarize = false;
  auto body = body_of(cq::encode(request, ccid, 30s));
  assert_false(has_key(body, "natural_config"), "no natural_config without a summary");

  request.summarize = true;
  body = body_of(cq::encode(request, ccid, 30s));
  assert_true(has_key(body, "natural_config"), "summarize=true sends natural_config");
}

void
pause_without_summarize_has_no_with_and_sends_model_inputs([[maybe_unused]] context& ctx)
{
  cq::pause_request request;
  request.handle.chat_id = "c";
  request.model = capella();
  auto body = body_of(cq::encode(request, ccid, 30s));
  assert_eq(statement_of(body), std::string{ "PAUSE CHAT" }, "no WITH");
  assert_eq(body.at("natural_cred").get_string(), std::string{ "e@x:pw" }, "model inputs sent");

  request.summarize = true;
  body = body_of(cq::encode(request, ccid, 30s));
  assert_eq(statement_of(body), std::string{ R"(PAUSE CHAT WITH {"summarize":true})" }, "stmt");
  assert_true(has_key(body, "natural_cred"), "summarize=true keeps the model inputs");
}

void
resume_and_end_statements([[maybe_unused]] context& ctx)
{
  cq::resume_request resume;
  resume.handle.chat_id = "chat-7";
  auto body = body_of(cq::encode(resume, ccid, 30s));
  assert_eq(statement_of(body), std::string{ "RESUME CHAT" }, "resume");
  assert_eq(body.at("natural_chatid").get_string(), std::string{ "chat-7" }, "resume chat id");

  cq::end_request end;
  end.handle.chat_id = "chat-7";
  body = body_of(cq::encode(end, ccid, 30s));
  assert_eq(statement_of(body), std::string{ "END CHAT" }, "end");
  assert_eq(body.at("natural_chatid").get_string(), std::string{ "chat-7" }, "end chat id");
}

void
every_chat_operation_but_begin_sends_natural_chatid([[maybe_unused]] context& ctx)
{
  cq::chat_handle handle{ "chat-9", "node" };
  cq::ask_request ask;
  ask.handle = handle;
  ask.prompt = "p";
  cq::pause_request pause;
  pause.handle = handle;
  cq::resume_request resume;
  resume.handle = handle;
  cq::end_request end;
  end.handle = handle;
  cq::begin_chat_request begin;
  begin.keyspaces = hotel();
  cq::one_shot_request one_shot;
  one_shot.prompt = "p";
  one_shot.keyspaces = hotel();

  for (const auto& body : { body_of(cq::encode(ask, ccid, 30s)),
                            body_of(cq::encode(pause, ccid, 30s)),
                            body_of(cq::encode(resume, ccid, 30s)),
                            body_of(cq::encode(end, ccid, 30s)) }) {
    assert_eq(body.at("natural_chatid").get_string(), std::string{ "chat-9" }, "chat id");
  }
  assert_false(has_key(body_of(cq::encode(begin, ccid, 30s)), "natural_chatid"), "begin");
  assert_false(has_key(body_of(cq::encode(one_shot, ccid, 30s)), "natural_chatid"), "one-shot");
}

void
knowledge_is_sent_on_one_shot_and_begin_only([[maybe_unused]] context& ctx)
{
  cq::one_shot_request one_shot;
  one_shot.prompt = "p";
  one_shot.keyspaces = hotel();
  cq::begin_chat_request begin;
  begin.keyspaces = hotel();
  cq::ask_request ask;
  ask.handle.chat_id = "c";
  ask.prompt = "p";

  auto with_of = [](const auto& request, const char* lead) {
    return split_with(statement_of(body_of(cq::encode(request, ccid, 30s))), lead).with;
  };
  assert_false(has_key(with_of(one_shot, "USING AI WITH "), "knowledge"), "unset one-shot");
  assert_false(has_key(with_of(begin, "BEGIN CHAT WITH "), "knowledge"), "unset begin");

  one_shot.use_knowledge = true;
  begin.use_knowledge = true;
  assert_true(with_of(one_shot, "USING AI WITH ").at("knowledge").get_boolean(), "one-shot");
  assert_true(with_of(begin, "BEGIN CHAT WITH ").at("knowledge").get_boolean(), "begin");
  assert_false(has_key(with_of(ask, "USING AI WITH "), "knowledge"), "ask has no such field");
}

void
capella_credential_maps_to_natural_cred([[maybe_unused]] context& ctx)
{
  cq::ask_request request;
  request.handle.chat_id = "c";
  request.prompt = "p";
  request.model = capella();
  request.model.model = cq::model_options{};
  request.model.model->provider = "openai";
  request.model.model->name = "gpt";
  auto body = body_of(cq::encode(request, ccid, 30s));
  assert_eq(body.at("natural_cred").get_string(), std::string{ "e@x:pw" }, "natural_cred");
  assert_eq(body.at("natural_orgid").get_string(), std::string{ "org" }, "natural_orgid");
  assert_eq(body.at("natural_vendor").get_string(), std::string{ "openai" }, "natural_vendor");
  assert_eq(body.at("natural_model").get_string(), std::string{ "gpt" }, "natural_model");
  assert_false(has_key(body, "natural_config"), "no natural_config on the Capella path");
}

void
capella_path_rejects_direct_only_options([[maybe_unused]] context& ctx)
{
  std::vector<cq::model_options> variants(4);
  variants[0].endpoint = "http://h";
  variants[1].output_token_limit = 1;
  variants[2].moderation = true;
  variants[3].raw["x"] = json_string{ "1" };
  for (const auto& options : variants) {
    auto inputs = capella();
    inputs.model = options;
    assert_error(cq::validate(inputs), couchbase::errc::common::invalid_argument, "validate");

    cq::ask_request request;
    request.handle.chat_id = "c";
    request.prompt = "p";
    request.model = inputs;
    assert_error(
      cq::encode(request, ccid, 30s).first, couchbase::errc::common::invalid_argument, "encode");
  }
}

auto
direct_ask(cq::model_inputs inputs) -> tao::json::value
{
  cq::ask_request request;
  request.handle.chat_id = "c";
  request.prompt = "p";
  request.model = std::move(inputs);
  return body_of(cq::encode(request, ccid, 30s));
}

void
direct_path_builds_natural_config([[maybe_unused]] context& ctx)
{
  cq::model_inputs inputs;
  inputs.model = cq::model_options{};
  inputs.model->provider = "slm";
  inputs.model->name = "m";
  inputs.model->endpoint = "http://h/v1";
  inputs.model->output_token_limit = 5;
  inputs.model->moderation = false;
  inputs.credential = cq::api_key_credential{ "k" };
  auto body = direct_ask(inputs);
  auto expected =
    parse_json(R"({"provider":"slm","model":"m","endpoint":"http://h/v1","output_token_limit":5,)"
               R"("moderation":false,"api_key":"k"})");
  assert_true(body.at("natural_config") == expected, "natural_config members");
  assert_false(has_key(body, "natural_cred"), "no Capella parameters");
  assert_false(has_key(body, "natural_vendor"), "no Capella parameters");
}

void
typed_option_overrides_raw_entry([[maybe_unused]] context& ctx)
{
  cq::model_inputs inputs;
  inputs.model = cq::model_options{};
  inputs.model->name = "m";
  inputs.model->raw["model"] = json_string{ R"("raw")" };
  inputs.model->raw["temperature"] = json_string{ "0.5" };
  auto config = direct_ask(inputs).at("natural_config");
  assert_eq(config.at("model").get_string(), std::string{ "m" }, "typed wins");
  assert_eq(config.at("temperature").get_double(), 0.5, "other raw entries pass through");
}

void
raw_cred_id_or_api_key_is_rejected([[maybe_unused]] context& ctx)
{
  for (const auto* key : { "cred_id", "api_key" }) {
    cq::model_inputs inputs;
    inputs.model = cq::model_options{};
    inputs.model->raw[key] = json_string{ R"("x")" };
    assert_error(cq::validate(inputs), couchbase::errc::common::invalid_argument, key);
  }
}

void
raw_that_is_not_json_is_rejected([[maybe_unused]] context& ctx)
{
  cq::model_inputs inputs;
  inputs.model = cq::model_options{};
  inputs.model->raw["x"] = json_string{ "{not json" };
  assert_error(cq::validate(inputs), couchbase::errc::common::invalid_argument, "bad JSON");
}

void
credential_store_maps_to_cred_id([[maybe_unused]] context& ctx)
{
  cq::model_inputs inputs;
  inputs.credential = cq::credential_store_credential{ "stored" };
  auto body = direct_ask(inputs);
  assert_eq(body.at("natural_config").at("cred_id").get_string(), std::string{ "stored" }, "id");
  assert_false(has_key(body, "natural_cred"), "not the Capella path");
}

void
empty_natural_config_is_omitted([[maybe_unused]] context& ctx)
{
  assert_false(has_key(direct_ask({}), "natural_config"), "no model inputs");
  cq::model_inputs inputs;
  inputs.model = cq::model_options{};
  assert_false(has_key(direct_ask(inputs), "natural_config"), "empty model options");
}

void
query_controls_match_plain_query_encoding([[maybe_unused]] context& ctx)
{
  cq::one_shot_request request;
  request.prompt = "p";
  request.keyspaces = hotel();
  auto& controls = request.controls;
  controls.mutation_state.emplace_back(7, 8, 9, "bucket");
  controls.scan_wait = 250ms;
  controls.use_replica = true;
  controls.profile = couchbase::query_profile::timings;
  controls.metrics = true;
  controls.raw["custom"] = json_string{ R"({"a":[1]})" };

  core::operations::query_request plain{ "x" };
  plain.mutation_state = controls.mutation_state;
  plain.scan_wait = controls.scan_wait;
  plain.use_replica = controls.use_replica;
  plain.profile = controls.profile;
  plain.metrics = controls.metrics;
  plain.raw = controls.raw;
  tao::json::value expected{};
  assert_success(core::operations::encode_query_options(expected, plain), "reference encoding");
  assert_true(expected.get_object().size() >= 4, "the reference carries the controls");

  auto body = body_of(cq::encode(request, ccid, 30s));
  for (const auto& [key, value] : expected.get_object()) {
    assert_true(has_key(body, key), "key present: " + key);
    assert_true(body.at(key) == value, "same value for " + key);
  }
  assert_false(has_key(body, "metrics"), "metrics=true is the server default and is not sent");

  request.controls.metrics = false;
  request.controls.scan_consistency = couchbase::query_scan_consistency::request_plus;
  body = body_of(cq::encode(request, ccid, 30s));
  assert_true(has_key(body, "metrics"), "metrics key present when unset");
  assert_false(body.at("metrics").get_boolean(), "metrics is false when unset");
  assert_eq(body.at("scan_consistency").get_string(), std::string{ "request_plus" }, "scan");
}

void
body_is_always_adhoc([[maybe_unused]] context& ctx)
{
  cq::one_shot_request one_shot;
  one_shot.prompt = "p";
  one_shot.keyspaces = hotel();
  cq::ask_request ask;
  ask.handle.chat_id = "c";
  ask.prompt = "p";
  cq::pause_request pause;
  pause.handle.chat_id = "c";
  for (const auto& body : { body_of(cq::encode(one_shot, ccid, 30s)),
                            body_of(cq::encode(ask, ccid, 30s)),
                            body_of(cq::encode(pause, ccid, 30s)) }) {
    assert_true(has_key(body, "statement"), "adhoc statement");
    for (const auto& [key, value] : body.get_object()) {
      assert_true(key != "prepared" && key != "args" && key != "preserve_expiry" &&
                    key.rfind('$', 0) != 0,
                  "unexpected key " + key);
    }
  }
}

void
control_fields_are_set_by_the_operation([[maybe_unused]] context& ctx)
{
  cq::resume_request request;
  request.handle.chat_id = "c";
  auto body = body_of(cq::encode(request, "my-id", 30s));
  assert_eq(body.at("client_context_id").get_string(), std::string{ "my-id" }, "id");
  assert_eq(body.at("timeout").get_string(), std::string{ "29500ms" }, "500ms shorter");
  body = body_of(cq::encode(request, "my-id", 5s));
  assert_eq(body.at("timeout").get_string(), std::string{ "5000ms" }, "short deadlines kept");

  cq::ask_request ask;
  ask.handle.chat_id = "c";
  ask.prompt = "p";
  ask.controls.raw["statement"] = json_string{ R"("SELECT 1")" };
  ask.controls.raw["natural_chatid"] = json_string{ R"("other")" };
  body = body_of(cq::encode(ask, "my-id", 30s));
  assert_eq(statement_of(body), std::string{ "USING AI WITH {} p" }, "raw cannot set statement");
  assert_eq(body.at("natural_chatid").get_string(), std::string{ "c" }, "or the chat id");
}

void
one_shot_operation_fields_win_over_controls_raw([[maybe_unused]] context& ctx)
{
  cq::one_shot_request request;
  request.prompt = "p";
  request.keyspaces = hotel();
  request.model = capella();
  request.controls.raw["statement"] = json_string{ R"("SELECT 1")" };
  request.controls.raw["natural_cred"] = json_string{ R"("raw:cred")" };
  request.controls.raw["custom"] = json_string{ "7" };
  auto body = body_of(cq::encode(request, "my-id", 30s));
  assert_true(statement_of(body).rfind("USING AI WITH ", 0) == 0, "raw cannot set statement");
  assert_eq(body.at("natural_cred").get_string(), std::string{ "e@x:pw" }, "or a model parameter");
  assert_eq(body.at("client_context_id").get_string(), std::string{ "my-id" }, "or the id");
  assert_eq(body.at("custom").get_unsigned(), std::uint64_t{ 7 }, "other raw entries pass");
}

void
only_one_shot_is_readonly([[maybe_unused]] context& ctx)
{
  cq::one_shot_request one_shot;
  one_shot.prompt = "p";
  one_shot.keyspaces = hotel();
  one_shot.controls.raw["readonly"] = json_string{ "false" };
  auto body = body_of(cq::encode(one_shot, ccid, 30s));
  assert_true(has_key(body, "readonly") && body.at("readonly").get_boolean(),
              "one-shot is readonly, also when raw sets it to false");

  cq::begin_chat_request begin;
  begin.keyspaces = hotel();
  cq::ask_request ask;
  ask.handle.chat_id = "c";
  ask.prompt = "p";
  cq::pause_request pause;
  pause.handle.chat_id = "c";
  cq::resume_request resume;
  resume.handle.chat_id = "c";
  cq::end_request end;
  end.handle.chat_id = "c";
  for (const auto& chat_body : { body_of(cq::encode(begin, ccid, 30s)),
                                 body_of(cq::encode(ask, ccid, 30s)),
                                 body_of(cq::encode(pause, ccid, 30s)),
                                 body_of(cq::encode(resume, ccid, 30s)),
                                 body_of(cq::encode(end, ccid, 30s)) }) {
    assert_true(!has_key(chat_body, "readonly"), "chat operations never send readonly");
  }
}

void
fmt_redacts_credentials_and_raw([[maybe_unused]] context& ctx)
{
  const std::vector<cq::model_credential> credentials{
    cq::capella_credential{ "mail@example", "pw-secret", "org-secret" },
    cq::credential_store_credential{ "store-secret" },
    cq::api_key_credential{ "key-secret" },
  };
  for (const auto& credential : credentials) {
    auto text = fmt::format("{}", credential);
    for (const auto* secret : { "pw-secret", "org-secret", "store-secret", "key-secret", "mail" }) {
      assert_true(text.find(secret) == std::string::npos, "credential text leaks " + text);
    }
  }

  cq::model_options options;
  options.provider = "prov";
  options.endpoint = "http://endpoint-secret";
  options.raw["rawkey"] = json_string{ R"("raw-secret")" };
  auto text = fmt::format("{}", options);
  assert_true(text.find("raw-secret") == std::string::npos, "raw value leaks: " + text);
  assert_true(text.find("endpoint-secret") == std::string::npos, "endpoint leaks: " + text);
  assert_true(text.find("prov") != std::string::npos, "the provider is printed: " + text);
}

void
empty_keyspaces_rejected([[maybe_unused]] context& ctx)
{
  cq::one_shot_request one_shot;
  one_shot.prompt = "p";
  assert_error(
    cq::encode(one_shot, ccid, 30s).first, couchbase::errc::common::invalid_argument, "one-shot");
  cq::begin_chat_request begin;
  assert_error(
    cq::encode(begin, ccid, 30s).first, couchbase::errc::common::invalid_argument, "begin");
}
void
prompt_with_sql_comments_is_sent_verbatim([[maybe_unused]] context& ctx)
{
  const std::vector<std::string> prompts{
    "rooms /* not suites */ in Paris",
    "find rooms -- cheapest first\nin Paris",
  };
  for (const auto& prompt : prompts) {
    cq::one_shot_request one_shot;
    one_shot.prompt = prompt;
    one_shot.keyspaces = hotel();
    auto statement = statement_of(body_of(cq::encode(one_shot, ccid, 30s)));
    auto [with, rest] = split_with(statement, "USING AI WITH ");
    assert_eq(rest, " " + prompt, "one-shot prompt is verbatim");

    cq::ask_request ask;
    ask.handle.chat_id = "c";
    ask.prompt = prompt;
    statement = statement_of(body_of(cq::encode(ask, ccid, 30s)));
    assert_eq(statement, "USING AI WITH {} " + prompt, "ask prompt is verbatim");
  }
}

void
short_inactivity_timeout_is_not_rejected_locally([[maybe_unused]] context& ctx)
{
  cq::begin_chat_request request;
  request.keyspaces = hotel();
  request.inactivity_timeout = std::chrono::minutes(59);
  auto encoded = cq::encode(request, ccid, 30s);
  assert_success(encoded.first, "a short inactivity timeout encodes");
  auto with = split_with(statement_of(parse_json(encoded.second)), "BEGIN CHAT WITH ").with;
  assert_eq(with.at("timeout").get_unsigned(), std::uint64_t{ 3540 }, "seconds");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(one_shot_statement_and_with_fields) },
      { CASE(output_kinds_map_to_server_names) },
      { CASE(using_ai_without_options_sends_empty_with) },
      { CASE(prompt_starting_with_brace_follows_the_with_object) },
      { CASE(keyspace_components_preserve_special_characters_verbatim) },
      { CASE(keyspace_names_with_backticks_are_rejected) },
      { CASE(keyspace_with_empty_component_is_rejected) },
      { CASE(dotted_bucket_name_stays_one_quoted_name) },
      { CASE(begin_chat_sends_keyspaces_knowledge_and_rounded_timeout) },
      { CASE(pause_with_summarize_false_omits_model_inputs) },
      { CASE(direct_path_pause_with_summarize_false_omits_natural_config) },
      { CASE(pause_without_summarize_has_no_with_and_sends_model_inputs) },
      { CASE(resume_and_end_statements) },
      { CASE(every_chat_operation_but_begin_sends_natural_chatid) },
      { CASE(knowledge_is_sent_on_one_shot_and_begin_only) },
      { CASE(capella_credential_maps_to_natural_cred) },
      { CASE(capella_path_rejects_direct_only_options) },
      { CASE(direct_path_builds_natural_config) },
      { CASE(typed_option_overrides_raw_entry) },
      { CASE(raw_cred_id_or_api_key_is_rejected) },
      { CASE(raw_that_is_not_json_is_rejected) },
      { CASE(credential_store_maps_to_cred_id) },
      { CASE(empty_natural_config_is_omitted) },
      { CASE(query_controls_match_plain_query_encoding) },
      { CASE(body_is_always_adhoc) },
      { CASE(one_shot_operation_fields_win_over_controls_raw) },
      { CASE(only_one_shot_is_readonly) },
      { CASE(control_fields_are_set_by_the_operation) },
      { CASE(fmt_redacts_credentials_and_raw) },
      { CASE(empty_keyspaces_rejected) },
      { CASE(prompt_with_sql_comments_is_sent_verbatim) },
      { CASE(short_inactivity_timeout_is_not_rejected_locally) },
    },
  };
}
} // namespace couchbase::test
