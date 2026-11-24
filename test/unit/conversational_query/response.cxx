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
#include "utils/test_data.hxx"

#include "core/conversational_query/response.hxx"
#include "core/utils/json.hxx"

namespace couchbase::test
{
namespace
{
namespace cq = couchbase::core::conversational_query;

auto
fields_of_text(const std::string& text) -> cq::response_fields
{
  cq::response_fields fields{};
  cq::read_response_fields(couchbase::core::utils::json::parse(text), fields);
  return fields;
}

// Each fixture is a body captured from a Couchbase Server 8.5 Query service, except
// resume_cache_full.json, which is constructed. A .status file holds the HTTP status of the
// capture; resume_live and resume_other_node were captured before statuses were recorded.
auto
fields_of(const std::string& name) -> cq::response_fields
{
  return fields_of_text(::test::utils::read_test_data("conversational_query/" + name + ".json"));
}

const std::string statement =
  R"(SELECT h.name FROM `travel-sample`.inventory.hotel h WHERE h.city = "Paris" LIMIT 2)";

void
check_tokens(const std::optional<cq::token_usage>& tokens,
             std::uint64_t prompt,
             std::uint64_t completion,
             std::uint64_t total)
{
  assert_true(tokens.has_value(), "token object present");
  assert_eq(tokens->prompt_tokens, std::optional{ prompt });
  assert_eq(tokens->completion_tokens, std::optional{ completion });
  assert_eq(tokens->total_tokens, std::optional{ total });
}

void
executed_response_has_statement_tokens_and_no_chat_id([[maybe_unused]] context& ctx)
{
  for (const auto* name : { "ask_executed", "oneshot_executed" }) {
    auto f = fields_of(name);
    assert_eq(f.generated_statement, std::optional{ statement });
    check_tokens(f.request_tokens, 11, 7, 18);
    assert_true(!f.chat_id.has_value(), "no chat id on an executed response");
  }
  check_tokens(fields_of("ask_executed").chat_tokens, 11, 7, 18);
  assert_true(!fields_of("oneshot_executed").chat_tokens.has_value(),
              "one-shot has no chat tokens");
}

void
non_executed_ask_has_chat_id([[maybe_unused]] context& ctx)
{
  auto f = fields_of("ask_not_executed");
  assert_eq(f.generated_statement, std::optional{ statement });
  assert_eq(f.chat_id, std::optional<std::string>{ "f3b1929d-9511-4b6b-a159-41b24cbb76d7" });
  assert_eq(f.generated_statement_executed, std::optional{ false });
  check_tokens(f.chat_tokens, 22, 14, 36);

  auto one_shot = fields_of("oneshot_not_executed");
  assert_eq(one_shot.generated_statement_executed, std::optional{ false });
  assert_true(!one_shot.chat_id.has_value(), "one-shot has no chat id");
}

void
begin_has_chat_id_only([[maybe_unused]] context& ctx)
{
  auto f = fields_of("begin");
  assert_eq(f.chat_id, std::optional<std::string>{ "95272400-bfbe-433a-9f2b-0e518aa714b5" });
  assert_true(!f.generated_statement.has_value(), "no statement");
  assert_true(!f.request_tokens.has_value(), "no request tokens");
  assert_true(!f.chat_tokens.has_value(), "no chat tokens");
  assert_true(!f.generated_statement_executed.has_value(), "no executed flag");
}

void
lifecycle_chat_tokens_present_when_nonzero([[maybe_unused]] context& ctx)
{
  const auto pause = fields_of("pause");
  check_tokens(pause.chat_tokens, 22, 14, 36);
  check_tokens(pause.request_tokens, 11, 7, 18);
  check_tokens(fields_of("pause_summarize").request_tokens, 11, 7, 18);
  const auto resume = fields_of("resume");
  check_tokens(resume.chat_tokens, 22, 14, 36);
  check_tokens(fields_of("end").chat_tokens, 44, 28, 72);
  assert_true(!resume.request_tokens.has_value(), "resume has no request tokens");
}

void
metrics_true_exposes_processing_time_and_executed([[maybe_unused]] context& ctx)
{
  auto f = fields_of("metrics_true");
  // naturalLanguageProcessingTime of the fixture.
  assert_eq(f.natural_language_processing_time,
            std::optional{ std::chrono::nanoseconds{ 138289854 } });
  assert_eq(f.generated_statement_executed, std::optional{ true });
}

void
metrics_false_omits_metrics_fields([[maybe_unused]] context& ctx)
{
  auto f = fields_of("metrics_false");
  assert_eq(f.generated_statement, std::optional{ statement });
  assert_true(!f.natural_language_processing_time.has_value(), "no processing time");
  assert_true(!f.generated_statement_executed.has_value(), "no executed flag");
}

void
failure_has_no_generated_statement([[maybe_unused]] context& ctx)
{
  for (const auto* name : { "ask_bogus_chat_id",
                            "ask_as_other_user",
                            "resume_live",
                            "resume_other_node",
                            "resume_cache_full" }) {
    auto f = fields_of(name);
    assert_true(!f.generated_statement.has_value(), name);
    assert_true(!f.request_tokens.has_value(), name);
    assert_true(!f.chat_tokens.has_value(), name);
    assert_true(!f.chat_id.has_value(), name);
  }
}

void
token_fields_are_individually_optional([[maybe_unused]] context& ctx)
{
  auto f = fields_of_text(R"({"requestTokens":{"totalTokens":3}})");
  assert_true(f.request_tokens.has_value(), "object present");
  assert_true(!f.request_tokens->prompt_tokens.has_value(), "prompt absent");
  assert_true(!f.request_tokens->completion_tokens.has_value(), "completion absent");
  assert_eq(f.request_tokens->total_tokens, std::optional<std::uint64_t>{ 3 });

  auto negative = fields_of_text(R"({"requestTokens":{"totalTokens":-3}})");
  assert_true(negative.request_tokens.has_value(), "object present");
  assert_true(!negative.request_tokens->total_tokens.has_value(), "negative count ignored");
}

void
malformed_duration_is_ignored([[maybe_unused]] context& ctx)
{
  for (const auto* text : { "bogus", "", "-1s" }) {
    auto f = fields_of_text(std::string{ R"({"metrics":{"naturalLanguageProcessingTime":")" } +
                            text + R"(","generatedStatementExecuted":true}})");
    assert_true(!f.natural_language_processing_time.has_value(), text);
    assert_eq(f.generated_statement_executed, std::optional{ true });
  }
}

void
a_field_already_set_is_kept([[maybe_unused]] context& ctx)
{
  cq::response_fields f{};
  cq::read_response_fields(couchbase::core::utils::json::parse(R"({"chatId":"first"})"), f);
  cq::read_response_fields(
    couchbase::core::utils::json::parse(R"({"chatId":"second","generated_statement":"s"})"), f);
  assert_eq(f.chat_id, std::optional<std::string>{ "first" });
  assert_eq(f.generated_statement, std::optional<std::string>{ "s" });
}

void
fields_of_an_unexpected_type_are_ignored([[maybe_unused]] context& ctx)
{
  auto f = fields_of_text(
    R"({"chatId":1,"generated_statement":[],"requestTokens":"x",)"
    R"("metrics":{"naturalLanguageProcessingTime":5,"generatedStatementExecuted":"y"}})");
  assert_true(!f.chat_id && !f.generated_statement && !f.request_tokens &&
                !f.natural_language_processing_time && !f.generated_statement_executed,
              "nothing read");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(executed_response_has_statement_tokens_and_no_chat_id) },
      { CASE(non_executed_ask_has_chat_id) },
      { CASE(begin_has_chat_id_only) },
      { CASE(lifecycle_chat_tokens_present_when_nonzero) },
      { CASE(metrics_true_exposes_processing_time_and_executed) },
      { CASE(metrics_false_omits_metrics_fields) },
      { CASE(failure_has_no_generated_statement) },
      { CASE(token_fields_are_individually_optional) },
      { CASE(malformed_duration_is_ignored) },
      { CASE(a_field_already_set_is_kept) },
      { CASE(fields_of_an_unexpected_type_are_ignored) },
    },
  };
}
} // namespace couchbase::test
