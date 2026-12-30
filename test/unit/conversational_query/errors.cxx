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

#include "core/conversational_query/errors.hxx"
#include "core/impl/conversational_query.hxx"
#include "core/operations/query_response_parsing.hxx"
#include "core/utils/json.hxx"

#include <couchbase/conversational_ask_options.hxx>
#include <couchbase/conversational_begin_chat_options.hxx>
#include <couchbase/conversational_end_options.hxx>
#include <couchbase/conversational_pause_options.hxx>
#include <couchbase/conversational_query_options.hxx>
#include <couchbase/conversational_resume_options.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/fail_fast_retry_strategy.hxx>
#include <couchbase/retry_reason.hxx>

#include <spdlog/fmt/fmt.h>
#include <tao/json/value.hpp>

#include <string_view>

namespace couchbase::test
{
namespace
{
namespace cq = couchbase::core::conversational_query;
namespace ops = couchbase::core::operations;
using cq::chat_operation;

auto
meta_of(const std::string& errors) -> ops::query_response::query_meta_data
{
  return ops::parse_query_meta(couchbase::core::utils::json::parse(
    std::string_view{ fmt::format(R"({{"status":"errors","errors":[{}]}})", errors) }));
}

auto
err(int code, const std::string& nested = "") -> std::string
{
  return fmt::format(
    R"({{"code":{},"msg":"m"{}}})",
    code,
    nested.empty() ? "" : fmt::format(R"(,"reason":{{"code":{},"message":"r"}})", nested));
}

auto
mapped(const std::string& errors, std::optional<chat_operation> op = chat_operation::ask)
  -> std::error_code
{
  return cq::map_conversational_error(meta_of(errors), op, 200);
}

auto
fallback(const std::string& errors) -> std::error_code
{
  return ops::map_query_error(meta_of(errors), 200);
}

void
error_table([[maybe_unused]] context& ctx)
{
  const auto rate = couchbase::errc::common::rate_limited;
  for (int code : { 19220, 19221, 19240 }) {
    assert_error(mapped(err(code)), rate, std::to_string(code));
  }
  assert_error(mapped(err(19243, "19240")), rate, "19243 nested 19240");
  assert_error(mapped(err(19222)), couchbase::errc::common::feature_not_available, "19222");
  for (auto op : { chat_operation::ask, chat_operation::pause, chat_operation::end }) {
    assert_error(mapped(err(19236), op),
                 couchbase::errc::query::conversational_chat_currently_unavailable,
                 "19236");
  }
  assert_error(mapped(err(19241)), couchbase::errc::common::authentication_failure, "19241");
  assert_error(mapped(err(19243, "19241")), fallback(err(19243, "19241")), "19243 other nested");
  // Catches nl_chat_resume_failed taking the mapping of a nested code other than
  // nl_chat_cache_full.
  assert_error(mapped(err(19243, "19226")), fallback(err(19243, "19226")), "19243 nested 19226");
  assert_error(mapped(R"({"code":19243,"msg":"m","reason":"text"})"),
               fallback(R"({"code":19243,"msg":"m","reason":"text"})"),
               "19243 string reason");
  for (int code : { 19226, 19228, 19246, 19257 }) {
    for (std::optional<chat_operation> op :
         { std::optional<chat_operation>{},
           std::optional<chat_operation>{ chat_operation::begin },
           std::optional<chat_operation>{ chat_operation::ask },
           std::optional<chat_operation>{ chat_operation::pause },
           std::optional<chat_operation>{ chat_operation::resume },
           std::optional<chat_operation>{ chat_operation::end } }) {
      assert_error(mapped(err(code), op),
                   couchbase::errc::common::invalid_argument,
                   std::to_string(code) + " is invalid_argument");
    }
  }
  for (int code : { 19243, 19255 }) {
    assert_error(mapped(err(code)), fallback(err(code)), std::to_string(code));
  }
}

void
chat_unavailable_only_for_ask_pause_end([[maybe_unused]] context& ctx)
{
  for (std::optional<chat_operation> op :
       { std::optional<chat_operation>{},
         std::optional<chat_operation>{ chat_operation::begin },
         std::optional<chat_operation>{ chat_operation::resume } }) {
    assert_error(mapped(err(19236), op), fallback(err(19236)), "19236 falls through");
  }
}

// Catches a Query timeout on a non-idempotent chat operation reported as safe to replay.
void
query_timeout_is_ambiguous_for_chat_operations([[maybe_unused]] context& ctx)
{
  for (auto op : { chat_operation::begin,
                   chat_operation::ask,
                   chat_operation::pause,
                   chat_operation::resume,
                   chat_operation::end }) {
    assert_error(mapped(err(1080), op), couchbase::errc::common::ambiguous_timeout, "1080 on chat");
  }
  assert_error(mapped(err(1080), std::nullopt),
               couchbase::errc::common::unambiguous_timeout,
               "1080 on one-shot query");
}

void
first_error_decides([[maybe_unused]] context& ctx)
{
  assert_error(mapped(err(19222) + "," + err(19236)),
               couchbase::errc::common::feature_not_available,
               "first error");
}

void
success_is_empty([[maybe_unused]] context& ctx)
{
  auto meta = ops::parse_query_meta(couchbase::core::utils::json::parse(R"({"status":"success"})"));
  assert_success(cq::map_conversational_error(meta, chat_operation::ask, 200), "success");
}

void
codes_outside_the_rfc_table_fall_through([[maybe_unused]] context& ctx)
{
  for (int code : { 19227, 19229, 19247, 19258 }) {
    const auto meta = meta_of(err(code));
    for (std::uint32_t http_status : { 400U, 500U }) {
      for (std::optional<chat_operation> op :
           { std::optional<chat_operation>{},
             std::optional<chat_operation>{ chat_operation::ask } }) {
        assert_error(cq::map_conversational_error(meta, op, http_status),
                     ops::map_query_error(meta, http_status),
                     std::to_string(code) + " has no mapping and falls through");
      }
    }
  }
}

void
category_message([[maybe_unused]] context& ctx)
{
  assert_eq(couchbase::errc::make_error_code(
              couchbase::errc::query::conversational_chat_currently_unavailable)
              .message(),
            std::string{ "conversational_chat_currently_unavailable (205)" });
}

void
conversational_retry_classifier_excludes_nl_codes_and_delegates_query_codes(
  [[maybe_unused]] context& ctx)
{
  using couchbase::retry_reason;

  assert_eq(cq::classify_conversational_retry({}, 503, true),
            retry_reason::service_not_available,
            "empty 503 retries");
  assert_eq(cq::classify_conversational_retry({}, 500, true),
            retry_reason::do_not_retry,
            "empty 500 does not retry");

  for (int code :
       { 19220, 19221, 19222, 19226, 19228, 19236, 19240, 19241, 19243, 19246, 19255, 19257 }) {
    const auto meta = meta_of(fmt::format(R"({{"code":{},"msg":"m","retry":true}})", code));
    assert_eq(cq::classify_conversational_retry(meta, 503, false),
              retry_reason::do_not_retry,
              std::to_string(code) + " does not retry even with retry=true");
  }

  {
    const auto meta = meta_of(R"({"code":5000,"msg":"temp","retry":true})");
    assert_eq(cq::classify_conversational_retry(meta, 503, false),
              retry_reason::service_response_code_indicated,
              "generic Query retry=true delegates to Query retry classification");
  }
  {
    const auto meta = meta_of(R"({"code":12016,"msg":"idx","retry":true})");
    assert_eq(cq::classify_conversational_retry(meta, 500, false),
              retry_reason::do_not_retry,
              "Query 12016 exclusion still applies");
  }
  {
    const auto meta = meta_of(R"({"code":4040,"msg":"missing prepared"})");
    assert_eq(cq::classify_conversational_retry(meta, 500, false),
              retry_reason::do_not_retry,
              "4040 does not retry on conversational queries");
  }
  {
    const auto payload = couchbase::core::utils::json::parse(
      R"({"status":"errors","errors":[{"code":5000,"msg":"temp","retry":true},{"code":19220,"msg":"waiters","retry":true}]})");
    const auto meta = couchbase::core::operations::parse_query_meta(payload);
    assert_eq(cq::classify_conversational_retry(meta, 503, false),
              retry_reason::do_not_retry,
              "nl_* exclusion in second error entry blocks retry");
  }
}

void
conversational_builders_forward_retry_strategy([[maybe_unused]] context& ctx)
{
  const auto strat = couchbase::make_fail_fast_retry_strategy();
  const std::vector<couchbase::conversational_keyspace> keyspaces{ { "b", "s", "c" } };
  const cq::chat_handle handle{ "chat-1", "node-1" };

  {
    couchbase::conversational_query_options opts{};
    opts.retry_strategy(strat);
    const auto req = couchbase::core::impl::build_request("prompt", keyspaces, opts.build(), {});
    assert_eq(req.controls.retry_strategy, strat, "one_shot_request forwards retry_strategy");
  }
  {
    couchbase::conversational_begin_chat_options opts{};
    opts.retry_strategy(strat);
    const auto req = couchbase::core::impl::build_request(keyspaces, opts.build(), {});
    assert_eq(req.controls.retry_strategy, strat, "begin_chat_request forwards retry_strategy");
  }
  {
    couchbase::conversational_ask_options opts{};
    opts.retry_strategy(strat);
    const auto req = couchbase::core::impl::build_request(handle, {}, "prompt", opts.build(), {});
    assert_eq(req.controls.retry_strategy, strat, "ask_request forwards retry_strategy");
  }
  {
    couchbase::conversational_pause_options opts{};
    opts.retry_strategy(strat);
    const auto req = couchbase::core::impl::build_request(handle, {}, opts.build(), {});
    assert_eq(req.controls.retry_strategy, strat, "pause_request forwards retry_strategy");
  }
  {
    couchbase::conversational_resume_options opts{};
    opts.retry_strategy(strat);
    const auto req = couchbase::core::impl::build_request(handle, opts.build(), {});
    assert_eq(req.controls.retry_strategy, strat, "resume_request forwards retry_strategy");
  }
  {
    couchbase::conversational_end_options opts{};
    opts.retry_strategy(strat);
    const auto req = couchbase::core::impl::build_request(handle, opts.build(), {});
    assert_eq(req.controls.retry_strategy, strat, "end_request forwards retry_strategy");
  }
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(error_table) },
      { CASE(chat_unavailable_only_for_ask_pause_end) },
      { CASE(query_timeout_is_ambiguous_for_chat_operations) },
      { CASE(first_error_decides) },
      { CASE(success_is_empty) },
      { CASE(codes_outside_the_rfc_table_fall_through) },
      { CASE(category_message) },
      { CASE(conversational_retry_classifier_excludes_nl_codes_and_delegates_query_codes) },
      { CASE(conversational_builders_forward_retry_strategy) },
    },
  };
}
} // namespace couchbase::test
