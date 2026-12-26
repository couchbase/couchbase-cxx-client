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

#include "framework/test_registry.hxx"

#if ((defined(_MSVC_LANG) && _MSVC_LANG >= 202002L) || __cplusplus >= 202002L) &&                  \
  defined(__has_include)
#if __has_include(<format>)
#include <format>
#endif
#endif

#include <spdlog/fmt/fmt.h>

// Public formatter specializations must be included after the fmt header.
#include <couchbase/fmt/analytics_scan_consistency.hxx>
#include <couchbase/fmt/analytics_status.hxx>
#include <couchbase/fmt/cas.hxx>
#include <couchbase/fmt/durability_level.hxx>
#include <couchbase/fmt/error.hxx>
#include <couchbase/fmt/error_context.hxx>
#include <couchbase/fmt/mutation_token.hxx>
#include <couchbase/fmt/persist_to.hxx>
#include <couchbase/fmt/query_profile.hxx>
#include <couchbase/fmt/query_scan_consistency.hxx>
#include <couchbase/fmt/query_status.hxx>
#include <couchbase/fmt/replicate_to.hxx>
#include <couchbase/fmt/retry_reason.hxx>
#include <couchbase/fmt/search_scan_consistency.hxx>
#include <couchbase/fmt/tls_verify_mode.hxx>
#include <couchbase/fmt/transaction_keyspace.hxx>

#include "core/impl/internal_error_context.hxx"
#include "core/transactions/transaction_get_result.hxx"

#include <tao/json/value.hpp>

#include <optional>
#include <string>

namespace couchbase::test
{
namespace
{
void
public_fmt_headers_format_with_std_format_visible([[maybe_unused]] context& ctx)
{
  assert_eq(fmt::format("{}", couchbase::analytics_scan_consistency::request_plus),
            std::string{ "request_plus" },
            "analytics_scan_consistency formatter");
  assert_eq(fmt::format("{}", couchbase::analytics_status::success),
            std::string{ "success" },
            "analytics_status formatter");
  assert_eq(
    fmt::format("{}", couchbase::cas{ 42 }), std::string{ "000000000000002a" }, "cas formatter");
  assert_eq(fmt::format("{}", couchbase::durability_level::majority),
            std::string{ "majority" },
            "durability_level formatter");
  assert_eq(fmt::format("{}", couchbase::mutation_token{ 1, 2, 3, "b" }),
            std::string{ "b:3:1:2" },
            "mutation_token formatter");
  assert_eq(
    fmt::format("{}", couchbase::persist_to::one), std::string{ "one" }, "persist_to formatter");
  assert_eq(fmt::format("{}", couchbase::query_profile::timings),
            std::string{ "timings" },
            "query_profile formatter");
  assert_eq(fmt::format("{}", couchbase::query_scan_consistency::request_plus),
            std::string{ "request_plus" },
            "query_scan_consistency formatter");
  assert_eq(fmt::format("{}", couchbase::query_status::success),
            std::string{ "success" },
            "query_status formatter");
  assert_eq(fmt::format("{}", couchbase::replicate_to::one),
            std::string{ "one" },
            "replicate_to formatter");
  assert_eq(fmt::format("{}", couchbase::retry_reason::unknown),
            std::string{ "unknown" },
            "retry_reason formatter");
  assert_eq(fmt::format("{}", couchbase::search_scan_consistency::not_bounded),
            std::string{ "not_bounded" },
            "search_scan_consistency formatter");
  assert_eq(fmt::format("{}", couchbase::tls_verify_mode::peer),
            std::string{ "peer" },
            "tls_verify_mode formatter");
  assert_eq(fmt::format("{}", couchbase::transactions::transaction_keyspace{ "b", "s", "c" }),
            std::string{ "transaction_keyspace:{ bucket: b, scope: s, collection: c }" },
            "transaction_keyspace formatter");
}

void
error_context_and_error_formatters_preserve_json_braces([[maybe_unused]] context& ctx)
{
  const auto err_ctx = couchbase::internal_error_context::build_error_context(
    tao::json::value{ { "ec", 1 }, { "msg", "braces {in} json" } });
  const auto rendered = fmt::format("{}", err_ctx);
  assert_eq(rendered, err_ctx.to_json(), "error_context formatter emits JSON verbatim");
  assert_true(rendered.find('{') != std::string::npos, "error_context JSON contains braces");

  const couchbase::error err{ couchbase::errc::common::request_canceled, "stopped", err_ctx };
  const auto rendered_err = fmt::format("{}", err);
  assert_true(rendered_err.find(err_ctx.to_json()) != std::string::npos,
              "error formatter includes error_context JSON");
}

void
transaction_get_result_formatter_includes_links([[maybe_unused]] context& ctx)
{
  const couchbase::core::document_id id{ "bucket", "scope", "collection", "key" };
  couchbase::core::transactions::transaction_links links{
    "atr_id", "atr_b",      "atr_s",      "atr_c",      "txn_1",      "att_1",
    "op_1",   std::nullopt, std::nullopt, std::nullopt, std::nullopt, std::nullopt,
    "crc_1",  std::nullopt, std::nullopt, false
  };
  const couchbase::core::transactions::transaction_get_result res{
    id, {}, 42U, std::move(links), std::nullopt
  };
  const auto rendered = fmt::format("{}", res);
  assert_true(rendered.find("links: transaction_links:{") != std::string::npos,
              "transaction_get_result formatter includes transaction_links");
  assert_true(rendered.find("txn_id: txn_1") != std::string::npos,
              "transaction_get_result formatter renders staged txn_id");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(public_fmt_headers_format_with_std_format_visible), {}, timeout::instant },
      { CASE(error_context_and_error_formatters_preserve_json_braces), {}, timeout::instant },
      { CASE(transaction_get_result_formatter_includes_links), {}, timeout::instant },
    },
  };
}

} // namespace couchbase::test
