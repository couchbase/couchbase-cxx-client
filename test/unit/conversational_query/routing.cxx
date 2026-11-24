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

#include "framework/test_registry.hxx"

#include "core/conversational_query/routing.hxx"

namespace couchbase::test
{
namespace
{
namespace cq = couchbase::core::conversational_query;
using cq::chat_operation;
using cq::chat_outcome;
using owner_t = std::optional<std::string>;

const owner_t prev{ "prev" };
const owner_t disp{ "disp" };
const owner_t none{};

void
next_owner_table([[maybe_unused]] context& ctx)
{
  struct row {
    const char* name;
    chat_operation op;
    owner_t previous;
    owner_t dispatched;
    chat_outcome outcome;
    std::uint64_t code;
    owner_t expected;
  };
  const row rows[] = {
    { "begin success", chat_operation::begin, none, disp, chat_outcome::success, 0, disp },
    { "resume success", chat_operation::resume, prev, disp, chat_outcome::success, 0, disp },
    { "resume 19255", chat_operation::resume, prev, disp, chat_outcome::server_error, 19255, disp },
    { "resume unknown dispatched",
      chat_operation::resume,
      prev,
      disp,
      chat_outcome::unknown,
      0,
      disp },
    { "resume unknown not dispatched",
      chat_operation::resume,
      prev,
      none,
      chat_outcome::unknown,
      0,
      prev },
    { "resume to previous 19243",
      chat_operation::resume,
      prev,
      prev,
      chat_outcome::server_error,
      19243,
      none },
    { "resume to another 19243",
      chat_operation::resume,
      prev,
      disp,
      chat_outcome::server_error,
      19243,
      prev },
    { "pause success", chat_operation::pause, prev, prev, chat_outcome::success, 0, none },
    { "pause error", chat_operation::pause, prev, prev, chat_outcome::server_error, 19222, prev },
    { "ask success", chat_operation::ask, prev, prev, chat_outcome::success, 0, prev },
    { "ask error", chat_operation::ask, prev, prev, chat_outcome::server_error, 19243, prev },
    { "ask unknown", chat_operation::ask, prev, prev, chat_outcome::unknown, 0, prev },
    { "end success", chat_operation::end, prev, prev, chat_outcome::success, 0, prev },
    { "begin error", chat_operation::begin, none, disp, chat_outcome::server_error, 19222, none },
  };
  for (const auto& r : rows) {
    auto actual = cq::next_owner(r.op, r.previous, r.dispatched, r.outcome, r.code);
    assert_true(actual == r.expected, r.name);
  }
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(next_owner_table) },
    },
  };
}
} // namespace couchbase::test
