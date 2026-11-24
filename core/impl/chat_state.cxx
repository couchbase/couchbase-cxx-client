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

#include "chat_state.hxx"

#include <couchbase/error_codes.hxx>

namespace couchbase::core::impl
{
chat_state::chat_state(conversational_query::chat_handle handle,
                       conversational_query::model_inputs model)
  : handle_{ std::move(handle) }
  , model_{ std::move(model) }
{
}

auto
chat_state::snapshot() const
  -> std::pair<std::error_code,
               std::pair<conversational_query::chat_handle, conversational_query::model_inputs>>
{
  const std::scoped_lock lock{ mutex_ };
  if (closed_) {
    return { errc::common::invalid_argument, {} };
  }
  return { {}, { handle_, model_ } };
}

namespace
{
auto
same(const conversational_query::chat_handle& a, const conversational_query::chat_handle& b) -> bool
{
  return a.chat_id == b.chat_id && a.owner == b.owner;
}
} // namespace

void
chat_state::apply(const conversational_query::chat_handle& expected,
                  const conversational_query::chat_handle& next)
{
  const std::scoped_lock lock{ mutex_ };
  if (!same(next, expected)) {
    handle_ = next;
  }
}

void
chat_state::close()
{
  const std::scoped_lock lock{ mutex_ };
  closed_ = true;
}
} // namespace couchbase::core::impl
