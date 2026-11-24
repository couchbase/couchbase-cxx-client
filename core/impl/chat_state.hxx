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

#include "core/conversational_query/types.hxx"

#include <mutex>
#include <system_error>
#include <utility>

namespace couchbase::core::impl
{
/**
 * The state copies of a public chat share: the handle, the model inputs captured when the chat was
 * created, and whether a successful end closed it. A request copies the handle under the lock, and
 * its completion writes the next handle under the lock as apply() describes; between concurrent
 * completions that change the handle, the last write wins.
 */
class chat_state
{
public:
  chat_state(conversational_query::chat_handle handle, conversational_query::model_inputs model);

  /** The handle and model inputs, or `invalid_argument` once closed. */
  [[nodiscard]] auto snapshot() const
    -> std::pair<std::error_code,
                 std::pair<conversational_query::chat_handle, conversational_query::model_inputs>>;

  /**
   * Stores `next` when it differs from `expected`, the handle the request started from. A
   * completion that left the handle unchanged, such as a failed operation, writes nothing, so it
   * cannot restore a handle that a concurrent operation has replaced.
   */
  void apply(const conversational_query::chat_handle& expected,
             const conversational_query::chat_handle& next);

  void close();

private:
  mutable std::mutex mutex_{};
  conversational_query::chat_handle handle_;
  conversational_query::model_inputs model_;
  bool closed_{ false };
};
} // namespace couchbase::core::impl
