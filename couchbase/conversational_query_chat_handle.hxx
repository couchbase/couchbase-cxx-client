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

#include <couchbase/error.hxx>

#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace couchbase
{
#ifndef COUCHBASE_CXX_CLIENT_DOXYGEN
namespace core::impl
{
struct chat_handle_access;
} // namespace core::impl
#endif

/**
 * The serialisable identity of a chat: the chat id and the Query node that owns the chat. Save it
 * with to_json() and continue the chat later, from this or another process, with
 * conversational_query#attach_chat().
 *
 * A handle carries no model or credential. The chat attached from it uses the model and
 * credential given to attach_chat().
 *
 * @since 1.6.0
 * @committed
 */
class conversational_query_chat_handle
{
public:
  /**
   * @since 1.6.0
   * @internal
   */
  conversational_query_chat_handle() = default;

  /**
   * Serialises the handle as `{"chatId":...,"owner":...}`, where `owner` is a node UUID or `null`.
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto to_json() const -> std::string;

  /**
   * Parses a handle written by to_json() or by another SDK. Unknown fields are ignored. `chatId`
   * must be a string, and `owner` a string or `null`; anything else is
   * errc::common::invalid_argument.
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] static auto from_json(std::string_view json)
    -> std::pair<error, conversational_query_chat_handle>;

private:
#ifndef COUCHBASE_CXX_CLIENT_DOXYGEN
  friend struct core::impl::chat_handle_access;
#endif

  std::string chat_id_{};
  std::optional<std::string> owner_{};
};
} // namespace couchbase
