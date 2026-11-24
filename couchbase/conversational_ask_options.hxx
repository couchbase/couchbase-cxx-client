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

#include <couchbase/conversational_query_options.hxx>

namespace couchbase
{
/**
 * Options for conversational_query_chat#ask() and conversational_query_chat#ask_stream(). The model
 * and credential are the chat's, captured by conversational_query#begin_chat() or
 * conversational_query#attach_chat().
 *
 * @since 1.6.0
 * @committed
 */
struct conversational_ask_options
  : public conversational_common_options<conversational_ask_options> {
  /**
   * @since 1.6.0
   * @committed
   */
  conversational_ask_options();

  /**
   * @since 1.6.0
   * @internal
   */
  [[nodiscard]] auto build() const -> built
  {
    return build_conversational_query_common_options();
  }
};

// Defaulted outside the class, so the options are not an aggregate and the base is constructed
// through its friend declaration.
inline conversational_ask_options::conversational_ask_options() = default;
} // namespace couchbase
