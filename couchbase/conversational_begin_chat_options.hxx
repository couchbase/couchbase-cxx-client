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

#include <couchbase/common_options.hxx>
#include <couchbase/conversational_model_credential.hxx>
#include <couchbase/conversational_model_options.hxx>

#include <chrono>
#include <optional>
#include <utility>

namespace couchbase
{
/**
 * Options for conversational_query#begin_chat().
 *
 * The model and credential are not sent with BEGIN CHAT. The chat keeps them for its turns and
 * summarising pauses.
 *
 * retry_strategy() overrides the cluster default retry strategy for retryable pre-header transport
 * and preamble errors when starting the chat.
 *
 * @since 1.6.0
 * @committed
 */
struct conversational_begin_chat_options
  : public common_options<conversational_begin_chat_options> {
  /**
   * Immutable value of the options.
   *
   * @since 1.6.0
   * @internal
   */
  struct built : public common_options<conversational_begin_chat_options>::built {
    std::optional<std::chrono::milliseconds> inactivity_timeout;
    std::optional<bool> use_knowledge;
    std::optional<conversational_model_options::built> model;
    std::optional<conversational_model_credential> credential;
  };

  /**
   * @since 1.6.0
   * @internal
   */
  [[nodiscard]] auto build() const -> built
  {
    std::optional<conversational_model_options::built> model{};
    if (model_) {
      model = model_->build();
    }
    return { build_common_options(), inactivity_timeout_, use_knowledge_, model, credential_ };
  }

  /**
   * How long the chat may stay idle before the Query service ends it. Sent in whole seconds,
   * rounded up.
   *
   * Query's default and minimum are one hour. A lower value fails with
   * errc::common::invalid_argument from the server.
   *
   * @since 1.6.0
   * @committed
   */
  auto inactivity_timeout(std::chrono::milliseconds timeout) -> conversational_begin_chat_options&
  {
    inactivity_timeout_ = timeout;
    return self();
  }

  /**
   * Whether the Query service injects knowledge of the keyspaces into the chat's prompts. Sent as
   * `knowledge` in the `WITH` object.
   *
   * @since 1.6.0
   * @committed
   */
  auto use_knowledge(bool use_knowledge) -> conversational_begin_chat_options&
  {
    use_knowledge_ = use_knowledge;
    return self();
  }

  /**
   * The model for the chat's turns and summarising pauses.
   *
   * @since 1.6.0
   * @committed
   */
  auto model(conversational_model_options model) -> conversational_begin_chat_options&
  {
    model_ = std::move(model);
    return self();
  }

  /**
   * The credential for the chat's turns and summarising pauses.
   *
   * @since 1.6.0
   * @committed
   */
  auto credential(conversational_model_credential credential) -> conversational_begin_chat_options&
  {
    credential_ = std::move(credential);
    return self();
  }

private:
  std::optional<std::chrono::milliseconds> inactivity_timeout_{};
  std::optional<bool> use_knowledge_{};
  std::optional<conversational_model_options> model_{};
  std::optional<conversational_model_credential> credential_{};
};
} // namespace couchbase
