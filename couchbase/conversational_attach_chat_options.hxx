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

#include <optional>
#include <utility>

namespace couchbase
{
/**
 * Options for conversational_query#attach_chat(). The attached chat uses the model and credential
 * set here, and nothing from the chat that produced the handle.
 *
 * attach_chat() sends nothing, so the timeout, retry strategy and parent span are unused.
 *
 * @since 1.6.0
 * @committed
 */
struct conversational_attach_chat_options
  : public common_options<conversational_attach_chat_options> {
  /**
   * Immutable value of the options.
   *
   * @since 1.6.0
   * @internal
   */
  struct built : public common_options<conversational_attach_chat_options>::built {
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
    return { build_common_options(), model, credential_ };
  }

  /**
   * The model for the chat's turns and summarising pauses.
   *
   * @since 1.6.0
   * @committed
   */
  auto model(conversational_model_options model) -> conversational_attach_chat_options&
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
  auto credential(conversational_model_credential credential) -> conversational_attach_chat_options&
  {
    credential_ = std::move(credential);
    return self();
  }

private:
  std::optional<conversational_model_options> model_{};
  std::optional<conversational_model_credential> credential_{};
};
} // namespace couchbase
