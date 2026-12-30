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

#include <optional>

namespace couchbase
{
/**
 * Options for conversational_query_chat#pause().
 *
 * retry_strategy() overrides the cluster default retry strategy for retryable pre-header transport
 * and preamble errors on the pinned Query node.
 *
 * @since 1.6.0
 * @committed
 */
struct conversational_pause_options : public common_options<conversational_pause_options> {
  /**
   * Immutable value of the options.
   *
   * @since 1.6.0
   * @internal
   */
  struct built : public common_options<conversational_pause_options>::built {
    std::optional<bool> summarize;
  };

  /**
   * @since 1.6.0
   * @internal
   */
  [[nodiscard]] auto build() const -> built
  {
    return { build_common_options(), summarize_ };
  }

  /**
   * Whether the Query service asks the model to summarise the chat before pausing it. The service
   * default applies when unset. With `false`, the request carries no model parameters and the
   * service makes no model call.
   *
   * @since 1.6.0
   * @committed
   */
  auto summarize(bool summarize) -> conversational_pause_options&
  {
    summarize_ = summarize;
    return self();
  }

private:
  std::optional<bool> summarize_{};
};
} // namespace couchbase
