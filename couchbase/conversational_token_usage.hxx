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

#include <cstdint>
#include <optional>

namespace couchbase
{
/**
 * Model token counters reported by the Query service. A counter the service did not report is
 * empty.
 *
 * @since 1.6.0
 * @committed
 */
class conversational_token_usage
{
public:
  /**
   * @since 1.6.0
   * @internal
   */
  conversational_token_usage() = default;

  /**
   * @since 1.6.0
   * @internal
   */
  conversational_token_usage(std::optional<std::uint64_t> prompt_tokens,
                             std::optional<std::uint64_t> completion_tokens,
                             std::optional<std::uint64_t> total_tokens)
    : prompt_tokens_{ prompt_tokens }
    , completion_tokens_{ completion_tokens }
    , total_tokens_{ total_tokens }
  {
  }

  /**
   * @return tokens in the prompts sent to the model
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto prompt_tokens() const -> std::optional<std::uint64_t>
  {
    return prompt_tokens_;
  }

  /**
   * @return tokens in the model's completions
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto completion_tokens() const -> std::optional<std::uint64_t>
  {
    return completion_tokens_;
  }

  /**
   * @return prompt and completion tokens together
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto total_tokens() const -> std::optional<std::uint64_t>
  {
    return total_tokens_;
  }

private:
  std::optional<std::uint64_t> prompt_tokens_{};
  std::optional<std::uint64_t> completion_tokens_{};
  std::optional<std::uint64_t> total_tokens_{};
};
} // namespace couchbase
