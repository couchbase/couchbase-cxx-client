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

#include <couchbase/codec/encoded_value.hxx>
#include <couchbase/codec/serializer_traits.hxx>

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <utility>

namespace couchbase
{
#ifndef COUCHBASE_CXX_CLIENT_DOXYGEN
namespace codec
{
class tao_json_serializer;
} // namespace codec
#endif

/**
 * The model a conversational query uses. Every setting is optional; an unset one is not sent, and
 * the Query service applies its own default.
 *
 * With a conversational_model_credential::capella() credential, only provider() and name()
 * may be set; any other setting fails the operation with errc::common::invalid_argument before it
 * is sent.
 *
 * @since 1.6.0
 * @committed
 */
class conversational_model_options
{
public:
  /**
   * Immutable value of the options.
   *
   * @since 1.6.0
   * @internal
   */
  struct built {
    std::optional<std::string> provider;
    std::optional<std::string> name;
    std::optional<std::string> endpoint;
    std::optional<std::uint64_t> output_token_limit;
    std::optional<bool> moderation;
    std::map<std::string, codec::binary, std::less<>> raw;
  };

  /**
   * @since 1.6.0
   * @internal
   */
  [[nodiscard]] auto build() const -> built
  {
    return { provider_, name_, endpoint_, output_token_limit_, moderation_, raw_ };
  }

  /**
   * The model provider, for example `openai`.
   *
   * @since 1.6.0
   * @committed
   */
  auto provider(std::string provider) -> conversational_model_options&
  {
    provider_ = std::move(provider);
    return *this;
  }

  /**
   * The model name within the provider.
   *
   * @since 1.6.0
   * @committed
   */
  auto name(std::string name) -> conversational_model_options&
  {
    name_ = std::move(name);
    return *this;
  }

  /**
   * The URL of the model endpoint. Not accepted on the Capella path.
   *
   * @since 1.6.0
   * @committed
   */
  auto endpoint(std::string endpoint) -> conversational_model_options&
  {
    endpoint_ = std::move(endpoint);
    return *this;
  }

  /**
   * The maximum number of tokens in a model completion. Not accepted on the Capella path.
   *
   * @since 1.6.0
   * @committed
   */
  auto output_token_limit(std::uint64_t limit) -> conversational_model_options&
  {
    output_token_limit_ = limit;
    return *this;
  }

  /**
   * Whether the provider moderates prompts. Not accepted on the Capella path.
   *
   * @since 1.6.0
   * @committed
   */
  auto moderation(bool moderation) -> conversational_model_options&
  {
    moderation_ = moderation;
    return *this;
  }

  /**
   * Adds a field to the model configuration (`natural_config`). The setters above write the keys
   * `provider`, `model` (from name()), `endpoint`, `output_token_limit` and `moderation`; a set
   * one replaces a raw field with the same key. The keys `cred_id` and `api_key` are rejected; use
   * conversational_model_credential instead. Not accepted on the Capella path.
   *
   * @param name the field name
   * @param value the field value, encoded by the serializer
   *
   * @since 1.6.0
   * @committed
   */
  template<typename Serializer = codec::tao_json_serializer,
           typename Value,
           std::enable_if_t<codec::is_serializer_v<Serializer>, bool> = true>
  auto raw(std::string name, const Value& value) -> conversational_model_options&
  {
    raw_[std::move(name)] = Serializer::template serialize<const Value&>(value);
    return *this;
  }

private:
  std::optional<std::string> provider_{};
  std::optional<std::string> name_{};
  std::optional<std::string> endpoint_{};
  std::optional<std::uint64_t> output_token_limit_{};
  std::optional<bool> moderation_{};
  std::map<std::string, codec::binary, std::less<>> raw_{};
};
} // namespace couchbase
