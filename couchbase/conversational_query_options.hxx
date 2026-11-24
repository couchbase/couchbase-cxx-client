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
#include <couchbase/common_options.hxx>
#include <couchbase/conversational_model_credential.hxx>
#include <couchbase/conversational_model_options.hxx>
#include <couchbase/conversational_output.hxx>
#include <couchbase/mutation_state.hxx>
#include <couchbase/mutation_token.hxx>
#include <couchbase/query_profile.hxx>
#include <couchbase/query_scan_consistency.hxx>

#include <chrono>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace couchbase
{
#ifndef COUCHBASE_CXX_CLIENT_DOXYGEN
namespace codec
{
class tao_json_serializer;
} // namespace codec
#endif

/**
 * Options shared by conversational_query_options and conversational_ask_options: the prompt
 * settings and the controls of the generated statement's execution.
 *
 * An unset conversational option is not sent. Every request carries the normal Query parameters:
 * `statement`, `client_context_id` (generated when unset), `timeout` (derived from the operation
 * timeout, or from the Query default when unset), and `"metrics":false` unless metrics() sets it.
 *
 * retry_strategy() is accepted and has no effect: no Query operation of this SDK reads it.
 *
 * @since 1.6.0
 * @committed
 */
template<typename derived_class>
class conversational_common_options : public common_options<derived_class>
{
public:
  /**
   * Immutable value of the options.
   *
   * @since 1.6.0
   * @internal
   */
  struct built : public common_options<derived_class>::built {
    std::optional<std::string> hint;
    std::optional<bool> execute;
    std::optional<conversational_output> output;
    std::optional<query_scan_consistency> scan_consistency;
    std::vector<mutation_token> mutation_state;
    std::optional<std::chrono::milliseconds> scan_wait;
    std::optional<bool> use_replica;
    std::optional<std::string> client_context_id;
    bool metrics{ false };
    std::optional<query_profile> profile;
    std::map<std::string, codec::binary, std::less<>> raw;
  };

  /**
   * Guidance for the model, added to the prompt by the Query service.
   *
   * @since 1.6.0
   * @committed
   */
  auto hint(std::string hint) -> derived_class&
  {
    hint_ = std::move(hint);
    return this->self();
  }

  /**
   * Whether the Query service executes the generated statement and returns its rows.
   *
   * `true` does not guarantee execution: the service may still return the statement without
   * running it. With metrics() set, conversational_meta_data::generated_statement_executed()
   * reports whether it ran.
   *
   * @since 1.6.0
   * @committed
   */
  auto execute(bool execute) -> derived_class&
  {
    execute_ = execute;
    return this->self();
  }

  /**
   * The kind of statement the model generates.
   *
   * @since 1.6.0
   * @committed
   */
  auto output(conversational_output output) -> derived_class&
  {
    output_ = output;
    return this->self();
  }

  /**
   * The index scan consistency of the generated statement. Clears consistent_with().
   *
   * @since 1.6.0
   * @committed
   */
  auto scan_consistency(query_scan_consistency scan_consistency) -> derived_class&
  {
    scan_consistency_ = scan_consistency;
    mutation_state_.clear();
    return this->self();
  }

  /**
   * The mutations the generated statement has to observe. Clears scan_consistency().
   *
   * @since 1.6.0
   * @committed
   */
  auto consistent_with(const mutation_state& state) -> derived_class&
  {
    mutation_state_ = state.tokens();
    scan_consistency_.reset();
    return this->self();
  }

  /**
   * The maximum time the indexer may take to reach the requested consistency.
   *
   * @since 1.6.0
   * @committed
   */
  auto scan_wait(std::chrono::milliseconds wait) -> derived_class&
  {
    scan_wait_ = wait;
    return this->self();
  }

  /**
   * Whether the generated statement may read from replicas.
   *
   * @since 1.6.0
   * @committed
   */
  auto use_replica(bool use_replica) -> derived_class&
  {
    use_replica_ = use_replica;
    return this->self();
  }

  /**
   * The client context identifier. A random one is used when unset.
   *
   * @since 1.6.0
   * @committed
   */
  auto client_context_id(std::string client_context_id) -> derived_class&
  {
    client_context_id_ = std::move(client_context_id);
    return this->self();
  }

  /**
   * Whether the Query service returns metrics. They are off unless set here.
   *
   * conversational_meta_data::natural_language_processing_time() and
   * conversational_meta_data::generated_statement_executed() need metrics; without them the
   * service omits both.
   *
   * @since 1.6.0
   * @committed
   */
  auto metrics(bool metrics) -> derived_class&
  {
    metrics_ = metrics;
    return this->self();
  }

  /**
   * The profile mode of the generated statement.
   *
   * @since 1.6.0
   * @committed
   */
  auto profile(query_profile profile) -> derived_class&
  {
    profile_ = profile;
    return this->self();
  }

  /**
   * Adds a field to the request body.
   *
   * The field may be `natural_config` or `natural_cred`, which are then sent alongside the model
   * parameters the SDK produces from the model and credential. A model parameter the SDK produces
   * takes precedence over a raw entry with the same name. In particular, a `natural_config` the
   * SDK produces replaces a raw `natural_config` whole, without merging; individual keys belong in
   * conversational_model_options::raw(). On the Capella path the SDK produces no
   * `natural_config`, so a raw one is sent alongside `natural_cred`. Like those parameters, raw
   * `natural_config` and `natural_cred` entries are left out of error contexts.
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
  auto raw(std::string name, const Value& value) -> derived_class&
  {
    raw_[std::move(name)] = Serializer::template serialize<const Value&>(value);
    return this->self();
  }

protected:
  [[nodiscard]] auto build_conversational_query_common_options() const -> built
  {
    return {
      this->build_common_options(),
      hint_,
      execute_,
      output_,
      scan_consistency_,
      mutation_state_,
      scan_wait_,
      use_replica_,
      client_context_id_,
      metrics_,
      profile_,
      raw_,
    };
  }

private:
  conversational_common_options() = default;
  friend derived_class;

  std::optional<std::string> hint_{};
  std::optional<bool> execute_{};
  std::optional<conversational_output> output_{};
  std::optional<query_scan_consistency> scan_consistency_{};
  std::vector<mutation_token> mutation_state_{};
  std::optional<std::chrono::milliseconds> scan_wait_{};
  std::optional<bool> use_replica_{};
  std::optional<std::string> client_context_id_{};
  bool metrics_{ false };
  std::optional<query_profile> profile_{};
  std::map<std::string, codec::binary, std::less<>> raw_{};
};

/**
 * Options for conversational_query#query() and conversational_query#query_stream().
 *
 * The one-shot query is read-only: the request always carries `"readonly":true`.
 *
 * @since 1.6.0
 * @committed
 */
struct conversational_query_options
  : public conversational_common_options<conversational_query_options> {
  /**
   * Immutable value of the options.
   *
   * @since 1.6.0
   * @internal
   */
  struct built : public conversational_common_options<conversational_query_options>::built {
    std::optional<conversational_model_options::built> model;
    std::optional<conversational_model_credential> credential;
    std::optional<bool> use_knowledge;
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
    return { build_conversational_query_common_options(), model, credential_, use_knowledge_ };
  }

  /**
   * The model to use. The Query service default applies when unset.
   *
   * @since 1.6.0
   * @committed
   */
  auto model(conversational_model_options model) -> conversational_query_options&
  {
    model_ = std::move(model);
    return self();
  }

  /**
   * The credential the Query service uses to reach the model.
   *
   * @since 1.6.0
   * @committed
   */
  auto credential(conversational_model_credential credential) -> conversational_query_options&
  {
    credential_ = std::move(credential);
    return self();
  }

  /**
   * Whether the Query service injects knowledge of the keyspaces into the prompt. Sent as
   * `knowledge` in the `WITH` object.
   *
   * @since 1.6.0
   * @committed
   */
  auto use_knowledge(bool use_knowledge) -> conversational_query_options&
  {
    use_knowledge_ = use_knowledge;
    return self();
  }

private:
  std::optional<conversational_model_options> model_{};
  std::optional<conversational_model_credential> credential_{};
  std::optional<bool> use_knowledge_{};
};
} // namespace couchbase
