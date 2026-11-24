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

#include <string>
#include <utility>

namespace couchbase
{
#ifndef COUCHBASE_CXX_CLIENT_DOXYGEN
namespace core::impl
{
struct model_credential_access;
} // namespace core::impl
#endif

/**
 * The credential the Query service uses to reach the model. One of three kinds, each made by its
 * factory:
 *
 * - capella(): a Capella account, for the Capella-hosted model path;
 * - credential_store(): a credential stored in the Query service, by name;
 * - api_key(): a key sent to the model provider.
 *
 * The SDK keeps the secret out of its log messages, error contexts and spans. The protocol log
 * (`CB_LOG_PROTOCOL`) is not redacted: it records request bodies, credential included.
 *
 * @since 1.6.0
 * @committed
 */
class conversational_model_credential
{
public:
  /**
   * A Capella account. Sent as `natural_cred` and `natural_orgid`.
   *
   * @param email the account's email
   * @param password the account's password
   * @param organization_id the Capella organization
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] static auto capella(std::string email,
                                    std::string password,
                                    std::string organization_id) -> conversational_model_credential
  {
    return { kind::capella, std::move(email), std::move(password), std::move(organization_id) };
  }

  /**
   * A credential stored in the Query service. Sent as `cred_id` in `natural_config`.
   *
   * @param name the name of the stored credential
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] static auto credential_store(std::string name) -> conversational_model_credential
  {
    return { kind::credential_store, std::move(name), {}, {} };
  }

  /**
   * A model provider key. Sent as `api_key` in `natural_config`.
   *
   * @param key the provider key
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] static auto api_key(std::string key) -> conversational_model_credential
  {
    return { kind::api_key, std::move(key), {}, {} };
  }

private:
#ifndef COUCHBASE_CXX_CLIENT_DOXYGEN
  friend struct core::impl::model_credential_access;
#endif

  enum class kind {
    capella,
    credential_store,
    api_key,
  };

  conversational_model_credential(kind k, std::string first, std::string second, std::string third)
    : kind_{ k }
    , first_{ std::move(first) }
    , second_{ std::move(second) }
    , third_{ std::move(third) }
  {
  }

  kind kind_;
  std::string first_;
  std::string second_;
  std::string third_;
};
} // namespace couchbase
