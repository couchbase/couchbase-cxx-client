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

#include "core/json_string.hxx"

#include <couchbase/mutation_token.hxx>
#include <couchbase/query_profile.hxx>
#include <couchbase/query_scan_consistency.hxx>

#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace couchbase
{
class retry_strategy;
namespace tracing
{
class request_span;
} // namespace tracing
} // namespace couchbase

namespace couchbase::core::conversational_query
{
struct keyspace {
  std::string bucket;
  std::string scope;
  std::string collection;
};

enum class output {
  sqlpp,
  fts_sqlpp,
  js_udf,
};

enum class chat_operation {
  begin,
  ask,
  pause,
  resume,
  end,
};

struct capella_credential {
  std::string email;
  std::string password;
  std::string organization_id;
};

struct credential_store_credential {
  std::string name;
};

struct api_key_credential {
  std::string key;
};

using model_credential =
  std::variant<capella_credential, credential_store_credential, api_key_credential>;

struct model_options {
  std::optional<std::string> provider{};
  std::optional<std::string> name{};
  std::optional<std::string> endpoint{};
  std::optional<std::uint64_t> output_token_limit{};
  std::optional<bool> moderation{};
  std::map<std::string, json_string, std::less<>> raw{};
};

struct model_inputs {
  std::optional<model_options> model{};
  std::optional<model_credential> credential{};
};

/** Fields shared by the one-shot query and ask. */
struct query_controls {
  std::optional<query_scan_consistency> scan_consistency{};
  std::vector<mutation_token> mutation_state{};
  std::optional<std::chrono::milliseconds> scan_wait{};
  std::optional<bool> use_replica{};
  std::optional<std::string> client_context_id{};
  bool metrics{ false };
  std::optional<query_profile> profile{};
  std::optional<std::chrono::milliseconds> timeout{};
  std::map<std::string, json_string, std::less<>> raw{};
  std::shared_ptr<couchbase::tracing::request_span> parent_span{};
  std::shared_ptr<couchbase::retry_strategy> retry_strategy{};
};

struct lifecycle_controls {
  std::optional<std::chrono::milliseconds> timeout{};
  std::shared_ptr<couchbase::tracing::request_span> parent_span{};
  std::shared_ptr<couchbase::retry_strategy> retry_strategy{};
};

struct chat_handle {
  std::string chat_id;
  std::optional<std::string> owner{};
};

struct one_shot_request {
  std::string prompt;
  std::vector<keyspace> keyspaces{};
  model_inputs model{};
  std::optional<std::string> hint{};
  std::optional<bool> execute{};
  std::optional<output> output_kind{};
  std::optional<bool> use_knowledge{};
  query_controls controls{};
};

struct begin_chat_request {
  std::vector<keyspace> keyspaces{};
  std::optional<std::chrono::milliseconds> inactivity_timeout{};
  std::optional<bool> use_knowledge{};
  lifecycle_controls controls{};
};

struct ask_request {
  chat_handle handle;
  model_inputs model{};
  std::string prompt;
  std::optional<std::string> hint{};
  std::optional<bool> execute{};
  std::optional<output> output_kind{};
  query_controls controls{};
};

struct pause_request {
  chat_handle handle;
  model_inputs model{};
  std::optional<bool> summarize{};
  lifecycle_controls controls{};
};

struct resume_request {
  chat_handle handle;
  lifecycle_controls controls{};
};

struct end_request {
  chat_handle handle;
  lifecycle_controls controls{};
};
} // namespace couchbase::core::conversational_query
