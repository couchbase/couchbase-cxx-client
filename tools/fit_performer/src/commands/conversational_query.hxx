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

#include "../observability/span_owner.hxx"
#include "run.top_level.pb.h"
#include "sdk.cluster.conversational_query.pb.h"

#include <couchbase/cluster.hxx>

#include <map>
#include <memory>
#include <mutex>
#include <string>

namespace fit_cxx::commands::conversational_query
{
/// The chats of one cluster connection, by the driver's chat_ref. Copies of a
/// conversational_query_chat share its state, so the stored copy sees every owner change.
class chat_store
{
public:
  void put(const std::string& chat_ref, couchbase::conversational_query_chat chat);

  /// Throws performer_exception::invalid_argument for an unknown chat_ref, which the protocol
  /// defines as a driver bug.
  auto get(const std::string& chat_ref) -> couchbase::conversational_query_chat;

private:
  std::mutex mutex_{};
  std::map<std::string, couchbase::conversational_query_chat> chats_{};
};

struct command_args {
  std::shared_ptr<couchbase::cluster> cluster{};
  chat_store* chats;
  observability::span_owner* spans;
  bool return_result{ true };
};

protocol::run::Result
execute_command(const protocol::sdk::cluster::conversational_query::Command& cmd,
                const command_args& args);
} // namespace fit_cxx::commands::conversational_query
