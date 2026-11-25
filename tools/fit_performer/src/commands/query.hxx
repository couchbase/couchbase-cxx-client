/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-Present Couchbase, Inc.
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
#include "sdk.query.pb.h"
#include "shared.content.pb.h"

#include <core/utils/json.hxx>

#include <couchbase/cluster.hxx>
#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/scope.hxx>

#include <memory>
#include <optional>

namespace fit_cxx::commands::query
{
struct command_args {
  std::shared_ptr<couchbase::cluster> cluster{};
  std::optional<couchbase::scope> scope{};
  observability::span_owner* spans;
  bool return_result{ true };
};

protocol::run::Result
execute_command(const protocol::sdk::query::Command& cmd, const command_args& args);

auto
to_query_status(couchbase::query_status status) -> protocol::sdk::query::QueryStatus;

void
convert_query_metrics(const couchbase::query_metrics& metrics,
                      protocol::sdk::query::QueryMetrics* proto_metrics);

void
convert_query_warning(const couchbase::query_warning& warning,
                      protocol::sdk::query::QueryWarning* proto_warning);

/// Converts the rows of any result with rows_as_binary() and rows_as<Serializer>(), as content_as
/// asks.
template<typename Result>
void
add_rows(const Result& result,
         const protocol::shared::ContentAs& content_as,
         google::protobuf::RepeatedPtrField<protocol::shared::ContentTypes>* content)
{
  if (content_as.has_as_byte_array()) {
    for (const auto& row : result.rows_as_binary()) {
      content->Add()->set_content_as_bytes(reinterpret_cast<const char*>(row.data()), row.size());
    }
  } else if (content_as.has_as_json_object() || content_as.has_as_json_array()) {
    for (const auto& row : result.template rows_as<couchbase::codec::tao_json_serializer>()) {
      content->Add()->set_content_as_bytes(couchbase::core::utils::json::generate(row));
    }
  } else if (content_as.has_as_string()) {
    for (const auto& row : result.template rows_as<couchbase::codec::tao_json_serializer>()) {
      content->Add()->set_content_as_string(couchbase::core::utils::json::generate(row));
    }
  } else if (content_as.has_as_boolean()) {
    for (const auto& row : result.template rows_as<couchbase::codec::tao_json_serializer>()) {
      content->Add()->set_content_as_bool(row.get_boolean());
    }
  } else if (content_as.has_as_integer()) {
    for (const auto& row : result.template rows_as<couchbase::codec::tao_json_serializer>()) {
      content->Add()->set_content_as_int64(row.get_signed());
    }
  } else if (content_as.has_as_floating_point()) {
    for (const auto& row : result.template rows_as<couchbase::codec::tao_json_serializer>()) {
      content->Add()->set_content_as_double(row.get_double());
    }
  }
}
} // namespace fit_cxx::commands::query
