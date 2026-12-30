/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-2021 Couchbase, Inc.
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

#include "document_query.hxx"
#include "query_response_parsing.hxx"

#include "core/cluster_options.hxx"
#include "core/logger/logger.hxx"
#include "core/logger/redaction.hxx"
#include "core/topology/capabilities.hxx"
#include "core/utils/json.hxx"

#include <couchbase/error_codes.hxx>

#include <tao/json/value.hpp>

namespace couchbase::core::operations
{
auto
encode_query_options(tao::json::value& body, const query_request& request) -> std::error_code
{
  try {
    for (const auto& [name, value] : request.named_parameters) {
      if (name.empty() || name == "$") {
        return errc::common::invalid_argument;
      }
      std::string key = name;
      if (key[0] != '$') {
        key.insert(key.begin(), '$');
      }
      body[key] = utils::json::parse(value);
    }
    if (!request.positional_parameters.empty()) {
      std::vector<tao::json::value> parameters;
      parameters.reserve(request.positional_parameters.size());
      for (const auto& value : request.positional_parameters) {
        parameters.emplace_back(utils::json::parse(value));
      }
      body["args"] = std::move(parameters);
    }
    if (request.profile.has_value()) {
      switch (request.profile.value()) {
        case couchbase::query_profile::phases:
          body["profile"] = "phases";
          break;
        case couchbase::query_profile::timings:
          body["profile"] = "timings";
          break;
        case couchbase::query_profile::off:
          body["profile"] = "off";
          break;
      }
    }
    if (request.use_replica.has_value()) {
      // The capability gate is enforced by the caller (encode_to for buffered,
      // cluster::query_stream for streaming); here we only emit the encoded field.
      body["use_replica"] = request.use_replica.value() ? "on" : "off";
    }
    if (request.max_parallelism) {
      body["max_parallelism"] = std::to_string(request.max_parallelism.value());
    }
    if (request.pipeline_cap) {
      body["pipeline_cap"] = std::to_string(request.pipeline_cap.value());
    }
    if (request.pipeline_batch) {
      body["pipeline_batch"] = std::to_string(request.pipeline_batch.value());
    }
    if (request.scan_cap) {
      body["scan_cap"] = std::to_string(request.scan_cap.value());
    }
    if (!request.metrics) {
      body["metrics"] = false;
    }
    if (request.readonly) {
      body["readonly"] = true;
    }
    if (request.flex_index) {
      body["use_fts"] = true;
    }
    if (request.preserve_expiry) {
      body["preserve_expiry"] = true;
    }
    bool check_scan_wait = false;
    if (request.scan_consistency) {
      switch (request.scan_consistency.value()) {
        case query_scan_consistency::not_bounded:
          body["scan_consistency"] = "not_bounded";
          break;
        case query_scan_consistency::request_plus:
          check_scan_wait = true;
          body["scan_consistency"] = "request_plus";
          break;
      }
    } else if (!request.mutation_state.empty()) {
      check_scan_wait = true;
      body["scan_consistency"] = "at_plus";
      tao::json::value scan_vectors = tao::json::empty_object;
      for (const auto& token : request.mutation_state) {
        auto* bucket = scan_vectors.find(token.bucket_name());
        if (bucket == nullptr) {
          scan_vectors[token.bucket_name()] = tao::json::empty_object;
          bucket = scan_vectors.find(token.bucket_name());
        }
        auto& bucket_obj = bucket->get_object();
        bucket_obj[std::to_string(token.partition_id())] =
          std::vector<tao::json::value>{ token.sequence_number(),
                                         std::to_string(token.partition_uuid()) };
      }
      body["scan_vectors"] = scan_vectors;
    }
    if (check_scan_wait && request.scan_wait) {
      body["scan_wait"] = fmt::format("{}ms", request.scan_wait.value().count());
    }
    if (request.query_context) {
      body["query_context"] = request.query_context.value();
    }
    for (const auto& [name, value] : request.raw) {
      if (name.empty()) {
        return errc::common::invalid_argument;
      }
      auto parsed = utils::json::parse(value);
      if (name == "statement" || name == "prepared" || name == "encoded_plan" ||
          name == "auto_execute") {
        continue;
      }
      body[name] = std::move(parsed);
    }
  } catch (const tao::pegtl::parse_error&) {
    return errc::common::invalid_argument;
  }
  return {};
}

auto
query_request::encode_to(query_request::encoded_request_type& encoded, http_context& context)
  -> std::error_code
{
  ctx_.emplace(context);
  extract_encoded_plan_ = false;
  // use_replica is only honored when the cluster advertises read-from-replica support; reject the
  // request up front otherwise. The field itself is encoded by encode_query_options below.
  if (use_replica.has_value() &&
      !context.supports_cluster_capability(cluster_capability::n1ql_read_from_replica)) {
    return errc::common::feature_not_available;
  }

  tao::json::value body = tao::json::empty_object;
  if (auto ec = encode_query_options(body, *this); ec) {
    return ec;
  }

  body["client_context_id"] = encoded.client_context_id;
  if (adhoc) {
    body["statement"] = statement;
  } else {
    if (auto entry = ctx_->cache.get(statement)) {
      body["prepared"] = entry->name;
      if (entry->plan) {
        body["encoded_plan"] = entry->plan.value();
      }
    } else {
      body["statement"] = "PREPARE " + statement;
      if (context.supports_cluster_capability(
            cluster_capability::n1ql_enhanced_prepared_statements)) {
        body["auto_execute"] = true;
      } else {
        extract_encoded_plan_ = true;
      }
    }
  }
  auto timeout_for_service = encoded.timeout;
  if (timeout_for_service > std::chrono::milliseconds(5'000)) {
    /* if allocated timeout is large enough, tell query engine, that it is 500ms smaller, to make
     * sure we will always get response */
    timeout_for_service -= std::chrono::milliseconds(500);
  }
  body["timeout"] = fmt::format("{}ms", timeout_for_service.count());

  encoded.type = type;
  encoded.headers["connection"] = "keep-alive";
  encoded.headers["content-type"] = "application/json";
  encoded.method = "POST";
  encoded.path = "/query/service";
  body_str = utils::json::generate(body);
  encoded.body = body_str;

  tao::json::value stmt = body["statement"];
  tao::json::value prep = body["prepared"];
  if (!stmt.is_string()) {
    stmt = statement;
  }
  if (!prep.is_string()) {
    prep = false;
  }
  body.erase("statement");
  body.erase("prepared");
  // prep is either the prepared statement name or the boolean false, and only the name is user
  // data. Tagging the boolean hashes a two-value domain to a fixed digest, which hides nothing
  // and destroys the answer to "was this query prepared?" in a redacted log.
  if (ctx_->options.show_queries) {
    CB_LOG_INFO("QUERY: client_context_id=\"{}\", prep={}, {}, options={}",
                encoded.client_context_id,
                logger::user_data_if(prep.is_string(), utils::json::generate(prep)),
                logger::user_data(utils::json::generate(stmt)),
                logger::user_data(utils::json::generate(body)));
  } else {
    CB_LOG_DEBUG("QUERY: client_context_id=\"{}\", prep={}, {}, options={}",
                 encoded.client_context_id,
                 logger::user_data_if(prep.is_string(), utils::json::generate(prep)),
                 logger::user_data(utils::json::generate(stmt)),
                 logger::user_data(utils::json::generate(body)));
  }
  if (row_callback) {
    encoded.streaming.emplace(couchbase::core::io::streaming_settings{
      "/results/^",
      4,
      row_callback.value(),
    });
  }
  return {};
}

auto
query_request::make_response(error_context::query&& ctx, const encoded_response_type& encoded)
  -> query_response
{
  query_response response{ std::move(ctx) };
  response.ctx.statement = statement;
  response.ctx.parameters = body_str;
  response.served_by_node = fmt::format("{}:{}", response.ctx.hostname, response.ctx.port);
  if (!response.ctx.ec) {
    if (encoded.body.data().empty()) {
      switch (encoded.status_code) {
        case 503:
          response.ctx.ec = errc::common::service_not_available;
          break;

        case 400:
          response.ctx.ec = errc::common::invalid_argument;
          break;

        case 500:
        default:
          response.ctx.ec = errc::common::internal_server_failure;
          break;
      }
      return response;
    }
    const auto decoding_error =
      encoded.status_code == 400 ? errc::common::invalid_argument : errc::common::parsing_failure;
    tao::json::value payload;
    try {
      payload = utils::json::parse(encoded.body.data());
      if (!payload.is_object()) {
        response.ctx.ec = decoding_error;
        return response;
      }
      response.meta = parse_query_meta(payload);

      if (response.ctx.client_context_id != response.meta.client_context_id &&
          !response.meta.client_context_id.empty()) {
        CB_LOG_WARNING(R"(unexpected clientContextID returned by service: "{}", expected "{}")",
                       response.meta.client_context_id,
                       response.ctx.client_context_id);
      }

      if (const auto* c = payload.find("prepared"); c != nullptr && !c->is_null()) {
        response.prepared = c->get_string();
      }

      if (const auto* r = payload.find("results"); r != nullptr) {
        response.rows.reserve(r->get_array().size());
        for (const auto& row : r->get_array()) {
          response.rows.emplace_back(couchbase::core::utils::json::generate(row));
        }
      }
    } catch (const std::exception&) {
      response.ctx.ec = decoding_error;
      return response;
    }

    // RFC-58: a 400 is a failure whatever status the body reports.
    if (response.meta.status == "success" && encoded.status_code != 400) {
      if (response.prepared) {
        if (ctx_.has_value()) {
          ctx_->cache.put(statement, response.prepared.value());
        }
      } else if (extract_encoded_plan_) {
        extract_encoded_plan_ = false;
        if (response.rows.size() == 1) {
          tao::json::value row{};
          try {
            row = utils::json::parse(response.rows[0]);
          } catch (const tao::pegtl::parse_error&) {
            response.ctx.ec = errc::common::parsing_failure;
            return response;
          }
          if (!row.is_object()) {
            response.ctx.ec = errc::query::prepared_statement_failure;
            return response;
          }
          auto* plan = row.find("encoded_plan");
          auto* name = row.find("name");
          if (plan != nullptr && plan->is_string() && name != nullptr && name->is_string()) {
            if (ctx_) {
              ctx_->cache.put(statement, name->get_string(), plan->get_string());
            }
            throw couchbase::core::priv::retry_http_request{};
          }
          response.ctx.ec = errc::query::prepared_statement_failure;

        } else {
          response.ctx.ec = errc::query::prepared_statement_failure;
        }
      }
    } else {
      if (response.meta.errors && !response.meta.errors->empty()) {
        response.ctx.first_error_code = response.meta.errors->front().code;
        response.ctx.first_error_message = response.meta.errors->front().message;
        response.ctx.first_error_reason_code = response.meta.errors->front().reason;
        response.ctx.first_error_reason_message =
          response.meta.errors->front().reason_message.value_or("");

        // Prepared-statement codes that require cache eviction + retry must be handled
        // before delegating to the pure map_query_error classifier.
        switch (response.ctx.first_error_code) {
          case 4040: /* IKey: "plan.build_prepared.no_such_name" */
          case 4050: /* IKey: "plan.build_prepared.unrecognized_prepared" */
          case 4070: /* IKey: "plan.build_prepared.decoding" */
            if (ctx_.has_value()) {
              ctx_->cache.erase(statement);
            }
            throw couchbase::core::priv::retry_http_request{};
          default:
            break;
        }

        response.ctx.ec = map_query_error(response.meta, encoded.status_code);
      }
      if (!response.ctx.ec) {
        CB_LOG_TRACE("Unexpected error returned by query engine: client_context_id=\"{}\", body={}",
                     response.ctx.client_context_id,
                     logger::user_data(encoded.body.data()));
        response.ctx.ec = encoded.status_code == 400 ? errc::common::invalid_argument
                                                     : errc::common::internal_server_failure;
      }
    }
  }
  return response;
}
} // namespace couchbase::core::operations

namespace couchbase::core::io::http_traits
{
auto
response_retry_classifier<operations::query_request>::classify(
  const operations::query_request& request,
  std::error_code transport_ec,
  const operations::query_request::encoded_response_type& encoded,
  const operations::query_request::response_type& response) -> http_retry_classification
{
  if (transport_ec || encoded.body.number_of_rows() > 0) {
    return {};
  }
  const auto reason = operations::classify_query_retry(
    response.meta, encoded.status_code, encoded.body.data().empty(), !request.adhoc);
  const bool avoid_node = reason == retry_reason::service_not_available ||
                          reason == retry_reason::service_response_code_indicated ||
                          reason == retry_reason::query_index_not_found;
  return { reason, avoid_node };
}
} // namespace couchbase::core::io::http_traits
