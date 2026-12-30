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

#include "document_search.hxx"

#include "core/cluster_options.hxx"
#include "core/logger/logger.hxx"
#include "core/logger/redaction.hxx"
#include "core/utils/json.hxx"
#include "core/utils/url_codec.hxx"

#include <couchbase/error_codes.hxx>

#include <tao/json/contrib/traits.hpp>

#include <algorithm>
#include <array>
#include <string_view>

namespace couchbase::core::operations
{
namespace
{
auto
contains_custom_script_query(const tao::json::value& query) -> bool
{
  if (query.is_array()) {
    const auto& entries = query.get_array();
    return std::any_of(entries.begin(), entries.end(), contains_custom_script_query);
  }
  if (!query.is_object()) {
    return false;
  }
  if (query.find("custom_score") != nullptr || query.find("custom_filter") != nullptr) {
    return true;
  }
  static constexpr std::array compound_keys{
    "conjuncts", "disjuncts", "must", "should", "must_not"
  };
  return std::any_of(compound_keys.begin(), compound_keys.end(), [&query](const char* key) {
    const auto* child = query.find(key);
    return child != nullptr && contains_custom_script_query(*child);
  });
}

auto
knn_contains_custom_script_query(const tao::json::value& knn) -> bool
{
  if (!knn.is_array()) {
    return false;
  }
  const auto& vector_queries = knn.get_array();
  return std::any_of(
    vector_queries.begin(), vector_queries.end(), [](const tao::json::value& vector_query) {
      const auto* filter = vector_query.is_object() ? vector_query.find("filter") : nullptr;
      return filter != nullptr && contains_custom_script_query(*filter);
    });
}

auto
mentions_custom_script_query(const json_string& json) -> bool
{
  std::string_view text{};
  if (json.is_string()) {
    text = json.str();
  } else if (json.is_binary()) {
    const auto& bytes = json.bytes();
    text = { reinterpret_cast<const char*>(bytes.data()), bytes.size() };
  }
  return text.find("custom_score") != std::string_view::npos ||
         text.find("custom_filter") != std::string_view::npos;
}
} // namespace

auto
search_request::uses_custom_script_queries() const -> bool
{
  // The key names are looked for in the encoded JSON first, so that it is only parsed when it could
  // contain a custom script query. A false positive, such as a match query for the text
  // "custom_score", only costs the full walk.
  if (!mentions_custom_script_query(query) &&
      (!vector_search.has_value() || !mentions_custom_script_query(vector_search.value()))) {
    return false;
  }

  try {
    return contains_custom_script_query(utils::json::parse(query)) ||
           (vector_search.has_value() &&
            knn_contains_custom_script_query(utils::json::parse(vector_search.value())));
  } catch (const std::exception&) {
    // Nothing we can do here, so let's just let the search request proceed.
    return false;
  }
}

auto
search_request::encode_to(search_request::encoded_request_type& encoded, http_context& context)
  -> std::error_code
{
  if (disable_scoring && !std::holds_alternative<std::monostate>(scoring)) {
    return errc::common::invalid_argument;
  }

  tao::json::value body{};
  try {
    body = tao::json::value{
      { "query", utils::json::parse(query) },
      { "ctl", { { "timeout", encoded.timeout.count() } } },
    };

    if (show_request.has_value()) {
      body["showrequest"] = show_request.value();
    }

    if (vector_search.has_value()) {
      body["knn"] = utils::json::parse(vector_search.value());
      if (vector_query_combination.has_value()) {
        switch (*vector_query_combination) {
          case couchbase::core::vector_query_combination::combination_or:
            body["knn_operator"] = "or";
            break;
          case couchbase::core::vector_query_combination::combination_and:
            body["knn_operator"] = "and";
            break;
        }
      }
    }

    if (explain) {
      body["explain"] = *explain;
    }
    if (limit) {
      body["size"] = *limit;
    }
    if (skip) {
      body["from"] = *skip;
    }
    if (disable_scoring) {
      body["score"] = "none";
    }
    if (!std::holds_alternative<std::monostate>(scoring)) {
      std::optional<std::uint32_t> score_rank_constant{};
      std::optional<std::uint32_t> score_window_size{};
      std::visit(
        [&body, &score_rank_constant, &score_window_size](const auto& value) {
          using T = std::decay_t<decltype(value)>;
          if constexpr (std::is_same_v<T, couchbase::core::search_scoring_none>) {
            body["score"] = "none";
          } else if constexpr (std::is_same_v<
                                 T,
                                 couchbase::core::search_scoring_reciprocal_rank_fusion>) {
            body["score"] = "rrf";
            score_rank_constant = value.rank_constant;
            score_window_size = value.window_size;
          } else if constexpr (std::is_same_v<
                                 T,
                                 couchbase::core::search_scoring_relative_score_fusion>) {
            body["score"] = "rsf";
            score_window_size = value.window_size;
          }
        },
        scoring);
      tao::json::value params = tao::json::empty_object;
      if (score_rank_constant.has_value()) {
        params["score_rank_constant"] = score_rank_constant.value();
      }
      if (score_window_size.has_value()) {
        params["score_window_size"] = score_window_size.value();
      }
      if (!params.get_object().empty()) {
        body["params"] = params;
      }
    }
    if (include_locations) {
      body["includeLocations"] = true;
    }
    if (highlight_style || !highlight_fields.empty()) {
      tao::json::value highlight;
      if (highlight_style) {
        switch (*highlight_style) {
          case couchbase::core::search_highlight_style::html:
            highlight["style"] = "html";
            break;
          case couchbase::core::search_highlight_style::ansi:
            highlight["style"] = "ansi";
            break;
        }
      }
      if (!highlight_fields.empty()) {
        highlight["fields"] = highlight_fields;
      }
      body["highlight"] = highlight;
    }
    if (!fields.empty()) {
      body["fields"] = fields;
    }
    if (!sort_specs.empty()) {
      body["sort"] = tao::json::empty_array;
      for (const auto& spec : sort_specs) {
        body["sort"].get_array().push_back(utils::json::parse(spec));
      }
    }
    if (!facets.empty()) {
      body["facets"] = tao::json::empty_object;
      for (const auto& [name, facet] : facets) {
        if (name.empty()) {
          return errc::common::invalid_argument;
        }
        body["facets"][name] = utils::json::parse(facet);
      }
    }
    if (!mutation_state.empty()) {
      tao::json::value scan_vectors = tao::json::empty_object;
      for (const auto& token : mutation_state) {
        auto key = fmt::format("{}/{}", token.partition_id(), token.partition_uuid());
        const auto* old_val = scan_vectors.find(key);
        if (old_val == nullptr ||
            (old_val->is_unsigned() && old_val->get_unsigned() < token.sequence_number())) {
          scan_vectors[key] = token.sequence_number();
        }
      }
      body["ctl"]["consistency"] = tao::json::value{
        { "level", "at_plus" },
        { "vectors", { { index_name, scan_vectors } } },
      };
    }
    if (!collections.empty()) {
      body["collections"] = collections;
    }

    for (const auto& [key, value] : raw) {
      if (key.empty()) {
        return errc::common::invalid_argument;
      }
      auto parsed = utils::json::parse(value);
      if (key == "query") {
        continue;
      }
      if (key == "ctl") {
        if (!parsed.is_object()) {
          return errc::common::invalid_argument;
        }
        auto& ctl = body["ctl"].get_object();
        for (auto& [ctl_key, ctl_val] : parsed.get_object()) {
          if (ctl_key == "timeout" || (ctl_key == "consistency" && !mutation_state.empty())) {
            continue;
          }
          ctl[ctl_key] = std::move(ctl_val);
        }
        continue;
      }
      body[key] = std::move(parsed);
    }
  } catch (const tao::pegtl::parse_error&) {
    return errc::common::invalid_argument;
  }

  if (bucket_name.has_value() && scope_name.has_value()) {
    encoded.path = fmt::format("/api/bucket/{}/scope/{}/index/{}/query",
                               utils::string_codec::v2::path_escape(bucket_name.value()),
                               utils::string_codec::v2::path_escape(scope_name.value()),
                               utils::string_codec::v2::path_escape(index_name));
  } else {
    encoded.path =
      fmt::format("/api/index/{}/query", utils::string_codec::v2::path_escape(index_name));
  }

  encoded.type = type;
  encoded.headers["content-type"] = "application/json";
  encoded.method = "POST";
  body_str = utils::json::generate(body);
  encoded.body = body_str;
  if (context.options.show_queries || (log_request.has_value() && log_request.value())) {
    CB_LOG_INFO("SEARCH: {}", logger::user_data(utils::json::generate(body)));
  } else {
    CB_LOG_DEBUG("SEARCH: {}", logger::user_data(utils::json::generate(body)));
  }
  if (row_callback) {
    encoded.streaming.emplace(couchbase::core::io::streaming_settings{
      "/hits/^",
      4,
      row_callback.value(),
    });
  }
  return {};
}

auto
search_request::make_response(error_context::search&& ctx,
                              const encoded_response_type& encoded) const -> search_response
{
  search_response response{ std::move(ctx) };
  response.meta.client_context_id = response.ctx.client_context_id;
  response.ctx.index_name = index_name;
  response.ctx.query = query.str();
  response.ctx.parameters = body_str;
  if (!response.ctx.ec) {
    if (encoded.status_code == 200) {
      tao::json::value payload{};
      try {
        payload = utils::json::parse(encoded.body.data());
      } catch (const tao::pegtl::parse_error&) {
        response.ctx.ec = errc::common::parsing_failure;
        return response;
      }
      if (log_response.has_value() && log_response.value()) {
        CB_LOG_INFO("SEARCH RESPONSE: {}", logger::user_data(utils::json::generate(payload)));
      }
      try {
        if (!payload.is_object()) {
          response.ctx.ec = errc::common::parsing_failure;
          return response;
        }
        response.meta.metrics.took = std::chrono::nanoseconds(payload.at("took").get_unsigned());
        response.meta.metrics.max_score = payload.at("max_score").as<double>();
        response.meta.metrics.total_rows = payload.at("total_hits").get_unsigned();

        if (auto& status_prop = payload.at("status"); status_prop.is_string()) {
          response.status = status_prop.get_string();
          if (response.status == "ok") {
            return response;
          }
        } else if (status_prop.is_object()) {
          response.meta.metrics.error_partition_count = status_prop.at("failed").get_unsigned();
          response.meta.metrics.success_partition_count =
            status_prop.at("successful").get_unsigned();
          if (const auto* errors = status_prop.find("errors");
              errors != nullptr && !errors->is_null()) {
            for (const auto& [location, message] : errors->get_object()) {
              response.meta.errors.try_emplace(location, message.get_string());
            }
          }
        } else {
          response.ctx.ec = errc::common::parsing_failure;
          return response;
        }
      } catch (const std::exception& e) {
        CB_LOG_ERROR("Error parsing search response header. Error: {}.", e.what());
        response.ctx.ec = errc::common::parsing_failure;
        return response;
      }

      try {
        if (const auto* rows = payload.find("hits"); rows != nullptr && !rows->is_null()) {
          for (const auto& entry : rows->get_array()) {
            search_response::search_row row{};
            row.index = entry.optional<std::string>("index").value_or(std::string());
            row.id = entry.optional<std::string>("id").value_or(std::string());
            row.score = entry.optional<double>("score").value_or(0);
            if (const auto* locations_map = entry.find("locations");
                locations_map != nullptr && locations_map->is_object()) {
              for (const auto& [field, terms] : locations_map->get_object()) {
                for (const auto& [term, locations] : terms.get_object()) {
                  for (const auto& loc : locations.get_array()) {
                    search_response::search_location location{};
                    location.field = field;
                    location.term = term;
                    location.position = loc.at("pos").get_unsigned();
                    location.start_offset = loc.at("start").get_unsigned();
                    location.end_offset = loc.at("end").get_unsigned();
                    if (const auto* array_positions = loc.find("array_positions");
                        array_positions != nullptr && array_positions->is_array()) {
                      location.array_positions.emplace(
                        array_positions->as<std::vector<std::uint64_t>>());
                    }
                    row.locations.emplace_back(location);
                  }
                }
              }
            }

            if (const auto* fragments_map = entry.find("fragments");
                fragments_map != nullptr && fragments_map->is_object()) {
              for (const auto& [field, fragments] : fragments_map->get_object()) {
                row.fragments.try_emplace(field, fragments.as<std::vector<std::string>>());
              }
            }
            if (const auto* response_fields = entry.find("fields");
                response_fields != nullptr && response_fields->is_object()) {
              row.fields = utils::json::generate(*response_fields);
            }
            if (const auto* explanation = entry.find("explanation");
                explanation != nullptr && explanation->is_object()) {
              row.explanation = utils::json::generate(*explanation);
            }
            response.rows.emplace_back(row);
          }
        }
      } catch (const std::exception& e) {
        CB_LOG_ERROR("Error parsing search results. Error: {}.", e.what());
        response.ctx.ec = errc::common::parsing_failure;
        return response;
      }

      try {
        if (const auto* response_facets = payload.find("facets");
            response_facets != nullptr && !response_facets->is_null()) {
          for (const auto& [name, object] : response_facets->get_object()) {
            search_response::search_facet facet;
            facet.name = name;
            facet.field = object.at("field").get_string();
            facet.total = object.at("total").get_unsigned();
            facet.missing = object.at("missing").get_unsigned();
            facet.other = object.at("other").get_unsigned();

            if (const auto* date_ranges = object.find("date_ranges");
                date_ranges != nullptr && !date_ranges->is_null()) {
              for (const auto& date_range : date_ranges->get_array()) {
                search_response::search_facet::date_range_facet date_range_facet;
                date_range_facet.name = date_range.at("name").get_string();
                date_range_facet.count = date_range.at("count").get_unsigned();
                if (const auto* start = date_range.find("start");
                    start != nullptr && !start->is_null()) {
                  date_range_facet.start = start->get_string();
                }
                if (const auto* end = date_range.find("end"); end != nullptr && !end->is_null()) {
                  date_range_facet.end = end->get_string();
                }
                facet.date_ranges.emplace_back(date_range_facet);
              }
            }

            if (const auto& numeric_ranges = object.find("numeric_ranges");
                numeric_ranges != nullptr && !numeric_ranges->is_null()) {
              for (const auto& numeric_range : numeric_ranges->get_array()) {
                search_response::search_facet::numeric_range_facet numeric_range_facet;
                numeric_range_facet.name = numeric_range.at("name").get_string();
                numeric_range_facet.count = numeric_range.at("count").get_unsigned();
                if (const auto* min = numeric_range.find("min");
                    min != nullptr && !min->is_null()) {
                  if (min->is_unsigned()) {
                    numeric_range_facet.min = min->get_unsigned();
                  } else {
                    numeric_range_facet.min = min->as<double>();
                  }
                }
                if (const auto* max = numeric_range.find("max");
                    max != nullptr && !max->is_null()) {
                  if (max->is_unsigned()) {
                    numeric_range_facet.max = max->get_unsigned();
                  } else {
                    numeric_range_facet.max = max->as<double>();
                  }
                }
                facet.numeric_ranges.emplace_back(numeric_range_facet);
              }
            }

            if (const auto* terms = object.find("terms"); terms != nullptr && !terms->is_null()) {
              for (const auto& term : terms->get_array()) {
                search_response::search_facet::term_facet term_facet;
                term_facet.term = term.at("term").get_string();
                term_facet.count = term.at("count").get_unsigned();
                facet.terms.emplace_back(term_facet);
              }
            }

            response.facets.emplace_back(facet);
          }
        }
      } catch (const std::exception& e) {
        CB_LOG_ERROR("Error parsing search facets. Error: {}.", e.what());
        response.ctx.ec = errc::common::parsing_failure;
        return response;
      }
      return response;
    }
    if (encoded.status_code == 400) {
      tao::json::value payload{};
      try {
        payload = utils::json::parse(encoded.body.data());
      } catch (const tao::pegtl::parse_error&) {
        response.ctx.ec = errc::common::parsing_failure;
        return response;
      }
      // RFC-58: an HTTP 400 is the caller's error. A 400 whose JSON body is not an object or whose
      // status/error fields are absent or non-string names no more specific error, so it completes
      // with invalid_argument (whereas 200, 404, and 429 report parsing_failure on mistyped
      // fields).
      if (!payload.is_object()) {
        response.ctx.ec = errc::common::invalid_argument;
        return response;
      }
      try {
        if (const auto* s = payload.find("status"); s != nullptr) {
          response.status = s->get_string();
        }
        if (const auto* e = payload.find("error"); e != nullptr) {
          response.error = e->get_string();
        }
      } catch (const std::exception&) {
        response.ctx.ec = errc::common::invalid_argument;
        return response;
      }
      if (response.error.find("index not found") != std::string::npos) {
        response.ctx.ec = errc::common::index_not_found;
        return response;
      }
      if (response.error.find("no planPIndexes for indexName") != std::string::npos) {
        response.ctx.ec = errc::search::index_not_ready;
        return response;
      }
      // Server 8.5 writes "pindex consistency", Server 8.0 "pindex_consistency".
      if (response.error.find("pindex_consistency mismatched partition") != std::string::npos ||
          response.error.find("pindex consistency mismatched partition") != std::string::npos) {
        response.ctx.ec = errc::search::consistency_mismatch;
        return response;
      }
      if (response.error.find("num_fts_indexes (active + pending)") != std::string::npos) {
        response.ctx.ec = errc::common::quota_limited;
        return response;
      }
      // RFC-58: a 400 not mapped above is invalid_argument.
      response.ctx.ec = errc::common::invalid_argument;
      return response;
    }
    if (encoded.status_code == 429) {
      std::string_view inspect_text = encoded.body.data();
      if (!encoded.body.data().empty()) {
        tao::json::value payload{};
        bool parsed_json = false;
        try {
          payload = utils::json::parse(encoded.body.data());
          parsed_json = true;
        } catch (const tao::pegtl::parse_error&) {
          // Plain-text 429 responses (for example "too many requests") are inspected as raw text
          // below so FTS backpressure remains retryable.
          parsed_json = false;
        }
        if (parsed_json) {
          if (!payload.is_object()) {
            response.ctx.ec = errc::common::parsing_failure;
            return response;
          }
          try {
            if (const auto* s = payload.find("status"); s != nullptr) {
              response.status = s->get_string();
            }
            if (const auto* e = payload.find("error"); e != nullptr) {
              response.error = e->get_string();
            }
          } catch (const std::exception&) {
            response.ctx.ec = errc::common::parsing_failure;
            return response;
          }
          if (!response.error.empty()) {
            inspect_text = response.error;
          }
        }
      }

      if (inspect_text.find("num_concurrent_requests") != std::string_view::npos ||
          inspect_text.find("num_queries_per_min") != std::string_view::npos ||
          inspect_text.find("ingress_mib_per_min") != std::string_view::npos ||
          inspect_text.find("egress_mib_per_min") != std::string_view::npos) {
        response.ctx.ec = errc::common::rate_limited;
        return response;
      }
      if (inspect_text.find("num_fts_indexes") != std::string_view::npos) {
        response.ctx.ec = errc::common::quota_limited;
        return response;
      }
    } else if (encoded.status_code == 503 && encoded.body.data().empty()) {
      response.ctx.ec = errc::common::service_not_available;
      return response;
    } else if (encoded.status_code == 404) {
      tao::json::value payload{};
      try {
        payload = utils::json::parse(encoded.body.data());
        if (!payload.is_object()) {
          response.ctx.ec = errc::common::parsing_failure;
          return response;
        }
        if (const auto* s = payload.find("status"); s != nullptr) {
          response.status = s->get_string();
        }
        if (const auto* e = payload.find("error"); e != nullptr) {
          response.error = e->get_string();
        }
      } catch (const std::exception&) {
        response.ctx.ec = errc::common::parsing_failure;
        return response;
      }
      response.ctx.ec = errc::common::feature_not_available;
      return response;
    }
    response.ctx.ec = errc::common::internal_server_failure;
  }
  return response;
}

auto
classify_search_retry(std::uint32_t http_status, std::error_code ec, bool empty_body)
  -> retry_reason
{
  if (http_status == 429) {
    if (ec == errc::common::rate_limited || ec == errc::common::quota_limited ||
        ec == errc::common::parsing_failure) {
      return retry_reason::do_not_retry;
    }
    return retry_reason::search_too_many_requests;
  }
  if (empty_body && http_status == 503) {
    return retry_reason::service_not_available;
  }
  return retry_reason::do_not_retry;
}
} // namespace couchbase::core::operations

namespace couchbase::core::io::http_traits
{
auto
response_retry_classifier<operations::search_request>::classify(
  const operations::search_request& /* request */,
  std::error_code transport_ec,
  const operations::search_request::encoded_response_type& encoded,
  const operations::search_request::response_type& response) -> http_retry_classification
{
  if (transport_ec || encoded.body.number_of_rows() > 0) {
    return {};
  }
  const auto reason = operations::classify_search_retry(
    encoded.status_code, response.ctx.ec, encoded.body.data().empty());
  return { reason, reason != retry_reason::do_not_retry };
}
} // namespace couchbase::core::io::http_traits
