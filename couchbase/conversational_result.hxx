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
#include <couchbase/conversational_meta_data.hxx>
#include <couchbase/error.hxx>

#include <functional>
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
 * The buffered result of a conversational query or a chat turn.
 *
 * @since 1.6.0
 * @committed
 */
class conversational_result
{
public:
  /**
   * @since 1.6.0
   * @internal
   */
  conversational_result() = default;

  /**
   * @since 1.6.0
   * @internal
   */
  conversational_result(conversational_meta_data meta_data,
                        std::vector<codec::binary> rows,
                        std::optional<std::string> generated_statement)
    : meta_data_{ std::move(meta_data) }
    , rows_{ std::move(rows) }
    , generated_statement_{ std::move(generated_statement) }
  {
  }

  /**
   * @return the non-row part of the response
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto meta_data() const -> const conversational_meta_data&
  {
    return meta_data_;
  }

  /**
   * @return the statement the model generated, empty when the Query service reported none
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto generated_statement() const -> const std::optional<std::string>&
  {
    return generated_statement_;
  }

  /**
   * @return the rows of the executed statement, empty when it was not executed
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto rows_as_binary() const -> const std::vector<codec::binary>&
  {
    return rows_;
  }

  /**
   * Decodes each row with the serializer.
   *
   * @since 1.6.0
   * @committed
   */
  template<typename Serializer = codec::tao_json_serializer,
           typename Document = typename Serializer::document_type,
           std::enable_if_t<codec::is_serializer_v<Serializer>, bool> = true>
  [[nodiscard]] auto rows_as() const -> std::vector<Document>
  {
    std::vector<Document> rows;
    rows.reserve(rows_.size());
    for (const auto& row : rows_) {
      rows.emplace_back(Serializer::template deserialize<Document>(row));
    }
    return rows;
  }

private:
  conversational_meta_data meta_data_{};
  std::vector<codec::binary> rows_{};
  std::optional<std::string> generated_statement_{};
};

/**
 * The signature for the handler of conversational_query#query() and
 * conversational_query_chat#ask().
 *
 * @since 1.6.0
 * @committed
 */
using conversational_handler = std::function<void(error, conversational_result)>;
} // namespace couchbase
