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
#include <couchbase/error.hxx>

#include <functional>
#include <optional>
#include <type_traits>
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
 * One row of a streamed conversational query result.
 *
 * @since 1.6.0
 * @committed
 */
class conversational_row
{
public:
  /**
   * @since 1.6.0
   * @internal
   */
  conversational_row() = default;

  /**
   * @since 1.6.0
   * @internal
   */
  explicit conversational_row(codec::binary content)
    : content_{ std::move(content) }
  {
  }

  /**
   * Decodes the row with the serializer. Decoding a default-constructed row throws the
   * serializer's parse exception.
   *
   * @since 1.6.0
   * @committed
   */
  template<typename Serializer = codec::tao_json_serializer,
           typename Document = typename Serializer::document_type,
           std::enable_if_t<codec::is_serializer_v<Serializer>, bool> = true>
  [[nodiscard]] auto content_as() const -> Document
  {
    return Serializer::template deserialize<Document>(content_);
  }

  /**
   * @return the row as JSON bytes
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto content_as_binary() const -> const codec::binary&
  {
    return content_;
  }

private:
  codec::binary content_{};
};

/**
 * The signature for the handler of conversational_stream_result#next(). It receives
 * `({}, row)` for a row, `({}, {})` at the end of the stream, and `(error, {})` when the stream
 * ended with an error.
 *
 * @since 1.6.0
 * @committed
 */
using conversational_row_handler = std::function<void(error, std::optional<conversational_row>)>;
} // namespace couchbase
