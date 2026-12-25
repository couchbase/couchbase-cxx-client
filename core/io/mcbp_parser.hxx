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

#pragma once

#include "mcbp_message.hxx"

#include <cstddef>
#include <iterator>

namespace couchbase::core::io
{
struct mcbp_parser {
  static constexpr std::size_t default_max_uncompressed_size{ std::size_t{ 64 } * 1024U * 1024U };

  explicit mcbp_parser(std::size_t max_uncompressed_size = default_max_uncompressed_size)
    : max_uncompressed_size_{ max_uncompressed_size }
  {
  }

  enum class result {
    ok,
    need_data,
    failure
  };

  template<typename Iterator>
  void feed(Iterator begin, Iterator end)
  {
    buf.insert(buf.end(), begin, end);
  }

  void reset()
  {
    buf.clear();
    read_offset_ = 0;
  }

  [[nodiscard]] auto max_uncompressed_size() const -> std::size_t
  {
    return max_uncompressed_size_;
  }

  [[nodiscard]] static auto max_allowed_snappy_uncompressed_length(std::size_t compressed_size,
                                                                   std::size_t prefix_size,
                                                                   std::size_t max_body_capacity,
                                                                   std::size_t configured_limit)
    -> std::size_t;

  auto next(mcbp_message& msg) -> result;

  std::vector<std::byte> buf;
  std::size_t read_offset_{ 0 };

private:
  std::size_t max_uncompressed_size_;
};
} // namespace couchbase::core::io
