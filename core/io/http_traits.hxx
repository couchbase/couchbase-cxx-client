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

#include "core/io/http_retry.hxx"

#include <system_error>
#include <type_traits>

namespace couchbase::core::io::http_traits
{
template<typename T>
struct supports_sticky_node : public std::false_type {
};

template<typename T>
inline constexpr bool supports_sticky_node_v = supports_sticky_node<T>::value;

template<typename T>
struct supports_readonly : public std::false_type {
};

template<typename T>
inline constexpr bool supports_readonly_v = supports_readonly<T>::value;

template<typename T>
struct always_idempotent : public std::false_type {
};

template<typename T>
inline constexpr bool always_idempotent_v = always_idempotent<T>::value;

template<typename T>
struct supports_retry_strategy : public std::false_type {
};

template<typename T>
inline constexpr bool supports_retry_strategy_v = supports_retry_strategy<T>::value;

template<typename Request>
[[nodiscard]] constexpr auto
is_idempotent(const Request& request) noexcept -> bool
{
  if constexpr (always_idempotent_v<Request>) {
    return true;
  } else if constexpr (supports_readonly_v<Request>) {
    return request.readonly;
  } else {
    return false;
  }
}

template<typename Request>
struct response_retry_classifier {
  [[nodiscard]] static auto classify(const Request& /* request */,
                                     std::error_code /* transport_ec */,
                                     const typename Request::encoded_response_type& /* encoded */,
                                     const typename Request::response_type& /* response */)
    -> http_retry_classification
  {
    return {};
  }
};

template<typename Request>
[[nodiscard]] auto
classify_response_retry(const Request& request,
                        std::error_code transport_ec,
                        const typename Request::encoded_response_type& encoded,
                        const typename Request::response_type& response)
  -> http_retry_classification
{
  return response_retry_classifier<Request>::classify(request, transport_ec, encoded, response);
}

} // namespace couchbase::core::io::http_traits
