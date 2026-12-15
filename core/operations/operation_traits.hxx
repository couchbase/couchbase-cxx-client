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

#include <type_traits>

namespace couchbase::core::operations
{
template<typename T>
struct is_compound_operation : public std::false_type {
};

template<typename T>
inline constexpr bool is_compound_operation_v = is_compound_operation<T>::value;

template<typename T>
struct is_cancellable_operation : public std::false_type {
};

template<typename T>
inline constexpr bool is_cancellable_operation_v = is_cancellable_operation<T>::value;

/**
 * Operations that pick the node to dispatch to themselves, instead of being
 * routed by the vbucket map alone.
 *
 * Specialize this only for a request that provides
 * @c resolve_route(const topology::configuration&, bool) returning an
 * @c std::optional<impl::replica_route_decision>, and a writable @c partition
 * member: that is the whole interface @c bucket::map_and_send() calls through
 * this trait. An empty optional declines self-routing for that request, and the
 * vbucket-map path routes it instead.
 */
template<typename T>
struct resolves_own_route : public std::false_type {
};

template<typename T>
inline constexpr bool resolves_own_route_v = resolves_own_route<T>::value;
} // namespace couchbase::core::operations
