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

#include <couchbase/collection.hxx>

#include <string>
#include <utility>

namespace couchbase
{
/**
 * A collection the model may query, named by bucket, scope and collection. Sent as one SQL++
 * keyspace path with each name quoted separately, so a bucket name containing a dot stays one
 * name. Names must be non-empty and must not contain backticks; operations reject invalid
 * keyspaces locally with errc::common::invalid_argument.
 *
 * @since 1.6.0
 * @committed
 */
class conversational_keyspace
{
public:
  /**
   * @param bucket_name the bucket
   * @param scope_name the scope in the bucket
   * @param collection_name the collection in the scope
   *
   * @since 1.6.0
   * @committed
   */
  conversational_keyspace(std::string bucket_name,
                          std::string scope_name,
                          std::string collection_name)
    : bucket_name_{ std::move(bucket_name) }
    , scope_name_{ std::move(scope_name) }
    , collection_name_{ std::move(collection_name) }
  {
  }

  /**
   * Takes the names of an existing collection. Performs no I/O.
   *
   * @param collection the collection the model may query
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] static auto from_collection(const collection& collection) -> conversational_keyspace
  {
    return { collection.bucket_name(), collection.scope_name(), collection.name() };
  }

  /**
   * @return the bucket name
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto bucket_name() const -> const std::string&
  {
    return bucket_name_;
  }

  /**
   * @return the scope name
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto scope_name() const -> const std::string&
  {
    return scope_name_;
  }

  /**
   * @return the collection name
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto collection_name() const -> const std::string&
  {
    return collection_name_;
  }

private:
  std::string bucket_name_;
  std::string scope_name_;
  std::string collection_name_;
};
} // namespace couchbase
