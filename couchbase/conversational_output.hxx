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

namespace couchbase
{
/**
 * The kind of statement the model generates for a conversational query.
 *
 * @since 1.6.0
 * @committed
 */
enum class conversational_output {
  /**
   * A SQL++ statement.
   *
   * @since 1.6.0
   * @committed
   */
  sqlpp,

  /**
   * A SQL++ statement that uses Search (FTS) functions.
   *
   * @since 1.6.0
   * @committed
   */
  fts_sqlpp,

  /**
   * A JavaScript user-defined function.
   *
   * @since 1.6.0
   * @committed
   */
  js_udf,
};
} // namespace couchbase
