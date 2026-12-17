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

#include <couchbase/conversational_attach_chat_options.hxx>
#include <couchbase/conversational_begin_chat_options.hxx>
#include <couchbase/conversational_keyspace.hxx>
#include <couchbase/conversational_query_chat.hxx>
#include <couchbase/conversational_query_chat_handle.hxx>
#include <couchbase/conversational_query_options.hxx>
#include <couchbase/conversational_result.hxx>
#include <couchbase/conversational_stream_result.hxx>
#include <couchbase/error.hxx>

#include <future>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace couchbase
{
#ifndef COUCHBASE_CXX_CLIENT_DOXYGEN
namespace core::impl
{
class conversational_query_impl;
} // namespace core::impl
#endif

/**
 * Natural language queries and chats over the Query service, returned by
 * cluster#conversational_query(). The Query service generates a SQL++ statement from the prompt
 * with a model, and may execute it.
 *
 * Keyspaces are given as conversational_keyspace values, built from names or from an existing
 * collection without I/O.
 *
 * On a `couchbase2://` cluster every operation, attach_chat() included, fails with
 * errc::common::feature_not_available before sending anything.
 *
 * @since 1.6.0
 * @committed
 */
class conversational_query
{
public:
  /**
   * @since 1.6.0
   * @internal
   */
  explicit conversational_query(std::shared_ptr<core::impl::conversational_query_impl> impl);

  /**
   * Runs a one-shot, read-only conversational query and buffers the rows.
   *
   * @param prompt the question, sent verbatim
   * @param keyspaces the keyspaces the model may query; an empty list or a keyspace with an empty
   *   name or backtick fails with errc::common::invalid_argument
   *
   * @since 1.6.0
   * @committed
   */
  void query(std::string prompt,
             std::vector<conversational_keyspace> keyspaces,
             const conversational_query_options& options,
             conversational_handler&& handler) const;

  /**
   * Runs a one-shot, read-only conversational query and buffers the rows.
   *
   * @param prompt the question, sent verbatim
   * @param keyspaces the keyspaces the model may query; an empty list or a keyspace with an empty
   *   name or backtick fails with errc::common::invalid_argument
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto query(std::string prompt,
                           std::vector<conversational_keyspace> keyspaces,
                           const conversational_query_options& options = {}) const
    -> std::future<std::pair<error, conversational_result>>;

  /**
   * Runs a one-shot, read-only conversational query and streams the rows.
   *
   * @param prompt the question, sent verbatim
   * @param keyspaces the keyspaces the model may query; an empty list or a keyspace with an empty
   *   name or backtick fails with errc::common::invalid_argument
   *
   * @since 1.6.0
   * @committed
   */
  void query_stream(std::string prompt,
                    std::vector<conversational_keyspace> keyspaces,
                    const conversational_query_options& options,
                    conversational_stream_handler&& handler) const;

  /**
   * Runs a one-shot, read-only conversational query and streams the rows.
   *
   * @param prompt the question, sent verbatim
   * @param keyspaces the keyspaces the model may query; an empty list or a keyspace with an empty
   *   name or backtick fails with errc::common::invalid_argument
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto query_stream(std::string prompt,
                                  std::vector<conversational_keyspace> keyspaces,
                                  const conversational_query_options& options = {}) const
    -> std::future<std::pair<error, conversational_stream_result>>;

  /**
   * Begins a chat over the keyspaces. The model and credential in the options are checked before
   * anything is sent, and an invalid combination fails with errc::common::invalid_argument.
   *
   * @param keyspaces the keyspaces the model may query; an empty list or a keyspace with an empty
   *   name or backtick fails with errc::common::invalid_argument
   *
   * @since 1.6.0
   * @committed
   */
  void begin_chat(std::vector<conversational_keyspace> keyspaces,
                  const conversational_begin_chat_options& options,
                  conversational_query_chat_handler&& handler) const;

  /**
   * Begins a chat over the keyspaces. The model and credential in the options are checked before
   * anything is sent, and an invalid combination fails with errc::common::invalid_argument.
   *
   * @param keyspaces the keyspaces the model may query; an empty list or a keyspace with an empty
   *   name or backtick fails with errc::common::invalid_argument
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto begin_chat(std::vector<conversational_keyspace> keyspaces,
                                const conversational_begin_chat_options& options = {}) const
    -> std::future<std::pair<error, conversational_query_chat>>;

  /**
   * Continues a chat from a saved handle. Sends nothing. The model and credential in the options
   * are checked, and an invalid combination fails with errc::common::invalid_argument.
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto attach_chat(const conversational_query_chat_handle& handle,
                                 const conversational_attach_chat_options& options = {}) const
    -> std::pair<error, conversational_query_chat>;

private:
  std::shared_ptr<core::impl::conversational_query_impl> impl_;
};
} // namespace couchbase
