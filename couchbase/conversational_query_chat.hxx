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

#include <couchbase/conversational_ask_options.hxx>
#include <couchbase/conversational_end_options.hxx>
#include <couchbase/conversational_meta_data.hxx>
#include <couchbase/conversational_pause_options.hxx>
#include <couchbase/conversational_query_chat_handle.hxx>
#include <couchbase/conversational_result.hxx>
#include <couchbase/conversational_resume_options.hxx>
#include <couchbase/conversational_stream_result.hxx>
#include <couchbase/error.hxx>

#include <functional>
#include <future>
#include <memory>
#include <string>
#include <utility>

namespace couchbase
{
#ifndef COUCHBASE_CXX_CLIENT_DOXYGEN
namespace core::impl
{
class chat_state;
class conversational_query_impl;
struct chat_access;
} // namespace core::impl
#endif

/**
 * A conversation with the Query service, created by conversational_query#begin_chat() or
 * conversational_query#attach_chat().
 *
 * A chat holds its handle and the model and credential it was created with. Copies share that
 * state. Operations may run concurrently without corrupting it, but their order is the
 * application's to serialise: when pause() and resume() race, the handle keeps the outcome of the
 * last one to complete that changed it from the handle it started with.
 *
 * On the Capella path, the Query service may reuse the chat's previous provider and model when a
 * turn or a summarising pause() omits both.
 *
 * After a successful end(), every operation and handle() fail with
 * errc::common::invalid_argument before sending anything.
 *
 * retry_strategy() on an operation's options overrides the cluster default retry strategy for
 * retryable pre-header transport and preamble errors. Chat operations retry on the Query node
 * selected for the operation (mid-stream errors after preamble delivery are not retried).
 *
 * @since 1.6.0
 * @committed
 */
class conversational_query_chat
{
public:
  /**
   * An ended chat.
   *
   * @since 1.6.0
   * @internal
   */
  conversational_query_chat() = default;

  /**
   * @since 1.6.0
   * @internal
   */
  conversational_query_chat(std::shared_ptr<core::impl::conversational_query_impl> impl,
                            std::shared_ptr<core::impl::chat_state> state);

  /**
   * Asks the chat a question and buffers the rows.
   *
   * @since 1.6.0
   * @committed
   */
  void ask(std::string prompt,
           const conversational_ask_options& options,
           conversational_handler&& handler) const;

  /**
   * Asks the chat a question and buffers the rows.
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto ask(std::string prompt, const conversational_ask_options& options = {}) const
    -> std::future<std::pair<error, conversational_result>>;

  /**
   * Asks the chat a question and streams the rows.
   *
   * @since 1.6.0
   * @committed
   */
  void ask_stream(std::string prompt,
                  const conversational_ask_options& options,
                  conversational_stream_handler&& handler) const;

  /**
   * Asks the chat a question and streams the rows.
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto ask_stream(std::string prompt,
                                const conversational_ask_options& options = {}) const
    -> std::future<std::pair<error, conversational_stream_result>>;

  /**
   * Pauses the chat. A paused chat keeps its history and can be resumed on any Query node.
   *
   * @since 1.6.0
   * @committed
   */
  void pause(const conversational_pause_options& options,
             conversational_meta_data_handler&& handler) const;

  /**
   * Pauses the chat. A paused chat keeps its history and can be resumed on any Query node.
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto pause(const conversational_pause_options& options = {}) const
    -> std::future<std::pair<error, conversational_meta_data>>;

  /**
   * Resumes a paused chat.
   *
   * @since 1.6.0
   * @committed
   */
  void resume(const conversational_resume_options& options,
              conversational_meta_data_handler&& handler) const;

  /**
   * Resumes a paused chat.
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto resume(const conversational_resume_options& options = {}) const
    -> std::future<std::pair<error, conversational_meta_data>>;

  /**
   * Ends the chat. After it succeeds, the chat and its copies refuse every operation.
   *
   * @since 1.6.0
   * @committed
   */
  void end(const conversational_end_options& options,
           conversational_meta_data_handler&& handler) const;

  /**
   * Ends the chat. After it succeeds, the chat and its copies refuse every operation.
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto end(const conversational_end_options& options = {}) const
    -> std::future<std::pair<error, conversational_meta_data>>;

  /**
   * The current handle, to save and pass to conversational_query#attach_chat() later. Fails with
   * errc::common::invalid_argument after a successful end().
   *
   * @since 1.6.0
   * @committed
   */
  [[nodiscard]] auto handle() const -> std::pair<error, conversational_query_chat_handle>;

private:
#ifndef COUCHBASE_CXX_CLIENT_DOXYGEN
  friend struct core::impl::chat_access;
#endif

  std::shared_ptr<core::impl::conversational_query_impl> impl_{};
  std::shared_ptr<core::impl::chat_state> state_{};
};

/**
 * The signature for the handler of conversational_query#begin_chat().
 *
 * @since 1.6.0
 * @committed
 */
using conversational_query_chat_handler = std::function<void(error, conversational_query_chat)>;
} // namespace couchbase
