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

#include <memory>
#include <string>
#include <vector>

namespace test::utils
{
/**
 * An OpenAI chat-completions endpoint for the Query service's `slm` provider to call.
 *
 * Listens on 0.0.0.0 at an ephemeral port and answers every POST with a chat completion whose
 * `choices[0].message.content` is the configured content and whose `usage` is
 * `{prompt_tokens:11, completion_tokens:7, total_tokens:18}`. Each connection serves one request.
 * Listens on IPv4 only.
 */
class mock_llm
{
public:
  /** The content every reply carries until reply_with() changes it. */
  static const std::string default_content;

  /**
   * The path every endpoint() starts with. The prefix must not appear in an allowlist entry a
   * person writes; setup prunes entries of this shape.
   */
  static const std::string path_prefix;

  /** @param advertised_host the address of this host as the server reaches it */
  explicit mock_llm(std::string advertised_host);
  mock_llm(const mock_llm&) = delete;
  auto operator=(const mock_llm&) -> mock_llm& = delete;
  ~mock_llm();

  /** origin() + path_prefix + `v1/chat/completions` */
  [[nodiscard]] auto endpoint() const -> std::string;
  /** `http://<advertised_host>:<port>` */
  [[nodiscard]] auto origin() const -> std::string;

  void reply_with(std::string content);

  /** The bodies of the requests received so far, in arrival order. */
  [[nodiscard]] auto requests() const -> std::vector<std::string>;

  /**
   * Requests answered 400 and left out of requests(): framing other than one valid Content-Length
   * (absent, malformed, oversized, or chunked), or a handler that threw.
   */
  [[nodiscard]] auto protocol_errors() const -> std::vector<std::string>;

private:
  struct impl;
  std::unique_ptr<impl> impl_;
};
} // namespace test::utils
