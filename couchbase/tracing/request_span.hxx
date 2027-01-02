/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2021 Couchbase, Inc.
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

#include <cinttypes>
#include <memory>
#include <string>
#include <type_traits>

namespace couchbase::tracing
{
class request_span
{
public:
  request_span() = default;
  request_span(const request_span& other) = default;
  request_span(request_span&& other) = default;
  auto operator=(const request_span& other) -> request_span& = default;
  auto operator=(request_span&& other) -> request_span& = default;
  virtual ~request_span() = default;

  explicit request_span(std::string name)
    : name_(std::move(name))
  {
  }
  request_span(std::string name, std::shared_ptr<request_span> parent)
    : name_(std::move(name))
    , parent_(std::move(parent))
  {
  }
  virtual void add_tag(const std::string& name, std::uint64_t value) = 0;
  virtual void add_tag(const std::string& name, const std::string& value) = 0;

  template<typename T, std::enable_if_t<std::is_same_v<std::remove_cv_t<T>, bool>, int> = 0>
  void add_tag(const std::string& name, T value);
  /**
   * SDK invokes this method when the span finishes. It runs on an SDK I/O thread or on an
   * application thread. That includes the thread about to deliver an operation's result or
   * timeout. A dispatch span's end() can run concurrently with or after its parent span's end().
   * An implementation must not wait on I/O or on the operation's completion callback.
   */
  virtual void end() = 0;

  [[nodiscard]] auto name() const -> const std::string&
  {
    return name_;
  }

  [[nodiscard]] virtual auto parent() const -> std::shared_ptr<request_span>
  {
    return parent_;
  }

  [[nodiscard]] virtual auto uses_tags() const -> bool
  {
    return true;
  }

  /**
   * Efficiently record the dispatch operation identifier (the request opaque) without formatting it
   * to a string on the hot path.
   *
   * The default implementation returns false, which tells the SDK to record the identifier as a
   * regular string tag via add_tag() instead — so external tracer implementations are unaffected.
   * Built-in spans may override this to capture the raw value and defer the (rarely needed)
   * formatting until the span is actually reported.
   *
   * @return true if the span captured the identifier; false to request the string-tag fallback.
   */
  [[nodiscard]] virtual auto try_set_dispatch_operation_id(std::uint32_t /* opaque */) -> bool
  {
    return false;
  }

  /**
   * Efficiently record the local connection identifier of a dispatch span without materializing a
   * tag-name string on the hot path.
   *
   * Like try_set_dispatch_operation_id(), the default returns false so the SDK records the value as
   * a regular string tag and external tracer implementations are unaffected.
   *
   * @return true if the span captured the identifier; false to request the string-tag fallback.
   */
  [[nodiscard]] virtual auto try_set_dispatch_local_id(const std::string& /* local_id */) -> bool
  {
    return false;
  }

  /**
   * Efficiently record the result metadata of a dispatch span (server processing time and the peer
   * socket) in a single call, without materializing tag-name strings on the hot path.
   *
   * The default returns false so the SDK falls back to regular string tags (omitting
   * couchbase.server_duration when no server-duration frame arrived, in which case
   * server_duration_us is 0) and external tracer implementations are unaffected.
   *
   * @return true if the span captured the metadata; false to request the string-tag fallback.
   */
  [[nodiscard]] virtual auto try_set_dispatch_result(std::uint64_t /* server_duration_us */,
                                                     const std::string& /* peer_address */,
                                                     std::uint16_t /* peer_port */) -> bool
  {
    return false;
  }

private:
  std::string name_{};
  std::shared_ptr<request_span> parent_{ nullptr };
};

class boolean_tag_request_span
{
public:
  boolean_tag_request_span() = default;
  boolean_tag_request_span(const boolean_tag_request_span& other) = default;
  boolean_tag_request_span(boolean_tag_request_span&& other) = default;
  auto operator=(const boolean_tag_request_span& other) -> boolean_tag_request_span& = default;
  auto operator=(boolean_tag_request_span&& other) -> boolean_tag_request_span& = default;
  virtual ~boolean_tag_request_span() = default;

  virtual void add_bool_tag(const std::string& name, bool value) = 0;
};

/**
 * Optional mixin for request_span implementations that expose W3C Trace Context headers for
 * outbound transport propagation (for example gRPC metadata on couchbase2://).
 */
class w3c_trace_context_span
{
public:
  w3c_trace_context_span() = default;
  w3c_trace_context_span(const w3c_trace_context_span& other) = default;
  w3c_trace_context_span(w3c_trace_context_span&& other) = default;
  auto operator=(const w3c_trace_context_span& other) -> w3c_trace_context_span& = default;
  auto operator=(w3c_trace_context_span&& other) -> w3c_trace_context_span& = default;
  virtual ~w3c_trace_context_span() = default;

  [[nodiscard]] virtual auto traceparent() const -> std::string = 0;

  [[nodiscard]] virtual auto tracestate() const -> std::string
  {
    return {};
  }
};

template<typename T, std::enable_if_t<std::is_same_v<std::remove_cv_t<T>, bool>, int>>
inline void
request_span::add_tag(const std::string& name, T value)
{
  if (!uses_tags()) {
    return;
  }
  if (auto* bool_span = dynamic_cast<boolean_tag_request_span*>(this); bool_span != nullptr) {
    bool_span->add_bool_tag(name, value);
  } else {
    add_tag(name, value ? std::uint64_t{ 1 } : std::uint64_t{ 0 });
  }
}
} // namespace couchbase::tracing
