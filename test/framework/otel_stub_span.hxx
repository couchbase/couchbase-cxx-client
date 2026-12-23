/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2026. Couchbase, Inc.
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

#include <couchbase/build_config.hxx>

#ifdef COUCHBASE_CXX_CLIENT_BUILD_OPENTELEMETRY
#include <opentelemetry/trace/span.h>
#include <opentelemetry/trace/span_context.h>

namespace couchbase::test
{
class stub_otel_span : public opentelemetry::trace::Span
{
public:
  void SetAttribute(opentelemetry::nostd::string_view /* key */,
                    const opentelemetry::common::AttributeValue& /* value */) noexcept override
  {
  }

  void AddEvent(opentelemetry::nostd::string_view /* name */) noexcept override
  {
  }

  void AddEvent(opentelemetry::nostd::string_view /* name */,
                opentelemetry::common::SystemTimestamp /* timestamp */) noexcept override
  {
  }

  void AddEvent(opentelemetry::nostd::string_view /* name */,
                opentelemetry::common::SystemTimestamp /* timestamp */,
                const opentelemetry::common::KeyValueIterable& /* attributes */) noexcept override
  {
  }

#if OPENTELEMETRY_ABI_VERSION_NO >= 2
  void AddLink(const opentelemetry::trace::SpanContext& /* target */,
               const opentelemetry::common::KeyValueIterable& /* attrs */) noexcept override
  {
  }

  void AddLinks(
    const opentelemetry::trace::SpanContextKeyValueIterable& /* links */) noexcept override
  {
  }
#endif

  void SetStatus(opentelemetry::trace::StatusCode /* code */,
                 opentelemetry::nostd::string_view /* description */) noexcept override
  {
  }

  void UpdateName(opentelemetry::nostd::string_view /* name */) noexcept override
  {
  }

  void End(const opentelemetry::trace::EndSpanOptions& /* options */) noexcept override
  {
  }

  [[nodiscard]] auto IsRecording() const noexcept -> bool override
  {
    return true;
  }

  [[nodiscard]] auto GetContext() const noexcept -> opentelemetry::trace::SpanContext override
  {
    return opentelemetry::trace::SpanContext::GetInvalid();
  }
};
} // namespace couchbase::test
#endif
