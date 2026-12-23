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

#include "framework/test_registry.hxx"

#include <couchbase/build_config.hxx>
#include <couchbase/tracing/request_span.hxx>

#ifdef COUCHBASE_CXX_CLIENT_BUILD_OPENTELEMETRY
#include "framework/otel_stub_span.hxx"

#include <couchbase/tracing/otel_tracer.hxx>
#include <opentelemetry/trace/span_context.h>
#include <opentelemetry/trace/trace_state.h>
#endif

#include <array>
#include <cstdint>
#include <memory>
#include <string>

namespace couchbase::test
{
namespace
{
class plain_request_span final : public couchbase::tracing::request_span
{
public:
  using couchbase::tracing::request_span::request_span;

  void add_tag(const std::string& /* name */, std::uint64_t /* value */) override
  {
  }
  void add_tag(const std::string& /* name */, const std::string& /* value */) override
  {
  }
  void end() override
  {
  }
};

class custom_w3c_span final
  : public couchbase::tracing::request_span
  , public couchbase::tracing::w3c_trace_context_span
{
public:
  custom_w3c_span(std::string name, std::string tp, std::string ts = {})
    : request_span(std::move(name))
    , traceparent_{ std::move(tp) }
    , tracestate_{ std::move(ts) }
  {
  }

  void add_tag(const std::string& /* name */, std::uint64_t /* value */) override
  {
  }
  void add_tag(const std::string& /* name */, const std::string& /* value */) override
  {
  }
  void end() override
  {
  }

  [[nodiscard]] auto traceparent() const -> std::string override
  {
    return traceparent_;
  }

  [[nodiscard]] auto tracestate() const -> std::string override
  {
    return tracestate_;
  }

private:
  std::string traceparent_;
  std::string tracestate_;
};

void
w3c_trace_context_mixin_is_optional_on_request_span([[maybe_unused]] context& ctx)
{
  const std::shared_ptr<couchbase::tracing::request_span> plain =
    std::make_shared<plain_request_span>("plain");
  assert_true(dynamic_cast<const couchbase::tracing::w3c_trace_context_span*>(plain.get()) ==
                nullptr,
              "legacy request_span does not implement w3c_trace_context_span");

  const std::shared_ptr<couchbase::tracing::request_span> custom =
    std::make_shared<custom_w3c_span>(
      "rpc", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "congo=t61rcWkgMzE");
  const auto* w3c = dynamic_cast<const couchbase::tracing::w3c_trace_context_span*>(custom.get());
  assert_true(w3c != nullptr, "custom span exposes w3c_trace_context_span mixin");
  assert_eq(w3c->traceparent(),
            std::string{ "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" },
            "traceparent returns configured value");
  assert_eq(
    w3c->tracestate(), std::string{ "congo=t61rcWkgMzE" }, "tracestate returns configured value");
}

#ifdef COUCHBASE_CXX_CLIENT_BUILD_OPENTELEMETRY
class fixed_context_otel_span final : public stub_otel_span
{
public:
  explicit fixed_context_otel_span(opentelemetry::trace::SpanContext context)
    : context_{ std::move(context) }
  {
  }

  [[nodiscard]] auto GetContext() const noexcept -> opentelemetry::trace::SpanContext override
  {
    return context_;
  }

private:
  opentelemetry::trace::SpanContext context_;
};

void
otel_request_span_formats_w3c_traceparent_and_tracestate([[maybe_unused]] context& ctx)
{
  const std::array<std::uint8_t, opentelemetry::trace::TraceId::kSize> trace_bytes{
    0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e, 0x47, 0x36,
  };
  const std::array<std::uint8_t, opentelemetry::trace::SpanId::kSize> span_bytes{
    0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7,
  };
  const opentelemetry::trace::TraceId trace_id{
    opentelemetry::nostd::span<const std::uint8_t, opentelemetry::trace::TraceId::kSize>{
      trace_bytes.data(), trace_bytes.size() }
  };
  const opentelemetry::trace::SpanId span_id{
    opentelemetry::nostd::span<const std::uint8_t, opentelemetry::trace::SpanId::kSize>{
      span_bytes.data(), span_bytes.size() }
  };

  {
    const auto trace_state = opentelemetry::trace::TraceState::FromHeader("rojo=00f067aa0ba902b7");
    const opentelemetry::trace::SpanContext sampled_ctx{
      trace_id,
      span_id,
      opentelemetry::trace::TraceFlags{ opentelemetry::trace::TraceFlags::kIsSampled },
      false,
      trace_state,
    };
    const auto wrapped = std::make_shared<couchbase::tracing::otel_request_span>(
      opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span>{
        std::make_shared<fixed_context_otel_span>(sampled_ctx) });
    const auto* w3c =
      dynamic_cast<const couchbase::tracing::w3c_trace_context_span*>(wrapped.get());
    assert_true(w3c != nullptr, "otel_request_span implements w3c_trace_context_span");
    assert_eq(w3c->traceparent(),
              std::string{ "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" },
              "sampled SpanContext formats W3C traceparent with flags 01");
    assert_eq(w3c->tracestate(),
              std::string{ "rojo=00f067aa0ba902b7" },
              "tracestate serializes TraceState entries");
  }

  {
    const opentelemetry::trace::SpanContext unsampled_ctx{
      trace_id,
      span_id,
      opentelemetry::trace::TraceFlags{ 0 },
      false,
    };
    const auto wrapped = std::make_shared<couchbase::tracing::otel_request_span>(
      opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span>{
        std::make_shared<fixed_context_otel_span>(unsampled_ctx) });
    assert_eq(wrapped->traceparent(),
              std::string{ "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00" },
              "unsampled SpanContext formats W3C traceparent with flags 00");
    assert_eq(wrapped->tracestate(), std::string{}, "default TraceState formats empty tracestate");
  }

  {
    const opentelemetry::trace::SpanContext high_flags_ctx{
      trace_id,
      span_id,
      opentelemetry::trace::TraceFlags{ 0xab },
      false,
      opentelemetry::nostd::shared_ptr<opentelemetry::trace::TraceState>{},
    };
    const auto wrapped = std::make_shared<couchbase::tracing::otel_request_span>(
      opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span>{
        std::make_shared<fixed_context_otel_span>(high_flags_ctx) });
    assert_eq(wrapped->traceparent(),
              std::string{ "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-ab" },
              "trace-flags nibbles >= 0x0a format in strictly lowercase hex");
    assert_eq(
      wrapped->tracestate(), std::string{}, "null trace_state pointer yields empty tracestate");
  }

  {
    const auto invalid_wrapped = std::make_shared<couchbase::tracing::otel_request_span>(
      opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span>{
        std::make_shared<fixed_context_otel_span>(
          opentelemetry::trace::SpanContext::GetInvalid()) });
    assert_eq(invalid_wrapped->traceparent(),
              std::string{},
              "invalid SpanContext yields empty traceparent");
    assert_eq(
      invalid_wrapped->tracestate(), std::string{}, "invalid SpanContext yields empty tracestate");

    const auto null_wrapped = std::make_shared<couchbase::tracing::otel_request_span>(
      opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span>{});
    assert_eq(null_wrapped->traceparent(), std::string{}, "null Span yields empty traceparent");
    assert_eq(null_wrapped->tracestate(), std::string{}, "null Span yields empty tracestate");
  }
}
#endif
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(w3c_trace_context_mixin_is_optional_on_request_span) },
#ifdef COUCHBASE_CXX_CLIENT_BUILD_OPENTELEMETRY
      { CASE(otel_request_span_formats_w3c_traceparent_and_tracestate) },
#endif
    },
  };
}
} // namespace couchbase::test
