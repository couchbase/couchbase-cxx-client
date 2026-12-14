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

#include <couchbase/tracing/request_tracer.hxx>

#include <opentelemetry/trace/tracer.h>

#include <chrono>
#include <optional>

namespace couchbase::tracing
{
class otel_request_span
  : public couchbase::tracing::request_span
  , public couchbase::tracing::boolean_tag_request_span
{
public:
  using couchbase::tracing::request_span::add_tag;

  explicit otel_request_span(opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span> span)
    : span_(std::move(span))
  {
  }
  void add_tag(const std::string& name, const std::string& value) override
  {
    span_->SetAttribute(name, value);
  }
  void add_tag(const std::string& name, uint64_t value) override
  {
    span_->SetAttribute(name, value);
  }
  void add_bool_tag(const std::string& name, bool value) override
  {
    span_->SetAttribute(name, value);
  }
  void end() override
  {
    span_->End();
  }
  auto wrapped_span() -> opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span>
  {
    return span_;
  }

private:
  friend class otel_request_tracer;

  struct clock_anchor {
    std::chrono::system_clock::time_point system;
    std::chrono::steady_clock::time_point steady;
  };

  otel_request_span(opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span> span,
                    clock_anchor anchor)
    : span_(std::move(span))
    , anchor_(anchor)
  {
  }

  opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span> span_;
  // The (system, steady) pair that the start times of this span's descendants are offset from.
  // Unset unless started by otel_request_tracer::start_span; its children then read a new anchor.
  std::optional<clock_anchor> anchor_{};
};

class otel_request_tracer : public couchbase::tracing::request_tracer
{
public:
  explicit otel_request_tracer(
    opentelemetry::nostd::shared_ptr<opentelemetry::trace::Tracer> tracer)
    : tracer_(std::move(tracer))
  {
  }

  auto start_span(std::string name, std::shared_ptr<couchbase::tracing::request_span> parent)
    -> std::shared_ptr<couchbase::tracing::request_span> override
  {
    const auto wrapped_parent = std::dynamic_pointer_cast<otel_request_span>(parent);
    opentelemetry::trace::StartSpanOptions opts;
    opts.kind = opentelemetry::trace::SpanKind::kClient;
    if (wrapped_parent) {
      opts.parent = wrapped_parent->wrapped_span()->GetContext();
    }
    // The OpenTelemetry SDK exports a span's end as its system start plus its steady duration.
    // Both starts are one offset from a shared anchor, so every span started under the same
    // anchored root ends on one timeline, and a child that ends first is exported inside its
    // parent. The offset is in system_clock ticks so that both starts round alike.
    const auto steady_now = std::chrono::steady_clock::now();
    const auto anchor =
      wrapped_parent && wrapped_parent->anchor_
        ? *wrapped_parent->anchor_
        : otel_request_span::clock_anchor{ std::chrono::system_clock::now(), steady_now };
    const auto offset =
      std::chrono::duration_cast<std::chrono::system_clock::duration>(steady_now - anchor.steady);
    opts.start_system_time = anchor.system + offset;
    opts.start_steady_time = anchor.steady + offset;
    return std::shared_ptr<otel_request_span>(
      new otel_request_span(tracer_->StartSpan(name, opts), anchor));
  }

  auto wrap_span(opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span> span)
    -> std::shared_ptr<couchbase::tracing::otel_request_span>
  {
    return std::make_shared<couchbase::tracing::otel_request_span>(std::move(span));
  }

private:
  opentelemetry::nostd::shared_ptr<opentelemetry::trace::Tracer> tracer_;
};
} // namespace couchbase::tracing
