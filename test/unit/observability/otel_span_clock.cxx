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

#include <couchbase/tracing/otel_tracer.hxx>
#include <opentelemetry/trace/noop.h>
#include <opentelemetry/trace/tracer.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <vector>

namespace couchbase::test
{
namespace
{
class recording_otel_tracer final : public opentelemetry::trace::Tracer
{
public:
  std::vector<opentelemetry::trace::StartSpanOptions> started{};

  auto StartSpan(opentelemetry::nostd::string_view /* name */,
                 const opentelemetry::common::KeyValueIterable& /* attributes */,
                 const opentelemetry::trace::SpanContextKeyValueIterable& /* links */,
                 const opentelemetry::trace::StartSpanOptions& options) noexcept
    -> opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span> override
  {
    started.push_back(options);
    return opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span>{
      new opentelemetry::trace::NoopSpan{ nullptr }
    };
  }

#if OPENTELEMETRY_ABI_VERSION_NO == 1
  void ForceFlushWithMicroseconds(std::uint64_t /* timeout */) noexcept override
  {
  }

  void CloseWithMicroseconds(std::uint64_t /* timeout */) noexcept override
  {
  }
#endif
};

auto
system_ns(const opentelemetry::trace::StartSpanOptions& options) -> std::int64_t
{
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
           options.start_system_time.time_since_epoch())
    .count();
}

auto
steady_ns(const opentelemetry::trace::StartSpanOptions& options) -> std::int64_t
{
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
           options.start_steady_time.time_since_epoch())
    .count();
}

// Ends stay ordered only if both starts of a span are the same offset from the anchor.
void
assert_same_offset(const opentelemetry::trace::StartSpanOptions& anchor,
                   const opentelemetry::trace::StartSpanOptions& span,
                   const char* message)
{
  assert_eq(system_ns(span) - system_ns(anchor), steady_ns(span) - steady_ns(anchor), message);
}

// Regression: each span sampled its own system and steady start, so a child could be exported as
// ending after its parent (testParentSpanPrefix in FIT).
void
descendants_start_on_the_root_span_clock([[maybe_unused]] context& ctx)
{
  auto recorder = std::make_shared<recording_otel_tracer>();
  couchbase::tracing::otel_request_tracer tracer{
    opentelemetry::nostd::shared_ptr<opentelemetry::trace::Tracer>{ recorder }
  };

  auto root = tracer.start_span("root", nullptr);
  auto child = tracer.start_span("child", root);
  tracer.start_span("grandchild", child);

  assert_eq(recorder->started.size(), std::size_t{ 3 }, "three spans started");
  const auto& root_opts = recorder->started[0];
  assert_ne(system_ns(root_opts), std::int64_t{ 0 }, "root start_system_time set");
  assert_ne(steady_ns(root_opts), std::int64_t{ 0 }, "root start_steady_time set");
  assert_same_offset(root_opts, recorder->started[1], "child offset equal on both clocks");
  assert_same_offset(root_opts, recorder->started[2], "grandchild offset equal on both clocks");
}

void
child_of_wrapped_span_anchors_its_own_descendants([[maybe_unused]] context& ctx)
{
  auto recorder = std::make_shared<recording_otel_tracer>();
  couchbase::tracing::otel_request_tracer tracer{
    opentelemetry::nostd::shared_ptr<opentelemetry::trace::Tracer>{ recorder }
  };
  auto outer = tracer.wrap_span(opentelemetry::nostd::shared_ptr<opentelemetry::trace::Span>{
    new opentelemetry::trace::NoopSpan{ nullptr } });

  auto child = tracer.start_span("child", outer);
  tracer.start_span("grandchild", child);

  assert_eq(recorder->started.size(), std::size_t{ 2 }, "two spans started");
  assert_ne(system_ns(recorder->started[0]), std::int64_t{ 0 }, "child start_system_time set");
  assert_ne(steady_ns(recorder->started[0]), std::int64_t{ 0 }, "child start_steady_time set");
  assert_same_offset(
    recorder->started[0], recorder->started[1], "grandchild offset equal on both clocks");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(descendants_start_on_the_root_span_clock) },
      { CASE(child_of_wrapped_span_anchors_its_own_descendants) },
    },
  };
}
} // namespace couchbase::test
