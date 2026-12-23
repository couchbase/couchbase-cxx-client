/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2024. Couchbase, Inc.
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

#include "tracer_wrapper.hxx"

#include "constants.hxx"
#include "core/logger/logger.hxx"
#include "noop_tracer.hxx"
#include "threshold_logging_tracer.hxx"

namespace couchbase::core::tracing
{
tracer_wrapper::tracer_wrapper(std::shared_ptr<couchbase::tracing::request_tracer> tracer,
                               std::shared_ptr<cluster_label_listener> label_listener)
  : tracer_{ std::move(tracer) }
  , is_threshold_tracer_{ std::dynamic_pointer_cast<threshold_logging_tracer>(tracer_) != nullptr }
  , emits_rpc_spans_{ tracer_ != nullptr && !is_threshold_tracer_ &&
                      std::dynamic_pointer_cast<noop_tracer>(tracer_) == nullptr }
  , cluster_label_listener_{ std::move(label_listener) }
{
}

void
tracer_wrapper::start()
{
  tracer_->start();
}

void
tracer_wrapper::stop()
{
  tracer_->stop();
}

auto
tracer_wrapper::create_span(std::string span_name,
                            std::shared_ptr<couchbase::tracing::request_span> parent_span)
  -> std::shared_ptr<couchbase::tracing::request_span>
{
  auto span = tracer_->start_span(std::move(span_name), std::move(parent_span));
  if (is_threshold_tracer_ || !span->uses_tags()) {
    return span;
  }

  span->add_tag(attributes::common::system, "couchbase");

  if (cluster_label_listener_) {
    auto [cluster_name, cluster_uuid] = cluster_label_listener_->cluster_labels();
    if (cluster_name) {
      span->add_tag(attributes::common::cluster_name, cluster_name.value());
    }
    if (cluster_uuid) {
      span->add_tag(attributes::common::cluster_uuid, cluster_uuid.value());
    }
  }

  return span;
}

auto
tracer_wrapper::emits_rpc_spans() const noexcept -> bool
{
  return emits_rpc_spans_;
}

auto
tracer_wrapper::create_rpc_span(std::string_view full_method,
                                std::shared_ptr<couchbase::tracing::request_span> parent_span)
  -> std::shared_ptr<couchbase::tracing::request_span>
{
  if (!emits_rpc_spans_ || !parent_span) {
    return {};
  }
  if (!full_method.empty() && full_method.front() == '/') {
    full_method.remove_prefix(1);
  }
  auto span = tracer_->start_span(std::string{ full_method }, std::move(parent_span));
  if (!span || !span->uses_tags()) {
    return span;
  }
  span->add_tag(attributes::rpc::system, "grpc");
  if (const auto slash = full_method.find('/');
      slash != std::string_view::npos && slash > 0 && slash + 1 < full_method.size()) {
    span->add_tag(attributes::rpc::service, std::string{ full_method.substr(0, slash) });
    span->add_tag(attributes::rpc::method, std::string{ full_method.substr(slash + 1) });
  }
  return span;
}

auto
tracer_wrapper::wrapped() -> std::shared_ptr<couchbase::tracing::request_tracer>
{
  return tracer_;
}

auto
tracer_wrapper::create(std::shared_ptr<couchbase::tracing::request_tracer> tracer,
                       std::shared_ptr<cluster_label_listener> label_listener)
  -> std::shared_ptr<tracer_wrapper>
{
  return std::make_shared<tracer_wrapper>(std::move(tracer), std::move(label_listener));
}
} // namespace couchbase::core::tracing
