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

#include "internal_conversational_stream_result.hxx"

#include "conversational_query.hxx"
#include "core/utils/binary.hxx"
#include "observability_recorder.hxx"

#include <couchbase/error_codes.hxx>

#include <optional>
#include <string>

namespace couchbase
{
internal_conversational_stream_result::internal_conversational_stream_result(
  core::conversational_query::stream stream,
  std::unique_ptr<core::impl::observability_recorder> recorder)
  : stream_{ std::make_shared<gate>(std::move(stream)) }
  , recorder_{ std::move(recorder) }
{
}

internal_conversational_stream_result::~internal_conversational_stream_result()
{
  cancel();
  stream_->close(errc::common::request_canceled);
}

void
internal_conversational_stream_result::close_with(const core::cluster& cluster)
{
  stream_->close_with(cluster, [weak = weak_from_this()]() {
    if (auto self = weak.lock()) {
      // Reads the stream, so it has to come before the stream is released.
      self->resolve(errc::network::cluster_closed);
    }
  });
}

void
internal_conversational_stream_result::cancel()
{
  resolve(errc::common::request_canceled);
  stream_->cancel();
}

auto
internal_conversational_stream_result::fields() const -> core::conversational_query::response_fields
{
  if (auto fields = stream_->read([](auto& s) {
        return s.fields();
      });
      fields) {
    return fields.value();
  }
  const std::scoped_lock lock{ mutex_ };
  return terminal_fields_;
}

void
internal_conversational_stream_result::resolve(std::error_code ec)
{
  struct snapshot {
    core::error_context::conversational_query ctx{};
    core::operations::query_response::query_meta_data meta{};
    core::conversational_query::response_fields fields{};
  };
  const auto state = stream_
                       ->read([](auto& s) {
                         return snapshot{ s.context(),
                                          s.meta_data().value_or(
                                            core::operations::query_response::query_meta_data{}),
                                          s.fields() };
                       })
                       .value_or(snapshot{});
  std::pair<error, conversational_meta_data> value{};
  if (ec) {
    auto ctx = state.ctx;
    ctx.base.ec = ec;
    value.first = core::impl::make_error(ctx);
  }
  value.second = core::impl::build_meta_data(state.meta, state.fields);

  std::vector<std::promise<std::pair<error, conversational_meta_data>>> to_satisfy{};
  {
    const std::scoped_lock lock{ mutex_ };
    if (terminal_reached_) {
      return;
    }
    terminal_reached_ = true;
    terminal_value_ = value;
    terminal_fields_ = state.fields;
    to_satisfy = std::move(pending_);
    pending_.clear();
  }
  for (auto& promise : to_satisfy) {
    promise.set_value(value);
  }
  if (recorder_) {
    recorder_->finish(state.ctx.base.retry_attempts, ec);
  }
}

auto
internal_conversational_stream_result::meta_data()
  -> std::future<std::pair<error, conversational_meta_data>>
{
  const std::scoped_lock lock{ mutex_ };
  std::promise<std::pair<error, conversational_meta_data>> promise;
  auto future = promise.get_future();
  if (terminal_reached_) {
    promise.set_value(terminal_value_);
  } else {
    pending_.push_back(std::move(promise));
  }
  return future;
}

void
internal_conversational_stream_result::next(conversational_row_handler&& handler)
{
  std::optional<error> terminal{};
  {
    // After the terminal, every call re-delivers it instead of pulling from the drained stream.
    // The handler runs outside the lock, because it may call back into this result.
    const std::scoped_lock lock{ mutex_ };
    if (terminal_reached_) {
      terminal = terminal_value_.first;
    }
  }
  if (terminal.has_value()) {
    return handler(std::move(terminal.value()), std::nullopt);
  }
  bool expected = false;
  if (!pull_in_flight_.compare_exchange_strong(expected, true)) {
    return handler(
      error{ errc::common::invalid_argument, "a previous next() call is still in flight" },
      std::nullopt);
  }
  stream_->pull([handler = std::move(handler), self = shared_from_this()](
                  std::optional<std::string> row, std::error_code ec) mutable {
    if (row.has_value()) {
      self->pull_in_flight_.store(false);
      return handler({}, conversational_row{ core::utils::to_binary(row.value()) });
    }
    // The gate stays closed: later calls are served from the terminal.
    self->resolve(ec);
    error terminal{};
    {
      const std::scoped_lock lock{ self->mutex_ };
      terminal = self->terminal_value_.first;
    }
    handler(std::move(terminal), std::nullopt);
  });
}

conversational_stream_result::conversational_stream_result(
  std::shared_ptr<internal_conversational_stream_result> internal)
  : internal_{ std::move(internal) }
{
}

void
conversational_stream_result::next(conversational_row_handler&& handler) const
{
  if (!internal_) {
    return handler({}, std::nullopt);
  }
  internal_->next(std::move(handler));
}

auto
conversational_stream_result::next() const
  -> std::future<std::pair<error, std::optional<conversational_row>>>
{
  const auto barrier =
    std::make_shared<std::promise<std::pair<error, std::optional<conversational_row>>>>();
  next([barrier](error err, std::optional<conversational_row> row) {
    barrier->set_value({ std::move(err), std::move(row) });
  });
  return barrier->get_future();
}

auto
conversational_stream_result::generated_statement() const -> std::optional<std::string>
{
  if (!internal_) {
    return {};
  }
  return internal_->fields().generated_statement;
}

auto
conversational_stream_result::request_tokens() const -> std::optional<conversational_token_usage>
{
  if (!internal_) {
    return {};
  }
  if (auto tokens = internal_->fields().request_tokens; tokens) {
    return core::impl::to_public(tokens.value());
  }
  return {};
}

auto
conversational_stream_result::chat_tokens() const -> std::optional<conversational_token_usage>
{
  if (!internal_) {
    return {};
  }
  if (auto tokens = internal_->fields().chat_tokens; tokens) {
    return core::impl::to_public(tokens.value());
  }
  return {};
}

auto
conversational_stream_result::meta_data() const
  -> std::future<std::pair<error, conversational_meta_data>>
{
  if (!internal_) {
    std::promise<std::pair<error, conversational_meta_data>> promise;
    promise.set_value({});
    return promise.get_future();
  }
  return internal_->meta_data();
}

void
conversational_stream_result::cancel() const
{
  if (internal_) {
    internal_->cancel();
  }
}
} // namespace couchbase
