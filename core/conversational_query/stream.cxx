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

#include "stream.hxx"

#include "core/conversational_query/errors.hxx"
#include "core/error_context/query_json.hxx"
#include "core/utils/json.hxx"

#include <couchbase/error_codes.hxx>

#include <tao/json/value.hpp>

#include <atomic>
#include <mutex>
#include <utility>

namespace couchbase::core::conversational_query
{
namespace
{
auto
parse_or_null(const std::string& text) -> tao::json::value
{
  try {
    return utils::json::parse(text);
  } catch (const std::exception&) {
    return tao::json::null;
  }
}
} // namespace

void
merge_response_fields(const std::string& text, response_fields& into)
{
  if (!text.empty()) {
    read_response_fields(parse_or_null(text), into);
  }
}

class stream_impl : public std::enable_shared_from_this<stream_impl>
{
public:
  stream_impl(core::query_stream inner,
              std::optional<chat_operation> op,
              error_context::conversational_query ctx)
    : inner_{ std::move(inner) }
    , op_{ op }
    , ctx_{ std::move(ctx) }
  {
    merge_response_fields(inner_.raw_preamble(), fields_);
  }

  void next_row(
    utils::movable_function<void(std::optional<std::string>, std::error_code)>&& handler)
  {
    bool expected = false;
    if (!pull_in_flight_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
      return handler(std::nullopt, errc::common::invalid_argument);
    }
    inner_.next_row([self = shared_from_this(), handler = std::move(handler)](
                      std::optional<std::string> row, std::error_code ec) mutable {
      if (row) {
        self->pull_in_flight_.store(false, std::memory_order_release);
        return handler(std::move(row), {});
      }
      const auto terminal_ec = self->finish(ec);
      self->pull_in_flight_.store(false, std::memory_order_release);
      handler(std::nullopt, terminal_ec);
    });
  }

  void next_rows(std::size_t max_rows,
                 utils::movable_function<void(std::vector<std::string>, std::error_code)>&& handler)
  {
    if (max_rows == 0) {
      return handler({}, errc::common::invalid_argument);
    }
    bool expected = false;
    if (!pull_in_flight_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
      return handler({}, errc::common::invalid_argument);
    }
    inner_.next_rows(max_rows,
                     [self = shared_from_this(), handler = std::move(handler)](
                       std::vector<std::string> rows, std::error_code ec) mutable {
                       if (!rows.empty()) {
                         self->pull_in_flight_.store(false, std::memory_order_release);
                         return handler(std::move(rows), {});
                       }
                       const auto terminal_ec = self->finish(ec);
                       self->pull_in_flight_.store(false, std::memory_order_release);
                       handler({}, terminal_ec);
                     });
  }

  [[nodiscard]] auto fields() const -> response_fields
  {
    const std::scoped_lock lock{ mutex_ };
    return fields_;
  }

  [[nodiscard]] auto meta_data() const -> std::optional<operations::query_response::query_meta_data>
  {
    return inner_.meta_data();
  }

  [[nodiscard]] auto context() const -> error_context::conversational_query
  {
    const std::scoped_lock lock{ mutex_ };
    return ctx_;
  }

  void cancel()
  {
    inner_.cancel();
  }

private:
  // The terminal, mapped by map_conversational_error when the trailer was parsed. Runs on every
  // terminal pull; the inner stream re-delivers the same terminal, and the mapping is idempotent.
  auto finish(std::error_code ec) -> std::error_code
  {
    const auto meta = inner_.meta_data();
    const auto raw = inner_.raw_metadata();
    const std::scoped_lock lock{ mutex_ };
    if (raw) {
      merge_response_fields(raw.value(), fields_);
    }
    if (ec && meta) {
      ec = map_conversational_error(meta.value(), op_, ctx_.base.http_status);
    }
    ctx_.base.ec = ec;
    if (ec) {
      apply_error_details(ctx_.base, inner_.error_details());
    }
    return ec;
  }

  core::query_stream inner_;
  std::optional<chat_operation> op_;
  mutable std::mutex mutex_{};
  std::atomic_bool pull_in_flight_{ false };
  response_fields fields_{};
  error_context::conversational_query ctx_;
};

stream::stream(core::query_stream inner,
               std::optional<chat_operation> op,
               error_context::conversational_query ctx)
  : impl_{ std::make_shared<stream_impl>(std::move(inner), op, std::move(ctx)) }
{
}

void
stream::start(utils::movable_function<void(std::error_code)>&& on_ready)
{
  on_ready({});
}

auto
stream::fields() const -> response_fields
{
  if (!impl_) {
    return {};
  }
  return impl_->fields();
}

void
stream::next_row(
  utils::movable_function<void(std::optional<std::string>, std::error_code)>&& handler)
{
  if (!impl_) {
    return handler(std::nullopt, {});
  }
  impl_->next_row(std::move(handler));
}

void
stream::next_rows(
  std::size_t max_rows,
  utils::movable_function<void(std::vector<std::string>, std::error_code)>&& handler)
{
  if (max_rows == 0) {
    return handler({}, errc::common::invalid_argument);
  }
  if (!impl_) {
    return handler({}, {});
  }
  impl_->next_rows(max_rows, std::move(handler));
}

auto
stream::meta_data() const -> std::optional<operations::query_response::query_meta_data>
{
  if (!impl_) {
    return {};
  }
  return impl_->meta_data();
}

auto
stream::context() const -> error_context::conversational_query
{
  if (!impl_) {
    return {};
  }
  return impl_->context();
}

void
stream::cancel()
{
  if (impl_) {
    impl_->cancel();
  }
}

namespace
{
struct drain_state {
  stream source;
  buffered_result result{};
  utils::movable_function<void(buffered_result)> handler;
};

void
drain_next(std::shared_ptr<drain_state> state)
{
  constexpr std::size_t drain_batch_size = 64;
  auto source = state->source;
  source.next_rows(
    drain_batch_size, [state](std::vector<std::string> rows, std::error_code ec) mutable {
      if (!rows.empty()) {
        for (auto& row : rows) {
          state->result.rows.push_back(std::move(row));
        }
        return drain_next(std::move(state));
      }
      state->result.fields = state->source.fields();
      state->result.meta =
        state->source.meta_data().value_or(operations::query_response::query_meta_data{});
      state->result.ctx = state->source.context();
      state->result.ctx.base.ec = ec;
      const auto handler = std::move(state->handler);
      handler(std::move(state->result));
    });
}
} // namespace

void
drain(stream s, utils::movable_function<void(buffered_result)>&& handler)
{
  drain_next(std::make_shared<drain_state>(drain_state{ std::move(s), {}, std::move(handler) }));
}
} // namespace couchbase::core::conversational_query

auto
fmt::formatter<couchbase::core::error_context::conversational_query>::format(
  const couchbase::core::error_context::conversational_query& ctx,
  format_context& out) const -> format_context::iterator
{
  tao::json::value value = ctx.base;
  value["operation"] = ctx.operation;
  if (ctx.chat_id) {
    value["chat_id"] = ctx.chat_id.value();
  }
  if (ctx.owner) {
    value["owner"] = ctx.owner.value();
  }
  if (ctx.base.ec) {
    value["ec"] = ctx.base.ec.message();
  }
  return fmt::format_to(out.out(), "{}", couchbase::core::utils::json::generate(value));
}
