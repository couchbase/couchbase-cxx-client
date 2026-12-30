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

#include "chat_state.hxx"
#include "conversational_query.hxx"
#include "core/conversational_query/handle.hxx"
#include "core/tracing/constants.hxx"
#include "observability_recorder.hxx"

#include <couchbase/conversational_query_chat.hxx>
#include <couchbase/conversational_query_chat_handle.hxx>
#include <couchbase/error_codes.hxx>

#include <future>
#include <utility>

namespace couchbase::core::impl
{
auto
chat_handle_access::to_core(const conversational_query_chat_handle& handle)
  -> conversational_query::chat_handle
{
  return { handle.chat_id_, handle.owner_ };
}

auto
chat_handle_access::from_core(conversational_query::chat_handle handle)
  -> conversational_query_chat_handle
{
  conversational_query_chat_handle out{};
  out.chat_id_ = std::move(handle.chat_id);
  out.owner_ = std::move(handle.owner);
  return out;
}

auto
chat_access::state(const conversational_query_chat& c) -> std::shared_ptr<chat_state>
{
  return c.state_;
}
} // namespace couchbase::core::impl

namespace couchbase
{
namespace cq = couchbase::core::conversational_query;

namespace
{
using snapshot_t = std::pair<cq::chat_handle, cq::model_inputs>;

// feature_not_available on couchbase2, then invalid_argument for an ended chat.
auto
begin_operation(const core::impl::conversational_query_impl& impl,
                const std::shared_ptr<core::impl::chat_state>& state)
  -> std::pair<std::error_code, snapshot_t>
{
  if (impl.couchbase2()) {
    return { errc::common::feature_not_available, {} };
  }
  if (!state) {
    return { errc::common::invalid_argument, {} };
  }
  return state->snapshot();
}

template<typename Request>
void
run_lifecycle(const std::shared_ptr<core::impl::conversational_query_impl>& impl,
              std::shared_ptr<core::impl::chat_state> state,
              std::unique_ptr<core::impl::observability_recorder> recorder,
              Request request,
              void (core::cluster::*dispatch)(Request, cq::lifecycle_handler&&) const,
              bool close_on_success,
              conversational_meta_data_handler&& handler)
{
  auto expected = request.handle;
  (impl->core().*
   dispatch)(std::move(request),
             [state = std::move(state),
              expected = std::move(expected),
              recorder = std::move(recorder),
              close_on_success,
              handler = std::move(handler)](cq::lifecycle_result result) mutable {
               recorder->finish(result.ctx.base.retry_attempts, result.ctx.base.ec);
               state->apply(expected, result.next_handle);
               if (close_on_success && !result.ctx.base.ec) {
                 state->close();
               }
               handler(core::impl::make_error(result.ctx),
                       core::impl::build_meta_data(std::move(result.meta), result.fields));
             });
}

} // namespace

auto
conversational_query_chat_handle::to_json() const -> std::string
{
  return cq::to_json(core::impl::chat_handle_access::to_core(*this));
}

auto
conversational_query_chat_handle::from_json(std::string_view json)
  -> std::pair<error, conversational_query_chat_handle>
{
  auto [ec, handle] = cq::chat_handle_from_json(json);
  if (ec) {
    return { error{ ec }, {} };
  }
  return { {}, core::impl::chat_handle_access::from_core(std::move(handle)) };
}

conversational_query_chat::conversational_query_chat(
  std::shared_ptr<core::impl::conversational_query_impl> impl,
  std::shared_ptr<core::impl::chat_state> state)
  : impl_{ std::move(impl) }
  , state_{ std::move(state) }
{
}

void
conversational_query_chat::ask(std::string prompt,
                               const conversational_ask_options& options,
                               conversational_handler&& handler) const
{
  if (!impl_) {
    return handler(error{ errc::common::invalid_argument }, {});
  }
  const auto built = options.build();
  auto recorder =
    impl_->recorder(core::tracing::operation::conversational_query_ask, built.parent_span);
  auto [ec, snapshot] = begin_operation(*impl_, state_);
  if (ec) {
    recorder->finish(ec);
    return handler(error{ ec }, {});
  }
  auto request = core::impl::build_request(std::move(snapshot.first),
                                           std::move(snapshot.second),
                                           std::move(prompt),
                                           built,
                                           recorder->operation_span());
  core::impl::run_buffered(
    std::move(recorder),
    [core = impl_->core(), request = std::move(request)](cq::stream_handler&& h) mutable {
      core.conversational_query_ask(std::move(request), std::move(h));
    },
    std::move(handler));
}

auto
conversational_query_chat::ask(std::string prompt, const conversational_ask_options& options) const
  -> std::future<std::pair<error, conversational_result>>
{
  return core::impl::as_future<conversational_result>([&](conversational_handler&& handler) {
    ask(std::move(prompt), options, std::move(handler));
  });
}

void
conversational_query_chat::ask_stream(std::string prompt,
                                      const conversational_ask_options& options,
                                      conversational_stream_handler&& handler) const
{
  if (!impl_) {
    return handler(error{ errc::common::invalid_argument }, {});
  }
  const auto built = options.build();
  auto recorder =
    impl_->recorder(core::tracing::operation::conversational_query_ask, built.parent_span);
  auto [ec, snapshot] = begin_operation(*impl_, state_);
  if (ec) {
    recorder->finish(ec);
    return handler(error{ ec }, {});
  }
  auto request = core::impl::build_request(std::move(snapshot.first),
                                           std::move(snapshot.second),
                                           std::move(prompt),
                                           built,
                                           recorder->operation_span());
  core::impl::run_streamed(
    impl_->core(),
    std::move(recorder),
    [core = impl_->core(), request = std::move(request)](cq::stream_handler&& h) mutable {
      core.conversational_query_ask(std::move(request), std::move(h));
    },
    std::move(handler));
}

auto
conversational_query_chat::ask_stream(std::string prompt,
                                      const conversational_ask_options& options) const
  -> std::future<std::pair<error, conversational_stream_result>>
{
  return core::impl::as_future<conversational_stream_result>(
    [&](conversational_stream_handler&& handler) {
      ask_stream(std::move(prompt), options, std::move(handler));
    });
}

void
conversational_query_chat::pause(const conversational_pause_options& options,
                                 conversational_meta_data_handler&& handler) const
{
  if (!impl_) {
    return handler(error{ errc::common::invalid_argument }, {});
  }
  const auto built = options.build();
  auto recorder =
    impl_->recorder(core::tracing::operation::conversational_query_pause, built.parent_span);
  auto [ec, snapshot] = begin_operation(*impl_, state_);
  if (ec) {
    recorder->finish(ec);
    return handler(error{ ec }, {});
  }
  auto request = core::impl::build_request(
    std::move(snapshot.first), std::move(snapshot.second), built, recorder->operation_span());
  run_lifecycle(impl_,
                state_,
                std::move(recorder),
                std::move(request),
                &core::cluster::conversational_query_pause,
                false,
                std::move(handler));
}

auto
conversational_query_chat::pause(const conversational_pause_options& options) const
  -> std::future<std::pair<error, conversational_meta_data>>
{
  return core::impl::as_future<conversational_meta_data>(
    [&](conversational_meta_data_handler&& handler) {
      pause(options, std::move(handler));
    });
}

void
conversational_query_chat::resume(const conversational_resume_options& options,
                                  conversational_meta_data_handler&& handler) const
{
  if (!impl_) {
    return handler(error{ errc::common::invalid_argument }, {});
  }
  const auto built = options.build();
  auto recorder =
    impl_->recorder(core::tracing::operation::conversational_query_resume, built.parent_span);
  auto [ec, snapshot] = begin_operation(*impl_, state_);
  if (ec) {
    recorder->finish(ec);
    return handler(error{ ec }, {});
  }
  auto request =
    core::impl::build_request(std::move(snapshot.first), built, recorder->operation_span());
  run_lifecycle(impl_,
                state_,
                std::move(recorder),
                std::move(request),
                &core::cluster::conversational_query_resume,
                false,
                std::move(handler));
}

auto
conversational_query_chat::resume(const conversational_resume_options& options) const
  -> std::future<std::pair<error, conversational_meta_data>>
{
  return core::impl::as_future<conversational_meta_data>(
    [&](conversational_meta_data_handler&& handler) {
      resume(options, std::move(handler));
    });
}

void
conversational_query_chat::end(const conversational_end_options& options,
                               conversational_meta_data_handler&& handler) const
{
  if (!impl_) {
    return handler(error{ errc::common::invalid_argument }, {});
  }
  const auto built = options.build();
  auto recorder =
    impl_->recorder(core::tracing::operation::conversational_query_end, built.parent_span);
  auto [ec, snapshot] = begin_operation(*impl_, state_);
  if (ec) {
    recorder->finish(ec);
    return handler(error{ ec }, {});
  }
  auto request =
    core::impl::build_request(std::move(snapshot.first), built, recorder->operation_span());
  run_lifecycle(impl_,
                state_,
                std::move(recorder),
                std::move(request),
                &core::cluster::conversational_query_end,
                true,
                std::move(handler));
}

auto
conversational_query_chat::end(const conversational_end_options& options) const
  -> std::future<std::pair<error, conversational_meta_data>>
{
  return core::impl::as_future<conversational_meta_data>(
    [&](conversational_meta_data_handler&& handler) {
      end(options, std::move(handler));
    });
}

auto
conversational_query_chat::handle() const -> std::pair<error, conversational_query_chat_handle>
{
  if (!state_) {
    return { error{ errc::common::invalid_argument }, {} };
  }
  auto [ec, snapshot] = state_->snapshot();
  if (ec) {
    return { error{ ec }, {} };
  }
  return { {}, core::impl::chat_handle_access::from_core(std::move(snapshot.first)) };
}
} // namespace couchbase
