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

#include "analytics_stream.hxx"

#include <couchbase/error_codes.hxx>

#include "core/io/http_error.hxx"
#include "core/operations/analytics_response_parsing.hxx"
#include "free_form_http_request.hxx"
#include "logger/logger.hxx"
#include "row_streamer.hxx"
#include "utils/json.hxx"
#include "utils/movable_function.hxx"

#include <tao/json/value.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

namespace couchbase::core
{
namespace
{
constexpr auto ANALYTICS_RESULTS_POINTER = "/results/^";

// Normalize a bounded-lexer failure (malformed / oversized JSON) to errc::common::parsing_failure,
// matching the buffered analytics_query() path and row_streamer's own truncated-body terminal, so
// the public streaming error contract is consistent.
auto
normalize_stream_error(std::error_code ec) -> std::error_code
{
  if (ec.category() == couchbase::core::impl::streaming_json_lexer_category()) {
    return errc::common::parsing_failure;
  }
  return ec;
}
} // namespace

namespace
{
// Lift the service-reported diagnostics out of a parsed preamble/trailer. Called for both sections,
// so whichever one carried the failure is what the error context ends up describing.
auto
extract_error_details(const operations::analytics_response::analytics_meta_data& meta,
                      std::string raw) -> stream_error_details
{
  stream_error_details details{};
  details.client_context_id = meta.client_context_id;
  // Retained whether or not the section reports an error: it becomes error_context::http_body,
  // which the buffered path fills for every response, and even an error-free envelope names the
  // request the service logged.
  details.raw = std::move(raw);
  if (!meta.errors.empty()) {
    details.first_error_code = meta.errors.front().code;
    details.first_error_message = meta.errors.front().message;
  }
  return details;
}
} // namespace

class analytics_stream_impl : public std::enable_shared_from_this<analytics_stream_impl>
{
public:
  analytics_stream_impl(asio::io_context& io,
                        http_response_body body,
                        row_streamer_options options,
                        std::uint32_t http_status)
    : streamer_{ io, std::move(body), ANALYTICS_RESULTS_POINTER, options }
    , http_status_{ http_status }
  {
  }
  analytics_stream_impl(const analytics_stream_impl&) = delete;
  analytics_stream_impl(analytics_stream_impl&&) = delete;
  auto operator=(const analytics_stream_impl&) -> analytics_stream_impl& = delete;
  auto operator=(analytics_stream_impl&&) -> analytics_stream_impl& = delete;

  // Runs with no handle left, no pull in flight and the preamble delivered: each pull, and start()
  // until the preamble, holds this object.
  //
  // Cancels unless a pull delivered the terminal of a completed JSON document. Without the cancel,
  // the read-ahead keeps the body and its session alive:
  //  - through a read in flight, until the idle timer fires or the cluster closes;
  //  - through a row send queued on a full channel, indefinitely.
  // The cancel stops the connection only while the body is still being read. A body read to its
  // end has already checked the connection in.
  //
  // After a completed document the read-ahead reads the trailing bytes and the connection is
  // checked in, or the idle timer ends the body.
  ~analytics_stream_impl()
  {
    if (!document_completed_) {
      streamer_.cancel();
    }
  }

  void start(utils::movable_function<void(std::error_code)>&& on_ready)
  {
    streamer_.start([self = shared_from_this(), on_ready = std::move(on_ready)](
                      std::string preamble, std::error_code ec) mutable {
      if (ec) {
        return on_ready(normalize_stream_error(
          io::invalid_argument_for_undecodable_400(ec, self->http_status_, {})));
      }
      operations::analytics_response::analytics_meta_data meta{};
      try {
        meta = operations::parse_analytics_meta(utils::json::parse(preamble));
      } catch (const std::exception&) {
        {
          // Keep the unparseable preamble: it is the only diagnostic there is for a malformed
          // response, and the buffered path reports the raw body in the same situation.
          const std::scoped_lock lock{ self->mutex_ };
          self->error_details_.raw = std::move(preamble);
        }
        return on_ready(io::invalid_argument_for_undecodable_400(
          errc::common::parsing_failure, self->http_status_, {}));
      }
      {
        const std::scoped_lock lock{ self->mutex_ };
        self->signature_ = meta.signature;
        self->error_details_ = extract_error_details(meta, std::move(preamble));
      }
      // An upfront error is rare for the streaming path (status/errors usually arrive in the
      // trailer). The preamble status is typically "running", so only surface an early error when
      // the preamble already carries error entries.
      std::error_code early_error{};
      if (!meta.errors.empty()) {
        early_error = operations::map_analytics_error(meta, self->http_status_);
      }
      on_ready(early_error);
    });
  }

  void next_row(
    utils::movable_function<void(std::optional<std::string>, std::error_code)>&& handler)
  {
    // Terminal-sticky: once the stream has ended, re-deliver the stored terminal on every
    // subsequent pull instead of issuing another receive that would park forever on the
    // drained-but-open row channel. The public handle guards this too, but a core::-direct consumer
    // (e.g. a wrapper) relies on this being safe.
    if (auto sticky_terminal = read_sticky_terminal()) {
      // Deliver outside the lock: the handler typically issues the next pull, which re-enters
      // next_row and would re-lock the non-recursive mutex_ and deadlock if invoked while held.
      return handler(std::nullopt, *sticky_terminal);
    }
    bool expected = false;
    if (!pull_in_flight_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
      return handler(std::nullopt, errc::common::invalid_argument);
    }
    streamer_.next_row([self = shared_from_this(),
                        handler = std::move(handler)](std::string row, std::error_code ec) mutable {
      if (!row.empty()) {
        self->pull_in_flight_.store(false, std::memory_order_release);
        return handler(std::move(row), {});
      }
      const auto terminal_ec = self->classify_and_latch_terminal(ec);
      handler(std::nullopt, terminal_ec);
    });
  }

  void next_rows(std::size_t max_rows,
                 utils::movable_function<void(std::vector<std::string>, std::error_code)>&& handler)
  {
    if (max_rows == 0) {
      return handler({}, errc::common::invalid_argument);
    }
    if (auto sticky_terminal = read_sticky_terminal()) {
      return handler({}, *sticky_terminal);
    }
    bool expected = false;
    if (!pull_in_flight_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
      return handler({}, errc::common::invalid_argument);
    }
    streamer_.next_rows(max_rows,
                        [self = shared_from_this(), handler = std::move(handler)](
                          std::vector<std::string> rows, std::error_code ec) mutable {
                          if (!rows.empty()) {
                            self->pull_in_flight_.store(false, std::memory_order_release);
                            return handler(std::move(rows), {});
                          }
                          const auto terminal_ec = self->classify_and_latch_terminal(ec);
                          handler({}, terminal_ec);
                        });
  }

  [[nodiscard]] auto signature() const -> std::optional<std::string>
  {
    const std::scoped_lock lock{ mutex_ };
    return signature_;
  }

  [[nodiscard]] auto meta_data() const
    -> std::optional<operations::analytics_response::analytics_meta_data>
  {
    const std::scoped_lock lock{ mutex_ };
    return meta_data_;
  }

  [[nodiscard]] auto error_details() const -> stream_error_details
  {
    const std::scoped_lock lock{ mutex_ };
    return error_details_;
  }

  auto set_deadline(std::chrono::time_point<std::chrono::steady_clock> deadline_tp)
    -> io::deadline_state
  {
    return streamer_.set_deadline(deadline_tp);
  }

  void cancel()
  {
    streamer_.cancel();
  }

private:
  [[nodiscard]] auto read_sticky_terminal() const -> std::optional<std::error_code>
  {
    const std::scoped_lock lock{ mutex_ };
    if (terminal_reached_) {
      return terminal_ec_;
    }
    return std::nullopt;
  }

  auto classify_and_latch_terminal(std::error_code ec) -> std::error_code
  {
    std::error_code terminal_ec{};
    if (ec) {
      // Normalize a mid-document lexer failure to parsing_failure, matching the buffered path.
      terminal_ec =
        normalize_stream_error(io::invalid_argument_for_undecodable_400(ec, http_status_, {}));
    } else if (auto raw_meta = streamer_.metadata(); !raw_meta.has_value()) {
      // A clean end without reconstructed metadata violates the row_streamer invariant; surface
      // it rather than silently reporting success with no metadata.
      CB_LOG_WARNING("analytics_stream: end reached but row_streamer returned no metadata");
      terminal_ec = errc::common::internal_server_failure;
    } else {
      try {
        auto meta = operations::parse_analytics_meta(utils::json::parse(raw_meta.value()));
        terminal_ec = operations::map_analytics_error(meta, http_status_);
        const std::scoped_lock lock{ mutex_ };
        // The trailer is where a request that failed part-way reports itself, so its diagnostics
        // supersede the preamble's for the terminal error.
        error_details_ = extract_error_details(meta, std::move(raw_meta.value()));
        meta_data_ = std::move(meta);
      } catch (const std::exception&) {
        terminal_ec =
          io::invalid_argument_for_undecodable_400(errc::common::parsing_failure, http_status_, {});
        const std::scoped_lock lock{ mutex_ };
        error_details_.raw = std::move(raw_meta.value());
      }
    }
    {
      const std::scoped_lock lock{ mutex_ };
      terminal_reached_ = true;
      terminal_ec_ = terminal_ec;
      document_completed_ = !ec;
    }
    return terminal_ec;
  }

  row_streamer streamer_;
  std::uint32_t http_status_{};
  mutable std::mutex mutex_{};
  std::atomic_bool pull_in_flight_{ false };
  std::optional<std::string> signature_{};
  std::optional<operations::analytics_response::analytics_meta_data> meta_data_{};
  stream_error_details error_details_{};
  // Terminal-sticky state (guarded by mutex_): once next_row reports the terminal, it is remembered
  // so every later pull re-delivers it instead of parking on the drained channel.
  bool terminal_reached_{ false };
  std::error_code terminal_ec_{};
  // Set when a pull delivers a terminal with no streamer error: the lexer completed the JSON
  // document. Written under mutex_. The destructor reads it unlocked: the release of the last
  // shared_ptr orders that read after every write.
  bool document_completed_{ false };
};

analytics_stream::analytics_stream(asio::io_context& io,
                                   http_response_body body,
                                   row_streamer_options options,
                                   std::uint32_t http_status)
  : impl_{ std::make_shared<analytics_stream_impl>(io, std::move(body), options, http_status) }
{
}

void
analytics_stream::start(utils::movable_function<void(std::error_code)>&& on_ready)
{
  impl_->start(std::move(on_ready));
}

void
analytics_stream::next_row(
  utils::movable_function<void(std::optional<std::string>, std::error_code)>&& handler)
{
  impl_->next_row(std::move(handler));
}

void
analytics_stream::next_rows(
  std::size_t max_rows,
  utils::movable_function<void(std::vector<std::string>, std::error_code)>&& handler)
{
  impl_->next_rows(max_rows, std::move(handler));
}

auto
analytics_stream::signature() const -> std::optional<std::string>
{
  return impl_->signature();
}

auto
analytics_stream::error_details() const -> stream_error_details
{
  return impl_->error_details();
}

auto
analytics_stream::meta_data() const
  -> std::optional<operations::analytics_response::analytics_meta_data>
{
  return impl_->meta_data();
}

auto
analytics_stream::set_deadline(std::chrono::time_point<std::chrono::steady_clock> deadline_tp)
  -> io::deadline_state
{
  return impl_->set_deadline(deadline_tp);
}

void
analytics_stream::cancel()
{
  impl_->cancel();
}
} // namespace couchbase::core
