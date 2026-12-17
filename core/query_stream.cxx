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

#include "query_stream.hxx"

#include <couchbase/error_codes.hxx>

#include "core/io/http_error.hxx"
#include "core/operations/query_response_parsing.hxx"
#include "free_form_http_request.hxx"
#include "logger/logger.hxx"
#include "row_streamer.hxx"
#include "utils/json.hxx"
#include "utils/movable_function.hxx"

#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <tao/json/value.hpp>

#include <algorithm>
#include <atomic>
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
constexpr auto N1QL_RESULTS_POINTER = "/results/^";

// The bounded streaming lexer surfaces malformed- or oversized-JSON failures as
// errc::streaming_json_lexer::* codes. The buffered query() path normalizes any body-parse failure
// to errc::common::parsing_failure (document_query.cxx), and so does row_streamer's own
// truncated-body terminal; normalize the lexer codes here too so the public streaming error
// contract matches the buffered one (a consumer matching parsing_failure never silently misses a
// malformed response).
auto
normalize_stream_error(std::error_code ec) -> std::error_code
{
  if (ec.category() == couchbase::core::impl::streaming_json_lexer_category()) {
    return errc::common::parsing_failure;
  }
  return ec;
}
} // namespace

// Abstract backing for a query_stream. Two implementations: one that lazily pulls rows off a live
// socket (streaming_query_stream_impl), and one that replays an already-buffered response without
// re-parsing it (buffered_query_stream_impl), used for the prepared-statement path.
class query_stream_impl
{
public:
  query_stream_impl() = default;
  query_stream_impl(const query_stream_impl&) = delete;
  query_stream_impl(query_stream_impl&&) = delete;
  auto operator=(const query_stream_impl&) -> query_stream_impl& = delete;
  auto operator=(query_stream_impl&&) -> query_stream_impl& = delete;
  virtual ~query_stream_impl() = default;

  virtual void start(utils::movable_function<void(std::error_code)>&& on_ready) = 0;
  virtual void next_row(
    utils::movable_function<void(std::optional<std::string>, std::error_code)>&& handler) = 0;
  virtual void next_rows(
    std::size_t max_rows,
    utils::movable_function<void(std::vector<std::string>, std::error_code)>&& handler) = 0;
  [[nodiscard]] virtual auto signature() const -> std::optional<std::string> = 0;
  [[nodiscard]] virtual auto raw_preamble() const -> std::string = 0;
  [[nodiscard]] virtual auto raw_metadata() const -> std::optional<std::string> = 0;
  [[nodiscard]] virtual auto meta_data() const
    -> std::optional<operations::query_response::query_meta_data> = 0;
  [[nodiscard]] virtual auto error_details() const -> query_stream_error_details = 0;
  virtual auto set_deadline(std::chrono::time_point<std::chrono::steady_clock> deadline_tp)
    -> io::deadline_state = 0;
  virtual void cancel() = 0;
};

namespace
{
// Lift the service-reported diagnostics out of a parsed preamble/trailer. Called for both sections,
// so whichever one carried the failure is what the error context ends up describing.
auto
extract_error_details(const operations::query_response::query_meta_data& meta, std::string raw)
  -> query_stream_error_details
{
  query_stream_error_details details{};
  details.client_context_id = meta.client_context_id;
  // Retained whether or not the section reports an error: it becomes error_context::http_body,
  // which the buffered path fills for every response, and even an error-free envelope names the
  // request the service logged.
  details.raw = std::move(raw);
  if (meta.errors && !meta.errors->empty()) {
    details.first_error_code = meta.errors->front().code;
    details.first_error_message = meta.errors->front().message;
    details.first_error_reason_code = meta.errors->front().reason;
    details.first_error_reason_message = meta.errors->front().reason_message.value_or("");
  }
  return details;
}
} // namespace

namespace
{
class streaming_query_stream_impl
  : public query_stream_impl
  , public std::enable_shared_from_this<streaming_query_stream_impl>
{
public:
  streaming_query_stream_impl(asio::io_context& io,
                              http_response_body body,
                              row_streamer_options options,
                              std::uint32_t http_status,
                              bool keep_raw_sections)
    : streamer_{ io, std::move(body), N1QL_RESULTS_POINTER, options }
    , http_status_{ http_status }
    , keep_raw_sections_{ keep_raw_sections }
  {
  }
  streaming_query_stream_impl(const streaming_query_stream_impl&) = delete;
  streaming_query_stream_impl(streaming_query_stream_impl&&) = delete;
  auto operator=(const streaming_query_stream_impl&) -> streaming_query_stream_impl& = delete;
  auto operator=(streaming_query_stream_impl&&) -> streaming_query_stream_impl& = delete;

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
  ~streaming_query_stream_impl() override
  {
    if (!document_completed_) {
      streamer_.cancel();
    }
  }

  void start(utils::movable_function<void(std::error_code)>&& on_ready) override
  {
    streamer_.start([self = shared_from_this(), on_ready = std::move(on_ready)](
                      std::string preamble, std::error_code ec) mutable {
      if (ec) {
        return on_ready(normalize_stream_error(
          io::invalid_argument_for_undecodable_400(ec, self->http_status_, {})));
      }
      if (self->keep_raw_sections_) {
        const std::scoped_lock lock{ self->mutex_ };
        self->raw_preamble_ = preamble;
      }
      operations::query_response::query_meta_data meta{};
      try {
        meta = operations::parse_query_meta(utils::json::parse(preamble));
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
      // trailer). Mirror the analytics preamble check and gate on error entries rather than status:
      // a benign non-success preamble status (e.g. "running") would otherwise be handed to
      // map_query_error, whose no-errors fallback reports an error — a spurious
      // error. Checking errors also surfaces a genuine preamble error now rather than one next()
      // call later.
      std::error_code early_error{};
      if (meta.errors && !meta.errors->empty()) {
        early_error = operations::map_query_error(meta, self->http_status_);
      }
      on_ready(early_error);
    });
  }

  void next_row(
    utils::movable_function<void(std::optional<std::string>, std::error_code)>&& handler) override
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

  void next_rows(
    std::size_t max_rows,
    utils::movable_function<void(std::vector<std::string>, std::error_code)>&& handler) override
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

  [[nodiscard]] auto signature() const -> std::optional<std::string> override
  {
    const std::scoped_lock lock{ mutex_ };
    return signature_;
  }

  [[nodiscard]] auto raw_preamble() const -> std::string override
  {
    const std::scoped_lock lock{ mutex_ };
    return raw_preamble_;
  }

  [[nodiscard]] auto raw_metadata() const -> std::optional<std::string> override
  {
    const std::scoped_lock lock{ mutex_ };
    return raw_metadata_;
  }

  [[nodiscard]] auto meta_data() const
    -> std::optional<operations::query_response::query_meta_data> override
  {
    const std::scoped_lock lock{ mutex_ };
    return meta_data_;
  }

  [[nodiscard]] auto error_details() const -> query_stream_error_details override
  {
    const std::scoped_lock lock{ mutex_ };
    return error_details_;
  }

  auto set_deadline(std::chrono::time_point<std::chrono::steady_clock> deadline_tp)
    -> io::deadline_state override
  {
    return streamer_.set_deadline(deadline_tp);
  }

  void cancel() override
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
      CB_LOG_WARNING("query_stream: end reached but row_streamer returned no metadata");
      terminal_ec = errc::common::internal_server_failure;
    } else {
      if (keep_raw_sections_) {
        const std::scoped_lock lock{ mutex_ };
        raw_metadata_ = raw_meta;
      }
      try {
        auto meta = operations::parse_query_meta(utils::json::parse(raw_meta.value()));
        terminal_ec = operations::map_query_error(meta, http_status_);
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
  bool keep_raw_sections_{ false };
  mutable std::mutex mutex_{};
  std::atomic_bool pull_in_flight_{ false };
  std::optional<std::string> signature_{};
  std::string raw_preamble_{};
  std::optional<std::string> raw_metadata_{};
  std::optional<operations::query_response::query_meta_data> meta_data_{};
  query_stream_error_details error_details_{};
  // Terminal-sticky state (guarded by mutex_): once next_row reports the terminal, it is remembered
  // so every later pull re-delivers it instead of parking on the drained channel.
  bool terminal_reached_{ false };
  std::error_code terminal_ec_{};
  // Set when a pull delivers a terminal with no streamer error: the lexer completed the JSON
  // document. Written under mutex_. The destructor reads it unlocked: the release of the last
  // shared_ptr orders that read after every write.
  bool document_completed_{ false };
};

// Replays an already-buffered query_response as a stream without any JSON re-parsing: the rows are
// already row-JSON strings and the metadata is already parsed. Used for the prepared-statement
// (adhoc == false) path, which must run buffered but presents the uniform streaming handle.
class buffered_query_stream_impl
  : public query_stream_impl
  , public std::enable_shared_from_this<buffered_query_stream_impl>
{
public:
  buffered_query_stream_impl(asio::io_context& io,
                             std::vector<std::string> rows,
                             operations::query_response::query_meta_data meta)
    : io_{ io }
    , rows_{ std::move(rows) }
    , meta_{ std::move(meta) }
  {
  }

  void start(utils::movable_function<void(std::error_code)>&& on_ready) override
  {
    // The whole response is already in hand; there is no preamble to parse. Any query error is
    // delivered at the terminal (mirroring the streaming path's trailing-error semantics).
    asio::post(io_, [self = shared_from_this(), on_ready = std::move(on_ready)]() mutable {
      on_ready({});
    });
  }

  void next_row(
    utils::movable_function<void(std::optional<std::string>, std::error_code)>&& handler) override
  {
    bool expected = false;
    if (!pull_in_flight_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
      return handler(std::nullopt, errc::common::invalid_argument);
    }
    // Post the delivery so a consumer that pulls the next row from within its handler does not
    // recurse synchronously through a large buffered result and overflow the stack.
    asio::post(io_, [self = shared_from_this(), handler = std::move(handler)]() mutable {
      if (self->cancelled_) {
        self->pull_in_flight_.store(false, std::memory_order_release);
        return handler(std::nullopt, errc::common::request_canceled);
      }
      if (self->index_ < self->rows_.size()) {
        // Each buffered row is consumed at most once, so hand it to the handler by move rather than
        // copying what can be a large prepared-statement result out of the vector.
        auto row = std::move(self->rows_[self->index_++]);
        self->pull_in_flight_.store(false, std::memory_order_release);
        return handler(std::move(row), {});
      }
      self->pull_in_flight_.store(false, std::memory_order_release);
      return handler(std::nullopt, operations::map_query_error(self->meta_));
    });
  }

  void next_rows(
    std::size_t max_rows,
    utils::movable_function<void(std::vector<std::string>, std::error_code)>&& handler) override
  {
    if (max_rows == 0) {
      return handler({}, errc::common::invalid_argument);
    }
    bool expected = false;
    if (!pull_in_flight_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
      return handler({}, errc::common::invalid_argument);
    }
    asio::post(io_, [self = shared_from_this(), max_rows, handler = std::move(handler)]() mutable {
      if (self->cancelled_) {
        self->pull_in_flight_.store(false, std::memory_order_release);
        return handler({}, errc::common::request_canceled);
      }
      if (self->index_ < self->rows_.size()) {
        const auto remaining = self->rows_.size() - self->index_;
        const auto count = std::min(max_rows, remaining);
        std::vector<std::string> batch;
        batch.reserve(count);
        for (std::size_t i = 0; i < count; ++i) {
          batch.push_back(std::move(self->rows_[self->index_++]));
        }
        self->pull_in_flight_.store(false, std::memory_order_release);
        return handler(std::move(batch), {});
      }
      self->pull_in_flight_.store(false, std::memory_order_release);
      return handler({}, operations::map_query_error(self->meta_));
    });
  }

  [[nodiscard]] auto signature() const -> std::optional<std::string> override
  {
    return meta_.signature;
  }

  [[nodiscard]] auto raw_preamble() const -> std::string override
  {
    return {};
  }

  [[nodiscard]] auto raw_metadata() const -> std::optional<std::string> override
  {
    return {};
  }

  [[nodiscard]] auto meta_data() const
    -> std::optional<operations::query_response::query_meta_data> override
  {
    return meta_;
  }

  [[nodiscard]] auto error_details() const -> query_stream_error_details override
  {
    // The response was parsed by the buffered path, so there is no raw JSON left to report; the
    // service's error itself still is.
    return extract_error_details(meta_, {});
  }

  auto set_deadline(std::chrono::time_point<std::chrono::steady_clock> /* deadline_tp */)
    -> io::deadline_state override
  {
    // The prepared-statement path replays a buffered response. There is no socket to reclaim and
    // next_row() always completes, so a deadline has nothing to bound.
    return io::deadline_state::body_already_ended;
  }

  void cancel() override
  {
    cancelled_ = true;
  }

private:
  asio::io_context& io_;
  std::vector<std::string> rows_;
  operations::query_response::query_meta_data meta_;
  std::size_t index_{ 0 };
  // cancel() may be called from the consumer thread while the posted delivery reads it on the io
  // thread, so it must be atomic. index_/rows_ are only touched on the io thread (posted handlers).
  std::atomic_bool cancelled_{ false };
  std::atomic_bool pull_in_flight_{ false };
};
} // namespace

query_stream::query_stream(asio::io_context& io,
                           http_response_body body,
                           row_streamer_options options,
                           std::uint32_t http_status,
                           bool keep_raw_sections)
  : impl_{ std::make_shared<streaming_query_stream_impl>(io,
                                                         std::move(body),
                                                         options,
                                                         http_status,
                                                         keep_raw_sections) }
{
}

query_stream::query_stream(asio::io_context& io,
                           std::vector<std::string> rows,
                           operations::query_response::query_meta_data meta)
  : impl_{ std::make_shared<buffered_query_stream_impl>(io, std::move(rows), std::move(meta)) }
{
}

void
query_stream::start(utils::movable_function<void(std::error_code)>&& on_ready)
{
  impl_->start(std::move(on_ready));
}

auto
query_stream::error_details() const -> query_stream_error_details
{
  return impl_->error_details();
}

void
query_stream::next_row(
  utils::movable_function<void(std::optional<std::string>, std::error_code)>&& handler)
{
  impl_->next_row(std::move(handler));
}

void
query_stream::next_rows(
  std::size_t max_rows,
  utils::movable_function<void(std::vector<std::string>, std::error_code)>&& handler)
{
  impl_->next_rows(max_rows, std::move(handler));
}

auto
query_stream::signature() const -> std::optional<std::string>
{
  return impl_->signature();
}

auto
query_stream::raw_preamble() const -> std::string
{
  return impl_->raw_preamble();
}

auto
query_stream::raw_metadata() const -> std::optional<std::string>
{
  return impl_->raw_metadata();
}

auto
query_stream::meta_data() const -> std::optional<operations::query_response::query_meta_data>
{
  return impl_->meta_data();
}

auto
query_stream::set_deadline(std::chrono::time_point<std::chrono::steady_clock> deadline_tp)
  -> io::deadline_state
{
  return impl_->set_deadline(deadline_tp);
}

void
query_stream::cancel()
{
  impl_->cancel();
}
} // namespace couchbase::core
