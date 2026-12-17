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

// Reference cases demonstrating next_rows() usage for the two language-binding shapes:
//
//   * synchronous binding (Python sync, Ruby, PHP) -- core::query_stream runs on the binding's
//     background io_context thread while the application thread blocks once per batch and serves
//     individual rows from a local buffer.
//   * event-loop binding (Python asyncio, Node.js) -- core::query_stream delivers batches from the
//     SDK I/O thread onto the language event loop, where a local buffer serves rows without
//     scheduling a future or callback per row.

#include "framework/context.hxx"
#include "framework/test_registry.hxx"

#include "core/query_stream.hxx"
#include "test_helper_streaming.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>

#include <chrono>
#include <cstddef>
#include <deque>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
namespace utils = ::test::utils;

auto
wait_budget() -> std::chrono::milliseconds
{
  static const auto budget = scaled_budget(std::chrono::milliseconds{ 5000 });
  return budget;
}

auto
make_query_document(int row_count, bool trailing_error = false) -> std::string
{
  std::string doc = R"({"requestID":"r-wrap","signature":{"n":"number"},"results":[)";
  for (int i = 0; i < row_count; ++i) {
    if (i != 0) {
      doc += ',';
    }
    doc += R"({"n":)" + std::to_string(i) + "}";
  }
  if (trailing_error) {
    doc += R"(],"status":"fatal","errors":[{"code":5000,"msg":"boom"}]})";
  } else {
    doc += R"(],"status":"success","metrics":{"resultCount":)" + std::to_string(row_count) +
           R"(,"resultSize":100,"elapsedTime":"1ms","executionTime":"1ms"}})";
  }
  return doc;
}

// Background io_context owned by a language binding.
class binding_runtime
{
public:
  binding_runtime()
    : work_{ asio::make_work_guard(io_) }
    , thread_{ [this]() {
      io_.run();
    } }
  {
  }
  binding_runtime(const binding_runtime&) = delete;
  binding_runtime(binding_runtime&&) = delete;
  auto operator=(const binding_runtime&) -> binding_runtime& = delete;
  auto operator=(binding_runtime&&) -> binding_runtime& = delete;

  ~binding_runtime()
  {
    work_.reset();
    if (thread_.joinable()) {
      thread_.join();
    }
  }

  auto io() -> asio::io_context&
  {
    return io_;
  }

private:
  asio::io_context io_{};
  asio::executor_work_guard<asio::io_context::executor_type> work_;
  std::thread thread_;
};

// Synchronous binding adapter (Python sync, Ruby, PHP):
// pulls up to batch_size rows per cross-thread wait and serves rows locally between refills.
class sync_batch_cursor
{
public:
  sync_batch_cursor(couchbase::core::query_stream stream, std::size_t batch_size)
    : stream_{ std::move(stream) }
    , batch_size_{ batch_size }
  {
  }

  auto start() -> std::error_code
  {
    auto promise = std::make_shared<std::promise<std::error_code>>();
    auto future = promise->get_future();
    stream_.start([promise](std::error_code ec) {
      promise->set_value(ec);
    });
    assert_eq(future.wait_for(wait_budget()),
              std::future_status::ready,
              "stream start resolves within the wait budget");
    return future.get();
  }

  auto next() -> std::pair<std::optional<std::string>, std::error_code>
  {
    if (pos_ < batch_.size()) {
      return { std::move(batch_[pos_++]), {} };
    }
    if (ended_) {
      return { std::nullopt, terminal_ec_ };
    }

    using batch_result = std::pair<std::vector<std::string>, std::error_code>;
    auto promise = std::make_shared<std::promise<batch_result>>();
    auto future = promise->get_future();
    stream_.next_rows(batch_size_,
                      [promise](std::vector<std::string> rows, std::error_code ec) mutable {
                        promise->set_value({ std::move(rows), ec });
                      });
    assert_eq(future.wait_for(wait_budget()),
              std::future_status::ready,
              "next_rows resolves within the wait budget");
    auto [rows, ec] = future.get();
    ++batch_pulls_;

    if (rows.empty()) {
      ended_ = true;
      terminal_ec_ = ec;
      return { std::nullopt, ec };
    }
    batch_ = std::move(rows);
    pos_ = 1;
    return { std::move(batch_[0]), {} };
  }

  void cancel()
  {
    batch_.clear();
    pos_ = 0;
    stream_.cancel();
  }

  [[nodiscard]] auto batch_pulls() const -> std::size_t
  {
    return batch_pulls_;
  }

  [[nodiscard]] auto meta_data() const
    -> std::optional<couchbase::core::operations::query_response::query_meta_data>
  {
    return stream_.meta_data();
  }

  [[nodiscard]] auto error_details() const -> couchbase::core::query_stream_error_details
  {
    return stream_.error_details();
  }

private:
  couchbase::core::query_stream stream_;
  std::size_t batch_size_;
  std::vector<std::string> batch_{};
  std::size_t pos_{ 0 };
  std::size_t batch_pulls_{ 0 };
  bool ended_{ false };
  std::error_code terminal_ec_{};
};

// Event-loop binding state (Python asyncio, Node.js):
// bridges batches from the SDK I/O thread onto the language event loop via a single post per batch.
struct event_loop_consumer : std::enable_shared_from_this<event_loop_consumer> {
  using work_guard_type = asio::executor_work_guard<asio::io_context::executor_type>;

  asio::io_context& loop_io;
  couchbase::core::query_stream stream;
  std::size_t batch_size;
  bool pause_mid_batch;

  std::optional<work_guard_type> loop_work{};
  std::deque<std::string> local_queue{};
  std::vector<std::string> delivered{};
  std::size_t loop_handoffs{ 0 };
  std::size_t paused_turns{ 0 };
  bool ended{ false };
  std::error_code terminal_ec{};

  event_loop_consumer(asio::io_context& loop,
                      couchbase::core::query_stream s,
                      std::size_t max_batch,
                      bool pause_between_turns = false)
    : loop_io{ loop }
    , stream{ std::move(s) }
    , batch_size{ max_batch }
    , pause_mid_batch{ pause_between_turns }
    , loop_work{ asio::make_work_guard(loop) }
  {
  }

  void finish(std::error_code ec)
  {
    ended = true;
    terminal_ec = ec;
    loop_work.reset();
  }

  void start()
  {
    auto self = shared_from_this();
    stream.start([self](std::error_code ec) {
      asio::post(self->loop_io, [self, ec]() {
        if (ec) {
          self->finish(ec);
          return;
        }
        self->request_next_batch();
      });
    });
  }

  // Drains local rows on the event loop before requesting the next batch. When pause_mid_batch is
  // enabled, yields to the event loop once with rows still queued so backpressure stays paused
  // until the local queue empties.
  void drain_local_and_continue()
  {
    if (pause_mid_batch && local_queue.size() > 1) {
      const auto half = local_queue.size() / 2;
      for (std::size_t i = 0; i < half; ++i) {
        delivered.push_back(std::move(local_queue.front()));
        local_queue.pop_front();
      }
      ++paused_turns;
      const auto handoffs_before_pause = loop_handoffs;
      auto self = shared_from_this();
      asio::post(loop_io, [self, handoffs_before_pause]() {
        assert_eq(self->loop_handoffs,
                  handoffs_before_pause,
                  "no batch pull runs while the consumer pauses on local rows");
        while (!self->local_queue.empty()) {
          self->delivered.push_back(std::move(self->local_queue.front()));
          self->local_queue.pop_front();
        }
        if (!self->ended) {
          self->request_next_batch();
        }
      });
      return;
    }

    while (!local_queue.empty()) {
      delivered.push_back(std::move(local_queue.front()));
      local_queue.pop_front();
    }
    if (!ended) {
      request_next_batch();
    }
  }

  void request_next_batch()
  {
    auto self = shared_from_this();
    stream.next_rows(batch_size,
                     [self](std::vector<std::string> batch, std::error_code ec) mutable {
                       asio::post(self->loop_io, [self, batch = std::move(batch), ec]() mutable {
                         ++self->loop_handoffs;
                         if (batch.empty()) {
                           self->finish(ec);
                           return;
                         }
                         for (auto& row : batch) {
                           self->local_queue.push_back(std::move(row));
                         }
                         self->drain_local_and_continue();
                       });
                     });
  }
};

void
sync_binding_drains_all_rows_with_amortized_cross_thread_waits([[maybe_unused]] context& ctx)
{
  binding_runtime runtime{};
  constexpr int row_count = 200;
  constexpr std::size_t batch_size = 16;
  const std::string doc = make_query_document(row_count);
  auto body = utils::make_chunked_response_body(runtime.io(), doc, 512);
  sync_batch_cursor cursor{ couchbase::core::query_stream{ runtime.io(), std::move(body) },
                            batch_size };

  assert_eq(cursor.start(), std::error_code{}, "stream starts cleanly");

  std::vector<std::string> seen;
  seen.reserve(row_count);
  std::error_code terminal_ec{ make_error_code(std::errc::operation_in_progress) };
  while (true) {
    auto [row, ec] = cursor.next();
    if (!row.has_value()) {
      terminal_ec = ec;
      break;
    }
    assert_eq(ec, std::error_code{}, "every data row carries a falsy error code");
    seen.push_back(std::move(*row));
  }

  assert_eq(terminal_ec, std::error_code{}, "stream ends cleanly");
  assert_eq(seen.size(), std::size_t{ row_count }, "every row is delivered once");
  for (int i = 0; i < row_count; ++i) {
    assert_eq(seen[static_cast<std::size_t>(i)],
              R"({"n":)" + std::to_string(i) + "}",
              "rows preserve FIFO order across batched refills");
  }
  assert_true(cursor.batch_pulls() < std::size_t{ row_count },
              "cross-thread waits are amortized across multi-row batches");
  assert_true(cursor.meta_data().has_value(), "late metadata is available after terminal");
  assert_eq(cursor.meta_data()->status, "success", "reported trailer status");
}

void
sync_binding_early_break_cancels_cleanly_and_reports_request_canceled([[maybe_unused]] context& ctx)
{
  binding_runtime runtime{};
  constexpr int row_count = 2000;
  const std::string doc = make_query_document(row_count);

  couchbase::core::row_streamer_options opts{};
  opts.high_water_bytes = std::size_t{ 4 } * 1024;
  opts.low_water_bytes = std::size_t{ 1 } * 1024;
  auto body = utils::make_chunked_response_body(runtime.io(), doc, 256);
  sync_batch_cursor cursor{ couchbase::core::query_stream{ runtime.io(), std::move(body), opts },
                            /*batch_size*/ 16 };

  assert_eq(cursor.start(), std::error_code{}, "stream starts cleanly");

  std::vector<std::string> prefix;
  for (int i = 0; i < 5; ++i) {
    auto [row, ec] = cursor.next();
    assert_eq(ec, std::error_code{}, "prefix row arrives without error");
    assert_true(row.has_value(), "prefix row is populated");
    prefix.push_back(std::move(*row));
  }
  cursor.cancel();

  auto [after_cancel, cancel_ec] = cursor.next();
  assert_false(after_cancel.has_value(), "no row is delivered after cancel");
  assert_eq(cancel_ec,
            std::error_code{ couchbase::errc::common::request_canceled },
            "next() after cancel reports request_canceled");
  assert_eq(prefix.size(), std::size_t{ 5 }, "caller stopped after consuming the prefix");
  assert_eq(prefix[4], R"({"n":4})", "last consumed prefix row matches");
}

void
sync_binding_delivers_all_prior_rows_before_surfacing_trailing_error([[maybe_unused]] context& ctx)
{
  binding_runtime runtime{};
  constexpr int row_count = 20;
  const std::string doc = make_query_document(row_count, /*trailing_error*/ true);
  auto body = utils::make_cached_response_body(runtime.io(), doc);
  sync_batch_cursor cursor{ couchbase::core::query_stream{ runtime.io(), std::move(body) },
                            /*batch_size*/ 16 };

  assert_eq(cursor.start(), std::error_code{}, "stream starts cleanly before trailing error");

  std::vector<std::string> seen;
  std::error_code terminal_ec{};
  while (true) {
    auto [row, ec] = cursor.next();
    if (!row.has_value()) {
      terminal_ec = ec;
      break;
    }
    assert_eq(ec, std::error_code{}, "rows preceding the trailer carry no error");
    seen.push_back(std::move(*row));
  }

  assert_eq(seen.size(), std::size_t{ row_count }, "every row before the trailer is delivered");
  assert_ne(terminal_ec, std::error_code{}, "trailing query error surfaces at terminal");
  assert_eq(cursor.error_details().first_error_code,
            std::optional<std::uint64_t>{ 5000 },
            "trailer diagnostics are populated on the terminal error");
}

void
event_loop_binding_drains_batches_across_sdk_and_loop_threads([[maybe_unused]] context& ctx)
{
  binding_runtime sdk_runtime{};
  asio::io_context event_loop{};

  constexpr int row_count = 100;
  const std::string doc = make_query_document(row_count);
  auto body = utils::make_chunked_response_body(sdk_runtime.io(), doc, 512);
  auto consumer = std::make_shared<event_loop_consumer>(
    event_loop,
    couchbase::core::query_stream{ sdk_runtime.io(), std::move(body) },
    /*max_batch*/ 16,
    /*pause_between_turns*/ true);

  consumer->start();
  event_loop.run_for(wait_budget());
  if (!consumer->ended) {
    consumer->stream.cancel();
    consumer->loop_work.reset();
  }

  assert_true(consumer->ended, "event-loop consumer reaches the terminal");
  assert_eq(consumer->terminal_ec, std::error_code{}, "stream ends cleanly");
  assert_eq(consumer->delivered.size(), std::size_t{ row_count }, "every row is delivered once");
  for (int i = 0; i < row_count; ++i) {
    assert_eq(consumer->delivered[static_cast<std::size_t>(i)],
              R"({"n":)" + std::to_string(i) + "}",
              "rows remain in FIFO order across event-loop handoffs");
  }
  assert_true(consumer->paused_turns > 0, "consumer yielded mid-batch before requesting a refill");
  assert_true(consumer->loop_handoffs < std::size_t{ row_count },
              "batches reduce cross-loop posts below one per row");
  assert_true(consumer->stream.meta_data().has_value(), "late metadata is populated");
  assert_eq(consumer->stream.meta_data()->status, "success", "reported trailer status");
}

void
event_loop_binding_surfaces_trailing_error_after_draining_last_batch([[maybe_unused]] context& ctx)
{
  binding_runtime sdk_runtime{};
  asio::io_context event_loop{};

  constexpr int row_count = 20;
  const std::string doc = make_query_document(row_count, /*trailing_error*/ true);
  auto body = utils::make_cached_response_body(sdk_runtime.io(), doc);
  auto consumer = std::make_shared<event_loop_consumer>(
    event_loop, couchbase::core::query_stream{ sdk_runtime.io(), std::move(body) }, 16);

  consumer->start();
  event_loop.run_for(wait_budget());
  if (!consumer->ended) {
    consumer->stream.cancel();
    consumer->loop_work.reset();
  }

  assert_true(consumer->ended, "event-loop consumer reaches the terminal");
  assert_eq(consumer->delivered.size(),
            std::size_t{ row_count },
            "all rows in the final batch are yielded before the error");
  assert_ne(consumer->terminal_ec, std::error_code{}, "trailing query error surfaces at terminal");
  assert_eq(consumer->stream.error_details().first_error_code,
            std::optional<std::uint64_t>{ 5000 },
            "trailer diagnostics are populated on the terminal error");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(sync_binding_drains_all_rows_with_amortized_cross_thread_waits) },
      { CASE(sync_binding_early_break_cancels_cleanly_and_reports_request_canceled) },
      { CASE(sync_binding_delivers_all_prior_rows_before_surfacing_trailing_error) },
      { CASE(event_loop_binding_drains_batches_across_sdk_and_loop_threads) },
      { CASE(event_loop_binding_surfaces_trailing_error_after_draining_last_batch) },
    },
  };
}

} // namespace couchbase::test
