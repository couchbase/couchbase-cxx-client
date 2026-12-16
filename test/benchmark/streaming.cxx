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

#include "bench_registry.hxx"

#include "core/free_form_http_request.hxx"
#include "core/query_stream.hxx"
#include "core/row_streamer.hxx"

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>

#include <cstddef>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test::bench
{
namespace
{
constexpr std::size_t bench_row_count = 1000;
constexpr std::size_t bench_chunk_size = 16384;

auto
query_response(std::size_t row_count) -> std::string
{
  std::string body =
    R"({"requestID":"9739203f-9cd5-45cd-8e3a-31c27407d66a","clientContextID":"2067c2c25c32545c",)"
    R"("signature":{"*":"*"},"results":[)";
  body.reserve(row_count * 96 + 256);
  for (std::size_t i = 0; i < row_count; ++i) {
    if (i > 0) {
      body += ',';
    }
    body += R"({"id":"bench::)" + std::to_string(i) + R"(","type":"row","value":{"n":)" +
            std::to_string(i) + R"(,"tags":["a","b","c"],"text":"lorem ipsum dolor sit amet"}})";
  }
  body += R"(],"status":"success","metrics":{"elapsedTime":"1.234567ms",)"
          R"("executionTime":"1.112233ms","resultCount":)" +
          std::to_string(row_count) + R"(,"resultSize":)" + std::to_string(row_count * 90) +
          R"(,"serviceLoad":2}})";
  return body;
}

struct drain_counts {
  std::size_t rows{ 0 };
  std::size_t bytes{ 0 };
  std::error_code ec{};
  bool ended{ false };
};

void
pump_single(core::row_streamer& streamer, drain_counts& counts)
{
  streamer.next_row([&streamer, &counts](std::string row, std::error_code ec) {
    if (ec || row.empty()) {
      counts.ec = ec;
      counts.ended = true;
      return;
    }
    ++counts.rows;
    counts.bytes += row.size();
    do_not_optimize(row);
    pump_single(streamer, counts);
  });
}

void
pump_batched(core::row_streamer& streamer, std::size_t batch_size, drain_counts& counts)
{
  streamer.next_rows(
    batch_size,
    [&streamer, batch_size, &counts](std::vector<std::string> batch, std::error_code ec) {
      if (ec || batch.empty()) {
        counts.ec = ec;
        counts.ended = true;
        return;
      }
      counts.rows += batch.size();
      for (const auto& row : batch) {
        counts.bytes += row.size();
      }
      do_not_optimize(batch);
      pump_batched(streamer, batch_size, counts);
    });
}

// Drains one complete response through core::row_streamer on a single io_context thread.
void
drain_row_streamer(const std::string& doc, std::size_t expected_rows, std::size_t batch_size)
{
  asio::io_context io;
  auto body = core::http_response_body::create_in_memory_faulty(
    io, doc, bench_chunk_size, /*terminal_ec*/ {}, /*stall*/ false);
  core::row_streamer streamer{ io, std::move(body), "/results/^" };
  drain_counts counts{};

  streamer.start([&](std::string, std::error_code ec) {
    if (ec) {
      counts.ec = ec;
      counts.ended = true;
      return;
    }
    if (batch_size == 0) {
      pump_single(streamer, counts);
    } else {
      pump_batched(streamer, batch_size, counts);
    }
  });
  io.run();

  if (!counts.ended || counts.ec || counts.rows != expected_rows) {
    throw std::runtime_error("row_streamer did not complete cleanly after " +
                             std::to_string(expected_rows) + " rows");
  }
  do_not_optimize(counts.bytes);
}

// Background io_context thread mimicking a language binding runtime.
class io_thread_runtime
{
public:
  io_thread_runtime()
    : work_{ asio::make_work_guard(io_) }
    , thread_{ [this]() {
      io_.run();
    } }
  {
  }
  io_thread_runtime(const io_thread_runtime&) = delete;
  io_thread_runtime(io_thread_runtime&&) = delete;
  auto operator=(const io_thread_runtime&) -> io_thread_runtime& = delete;
  auto operator=(io_thread_runtime&&) -> io_thread_runtime& = delete;

  ~io_thread_runtime()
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

// Drains one complete response through core::query_stream from a synchronous caller thread waiting
// on a background io_context thread.
void
drain_query_stream_sync(asio::io_context& io,
                        const std::string& doc,
                        std::size_t expected_rows,
                        std::size_t batch_size)
{
  auto body = core::http_response_body::create_in_memory_faulty(
    io, doc, bench_chunk_size, /*terminal_ec*/ {}, /*stall*/ false);
  core::query_stream stream{ io, std::move(body) };

  {
    std::promise<std::error_code> ready;
    auto fut = ready.get_future();
    stream.start([&ready](std::error_code ec) {
      ready.set_value(ec);
    });
    if (const auto ec = fut.get(); ec) {
      throw std::runtime_error("query_stream::start failed: " + ec.message());
    }
  }

  std::size_t rows = 0;
  std::size_t bytes = 0;
  std::error_code terminal_ec{};

  if (batch_size == 0) {
    while (true) {
      std::promise<std::pair<std::optional<std::string>, std::error_code>> p;
      auto fut = p.get_future();
      stream.next_row([&p](std::optional<std::string> row, std::error_code ec) mutable {
        p.set_value({ std::move(row), ec });
      });
      auto [row, ec] = fut.get();
      if (!row.has_value()) {
        terminal_ec = ec;
        break;
      }
      ++rows;
      bytes += row->size();
      do_not_optimize(row);
    }
  } else {
    while (true) {
      std::promise<std::pair<std::vector<std::string>, std::error_code>> p;
      auto fut = p.get_future();
      stream.next_rows(batch_size,
                       [&p](std::vector<std::string> batch, std::error_code ec) mutable {
                         p.set_value({ std::move(batch), ec });
                       });
      auto [batch, ec] = fut.get();
      if (batch.empty()) {
        terminal_ec = ec;
        break;
      }
      rows += batch.size();
      for (const auto& row : batch) {
        bytes += row.size();
      }
      do_not_optimize(batch);
    }
  }

  if (terminal_ec || rows != expected_rows) {
    throw std::runtime_error("query_stream did not complete cleanly after " +
                             std::to_string(expected_rows) + " rows");
  }
  do_not_optimize(bytes);
}

void
row_streamer_drain(state& st)
{
  const auto doc = query_response(bench_row_count);
  drain_row_streamer(doc, bench_row_count, 0);
  drain_row_streamer(doc, bench_row_count, 16);
  drain_row_streamer(doc, bench_row_count, 64);

  st.batched("next_row", 1, [&] {
    drain_row_streamer(doc, bench_row_count, 0);
  });
  st.batched("batch_16", 1, [&] {
    drain_row_streamer(doc, bench_row_count, 16);
  });
  st.batched("batch_64", 1, [&] {
    drain_row_streamer(doc, bench_row_count, 64);
  });
}

void
query_stream_sync_wrapper(state& st)
{
  const auto doc = query_response(bench_row_count);
  io_thread_runtime runtime{};
  drain_query_stream_sync(runtime.io(), doc, bench_row_count, 0);
  drain_query_stream_sync(runtime.io(), doc, bench_row_count, 16);
  drain_query_stream_sync(runtime.io(), doc, bench_row_count, 64);

  st.batched("next_row", 1, [&] {
    drain_query_stream_sync(runtime.io(), doc, bench_row_count, 0);
  });
  st.batched("batch_16", 1, [&] {
    drain_query_stream_sync(runtime.io(), doc, bench_row_count, 16);
  });
  st.batched("batch_64", 1, [&] {
    drain_query_stream_sync(runtime.io(), doc, bench_row_count, 64);
  });
}
} // namespace

auto
benchmarks() -> bench_suite
{
  return {
    suite_name,
    { { CASE(row_streamer_drain),
        {},
        "Drains a 1,000-row query response through core::row_streamer on one io_context thread "
        "with next_row() vs next_rows(16/64)." },
      { CASE(query_stream_sync_wrapper),
        {},
        "Drains a 1,000-row query response through core::query_stream from a synchronous caller "
        "thread waiting on a background io_context thread with next_row() vs "
        "next_rows(16/64)." } }
  };
}
} // namespace couchbase::test::bench
