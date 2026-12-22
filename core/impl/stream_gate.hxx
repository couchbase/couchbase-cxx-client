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

#pragma once

#include "core/cluster.hxx"
#include "core/scan_result.hxx"
#include "core/utils/movable_function.hxx"

#include <couchbase/error_codes.hxx>

#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <system_error>
#include <type_traits>
#include <utility>

namespace couchbase::core::impl
{
/**
 * Owns the core stream behind a public stream result, and the handlers of its outstanding pulls.
 *
 * The core stream is built on the io_context of the public cluster, and the result may outlive that
 * cluster. close() releases the stream while the io_context still exists; register it with
 * close_with(). A pull made after close() completes at once with the error close() was given.
 *
 * A handler runs exactly once, and never under the lock.
 */
template<typename Stream, typename Item>
class stream_gate : public std::enable_shared_from_this<stream_gate<Stream, Item>>
{
public:
  using handler_type = utils::movable_function<void(Item, std::error_code)>;

  explicit stream_gate(Stream stream)
    : stream_{ std::move(stream) }
  {
  }

  /**
   * Requests one item from the stream.
   */
  void pull(handler_type&& handler)
  {
    std::pair<Item, std::error_code> outcome{};
    {
      const std::scoped_lock lock{ mutex_ };
      if (stream_) {
        const auto id = next_id_++;
        handlers_.emplace(id, std::move(handler));
        starting_ = true;
        // The completion may outlive the stream in the queue of the io_context, so it must not own
        // the gate.
        request(stream_.value(),
                [weak = this->weak_from_this(), id](Item item, std::error_code ec) mutable {
                  if (auto self = weak.lock()) {
                    self->complete(id, std::move(item), ec);
                  }
                });
        starting_ = false;
        if (!completed_inline_) {
          return;
        }
        outcome = std::move(completed_inline_.value());
        completed_inline_.reset();
        handler = std::move(handlers_.extract(id).mapped());
      } else {
        outcome.second = closed_with_;
      }
    }
    handler(std::move(outcome.first), outcome.second);
  }

  /**
   * Returns what `f` returns for the stream, or nothing after close().
   */
  template<typename F>
  auto read(F&& f) -> std::optional<std::invoke_result_t<F, Stream&>>
  {
    const std::scoped_lock lock{ mutex_ };
    if (!stream_) {
      return {};
    }
    return f(stream_.value());
  }

  void cancel()
  {
    const std::scoped_lock lock{ mutex_ };
    if (stream_) {
      stream_->cancel();
    }
  }

  /**
   * Cancels the stream and releases it, then completes every outstanding pull with `ec` on the
   * calling thread. Operations the stream has queued may keep it until they run, or until the
   * io_context is destroyed.
   */
  void close(std::error_code ec)
  {
    std::map<std::uint64_t, handler_type> handlers{};
    {
      const std::scoped_lock lock{ mutex_ };
      if (!stream_) {
        return;
      }
      stream_->cancel();
      stream_.reset();
      closed_with_ = ec;
      handlers.swap(handlers_);
    }
    for (auto& [id, handler] : handlers) {
      handler(Item{}, ec);
    }
  }

  /**
   * Calls `on_close` and then close() when `cluster` closes, or at once if it is closed already.
   *
   * The gate owns the hook, not the result: a result under destruction is already expired, while
   * its gate still holds the stream.
   */
  template<typename OnClose>
  void close_with(const core::cluster& cluster, OnClose&& on_close)
  {
    auto hook = [weak = this->weak_from_this(), on_close = std::forward<OnClose>(on_close)]() {
      on_close();
      if (auto self = weak.lock()) {
        self->close(errc::network::cluster_closed);
      }
    };
    if (!cluster.add_close_hook(this->weak_from_this(), hook)) {
      hook();
    }
  }

private:
  static void request(core::scan_result& scan, handler_type&& completion)
  {
    scan.next(std::move(completion));
  }

  template<typename RowStream>
  static void request(RowStream& stream, handler_type&& completion)
  {
    stream.next_row(std::move(completion));
  }

  void complete(std::uint64_t id, Item&& item, std::error_code ec)
  {
    handler_type handler{};
    {
      const std::scoped_lock lock{ mutex_ };
      if (starting_) {
        // Only the thread inside pull() can get here, because it holds the lock.
        completed_inline_.emplace(std::move(item), ec);
        return;
      }
      auto node = handlers_.extract(id);
      if (node.empty()) {
        return;
      }
      handler = std::move(node.mapped());
    }
    handler(std::move(item), ec);
  }

  // Recursive, because a stream may complete a pull inside the call that starts it.
  std::recursive_mutex mutex_{};
  std::optional<Stream> stream_;
  std::error_code closed_with_{};
  std::map<std::uint64_t, handler_type> handlers_{};
  std::uint64_t next_id_{ 0 };
  bool starting_{ false };
  std::optional<std::pair<Item, std::error_code>> completed_inline_{};
};
} // namespace couchbase::core::impl
