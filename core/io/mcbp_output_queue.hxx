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

#pragma once

#include <cstddef>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

namespace couchbase::core::io
{
/**
 * Send-side buffering for an mcbp connection.
 *
 * A KV operation appends its encoded frame from the caller's thread while the connection's write
 * loop (`do_write` / the async_write completion) runs on an IO thread; this queue owns the pending
 * and in-flight buffers and the single flag that coordinates them, so all of that state is mutated
 * under one lock.
 *
 * The flag exists to eliminate a per-operation `asio::post`. `enqueue()`, `enqueue_priority()`,
 * and `mark_for_dispatch()` only ask the caller to schedule a write on the idle -> scheduled
 * transition; while a write is already scheduled or in flight they return false, because the
 * in-flight write's completion is what re-drives the loop. Draining the queue to empty returns it
 * to idle so the next enqueue re-arms.
 */
class mcbp_output_queue
{
public:
  using buffer = std::vector<std::byte>;

  /**
   * Append a buffer and stage it for the next write.
   *
   * @return true if the caller must schedule a write (the queue transitioned from idle to
   * scheduled); false if a write is already scheduled or in flight.
   */
  [[nodiscard]] auto enqueue(buffer&& buf) -> bool
  {
    const std::scoped_lock lock(mutex_);
    output_.emplace_back(std::move(buf));
    return arm();
  }

  /**
   * Append a priority buffer so it flushes ahead of unsent regular buffers once any in-flight
   * write completes.
   *
   * @return true if the caller must schedule a write (the queue transitioned from idle to
   * scheduled); false if a write is already scheduled or in flight.
   */
  [[nodiscard]] auto enqueue_priority(buffer&& buf) -> bool
  {
    const std::scoped_lock lock(mutex_);
    priority_output_.emplace_back(std::move(buf));
    return arm();
  }

  /**
   * Append a buffer without requesting a write. Used to refill the queue before a single
   * mark_for_dispatch(), e.g. when draining the bootstrap pending buffer.
   */
  void stage(buffer&& buf)
  {
    const std::scoped_lock lock(mutex_);
    output_.emplace_back(std::move(buf));
  }

  /**
   * Append a priority buffer without requesting a write. Used when draining pre-bootstrap
   * priority frames before a single mark_for_dispatch().
   */
  void stage_priority(buffer&& buf)
  {
    const std::scoped_lock lock(mutex_);
    priority_output_.emplace_back(std::move(buf));
  }

  /**
   * Request a write for data staged earlier.
   *
   * @return true if the caller must schedule a write; false if nothing is queued or a write is
   * already scheduled or in flight.
   */
  [[nodiscard]] auto mark_for_dispatch() -> bool
  {
    const std::scoped_lock lock(mutex_);
    if (priority_output_.empty() && output_.empty()) {
      return false;
    }
    return arm();
  }

  /**
   * Move queued buffers into the writing batch and return a shared handle to its payload storage
   * under one mutex acquisition. Priority buffers drain in their own batch ahead of regular
   * buffers.
   *
   * Retaining the returned handle in an async_write completion handler keeps the underlying byte
   * vectors valid across reset() until that handler completes. All copies must be released on the
   * same strand that calls begin_writing_batch(), finish_writing(), and reset().
   *
   * @return non-null batch handle when there is data to send; null when nothing is queued (the
   * queue returns to idle) or a write is already in flight (left untouched).
   */
  [[nodiscard]] auto begin_writing_batch() -> std::shared_ptr<const std::vector<buffer>>
  {
    const std::scoped_lock lock(mutex_);
    if (!writing_->empty()) {
      // A batch is still in flight; issuing another async_write concurrently would corrupt the
      // stream. Leave it scheduled — the in-flight completion will re-drive us.
      return {};
    }
    reset_writing_locked();
    if (!priority_output_.empty()) {
      std::swap(*writing_, priority_output_);
      return writing_;
    }
    if (output_.empty()) {
      scheduled_ = false;
      return {};
    }
    std::swap(*writing_, output_);
    return writing_;
  }

  /**
   * Convenience wrapper over begin_writing_batch() for callers that only check readiness.
   */
  [[nodiscard]] auto begin_writing() -> bool
  {
    return begin_writing_batch() != nullptr;
  }

  /**
   * The batch currently being written. Only valid between a begin_writing() that returned true and
   * the matching finish_writing(); accessed solely on the IO thread during that window.
   */
  [[nodiscard]] auto writing() const -> const std::vector<buffer>&
  {
    return *writing_;
  }

  /**
   * Release the batch handed out by begin_writing() once its async_write has completed.
   *
   * @return true if more buffers are queued and the caller must post a follow-up write (leaving the
   * queue scheduled so subsequent enqueues coalesce into that batch); false if nothing is queued
   * and the queue has returned to idle.
   */
  [[nodiscard]] auto finish_writing() -> bool
  {
    const std::scoped_lock lock(mutex_);
    reset_writing_locked();
    if (priority_output_.empty() && output_.empty()) {
      scheduled_ = false;
      return false;
    }
    return true;
  }

  /**
   * Discard everything and return to idle (used when the connection is reset or stopped).
   */
  void reset()
  {
    const std::scoped_lock lock(mutex_);
    priority_output_.clear();
    output_.clear();
    reset_writing_locked();
    scheduled_ = false;
  }

private:
  void reset_writing_locked()
  {
    if (writing_.use_count() > 1) {
      writing_ = std::make_shared<std::vector<buffer>>();
    } else {
      writing_->clear();
    }
  }
  // Precondition: mutex_ held. Transition idle -> scheduled, reporting whether the caller owns the
  // resulting write post.
  auto arm() -> bool
  {
    if (scheduled_) {
      return false;
    }
    scheduled_ = true;
    return true;
  }

  std::vector<buffer> priority_output_{};
  std::vector<buffer> output_{};
  std::shared_ptr<std::vector<buffer>> writing_{ std::make_shared<std::vector<buffer>>() };
  bool scheduled_{ false };
  mutable std::mutex mutex_{};
};
} // namespace couchbase::core::io
