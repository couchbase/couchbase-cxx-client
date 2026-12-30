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

#include "framework/test_registry.hxx"

#include "core/io/mcbp_output_queue.hxx"

#include <cstddef>
#include <vector>

namespace couchbase::test
{
namespace
{
using couchbase::core::io::mcbp_output_queue;

auto
byte_buffer(std::byte marker, std::size_t size = 1) -> std::vector<std::byte>
{
  return std::vector<std::byte>(size, marker);
}

void
an_empty_queue_requests_no_dispatch([[maybe_unused]] context& ctx)
{
  mcbp_output_queue queue;
  assert_false(queue.mark_for_dispatch(), "an empty queue has nothing to schedule");
  assert_false(queue.begin_writing(), "an empty queue has no batch to write");
}

void
only_the_first_enqueue_requests_a_dispatch([[maybe_unused]] context& ctx)
{
  mcbp_output_queue queue;

  // idle -> scheduled: the caller must post do_write.
  assert_true(queue.enqueue(byte_buffer(std::byte{ 0x01 })), "the first enqueue arms the dispatch");
  // already scheduled: a second enqueue must not request another post.
  assert_false(queue.enqueue(byte_buffer(std::byte{ 0x02 })),
               "a second enqueue does not request another post");
  assert_false(queue.enqueue(byte_buffer(std::byte{ 0x03 })),
               "a third enqueue does not request another post");
}

void
begin_writing_moves_everything_queued_into_the_batch([[maybe_unused]] context& ctx)
{
  mcbp_output_queue queue;
  static_cast<void>(queue.enqueue(byte_buffer(std::byte{ 0x01 })));
  static_cast<void>(queue.enqueue(byte_buffer(std::byte{ 0x02 })));

  assert_true(queue.begin_writing(), "a queue with data hands out a batch");
  assert_eq(queue.writing().size(), std::size_t{ 2 }, "the batch holds everything queued");
  assert_eq(queue.writing()[0][0], std::byte{ 0x01 }, "the first buffer enqueued leads the batch");
  assert_eq(queue.writing()[1][0], std::byte{ 0x02 }, "the second buffer follows it");
}

void
a_write_in_flight_blocks_a_second_batch([[maybe_unused]] context& ctx)
{
  mcbp_output_queue queue;
  static_cast<void>(queue.enqueue(byte_buffer(std::byte{ 0x01 })));
  assert_true(queue.begin_writing(), "the first batch is handed out");

  // Issuing a concurrent async_write on the same stream would corrupt the connection.
  assert_false(queue.begin_writing(), "a second batch is refused while the first is in flight");
  assert_eq(queue.writing().size(), std::size_t{ 1 }, "the batch in flight is left untouched");
}

void
a_buffer_enqueued_during_an_in_flight_write_is_not_lost([[maybe_unused]] context& ctx)
{
  mcbp_output_queue queue;

  assert_true(queue.enqueue(byte_buffer(std::byte{ 0x01 })), "the first enqueue arms the dispatch");
  assert_true(queue.begin_writing(), "the first batch is handed out");

  // A concurrent enqueue arrives while the write is in flight; the in-flight write's completion is
  // responsible for re-dispatching, so this one must not request a post -- but it must be retained.
  assert_false(queue.enqueue(byte_buffer(std::byte{ 0x02 })),
               "an enqueue during a write does not request another post");

  assert_true(queue.finish_writing(), "batch #1 completed with queued data; caller re-posts");

  assert_true(queue.begin_writing(), "the re-dispatch hands out a second batch");
  assert_eq(queue.writing().size(), std::size_t{ 1 }, "the batch holds the buffer that arrived");
  assert_eq(queue.writing()[0][0],
            std::byte{ 0x02 },
            "the buffer that arrived mid-flight is the one written");
}

void
draining_to_empty_returns_the_queue_to_idle([[maybe_unused]] context& ctx)
{
  mcbp_output_queue queue;
  static_cast<void>(queue.enqueue(byte_buffer(std::byte{ 0x01 })));
  assert_true(queue.begin_writing(), "the batch is handed out");
  assert_false(queue.finish_writing(), "completing the last batch returns the queue to idle");

  assert_false(queue.begin_writing(), "nothing is left to write");
  assert_true(queue.enqueue(byte_buffer(std::byte{ 0x04 })),
              "the queue is idle again, so the next enqueue re-arms the dispatch");
}

void
mark_for_dispatch_schedules_staged_data_exactly_once([[maybe_unused]] context& ctx)
{
  mcbp_output_queue queue;

  // Data staged without requesting a dispatch (mirrors the pending-buffer drain path, which
  // stages many buffers and flushes once).
  queue.stage(byte_buffer(std::byte{ 0x01 }));
  queue.stage(byte_buffer(std::byte{ 0x02 }));

  assert_true(queue.mark_for_dispatch(), "staged data on an idle queue is scheduled");
  assert_false(queue.mark_for_dispatch(), "an already scheduled queue is not scheduled again");

  assert_true(queue.begin_writing(), "the staged data is handed out as a batch");
  assert_eq(queue.writing().size(), std::size_t{ 2 }, "the batch holds everything staged");
}

void
reset_clears_both_buffers_and_returns_the_queue_to_idle([[maybe_unused]] context& ctx)
{
  mcbp_output_queue queue;
  // Asserted rather than discarded: reset() has to have something to clear, and every assertion
  // below also holds for a queue that never filled.
  assert_true(queue.enqueue(byte_buffer(std::byte{ 0x01 })),
              "the first enqueue takes the queue from idle to scheduled");
  assert_true(queue.begin_writing(), "the staged buffer is handed out as the batch in flight");
  assert_false(queue.enqueue(byte_buffer(std::byte{ 0x02 })),
               "a buffer queued behind an in-flight write does not re-arm the dispatch");

  queue.reset();

  assert_true(queue.writing().empty(), "the batch in flight is discarded");
  assert_false(queue.mark_for_dispatch(), "nothing is left queued to schedule");
  assert_true(queue.enqueue(byte_buffer(std::byte{ 0x03 })),
              "the queue is idle again, so the next enqueue re-arms the dispatch");
}

void
finish_writing_coalesces_queued_batches_and_returns_idle_when_empty([[maybe_unused]] context& ctx)
{
  mcbp_output_queue queue;
  assert_true(queue.enqueue(byte_buffer(std::byte{ 0x01 })), "the first enqueue arms the dispatch");
  assert_true(queue.begin_writing(), "the first batch is handed out");

  assert_false(queue.enqueue(byte_buffer(std::byte{ 0x02 })),
               "an enqueue during a write does not request another post");

  assert_true(queue.finish_writing(),
              "finish_writing reports queued data so the caller posts do_write");
  assert_true(queue.writing().empty(), "writing() is cleared until the posted do_write runs");

  assert_false(queue.enqueue(byte_buffer(std::byte{ 0x03 })),
               "enqueues before the posted do_write coalesce without extra posts");
  assert_true(queue.begin_writing(), "the posted do_write claims all coalesced buffers");
  assert_eq(queue.writing().size(), std::size_t{ 2 }, "both queued buffers coalesce in one batch");
  assert_eq(queue.writing()[0][0], std::byte{ 0x02 }, "first queued buffer leads the next batch");
  assert_eq(queue.writing()[1][0], std::byte{ 0x03 }, "second queued buffer follows");

  assert_false(queue.finish_writing(),
               "finish_writing returns false and idles the queue when empty");
  assert_true(queue.writing().empty(), "writing() is cleared when returning to idle");
  assert_true(queue.enqueue(byte_buffer(std::byte{ 0x04 })),
              "returning to idle lets the next enqueue re-arm dispatch without a redundant post");
}

void
priority_buffers_flush_ahead_of_unsent_regular_buffers_without_cutting_in_flight(
  [[maybe_unused]] context& ctx)
{
  mcbp_output_queue queue;
  assert_true(queue.enqueue(byte_buffer(std::byte{ 0x01 })), "regular enqueue arms dispatch");
  assert_true(queue.begin_writing(), "in-flight batch claimed");

  // Regular and priority frames arrive while batch #1 is in flight.
  assert_false(queue.enqueue(byte_buffer(std::byte{ 0x02 })),
               "regular enqueue during flight does not re-arm");
  assert_false(queue.enqueue(byte_buffer(std::byte{ 0x03 })),
               "second regular enqueue during flight does not re-arm");
  assert_false(queue.enqueue_priority(byte_buffer(std::byte{ 0x10 })),
               "priority enqueue during flight does not re-arm");
  assert_false(queue.enqueue(byte_buffer(std::byte{ 0x04 })),
               "trailing regular enqueue during flight does not re-arm");
  assert_false(queue.enqueue_priority(byte_buffer(std::byte{ 0x11 })),
               "second priority enqueue during flight does not re-arm");

  // In-flight batch stays intact.
  assert_false(queue.begin_writing(), "cannot start a second batch while first is in flight");
  assert_eq(queue.writing().size(), std::size_t{ 1 }, "in-flight batch size unchanged");
  assert_eq(queue.writing()[0][0], std::byte{ 0x01 }, "in-flight batch content unchanged");

  // Priority frames drain first in FIFO order, then regular frames drain in FIFO order.
  assert_true(queue.finish_writing(), "pending priority and regular frames require follow-up");
  assert_true(queue.begin_writing(), "priority batch claimed ahead of regular frames");
  assert_eq(queue.writing().size(), std::size_t{ 2 }, "both priority frames batched together");
  assert_eq(queue.writing()[0][0], std::byte{ 0x10 }, "first priority frame leads");
  assert_eq(queue.writing()[1][0], std::byte{ 0x11 }, "second priority frame preserves FIFO");

  assert_true(queue.finish_writing(), "unsent regular frames remain after priority batch");
  assert_true(queue.begin_writing(), "regular batch claimed after priority batch");
  assert_eq(queue.writing().size(), std::size_t{ 3 }, "all three regular frames batched");
  assert_eq(queue.writing()[0][0], std::byte{ 0x02 }, "first regular frame leads");
  assert_eq(queue.writing()[1][0], std::byte{ 0x03 }, "second regular frame follows");
  assert_eq(queue.writing()[2][0], std::byte{ 0x04 }, "third regular frame trails");

  assert_false(queue.finish_writing(), "queue returns to idle once both queues drain");
}

void
priority_enqueue_arms_idle_queue_and_reset_clears_priority_buffers([[maybe_unused]] context& ctx)
{
  mcbp_output_queue queue;
  assert_true(queue.enqueue_priority(byte_buffer(std::byte{ 0x10 })),
              "priority enqueue on idle queue arms dispatch");
  assert_false(queue.enqueue_priority(byte_buffer(std::byte{ 0x11 })),
               "second priority enqueue does not re-arm");

  queue.reset();
  assert_false(queue.mark_for_dispatch(), "reset clears priority buffers");
  assert_false(queue.begin_writing(), "nothing left to write after reset");
  assert_true(queue.enqueue_priority(byte_buffer(std::byte{ 0x12 })),
              "queue is idle after reset so priority enqueue arms again");
}

void
stage_priority_preserves_order_ahead_of_regular_and_later_priority_enqueues(
  [[maybe_unused]] context& ctx)
{
  mcbp_output_queue queue;
  queue.stage_priority(byte_buffer(std::byte{ 0x10 }));
  queue.stage(byte_buffer(std::byte{ 0x01 }));
  assert_true(queue.mark_for_dispatch(), "staged frames arm dispatch once");
  assert_false(queue.enqueue_priority(byte_buffer(std::byte{ 0x11 })),
               "priority enqueue before begin_writing coalesces into scheduled dispatch");

  assert_true(queue.begin_writing(), "priority batch claimed first");
  assert_eq(queue.writing().size(), std::size_t{ 2 }, "staged and enqueued priority frames batch");
  assert_eq(queue.writing()[0][0], std::byte{ 0x10 }, "staged priority frame A leads");
  assert_eq(queue.writing()[1][0], std::byte{ 0x11 }, "later priority frame B follows in FIFO");

  assert_true(queue.finish_writing(), "staged regular frame remains");
  assert_true(queue.begin_writing(), "regular batch claimed after priority batch");
  assert_eq(queue.writing().size(), std::size_t{ 1 }, "regular batch holds staged KV frame");
  assert_eq(queue.writing()[0][0], std::byte{ 0x01 }, "regular KV frame R trails");
  assert_false(queue.finish_writing(), "queue returns to idle");
}

void
writing_batch_keeps_payload_storage_alive_across_reset([[maybe_unused]] context& ctx)
{
  mcbp_output_queue queue;
  static_cast<void>(queue.enqueue(byte_buffer(std::byte{ 0x5a }, 256)));
  auto retained = queue.begin_writing_batch();
  assert_true(retained != nullptr, "first batch claimed");

  const auto* original_ptr = retained->at(0).data();

  queue.reset();
  static_cast<void>(queue.enqueue(byte_buffer(std::byte{ 0x3c }, 256)));
  assert_true(queue.begin_writing(), "new batch claimed after reset");

  assert_eq(retained->size(), std::size_t{ 1 }, "retained batch keeps its entry across reset");
  assert_eq(retained->at(0).data(), original_ptr, "retained payload buffer address is unchanged");
  assert_eq(retained->at(0).front(), std::byte{ 0x5a }, "retained payload bytes stay intact");
  assert_eq(queue.writing()[0].front(), std::byte{ 0x3c }, "new batch uses distinct storage");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(an_empty_queue_requests_no_dispatch) },
      { CASE(only_the_first_enqueue_requests_a_dispatch) },
      { CASE(begin_writing_moves_everything_queued_into_the_batch) },
      { CASE(a_write_in_flight_blocks_a_second_batch) },
      { CASE(a_buffer_enqueued_during_an_in_flight_write_is_not_lost) },
      { CASE(draining_to_empty_returns_the_queue_to_idle) },
      { CASE(mark_for_dispatch_schedules_staged_data_exactly_once) },
      { CASE(reset_clears_both_buffers_and_returns_the_queue_to_idle) },
      { CASE(finish_writing_coalesces_queued_batches_and_returns_idle_when_empty) },
      { CASE(priority_buffers_flush_ahead_of_unsent_regular_buffers_without_cutting_in_flight) },
      { CASE(priority_enqueue_arms_idle_queue_and_reset_clears_priority_buffers) },
      { CASE(stage_priority_preserves_order_ahead_of_regular_and_later_priority_enqueues) },
      { CASE(writing_batch_keeps_payload_storage_alive_across_reset) },
    },
  };
}

} // namespace couchbase::test
