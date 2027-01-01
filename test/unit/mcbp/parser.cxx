/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2024-Present Couchbase, Inc.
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

#include "core/io/mcbp_parser.hxx"
#include "core/protocol/magic.hxx"
#include "core/utils/byteswap.hxx"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <vector>

namespace couchbase::test
{
namespace
{
using couchbase::core::io::binary_header;
using couchbase::core::io::mcbp_message;
using couchbase::core::io::mcbp_parser;
using couchbase::core::protocol::magic;

// A 24-byte KV (memcached binary protocol) response header. Multi-byte fields
// are written big-endian (network order), exactly as they arrive on the wire.
struct frame_builder {
  std::array<std::byte, 24> bytes{};

  auto set(std::size_t i, std::uint8_t v) -> frame_builder&
  {
    bytes.at(i) = std::byte{ v };
    return *this;
  }
  auto magic_byte(magic m) -> frame_builder&
  {
    return set(0, static_cast<std::uint8_t>(m));
  }
  auto opcode(std::uint8_t v) -> frame_builder&
  {
    return set(1, v);
  }
  auto keylen(std::uint16_t v) -> frame_builder& // bytes 2-3
  {
    return set(2, static_cast<std::uint8_t>(v >> 8U)).set(3, static_cast<std::uint8_t>(v & 0xffU));
  }
  auto extlen(std::uint8_t v) -> frame_builder& // byte 4
  {
    return set(4, v);
  }
  auto datatype(std::uint8_t v) -> frame_builder& // byte 5
  {
    return set(5, v);
  }
  auto bodylen(std::uint32_t v) -> frame_builder& // bytes 8-11
  {
    return set(8, static_cast<std::uint8_t>(v >> 24U))
      .set(9, static_cast<std::uint8_t>(v >> 16U))
      .set(10, static_cast<std::uint8_t>(v >> 8U))
      .set(11, static_cast<std::uint8_t>(v));
  }
  auto opaque(std::uint32_t v) -> frame_builder& // bytes 12-15 (copied verbatim)
  {
    std::memcpy(bytes.data() + 12, &v, sizeof(v));
    return *this;
  }
};

void
a_frame_whose_prefix_exceeds_the_body_is_rejected([[maybe_unused]] context& ctx)
{
  // A response whose extras/key lengths claim far more bytes than the body
  // actually contains. extlen and keylen are separate header fields from
  // bodylen, so the parser must not assume the prefix fits inside the body.
  //
  // magic=client_response, keylen=0xFFFF, extlen=0xFF, bodylen=0
  //   => prefix_size = 0xFF + 0xFFFF = 65790, against an empty body.
  //
  // Accepted, it would yield a message whose body is shorter than the extras and key that the
  // response handlers skip by these sizes.
  auto frame = frame_builder{}
                 .magic_byte(magic::client_response)
                 .opcode(0x00)
                 .keylen(0xFFFF)
                 .extlen(0xFF)
                 .bodylen(0)
                 .bytes;

  mcbp_parser parser;
  parser.feed(frame.begin(), frame.end());

  mcbp_message msg;
  assert_eq(parser.next(msg), mcbp_parser::result::failure, "a prefix larger than the body");
}

void
a_prefix_larger_than_a_non_empty_body_is_rejected([[maybe_unused]] context& ctx)
{
  // body_size > 0 path: bodylen=4 (and the 4 body bytes supplied), but
  // extlen=0xFF claims a 255-byte prefix => prefix_size (255) > body_size (4).
  auto header = frame_builder{}
                  .magic_byte(magic::client_response)
                  .opcode(0x00)
                  .keylen(0x0000)
                  .extlen(0xFF)
                  .bodylen(4)
                  .bytes;

  std::vector<std::byte> wire(header.begin(), header.end());
  wire.insert(wire.end(), 4, std::byte{ 0xAB }); // 4-byte body

  mcbp_parser parser;
  parser.feed(wire.begin(), wire.end());

  mcbp_message msg;
  assert_eq(parser.next(msg), mcbp_parser::result::failure, "a prefix larger than the body");
}

void
a_well_formed_frame_is_accepted([[maybe_unused]] context& ctx)
{
  // extras(4) + key(3) = prefix 7, body 7: prefix_size == body_size, valid.
  auto header = frame_builder{}
                  .magic_byte(magic::client_response)
                  .opcode(0x00)
                  .keylen(0x0003)
                  .extlen(0x04)
                  .bodylen(7)
                  .bytes;

  std::vector<std::byte> wire(header.begin(), header.end());
  wire.insert(wire.end(), 7, std::byte{ 0x00 }); // 4-byte extras + 3-byte key

  mcbp_parser parser;
  parser.feed(wire.begin(), wire.end());

  mcbp_message msg;
  assert_eq(parser.next(msg), mcbp_parser::result::ok, "a prefix that exactly fills the body");
  assert_eq(msg.body.size(), std::size_t{ 7 }, "the body the header declared");
}

void
alt_sizes_splits_the_two_one_byte_header_fields([[maybe_unused]] context& ctx)
{
  // Bytes 2 and 3 of a flexible-framing header are two independent 1-byte fields, not one
  // 16-bit value. The two must be distinct here for the test to mean anything: with equal
  // values every wrong way of splitting them still passes.
  //
  // Both readers of these fields consume them only through a sum, so swapping them is not
  // observable through either one. Asserting on the split directly is what pins it, and what
  // would catch a return to shifting a native integer apart, which lands each byte in the wrong
  // variable on one host order or the other.
  auto frame = frame_builder{}
                 .magic_byte(magic::alt_client_response)
                 .opcode(0x00)
                 .set(2, 3) // framing extras size
                 .set(3, 5) // key size
                 .extlen(2)
                 .bodylen(10)
                 .bytes;

  binary_header header{};
  std::memcpy(&header, frame.data(), frame.size());

  const auto sizes = header.alt_sizes();
  assert_eq(sizes.framing_extras, std::uint8_t{ 3 }, "byte 2 is the framing extras size");
  assert_eq(sizes.key, std::uint8_t{ 5 }, "byte 3 is the key size");
}

void
a_large_frame_fed_in_socket_reads_is_copied_a_bounded_number_of_times([[maybe_unused]] context& ctx)
{
  // A frame larger than one socket read reaches feed() in 16 KiB pieces while
  // next() reports need_data. Growing the buffer to exactly the size needed
  // on every read copies the whole prefix each time: 510 MiB for a 4 MiB
  // frame. Geometric growth copies a small multiple of the frame.
  constexpr std::size_t read_size = 16384;
  constexpr std::size_t frame_size = 4U << 20U;
  constexpr std::size_t header_size = 24;

  auto header = frame_builder{}
                  .magic_byte(magic::client_response)
                  .opcode(0x00)
                  .bodylen(static_cast<std::uint32_t>(frame_size - header_size))
                  .bytes;
  std::vector<std::byte> wire(header.begin(), header.end());
  wire.resize(frame_size, std::byte{ 0xAB });

  mcbp_parser parser;
  mcbp_message msg;
  std::size_t copied = 0;
  for (std::size_t offset = 0; offset < wire.size(); offset += read_size) {
    const auto capacity = parser.buf.capacity();
    const auto buffered = parser.buf.size();
    const auto first = wire.begin() + static_cast<std::ptrdiff_t>(offset);
    parser.feed(first, first + static_cast<std::ptrdiff_t>(read_size));
    if (parser.buf.capacity() != capacity) {
      copied += buffered;
    }
    if (offset + read_size < wire.size()) {
      assert_eq(parser.next(msg), mcbp_parser::result::need_data, "the frame is incomplete");
    }
  }

  assert_true(copied <= 16U << 20U, "reallocations copy at most 16 MiB of buffered bytes");
  assert_eq(parser.next(msg), mcbp_parser::result::ok, "the complete frame parses");
  assert_eq(
    msg.body.size(), frame_size - header_size, "the body is the whole frame after the header");
}

void
pipelined_frames_in_a_single_chunk_and_straddling_chunks_are_parsed_in_order(
  [[maybe_unused]] context& ctx)
{
  std::vector<std::byte> wire;
  constexpr std::uint32_t frame_count = 64;
  std::size_t middle_frame_offset = 0;
  for (std::uint32_t i = 0; i < frame_count; ++i) {
    if (i == frame_count / 2) {
      middle_frame_offset = wire.size();
    }
    const std::uint32_t body_len = 8U + (i % 17U);
    auto header = frame_builder{}
                    .magic_byte(magic::client_response)
                    .opcode(0x00)
                    .keylen(0)
                    .extlen(4)
                    .bodylen(body_len)
                    .opaque(i + 100U)
                    .bytes;
    wire.insert(wire.end(), header.begin(), header.end());
    wire.insert(wire.end(), body_len, static_cast<std::byte>(i & 0xffU));
  }

  // Exercise both compaction branches in mcbp_parser::next(), each with read_offset_ > 0:
  // - a split inside the middle frame's header, so the second feed starts mid-header;
  // - a split one byte past that header, so the second feed starts mid-body.
  for (const std::size_t split : { middle_frame_offset + 7, middle_frame_offset + 24 + 1 }) {
    mcbp_parser parser;
    parser.feed(wire.begin(), wire.begin() + static_cast<std::ptrdiff_t>(split));

    std::uint32_t parsed = 0;
    mcbp_message msg{};
    while (true) {
      const auto res = parser.next(msg);
      if (res == mcbp_parser::result::need_data) {
        break;
      }
      assert_eq(res, mcbp_parser::result::ok, "complete frame in first chunk parses");
      assert_eq(msg.header.opaque, parsed + 100U, "opaque matches frame index");
      assert_eq(msg.body.size(), std::size_t{ 8U + (parsed % 17U) }, "body length matches");
      assert_eq(msg.body.front(), static_cast<std::byte>(parsed & 0xffU), "body payload matches");
      ++parsed;
    }
    assert_true(parsed > 0 && parsed < frame_count, "the split falls inside the frame stream");
    assert_eq(parser.read_offset_, std::size_t{ 0 }, "compaction resets read_offset_");
    assert_eq(parser.buf.size(),
              split - middle_frame_offset,
              "compaction retains only the unconsumed partial frame");

    parser.feed(wire.begin() + static_cast<std::ptrdiff_t>(split), wire.end());
    while (parsed < frame_count) {
      const auto res = parser.next(msg);
      assert_eq(res, mcbp_parser::result::ok, "remaining frames parse after second chunk");
      assert_eq(msg.header.opaque, parsed + 100U, "opaque matches frame index");
      assert_eq(msg.body.size(), std::size_t{ 8U + (parsed % 17U) }, "body length matches");
      assert_eq(msg.body.back(), static_cast<std::byte>(parsed & 0xffU), "body payload matches");
      ++parsed;
    }
    assert_eq(parser.next(msg), mcbp_parser::result::need_data, "buffer is drained");
    assert_eq(parser.read_offset_, std::size_t{ 0 }, "drained parser resets read_offset_");
    assert_eq(parser.buf.size(), std::size_t{ 0 }, "drained parser clears buf");
  }
}

void
bytes_with_invalid_magic_after_a_frame_are_rejected([[maybe_unused]] context& ctx)
{
  // The magic checked is the one at the read offset. Checking the first byte of the buffer instead
  // sees the consumed frame's valid magic and parses the 24 zero bytes as a frame with an empty
  // body.
  auto header = frame_builder{}
                  .magic_byte(magic::client_response)
                  .opcode(0x00)
                  .keylen(0)
                  .extlen(4)
                  .bodylen(4)
                  .bytes;

  std::vector<std::byte> wire(header.begin(), header.end());
  wire.insert(wire.end(), 4, std::byte{ 0x01 }); // 4-byte extras
  wire.insert(wire.end(), 24, std::byte{ 0x00 });

  mcbp_parser parser;
  parser.feed(wire.begin(), wire.end());

  mcbp_message msg{};
  assert_eq(parser.next(msg), mcbp_parser::result::ok, "the valid frame parses");
  assert_eq(parser.next(msg), mcbp_parser::result::failure, "the bytes after it are rejected");
}

void
invalid_magic_is_rejected_before_the_frame_is_complete([[maybe_unused]] context& ctx)
{
  // The body length of such a frame means nothing, so the parser must not wait for that body.
  const auto header = frame_builder{}.magic_byte(magic::invalid).bodylen(1024).bytes;

  for (const std::ptrdiff_t size : { 1, 24 }) {
    mcbp_parser parser;
    parser.feed(header.begin(), header.begin() + size);

    mcbp_message msg{};
    assert_eq(parser.next(msg), mcbp_parser::result::failure, "the frame is rejected");
    assert_true(parser.buf.empty(), "the bytes are dropped");
  }
}

void
snappy_compressed_frame_is_decompressed_in_place_preserving_prefix([[maybe_unused]] context& ctx)
{
  // Raw Snappy stream for 20 bytes ("ABCDABCDABCDABCDABCD"):
  // 0x14 (uncompressed len = 20), 0x0c (literal 4 bytes), 'A','B','C','D',
  // 0x3e (copy-2 length 16: ((16 - 1) << 2) | 0x02), 0x04, 0x00 (LE16 offset 4).
  const std::array<std::uint8_t, 9> snappy_payload{
    0x14, 0x0c, 'A', 'B', 'C', 'D', 0x3e, 0x04, 0x00,
  };
  auto header = frame_builder{}
                  .magic_byte(magic::client_response)
                  .opcode(0x00)
                  .keylen(0)
                  .extlen(4)
                  .datatype(0x03) // JSON (0x01) | Snappy (0x02)
                  .bodylen(4 + static_cast<std::uint32_t>(snappy_payload.size()))
                  .bytes;

  std::vector<std::byte> wire(header.begin(), header.end());
  // 4-byte extras prefix
  wire.insert(wire.end(), 4, std::byte{ 0x7f });
  for (const auto b : snappy_payload) {
    wire.push_back(static_cast<std::byte>(b));
  }

  mcbp_parser parser;
  parser.feed(wire.begin(), wire.end());

  mcbp_message msg{};
  assert_eq(parser.next(msg), mcbp_parser::result::ok, "snappy frame parses and decompresses");
  assert_eq(couchbase::core::utils::network_to_host(msg.header.bodylen),
            std::uint32_t{ 4 + 20 },
            "header bodylen is patched with uncompressed size");
  assert_eq(msg.body.size(), std::size_t{ 4 + 20 }, "4-byte extras + 20-byte uncompressed payload");
  for (std::size_t i = 0; i < 4; ++i) {
    assert_eq(msg.body[i], std::byte{ 0x7f }, "extras prefix is preserved");
  }
  const std::array<char, 4> pattern{ 'A', 'B', 'C', 'D' };
  for (std::size_t i = 0; i < 20; ++i) {
    assert_eq(msg.body[4 + i], static_cast<std::byte>(pattern[i % 4]), "decompressed byte matches");
  }
}

void
a_snappy_frame_after_another_frame_is_decompressed_from_its_own_offset(
  [[maybe_unused]] context& ctx)
{
  // The Snappy frame starts at a non-zero read offset. Reading its prefix or its compressed bytes
  // from the start of the buffer instead picks up the plain frame before it.
  auto plain = frame_builder{}
                 .magic_byte(magic::client_response)
                 .opcode(0x00)
                 .keylen(0)
                 .extlen(4)
                 .bodylen(8)
                 .opaque(1)
                 .bytes;
  std::vector<std::byte> wire(plain.begin(), plain.end());
  wire.insert(wire.end(), 8, std::byte{ 0x11 });

  const std::array<std::uint8_t, 9> snappy_payload{
    0x14, 0x0c, 'A', 'B', 'C', 'D', 0x3e, 0x04, 0x00,
  };
  auto compressed = frame_builder{}
                      .magic_byte(magic::client_response)
                      .opcode(0x00)
                      .keylen(0)
                      .extlen(4)
                      .datatype(0x03) // JSON (0x01) | Snappy (0x02)
                      .bodylen(4 + static_cast<std::uint32_t>(snappy_payload.size()))
                      .opaque(2)
                      .bytes;
  wire.insert(wire.end(), compressed.begin(), compressed.end());
  wire.insert(wire.end(), 4, std::byte{ 0x7f });
  for (const auto b : snappy_payload) {
    wire.push_back(static_cast<std::byte>(b));
  }

  mcbp_parser parser;
  parser.feed(wire.begin(), wire.end());

  mcbp_message msg{};
  assert_eq(parser.next(msg), mcbp_parser::result::ok, "the plain frame parses");
  assert_eq(msg.header.opaque, std::uint32_t{ 1 }, "the plain frame comes first");
  assert_eq(parser.next(msg), mcbp_parser::result::ok, "the Snappy frame parses");
  assert_eq(msg.header.opaque, std::uint32_t{ 2 }, "the Snappy frame comes second");
  assert_eq(couchbase::core::utils::network_to_host(msg.header.bodylen),
            std::uint32_t{ 4 + 20 },
            "bodylen is patched with the uncompressed size");
  assert_eq(msg.body.size(), std::size_t{ 4 + 20 }, "4-byte extras and 20 uncompressed bytes");
  for (std::size_t i = 0; i < 4; ++i) {
    assert_eq(msg.body[i], std::byte{ 0x7f }, "the extras are the Snappy frame's own");
  }
  const std::array<char, 4> pattern{ 'A', 'B', 'C', 'D' };
  for (std::size_t i = 0; i < 20; ++i) {
    assert_eq(msg.body[4 + i], static_cast<std::byte>(pattern[i % 4]), "decompressed byte matches");
  }
}

void
corrupted_snappy_frame_falls_back_to_raw_body([[maybe_unused]] context& ctx)
{
  auto header = frame_builder{}
                  .magic_byte(magic::client_response)
                  .opcode(0x00)
                  .keylen(0)
                  .extlen(2)
                  .datatype(0x02) // Snappy
                  .bodylen(6)
                  .bytes;

  std::vector<std::byte> wire(header.begin(), header.end());
  wire.insert(wire.end(), 2, std::byte{ 0xaa }); // 2-byte extras
  // Valid Snappy uncompressed-length varint (0x40 == 64 bytes) so snappy::GetUncompressedLength
  // succeeds and resizes msg.body to 2 + 64 = 66 bytes, followed by a truncated literal tag
  // (0x1c == 8-byte literal, with only 2 bytes remaining) so snappy::RawUncompress fails and
  // exercises msg.body.clear() before copying the 6 raw frame bytes.
  wire.push_back(std::byte{ 0x40 });
  wire.push_back(std::byte{ 0x1c });
  wire.push_back(std::byte{ 0xde });
  wire.push_back(std::byte{ 0xad });

  mcbp_parser parser;
  parser.feed(wire.begin(), wire.end());

  mcbp_message msg{};
  assert_eq(parser.next(msg),
            mcbp_parser::result::ok,
            "corrupted snappy payload falls back to raw frame bytes");
  assert_eq(couchbase::core::utils::network_to_host(msg.header.bodylen),
            std::uint32_t{ 6 },
            "header bodylen remains raw frame length on fallback");
  assert_eq(msg.body.size(),
            std::size_t{ 6 },
            "resized 66-byte buffer is cleared and raw 6-byte body is preserved");
  assert_eq(msg.body[0], std::byte{ 0xaa }, "extras preserved on fallback");
  assert_eq(msg.body[1], std::byte{ 0xaa }, "extras preserved on fallback");
  assert_eq(msg.body[2], std::byte{ 0x40 }, "raw varint byte preserved on fallback");
  assert_eq(msg.body[3], std::byte{ 0x1c }, "raw tag byte preserved on fallback");
  assert_eq(msg.body[4], std::byte{ 0xde }, "raw payload byte preserved on fallback");
  assert_eq(msg.body[5], std::byte{ 0xad }, "raw payload byte preserved on fallback");
}
void
every_split_of_a_mixed_stream_into_three_reads_parses_like_one_read([[maybe_unused]] context& ctx)
{
  // Frames: extras + body, header only, Snappy, flexible framing, Snappy with an unreadable
  // length (raw fallback), plain. Every pair of split points feeds the stream in three reads,
  // checking each message and that a need_data return leaves only the unparsed bytes.
  std::vector<std::byte> wire;
  std::vector<std::size_t> frame_ends;
  auto add = [&](frame_builder b, std::vector<std::uint8_t> body) {
    b.bodylen(static_cast<std::uint32_t>(body.size()));
    wire.insert(wire.end(), b.bytes.begin(), b.bytes.end());
    for (auto v : body) {
      wire.push_back(static_cast<std::byte>(v));
    }
    frame_ends.push_back(wire.size());
  };
  add(frame_builder{}.magic_byte(magic::client_response).extlen(4).opaque(1),
      { 1, 1, 1, 1, 2, 2, 2, 2 });
  add(frame_builder{}.magic_byte(magic::client_response).opaque(2), {});
  add(frame_builder{}.magic_byte(magic::client_response).extlen(4).datatype(0x02).opaque(3),
      { 0x7f, 0x7f, 0x7f, 0x7f, 0x14, 0x0c, 'A', 'B', 'C', 'D', 0x3e, 0x04, 0x00 });
  add(
    frame_builder{}.magic_byte(magic::alt_client_response).set(2, 3).set(3, 2).extlen(1).opaque(4),
    { 9, 9, 9, 8, 7, 7, 5, 5, 5, 5 });
  add(frame_builder{}.magic_byte(magic::client_response).datatype(0x02).opaque(5),
      { 0xff, 0xff, 0xff, 0xff, 0xff, 0xff });
  add(frame_builder{}.magic_byte(magic::client_response).opaque(6), { 3, 3, 3 });

  struct parsed {
    std::uint32_t opaque;
    std::uint32_t bodylen;
    std::vector<std::byte> body;
  };
  auto parse = [&](const std::vector<std::size_t>& cuts) {
    std::vector<parsed> out;
    mcbp_parser parser;
    std::size_t from = 0;
    for (const auto to : cuts) {
      parser.feed(wire.begin() + static_cast<std::ptrdiff_t>(from),
                  wire.begin() + static_cast<std::ptrdiff_t>(to));
      for (;;) {
        mcbp_message msg{};
        const auto res = parser.next(msg);
        if (res == mcbp_parser::result::need_data) {
          break;
        }
        assert_eq(res, mcbp_parser::result::ok, "every frame parses");
        out.push_back({ msg.header.opaque,
                        couchbase::core::utils::network_to_host(msg.header.bodylen),
                        msg.body });
      }
      const std::size_t consumed = out.empty() ? 0 : frame_ends[out.size() - 1];
      assert_eq(parser.read_offset_, std::size_t{ 0 }, "need_data leaves no read offset");
      assert_eq(parser.buf.size(), to - consumed, "need_data keeps only the unparsed bytes");
      from = to;
    }
    return out;
  };

  const auto expected = parse({ wire.size() });
  assert_eq(expected.size(), frame_ends.size(), "one read yields every frame");
  assert_eq(expected[1].body.size(), std::size_t{ 0 }, "the header-only frame has no body");
  assert_eq(expected[2].body.size(), std::size_t{ 4 + 20 }, "the Snappy frame is decompressed");
  assert_eq(expected[3].body.size(), std::size_t{ 10 }, "the flexible frame keeps its whole body");
  assert_eq(expected[4].body.size(), std::size_t{ 6 }, "the unreadable Snappy frame stays raw");
  assert_eq(expected[4].bodylen, std::uint32_t{ 6 }, "its bodylen is not patched");
  for (std::size_t i = 0; i <= wire.size(); ++i) {
    for (std::size_t j = i; j <= wire.size(); ++j) {
      const auto got = parse({ i, j, wire.size() });
      assert_eq(got.size(), expected.size(), "every split yields every frame");
      for (std::size_t k = 0; k < got.size(); ++k) {
        assert_eq(got[k].opaque, expected[k].opaque, "frames arrive in order");
        assert_eq(got[k].bodylen, expected[k].bodylen, "bodylen matches one read");
        assert_true(got[k].body == expected[k].body, "body matches one read");
      }
    }
  }
}

void
oversized_snappy_uncompressed_length_is_rejected_without_allocating([[maybe_unused]] context& ctx)
{
  // Pre-authentication HELLO responses (opcode 0x1f) carrying only a Snappy length varint
  // claiming 64 MiB (impossible expansion from 4 bytes), 256 MiB, and 4 GiB - 1.
  const std::vector<std::vector<std::uint8_t>> varints{
    { 0x80, 0x80, 0x80, 0x20 },       // 64 MiB (0x0400'0000) in 4 bytes
    { 0x80, 0x80, 0x80, 0x80, 0x01 }, // 256 MiB (0x1000'0000)
    { 0xff, 0xff, 0xff, 0xff, 0x0f }, // 4 GiB - 1 (0xffff'ffff)
  };

  for (const auto& varint : varints) {
    auto header = frame_builder{}
                    .magic_byte(magic::client_response)
                    .opcode(0x1f)   // HELLO
                    .datatype(0x02) // Snappy
                    .bodylen(static_cast<std::uint32_t>(varint.size()))
                    .bytes;

    std::vector<std::byte> wire(header.begin(), header.end());
    for (const auto b : varint) {
      wire.push_back(static_cast<std::byte>(b));
    }

    mcbp_parser parser;
    parser.feed(wire.begin(), wire.end());

    mcbp_message msg{};
    assert_eq(parser.next(msg),
              mcbp_parser::result::failure,
              "oversized Snappy varint is rejected with failure");
    assert_true(msg.body.empty(), "rejected frame leaves msg.body empty");
    assert_eq(msg.body.capacity(), std::size_t{ 0 }, "rejected frame allocates zero bytes");
    assert_true(parser.buf.empty(), "rejected frame resets parser buffer");
    assert_eq(parser.read_offset_, std::size_t{ 0 }, "rejected frame resets read_offset_");
  }

  // Recycled response buffer keeps its existing capacity untouched on rejection.
  {
    const std::array<std::uint8_t, 5> varint_256m{ 0x80, 0x80, 0x80, 0x80, 0x01 };
    auto header = frame_builder{}
                    .magic_byte(magic::alt_client_response)
                    .opcode(0x00)
                    .set(2, 3) // framing extras
                    .set(3, 2) // key
                    .extlen(1)
                    .datatype(0x02)
                    .bodylen(6 + static_cast<std::uint32_t>(varint_256m.size()))
                    .bytes;
    std::vector<std::byte> wire(header.begin(), header.end());
    wire.insert(wire.end(), 6, std::byte{ 0x22 });
    for (const auto b : varint_256m) {
      wire.push_back(static_cast<std::byte>(b));
    }

    mcbp_parser parser;
    parser.feed(wire.begin(), wire.end());
    mcbp_message msg{};
    msg.body.reserve(4096);
    const auto initial_capacity = msg.body.capacity();
    assert_eq(parser.next(msg),
              mcbp_parser::result::failure,
              "oversized alt_client_response Snappy frame is rejected");
    assert_true(msg.body.empty(), "recycled buffer is empty after rejection");
    assert_eq(
      msg.body.capacity(), initial_capacity, "recycled buffer is not reallocated on rejection");
  }
}

void
snappy_uncompressed_length_boundary_and_uint32_bodylen_overflow_are_enforced(
  [[maybe_unused]] context& ctx)
{
  const std::array<std::uint8_t, 9> snappy_20{
    0x14, 0x0c, 'A', 'B', 'C', 'D', 0x3e, 0x04, 0x00,
  };
  auto header = frame_builder{}
                  .magic_byte(magic::client_response)
                  .opcode(0x00)
                  .extlen(4)
                  .datatype(0x02) // Snappy
                  .bodylen(4 + static_cast<std::uint32_t>(snappy_20.size()))
                  .bytes;
  std::vector<std::byte> valid_wire(header.begin(), header.end());
  valid_wire.insert(valid_wire.end(), 4, std::byte{ 0x55 });
  for (const auto b : snappy_20) {
    valid_wire.push_back(static_cast<std::byte>(b));
  }

  // Exact ceiling succeeds.
  {
    mcbp_parser parser{ 20 };
    assert_eq(parser.max_uncompressed_size(), std::size_t{ 20 }, "configured limit is reported");
    parser.feed(valid_wire.begin(), valid_wire.end());
    mcbp_message msg{};
    assert_eq(parser.next(msg), mcbp_parser::result::ok, "uncompressed length equal to limit");
    assert_eq(msg.body.size(), std::size_t{ 24 }, "prefix and 20 uncompressed bytes present");
  }

  // Ceiling + 1 fails before allocation.
  {
    mcbp_parser parser{ 19 };
    parser.feed(valid_wire.begin(), valid_wire.end());
    mcbp_message msg{};
    assert_eq(parser.next(msg),
              mcbp_parser::result::failure,
              "uncompressed length one byte over limit is rejected");
    assert_true(msg.body.empty(), "msg.body stays empty on limit breach");
    assert_eq(msg.body.capacity(), std::size_t{ 0 }, "no allocation on limit breach");
    assert_true(parser.buf.empty(), "parser buffer resets on limit breach");
  }

  // Valid maximum-ratio Snappy payload (64 KiB of repeated bytes encoded with 64-byte copy-2 tags)
  // passes the Snappy expansion ceiling and decompresses cleanly.
  {
    constexpr std::size_t raw_len = 65536;
    std::vector<std::uint8_t> compressed{
      0x80, 0x80, 0x04, // varint: 65536
      0x00, 'Z',        // 1-byte literal 'Z'
    };
    // Emit 1023 copy-2 tags of 64 bytes (65472 bytes) + 1 copy-2 tag of 63 bytes = 65535 bytes.
    for (std::size_t i = 0; i < 1023; ++i) {
      compressed.push_back(0xfe); // ((64 - 1) << 2) | 0x02
      compressed.push_back(0x01);
      compressed.push_back(0x00);
    }
    compressed.push_back(0xfa); // ((63 - 1) << 2) | 0x02
    compressed.push_back(0x01);
    compressed.push_back(0x00);

    auto big_hdr = frame_builder{}
                     .magic_byte(magic::client_response)
                     .opcode(0x00)
                     .extlen(4)
                     .datatype(0x02)
                     .bodylen(4 + static_cast<std::uint32_t>(compressed.size()))
                     .bytes;
    std::vector<std::byte> big_wire(big_hdr.begin(), big_hdr.end());
    big_wire.insert(big_wire.end(), 4, std::byte{ 0x33 });
    for (const auto b : compressed) {
      big_wire.push_back(static_cast<std::byte>(b));
    }

    mcbp_parser parser;
    parser.feed(big_wire.begin(), big_wire.end());
    mcbp_message msg{};
    assert_eq(parser.next(msg),
              mcbp_parser::result::ok,
              "high-ratio legitimate Snappy frame decompresses within expansion ceiling");
    assert_eq(msg.body.size(), std::size_t{ 4 + raw_len }, "64 KiB payload decompressed");
    assert_eq(msg.body.back(), static_cast<std::byte>('Z'), "last decompressed byte matches");
  }

  // Guard against prefix_size + uncompressed_length overflowing uint32_t bodylen even when
  // max_uncompressed_size is raised to UINT32_MAX or SIZE_MAX.
  {
    constexpr std::size_t large_compressed = std::size_t{ 300 } * 1024U * 1024U;
    constexpr std::size_t prefix = 16;
    const std::size_t clamped =
      mcbp_parser::max_allowed_snappy_uncompressed_length(large_compressed,
                                                          prefix,
                                                          std::numeric_limits<std::size_t>::max(),
                                                          std::numeric_limits<std::size_t>::max());
    assert_eq(clamped,
              static_cast<std::size_t>(std::numeric_limits<std::uint32_t>::max()) - prefix,
              "max_allowed_snappy_uncompressed_length clamps at UINT32_MAX - prefix_size");

    const std::array<std::uint8_t, 5> max_u32_varint{ 0xff, 0xff, 0xff, 0xff, 0x0f };
    auto overflow_hdr = frame_builder{}
                          .magic_byte(magic::client_response)
                          .opcode(0x00)
                          .extlen(4)
                          .datatype(0x02)
                          .bodylen(4 + static_cast<std::uint32_t>(max_u32_varint.size()))
                          .bytes;
    std::vector<std::byte> overflow_wire(overflow_hdr.begin(), overflow_hdr.end());
    overflow_wire.insert(overflow_wire.end(), 4, std::byte{ 0x11 });
    for (const auto b : max_u32_varint) {
      overflow_wire.push_back(static_cast<std::byte>(b));
    }

    mcbp_parser parser{ std::numeric_limits<std::uint32_t>::max() };
    parser.feed(overflow_wire.begin(), overflow_wire.end());
    mcbp_message msg{};
    assert_eq(parser.next(msg),
              mcbp_parser::result::failure,
              "prefix_size + uncompressed_length exceeding uint32_t is rejected");
    assert_true(msg.body.empty(), "msg.body stays empty on uint32_t overflow");
    assert_eq(msg.body.capacity(), std::size_t{ 0 }, "no allocation occurs on uint32_t overflow");
    assert_true(parser.buf.empty(), "parser buffer resets on uint32_t overflow");
  }

  // Failed RawUncompress within the expansion ceiling releases speculative capacity growth rather
  // than retaining an inflated buffer for recycling.
  {
    std::vector<std::uint8_t> corrupt(100, 0xff);
    corrupt[0] = 0x80; // varint: 2048 bytes (within (100/3 + 1) * 64 = 2176 ceiling)
    corrupt[1] = 0x10;
    auto hdr = frame_builder{}
                 .magic_byte(magic::client_response)
                 .opcode(0x00)
                 .extlen(4)
                 .datatype(0x02)
                 .bodylen(4 + static_cast<std::uint32_t>(corrupt.size()))
                 .bytes;
    std::vector<std::byte> wire(hdr.begin(), hdr.end());
    wire.insert(wire.end(), 4, std::byte{ 0x22 });
    for (const auto b : corrupt) {
      wire.push_back(static_cast<std::byte>(b));
    }

    mcbp_parser parser;
    parser.feed(wire.begin(), wire.end());
    mcbp_message msg{};
    msg.body.reserve(64);
    assert_eq(parser.next(msg),
              mcbp_parser::result::ok,
              "corrupted Snappy frame within limit falls back to raw body");
    assert_eq(msg.body.size(), std::size_t{ 4 + corrupt.size() }, "raw body is preserved");
    assert_true(msg.body.capacity() < 2048,
                "speculative decompression capacity is released on RawUncompress failure");
  }

  // alt_client_request computes framing_extras + extlen + key prefix identically to
  // alt_client_response when decompressing Snappy payloads.
  {
    const std::string payload = "alt-request-snappy-payload";
    std::vector<std::uint8_t> compressed{
      static_cast<std::uint8_t>(payload.size()),                // varint length (26)
      static_cast<std::uint8_t>(((payload.size() - 1U) << 2U)), // 26-byte literal tag
    };
    compressed.insert(compressed.end(), payload.begin(), payload.end());

    constexpr std::uint8_t framing_extras_len = 2;
    constexpr std::uint8_t key_len = 3;
    constexpr std::uint8_t ext_len = 4;
    const std::uint32_t prefix = framing_extras_len + ext_len + key_len;
    auto hdr = frame_builder{}
                 .magic_byte(magic::alt_client_request)
                 .opcode(0x01)
                 .set(2, framing_extras_len)
                 .set(3, key_len)
                 .extlen(ext_len)
                 .datatype(0x02)
                 .bodylen(prefix + static_cast<std::uint32_t>(compressed.size()))
                 .bytes;
    std::vector<std::byte> wire(hdr.begin(), hdr.end());
    wire.insert(wire.end(), framing_extras_len, std::byte{ 0x10 });
    wire.insert(wire.end(), ext_len, std::byte{ 0x20 });
    wire.insert(wire.end(), key_len, std::byte{ 'k' });
    for (const auto b : compressed) {
      wire.push_back(static_cast<std::byte>(b));
    }

    mcbp_parser parser;
    parser.feed(wire.begin(), wire.end());
    mcbp_message msg{};
    assert_eq(parser.next(msg),
              mcbp_parser::result::ok,
              "alt_client_request Snappy frame decompresses with framing extras intact");
    assert_eq(
      msg.body.size(), std::size_t{ prefix } + payload.size(), "prefix + decompressed size match");
    assert_eq(msg.body[0], std::byte{ 0x10 }, "framing extras byte preserved");
    assert_eq(msg.body[prefix], static_cast<std::byte>('a'), "decompressed payload starts cleanly");
  }
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_frame_whose_prefix_exceeds_the_body_is_rejected) },
      { CASE(a_prefix_larger_than_a_non_empty_body_is_rejected) },
      { CASE(a_well_formed_frame_is_accepted) },
      { CASE(alt_sizes_splits_the_two_one_byte_header_fields) },
      { CASE(a_large_frame_fed_in_socket_reads_is_copied_a_bounded_number_of_times) },
      { CASE(pipelined_frames_in_a_single_chunk_and_straddling_chunks_are_parsed_in_order) },
      { CASE(bytes_with_invalid_magic_after_a_frame_are_rejected) },
      { CASE(invalid_magic_is_rejected_before_the_frame_is_complete) },
      { CASE(snappy_compressed_frame_is_decompressed_in_place_preserving_prefix) },
      { CASE(a_snappy_frame_after_another_frame_is_decompressed_from_its_own_offset) },
      { CASE(corrupted_snappy_frame_falls_back_to_raw_body) },
      { CASE(every_split_of_a_mixed_stream_into_three_reads_parses_like_one_read) },
      { CASE(oversized_snappy_uncompressed_length_is_rejected_without_allocating) },
      { CASE(snappy_uncompressed_length_boundary_and_uint32_bodylen_overflow_are_enforced) },
    },
  };
}

} // namespace couchbase::test
