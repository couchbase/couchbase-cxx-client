/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2022-Present Couchbase, Inc.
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

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "core/mcbp/codec.hxx"
#include "core/mcbp/packet.hxx"
#include "core/protocol/client_opcode.hxx"
#include "core/protocol/hello_feature.hxx"
#include "core/protocol/magic.hxx"

#include <couchbase/error_codes.hxx>

#include <cstddef>
#include <cstdint>
#include <vector>

namespace couchbase::test
{
namespace
{
using couchbase::core::mcbp::codec;
using couchbase::core::mcbp::packet;
using couchbase::core::protocol::client_opcode;
using couchbase::core::protocol::hello_feature;
using couchbase::core::protocol::magic;

auto
make_request(client_opcode cmd, std::uint32_t collection_id = 0) -> packet
{
  packet pkt{};
  pkt.magic_ = magic::client_request;
  pkt.command_ = cmd;
  pkt.collection_id_ = collection_id;
  return pkt;
}

void
a_collection_command_carrying_a_collection_id_is_encoded_when_collections_are_off(
  [[maybe_unused]] context& ctx)
{
  // When collections are not negotiated the collection_id field is silently ignored -- the codec
  // must not reject the packet.
  codec c{ {} };
  auto result = c.encode_packet(make_request(client_opcode::get, 0x1234));
  assert_true(result.has_value(), "an unnegotiated collection id is ignored, not rejected");
}

void
a_plain_command_carrying_a_collection_id_is_encoded_when_collections_are_off(
  [[maybe_unused]] context& ctx)
{
  // The guard only fires when collections are enabled.
  codec c{ {} };
  auto result = c.encode_packet(make_request(client_opcode::noop, 0x42));
  assert_true(result.has_value(), "an unnegotiated collection id is ignored, not rejected");
}

void
a_collection_command_carrying_a_non_zero_collection_id_is_encoded([[maybe_unused]] context& ctx)
{
  // Regression: CXXCBC-789, where a standalone 'if (collection_id_ > 0)' fired even after the
  // LEB128 encoding path and returned invalid_argument for valid packets.
  codec c{ { hello_feature::collections } };
  auto result = c.encode_packet(make_request(client_opcode::get, 0x08));
  assert_true(result.has_value(), "a collection-aware command may name a collection");
}

void
a_collection_command_carrying_a_zero_collection_id_is_encoded([[maybe_unused]] context& ctx)
{
  codec c{ { hello_feature::collections } };
  auto result = c.encode_packet(make_request(client_opcode::get, 0x00));
  assert_true(result.has_value(), "the default collection is a valid collection");
}

void
a_plain_command_carrying_no_collection_id_is_encoded([[maybe_unused]] context& ctx)
{
  codec c{ { hello_feature::collections } };
  auto result = c.encode_packet(make_request(client_opcode::noop, 0x00));
  assert_true(result.has_value(), "a command outside collections may leave the field unset");
}

void
a_plain_command_carrying_a_collection_id_is_rejected([[maybe_unused]] context& ctx)
{
  codec c{ { hello_feature::collections } };
  auto result = c.encode_packet(make_request(client_opcode::noop, 0x08));
  assert_false(result.has_value(), "a command outside collections may not name one");
  assert_eq(result.error(),
            couchbase::errc::common::invalid_argument,
            "naming a collection on a command that has none is a caller error");
}

void
observe_is_rejected_whatever_collection_id_it_carries([[maybe_unused]] context& ctx)
{
  codec c{ { hello_feature::collections } };
  auto result = c.encode_packet(make_request(client_opcode::observe, 0x08));
  assert_false(result.has_value(), "observe is not encodable");
  assert_eq(result.error(),
            couchbase::errc::common::unsupported_operation,
            "observe is refused as unsupported rather than as a bad collection id");
}

void
get_random_key_carries_its_collection_id_in_extras([[maybe_unused]] context& ctx)
{
  codec c{ { hello_feature::collections } };
  auto result = c.encode_packet(make_request(client_opcode::get_random_key, 0x0000'00ff));
  assert_true(result.has_value(), "get_random_key encodes with a collection id");
  const auto& wire = result.value();
  // Every read below indexes the frame directly, so its extent is asserted first: a regression that
  // returned a successful but truncated frame would otherwise read past the buffer instead of
  // failing an assertion.
  constexpr std::size_t header_size = 24;
  assert_true(wire.size() >= header_size + sizeof(std::uint32_t),
              "the encoded frame carries the header and the extras");
  // ext_len lives at byte 4 of the 24-byte header
  auto ext_len = static_cast<std::uint8_t>(wire[4]);
  assert_eq(
    ext_len, std::uint8_t{ sizeof(std::uint32_t) }, "the collection id occupies the extras");
  // key_len at bytes 2-3 must be 0 — no key was set
  auto key_len = (static_cast<std::uint16_t>(wire[2]) << 8) | static_cast<std::uint16_t>(wire[3]);
  assert_eq(key_len, 0, "the collection id is not also written into the key");
  // The extras body follows the 24-byte header. Reading the id back out of it is what holds the
  // value: a length of four is equally true of four zero bytes and of a reversed id.
  auto extras_id = (static_cast<std::uint32_t>(wire[header_size]) << 24) |
                   (static_cast<std::uint32_t>(wire[header_size + 1]) << 16) |
                   (static_cast<std::uint32_t>(wire[header_size + 2]) << 8) |
                   static_cast<std::uint32_t>(wire[header_size + 3]);
  assert_eq(extras_id,
            std::uint32_t{ 0x0000'00ff },
            "the collection id is written into the extras in network order");
}

void
decoding_an_empty_buffer_reports_end_of_stream([[maybe_unused]] context& ctx)
{
  codec c{ {} };
  gsl::span<std::byte> empty{};
  auto [pkt, consumed, ec] = c.decode_packet(empty);
  assert_eq(ec, couchbase::errc::network::end_of_stream, "nothing left to read");
}

void
decoding_a_truncated_header_reports_need_more_data([[maybe_unused]] context& ctx)
{
  codec c{ {} };
  std::vector<std::byte> buf(10, std::byte{ 0 });
  auto [pkt, consumed, ec] = c.decode_packet(gsl::span<std::byte>{ buf });
  assert_eq(ec, couchbase::errc::network::need_more_data, "fewer bytes than a header");
}

void
decoding_a_header_whose_body_has_not_arrived_reports_need_more_data([[maybe_unused]] context& ctx)
{
  codec c{ {} };
  // A valid 24-byte header claiming a 10-byte body, with no body bytes supplied.
  std::vector<std::byte> buf(24, std::byte{ 0 });
  buf[0] = static_cast<std::byte>(magic::client_request);
  buf[1] = static_cast<std::byte>(client_opcode::get);
  // body_len at offset 8 (4 bytes big-endian) = 10
  buf[11] = std::byte{ 10 };
  auto [pkt, consumed, ec] = c.decode_packet(gsl::span<std::byte>{ buf });
  assert_eq(ec, couchbase::errc::network::need_more_data, "a declared body that has not arrived");

  // Maximum 32-bit body_len must not wrap header_len + body_len.
  buf[8] = std::byte{ 0xff };
  buf[9] = std::byte{ 0xff };
  buf[10] = std::byte{ 0xff };
  buf[11] = std::byte{ 0xff };
  auto [max_pkt, max_consumed, max_ec] = c.decode_packet(gsl::span<std::byte>{ buf });
  assert_eq(
    max_ec, couchbase::errc::network::need_more_data, "UINT32_MAX body_len reports need_more_data");
}

void
a_get_request_survives_an_encode_decode_round_trip([[maybe_unused]] context& ctx)
{
  codec c{ { hello_feature::collections } };

  packet orig = make_request(client_opcode::get, 0x08);
  orig.key_ = { std::byte{ 'd' }, std::byte{ 'o' }, std::byte{ 'c' } };
  orig.vbucket_ = 7;
  // Every byte distinct, so a field read at the wrong offset or with the wrong width shows up as
  // a different value instead of matching by luck. A byte-order change applied to both sides is
  // out of reach here by construction -- the round trip reproduces the input whatever order the
  // matching helpers agree on -- and is held instead by the byteswap unit suite, which drives the
  // conversions for both host orders.
  orig.opaque_ = 0x01020304;
  orig.cas_ = 0x0102030405060708;

  auto encoded = c.encode_packet(orig);
  assert_true(encoded.has_value(), "the request encodes");

  auto [decoded, consumed, ec] = c.decode_packet(gsl::span<std::byte>{ encoded.value() });
  assert_success(ec, "the encoded request decodes");
  assert_eq(consumed, encoded.value().size(), "the whole frame is consumed");
  assert_eq(decoded.command_, client_opcode::get, "the opcode survives");
  assert_eq(decoded.collection_id_, std::uint32_t{ 0x08 }, "the collection id survives");
  assert_eq(decoded.vbucket_, std::uint16_t{ 7 }, "the vbucket survives");
  assert_eq(decoded.opaque_, std::uint32_t{ 0x01020304 }, "the opaque survives");
  assert_eq(decoded.cas_, std::uint64_t{ 0x0102030405060708 }, "the CAS survives");
  assert_eq(decoded.key_, orig.key_, "the key survives");
}

auto
make_alt_frame(magic m,
               std::vector<std::uint8_t> frames_bytes,
               std::vector<std::uint8_t> trailing_value = {}) -> std::vector<std::byte>
{
  const auto frames_len = static_cast<std::uint8_t>(frames_bytes.size());
  const auto body_len = static_cast<std::uint32_t>(frames_bytes.size() + trailing_value.size());
  std::vector<std::byte> wire(24 + body_len, std::byte{ 0 });
  wire[0] = static_cast<std::byte>(m);
  wire[1] = static_cast<std::byte>(client_opcode::get);
  wire[2] = static_cast<std::byte>(frames_len); // framing extras length
  wire[3] = std::byte{ 0 };                     // key length
  wire[4] = std::byte{ 0 };                     // extras length
  wire[8] = static_cast<std::byte>((body_len >> 24U) & 0xffU);
  wire[9] = static_cast<std::byte>((body_len >> 16U) & 0xffU);
  wire[10] = static_cast<std::byte>((body_len >> 8U) & 0xffU);
  wire[11] = static_cast<std::byte>(body_len & 0xffU);
  for (std::size_t i = 0; i < frames_bytes.size(); ++i) {
    wire[24 + i] = static_cast<std::byte>(frames_bytes[i]);
  }
  for (std::size_t i = 0; i < trailing_value.size(); ++i) {
    wire[24 + frames_bytes.size() + i] = static_cast<std::byte>(trailing_value[i]);
  }
  return wire;
}

void
decoding_a_short_header_span_directly_reports_protocol_error([[maybe_unused]] context& ctx)
{
  codec c{ {} };
  for (const std::size_t len :
       { std::size_t{ 0 }, std::size_t{ 10 }, std::size_t{ 23 }, std::size_t{ 25 } }) {
    std::vector<std::byte> header(len, std::byte{ 0 });
    std::vector<std::byte> body{};
    auto [pkt, consumed, ec] =
      c.decode_packet(gsl::span<std::byte>{ header }, gsl::span<std::byte>{ body });
    assert_eq(ec,
              couchbase::errc::network::protocol_error,
              "direct decode_packet rejects a header whose length is not 24 bytes");
    assert_eq(consumed, std::size_t{ 0 }, "no bytes consumed on invalid header size");
  }

  // Declared bodylen in header must match body.size().
  std::vector<std::byte> header(24, std::byte{ 0 });
  header[0] = static_cast<std::byte>(magic::client_response);
  header[1] = static_cast<std::byte>(client_opcode::get);
  header[11] = std::byte{ 4 };
  for (const std::size_t actual_body_len : { std::size_t{ 2 }, std::size_t{ 6 } }) {
    std::vector<std::byte> body(actual_body_len, std::byte{ 0 });
    auto [pkt, consumed, ec] =
      c.decode_packet(gsl::span<std::byte>{ header }, gsl::span<std::byte>{ body });
    assert_eq(ec,
              couchbase::errc::network::protocol_error,
              "direct decode_packet rejects header bodylen mismatching body span size");
    assert_eq(consumed, std::size_t{ 0 }, "no bytes consumed on bodylen mismatch");
  }
}

void
framing_extras_truncated_before_extended_header_byte_report_protocol_error(
  [[maybe_unused]] context& ctx)
{
  codec c{ {} };
  const std::vector<std::vector<std::uint8_t>> cases{
    { 0xf0 },                   // extended frame_type byte missing at frames_len
    { 0x0f },                   // extended frame_len byte missing at frames_len
    { 0xff, 0x01 },             // extended frame_type present, extended frame_len byte missing
    { 0x02, 0x00, 0x10, 0xf0 }, // valid first frame followed by missing extended frame_type
    { 0x02, 0x00, 0x10, 0x0f }, // valid first frame followed by missing extended frame_len
  };
  for (const auto m : { magic::alt_client_request, magic::alt_client_response }) {
    for (const auto& frames : cases) {
      auto wire = make_alt_frame(m, frames);
      auto [pkt, consumed, ec] = c.decode_packet(gsl::span<std::byte>{ wire });
      assert_eq(ec,
                couchbase::errc::network::protocol_error,
                "truncated extended framing-extra header returns protocol_error");
    }
  }
}

void
framing_extras_payload_exceeding_frames_len_reports_protocol_error([[maybe_unused]] context& ctx)
{
  codec c{ {} };
  const std::vector<std::vector<std::uint8_t>> response_cases{
    { 0x02, 0x01 },             // server_duration (len 2) with 1 byte remaining
    { 0x12 },                   // read_units (len 2) with 0 bytes remaining
    { 0x22, 0x00 },             // write_units (len 2) with 1 byte remaining
    { 0x7f, 0xff },             // unsupported frame declaring 270 bytes with 0 bytes remaining
    { 0x02, 0x00, 0x10, 0x12 }, // valid first frame followed by truncated second frame at offset 3
  };
  for (const auto& frames : response_cases) {
    auto wire = make_alt_frame(magic::alt_client_response, frames);
    auto [pkt, consumed, ec] = c.decode_packet(gsl::span<std::byte>{ wire });
    assert_eq(ec,
              couchbase::errc::network::protocol_error,
              "overlong response framing-extra payload returns protocol_error");
  }

  const std::vector<std::vector<std::uint8_t>> request_cases{
    { 0x11 },             // sync_durability (len 1) with 0 bytes remaining
    { 0x13, 0x01, 0x02 }, // sync_durability with timeout (len 3) with 2 bytes remaining
    { 0x22, 0x01 },       // stream_id (len 2) with 1 byte remaining
    { 0x3f, 0xff },       // open_tracing declaring 270 bytes with 0 bytes remaining
    { 0x4f, 0xff },       // user_impersonation declaring 270 bytes with 0 bytes remaining
    { 0x7f, 0xff },       // unsupported request frame declaring 270 bytes with 0 bytes remaining
  };
  for (const auto& frames : request_cases) {
    auto wire = make_alt_frame(magic::alt_client_request, frames);
    auto [pkt, consumed, ec] = c.decode_packet(gsl::span<std::byte>{ wire });
    assert_eq(ec,
              couchbase::errc::network::protocol_error,
              "overlong request framing-extra payload returns protocol_error");
  }

  // A frame declaring 4 payload bytes inside a 2-byte framing-extras region must fail even when
  // trailing value bytes keep the total body larger than 4 bytes.
  auto wire_with_value =
    make_alt_frame(magic::alt_client_response, { 0x74, 0xaa }, { 0xbb, 0xcc, 0xdd, 0xee, 0xff });
  auto [pkt, consumed, ec] = c.decode_packet(gsl::span<std::byte>{ wire_with_value });
  assert_eq(ec,
            couchbase::errc::network::protocol_error,
            "framing-extra payload cannot bleed past frames_len into value bytes");
}

void
valid_framing_extras_decode_for_requests_and_responses([[maybe_unused]] context& ctx)
{
  codec c{ {} };

  // Response: server_duration (2B), read_units (2B), write_units (2B), unknown zero-length frame,
  // and unknown extended-type/extended-length frame (16B payload) followed by a 3-byte value.
  std::vector<std::uint8_t> resp_frames{
    0x02, 0x00, 0x10, // server_duration
    0x12, 0x00, 0x2a, // read_units = 42
    0x22, 0x01, 0x02, // write_units = 258
    0x50,             // unknown frame type 5, len 0
    0xff, 0x02, 0x01, // extended frame type 17 (15 + 2), extended len 16 (15 + 1)
  };
  for (std::uint8_t i = 0; i < 16; ++i) {
    resp_frames.push_back(i);
  }
  auto resp_wire = make_alt_frame(magic::alt_client_response, resp_frames, { 'o', 'k', '!' });
  auto [resp_pkt, resp_consumed, resp_ec] = c.decode_packet(gsl::span<std::byte>{ resp_wire });
  assert_success(resp_ec, "valid response framing extras decode");
  assert_eq(resp_consumed, resp_wire.size(), "entire response frame is consumed");
  assert_true(resp_pkt.server_duration_frame_.has_value(), "server_duration decoded");
  assert_true(resp_pkt.read_units_frame_.has_value(), "read_units decoded");
  assert_eq(resp_pkt.read_units_frame_->read_units, std::uint16_t{ 42 }, "read_units value");
  assert_true(resp_pkt.write_units_frame_.has_value(), "write_units decoded");
  assert_eq(resp_pkt.write_units_frame_->write_units, std::uint16_t{ 258 }, "write_units value");
  assert_eq(resp_pkt.unsupported_frames_.size(), std::size_t{ 2 }, "two unknown frames recorded");
  assert_eq(resp_pkt.unsupported_frames_[0].type, std::uint16_t{ 5 }, "zero-length unknown type");
  assert_true(resp_pkt.unsupported_frames_[0].data.empty(), "zero-length unknown payload");
  assert_eq(resp_pkt.unsupported_frames_[1].type, std::uint16_t{ 17 }, "extended unknown type");
  assert_eq(resp_pkt.unsupported_frames_[1].data.size(), std::size_t{ 16 }, "extended payload len");
  assert_eq(resp_pkt.value_.size(), std::size_t{ 3 }, "trailing value preserved");

  // Extended frame type 256 (0x0f + 0xf1) must stay 256 rather than wrapping to 0
  // (response_server_duration).
  auto wrap_wire = make_alt_frame(magic::alt_client_response, { 0xf2, 0xf1, 0x00, 0x10 });
  auto [wrap_pkt, wrap_consumed, wrap_ec] = c.decode_packet(gsl::span<std::byte>{ wrap_wire });
  assert_success(wrap_ec, "extended frame type 256 decodes");
  assert_false(wrap_pkt.server_duration_frame_.has_value(),
               "extended frame type 256 does not alias server_duration");
  assert_eq(wrap_pkt.unsupported_frames_.size(), std::size_t{ 1 }, "recorded as unsupported frame");
  assert_eq(wrap_pkt.unsupported_frames_[0].type, std::uint16_t{ 256 }, "extended type is 256");
  assert_eq(wrap_pkt.unsupported_frames_[0].data.size(), std::size_t{ 2 }, "payload length is 2");

  // Request: barrier, sync_durability (with timeout), stream_id, open_tracing (16B extended len),
  // preserve_expiry, and unknown frame.
  std::vector<std::uint8_t> req_frames{
    0x00,                   // barrier (len 0)
    0x13, 0x02, 0x03, 0xe8, // sync_durability level 2, timeout 1000ms
    0x22, 0x00, 0x07,       // stream_id = 7
    0x3f, 0x01,             // open_tracing len 16 (15 + 1)
  };
  for (std::uint8_t i = 0; i < 16; ++i) {
    req_frames.push_back(static_cast<std::uint8_t>('a' + i));
  }
  req_frames.push_back(0x50); // preserve_expiry (len 0)
  req_frames.push_back(0x72); // unknown frame type 7, len 2
  req_frames.push_back(0xde);
  req_frames.push_back(0xad);

  auto req_wire = make_alt_frame(magic::alt_client_request, req_frames);
  auto [req_pkt, req_consumed, req_ec] = c.decode_packet(gsl::span<std::byte>{ req_wire });
  assert_success(req_ec, "valid request framing extras decode");
  assert_eq(req_consumed, req_wire.size(), "entire request frame is consumed");
  assert_true(req_pkt.barrier_frame_.has_value(), "barrier decoded");
  assert_true(req_pkt.durability_level_frame_.has_value(), "durability level decoded");
  assert_true(req_pkt.durability_timeout_frame_.has_value(), "durability timeout decoded");
  assert_eq(req_pkt.durability_timeout_frame_->timeout.count(),
            std::int64_t{ 1000 },
            "durability timeout value");
  assert_true(req_pkt.stream_id_frame_.has_value(), "stream_id decoded");
  assert_eq(req_pkt.stream_id_frame_->stream_id, std::uint16_t{ 7 }, "stream_id value");
  assert_true(req_pkt.open_tracing_frame_.has_value(), "open_tracing decoded");
  assert_eq(req_pkt.open_tracing_frame_->trace_context.size(),
            std::size_t{ 16 },
            "open_tracing extended length decoded");
  assert_true(req_pkt.preserve_expiry_frame_.has_value(), "preserve_expiry decoded");
  assert_eq(req_pkt.unsupported_frames_.size(), std::size_t{ 1 }, "unknown request frame recorded");
  assert_eq(req_pkt.unsupported_frames_[0].type, std::uint16_t{ 7 }, "unknown request frame type");
  assert_eq(
    req_pkt.unsupported_frames_[0].data.size(), std::size_t{ 2 }, "unknown request frame length");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_collection_command_carrying_a_collection_id_is_encoded_when_collections_are_off) },
      { CASE(a_plain_command_carrying_a_collection_id_is_encoded_when_collections_are_off) },
      { CASE(a_collection_command_carrying_a_non_zero_collection_id_is_encoded) },
      { CASE(a_collection_command_carrying_a_zero_collection_id_is_encoded) },
      { CASE(a_plain_command_carrying_no_collection_id_is_encoded) },
      { CASE(a_plain_command_carrying_a_collection_id_is_rejected) },
      { CASE(observe_is_rejected_whatever_collection_id_it_carries) },
      { CASE(get_random_key_carries_its_collection_id_in_extras) },
      { CASE(decoding_an_empty_buffer_reports_end_of_stream) },
      { CASE(decoding_a_truncated_header_reports_need_more_data) },
      { CASE(decoding_a_header_whose_body_has_not_arrived_reports_need_more_data) },
      { CASE(a_get_request_survives_an_encode_decode_round_trip) },
      { CASE(decoding_a_short_header_span_directly_reports_protocol_error) },
      { CASE(framing_extras_truncated_before_extended_header_byte_report_protocol_error) },
      { CASE(framing_extras_payload_exceeding_frames_len_reports_protocol_error) },
      { CASE(valid_framing_extras_decode_for_requests_and_responses) },
    },
  };
}

} // namespace couchbase::test
