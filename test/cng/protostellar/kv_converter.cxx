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

// Unit tests for the KV converter (CXXCBC-892). Pure translation, no server (env-agnostic).

#include "framework/test_registry.hxx"

#include "core/cluster_options.hxx"
#include "core/protostellar/dispatcher.hxx"
#include "core/protostellar/kv_converter.hxx"
#include "core/utils/binary.hxx"

#include <couchbase/error_codes.hxx>

#include <google/rpc/error_details.pb.h>
#include <google/rpc/status.pb.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>

namespace couchbase::test
{
namespace
{
namespace pk = ::couchbase::core::protostellar::kv;
namespace ops = ::couchbase::core::operations;
namespace v1 = ::couchbase::kv::v1;
namespace cu = ::couchbase::core::utils;
using ::couchbase::core::document_id;
using ::couchbase::core::key_value_error_context;

auto
test_id() -> document_id
{
  return document_id{ "b", "s", "c", "k" };
}

void
get_request_encodes_location([[maybe_unused]] context& ctx)
{
  ops::get_request request;
  request.id = document_id{ "travel-sample", "inventory", "airline", "airline_10" };
  const auto proto = pk::encode(request, pk::compression_settings{});
  assert_eq(proto.bucket_name(), std::string{ "travel-sample" }, "bucket");
  assert_eq(proto.scope_name(), std::string{ "inventory" }, "scope");
  assert_eq(proto.collection_name(), std::string{ "airline" }, "collection");
  assert_eq(proto.key(), std::string{ "airline_10" }, "key");
}

void
get_response_decodes_value_cas_flags([[maybe_unused]] context& ctx)
{
  v1::GetResponse proto;
  proto.set_content_uncompressed("{\"type\":\"airline\"}");
  proto.set_cas(0x1234'5678'9abc'def0ULL);
  proto.set_content_flags(0x0200'0006U);
  const auto response = pk::decode(proto, key_value_error_context{});
  assert_false(static_cast<bool>(response.ctx.ec()), "uncompressed content decodes without error");
  assert_eq(cu::to_string(response.value), std::string{ "{\"type\":\"airline\"}" }, "value");
  assert_eq(response.cas.value(), 0x1234'5678'9abc'def0ULL, "cas");
  assert_eq(response.flags, static_cast<std::uint32_t>(0x0200'0006), "flags");
}

// The three branches of set_expiry, plus the exact cutoff. Every expectation below is behaviour
// read out of the gateway; core/protostellar/kv_converter.hxx pins the commit and the blob hashes
// the kvserver.go / helpers.go line references are against.
//
//   * a nil expiry oneof means "preserve the existing expiry" for both Upsert and Replace
//     (kvserver.go:478-484, :580-581), so "no expiry" has to be an explicit zero or a default
//     upsert/replace inherits a TTL that couchbase:// clears;
//   * expiry_secs == 0 is never-expires (helpers.go:49-51);
//   * expiry_secs is always a *duration* -- passed through when <= 2592000 and otherwise re-based
//     onto now (helpers.go:60-66) -- so a core value above the cutoff, which is already an absolute
//     epoch second, must travel in expiry_time instead (helpers.go:44-46);
//   * the gateway's own relative/absolute boundary is `expiry <= 2592000`, which is why 2592000
//     itself belongs on the relative arm.
struct expiry_case {
  std::uint32_t expiry;
  bool relative;
  std::uint32_t seconds;
  std::int64_t timestamp_seconds;
};

constexpr std::array<expiry_case, 4> expiry_cases{ {
  { 0U, true, 0U, 0 },
  { 1U, true, 1U, 0 },
  { 2'592'000U, true, 2'592'000U, 0 }, // exactly 30 days is still relative
  { 2'592'001U, false, 0U, 2'592'001 },
} };

template<typename Proto>
void
assert_expiry(const Proto& proto, const expiry_case& expected, const std::string& what)
{
  assert_true(proto.expiry_case() != Proto::EXPIRY_NOT_SET,
              what + ": the expiry oneof must be set unless preserve_expiry was requested");
  if (expected.relative) {
    assert_true(proto.expiry_case() == Proto::kExpirySecs, what + ": relative arm selected");
    assert_eq(proto.expiry_secs(), expected.seconds, what + ": expiry seconds");
  } else {
    assert_true(proto.expiry_case() == Proto::kExpiryTime, what + ": absolute arm selected");
    assert_eq(proto.expiry_time().seconds(), expected.timestamp_seconds, what + ": expiry time");
  }
}

// upsert, insert and replace all share set_expiry, so every branch is pinned on each of them.
void
expiry_encodes_every_branch_explicitly([[maybe_unused]] context& ctx)
{
  for (const auto& expected : expiry_cases) {
    const auto label = "expiry=" + std::to_string(expected.expiry);

    ops::upsert_request upsert;
    upsert.id = test_id();
    upsert.value = cu::to_binary("v");
    upsert.expiry = expected.expiry;
    assert_expiry(pk::encode(upsert, pk::compression_settings{}), expected, "upsert " + label);

    ops::insert_request insert;
    insert.id = test_id();
    insert.value = cu::to_binary("v");
    insert.expiry = expected.expiry;
    assert_expiry(pk::encode(insert, pk::compression_settings{}), expected, "insert " + label);

    ops::replace_request replace;
    replace.id = test_id();
    replace.value = cu::to_binary("v");
    replace.expiry = expected.expiry;
    assert_expiry(pk::encode(replace, pk::compression_settings{}), expected, "replace " + label);
  }
}

// The counter seed is optional in the proto, so "not supplied" and "supplied as zero" are different
// wire messages -- gocb always sends a seed and is the outlier; jvm and .NET send it only when the
// caller asked for one, which is what is pinned here. INT64_MAX is the largest representable seed
// and must still be encoded exactly; anything above it is refused by the component before encoding
// (see a_counter_seed_above_int64_max_is_rejected_before_dispatch), because this converter returns
// the request message by value and has no error channel of its own.
void
counter_initial_value_is_optional_and_encodes_its_upper_bound([[maybe_unused]] context& ctx)
{
  ops::increment_request without_seed;
  without_seed.id = test_id();
  const auto encoded_without = pk::encode(without_seed);
  assert_true(!encoded_without.has_initial(),
              "no seed was supplied, so the optional initial field stays absent");

  ops::increment_request with_zero;
  with_zero.id = test_id();
  with_zero.initial_value = 0U;
  const auto encoded_zero = pk::encode(with_zero);
  assert_true(encoded_zero.has_initial(), "a seed of zero is still a seed and must be present");
  assert_eq(encoded_zero.initial(), std::int64_t{ 0 }, "zero seed value");

  ops::increment_request at_max;
  at_max.id = test_id();
  at_max.initial_value = static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
  assert_eq(pk::encode(at_max).initial(),
            std::numeric_limits<std::int64_t>::max(),
            "the largest representable seed survives the narrowing unchanged");

  ops::decrement_request decrement_at_max;
  decrement_at_max.id = test_id();
  decrement_at_max.initial_value =
    static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
  assert_eq(pk::encode(decrement_at_max).initial(),
            std::numeric_limits<std::int64_t>::max(),
            "decrement shares set_counter_fields, so it shares the bound");
}

// The remaining expiry-bearing operations added here. `touch` is pinned separately by
// touch_always_sends_an_expiry_arm; these three shared the same defect and had no expiry assertion
// at all. Like touch, none of them has a preserve_expiry option -- GetAndTouchRequest,
// IncrementRequest and DecrementRequest have no such field in the proto -- so the oneof is the only
// channel for the expiry and it must always be set. An omitted oneof would leave the gateway
// nothing to act on, so get_and_touch(id, 0) would report success and leave the old TTL in place.
void
expiry_encodes_every_branch_for_get_and_touch_and_the_counters([[maybe_unused]] context& ctx)
{
  for (const auto& expected : expiry_cases) {
    const auto label = "expiry=" + std::to_string(expected.expiry);

    ops::get_and_touch_request get_and_touch;
    get_and_touch.id = test_id();
    get_and_touch.expiry = expected.expiry;
    assert_expiry(
      pk::encode(get_and_touch, pk::compression_settings{}), expected, "get_and_touch " + label);

    ops::increment_request increment;
    increment.id = test_id();
    increment.expiry = expected.expiry;
    assert_expiry(pk::encode(increment), expected, "increment " + label);

    ops::decrement_request decrement;
    decrement.id = test_id();
    decrement.expiry = expected.expiry;
    assert_expiry(pk::encode(decrement), expected, "decrement " + label);
  }
}

// Preserve-expiry encoding on UpsertRequest and ReplaceRequest:
//   * UpsertRequest with preserve_expiry and expiry == 0 omits the oneof and the flag;
//   * UpsertRequest with preserve_expiry and expiry > 0 sends the expiry oneof for inserts and sets
//     preserve_expiry_on_existing=true so existing documents keep their TTL;
//   * ReplaceRequest has no preserve_expiry_on_existing field, so preserve_expiry omits the oneof.
void
preserve_expiry_encodes_upsert_and_replace_expiry([[maybe_unused]] context& ctx)
{
  ops::upsert_request upsert_zero;
  upsert_zero.id = test_id();
  upsert_zero.value = cu::to_binary("v");
  upsert_zero.expiry = 0U;
  upsert_zero.preserve_expiry = true;
  const auto upsert_zero_proto = pk::encode(upsert_zero, pk::compression_settings{});
  assert_true(upsert_zero_proto.expiry_case() == v1::UpsertRequest::EXPIRY_NOT_SET,
              "upsert preserve with zero expiry omits the expiry oneof");
  assert_false(upsert_zero_proto.has_preserve_expiry_on_existing(),
               "upsert preserve with zero expiry leaves preserve_expiry_on_existing unset");

  ops::upsert_request upsert_rel;
  upsert_rel.id = test_id();
  upsert_rel.value = cu::to_binary("v");
  upsert_rel.expiry = 300U;
  upsert_rel.preserve_expiry = true;
  const auto upsert_rel_proto = pk::encode(upsert_rel, pk::compression_settings{});
  assert_true(upsert_rel_proto.expiry_case() == v1::UpsertRequest::kExpirySecs,
              "upsert preserve with relative expiry sends expiry_secs");
  assert_eq(upsert_rel_proto.expiry_secs(),
            static_cast<std::uint32_t>(300),
            "upsert preserve carries the relative expiry value");
  assert_true(upsert_rel_proto.has_preserve_expiry_on_existing() &&
                upsert_rel_proto.preserve_expiry_on_existing(),
              "upsert preserve with non-zero expiry sets preserve_expiry_on_existing");

  ops::upsert_request upsert_abs;
  upsert_abs.id = test_id();
  upsert_abs.value = cu::to_binary("v");
  upsert_abs.expiry = 2'592'001U;
  upsert_abs.preserve_expiry = true;
  const auto upsert_abs_proto = pk::encode(upsert_abs, pk::compression_settings{});
  assert_true(upsert_abs_proto.expiry_case() == v1::UpsertRequest::kExpiryTime,
              "upsert preserve with absolute expiry sends expiry_time");
  assert_eq(upsert_abs_proto.expiry_time().seconds(),
            static_cast<std::int64_t>(2'592'001),
            "upsert preserve carries the absolute expiry timestamp");
  assert_true(upsert_abs_proto.has_preserve_expiry_on_existing() &&
                upsert_abs_proto.preserve_expiry_on_existing(),
              "upsert preserve with absolute expiry sets preserve_expiry_on_existing");

  // ReplaceRequest has no preserve_expiry_on_existing field, so an absent oneof is the only
  // available encoding there.
  ops::replace_request replace;
  replace.id = test_id();
  replace.value = cu::to_binary("v");
  replace.expiry = 300U;
  replace.preserve_expiry = true;
  assert_true(pk::encode(replace, pk::compression_settings{}).expiry_case() ==
                v1::ReplaceRequest::EXPIRY_NOT_SET,
              "replace expresses preserve by omitting the expiry oneof");

  // With the flag off, a default replace sends expiry_secs=0 to clear the TTL.
  ops::replace_request plain;
  plain.id = test_id();
  plain.value = cu::to_binary("v");
  const auto plain_proto = pk::encode(plain, pk::compression_settings{});
  assert_true(plain_proto.expiry_case() == v1::ReplaceRequest::kExpirySecs,
              "a default replace sends an explicit expiry");
  assert_eq(plain_proto.expiry_secs(), static_cast<std::uint32_t>(0), "...and it is zero");
}

// The gateway rejects two Upsert shapes with InvalidArgument, so the encoder must never emit them
// for any combination of the two inputs it derives them from:
//
//   * preserve_expiry_on_existing set while the expiry oneof is absent;
//   * preserve_expiry_on_existing set while the oneof carries a zero.
//
// When preserve_expiry is true and expiry is non-zero, both the expiry oneof and
// preserve_expiry_on_existing=true are sent so inserts get the TTL and updates keep theirs.
void
upsert_never_emits_a_gateway_rejected_expiry_shape([[maybe_unused]] context& ctx)
{
  for (const bool preserve : { false, true }) {
    for (const auto& expected : expiry_cases) {
      ops::upsert_request request;
      request.id = test_id();
      request.value = cu::to_binary("v");
      request.expiry = expected.expiry;
      request.preserve_expiry = preserve;
      const auto proto = pk::encode(request, pk::compression_settings{});

      const std::string label = std::string{ "preserve=" } + (preserve ? "true" : "false") +
                                " expiry=" + std::to_string(expected.expiry);
      if (preserve && expected.expiry == 0U) {
        assert_false(proto.has_preserve_expiry_on_existing(),
                     label + ": preserve_expiry_on_existing is unset when expiry is zero");
        assert_true(proto.expiry_case() == v1::UpsertRequest::EXPIRY_NOT_SET,
                    label + ": preserve with zero expiry omits the oneof");
      } else if (preserve) {
        assert_true(proto.has_preserve_expiry_on_existing() && proto.preserve_expiry_on_existing(),
                    label + ": preserve_expiry_on_existing is set when expiry is non-zero");
        assert_expiry(proto, expected, label);
      } else {
        assert_false(proto.has_preserve_expiry_on_existing(),
                     label + ": preserve_expiry_on_existing is unset when preserve is false");
        assert_expiry(proto, expected, label);
      }
    }
  }
}

// Touch and GetAndTouch have no preserve concept and reject an absent oneof outright -- their arm
// dispatch falls through to "Expiry time specification is unknown." (kvserver.go:297-303 for Touch,
// :131-137 for GetAndTouch). A zero expiry therefore has to be sent, not omitted; the gateway maps
// it to never-expires (helpers.go:49-51), which is what touch(0) means on the classic path too.
void
touch_always_sends_an_expiry_arm([[maybe_unused]] context& ctx)
{
  for (const auto& expected : expiry_cases) {
    ops::touch_request touch;
    touch.id = test_id();
    touch.expiry = expected.expiry;
    assert_expiry(pk::encode(touch), expected, "touch expiry=" + std::to_string(expected.expiry));
  }
}

void
upsert_request_encodes_all_fields([[maybe_unused]] context& ctx)
{
  ops::upsert_request request;
  request.id = test_id();
  request.value = cu::to_binary("document-body");
  request.flags = 0x0000'0006U;
  request.expiry = 300U;
  request.durability_level = couchbase::durability_level::majority;

  const auto proto = pk::encode(request, pk::compression_settings{});
  assert_eq(proto.content_uncompressed(), std::string{ "document-body" }, "content");
  assert_eq(proto.content_flags(), static_cast<std::uint32_t>(6), "flags");
  assert_true(proto.expiry_case() == v1::UpsertRequest::kExpirySecs, "expiry uses seconds");
  assert_eq(proto.expiry_secs(), static_cast<std::uint32_t>(300), "expiry seconds");
  assert_false(proto.preserve_expiry_on_existing(), "preserve expiry is off unless requested");
  assert_true(proto.has_durability_level(), "durability set");
  assert_true(proto.durability_level() == v1::DURABILITY_LEVEL_MAJORITY, "durability majority");
}

void
mutation_response_decodes_cas_and_token([[maybe_unused]] context& ctx)
{
  v1::UpsertResponse proto;
  proto.set_cas(0xaa55ULL);
  auto* token = proto.mutable_mutation_token();
  token->set_bucket_name("b");
  token->set_vbucket_id(42U);
  token->set_vbucket_uuid(0xdead'beefULL);
  token->set_seq_no(1234ULL);

  const auto response = pk::decode(proto, key_value_error_context{});
  assert_eq(response.cas.value(), 0xaa55ULL, "cas");
  assert_eq(response.token.bucket_name(), std::string{ "b" }, "token bucket");
  assert_eq(response.token.partition_id(), static_cast<std::uint16_t>(42), "token vbucket id");
  assert_eq(response.token.partition_uuid(), 0xdead'beefULL, "token vbucket uuid");
  assert_eq(response.token.sequence_number(), static_cast<std::uint64_t>(1234), "token seqno");
}

void
replace_and_remove_encode_cas([[maybe_unused]] context& ctx)
{
  ops::replace_request replace;
  replace.id = test_id();
  replace.value = cu::to_binary("v");
  replace.cas = couchbase::cas{ 0x99ULL };
  const auto replace_proto = pk::encode(replace, pk::compression_settings{});
  assert_true(replace_proto.has_cas(), "replace carries cas");
  assert_eq(replace_proto.cas(), 0x99ULL, "replace cas value");

  ops::remove_request remove;
  remove.id = test_id();
  remove.cas = couchbase::cas{ 0x77ULL };
  remove.durability_level = couchbase::durability_level::persist_to_majority;
  const auto remove_proto = pk::encode(remove);
  assert_true(remove_proto.has_cas(), "remove carries cas");
  assert_eq(remove_proto.cas(), 0x77ULL, "remove cas value");
  assert_true(remove_proto.durability_level() == v1::DURABILITY_LEVEL_PERSIST_TO_MAJORITY,
              "remove durability");
}

// Each durable level must map onto its own proto level, `majority_and_persist_to_active` included —
// it was the one level nothing asserted.
//
// This is the mapping's only guard, and no live case can stand in for it. The proto enum has no
// NONE member and starts at MAJORITY = 0, so the three durable levels occupy 0, 1, 2 in declaration
// order; a level shifted by one is still a value the gateway accepts, so the write succeeds and the
// caller silently gets weaker or stronger guarantees than were asked for.
void
durability_levels_map_to_their_own_proto_levels([[maybe_unused]] context& ctx)
{
  assert_true(pk::to_proto_durability(couchbase::durability_level::majority) ==
                v1::DURABILITY_LEVEL_MAJORITY,
              "majority");
  assert_true(
    pk::to_proto_durability(couchbase::durability_level::majority_and_persist_to_active) ==
      v1::DURABILITY_LEVEL_MAJORITY_AND_PERSIST_TO_ACTIVE,
    "majority_and_persist_to_active");
  assert_true(pk::to_proto_durability(couchbase::durability_level::persist_to_majority) ==
                v1::DURABILITY_LEVEL_PERSIST_TO_MAJORITY,
              "persist_to_majority");
}

void
durability_none_is_left_unset([[maybe_unused]] context& ctx)
{
  assert_false(pk::to_proto_durability(couchbase::durability_level::none).has_value(),
               "none -> unset");

  ops::insert_request insert;
  insert.id = test_id();
  insert.value = cu::to_binary("v");
  insert.durability_level = couchbase::durability_level::none;
  const auto proto = pk::encode(insert, pk::compression_settings{});
  assert_false(proto.has_durability_level(), "insert leaves durability unset for none");
}

void
lifecycle_ops_encode_expected_fields([[maybe_unused]] context& ctx)
{
  ops::touch_request touch;
  touch.id = document_id{ "b", "s", "c", "k" };
  touch.expiry = 120U;
  const auto touch_proto = pk::encode(touch);
  assert_eq(touch_proto.key(), std::string{ "k" }, "touch key");
  assert_true(touch_proto.expiry_case() == v1::TouchRequest::kExpirySecs, "touch expiry secs");
  assert_eq(touch_proto.expiry_secs(), static_cast<std::uint32_t>(120), "touch expiry value");

  ops::get_and_lock_request lock;
  lock.id = document_id{ "b", "s", "c", "k" };
  lock.lock_time = 30U;
  assert_eq(pk::encode(lock, pk::compression_settings{}).lock_time_secs(),
            static_cast<std::uint32_t>(30),
            "lock time");

  ops::unlock_request unlock;
  unlock.id = document_id{ "b", "s", "c", "k" };
  unlock.cas = couchbase::cas{ 0x42ULL };
  assert_eq(pk::encode(unlock).cas(), 0x42ULL, "unlock cas");
}

void
exists_and_lock_responses_decode([[maybe_unused]] context& ctx)
{
  v1::ExistsResponse exists_proto;
  exists_proto.set_result(true);
  exists_proto.set_cas(0x9ULL);
  const auto exists = pk::decode(exists_proto, key_value_error_context{});
  assert_true(exists.exists(), "exists result");
  assert_eq(exists.cas.value(), 0x9ULL, "exists cas");

  v1::GetAndLockResponse lock_proto;
  lock_proto.set_content_uncompressed("locked-value");
  lock_proto.set_cas(0xabcULL);
  lock_proto.set_content_flags(0x06U);
  const auto locked = pk::decode(lock_proto, key_value_error_context{});
  assert_eq(cu::to_string(locked.value), std::string{ "locked-value" }, "get_and_lock value");
  assert_eq(locked.cas.value(), 0xabcULL, "get_and_lock cas");
}

void
counter_encodes_and_decodes([[maybe_unused]] context& ctx)
{
  ops::increment_request inc;
  inc.id = document_id{ "b", "s", "c", "counter" };
  inc.delta = 5ULL;
  inc.initial_value = 42ULL;
  inc.expiry = 100U;
  inc.durability_level = couchbase::durability_level::majority;
  const auto proto = pk::encode(inc);
  assert_eq(proto.delta(), 5ULL, "counter delta");
  assert_true(proto.has_initial(), "counter initial set");
  assert_eq(proto.initial(), std::int64_t{ 42 }, "counter initial value");
  assert_true(proto.expiry_case() == v1::IncrementRequest::kExpirySecs, "counter expiry secs");
  assert_true(proto.has_durability_level(), "counter durability set");

  v1::IncrementResponse resp;
  resp.set_cas(0x1ULL);
  resp.set_content(43);
  const auto result = pk::decode(resp, key_value_error_context{});
  assert_eq(result.content, static_cast<std::uint64_t>(43), "counter content");
  assert_eq(result.cas.value(), 0x1ULL, "counter cas");
}

void
append_encodes_content_and_cas([[maybe_unused]] context& ctx)
{
  ops::append_request append;
  append.id = document_id{ "b", "s", "c", "k" };
  append.value = cu::to_binary("-tail");
  append.cas = couchbase::cas{ 0x55ULL };
  const auto proto = pk::encode(append);
  assert_eq(proto.content(), std::string{ "-tail" }, "append content");
  assert_true(proto.has_cas(), "append cas set");
  assert_eq(proto.cas(), 0x55ULL, "append cas value");
}

// Every read that can carry a document body opts in, get_projected included: the gateway serves
// projections from the same Get handler as a full read, so a projected read that stayed silent
// would be the one path unable to accept a compressed body. gocb, the Java SDK and the .NET SDK all
// put the projection paths and the compression mode on the same request.
void
read_compression_opt_in_follows_settings([[maybe_unused]] context& ctx)
{
  ops::get_request get;
  get.id = test_id();
  ops::get_projected_request projected;
  projected.id = test_id();
  projected.projections = { "foo" };
  ops::get_and_lock_request lock;
  lock.id = test_id();
  ops::get_and_touch_request touch;
  touch.id = test_id();

  const auto opted_in = [](const auto& proto, const std::string& label) {
    assert_true(proto.has_compression(), label + ": enabled -> compression field present");
    assert_true(proto.compression() == v1::COMPRESSION_ENABLED_OPTIONAL,
                label + ": enabled -> OPTIONAL, never ALWAYS");
  };
  const pk::compression_settings enabled{ true };
  opted_in(pk::encode(get, enabled), "get");
  opted_in(pk::encode(projected, enabled), "get_projected");
  opted_in(pk::encode(lock, enabled), "get_and_lock");
  opted_in(pk::encode(touch, enabled), "get_and_touch");

  const pk::compression_settings disabled{ false };
  assert_false(pk::encode(get, disabled).has_compression(), "get: disabled -> field unset");
  assert_false(pk::encode(projected, disabled).has_compression(),
               "get_projected: disabled -> field unset");
  assert_false(pk::encode(lock, disabled).has_compression(),
               "get_and_lock: disabled -> field unset");
  assert_false(pk::encode(touch, disabled).has_compression(),
               "get_and_touch: disabled -> field unset");
}

// The gateway may answer any opted-in read with the compressed arm, so every read decoder has to
// inflate it. A path that read content_uncompressed directly would hand back the empty-string
// singleton with a success status.
void
every_read_path_decodes_compressed_content([[maybe_unused]] context& ctx)
{
  const std::string plain(256, 'x');
  const auto frame = pk::maybe_compress(cu::to_binary(plain), pk::compression_settings{});
  assert_true(frame.has_value(), "the fixture value is compressible");

  v1::GetResponse get_proto;
  get_proto.set_content_compressed(*frame);
  assert_eq(cu::to_string(pk::decode(get_proto, key_value_error_context{}).value), plain, "get");

  ops::get_projected_request projected;
  projected.id = test_id();
  assert_eq(cu::to_string(pk::decode(get_proto, key_value_error_context{}, projected).value),
            plain,
            "get_projected");

  v1::GetAndLockResponse lock_proto;
  lock_proto.set_content_compressed(*frame);
  assert_eq(
    cu::to_string(pk::decode(lock_proto, key_value_error_context{}).value), plain, "get_and_lock");

  v1::GetAndTouchResponse touch_proto;
  touch_proto.set_content_compressed(*frame);
  assert_eq(cu::to_string(pk::decode(touch_proto, key_value_error_context{}).value),
            plain,
            "get_and_touch");
}

void
compression_round_trips_large_values([[maybe_unused]] context& ctx)
{
  const std::string big(1024, 'a'); // well over min_size and highly compressible
  ops::upsert_request request;
  request.id = document_id{ "b", "s", "c", "k" };
  request.value = cu::to_binary(big);

  const auto compressed = pk::encode(request, pk::compression_settings{ true });
  assert_true(compressed.content_case() == v1::UpsertRequest::kContentCompressed,
              "large compressible value is snappy-compressed");

  // A compressed response must snappy-decode back to the original (never empty-as-success).
  v1::GetResponse response;
  response.set_content_compressed(compressed.content_compressed());
  const auto decoded = pk::decode(response, key_value_error_context{});
  assert_eq(cu::to_string(decoded.value), big, "content_compressed decodes to the original value");

  const auto raw = pk::encode(request, pk::compression_settings{ false });
  assert_true(raw.content_case() == v1::UpsertRequest::kContentUncompressed,
              "compression disabled sends raw content");
}

// A gateway emitting an undecodable snappy frame must not surface as an empty document -- an empty
// value with a valid CAS is indistinguishable from a real empty one, which is the same silent
// data-loss trap the unguarded content oneof had before compression landed. decode_content returns
// nullopt and the decoder reports the server-side fault instead of inventing a value.
void
malformed_compressed_content_fails_closed([[maybe_unused]] context& ctx)
{
  v1::GetResponse proto;
  proto.set_content_compressed(std::string(64, '\xff')); // not a snappy frame
  proto.set_cas(0x1234ULL);
  proto.set_content_flags(0x0200'0006U);

  const auto response = pk::decode(proto, key_value_error_context{});
  assert_true(response.ctx.ec() == errc::common::internal_server_failure,
              "undecodable compressed content is reported rather than silently emptied");
  assert_true(response.value.empty(), "no invented value is handed back");

  ops::get_projected_request projected;
  projected.id = test_id();
  const auto projected_response = pk::decode(proto, key_value_error_context{}, projected);
  assert_true(projected_response.ctx.ec() == errc::common::internal_server_failure,
              "a projected read reports it too");
  assert_true(projected_response.value.empty(), "no invented projected value is handed back");
}

// snappy sizes its output buffer from the length declared in the frame header before it validates
// the body, so an inflated length is an allocation request. Nothing larger than the transport's
// maximum message size can have been carried here, and a std::bad_alloc raised inside a gRPC
// completion would take the process down rather than fail the operation.
void
an_oversized_declared_length_is_refused([[maybe_unused]] context& ctx)
{
  std::optional<std::string> frame;
  {
    const std::string oversized(couchbase::core::protostellar::max_receive_message_size + 1, 'a');
    frame = pk::maybe_compress(cu::to_binary(oversized), pk::compression_settings{});
  }
  assert_true(frame.has_value(), "the fixture compresses");
  assert_false(pk::snappy_uncompress(*frame).has_value(),
               "a frame declaring more than the transport can carry is refused, not inflated");

  v1::GetResponse proto;
  proto.set_content_compressed(*frame);
  const auto response = pk::decode(proto, key_value_error_context{});
  assert_true(response.ctx.ec() == errc::common::internal_server_failure,
              "the refusal surfaces as an error rather than an empty value");
}

void
the_min_size_threshold_admits_a_value_of_exactly_min_size([[maybe_unused]] context& ctx)
{
  const pk::compression_settings settings{};
  const auto compresses = [&settings](std::size_t size) {
    ops::upsert_request request;
    request.id = test_id();
    request.value = cu::to_binary(std::string(size, 'a'));
    return pk::encode(request, settings).content_case() == v1::UpsertRequest::kContentCompressed;
  };
  assert_false(compresses(settings.min_size - 1), "one byte below min_size is sent raw");
  assert_true(compresses(settings.min_size), "a value of exactly min_size is compressed");
}

// min_ratio is the largest compressed/original ratio still worth sending, so a value landing
// exactly on it is compressed. The threshold is derived from the fixture's own compressed size over
// a power-of-two original, which makes both the division and the comparison exact in binary
// floating point -- an approximate ratio would not tell the inclusive bound from the exclusive one.
void
the_min_ratio_threshold_is_inclusive([[maybe_unused]] context& ctx)
{
  const std::string original(1024, 'a');
  const auto value = cu::to_binary(original);
  const auto measured = pk::maybe_compress(value, pk::compression_settings{ true, 32, 1.0 });
  assert_true(measured.has_value(), "the fixture compresses at ratio 1.0");
  const auto exact_ratio = static_cast<double>(measured->size()) / static_cast<double>(1024);

  assert_true(
    pk::maybe_compress(value, pk::compression_settings{ true, 32, exact_ratio }).has_value(),
    "a value landing exactly on min_ratio is compressed");
  const auto below = static_cast<double>(measured->size() - 1) / static_cast<double>(1024);
  assert_false(pk::maybe_compress(value, pk::compression_settings{ true, 32, below }).has_value(),
               "a value that misses min_ratio is sent raw");
}

// A value can clear min_size and still be worth sending raw. Without the ratio check every
// incompressible payload would go out larger than it arrived.
void
an_incompressible_value_is_sent_uncompressed([[maybe_unused]] context& ctx)
{
  // A fixed linear congruential sequence rather than <random>: the bytes have to be the same on
  // every platform for the ratio the assertion depends on to be the same.
  std::uint32_t state{ 20260806U };
  std::string noise;
  noise.reserve(4096);
  while (noise.size() < 4096) {
    state = (state * 1103515245U) + 12345U;
    noise.push_back(static_cast<char>((state >> 16U) & 0xFFU));
  }

  ops::upsert_request request;
  request.id = test_id();
  request.value = cu::to_binary(noise);
  const auto proto = pk::encode(request, pk::compression_settings{});
  assert_true(proto.content_case() == v1::UpsertRequest::kContentUncompressed,
              "a value snappy cannot shrink past min_ratio is sent raw");
}

void
cluster_options_maps_compression_settings([[maybe_unused]] context& ctx)
{
  couchbase::core::cluster_options options;
  options.enable_compression = false;
  options.compression_min_size = 128;
  options.compression_min_ratio = 0.5;

  const auto settings = couchbase::core::make_compression_settings(options);
  assert_false(settings.enabled, "enable_compression mapped");
  assert_eq(settings.min_size, std::size_t{ 128 }, "min_size mapped");
  assert_eq(settings.min_ratio, 0.5, "min_ratio mapped");
}

void
custom_compression_thresholds_are_honoured([[maybe_unused]] context& ctx)
{
  const std::string text(256, 'a');
  ops::upsert_request request;
  request.id = test_id();
  request.value = cu::to_binary(text);

  const pk::compression_settings custom{ true, 512, 0.83 };
  const auto proto = pk::encode(request, custom);
  assert_true(proto.content_case() == v1::UpsertRequest::kContentUncompressed,
              "payload below custom min_size is sent uncompressed");
}

void
lookup_in_encodes_location_specs_and_flags([[maybe_unused]] context& ctx)
{
  using couchbase::core::impl::subdoc::build_lookup_in_path_flags;
  using couchbase::core::impl::subdoc::command;
  using couchbase::core::impl::subdoc::opcode;

  ops::lookup_in_request request;
  request.id = document_id{ "travel-sample", "inventory", "airline", "airline_10" };
  request.specs = {
    command{ opcode::get, "name", {}, build_lookup_in_path_flags(false, false) },
    command{ opcode::exists, "iata", {}, build_lookup_in_path_flags(false, false) },
    command{ opcode::get, "$document.exptime", {}, build_lookup_in_path_flags(true, false) },
    command{ opcode::get_count, "routes", {}, build_lookup_in_path_flags(false, false) },
    command{ opcode::exists, "$document.flags", {}, build_lookup_in_path_flags(true, false) },
    command{ opcode::get_doc, "", {}, build_lookup_in_path_flags(false, false) },
  };

  const auto proto = pk::encode(request);
  assert_eq(proto.bucket_name(), std::string{ "travel-sample" }, "bucket");
  assert_eq(proto.scope_name(), std::string{ "inventory" }, "scope");
  assert_eq(proto.collection_name(), std::string{ "airline" }, "collection");
  assert_eq(proto.key(), std::string{ "airline_10" }, "key");
  assert_false(proto.has_flags(), "flags message omitted");
  assert_eq(proto.specs_size(), 6, "all six specs encoded with XATTR specs partitioned first");

  assert_true(proto.specs(0).operation() == v1::LookupInRequest::Spec::OPERATION_GET,
              "xattr get partitioned to wire index 0");
  assert_eq(proto.specs(0).path(), std::string{ "$document.exptime" }, "first xattr path");
  assert_true(proto.specs(0).has_flags() && proto.specs(0).flags().xattr(), "first xattr flag set");

  assert_true(proto.specs(1).operation() == v1::LookupInRequest::Spec::OPERATION_EXISTS,
              "xattr exists partitioned to wire index 1");
  assert_eq(proto.specs(1).path(), std::string{ "$document.flags" }, "second xattr path");
  assert_true(proto.specs(1).has_flags() && proto.specs(1).flags().xattr(),
              "second xattr flag set");

  assert_true(proto.specs(2).operation() == v1::LookupInRequest::Spec::OPERATION_GET,
              "body get -> OPERATION_GET at wire index 2");
  assert_eq(proto.specs(2).path(), std::string{ "name" }, "get path");
  assert_false(proto.specs(2).has_flags(), "non-xattr spec omits flags");

  assert_true(proto.specs(3).operation() == v1::LookupInRequest::Spec::OPERATION_EXISTS,
              "body exists -> OPERATION_EXISTS at wire index 3");
  assert_eq(proto.specs(3).path(), std::string{ "iata" }, "exists path");

  assert_true(proto.specs(4).operation() == v1::LookupInRequest::Spec::OPERATION_COUNT,
              "body get_count -> OPERATION_COUNT at wire index 4");
  assert_eq(proto.specs(4).path(), std::string{ "routes" }, "get_count path");

  assert_true(proto.specs(5).operation() == v1::LookupInRequest::Spec::OPERATION_GET,
              "get_doc -> OPERATION_GET with empty path at wire index 5");
  assert_eq(proto.specs(5).path(), std::string{}, "get_doc path is empty");

  v1::LookupInResponse resp_proto;
  resp_proto.set_cas(0x1234ULL);
  resp_proto.add_specs()->set_content("100");
  resp_proto.add_specs()->set_content("true");
  resp_proto.add_specs()->set_content(R"("40-Mile Air")");
  resp_proto.add_specs()->set_content("false");
  resp_proto.add_specs()->set_content("7");
  resp_proto.add_specs()->set_content(R"({"name":"40-Mile Air"})");

  const auto decoded = pk::decode(resp_proto, key_value_error_context{}, request);
  assert_eq(decoded.fields.size(), std::size_t{ 6 }, "six fields remapped back to caller order");
  assert_eq(decoded.fields[0].original_index, std::size_t{ 0 }, "caller index 0");
  assert_eq(
    cu::to_string(decoded.fields[0].value), std::string{ R"("40-Mile Air")" }, "caller 0 value");
  assert_eq(decoded.fields[1].original_index, std::size_t{ 1 }, "caller index 1");
  assert_false(decoded.fields[1].exists, "exists=false at caller index 1");
  assert_eq(decoded.fields[2].original_index, std::size_t{ 2 }, "caller index 2");
  assert_eq(cu::to_string(decoded.fields[2].value), std::string{ "100" }, "xattr value at 2");
  assert_eq(decoded.fields[3].original_index, std::size_t{ 3 }, "caller index 3");
  assert_eq(cu::to_string(decoded.fields[3].value), std::string{ "7" }, "count value at 3");
  assert_eq(decoded.fields[4].original_index, std::size_t{ 4 }, "caller index 4");
  assert_true(decoded.fields[4].exists, "xattr exists=true at caller index 4");
  assert_eq(decoded.fields[5].original_index, std::size_t{ 5 }, "caller index 5");
  assert_eq(cu::to_string(decoded.fields[5].value),
            std::string{ R"({"name":"40-Mile Air"})" },
            "full doc value at caller index 5");
}

void
lookup_in_decodes_spec_values_and_exists_semantics([[maybe_unused]] context& ctx)
{
  using couchbase::core::impl::subdoc::command;
  using couchbase::core::impl::subdoc::opcode;

  ops::lookup_in_request request;
  request.id = test_id();
  request.specs = {
    command{ opcode::get, "name", {}, {} },
    command{ opcode::get_count, "items", {}, {} },
    command{ opcode::exists, "present", {}, {} },
    command{ opcode::exists, "absent", {}, {} },
    command{ opcode::exists, "absent_via_status", {}, {} },
    command{ opcode::exists, "bad..path", {}, {} },
  };

  v1::LookupInResponse proto;
  proto.set_cas(0x7788ULL);
  proto.add_specs()->set_content(R"("Couchbase")");
  proto.add_specs()->set_content("3");
  proto.add_specs()->set_content("true");
  proto.add_specs()->set_content("false");
  auto* status_absent_exists = proto.add_specs();
  status_absent_exists->mutable_status()->set_code(
    static_cast<std::int32_t>(grpc::StatusCode::NOT_FOUND));
  google::rpc::ResourceInfo path_resource;
  path_resource.set_resource_type("path");
  assert_true(status_absent_exists->mutable_status()->add_details()->PackFrom(path_resource),
              "PackFrom succeeded");
  auto* invalid_exists = proto.add_specs();
  invalid_exists->mutable_status()->set_code(
    static_cast<std::int32_t>(grpc::StatusCode::INVALID_ARGUMENT));

  const auto response = pk::decode(proto, key_value_error_context{}, request);
  assert_false(static_cast<bool>(response.ctx.ec()),
               "top-level context stays clear when RPC succeeded");
  assert_eq(response.cas.value(), 0x7788ULL, "cas decoded");
  assert_eq(response.fields.size(), std::size_t{ 6 }, "all specs decoded");

  assert_false(static_cast<bool>(response.fields[0].ec), "get spec succeeded");
  assert_true(response.fields[0].exists, "get spec exists");
  assert_eq(cu::to_string(response.fields[0].value), std::string{ R"("Couchbase")" }, "get value");

  assert_false(static_cast<bool>(response.fields[1].ec), "count spec succeeded");
  assert_true(response.fields[1].exists, "count spec exists");
  assert_eq(cu::to_string(response.fields[1].value), std::string{ "3" }, "count value");

  assert_false(static_cast<bool>(response.fields[2].ec), "exists=true has no error");
  assert_true(response.fields[2].exists, "exists=true sets exists");
  assert_eq(
    cu::to_string(response.fields[2].value), std::string{ "true" }, "exists=true JSON value");

  assert_false(static_cast<bool>(response.fields[3].ec),
               "exists=false has no error so content_as<bool> returns false without throwing");
  assert_false(response.fields[3].exists, "exists=false clears exists");
  assert_eq(
    cu::to_string(response.fields[3].value), std::string{ "false" }, "exists=false JSON value");

  assert_false(static_cast<bool>(response.fields[4].ec),
               "exists with path_not_found status suppresses field error");
  assert_false(response.fields[4].exists, "exists with path_not_found status sets exists=false");
  assert_eq(cu::to_string(response.fields[4].value),
            std::string{ "false" },
            "exists with path_not_found status populates JSON false");

  assert_true(response.fields[5].ec == couchbase::errc::common::invalid_argument,
              "exists with INVALID_ARGUMENT preserves spec error so exists() throws");
  assert_false(response.fields[5].exists, "failed exists spec reports exists=false");
  assert_true(response.ctx.first_error_index() == std::optional<std::size_t>{ 5 },
              "first_error_index skips suppressed path_not_found exists and points to index 5");
  assert_true(response.ctx.first_error_path() == std::optional<std::string>{ "bad..path" },
              "first_error_path records the failing spec path");
}

void
lookup_in_partial_failure_keeps_top_level_context_clear([[maybe_unused]] context& ctx)
{
  using couchbase::core::impl::subdoc::build_lookup_in_path_flags;
  using couchbase::core::impl::subdoc::command;
  using couchbase::core::impl::subdoc::opcode;

  ops::lookup_in_request request;
  request.id = test_id();
  request.specs = {
    command{ opcode::get, "ok", {}, {} },
    command{ opcode::get, "missing.path", {}, {} },
    command{ opcode::get_count, "not_an_array", {}, {} },
    command{ opcode::get, "$document.missing", {}, build_lookup_in_path_flags(true, false) },
  };

  // Wire order partitions caller index 3 ($document.missing) to wire index 0, followed by caller
  // indices 0, 1, and 2 at wire indices 1, 2, and 3. Even though wire index 0 fails first on the
  // wire, first_error_index and first_error_path must report caller index 1 ("missing.path").
  v1::LookupInResponse proto;
  proto.set_cas(0x99aaULL);

  auto* xattr_missing_spec = proto.add_specs();
  xattr_missing_spec->mutable_status()->set_code(
    static_cast<std::int32_t>(grpc::StatusCode::NOT_FOUND));
  google::rpc::ResourceInfo xattr_path_resource;
  xattr_path_resource.set_resource_type("path");
  assert_true(xattr_missing_spec->mutable_status()->add_details()->PackFrom(xattr_path_resource),
              "PackFrom succeeded");

  proto.add_specs()->set_content("42");

  auto* missing_spec = proto.add_specs();
  missing_spec->mutable_status()->set_code(static_cast<std::int32_t>(grpc::StatusCode::NOT_FOUND));
  google::rpc::ResourceInfo path_resource;
  path_resource.set_resource_type("path");
  assert_true(missing_spec->mutable_status()->add_details()->PackFrom(path_resource),
              "PackFrom succeeded");

  auto* mismatch_spec = proto.add_specs();
  mismatch_spec->mutable_status()->set_code(
    static_cast<std::int32_t>(grpc::StatusCode::FAILED_PRECONDITION));
  google::rpc::PreconditionFailure pf;
  pf.add_violations()->set_type("PATH_MISMATCH");
  assert_true(mismatch_spec->mutable_status()->add_details()->PackFrom(pf), "PackFrom succeeded");

  const auto response = pk::decode(proto, key_value_error_context{}, request);
  assert_false(static_cast<bool>(response.ctx.ec()),
               "per-spec failures do not set top-level ctx.ec()");
  assert_eq(response.cas.value(), 0x99aaULL, "cas preserved on partial failure");
  assert_false(static_cast<bool>(response.fields[0].ec), "spec 0 succeeded");
  assert_eq(cu::to_string(response.fields[0].value), std::string{ "42" }, "spec 0 value");
  assert_true(response.fields[1].ec == couchbase::errc::key_value::path_not_found,
              "spec 1 mapped to path_not_found");
  assert_false(response.fields[1].exists, "spec 1 does not exist");
  assert_true(response.fields[2].ec == couchbase::errc::key_value::path_mismatch,
              "spec 2 mapped to path_mismatch");
  assert_true(response.fields[3].ec == couchbase::errc::key_value::path_not_found,
              "xattr spec 3 mapped to path_not_found");
  assert_true(response.ctx.first_error_index() == std::optional<std::size_t>{ 1 },
              "first_error_index records the first failing spec in caller order (1, not 3)");
  assert_true(response.ctx.first_error_path() == std::optional<std::string>{ "missing.path" },
              "first_error_path records the first failing spec path in caller order");
}

void
lookup_in_mismatched_spec_count_fails_closed([[maybe_unused]] context& ctx)
{
  using couchbase::core::impl::subdoc::command;
  using couchbase::core::impl::subdoc::opcode;

  ops::lookup_in_request request;
  request.id = test_id();
  request.specs = {
    command{ opcode::get, "a", {}, {} },
    command{ opcode::get, "b", {}, {} },
  };

  v1::LookupInResponse proto;
  proto.add_specs()->set_content("1");

  const auto response = pk::decode(proto, key_value_error_context{}, request);
  assert_true(response.ctx.ec() == couchbase::errc::common::internal_server_failure,
              "truncated spec list fails closed as internal_server_failure");
}

void
mutate_in_encodes_all_opcodes_store_semantics_durability_cas_and_flags(
  [[maybe_unused]] context& ctx)
{
  using couchbase::core::impl::subdoc::build_mutate_in_path_flags;
  using couchbase::core::impl::subdoc::command;
  using couchbase::core::impl::subdoc::opcode;

  ops::mutate_in_request request;
  request.id = test_id();
  request.cas = couchbase::cas{ 0x1234ULL };
  request.store_semantics = couchbase::store_semantics::upsert;
  request.durability_level = couchbase::durability_level::majority_and_persist_to_active;
  request.specs = {
    command{ opcode::dict_add,
             "a",
             cu::to_binary("1"),
             build_mutate_in_path_flags(false, true, false, false) },
    command{ opcode::dict_upsert,
             "b",
             cu::to_binary("2"),
             build_mutate_in_path_flags(false, false, false, false) },
    command{ opcode::remove, "c", {}, build_mutate_in_path_flags(false, false, false, false) },
    command{ opcode::replace,
             "d",
             cu::to_binary("4"),
             build_mutate_in_path_flags(false, false, false, false) },
    command{ opcode::array_push_last,
             "arr",
             cu::to_binary("5"),
             build_mutate_in_path_flags(false, true, false, false) },
    command{ opcode::array_push_first,
             "arr",
             cu::to_binary("6"),
             build_mutate_in_path_flags(false, false, false, false) },
    command{ opcode::array_add_unique,
             "arr",
             cu::to_binary("7"),
             build_mutate_in_path_flags(false, false, false, false) },
    command{ opcode::array_insert,
             "arr[0]",
             cu::to_binary("8"),
             build_mutate_in_path_flags(false, false, false, false) },
    command{ opcode::counter,
             "cnt",
             cu::to_binary("10"),
             build_mutate_in_path_flags(false, true, false, false) },
    command{ opcode::set_doc,
             "ignored",
             cu::to_binary("{}"),
             build_mutate_in_path_flags(false, false, false, false) },
    command{
      opcode::remove_doc, "ignored", {}, build_mutate_in_path_flags(true, false, false, false) },
  };

  const auto proto = pk::encode(request);
  assert_eq(proto.bucket_name(), std::string{ "b" }, "bucket_name");
  assert_eq(proto.scope_name(), std::string{ "s" }, "scope_name");
  assert_eq(proto.collection_name(), std::string{ "c" }, "collection_name");
  assert_eq(proto.key(), std::string{ "k" }, "key");
  assert_true(proto.has_cas(), "non-zero cas is set");
  assert_eq(proto.cas(), 0x1234ULL, "cas value");
  assert_false(proto.has_flags(), "flags omitted");
  assert_true(proto.has_store_semantic() &&
                proto.store_semantic() == v1::MutateInRequest::STORE_SEMANTIC_UPSERT,
              "store_semantics::upsert maps to STORE_SEMANTIC_UPSERT");
  assert_true(proto.has_durability_level() &&
                proto.durability_level() == v1::DURABILITY_LEVEL_MAJORITY_AND_PERSIST_TO_ACTIVE,
              "durability_level maps to proto enum");

  assert_eq(proto.specs_size(), 11, "all 11 specs encoded with XATTR spec partitioned first");
  assert_true(proto.specs(0).operation() == v1::MutateInRequest::Spec::OPERATION_REMOVE,
              "xattr remove_doc partitioned to wire index 0");
  assert_eq(proto.specs(0).path(), std::string{}, "remove_doc forces empty path");
  assert_true(proto.specs(0).flags().xattr(), "xattr flag set on wire index 0");

  assert_true(proto.specs(1).operation() == v1::MutateInRequest::Spec::OPERATION_INSERT,
              "dict_add -> OPERATION_INSERT at wire index 1");
  assert_eq(proto.specs(1).path(), std::string{ "a" }, "dict_add path");
  assert_eq(proto.specs(1).content(), std::string{ "1" }, "dict_add content");
  assert_true(proto.specs(1).flags().create_path() && !proto.specs(1).flags().xattr(),
              "dict_add create_path flag");

  assert_true(proto.specs(2).operation() == v1::MutateInRequest::Spec::OPERATION_UPSERT,
              "dict_upsert -> OPERATION_UPSERT at wire index 2");
  assert_false(proto.specs(2).has_flags(), "no per-spec flags omitted");

  assert_true(proto.specs(3).operation() == v1::MutateInRequest::Spec::OPERATION_REMOVE,
              "remove -> OPERATION_REMOVE at wire index 3");
  assert_eq(proto.specs(3).path(), std::string{ "c" }, "remove path");

  assert_true(proto.specs(4).operation() == v1::MutateInRequest::Spec::OPERATION_REPLACE,
              "replace -> OPERATION_REPLACE at wire index 4");

  assert_true(proto.specs(5).operation() == v1::MutateInRequest::Spec::OPERATION_ARRAY_APPEND,
              "array_push_last -> OPERATION_ARRAY_APPEND at wire index 5");
  assert_true(proto.specs(6).operation() == v1::MutateInRequest::Spec::OPERATION_ARRAY_PREPEND,
              "array_push_first -> OPERATION_ARRAY_PREPEND at wire index 6");
  assert_true(proto.specs(7).operation() == v1::MutateInRequest::Spec::OPERATION_ARRAY_ADD_UNIQUE,
              "array_add_unique -> OPERATION_ARRAY_ADD_UNIQUE at wire index 7");
  assert_true(proto.specs(8).operation() == v1::MutateInRequest::Spec::OPERATION_ARRAY_INSERT,
              "array_insert -> OPERATION_ARRAY_INSERT at wire index 8");
  assert_true(proto.specs(9).operation() == v1::MutateInRequest::Spec::OPERATION_COUNTER,
              "counter -> OPERATION_COUNTER at wire index 9");

  assert_true(proto.specs(10).operation() == v1::MutateInRequest::Spec::OPERATION_REPLACE,
              "set_doc -> OPERATION_REPLACE at wire index 10");
  assert_eq(proto.specs(10).path(), std::string{}, "set_doc forces empty path");
  assert_eq(proto.specs(10).content(), std::string{ "{}" }, "set_doc content");

  ops::mutate_in_request insert_req;
  insert_req.id = test_id();
  insert_req.store_semantics = couchbase::store_semantics::insert;
  const auto insert_proto = pk::encode(insert_req);
  assert_true(insert_proto.has_store_semantic() &&
                insert_proto.store_semantic() == v1::MutateInRequest::STORE_SEMANTIC_INSERT,
              "store_semantics::insert -> STORE_SEMANTIC_INSERT");
  assert_false(insert_proto.has_cas(), "zero cas omitted");
  assert_false(insert_proto.has_durability_level(), "durability::none omitted");
  assert_false(insert_proto.has_flags(), "access_deleted=false omits flags");

  ops::mutate_in_request replace_req;
  replace_req.id = test_id();
  replace_req.store_semantics = couchbase::store_semantics::replace;
  const auto replace_proto = pk::encode(replace_req);
  assert_true(replace_proto.has_store_semantic() &&
                replace_proto.store_semantic() == v1::MutateInRequest::STORE_SEMANTIC_REPLACE,
              "store_semantics::replace -> STORE_SEMANTIC_REPLACE");
}

void
mutate_in_encodes_expiry_and_preserve_expiry([[maybe_unused]] context& ctx)
{
  ops::mutate_in_request default_expiry;
  default_expiry.id = test_id();
  const auto default_proto = pk::encode(default_expiry);
  assert_true(default_proto.has_expiry_secs() && default_proto.expiry_secs() == 0U,
              "default mutate_in request emits expiry_secs(0) so gateway does not preserve expiry");
  assert_false(default_proto.has_expiry_time(), "default mutate_in does not set expiry_time");

  ops::mutate_in_request relative_expiry;
  relative_expiry.id = test_id();
  relative_expiry.expiry = 300U;
  const auto relative_proto = pk::encode(relative_expiry);
  assert_true(relative_proto.has_expiry_secs() && relative_proto.expiry_secs() == 300U,
              "relative expiry <= 30 days sets expiry_secs");

  ops::mutate_in_request absolute_expiry;
  absolute_expiry.id = test_id();
  absolute_expiry.expiry = 2'592'001U;
  const auto absolute_proto = pk::encode(absolute_expiry);
  assert_false(absolute_proto.has_expiry_secs(), "absolute expiry > 30 days omits expiry_secs");
  assert_true(absolute_proto.has_expiry_time() &&
                absolute_proto.expiry_time().seconds() == 2'592'001,
              "absolute expiry > 30 days sets expiry_time");

  ops::mutate_in_request preserve;
  preserve.id = test_id();
  preserve.expiry = 300U;
  preserve.preserve_expiry = true;
  const auto preserve_proto = pk::encode(preserve);
  assert_false(preserve_proto.has_expiry_secs() || preserve_proto.has_expiry_time(),
               "preserve_expiry omits the expiry oneof");
  assert_true(preserve_proto.expiry_case() == v1::MutateInRequest::EXPIRY_NOT_SET,
              "preserve_expiry leaves expiry oneof unset");
}

void
mutate_in_decodes_cas_mutation_token_and_counter_content([[maybe_unused]] context& ctx)
{
  using couchbase::core::impl::subdoc::build_mutate_in_path_flags;
  using couchbase::core::impl::subdoc::command;
  using couchbase::core::impl::subdoc::opcode;

  ops::mutate_in_request request;
  request.id = test_id();
  request.specs = {
    command{ opcode::dict_upsert, "name", cu::to_binary(R"("alice")"), {} },
    command{ opcode::counter, "visits", cu::to_binary("5"), {} },
    command{ opcode::dict_upsert,
             "meta.tag",
             cu::to_binary(R"("v1")"),
             build_mutate_in_path_flags(true, true, false, false) },
    command{ opcode::counter,
             "meta.seq",
             cu::to_binary("1"),
             build_mutate_in_path_flags(true, true, false, false) },
  };

  // Wire order partitions XATTR specs (caller indices 2 and 3) to wire indices 0 and 1, followed
  // by body specs (caller indices 0 and 1) at wire indices 2 and 3.
  v1::MutateInResponse proto;
  proto.set_cas(0x7788ULL);
  auto* tok = proto.mutable_mutation_token();
  tok->set_bucket_name("b");
  tok->set_vbucket_id(12U);
  tok->set_vbucket_uuid(0xabcULL);
  tok->set_seq_no(99ULL);
  proto.add_specs();
  proto.add_specs()->set_content("7");
  proto.add_specs();
  proto.add_specs()->set_content("15");

  const auto response = pk::decode(proto, key_value_error_context{}, request);
  assert_false(static_cast<bool>(response.ctx.ec()), "no error on success");
  assert_eq(response.cas.value(), 0x7788ULL, "cas decoded");
  assert_eq(response.token.bucket_name(), std::string{ "b" }, "token bucket");
  assert_eq(response.token.partition_id(), std::uint16_t{ 12 }, "token vbucket_id");
  assert_eq(response.token.partition_uuid(), 0xabcULL, "token vbucket_uuid");
  assert_eq(response.token.sequence_number(), 99ULL, "token seq_no");
  assert_eq(response.fields.size(), std::size_t{ 4 }, "four fields remapped back to caller order");
  assert_eq(response.fields[0].original_index, std::size_t{ 0 }, "spec 0 original_index");
  assert_true(response.fields[0].opcode == couchbase::core::protocol::subdoc_opcode::dict_upsert,
              "spec 0 opcode preserved");
  assert_eq(response.fields[0].path, std::string{ "name" }, "spec 0 path preserved");
  assert_true(response.fields[0].value.empty(), "non-counter spec has empty value");
  assert_eq(response.fields[1].original_index, std::size_t{ 1 }, "spec 1 original_index");
  assert_true(response.fields[1].opcode == couchbase::core::protocol::subdoc_opcode::counter,
              "spec 1 opcode preserved");
  assert_eq(
    cu::to_string(response.fields[1].value), std::string{ "15" }, "body counter value at index 1");
  assert_eq(response.fields[2].original_index, std::size_t{ 2 }, "spec 2 original_index");
  assert_eq(response.fields[2].path, std::string{ "meta.tag" }, "spec 2 xattr path preserved");
  assert_true(response.fields[2].value.empty(), "xattr dict_upsert has empty value");
  assert_eq(response.fields[3].original_index, std::size_t{ 3 }, "spec 3 original_index");
  assert_eq(response.fields[3].path, std::string{ "meta.seq" }, "spec 3 xattr counter path");
  assert_eq(
    cu::to_string(response.fields[3].value), std::string{ "7" }, "xattr counter value at index 3");

  v1::MutateInResponse truncated;
  truncated.add_specs();
  const auto truncated_response = pk::decode(truncated, key_value_error_context{}, request);
  assert_true(truncated_response.ctx.ec() == couchbase::errc::common::internal_server_failure,
              "mismatched spec count fails closed as internal_server_failure");

  const auto error_ctx = ::couchbase::core::protostellar::make_error_context(
    grpc::Status{ grpc::StatusCode::ALREADY_EXISTS, "path already exists" },
    request.id,
    ::couchbase::core::protostellar::operation_kind::mutating);
  const auto failed_xattr = pk::decode(v1::MutateInResponse{}, error_ctx, request, "meta.tag");
  assert_true(failed_xattr.ctx.ec() == couchbase::errc::key_value::document_exists,
              "failed decode preserves top-level error_code");
  assert_eq(failed_xattr.ctx.first_error_path(),
            std::optional<std::string>{ "meta.tag" },
            "failed decode preserves stripped ResourceInfo path");
  assert_eq(failed_xattr.ctx.first_error_index(),
            std::optional<std::size_t>{ 2 },
            "failed decode resolves unambiguous caller index across XATTR/body reordering");

  ops::mutate_in_request duplicate_paths = request;
  duplicate_paths.specs.push_back(
    command{ opcode::replace, "name", cu::to_binary(R"("bob")"), {} });
  const auto failed_ambiguous =
    pk::decode(v1::MutateInResponse{}, error_ctx, duplicate_paths, "name");
  assert_eq(failed_ambiguous.ctx.first_error_path(),
            std::optional<std::string>{ "name" },
            "ambiguous path match still reports stripped first_error_path");
  assert_false(failed_ambiguous.ctx.first_error_index().has_value(),
               "ambiguous path match leaves first_error_index unset");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(get_request_encodes_location) },
      { CASE(get_response_decodes_value_cas_flags) },
      { CASE(expiry_encodes_every_branch_explicitly) },
      { CASE(expiry_encodes_every_branch_for_get_and_touch_and_the_counters) },
      { CASE(counter_initial_value_is_optional_and_encodes_its_upper_bound) },
      { CASE(preserve_expiry_encodes_upsert_and_replace_expiry) },
      { CASE(touch_always_sends_an_expiry_arm) },
      { CASE(upsert_never_emits_a_gateway_rejected_expiry_shape) },
      { CASE(upsert_request_encodes_all_fields) },
      { CASE(mutation_response_decodes_cas_and_token) },
      { CASE(replace_and_remove_encode_cas) },
      { CASE(durability_none_is_left_unset) },
      { CASE(durability_levels_map_to_their_own_proto_levels) },
      { CASE(lifecycle_ops_encode_expected_fields) },
      { CASE(exists_and_lock_responses_decode) },
      { CASE(counter_encodes_and_decodes) },
      { CASE(append_encodes_content_and_cas) },
      { CASE(read_compression_opt_in_follows_settings) },
      { CASE(every_read_path_decodes_compressed_content) },
      { CASE(compression_round_trips_large_values) },
      { CASE(the_min_size_threshold_admits_a_value_of_exactly_min_size) },
      { CASE(the_min_ratio_threshold_is_inclusive) },
      { CASE(an_incompressible_value_is_sent_uncompressed) },
      { CASE(malformed_compressed_content_fails_closed) },
      { CASE(an_oversized_declared_length_is_refused) },
      { CASE(cluster_options_maps_compression_settings) },
      { CASE(custom_compression_thresholds_are_honoured) },
      { CASE(lookup_in_encodes_location_specs_and_flags) },
      { CASE(lookup_in_decodes_spec_values_and_exists_semantics) },
      { CASE(lookup_in_partial_failure_keeps_top_level_context_clear) },
      { CASE(lookup_in_mismatched_spec_count_fails_closed) },
      { CASE(mutate_in_encodes_all_opcodes_store_semantics_durability_cas_and_flags) },
      { CASE(mutate_in_encodes_expiry_and_preserve_expiry) },
      { CASE(mutate_in_decodes_cas_mutation_token_and_counter_content) },
    },
  };
}

} // namespace couchbase::test
