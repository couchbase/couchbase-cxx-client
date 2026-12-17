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

#include "framework/test_registry.hxx"

#include "core/transactions/forward_compat.hxx"

#include <tao/json/value.hpp>

namespace couchbase::test
{
namespace
{
using couchbase::core::transactions::check_forward_compat;
using couchbase::core::transactions::forward_compat_stage;

void
unknown_forward_compat_stage_is_ignored([[maybe_unused]] context& ctx)
{
  const tao::json::value fc{
    { "FUTURE_STAGE", tao::json::value::array({ { { "e", "FUTURE_EXT" }, { "b", "f" } } }) },
  };
  auto err = check_forward_compat(forward_compat_stage::GETS_READING_ATR, fc);
  assert_true(!err.has_value(),
              "an unknown forward-compatibility stage does not throw or reject unrelated stages");
}

void
unknown_stage_does_not_mask_known_stage_failure([[maybe_unused]] context& ctx)
{
  const tao::json::value fc{
    { "FUTURE_STAGE", tao::json::value::array({ { { "e", "FUTURE_EXT" }, { "b", "f" } } }) },
    { "G_A", tao::json::value::array({ { { "e", "UNSUPPORTED_EXT" }, { "b", "f" } } }) },
  };
  auto err = check_forward_compat(forward_compat_stage::GETS_READING_ATR, fc);
  assert_true(err.has_value(),
              "a known stage rule still triggers when an unknown stage key is also present");
  assert_eq(err->cause(),
            couchbase::core::transactions::FORWARD_COMPATIBILITY_FAILURE,
            "the failure reports FORWARD_COMPATIBILITY_FAILURE");
}

void
non_object_forward_compat_value_is_ignored([[maybe_unused]] context& ctx)
{
  auto err = check_forward_compat(forward_compat_stage::GET_MULTI_GET, tao::json::value(42));
  assert_true(!err.has_value(), "a non-object forward-compatibility value does not throw");
}

void
protocol_version_without_minor_part_defaults_minor_to_zero([[maybe_unused]] context& ctx)
{
  const tao::json::value higher_major{
    { "GM_G", tao::json::value::array({ { { "b", "f" }, { "p", "999" } } }) },
  };
  auto err = check_forward_compat(forward_compat_stage::GET_MULTI_GET, higher_major);
  assert_true(err.has_value(),
              "a protocol rule without a minor part still fails when major exceeds supported");
  assert_eq(err->cause(),
            couchbase::core::transactions::FORWARD_COMPATIBILITY_FAILURE,
            "the failure reports FORWARD_COMPATIBILITY_FAILURE");

  const tao::json::value supported_major{
    { "GM_G", tao::json::value::array({ { { "b", "f" }, { "p", "2" } } }) },
  };
  auto ok = check_forward_compat(forward_compat_stage::GET_MULTI_GET, supported_major);
  assert_true(!ok.has_value(),
              "a protocol rule without a minor part passes when major.0 is supported");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    "unit/transactions/forward_compat",
    {
      { CASE(unknown_forward_compat_stage_is_ignored), {}, timeout::instant },
      { CASE(unknown_stage_does_not_mask_known_stage_failure), {}, timeout::instant },
      { CASE(non_object_forward_compat_value_is_ignored), {}, timeout::instant },
      { CASE(protocol_version_without_minor_part_defaults_minor_to_zero), {}, timeout::instant },
    },
  };
}

} // namespace couchbase::test
