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

// Whether lookup_in_any_replica tells a timeout from other failures, and when it completes without
// waiting for every copy. The request runs against a core that answers each copy from a script,
// the active copy first.

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "utils/topology_fixtures.hxx"

#include "core/error_context/key_value.hxx"
#include "core/operations/document_lookup_in_any_replica.hxx"
#include "core/origin.hxx"
#include "core/service_type.hxx"
#include "core/tracing/noop_tracer.hxx"
#include "core/tracing/tracer_wrapper.hxx"

#include <couchbase/error_codes.hxx>
#include <couchbase/lookup_in_specs.hxx>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <type_traits>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using couchbase::core::operations::lookup_in_any_replica_request;
using couchbase::core::operations::lookup_in_any_replica_response;

constexpr auto not_found = errc::key_value::document_not_found;
constexpr auto timed_out = errc::common::unambiguous_timeout;
constexpr auto temporary_failure = errc::common::temporary_failure;
// A copy that never answers.
const auto no_answer = std::make_error_code(std::errc::no_message);

class scripted_core
{
public:
  // One answer per copy. An empty error code is a document with one field.
  explicit scripted_core(std::vector<std::error_code> answers)
    : answers_{ std::move(answers) }
  {
  }

  [[nodiscard]] auto default_timeout_for(couchbase::core::service_type /* type */) const
    -> std::chrono::milliseconds
  {
    return std::chrono::seconds{ 1 };
  }

  template<typename Handler>
  void with_bucket_configuration(const std::string& /* bucket */,
                                 std::chrono::steady_clock::time_point /* deadline */,
                                 Handler&& handler)
  {
    std::vector<std::int16_t> copies;
    for (std::size_t i = 0; i < answers_.size(); ++i) {
      copies.push_back(static_cast<std::int16_t>(i));
    }
    auto config = ::test::utils::config_with_vbmap(::test::utils::vbucket_map{ copies },
                                                   static_cast<std::uint32_t>(copies.size() - 1),
                                                   copies.size());
    config.capabilities.bucket.insert(couchbase::core::bucket_capability::subdoc_replica_read);
    handler(std::error_code{},
            std::make_shared<couchbase::core::topology::configuration>(std::move(config)));
  }

  [[nodiscard]] auto origin() const -> std::pair<std::error_code, couchbase::core::origin>
  {
    return {};
  }

  [[nodiscard]] auto is_closed() const -> bool
  {
    return false;
  }

  [[nodiscard]] auto tracer() const -> std::shared_ptr<couchbase::core::tracing::tracer_wrapper>
  {
    return tracer_;
  }

  template<typename Request, typename Handler>
  void execute(Request&& request, Handler&& handler)
  {
    typename std::decay_t<Request>::response_type response{};
    const auto ec = answers_.at(next_++);
    if (ec == no_answer) {
      return;
    }
    response.ctx = couchbase::core::make_subdocument_error_context(
      couchbase::core::make_key_value_error_context(ec, request.id), ec, {}, {}, false);
    if (!ec) {
      response.fields.emplace_back();
    }
    handler(std::move(response));
  }

private:
  std::vector<std::error_code> answers_;
  std::size_t next_{ 0 };
  std::shared_ptr<couchbase::core::tracing::tracer_wrapper> tracer_{
    couchbase::core::tracing::tracer_wrapper::create(
      std::make_shared<couchbase::core::tracing::noop_tracer>(),
      nullptr)
  };
};

auto
try_lookup(std::vector<std::error_code> answers, bool complete_on_missing_from_active)
  -> std::optional<lookup_in_any_replica_response>
{
  lookup_in_any_replica_request request{ couchbase::core::document_id{
    "default", "_default", "_default", "foo" } };
  request.specs = couchbase::lookup_in_specs{ couchbase::lookup_in_specs::get("a") }.specs();
  request.complete_on_missing_from_active = complete_on_missing_from_active;
  std::optional<lookup_in_any_replica_response> result;
  request.execute(std::make_shared<scripted_core>(std::move(answers)),
                  [&result](lookup_in_any_replica_response response) {
                    result = std::move(response);
                  });
  return result;
}

auto
lookup(std::vector<std::error_code> answers,
       bool complete_on_missing_from_active = false,
       source_location loc = source_location::current()) -> lookup_in_any_replica_response
{
  auto result = try_lookup(std::move(answers), complete_on_missing_from_active);
  assert_true(result.has_value(), "the lookup completes", loc);
  return result.value_or(lookup_in_any_replica_response{});
}

void
assert_irretrievable(std::vector<std::error_code> answers,
                     bool expect_timed_out,
                     const std::string& what,
                     bool complete_on_missing_from_active = false,
                     source_location loc = source_location::current())
{
  const auto response = lookup(std::move(answers), complete_on_missing_from_active, loc);
  assert_true(response.ctx.ec() == errc::key_value::document_irretrievable,
              what + ": the error is document_irretrievable",
              loc);
  assert_eq(response.timed_out, expect_timed_out, what + ": timed_out", loc);
}

// The document may exist on the copy that did not answer.
void
a_copy_that_timed_out_is_reported([[maybe_unused]] context& ctx)
{
  assert_irretrievable({ timed_out, timed_out }, true, "every copy timed out");
  assert_irretrievable({ timed_out }, true, "the active copy is the only one and timed out");
  assert_irretrievable({ timed_out, not_found }, true, "the active copy timed out");
  assert_irretrievable({ temporary_failure, timed_out }, true, "a replica timed out");
  assert_irretrievable(
    { errc::common::ambiguous_timeout, not_found }, true, "an ambiguous timeout");
}

// The active copy is authoritative: a slow replica does not make its answer uncertain.
void
a_document_missing_from_the_active_copy_did_not_time_out([[maybe_unused]] context& ctx)
{
  assert_irretrievable({ not_found, timed_out }, false, "only the replica timed out");
  assert_irretrievable({ not_found, not_found }, false, "no copy has the document");
}

void
other_failures_are_not_timeouts([[maybe_unused]] context& ctx)
{
  assert_irretrievable({ temporary_failure, temporary_failure }, false, "temporary failures");
}

void
a_document_read_after_a_timeout_is_returned([[maybe_unused]] context& ctx)
{
  const auto response = lookup({ timed_out, {} });
  assert_success(response.ctx.ec(), "the replica returns the document");
  assert_false(response.timed_out, "a lookup that returned a document did not time out");
}
// Transactions read replicas with complete_on_missing_from_active, so a replica that does not
// answer does not delay a document the active copy reports as missing.
void
a_document_missing_from_the_active_copy_completes_without_replicas([[maybe_unused]] context& ctx)
{
  assert_irretrievable({ not_found, no_answer }, false, "the replica does not answer", true);
  assert_irretrievable({ not_found, no_answer, no_answer }, false, "no replica answers", true);
  assert_irretrievable({ not_found, {} }, false, "a replica answers after the active copy", true);
}

// Only document_not_found from the active copy completes early.
void
other_failures_of_the_active_copy_still_wait_for_replicas([[maybe_unused]] context& ctx)
{
  assert_success(lookup({ temporary_failure, {} }, true).ctx.ec(),
                 "a replica returns the document after a temporary failure");
  assert_success(lookup({ timed_out, {} }, true).ctx.ec(),
                 "a replica returns the document after a timeout");
  assert_false(try_lookup({ temporary_failure, no_answer }, true).has_value(),
               "a temporary failure waits for the replica");
}

void
without_the_option_a_missing_document_waits_for_replicas([[maybe_unused]] context& ctx)
{
  assert_false(try_lookup({ not_found, no_answer }, false).has_value(),
               "the lookup waits for the replica");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_copy_that_timed_out_is_reported), {}, timeout::instant },
      { CASE(a_document_missing_from_the_active_copy_did_not_time_out), {}, timeout::instant },
      { CASE(other_failures_are_not_timeouts), {}, timeout::instant },
      { CASE(a_document_read_after_a_timeout_is_returned), {}, timeout::instant },
      { CASE(a_document_missing_from_the_active_copy_completes_without_replicas),
        {},
        timeout::instant },
      { CASE(other_failures_of_the_active_copy_still_wait_for_replicas), {}, timeout::instant },
      { CASE(without_the_option_a_missing_document_waits_for_replicas), {}, timeout::instant },
    },
  };
}

} // namespace couchbase::test
