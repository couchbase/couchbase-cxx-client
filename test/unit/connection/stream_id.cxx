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

#include "framework/test_registry.hxx"

#include "core/io/streams.hxx"
#include "core/tls_context_provider.hxx"

#include <asio/io_context.hpp>

#include <string>
#include <system_error>

namespace couchbase::test
{
namespace
{
// mcbp_session ignores a read error whose captured id() differs from the stream's current one.
// A read on the closed socket can fail with eof instead of operation_aborted (on Windows), so the
// id must change at close(), before the next address is resolved and connected.
void
assert_close_changes_the_id(couchbase::core::io::stream_impl& stream, asio::io_context& io)
{
  const std::string before = stream.id();
  bool closed = false;
  stream.close([&closed](std::error_code) {
    closed = true;
  });
  // A completion queued before the posted close runs must already see the new id.
  assert_true(stream.id() != before, "close() renews the id before it returns");
  io.run();
  assert_true(closed, "the close handler runs");
  assert_true(stream.id() != before, "a closed stream no longer reports the id of its socket");
}

void
a_closed_plain_stream_reports_a_new_id([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  couchbase::core::io::plain_stream_impl stream{ io };
  assert_close_changes_the_id(stream, io);
}

void
a_closed_tls_stream_reports_a_new_id([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  couchbase::core::tls_context_provider provider{};
  couchbase::core::io::tls_stream_impl stream{ io, provider };
  assert_close_changes_the_id(stream, io);
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_closed_plain_stream_reports_a_new_id) },
      { CASE(a_closed_tls_stream_reports_a_new_id) },
    },
  };
}

} // namespace couchbase::test
