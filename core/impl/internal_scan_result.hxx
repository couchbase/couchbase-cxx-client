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

#include <couchbase/error_codes.hxx>
#include <couchbase/scan_result.hxx>

#include "core/range_scan_orchestrator.hxx"
#include "core/scan_result.hxx"
#include "stream_gate.hxx"

#include <atomic>
#include <memory>

namespace couchbase
{
class internal_scan_result : public std::enable_shared_from_this<internal_scan_result>
{
public:
  internal_scan_result(core::scan_result core_result,
                       std::shared_ptr<crypto::manager> crypto_manager,
                       std::shared_ptr<core::range_scan_span_tracker> span_tracker);
  internal_scan_result(const internal_scan_result&) = delete;
  internal_scan_result(internal_scan_result&&) = delete;
  auto operator=(const internal_scan_result&) -> internal_scan_result& = delete;
  auto operator=(internal_scan_result&&) -> internal_scan_result& = delete;

  ~internal_scan_result();
  /** Ends the scan with cluster_closed when `cluster` closes. */
  void close_with(const core::cluster& cluster);
  void next(scan_item_handler&& handler);
  void cancel();

private:
  // Shared with the close hook of the cluster, which releases the scan before the io_context
  // goes.
  std::shared_ptr<core::impl::stream_gate<core::scan_result, core::range_scan_item>> scan_;
  // Set once the scan has reported its end or an error, or is cancelled. Every later next() reports
  // the end.
  std::atomic_bool finished_{ false };
  std::shared_ptr<crypto::manager> crypto_manager_;
  // Given the result by whichever comes first: the end of the stream, an error, or cancel().
  std::shared_ptr<core::range_scan_span_tracker> span_tracker_;
};
} // namespace couchbase
