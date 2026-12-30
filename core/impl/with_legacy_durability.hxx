/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-Present Couchbase, Inc.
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

#include "observe_poll.hxx"

#include "core/timeout_defaults.hxx"

#include "core/io/steady_clock_utils.hxx"
#include <couchbase/persist_to.hxx>

#include <couchbase/replicate_to.hxx>

#include <chrono>
#include <memory>
#include <utility>

namespace couchbase::core::impl
{
// A mutation followed by an observe poll for persist_to and replicate_to. The operation timeout,
// or key_value_durable_timeout without one, bounds both: they share one deadline, taken when the
// operation is issued.
template<typename mutation_request>
struct with_legacy_durability : public mutation_request {
  couchbase::persist_to persist_to{ couchbase::persist_to::none };
  couchbase::replicate_to replicate_to{ couchbase::replicate_to::none };

  template<typename Core, typename Handler>
  void execute(Core core, Handler handler)
  {
    auto budget = mutation_request::timeout;
    if (!budget) {
      auto [ec, origin] = core.origin();
      budget = ec ? timeout_defaults::key_value_durable_timeout
                  : origin.options().key_value_durable_timeout;
    }
    const auto deadline = io::saturating_steady_expiry(*budget);
    mutation_request::timeout = budget;
    auto id = mutation_request::id;
    core.execute(std::move(static_cast<mutation_request&>(*this)),
                 [core,
                  id = std::move(id),
                  deadline,
                  persist_to_ = persist_to,
                  replicate_to_ = replicate_to,
                  handler = std::forward<Handler>(handler)](auto&& resp) mutable {
                   if (resp.ctx.ec()) {
                     return handler(std::move(resp));
                   }

                   initiate_observe_poll(core,
                                         id,
                                         resp.token,
                                         deadline,
                                         persist_to_,
                                         replicate_to_,
                                         [resp = std::move(resp), handler = std::move(handler)](
                                           std::error_code ec) mutable {
                                           if (ec) {
                                             resp.ctx.override_ec(ec);
                                           }
                                           return handler(std::move(resp));
                                         });
                 });
  }
};

// Runs `request`, followed by an observe poll when `persist` or `replicate` asks for one.
template<typename Core, typename Request, typename Handler>
void
execute_with_legacy_durability(const Core& core,
                               Request request,
                               couchbase::persist_to persist,
                               couchbase::replicate_to replicate,
                               Handler&& handler)
{
  if (persist == couchbase::persist_to::none && replicate == couchbase::replicate_to::none) {
    return core.execute(std::move(request), std::forward<Handler>(handler));
  }
  return core.execute(with_legacy_durability<Request>{ std::move(request), persist, replicate },
                      std::forward<Handler>(handler));
}
} // namespace couchbase::core::impl
