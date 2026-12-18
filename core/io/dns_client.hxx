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

#include "core/utils/movable_function.hxx"
#include "dns_config.hxx"
#include "dns_message.hxx"

#include <asio/io_context.hpp>

#include <chrono>
#include <cinttypes>
#include <optional>
#include <string>
#include <system_error>
#include <vector>

namespace couchbase::core::io::dns
{
enum class dns_srv_outcome : std::uint8_t {
  /** A NOERROR reply carries one or more SRV records. */
  found,
  /** The name does not exist (NXDOMAIN), or exists with no SRV record. */
  no_record,
  /** The lookup did not complete before its deadline. */
  timeout,
  /** Any other failure: an RCODE other than NOERROR and NXDOMAIN, a transport failure, or no usable
   * nameserver. */
  error,
};

struct dns_srv_response {
  struct address {
    std::string hostname;
    std::uint16_t port;
  };
  std::error_code ec;
  /** The SRV records of a NOERROR reply; empty for any other RCODE. */
  std::vector<address> targets{};
  /** The RCODE of the reply; empty when no reply was received. */
  std::optional<response_code> rcode{};
  /** Set by dns_client::query_srv() for every completion. */
  dns_srv_outcome outcome{ dns_srv_outcome::error };
  /** Time from the start of query_srv() to its completion. */
  std::chrono::milliseconds duration{};
};

class dns_client
{
public:
  explicit dns_client(asio::io_context& ctx)
    : ctx_(ctx)
  {
  }

  void query_srv(
    const std::string& name,
    const std::string& service,
    const dns_config& config,
    utils::movable_function<void(couchbase::core::io::dns::dns_srv_response&& resp)>&& handler);

  asio::io_context& ctx_;
};
} // namespace couchbase::core::io::dns
