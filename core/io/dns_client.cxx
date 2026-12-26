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

#include "dns_client.hxx"

#include <couchbase/build_config.hxx>
#include <couchbase/error_codes.hxx>

#include "core/io/streams.hxx"
#include "core/logger/logger.hxx"
#include "core/logger/redaction.hxx"
#include "core/utils/join_strings.hxx"
#include "core/utils/process_id.hxx"
#include "dns_codec.hxx"
#include "dns_config.hxx"
#include "dns_srv_correlation.hxx"

#include "include_ssl/rand.h"

#include <asio/dispatch.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/read.hpp>
#include <asio/ssl/error.hpp>
#include <asio/strand.hpp>
#include <asio/write.hpp>
#include <spdlog/fmt/bin_to_hex.h>
#include <spdlog/fmt/chrono.h>

#include <array>
#include <chrono>
#include <memory>
#include <random>
#include <string_view>
#include <utility>

namespace couchbase::core::io::dns
{
namespace
{
auto
rcode_description(response_code rcode) -> const char*
{
  switch (rcode) {
    case response_code::no_error:
      return "NOERROR";
    case response_code::format_error:
      return "FORMERR (server could not interpret the query)";
    case response_code::server_failure:
      return "SERVFAIL (server failure — DNS resolver may not support SRV queries)";
    case response_code::name_error:
      return "NXDOMAIN (name does not exist — no SRV record registered for this hostname)";
    case response_code::not_implemented:
      return "NOTIMP (query type not implemented by the server)";
    case response_code::refused:
      return "REFUSED (server refused the query — policy restriction)";
  }
  return "UNKNOWN";
}

auto
classify(const dns_srv_response& resp) -> dns_srv_outcome
{
  if (resp.ec == errc::common::unambiguous_timeout) {
    return dns_srv_outcome::timeout;
  }
  if (resp.ec) {
    return dns_srv_outcome::error;
  }
  if (!resp.targets.empty()) {
    return dns_srv_outcome::found;
  }
  if (!resp.rcode.has_value()) {
    return dns_srv_outcome::error;
  }
  switch (*resp.rcode) {
    case response_code::no_error:
    case response_code::name_error:
      return dns_srv_outcome::no_record;
    case response_code::format_error:
    case response_code::server_failure:
    case response_code::not_implemented:
    case response_code::refused:
      break;
  }
  return dns_srv_outcome::error;
}

// The caller installs the targets as seed nodes, so the records of a reply with an error RCODE are
// left out. Per RFC 2782, target "." (empty labels) means no service is available.
auto
make_response(const dns_message& message) -> dns_srv_response
{
  dns_srv_response resp{};
  resp.rcode = message.header.flags.rcode;
  if (resp.rcode == response_code::no_error) {
    resp.targets.reserve(message.answers.size());
    for (const auto& answer : message.answers) {
      if (answer.target.labels.empty()) {
        continue;
      }
      resp.targets.emplace_back(
        dns_srv_response::address{ utils::join_strings(answer.target.labels, "."), answer.port });
    }
  }
  return resp;
}

auto
generate_transaction_id() -> std::uint16_t
{
  std::uint16_t id{ 0 };
#ifdef COUCHBASE_CXX_CLIENT_STATIC_BORINGSSL
  constexpr std::size_t id_size = sizeof(id);
#else
  constexpr int id_size = static_cast<int>(sizeof(id));
#endif
  if (RAND_bytes(reinterpret_cast<unsigned char*>(&id), id_size) == 1) {
    return id;
  }
  ERR_clear_error();
  std::random_device rd{};
  return static_cast<std::uint16_t>(rd());
}

auto
encode_srv_query(std::uint16_t id, const question_record& question) -> std::vector<std::uint8_t>
{
  dns_message request{};
  request.header.id = id;
  request.questions.push_back(question);
  return dns_codec::encode(request);
}
} // namespace

class dns_srv_command : public std::enable_shared_from_this<dns_srv_command>
{
public:
  dns_srv_command(
    asio::io_context& ctx,
    question_record question,
    asio::ip::address address,
    std::uint16_t port,
    utils::movable_function<void(couchbase::core::io::dns::dns_srv_response&& resp)> handler)
    : ctx_(ctx)
    , strand_(asio::make_strand(ctx))
    , deadline_(strand_)
    , udp_deadline_(strand_)
    , udp_(strand_)
    , tcp_(strand_)
    , address_(std::move(address))
    , port_(port)
    , handler_(std::move(handler))
    , query_id_(generate_transaction_id())
    , query_question_(std::move(question))
    , query_buf_(encode_srv_query(query_id_, query_question_))
  {
  }

  void execute(std::chrono::milliseconds total_timeout, std::chrono::milliseconds udp_timeout)
  {
    asio::dispatch(strand_, [self = shared_from_this(), total_timeout, udp_timeout]() {
      self->start_on_strand(total_timeout, udp_timeout);
    });
  }

private:
  void start_on_strand(std::chrono::milliseconds total_timeout,
                       std::chrono::milliseconds udp_timeout)
  {
    if (is_finished()) {
      return;
    }
    CB_LOG_TRACE("Query DNS-SRV (UDP) address=\"{}\", udp_timeout={}, total_timeout={}",
                 logger::system_data(nameserver_address()),
                 udp_timeout,
                 total_timeout);
    // A process forked while this lookup is pending inherits both sockets. Registering them lets
    // the forked process's fixup release them, so it cannot read the response this process is
    // waiting for.
    register_inherited_socket(ctx_,
                              std::shared_ptr<asio::ip::udp::socket>(shared_from_this(), &udp_));
    register_inherited_socket(ctx_,
                              std::shared_ptr<asio::ip::tcp::socket>(shared_from_this(), &tcp_));

    deadline_.expires_after(total_timeout);
    deadline_.async_wait([self = shared_from_this()](std::error_code ec) {
      if (ec == asio::error::operation_aborted || self->is_finished()) {
        return;
      }
      CB_LOG_DEBUG("DNS deadline has been reached, cancelling in-flight operations "
                   "(tcp.is_open={}, address=\"{}\")",
                   self->tcp_.is_open(),
                   logger::system_data(self->nameserver_address()));
      std::error_code ignored{};
      if (self->udp_.is_open()) {
        self->udp_.cancel(ignored);
      }
      if (self->tcp_.is_open()) {
        self->tcp_.cancel(ignored);
      }
      return self->complete({ errc::common::unambiguous_timeout });
    });

    const asio::ip::udp::endpoint endpoint(address_, port_);
    std::error_code open_ec{};
    udp_.open(endpoint.protocol(), open_ec);
    if (open_ec) {
      CB_LOG_DEBUG("DNS UDP socket open failed, retrying with TCP, address=\"{}\", ec={}",
                   logger::system_data(nameserver_address()),
                   open_ec.message());
      return retry_with_tcp();
    }
    CB_LOG_PROTOCOL("[DNS, UDP, OUT] host=\"{}\", port={}, buffer_size={}{:a}",
                    address_.to_string(),
                    port_,
                    query_buf_.size(),
                    spdlog::to_hex(query_buf_));
    udp_.async_send_to(
      asio::buffer(query_buf_),
      endpoint,
      [self = shared_from_this()](std::error_code ec, std::size_t bytes_transferred) {
        self->on_udp_send(ec, bytes_transferred);
      });
    udp_deadline_.expires_after(udp_timeout);
    udp_deadline_.async_wait([self = shared_from_this()](std::error_code ec) {
      if (ec == asio::error::operation_aborted || self->is_finished() || self->retrying_with_tcp_) {
        return;
      }
      CB_LOG_DEBUG("DNS UDP deadline has been reached, cancelling UDP operation and fall back to "
                   "TCP, address=\"{}\"",
                   logger::system_data(self->nameserver_address()));
      return self->retry_with_tcp();
    });
  }

  void on_udp_send(std::error_code ec, std::size_t bytes_transferred)
  {
    if (is_finished() || retrying_with_tcp_) {
      return;
    }
    CB_LOG_PROTOCOL("[DNS, UDP, OUT] host=\"{}\", port={}, rc={}, bytes_sent={}",
                    address_.to_string(),
                    port_,
                    ec ? ec.message() : "ok",
                    bytes_transferred);
    if (ec) {
      udp_deadline_.cancel();
      if (ec == asio::error::operation_aborted) {
        return;
      }
      CB_LOG_DEBUG("DNS UDP write operation has got error, retrying with TCP, address=\"{}\", "
                   "ec={}",
                   logger::system_data(nameserver_address()),
                   ec.message());
      return retry_with_tcp();
    }
    receive_udp();
  }

  void receive_udp()
  {
    if (is_finished() || retrying_with_tcp_ || !udp_.is_open()) {
      return;
    }
    udp_sender_ = {};
    udp_recv_buf_.resize(512);
    udp_.async_receive_from(
      asio::buffer(udp_recv_buf_),
      udp_sender_,
      [self = shared_from_this()](std::error_code ec, std::size_t bytes_transferred) {
        self->on_udp_receive(ec, bytes_transferred);
      });
  }

  void on_udp_receive(std::error_code ec, std::size_t bytes_transferred)
  {
    if (is_finished() || retrying_with_tcp_) {
      return;
    }
    CB_LOG_PROTOCOL(
      "[DNS, UDP, IN] host=\"{}\", port={}, sender=\"{}:{}\", rc={}, bytes_received={}{:a}",
      address_.to_string(),
      port_,
      udp_sender_.address().to_string(),
      udp_sender_.port(),
      ec ? ec.message() : "ok",
      bytes_transferred,
      spdlog::to_hex(udp_recv_buf_.data(), udp_recv_buf_.data() + bytes_transferred));

    if (ec) {
      if (ec == asio::error::message_size &&
          !is_expected_udp_sender(udp_sender_, address_, port_)) {
        CB_LOG_DEBUG(
          "ignoring oversized DNS UDP datagram from unexpected sender \"{}\" (expected \"{}\")",
          logger::system_data(udp_sender_address()),
          logger::system_data(nameserver_address()));
        return receive_udp();
      }
      udp_deadline_.cancel();
      if (ec == asio::error::operation_aborted) {
        return;
      }
      CB_LOG_DEBUG("DNS UDP read operation has got error, retrying with TCP, address=\"{}\", ec={}",
                   logger::system_data(nameserver_address()),
                   ec.message());
      return retry_with_tcp();
    }

    // Ignore datagrams that do not correlate with the configured nameserver and query,
    // keeping udp_deadline_ and deadline_ active for the genuine reply.
    if (!is_expected_udp_sender(udp_sender_, address_, port_)) {
      CB_LOG_DEBUG("ignoring DNS UDP datagram from unexpected sender \"{}\" (expected \"{}\")",
                   logger::system_data(udp_sender_address()),
                   logger::system_data(nameserver_address()));
      return receive_udp();
    }

    udp_recv_buf_.resize(bytes_transferred);
    const auto message = dns_codec::decode(udp_recv_buf_, /* allow_truncated_answers */ true);
    if (!message) {
      CB_LOG_DEBUG("ignoring malformed DNS UDP response from \"{}\" ({} bytes)",
                   logger::system_data(nameserver_address()),
                   bytes_transferred);
      return receive_udp();
    }
    switch (
      correlate_srv_reply(*message, query_id_, query_question_, /* allow_truncation */ true)) {
      case srv_reply_status::mismatched_id:
        CB_LOG_DEBUG(
          "ignoring DNS UDP response from \"{}\" with mismatched transaction id {} (expected {})",
          logger::system_data(nameserver_address()),
          logger::not_sensitive(message->header.id),
          query_id_);
        return receive_udp();
      case srv_reply_status::unexpected_header:
        CB_LOG_DEBUG("ignoring DNS UDP message from \"{}\" with unexpected header flags "
                     "(qr={}, opcode={})",
                     logger::system_data(nameserver_address()),
                     static_cast<int>(message->header.flags.qr),
                     static_cast<int>(message->header.flags.opcode));
        return receive_udp();
      case srv_reply_status::mismatched_question:
        CB_LOG_DEBUG("ignoring DNS UDP response from \"{}\" with mismatched question section",
                     logger::system_data(nameserver_address()));
        return receive_udp();
      case srv_reply_status::truncated:
        udp_deadline_.cancel();
        CB_LOG_DEBUG("DNS UDP read operation returned truncated response, retrying with TCP");
        return retry_with_tcp();
      case srv_reply_status::mismatched_owner:
        CB_LOG_DEBUG("ignoring DNS UDP response from \"{}\" with mismatched SRV owner name",
                     logger::system_data(nameserver_address()));
        return receive_udp();
      case srv_reply_status::accepted:
        return complete_with_message(*message, "UDP");
    }
  }

  // A lookup that a forked process inherited belongs to the process that started it. The child
  // fixup releases its sockets, which fails their pending operations; neither those failures nor
  // its timers may retry or complete the lookup in that process.
  [[nodiscard]] auto inherited() const -> bool
  {
    return owner_pid_ != utils::current_process_id();
  }

  [[nodiscard]] auto is_finished() const -> bool
  {
    return inherited() || !handler_;
  }

  void complete_with_message(const dns_message& message, std::string_view transport)
  {
    if (message.header.flags.rcode != response_code::no_error) {
      CB_LOG_DEBUG("DNS {} response for \"{}\" returned non-zero RCODE: {} ({})",
                   transport,
                   logger::system_data(nameserver_address()),
                   static_cast<int>(message.header.flags.rcode),
                   rcode_description(message.header.flags.rcode));
    }
    auto resp = make_response(message);
    CB_LOG_DEBUG("DNS {} returned {} records", transport, resp.targets.size());
    complete(std::move(resp));
  }

  void complete(dns_srv_response&& resp)
  {
    if (inherited()) {
      return;
    }
    if (auto handler = std::move(handler_); handler) {
      deadline_.cancel();
      udp_deadline_.cancel();
      std::error_code ignored{};
      if (udp_.is_open()) {
        udp_.close(ignored);
      }
      if (tcp_.is_open()) {
        tcp_.close(ignored);
      }
      handler(std::move(resp));
    }
  }

  [[nodiscard]] auto nameserver_address() const -> std::string
  {
    return fmt::format("{}:{}", address_.to_string(), port_);
  }

  [[nodiscard]] auto udp_sender_address() const -> std::string
  {
    return fmt::format("{}:{}", udp_sender_.address().to_string(), udp_sender_.port());
  }

  void retry_with_tcp()
  {
    if (is_finished() || retrying_with_tcp_) {
      return;
    }
    retrying_with_tcp_ = true;
    udp_deadline_.cancel();
    std::error_code ignored{};
    if (udp_.is_open()) {
      udp_.close(ignored);
    }

    CB_LOG_TRACE("Query DNS-SRV (TCP) address=\"{}\", time_left={}",
                 logger::system_data(nameserver_address()),
                 std::chrono::duration_cast<std::chrono::milliseconds>(
                   deadline_.expiry() - std::chrono::steady_clock::now()));

    const asio::ip::tcp::endpoint endpoint(address_, port_);
    tcp_.async_connect(endpoint, [self = shared_from_this()](std::error_code ec) {
      self->on_tcp_connect(ec);
    });
  }

  void on_tcp_connect(std::error_code ec)
  {
    if (is_finished()) {
      return;
    }
    if (ec) {
      if (ec == asio::error::operation_aborted) {
        return;
      }
      CB_LOG_DEBUG("DNS TCP connection has been aborted, address=\"{}\", ec={}",
                   logger::system_data(nameserver_address()),
                   ec.message());
      return complete({ ec });
    }
    const asio::ip::tcp::no_delay no_delay(true);
    std::error_code ignore_ec{};
    tcp_.set_option(no_delay, ignore_ec);

    const auto send_size = static_cast<std::uint16_t>(query_buf_.size());
    tcp_send_len_[0] = static_cast<std::uint8_t>(send_size >> 8U);
    tcp_send_len_[1] = static_cast<std::uint8_t>(send_size & 0xffU);
    const std::array<asio::const_buffer, 2> buffers{
      asio::buffer(tcp_send_len_),
      asio::buffer(query_buf_),
    };
    CB_LOG_PROTOCOL("[DNS, TCP, OUT] host=\"{}\", port={}, buffer_size={}{:a}{:a}",
                    address_.to_string(),
                    port_,
                    tcp_send_len_.size() + query_buf_.size(),
                    spdlog::to_hex(tcp_send_len_),
                    spdlog::to_hex(query_buf_));
    asio::async_write(
      tcp_,
      buffers,
      [self = shared_from_this()](std::error_code write_ec, std::size_t bytes_transferred) {
        self->on_tcp_write(write_ec, bytes_transferred);
      });
  }

  void on_tcp_write(std::error_code ec, std::size_t bytes_transferred)
  {
    if (is_finished()) {
      return;
    }
    CB_LOG_PROTOCOL("[DNS, TCP, OUT] host=\"{}\", port={}, rc={}, bytes_sent={}",
                    address_.to_string(),
                    port_,
                    ec ? ec.message() : "ok",
                    bytes_transferred);
    if (ec) {
      if (ec == asio::error::operation_aborted) {
        return;
      }
      CB_LOG_DEBUG("DNS TCP write operation has been aborted, address=\"{}\", ec={}",
                   logger::system_data(nameserver_address()),
                   ec.message());
      return complete({ ec });
    }
    asio::async_read(tcp_,
                     asio::buffer(&tcp_recv_size_, sizeof(std::uint16_t)),
                     [self = shared_from_this()](std::error_code read_ec, std::size_t read_bytes) {
                       self->on_tcp_read_length(read_ec, read_bytes);
                     });
  }

  void on_tcp_read_length(std::error_code ec, std::size_t bytes_transferred)
  {
    if (is_finished()) {
      return;
    }
    CB_LOG_PROTOCOL(
      "[DNS, TCP, IN] host=\"{}\", port={}, rc={}, bytes_received={}{:a}",
      address_.to_string(),
      port_,
      ec ? ec.message() : "ok",
      bytes_transferred,
      spdlog::to_hex(reinterpret_cast<std::uint8_t*>(&tcp_recv_size_),
                     reinterpret_cast<std::uint8_t*>(&tcp_recv_size_) + bytes_transferred));
    if (ec) {
      if (ec == asio::error::operation_aborted) {
        return;
      }
      CB_LOG_DEBUG("DNS TCP buf size read operation has been aborted, address=\"{}\", ec={}",
                   logger::system_data(nameserver_address()),
                   ec.message());
      return complete({ ec });
    }
    tcp_recv_size_ = utils::network_to_host(tcp_recv_size_);
    if (tcp_recv_size_ < dns_codec::header_size) {
      CB_LOG_DEBUG("rejecting DNS TCP response from \"{}\" with invalid frame length {} "
                   "(minimum {})",
                   logger::system_data(nameserver_address()),
                   tcp_recv_size_,
                   dns_codec::header_size);
      return complete({ errc::network::protocol_error });
    }
    tcp_recv_buf_.resize(tcp_recv_size_);
    CB_LOG_DEBUG("DNS TCP schedule read of {} bytes", tcp_recv_size_);
    asio::async_read(tcp_,
                     asio::buffer(tcp_recv_buf_),
                     [self = shared_from_this()](std::error_code read_ec, std::size_t read_bytes) {
                       self->on_tcp_read_body(read_ec, read_bytes);
                     });
  }

  void on_tcp_read_body(std::error_code ec, std::size_t bytes_transferred)
  {
    if (is_finished()) {
      return;
    }
    CB_LOG_PROTOCOL("[DNS, TCP, IN] host=\"{}\", port={}, rc={}, bytes_received={}{:a}",
                    address_.to_string(),
                    port_,
                    ec ? ec.message() : "ok",
                    bytes_transferred,
                    spdlog::to_hex(tcp_recv_buf_.data(), tcp_recv_buf_.data() + bytes_transferred));
    if (ec == asio::error::operation_aborted) {
      return;
    }
    if (ec) {
      CB_LOG_DEBUG("DNS TCP read operation has been aborted, address=\"{}\", ec={}",
                   logger::system_data(nameserver_address()),
                   ec.message());
      return complete({ ec });
    }
    tcp_recv_buf_.resize(bytes_transferred);
    const auto message = dns_codec::decode(tcp_recv_buf_);
    if (!message) {
      CB_LOG_DEBUG("rejecting malformed DNS TCP response from \"{}\" ({} bytes)",
                   logger::system_data(nameserver_address()),
                   bytes_transferred);
      return complete({ errc::network::protocol_error });
    }
    switch (
      correlate_srv_reply(*message, query_id_, query_question_, /* allow_truncation */ false)) {
      case srv_reply_status::mismatched_id:
        CB_LOG_DEBUG(
          "rejecting DNS TCP response from \"{}\" with mismatched transaction id {} (expected {})",
          logger::system_data(nameserver_address()),
          logger::not_sensitive(message->header.id),
          query_id_);
        return complete({ errc::network::protocol_error });
      case srv_reply_status::unexpected_header:
        CB_LOG_DEBUG("rejecting DNS TCP message from \"{}\" with unexpected header flags "
                     "(qr={}, opcode={})",
                     logger::system_data(nameserver_address()),
                     static_cast<int>(message->header.flags.qr),
                     static_cast<int>(message->header.flags.opcode));
        return complete({ errc::network::protocol_error });
      case srv_reply_status::mismatched_question:
        CB_LOG_DEBUG("rejecting DNS TCP response from \"{}\" with mismatched question section",
                     logger::system_data(nameserver_address()));
        return complete({ errc::network::protocol_error });
      case srv_reply_status::mismatched_owner:
        CB_LOG_DEBUG("rejecting DNS TCP response from \"{}\" with mismatched SRV owner name",
                     logger::system_data(nameserver_address()));
        return complete({ errc::network::protocol_error });
      case srv_reply_status::truncated:
      case srv_reply_status::accepted:
        return complete_with_message(*message, "TCP");
    }
  }

  asio::io_context& ctx_;
  asio::strand<asio::io_context::executor_type> strand_;
  asio::steady_timer deadline_;
  asio::steady_timer udp_deadline_;
  asio::ip::udp::socket udp_;
  asio::ip::udp::endpoint udp_sender_{};
  asio::ip::tcp::socket tcp_;

  asio::ip::address address_;
  std::uint16_t port_;
  utils::movable_function<void(couchbase::core::io::dns::dns_srv_response&& resp)> handler_;

  const std::uint16_t query_id_;
  const question_record query_question_;
  const std::vector<std::uint8_t> query_buf_;
  std::array<std::uint8_t, 2> tcp_send_len_{};
  std::vector<std::uint8_t> udp_recv_buf_{};
  std::uint16_t tcp_recv_size_{ 0 };
  std::vector<std::uint8_t> tcp_recv_buf_{};

  bool retrying_with_tcp_{ false };
  std::int64_t owner_pid_{ utils::current_process_id() };
};

void
dns_client::query_srv(const std::string& name,
                      const std::string& service,
                      const dns_config& config,
                      utils::movable_function<void(dns_srv_response&&)>&& handler)
{
  handler = [started = std::chrono::steady_clock::now(),
             handler = std::move(handler)](dns_srv_response&& resp) mutable {
    resp.duration = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - started);
    resp.outcome = classify(resp);
    handler(std::move(resp));
  };

  if (config.nameserver().empty()) {
    CB_LOG_DEBUG(
      "DNS-SRV query for \"{}/{}\" skipped: no nameserver configured (DNS-SRV bootstrap is "
      "disabled). Check that /etc/resolv.conf contains a valid IP address on a \"nameserver\" "
      "line, or set the nameserver explicitly in the cluster options.",
      logger::system_data(name),
      service);
    return handler({ {} });
  }

  auto question = build_srv_question(name, service);
  if (!question) {
    CB_LOG_DEBUG("DNS-SRV query skipped: invalid DNS name \"{}\" or service \"{}\"",
                 logger::system_data(name),
                 service);
    return handler({ errc::common::invalid_argument });
  }

  std::error_code ec;
  auto address = asio::ip::make_address(config.nameserver(), ec);
  if (ec) {
    CB_LOG_DEBUG(
      "DNS-SRV query for \"{}/{}\" skipped: configured nameserver \"{}\" could not be parsed as "
      "an IP address ({}). Only numeric IP addresses are supported as nameserver values.",
      logger::system_data(name),
      service,
      logger::system_data(config.nameserver()),
      ec.message());
    return handler({ ec });
  }
  auto cmd = std::make_shared<dns_srv_command>(
    ctx_, std::move(*question), address, config.port(), std::move(handler));
  return cmd->execute(config.timeout(), config.timeout() / 2);
}
} // namespace couchbase::core::io::dns
