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

#include "framework/context.hxx"
#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "utils/loopback_ports.hxx"

#include "core/impl/dns_srv_tracker.hxx"
#include "core/io/dns_client.hxx"
#include "core/io/dns_codec.hxx"
#include "core/io/dns_config.hxx"
#include "core/io/dns_srv_correlation.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/buffer.hpp>
#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/address.hpp>
#include <asio/ip/address_v4.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ip/udp.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>
#include <asio/write.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;
using couchbase::core::io::dns::build_srv_question;
using couchbase::core::io::dns::correlate_srv_reply;
using couchbase::core::io::dns::dns_client;
using couchbase::core::io::dns::dns_codec;
using couchbase::core::io::dns::dns_config;
using couchbase::core::io::dns::dns_srv_outcome;
using couchbase::core::io::dns::dns_srv_response;
using couchbase::core::io::dns::is_expected_udp_sender;
using couchbase::core::io::dns::response_code;
using couchbase::core::io::dns::srv_reply_status;

struct cname_answer_spec {
  std::string owner;
  std::string target;
};

struct srv_answer_spec {
  std::string owner;
  std::string target;
  std::uint16_t port{ 11210 };
};

struct dns_reply_spec {
  std::uint16_t id{ 0 };
  bool is_response{ true };
  std::uint8_t opcode{ 0 };
  bool truncated{ false };
  std::uint8_t rcode{ 0 };
  std::uint16_t question_count{ 1 };
  std::string question_name{ "_couchbase._tcp.example.test" };
  std::uint16_t question_type{ 33 }; // SRV
  std::uint16_t question_class{ 1 }; // IN
  bool prepend_non_srv_answer{ false };
  std::vector<cname_answer_spec> cnames{};
  std::vector<srv_answer_spec> answers{};
};

void
push_u16(std::vector<std::uint8_t>& out, std::uint16_t v)
{
  out.push_back(static_cast<std::uint8_t>((v >> 8U) & 0xffU));
  out.push_back(static_cast<std::uint8_t>(v & 0xffU));
}

void
push_u32(std::vector<std::uint8_t>& out, std::uint32_t v)
{
  out.push_back(static_cast<std::uint8_t>((v >> 24U) & 0xffU));
  out.push_back(static_cast<std::uint8_t>((v >> 16U) & 0xffU));
  out.push_back(static_cast<std::uint8_t>((v >> 8U) & 0xffU));
  out.push_back(static_cast<std::uint8_t>(v & 0xffU));
}

void
push_name(std::vector<std::uint8_t>& out, std::string_view name)
{
  if (name == ".") {
    out.push_back(0);
    return;
  }
  std::size_t pos = 0;
  while (pos < name.size()) {
    auto dot = name.find('.', pos);
    if (dot == std::string_view::npos) {
      dot = name.size();
    }
    const auto len = dot - pos;
    out.push_back(static_cast<std::uint8_t>(len));
    for (std::size_t i = pos; i < dot; ++i) {
      out.push_back(static_cast<std::uint8_t>(name[i]));
    }
    pos = dot + 1;
  }
  out.push_back(0);
}

auto
build_dns_reply(const dns_reply_spec& spec) -> std::vector<std::uint8_t>
{
  std::vector<std::uint8_t> out;
  push_u16(out, spec.id);
  const auto flags = static_cast<std::uint16_t>(
    (spec.is_response ? 0x8000U : 0x0000U) | ((spec.opcode & 0x0fU) << 11U) | 0x0180U |
    (spec.truncated ? 0x0200U : 0x0000U) | (spec.rcode & 0x0fU));
  push_u16(out, flags);
  push_u16(out, spec.question_count);
  const auto ancount = static_cast<std::uint16_t>(spec.cnames.size() + spec.answers.size() +
                                                  (spec.prepend_non_srv_answer ? 1U : 0U));
  push_u16(out, ancount);
  push_u16(out, 0);
  push_u16(out, 0);

  for (std::uint16_t q = 0; q < spec.question_count; ++q) {
    push_name(out, spec.question_name);
    push_u16(out, spec.question_type);
    push_u16(out, spec.question_class);
  }

  if (spec.prepend_non_srv_answer) {
    push_name(out, "other.example.test");
    push_u16(out, 1);  // A
    push_u16(out, 1);  // IN
    push_u32(out, 60); // TTL
    push_u16(out, 4);  // RDLENGTH
    out.insert(out.end(), { 127, 0, 0, 1 });
  }

  for (const auto& cname : spec.cnames) {
    push_name(out, cname.owner);
    push_u16(out, 5);  // CNAME
    push_u16(out, 1);  // IN
    push_u32(out, 60); // TTL
    std::vector<std::uint8_t> rdata;
    push_name(rdata, cname.target);
    push_u16(out, static_cast<std::uint16_t>(rdata.size()));
    out.insert(out.end(), rdata.begin(), rdata.end());
  }

  for (const auto& ans : spec.answers) {
    push_name(out, ans.owner);
    push_u16(out, 33); // SRV
    push_u16(out, 1);  // IN
    push_u32(out, 60); // TTL
    std::vector<std::uint8_t> rdata;
    push_u16(rdata, 0); // priority
    push_u16(rdata, 5); // weight
    push_u16(rdata, ans.port);
    push_name(rdata, ans.target);
    push_u16(out, static_cast<std::uint16_t>(rdata.size()));
    out.insert(out.end(), rdata.begin(), rdata.end());
  }
  return out;
}

auto
extract_query_id(const std::uint8_t* data, std::size_t len) -> std::uint16_t
{
  assert_true(len >= 2, "DNS query carries 2-byte transaction ID");
  return static_cast<std::uint16_t>((static_cast<std::uint16_t>(data[0]) << 8U) | data[1]);
}

void
correlation_helpers_validate_questions_senders_and_replies([[maybe_unused]] context& ctx)
{
  // Question builder: valid names (including trailing root dot and _couchbases).
  const auto q_plain = build_srv_question("example.test", "_couchbase");
  assert_true(q_plain.has_value(), "standard SRV question builds");
  assert_eq(q_plain->name.labels,
            (std::vector<std::string>{ "_couchbase", "_tcp", "example", "test" }),
            "SRV question labels match");

  const auto q_fqdn = build_srv_question("example.test.", "_couchbases");
  assert_true(q_fqdn.has_value(), "FQDN with trailing dot strips root dot");
  assert_eq(q_fqdn->name.labels,
            (std::vector<std::string>{ "_couchbases", "_tcp", "example", "test" }),
            "FQDN labels match");

  // Invalid names and labels.
  assert_false(build_srv_question("", "_couchbase").has_value(), "empty name rejected");
  assert_false(build_srv_question("example.test", "").has_value(), "empty service rejected");
  assert_false(build_srv_question("example.test", "_couchbase.evil").has_value(),
               "dotted service rejected");
  assert_false(build_srv_question("example.test", "_couch base").has_value(),
               "whitespace in service rejected");
  assert_false(build_srv_question("bad host.test", "_couchbase").has_value(),
               "whitespace in hostname label rejected");
  assert_false(build_srv_question(std::string("bad\x01.test", 9), "_couchbase").has_value(),
               "control byte in hostname label rejected");
  assert_false(build_srv_question(".example.test", "_couchbase").has_value(),
               "leading dot rejected");
  assert_false(build_srv_question("example..test", "_couchbase").has_value(),
               "consecutive dots rejected");
  assert_false(build_srv_question("example.test..", "_couchbase").has_value(),
               "double trailing dot rejected");
  assert_false(build_srv_question(std::string(64, 'a') + ".test", "_couchbase").has_value(),
               "label > 63 octets rejected");
  const std::string long_host = std::string(60, 'a') + "." + std::string(60, 'b') + "." +
                                std::string(60, 'c') + "." + std::string(60, 'd');
  assert_false(build_srv_question(long_host, "_couchbase").has_value(),
               "QNAME exceeding 255 wire octets rejected");

  // Sender comparison normalizes IPv4-mapped IPv6, rejects port 0, and honors IPv6 scope_id.
  const auto v4 = asio::ip::make_address("127.0.0.1");
  const auto v4_mapped = asio::ip::make_address("::ffff:127.0.0.1");
  const auto v6 = asio::ip::make_address("::1");
  auto ll1 = asio::ip::make_address_v6("fe80::1");
  ll1.scope_id(1);
  auto ll2 = asio::ip::make_address_v6("fe80::1");
  ll2.scope_id(2);
  assert_true(is_expected_udp_sender(asio::ip::udp::endpoint(v4, 53), v4, 53),
              "exact IPv4 sender matches");
  assert_true(is_expected_udp_sender(asio::ip::udp::endpoint(v4_mapped, 53), v4, 53),
              "IPv4-mapped IPv6 sender matches IPv4 nameserver");
  assert_true(is_expected_udp_sender(asio::ip::udp::endpoint(v4, 53), v4_mapped, 53),
              "IPv4 sender matches IPv4-mapped IPv6 nameserver");
  assert_false(is_expected_udp_sender(asio::ip::udp::endpoint(v4, 0), v4, 0),
               "expected port 0 is rejected");
  assert_false(is_expected_udp_sender(asio::ip::udp::endpoint(v4, 54), v4, 53),
               "mismatched port rejected");
  assert_false(is_expected_udp_sender(asio::ip::udp::endpoint(v6, 53), v4, 53),
               "distinct IPv6 loopback rejected");
  assert_true(is_expected_udp_sender(asio::ip::udp::endpoint(ll1, 53), ll1, 53),
              "matching IPv6 link-local scope_id accepted");
  assert_false(is_expected_udp_sender(asio::ip::udp::endpoint(ll2, 53), ll1, 53),
               "mismatched IPv6 link-local scope_id rejected");

  // Correlate helper checks QR/OPCODE, QDCOUNT=2, TC=1 precedence, and CNAME chains.
  dns_reply_spec query_echo{};
  query_echo.id = 0x4242;
  query_echo.is_response = false;
  query_echo.truncated = true;
  const auto decoded_query_echo = dns_codec::decode(build_dns_reply(query_echo));
  assert_true(decoded_query_echo.has_value(), "QR=0 reply decodes");
  assert_eq(correlate_srv_reply(*decoded_query_echo, 0x4242, *q_plain, true),
            srv_reply_status::unexpected_header,
            "QR=0 reflected query is rejected before truncation");

  dns_reply_spec non_query_opcode{};
  non_query_opcode.id = 0x4242;
  non_query_opcode.opcode = 2; // STATUS
  const auto decoded_non_query_opcode = dns_codec::decode(build_dns_reply(non_query_opcode));
  assert_true(decoded_non_query_opcode.has_value(), "non-standard OPCODE reply decodes");
  assert_eq(correlate_srv_reply(*decoded_non_query_opcode, 0x4242, *q_plain, true),
            srv_reply_status::unexpected_header,
            "non-standard OPCODE is rejected");

  dns_reply_spec two_questions{};
  two_questions.id = 0x4242;
  two_questions.question_count = 2;
  const auto decoded_two_q = dns_codec::decode(build_dns_reply(two_questions));
  assert_true(decoded_two_q.has_value(), "QDCOUNT=2 reply decodes");
  assert_eq(correlate_srv_reply(*decoded_two_q, 0x4242, *q_plain, true),
            srv_reply_status::mismatched_question,
            "QDCOUNT=2 is rejected as mismatched question");

  dns_reply_spec tc_wrong_q{};
  tc_wrong_q.id = 0x4242;
  tc_wrong_q.truncated = true;
  tc_wrong_q.question_name = "_couchbase._tcp.other.test";
  const auto decoded_tc_wrong_q = dns_codec::decode(build_dns_reply(tc_wrong_q));
  assert_true(decoded_tc_wrong_q.has_value(), "TC=1 mismatched question reply decodes");
  assert_eq(correlate_srv_reply(*decoded_tc_wrong_q, 0x4242, *q_plain, true),
            srv_reply_status::mismatched_question,
            "TC=1 with mismatched question fails question check before truncation");

  // CNAME-aliased SRV QNAME chain succeeds; unchained, cyclic, and mixed-owner CNAMEs fail.
  dns_reply_spec cname_chain{};
  cname_chain.id = 0x4242;
  cname_chain.cnames.push_back(
    { "_COUCHBASE._TCP.example.test", "_couchbase._tcp.mid.example.test" });
  cname_chain.cnames.push_back(
    { "_couchbase._tcp.MID.example.test", "_couchbase._tcp.canon.example.test" });
  cname_chain.answers.push_back(
    { "_couchbase._tcp.CANON.example.test", "node1.example.test", 11210 });
  const auto decoded_cname_chain = dns_codec::decode(build_dns_reply(cname_chain));
  assert_true(decoded_cname_chain.has_value(), "multi-hop CNAME reply decodes");
  assert_eq(correlate_srv_reply(*decoded_cname_chain, 0x4242, *q_plain, true),
            srv_reply_status::accepted,
            "valid multi-hop CNAME chain to SRV owner is accepted");

  dns_reply_spec unchained_cname{};
  unchained_cname.id = 0x4242;
  unchained_cname.cnames.push_back(
    { "_couchbase._tcp.unrelated.test", "_couchbase._tcp.evil.test" });
  unchained_cname.answers.push_back({ "_couchbase._tcp.evil.test", "evil.test", 11210 });
  const auto decoded_unchained_cname = dns_codec::decode(build_dns_reply(unchained_cname));
  assert_true(decoded_unchained_cname.has_value(), "unchained CNAME reply decodes");
  assert_eq(correlate_srv_reply(*decoded_unchained_cname, 0x4242, *q_plain, true),
            srv_reply_status::mismatched_owner,
            "unchained CNAME cannot authorize unrelated SRV owner");

  dns_reply_spec cyclic_cname{};
  cyclic_cname.id = 0x4242;
  cyclic_cname.cnames.push_back({ "_couchbase._tcp.example.test", "_couchbase._tcp.loop.test" });
  cyclic_cname.cnames.push_back({ "_couchbase._tcp.loop.test", "_couchbase._tcp.example.test" });
  cyclic_cname.answers.push_back({ "_couchbase._tcp.loop.test", "evil.test", 11210 });
  const auto decoded_cyclic_cname = dns_codec::decode(build_dns_reply(cyclic_cname));
  assert_true(decoded_cyclic_cname.has_value(), "cyclic CNAME reply decodes");
  assert_eq(correlate_srv_reply(*decoded_cyclic_cname, 0x4242, *q_plain, true),
            srv_reply_status::mismatched_owner,
            "cyclic CNAME chain is rejected");
}

void
invalid_hostname_or_service_fails_with_invalid_argument([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  dns_client client(io);
  const dns_config cfg("127.0.0.1", 5353, scaled_budget(200ms));

  for (const auto& [name, service] : std::vector<std::pair<std::string, std::string>>{
         { "", "_couchbase" },
         { "example..test", "_couchbase" },
         { ".example.test", "_couchbase" },
         { "example.test", "" },
         { "example.test", "_couchbase.evil" },
       }) {
    bool called = false;
    std::error_code got_ec{};
    dns_srv_outcome got_outcome{ dns_srv_outcome::found };
    client.query_srv(name, service, cfg, [&](dns_srv_response&& resp) {
      called = true;
      got_ec = resp.ec;
      got_outcome = resp.outcome;
      assert_true(resp.targets.empty(), "invalid query yields no targets");
      assert_false(resp.rcode.has_value(), "invalid query carries no RCODE");
    });
    assert_true(called, "invalid query invokes handler synchronously");
    assert_eq(
      got_ec, couchbase::errc::common::invalid_argument, "invalid DNS name/service rejected");
    assert_eq(got_outcome, dns_srv_outcome::error, "invalid query sets error outcome");
  }
}

void
queries_carry_random_16_bit_transaction_ids([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  asio::ip::udp::socket server(io, asio::ip::udp::endpoint(asio::ip::address_v4::loopback(), 0));
  const auto port = server.local_endpoint().port();

  constexpr std::size_t query_count = 8;
  std::vector<std::uint16_t> seen_ids;
  seen_ids.reserve(query_count);

  std::array<std::uint8_t, 512> buf{};
  asio::ip::udp::endpoint peer{};
  std::function<void()> recv_next;
  recv_next = [&]() {
    server.async_receive_from(asio::buffer(buf), peer, [&](std::error_code ec, std::size_t n) {
      if (ec || n < 12) {
        return;
      }
      const auto id = extract_query_id(buf.data(), n);
      seen_ids.push_back(id);
      dns_reply_spec spec{};
      spec.id = id;
      spec.answers.push_back({ "_couchbase._tcp.example.test", "node1.example.test", 11210 });
      const auto reply = build_dns_reply(spec);
      std::error_code send_ec;
      server.send_to(asio::buffer(reply), peer, 0, send_ec);
      if (seen_ids.size() < query_count) {
        recv_next();
      }
    });
  };
  recv_next();

  dns_client client(io);
  const dns_config cfg("127.0.0.1", port, scaled_budget(500ms));
  std::size_t completed = 0;
  for (std::size_t i = 0; i < query_count; ++i) {
    client.query_srv("example.test.", "_couchbase", cfg, [&](dns_srv_response&& resp) {
      assert_success(resp.ec, "valid DNS query succeeds");
      assert_eq(resp.targets.size(), std::size_t{ 1 }, "one SRV target returned");
      if (++completed == query_count) {
        std::error_code ignore_ec;
        server.close(ignore_ec);
      }
    });
  }

  io.run_for(scaled_budget(3s));

  assert_eq(completed, query_count, "every DNS query completed");
  assert_eq(seen_ids.size(), query_count, "server observed every query");
  const std::set<std::uint16_t> unique_ids(seen_ids.begin(), seen_ids.end());
  assert_true(unique_ids.size() > 1, "transaction IDs vary across queries");
  assert_false(unique_ids.size() == 1 && *unique_ids.begin() == 0,
               "transaction IDs are not fixed at zero");
}

void
udp_ignores_unexpected_sender_and_accepts_subsequent_real_reply([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  asio::ip::udp::socket real_server(io,
                                    asio::ip::udp::endpoint(asio::ip::address_v4::loopback(), 0));
  asio::ip::udp::socket spoof_server(io,
                                     asio::ip::udp::endpoint(asio::ip::address_v4::loopback(), 0));
  const auto real_port = real_server.local_endpoint().port();
  assert_ne(spoof_server.local_endpoint().port(), real_port, "spoof sender uses distinct port");

  std::array<std::uint8_t, 512> buf{};
  asio::ip::udp::endpoint peer{};
  asio::steady_timer real_reply_timer(io);

  real_server.async_receive_from(asio::buffer(buf), peer, [&](std::error_code ec, std::size_t n) {
    if (ec || n < 12) {
      return;
    }
    const auto id = extract_query_id(buf.data(), n);

    // Send a spoofed reply carrying the exact ID, question, and owner from a different port.
    dns_reply_spec spoof_spec{};
    spoof_spec.id = id;
    spoof_spec.answers.push_back({ "_couchbase._tcp.example.test", "evil.example.test", 11210 });
    const auto spoof_pkt = build_dns_reply(spoof_spec);
    std::error_code send_ec;
    spoof_server.send_to(asio::buffer(spoof_pkt), peer, 0, send_ec);

    // Deliver the legitimate reply from the configured nameserver shortly after.
    real_reply_timer.expires_after(20ms);
    real_reply_timer.async_wait([&, id](std::error_code timer_ec) {
      if (timer_ec) {
        return;
      }
      dns_reply_spec real_spec{};
      real_spec.id = id;
      real_spec.answers.push_back({ "_couchbase._tcp.example.test", "good.example.test", 11211 });
      const auto real_pkt = build_dns_reply(real_spec);
      std::error_code real_ec;
      real_server.send_to(asio::buffer(real_pkt), peer, 0, real_ec);
    });
  });

  dns_client client(io);
  const dns_config cfg("127.0.0.1", real_port, scaled_budget(1s));
  bool done = false;
  dns_srv_response got{};
  client.query_srv("example.test", "_couchbase", cfg, [&](dns_srv_response&& resp) {
    got = std::move(resp);
    done = true;
    real_reply_timer.cancel();
    std::error_code ignore_ec;
    real_server.close(ignore_ec);
    spoof_server.close(ignore_ec);
  });

  io.run_for(scaled_budget(3s));

  assert_true(done, "lookup completed");
  assert_success(got.ec, "real nameserver reply succeeded after spoofed datagram");
  assert_eq(got.targets.size(), std::size_t{ 1 }, "real target returned");
  assert_eq(got.targets[0].hostname, std::string{ "good.example.test" }, "spoofed target ignored");
  assert_eq(got.targets[0].port, std::uint16_t{ 11211 }, "real target port matches");
}

void
udp_ignores_mismatched_id_question_and_owner_and_accepts_case_varied_real_reply(
  [[maybe_unused]] context& ctx)
{
  asio::io_context io;
  asio::ip::udp::socket server(io, asio::ip::udp::endpoint(asio::ip::address_v4::loopback(), 0));
  const auto port = server.local_endpoint().port();

  std::array<std::uint8_t, 512> buf{};
  asio::ip::udp::endpoint peer{};
  server.async_receive_from(asio::buffer(buf), peer, [&](std::error_code ec, std::size_t n) {
    if (ec || n < 12) {
      return;
    }
    const auto id = extract_query_id(buf.data(), n);
    auto send_spec = [&](const dns_reply_spec& spec) {
      const auto pkt = build_dns_reply(spec);
      std::error_code send_ec;
      server.send_to(asio::buffer(pkt), peer, 0, send_ec);
    };

    // 1. Mismatched transaction ID.
    dns_reply_spec bad_id{};
    bad_id.id = static_cast<std::uint16_t>(id ^ 0x5555U);
    bad_id.answers.push_back({ "_couchbase._tcp.example.test", "bad-id.test", 11210 });
    send_spec(bad_id);

    // 2. Missing question section (QDCOUNT=0) and duplicate questions (QDCOUNT=2).
    dns_reply_spec zero_q{};
    zero_q.id = id;
    zero_q.question_count = 0;
    zero_q.answers.push_back({ "_couchbase._tcp.example.test", "zero-q.test", 11210 });
    send_spec(zero_q);

    dns_reply_spec two_q{};
    two_q.id = id;
    two_q.question_count = 2;
    two_q.answers.push_back({ "_couchbase._tcp.example.test", "two-q.test", 11210 });
    send_spec(two_q);

    // 3. Mismatched question name.
    dns_reply_spec bad_qname{};
    bad_qname.id = id;
    bad_qname.question_name = "_couchbase._tcp.other.test";
    bad_qname.answers.push_back({ "_couchbase._tcp.example.test", "bad-qname.test", 11210 });
    send_spec(bad_qname);

    // 4. Mismatched question type (A instead of SRV).
    dns_reply_spec bad_qtype{};
    bad_qtype.id = id;
    bad_qtype.question_type = 1;
    bad_qtype.answers.push_back({ "_couchbase._tcp.example.test", "bad-qtype.test", 11210 });
    send_spec(bad_qtype);

    // 5. Mismatched question class (CH instead of IN).
    dns_reply_spec bad_qclass{};
    bad_qclass.id = id;
    bad_qclass.question_class = 3;
    bad_qclass.answers.push_back({ "_couchbase._tcp.example.test", "bad-qclass.test", 11210 });
    send_spec(bad_qclass);

    // 6. Reflected query (QR=0) and non-standard OPCODE with matching ID and question.
    dns_reply_spec reflected_query{};
    reflected_query.id = id;
    reflected_query.is_response = false;
    reflected_query.answers.push_back({ "_couchbase._tcp.example.test", "qr0.test", 11210 });
    send_spec(reflected_query);

    dns_reply_spec bad_opcode{};
    bad_opcode.id = id;
    bad_opcode.opcode = 2;
    bad_opcode.answers.push_back({ "_couchbase._tcp.example.test", "bad-op.test", 11210 });
    send_spec(bad_opcode);

    // 7. Mixed valid + mismatched SRV answer owner names.
    dns_reply_spec bad_owner{};
    bad_owner.id = id;
    bad_owner.answers.push_back({ "_couchbase._tcp.example.test", "good-mixed.test", 11210 });
    bad_owner.answers.push_back({ "_couchbase._tcp.injected.test", "bad-owner.test", 11210 });
    send_spec(bad_owner);

    // 8. Legitimate reply with a skipped non-SRV (A) record, a CNAME alias, and mixed case.
    dns_reply_spec good{};
    good.id = id;
    good.prepend_non_srv_answer = true;
    good.question_name = "_COUCHBASE._TCP.Example.TEST";
    good.cnames.push_back(
      { "_couchbase._tcp.example.test", "_couchbase._tcp.canonical.example.test" });
    good.answers.push_back(
      { "_Couchbase._Tcp.CANONICAL.example.test", "real.example.test", 11212 });
    send_spec(good);
  });

  dns_client client(io);
  const dns_config cfg("127.0.0.1", port, scaled_budget(1s));
  bool done = false;
  dns_srv_response got{};
  client.query_srv("example.test", "_couchbase", cfg, [&](dns_srv_response&& resp) {
    got = std::move(resp);
    done = true;
    std::error_code ignore_ec;
    server.close(ignore_ec);
  });

  io.run_for(scaled_budget(3s));

  assert_true(done, "lookup completed");
  assert_success(got.ec, "case-varied real reply succeeded after invalid UDP packets");
  assert_eq(got.targets.size(), std::size_t{ 1 }, "single valid SRV target accepted");
  assert_eq(got.targets[0].hostname, std::string{ "real.example.test" }, "real hostname accepted");
  assert_eq(got.targets[0].port, std::uint16_t{ 11212 }, "real port accepted");
}

void
udp_mismatched_truncated_packet_does_not_trigger_tcp_fallback([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto pair = utils::bind_loopback_udp_tcp_pair(io);
  auto& udp_server = pair.udp;
  auto& tcp_acceptor = pair.tcp;
  const auto port = pair.port;
  asio::ip::udp::socket spoof_server(io,
                                     asio::ip::udp::endpoint(asio::ip::address_v4::loopback(), 0));

  std::size_t tcp_connections = 0;
  asio::ip::tcp::socket tcp_peer(io);
  tcp_acceptor.async_accept(tcp_peer, [&](std::error_code ec) {
    if (!ec) {
      ++tcp_connections;
    }
  });

  std::array<std::uint8_t, 512> buf{};
  asio::ip::udp::endpoint peer{};
  udp_server.async_receive_from(asio::buffer(buf), peer, [&](std::error_code ec, std::size_t n) {
    if (ec || n < 12) {
      return;
    }
    const auto id = extract_query_id(buf.data(), n);
    std::error_code send_ec;

    // Spoofed TC=1 from wrong sender.
    dns_reply_spec spoof_tc{};
    spoof_tc.id = id;
    spoof_tc.truncated = true;
    const auto spoof_pkt = build_dns_reply(spoof_tc);
    spoof_server.send_to(asio::buffer(spoof_pkt), peer, 0, send_ec);

    // Mismatched-ID TC=1 from real sender.
    dns_reply_spec bad_id_tc{};
    bad_id_tc.id = static_cast<std::uint16_t>(id ^ 0x00ffU);
    bad_id_tc.truncated = true;
    const auto bad_id_pkt = build_dns_reply(bad_id_tc);
    udp_server.send_to(asio::buffer(bad_id_pkt), peer, 0, send_ec);

    // Matching sender and ID, but mismatched question TC=1.
    dns_reply_spec bad_q_tc{};
    bad_q_tc.id = id;
    bad_q_tc.truncated = true;
    bad_q_tc.question_name = "_couchbase._tcp.wrong.test";
    const auto bad_q_pkt = build_dns_reply(bad_q_tc);
    udp_server.send_to(asio::buffer(bad_q_pkt), peer, 0, send_ec);

    // Valid non-truncated reply from real sender.
    dns_reply_spec real_spec{};
    real_spec.id = id;
    real_spec.answers.push_back({ "_couchbase._tcp.example.test", "udp-only.example.test", 11210 });
    const auto real_pkt = build_dns_reply(real_spec);
    udp_server.send_to(asio::buffer(real_pkt), peer, 0, send_ec);
  });

  dns_client client(io);
  const dns_config cfg("127.0.0.1", port, scaled_budget(1s));
  bool done = false;
  dns_srv_response got{};
  client.query_srv("example.test", "_couchbase", cfg, [&](dns_srv_response&& resp) {
    got = std::move(resp);
    done = true;
    std::error_code ignore_ec;
    tcp_acceptor.close(ignore_ec);
    udp_server.close(ignore_ec);
    spoof_server.close(ignore_ec);
  });

  io.run_for(scaled_budget(3s));

  assert_true(done, "UDP lookup finished");
  assert_success(got.ec, "UDP lookup succeeded");
  assert_eq(tcp_connections, std::size_t{ 0 }, "uncorrelated TC=1 packets never triggered TCP");
  assert_eq(got.targets.size(), std::size_t{ 1 }, "one UDP target returned");
  assert_eq(
    got.targets[0].hostname, std::string{ "udp-only.example.test" }, "UDP target hostname matches");
}

void
udp_spoofed_burst_preserves_udp_deadline_and_falls_back_to_tcp([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto pair = utils::bind_loopback_udp_tcp_pair(io);
  auto& udp_server = pair.udp;
  auto& tcp_acceptor = pair.tcp;
  const auto port = pair.port;
  asio::ip::udp::socket spoof_server(io,
                                     asio::ip::udp::endpoint(asio::ip::address_v4::loopback(), 0));

  std::array<std::uint8_t, 512> udp_buf{};
  asio::ip::udp::endpoint udp_peer{};
  asio::steady_timer burst_timer(io);
  bool burst_toggle = false;
  std::function<void(std::uint16_t)> send_burst;
  // Continuously emit spoofed packets (alternating wrong-sender and wrong-ID from the real sender)
  // until the lookup completes; resetting udp_deadline_ on ignored datagrams would starve TCP
  // fallback until the total deadline expires.
  send_burst = [&](std::uint16_t id) {
    if (!spoof_server.is_open() || !udp_server.is_open()) {
      return;
    }
    std::error_code send_ec;
    if (burst_toggle) {
      dns_reply_spec wrong_id{};
      wrong_id.id = static_cast<std::uint16_t>(id ^ 0x00ffU);
      wrong_id.question_name = "_couchbases._tcp.example.test";
      wrong_id.answers.push_back({ "_couchbases._tcp.example.test", "spoof-id.test", 11207 });
      const auto pkt = build_dns_reply(wrong_id);
      udp_server.send_to(asio::buffer(pkt), udp_peer, 0, send_ec);
    } else {
      dns_reply_spec spoof{};
      spoof.id = id;
      spoof.question_name = "_couchbases._tcp.example.test";
      spoof.answers.push_back({ "_couchbases._tcp.example.test", "spoof.test", 11207 });
      const auto pkt = build_dns_reply(spoof);
      spoof_server.send_to(asio::buffer(pkt), udp_peer, 0, send_ec);
    }
    burst_toggle = !burst_toggle;

    burst_timer.expires_after(10ms);
    burst_timer.async_wait([&, id](std::error_code ec) {
      if (!ec) {
        send_burst(id);
      }
    });
  };

  udp_server.async_receive_from(
    asio::buffer(udp_buf), udp_peer, [&](std::error_code ec, std::size_t n) {
      if (ec || n < 12) {
        return;
      }
      send_burst(extract_query_id(udp_buf.data(), n));
    });

  auto tcp_peer = std::make_shared<asio::ip::tcp::socket>(io);
  tcp_acceptor.async_accept(*tcp_peer, [&, tcp_peer](std::error_code ec) {
    if (ec) {
      return;
    }
    auto len_buf = std::make_shared<std::array<std::uint8_t, 2>>();
    asio::async_read(
      *tcp_peer, asio::buffer(*len_buf), [&, tcp_peer, len_buf](std::error_code ec2, std::size_t) {
        if (ec2) {
          return;
        }
        const auto req_len = static_cast<std::size_t>(
          (static_cast<std::uint16_t>((*len_buf)[0]) << 8U) | (*len_buf)[1]);
        auto req_body = std::make_shared<std::vector<std::uint8_t>>(req_len);
        asio::async_read(
          *tcp_peer,
          asio::buffer(*req_body),
          [&, tcp_peer, req_body](std::error_code ec3, std::size_t n) {
            if (ec3 || n < 12) {
              return;
            }
            dns_reply_spec ok{};
            ok.id = extract_query_id(req_body->data(), n);
            ok.question_name = "_couchbases._tcp.example.test";
            ok.answers.push_back(
              { "_couchbases._tcp.example.test", "tcp-fallback.example.test", 11207 });
            const auto body = build_dns_reply(ok);
            auto framed = std::make_shared<std::vector<std::uint8_t>>();
            framed->reserve(2 + body.size());
            framed->push_back(static_cast<std::uint8_t>((body.size() >> 8U) & 0xffU));
            framed->push_back(static_cast<std::uint8_t>(body.size() & 0xffU));
            framed->insert(framed->end(), body.begin(), body.end());
            asio::async_write(
              *tcp_peer, asio::buffer(*framed), [tcp_peer, framed](std::error_code, std::size_t) {
              });
          });
      });
  });

  dns_client client(io);
  const dns_config cfg("127.0.0.1", port, scaled_budget(200ms));
  bool done = false;
  dns_srv_response got{};
  client.query_srv("example.test", "_couchbases", cfg, [&](dns_srv_response&& resp) {
    got = std::move(resp);
    done = true;
    burst_timer.cancel();
    std::error_code ignore_ec;
    tcp_acceptor.close(ignore_ec);
    udp_server.close(ignore_ec);
    spoof_server.close(ignore_ec);
  });

  io.run_for(scaled_budget(3s));

  assert_true(done, "lookup finished via TCP fallback");
  assert_success(got.ec, "TCP fallback succeeded after spoofed UDP packets");
  assert_eq(got.targets.size(), std::size_t{ 1 }, "one TCP fallback target accepted");
  assert_eq(got.targets[0].hostname,
            std::string{ "tcp-fallback.example.test" },
            "TCP fallback hostname matches");
  assert_eq(got.targets[0].port, std::uint16_t{ 11207 }, "TLS SRV port matches");
}

void
tcp_rejects_mismatched_id_question_and_owner_with_protocol_error([[maybe_unused]] context& ctx)
{
  auto run_tcp_case = [&](const std::function<dns_reply_spec(std::uint16_t)>& make_tcp_reply) {
    asio::io_context io;
    auto pair = utils::bind_loopback_udp_tcp_pair(io);
    auto& udp_server = pair.udp;
    auto& tcp_acceptor = pair.tcp;
    const auto port = pair.port;

    std::array<std::uint8_t, 512> udp_buf{};
    asio::ip::udp::endpoint udp_peer{};
    udp_server.async_receive_from(
      asio::buffer(udp_buf), udp_peer, [&](std::error_code ec, std::size_t n) {
        if (ec || n < 12) {
          return;
        }
        dns_reply_spec tc_spec{};
        tc_spec.id = extract_query_id(udp_buf.data(), n);
        tc_spec.truncated = true;
        const auto pkt = build_dns_reply(tc_spec);
        std::error_code send_ec;
        udp_server.send_to(asio::buffer(pkt), udp_peer, 0, send_ec);
      });

    auto tcp_peer = std::make_shared<asio::ip::tcp::socket>(io);
    tcp_acceptor.async_accept(*tcp_peer, [&, tcp_peer](std::error_code ec) {
      if (ec) {
        return;
      }
      auto len_buf = std::make_shared<std::array<std::uint8_t, 2>>();
      asio::async_read(
        *tcp_peer,
        asio::buffer(*len_buf),
        [&, tcp_peer, len_buf](std::error_code ec2, std::size_t) {
          if (ec2) {
            return;
          }
          const auto req_len = static_cast<std::size_t>(
            (static_cast<std::uint16_t>((*len_buf)[0]) << 8U) | (*len_buf)[1]);
          auto req_body = std::make_shared<std::vector<std::uint8_t>>(req_len);
          asio::async_read(
            *tcp_peer,
            asio::buffer(*req_body),
            [&, tcp_peer, req_body](std::error_code ec3, std::size_t n) {
              if (ec3 || n < 12) {
                return;
              }
              const auto id = extract_query_id(req_body->data(), n);
              const auto body = build_dns_reply(make_tcp_reply(id));
              auto framed = std::make_shared<std::vector<std::uint8_t>>();
              framed->reserve(2 + body.size());
              framed->push_back(static_cast<std::uint8_t>((body.size() >> 8U) & 0xffU));
              framed->push_back(static_cast<std::uint8_t>(body.size() & 0xffU));
              framed->insert(framed->end(), body.begin(), body.end());
              asio::async_write(
                *tcp_peer, asio::buffer(*framed), [tcp_peer, framed](std::error_code, std::size_t) {
                });
            });
        });
    });

    dns_client client(io);
    const dns_config cfg("127.0.0.1", port, scaled_budget(1s));
    bool done = false;
    dns_srv_response got{};
    client.query_srv("example.test", "_couchbase", cfg, [&](dns_srv_response&& resp) {
      got = std::move(resp);
      done = true;
      std::error_code ignore_ec;
      tcp_acceptor.close(ignore_ec);
      udp_server.close(ignore_ec);
    });

    io.run_for(scaled_budget(3s));
    assert_true(done, "TCP lookup completed");
    return got;
  };

  // 1. Mismatched transaction ID and unexpected header flags (QR=0, non-zero OPCODE).
  {
    auto resp = run_tcp_case([](std::uint16_t id) {
      dns_reply_spec s{};
      s.id = static_cast<std::uint16_t>(id ^ 0x1234U);
      s.answers.push_back({ "_couchbase._tcp.example.test", "evil.test", 11210 });
      return s;
    });
    assert_eq(
      resp.ec, couchbase::errc::network::protocol_error, "TCP wrong ID returns protocol_error");
    assert_eq(resp.outcome, dns_srv_outcome::error, "TCP wrong ID sets error outcome");
    assert_true(resp.targets.empty(), "TCP wrong ID installs no targets");

    auto qr_resp = run_tcp_case([](std::uint16_t id) {
      dns_reply_spec s{};
      s.id = id;
      s.is_response = false;
      s.answers.push_back({ "_couchbase._tcp.example.test", "evil.test", 11210 });
      return s;
    });
    assert_eq(
      qr_resp.ec, couchbase::errc::network::protocol_error, "TCP QR=0 returns protocol_error");
    assert_eq(qr_resp.outcome, dns_srv_outcome::error, "TCP QR=0 sets error outcome");
    assert_true(qr_resp.targets.empty(), "TCP QR=0 installs no targets");

    auto op_resp = run_tcp_case([](std::uint16_t id) {
      dns_reply_spec s{};
      s.id = id;
      s.opcode = 2;
      s.answers.push_back({ "_couchbase._tcp.example.test", "evil.test", 11210 });
      return s;
    });
    assert_eq(op_resp.ec,
              couchbase::errc::network::protocol_error,
              "TCP non-standard OPCODE returns protocol_error");
    assert_true(op_resp.targets.empty(), "TCP non-standard OPCODE installs no targets");
  }

  // 2. Mismatched question name.
  {
    auto resp = run_tcp_case([](std::uint16_t id) {
      dns_reply_spec s{};
      s.id = id;
      s.question_name = "_couchbase._tcp.wrong.test";
      s.answers.push_back({ "_couchbase._tcp.example.test", "evil.test", 11210 });
      return s;
    });
    assert_eq(
      resp.ec, couchbase::errc::network::protocol_error, "TCP wrong QNAME returns protocol_error");
    assert_true(resp.targets.empty(), "TCP wrong QNAME installs no targets");
  }

  // 3. Mismatched question type and class.
  {
    auto resp_type = run_tcp_case([](std::uint16_t id) {
      dns_reply_spec s{};
      s.id = id;
      s.question_type = 1; // A
      s.answers.push_back({ "_couchbase._tcp.example.test", "evil.test", 11210 });
      return s;
    });
    assert_eq(resp_type.ec,
              couchbase::errc::network::protocol_error,
              "TCP wrong QTYPE returns protocol_error");
    assert_true(resp_type.targets.empty(), "TCP wrong QTYPE installs no targets");

    auto resp_class = run_tcp_case([](std::uint16_t id) {
      dns_reply_spec s{};
      s.id = id;
      s.question_class = 3; // CH
      s.answers.push_back({ "_couchbase._tcp.example.test", "evil.test", 11210 });
      return s;
    });
    assert_eq(resp_class.ec,
              couchbase::errc::network::protocol_error,
              "TCP wrong QCLASS returns protocol_error");
    assert_true(resp_class.targets.empty(), "TCP wrong QCLASS installs no targets");
  }

  // 4. Missing (QDCOUNT=0) and duplicate (QDCOUNT=2) question sections.
  for (const std::uint16_t qdcount : { std::uint16_t{ 0 }, std::uint16_t{ 2 } }) {
    auto resp = run_tcp_case([qdcount](std::uint16_t id) {
      dns_reply_spec s{};
      s.id = id;
      s.question_count = qdcount;
      s.answers.push_back({ "_couchbase._tcp.example.test", "evil.test", 11210 });
      return s;
    });
    assert_eq(resp.ec,
              couchbase::errc::network::protocol_error,
              "TCP non-unit QDCOUNT returns protocol_error");
    assert_true(resp.targets.empty(), "TCP non-unit QDCOUNT installs no targets");
  }

  // 5. Mismatched SRV answer owner name (even alongside a valid answer).
  {
    auto resp = run_tcp_case([](std::uint16_t id) {
      dns_reply_spec s{};
      s.id = id;
      s.answers.push_back({ "_couchbase._tcp.example.test", "good.test", 11210 });
      s.answers.push_back({ "_couchbase._tcp.injected.test", "evil.test", 11210 });
      return s;
    });
    assert_eq(resp.ec,
              couchbase::errc::network::protocol_error,
              "TCP mismatched SRV owner name returns protocol_error");
    assert_true(resp.targets.empty(), "TCP mismatched SRV owner name installs no targets");
  }

  // 6. Control: valid case-varied TCP reply and correlated empty NXDOMAIN reply succeed.
  {
    auto resp = run_tcp_case([](std::uint16_t id) {
      dns_reply_spec s{};
      s.id = id;
      s.question_name = "_COUCHBASE._TCP.EXAMPLE.TEST";
      s.answers.push_back({ "_Couchbase._Tcp.Example.Test", "tcp-ok.example.test", 11213 });
      return s;
    });
    assert_success(resp.ec, "valid case-varied TCP reply succeeds");
    assert_eq(resp.outcome, dns_srv_outcome::found, "valid TCP reply sets found outcome");
    assert_true(resp.rcode.has_value() && *resp.rcode == response_code::no_error,
                "valid TCP reply carries NOERROR RCODE");
    assert_eq(resp.targets.size(), std::size_t{ 1 }, "valid TCP reply yields one target");
    assert_eq(resp.targets[0].hostname,
              std::string{ "tcp-ok.example.test" },
              "TCP target hostname matches");
    assert_eq(resp.targets[0].port, std::uint16_t{ 11213 }, "TCP target port matches");

    auto nxdomain = run_tcp_case([](std::uint16_t id) {
      dns_reply_spec s{};
      s.id = id;
      s.rcode = 3; // NXDOMAIN, 0 answers
      return s;
    });
    assert_success(nxdomain.ec, "correlated empty NXDOMAIN reply completes cleanly");
    assert_eq(nxdomain.outcome, dns_srv_outcome::no_record, "NXDOMAIN sets no_record outcome");
    assert_true(nxdomain.rcode.has_value() && *nxdomain.rcode == response_code::name_error,
                "NXDOMAIN carries name_error RCODE");
    assert_true(nxdomain.targets.empty(), "empty NXDOMAIN reply yields zero targets");
  }
}

void
tracker_delivers_no_nodes_when_srv_replies_fail_correlation([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto pair = utils::bind_loopback_udp_tcp_pair(io);
  auto& udp_server = pair.udp;
  auto& tcp_acceptor = pair.tcp;
  const auto port = pair.port;

  std::array<std::uint8_t, 512> udp_buf{};
  asio::ip::udp::endpoint udp_peer{};
  udp_server.async_receive_from(
    asio::buffer(udp_buf), udp_peer, [&](std::error_code ec, std::size_t n) {
      if (ec || n < 12) {
        return;
      }
      // Reply with wrong SRV owner name over UDP; client ignores until UDP timeout and retries TCP.
      dns_reply_spec bad{};
      bad.id = extract_query_id(udp_buf.data(), n);
      bad.answers.push_back({ "_couchbase._tcp.attacker.test", "evil.attacker.test", 11210 });
      const auto pkt = build_dns_reply(bad);
      std::error_code send_ec;
      udp_server.send_to(asio::buffer(pkt), udp_peer, 0, send_ec);
    });

  auto tcp_peer = std::make_shared<asio::ip::tcp::socket>(io);
  tcp_acceptor.async_accept(*tcp_peer, [&, tcp_peer](std::error_code ec) {
    if (ec) {
      return;
    }
    auto len_buf = std::make_shared<std::array<std::uint8_t, 2>>();
    asio::async_read(
      *tcp_peer, asio::buffer(*len_buf), [&, tcp_peer, len_buf](std::error_code ec2, std::size_t) {
        if (ec2) {
          return;
        }
        const auto req_len = static_cast<std::size_t>(
          (static_cast<std::uint16_t>((*len_buf)[0]) << 8U) | (*len_buf)[1]);
        auto req_body = std::make_shared<std::vector<std::uint8_t>>(req_len);
        asio::async_read(
          *tcp_peer,
          asio::buffer(*req_body),
          [&, tcp_peer, req_body](std::error_code ec3, std::size_t n) {
            if (ec3 || n < 12) {
              return;
            }
            dns_reply_spec bad{};
            bad.id = extract_query_id(req_body->data(), n);
            bad.answers.push_back({ "_couchbase._tcp.attacker.test", "evil.attacker.test", 11210 });
            const auto body = build_dns_reply(bad);
            auto framed = std::make_shared<std::vector<std::uint8_t>>();
            framed->reserve(2 + body.size());
            framed->push_back(static_cast<std::uint8_t>((body.size() >> 8U) & 0xffU));
            framed->push_back(static_cast<std::uint8_t>(body.size() & 0xffU));
            framed->insert(framed->end(), body.begin(), body.end());
            asio::async_write(
              *tcp_peer, asio::buffer(*framed), [tcp_peer, framed](std::error_code, std::size_t) {
              });
          });
      });
  });

  const dns_config cfg("127.0.0.1", port, scaled_budget(200ms));
  auto tracker = std::make_shared<couchbase::core::impl::dns_srv_tracker>(
    io, "example.test", cfg, /* use_tls */ false);

  bool done = false;
  couchbase::core::origin::node_list resolved{};
  std::error_code resolved_ec{};
  tracker->get_srv_nodes([&](couchbase::core::origin::node_list nodes, std::error_code ec) {
    resolved = std::move(nodes);
    resolved_ec = ec;
    done = true;
    std::error_code ignore_ec;
    tcp_acceptor.close(ignore_ec);
    udp_server.close(ignore_ec);
  });

  io.run_for(scaled_budget(3s));

  assert_true(done, "tracker lookup finished");
  assert_eq(resolved_ec,
            couchbase::errc::network::protocol_error,
            "mismatched reply surfaces protocol_error after TCP fallback");
  assert_true(resolved.empty(), "no spoofed targets delivered for origin_.set_nodes()");
}

void
udp_rearm_under_spoofed_burst_on_multithreaded_io_completes_once([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  auto server_strand = asio::make_strand(io);

  asio::ip::udp::socket real_server(server_strand,
                                    asio::ip::udp::endpoint(asio::ip::address_v4::loopback(), 0));
  asio::ip::udp::socket spoof_server(server_strand,
                                     asio::ip::udp::endpoint(asio::ip::address_v4::loopback(), 0));
  const auto port = real_server.local_endpoint().port();

  auto buf = std::make_shared<std::array<std::uint8_t, 512>>();
  auto peer = std::make_shared<asio::ip::udp::endpoint>();
  real_server.async_receive_from(
    asio::buffer(*buf), *peer, [&, buf, peer](std::error_code ec, std::size_t n) {
      if (ec || n < 12) {
        return;
      }
      const auto id = extract_query_id(buf->data(), n);
      std::error_code send_ec;
      for (int i = 0; i < 10; ++i) {
        dns_reply_spec spoof{};
        spoof.id = id;
        spoof.answers.push_back({ "_couchbase._tcp.example.test", "spoof.test", 11210 });
        const auto pkt = build_dns_reply(spoof);
        spoof_server.send_to(asio::buffer(pkt), *peer, 0, send_ec);

        dns_reply_spec wrong_id{};
        wrong_id.id = static_cast<std::uint16_t>(id ^ static_cast<std::uint16_t>(i + 1));
        wrong_id.answers.push_back({ "_couchbase._tcp.example.test", "wrong-id.test", 11210 });
        const auto pkt2 = build_dns_reply(wrong_id);
        real_server.send_to(asio::buffer(pkt2), *peer, 0, send_ec);
      }

      auto delay = std::make_shared<asio::steady_timer>(server_strand, 10ms);
      delay->async_wait([&, delay, peer, id](std::error_code timer_ec) {
        if (timer_ec) {
          return;
        }
        dns_reply_spec real{};
        real.id = id;
        real.answers.push_back({ "_couchbase._tcp.example.test", "good-mt.example.test", 11214 });
        const auto pkt = build_dns_reply(real);
        std::error_code real_ec;
        real_server.send_to(asio::buffer(pkt), *peer, 0, real_ec);
      });
    });

  std::atomic<int> callbacks{ 0 };
  std::promise<dns_srv_response> resp_promise;
  auto resp_future = resp_promise.get_future();

  std::vector<std::thread> threads;
  threads.reserve(4);
  for (int i = 0; i < 4; ++i) {
    threads.emplace_back([&io]() {
      io.run();
    });
  }

  bool stopped = false;
  auto stop_and_join = [&]() {
    if (stopped) {
      return;
    }
    stopped = true;
    asio::post(server_strand, [&]() {
      std::error_code ignore_ec;
      real_server.close(ignore_ec);
      spoof_server.close(ignore_ec);
      guard.reset();
    });
    for (auto& t : threads) {
      if (t.joinable()) {
        t.join();
      }
    }
  };
  struct scope_join {
    std::function<void()> fn;
    ~scope_join()
    {
      fn();
    }
  } cleanup{ stop_and_join };

  dns_client client(io);
  const dns_config cfg("127.0.0.1", port, scaled_budget(1s));
  client.query_srv("example.test", "_couchbase", cfg, [&](dns_srv_response&& resp) {
    if (callbacks.fetch_add(1, std::memory_order_acq_rel) == 0) {
      resp_promise.set_value(std::move(resp));
    }
  });

  const auto status = resp_future.wait_for(scaled_budget(5s));
  if (status == std::future_status::ready) {
    std::this_thread::sleep_for(20ms);
  }
  stop_and_join();

  assert_true(status == std::future_status::ready, "multithreaded DNS lookup completed in time");
  auto resp = resp_future.get();
  assert_eq(callbacks.load(std::memory_order_acquire), 1, "handler invoked exactly once");
  assert_success(resp.ec, "real reply succeeds under spoofed burst");
  assert_eq(resp.targets.size(), std::size_t{ 1 }, "one target accepted");
  assert_eq(resp.targets[0].hostname, std::string{ "good-mt.example.test" }, "real host accepted");
  assert_eq(resp.targets[0].port, std::uint16_t{ 11214 }, "real port accepted");
}

auto
frame_tcp_dns(const std::vector<std::uint8_t>& body) -> std::vector<std::uint8_t>
{
  std::vector<std::uint8_t> framed;
  framed.reserve(2 + body.size());
  framed.push_back(static_cast<std::uint8_t>((body.size() >> 8U) & 0xffU));
  framed.push_back(static_cast<std::uint8_t>(body.size() & 0xffU));
  framed.insert(framed.end(), body.begin(), body.end());
  return framed;
}

auto
build_truncated_answer_reply(std::uint16_t id, bool truncated_flag) -> std::vector<std::uint8_t>
{
  dns_reply_spec spec{};
  spec.id = id;
  spec.truncated = truncated_flag;
  spec.answers.push_back({ "_couchbase._tcp.example.test", "node1.example.test", 11210 });
  auto pkt = build_dns_reply(spec);
  // Cut 6 bytes off the SRV RDATA; header and question stay valid.
  pkt.resize(pkt.size() - 6);
  return pkt;
}

auto
run_udp_packets_case(
  const std::function<std::vector<std::vector<std::uint8_t>>(std::uint16_t)>& make_packets,
  std::chrono::milliseconds timeout = 1s) -> dns_srv_response
{
  asio::io_context io;
  asio::ip::udp::socket server(io, asio::ip::udp::endpoint(asio::ip::address_v4::loopback(), 0));
  const auto port = server.local_endpoint().port();

  std::array<std::uint8_t, 512> buf{};
  asio::ip::udp::endpoint peer{};
  server.async_receive_from(asio::buffer(buf), peer, [&](std::error_code ec, std::size_t n) {
    if (ec || n < 12) {
      return;
    }
    const auto id = extract_query_id(buf.data(), n);
    std::error_code send_ec;
    for (const auto& pkt : make_packets(id)) {
      server.send_to(asio::buffer(pkt), peer, 0, send_ec);
    }
  });

  dns_client client(io);
  const dns_config cfg("127.0.0.1", port, scaled_budget(timeout));
  bool done = false;
  dns_srv_response got{};
  client.query_srv("example.test", "_couchbase", cfg, [&](dns_srv_response&& resp) {
    got = std::move(resp);
    done = true;
    std::error_code ignore_ec;
    server.close(ignore_ec);
  });

  io.run_for(scaled_budget(3s));
  assert_true(done, "UDP lookup completed");
  return got;
}

auto
run_udp_tcp_case(const std::function<std::vector<std::uint8_t>(std::uint16_t)>& make_udp_pkt,
                 const std::function<std::vector<std::uint8_t>(std::uint16_t)>& make_tcp_frame,
                 std::chrono::milliseconds timeout = 200ms) -> dns_srv_response
{
  asio::io_context io;
  auto pair = utils::bind_loopback_udp_tcp_pair(io);
  auto& udp_server = pair.udp;
  auto& tcp_acceptor = pair.tcp;
  const auto port = pair.port;

  std::array<std::uint8_t, 512> udp_buf{};
  asio::ip::udp::endpoint udp_peer{};
  udp_server.async_receive_from(
    asio::buffer(udp_buf), udp_peer, [&](std::error_code ec, std::size_t n) {
      if (ec || n < 12) {
        return;
      }
      const auto pkt = make_udp_pkt(extract_query_id(udp_buf.data(), n));
      std::error_code send_ec;
      udp_server.send_to(asio::buffer(pkt), udp_peer, 0, send_ec);
    });

  if (make_tcp_frame) {
    auto tcp_peer = std::make_shared<asio::ip::tcp::socket>(io);
    tcp_acceptor.async_accept(*tcp_peer, [&, tcp_peer](std::error_code ec) {
      if (ec) {
        return;
      }
      auto len_buf = std::make_shared<std::array<std::uint8_t, 2>>();
      asio::async_read(*tcp_peer,
                       asio::buffer(*len_buf),
                       [&, tcp_peer, len_buf](std::error_code ec2, std::size_t) {
                         if (ec2) {
                           return;
                         }
                         const auto req_len = static_cast<std::size_t>(
                           (static_cast<std::uint16_t>((*len_buf)[0]) << 8U) | (*len_buf)[1]);
                         auto req_body = std::make_shared<std::vector<std::uint8_t>>(req_len);
                         asio::async_read(
                           *tcp_peer,
                           asio::buffer(*req_body),
                           [&, tcp_peer, req_body](std::error_code ec3, std::size_t n) {
                             if (ec3 || n < 12) {
                               return;
                             }
                             auto framed = std::make_shared<std::vector<std::uint8_t>>(
                               make_tcp_frame(extract_query_id(req_body->data(), n)));
                             asio::async_write(*tcp_peer,
                                               asio::buffer(*framed),
                                               [tcp_peer, framed](std::error_code, std::size_t) {
                                               });
                           });
                       });
    });
  } else {
    std::error_code ignore_ec;
    tcp_acceptor.close(ignore_ec);
  }

  dns_client client(io);
  const dns_config cfg("127.0.0.1", port, scaled_budget(timeout));
  bool done = false;
  dns_srv_response got{};
  client.query_srv("example.test", "_couchbase", cfg, [&](dns_srv_response&& resp) {
    got = std::move(resp);
    done = true;
    std::error_code ignore_ec;
    tcp_acceptor.close(ignore_ec);
    udp_server.close(ignore_ec);
  });

  io.run_for(scaled_budget(3s));
  assert_true(done, "lookup finished");
  return got;
}

void
udp_ignores_malformed_packets_and_accepts_real_reply([[maybe_unused]] context& ctx)
{
  const auto got = run_udp_packets_case([](std::uint16_t id) {
    dns_reply_spec good{};
    good.id = id;
    good.answers.push_back({ "_couchbase._tcp.example.test", "valid-after-bad.test", 11210 });
    return std::vector<std::vector<std::uint8_t>>{
      { 0x01, 0x02, 0x03 },
      build_truncated_answer_reply(id, /* truncated_flag */ false),
      build_dns_reply(good),
    };
  });

  assert_success(got.ec, "valid reply succeeded after malformed UDP datagrams");
  assert_eq(got.outcome, dns_srv_outcome::found, "valid reply sets found outcome");
  assert_eq(got.targets.size(), std::size_t{ 1 }, "single valid target returned");
  assert_eq(got.targets[0].hostname, std::string{ "valid-after-bad.test" }, "valid host matches");
}

void
malformed_replies_fail_instead_of_returning_no_record([[maybe_unused]] context& ctx)
{
  // Sub-12-byte UDP followed by zero-length TCP frame (0x00, 0x00).
  {
    const auto resp = run_udp_tcp_case(
      [](std::uint16_t) {
        return std::vector<std::uint8_t>{ 0x01, 0x02, 0x03 };
      },
      [](std::uint16_t) {
        return std::vector<std::uint8_t>{ 0x00, 0x00 };
      });
    assert_eq(
      resp.ec, couchbase::errc::network::protocol_error, "zero-length TCP returns protocol_error");
    assert_false(resp.rcode.has_value(), "zero-length TCP carries no RCODE");
    assert_eq(resp.outcome, dns_srv_outcome::error, "zero-length TCP sets error outcome");
    assert_true(resp.targets.empty(), "zero-length TCP yields no targets");
  }

  // Sub-12-byte TCP length prefix (length = 4) with no body bytes sent.
  {
    const auto resp = run_udp_tcp_case(
      [](std::uint16_t id) {
        dns_reply_spec tc{};
        tc.id = id;
        tc.truncated = true;
        return build_dns_reply(tc);
      },
      [](std::uint16_t) {
        return std::vector<std::uint8_t>{ 0x00, 0x04 };
      });
    assert_eq(
      resp.ec, couchbase::errc::network::protocol_error, "sub-12-byte TCP returns protocol_error");
    assert_false(resp.rcode.has_value(), "sub-12-byte TCP carries no RCODE");
    assert_eq(resp.outcome, dns_srv_outcome::error, "sub-12-byte TCP sets error outcome");
    assert_true(resp.targets.empty(), "sub-12-byte TCP yields no targets");
  }

  // Truncated SRV answer (TC=0) over UDP and TCP.
  {
    const auto resp = run_udp_tcp_case(
      [](std::uint16_t id) {
        return build_truncated_answer_reply(id, /* truncated_flag */ false);
      },
      [](std::uint16_t id) {
        return frame_tcp_dns(build_truncated_answer_reply(id, /* truncated_flag */ false));
      });
    assert_eq(resp.ec,
              couchbase::errc::network::protocol_error,
              "truncated DNS answer returns protocol_error");
    assert_false(resp.rcode.has_value(), "truncated DNS answer carries no RCODE");
    assert_eq(resp.outcome, dns_srv_outcome::error, "truncated DNS answer sets error outcome");
    assert_true(resp.targets.empty(), "truncated DNS answer yields no targets");
  }

  // UDP-only sub-12-byte reply (no TCP listener).
  {
    const auto resp = run_udp_tcp_case(
      [](std::uint16_t) {
        return std::vector<std::uint8_t>{ 0xaa, 0xbb, 0xcc };
      },
      {});
    assert_true(static_cast<bool>(resp.ec), "UDP-only sub-12-byte reply fails with error code");
    assert_false(resp.rcode.has_value(), "UDP-only sub-12-byte reply carries no RCODE");
    assert_true(resp.outcome == dns_srv_outcome::error || resp.outcome == dns_srv_outcome::timeout,
                "UDP-only sub-12-byte reply reports error or timeout");
    assert_true(resp.targets.empty(), "UDP-only sub-12-byte reply yields no targets");
  }

  // Correlated UDP TC=1 with cut answer retries over TCP before udp_deadline_ (5s > 3s run window).
  {
    const auto resp = run_udp_tcp_case(
      [](std::uint16_t id) {
        return build_truncated_answer_reply(id, /* truncated_flag */ true);
      },
      [](std::uint16_t id) {
        dns_reply_spec ok{};
        ok.id = id;
        ok.answers.push_back(
          { "_couchbase._tcp.example.test", "tcp-after-tc.example.test", 11215 });
        return frame_tcp_dns(build_dns_reply(ok));
      },
      10s);
    assert_success(resp.ec, "correlated UDP TC=1 with cut answer falls back to TCP");
    assert_eq(resp.outcome, dns_srv_outcome::found, "TCP fallback sets found outcome");
    assert_eq(resp.targets.size(), std::size_t{ 1 }, "TCP fallback returns one target");
    assert_eq(resp.targets[0].hostname,
              std::string{ "tcp-after-tc.example.test" },
              "TCP fallback target hostname matches");
    assert_eq(resp.targets[0].port, std::uint16_t{ 11215 }, "TCP fallback target port matches");
  }
}

void
rfc2782_root_target_yields_no_targets([[maybe_unused]] context& ctx)
{
  auto make_root_reply = [](std::uint16_t id) {
    dns_reply_spec spec{};
    spec.id = id;
    spec.answers.push_back({ "_couchbase._tcp.example.test", ".", 0 });
    return build_dns_reply(spec);
  };

  // UDP target "." (RDLENGTH=7, root label 0x00).
  {
    const auto got = run_udp_packets_case([&](std::uint16_t id) {
      return std::vector<std::vector<std::uint8_t>>{ make_root_reply(id) };
    });
    assert_success(got.ec, "UDP root-target reply succeeds");
    assert_true(got.rcode.has_value() && *got.rcode == response_code::no_error,
                "UDP root-target reply carries NOERROR");
    assert_eq(got.outcome, dns_srv_outcome::no_record, "UDP root-target reply sets no_record");
    assert_true(got.targets.empty(), "UDP root-target reply yields zero targets");
  }

  // TCP target "." after UDP TC=1.
  {
    const auto got = run_udp_tcp_case(
      [](std::uint16_t id) {
        dns_reply_spec tc{};
        tc.id = id;
        tc.truncated = true;
        return build_dns_reply(tc);
      },
      [&](std::uint16_t id) {
        return frame_tcp_dns(make_root_reply(id));
      },
      1s);
    assert_success(got.ec, "TCP root-target reply succeeds");
    assert_true(got.rcode.has_value() && *got.rcode == response_code::no_error,
                "TCP root-target reply carries NOERROR");
    assert_eq(got.outcome, dns_srv_outcome::no_record, "TCP root-target reply sets no_record");
    assert_true(got.targets.empty(), "TCP root-target reply yields zero targets");
  }

  // Mixed target "." and a real target: skip "." and keep the real target.
  {
    const auto got = run_udp_packets_case([](std::uint16_t id) {
      dns_reply_spec spec{};
      spec.id = id;
      spec.answers.push_back({ "_couchbase._tcp.example.test", ".", 0 });
      spec.answers.push_back({ "_couchbase._tcp.example.test", "node1.example.test", 11210 });
      return std::vector<std::vector<std::uint8_t>>{ build_dns_reply(spec) };
    });
    assert_success(got.ec, "mixed reply succeeds");
    assert_eq(got.outcome, dns_srv_outcome::found, "mixed reply sets found outcome");
    assert_eq(got.targets.size(), std::size_t{ 1 }, "only non-root target kept");
    assert_eq(got.targets[0].hostname, std::string{ "node1.example.test" }, "real host kept");
    assert_eq(got.targets[0].port, std::uint16_t{ 11210 }, "real port kept");
  }

  // dns_srv_tracker delivers an empty node list for target "." (never {"", "0"}).
  {
    asio::io_context io;
    asio::ip::udp::socket server(io, asio::ip::udp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto port = server.local_endpoint().port();

    std::array<std::uint8_t, 512> buf{};
    asio::ip::udp::endpoint peer{};
    server.async_receive_from(asio::buffer(buf), peer, [&](std::error_code ec, std::size_t n) {
      if (ec || n < 12) {
        return;
      }
      const auto pkt = make_root_reply(extract_query_id(buf.data(), n));
      std::error_code send_ec;
      server.send_to(asio::buffer(pkt), peer, 0, send_ec);
    });

    const dns_config cfg("127.0.0.1", port, scaled_budget(1s));
    auto tracker = std::make_shared<couchbase::core::impl::dns_srv_tracker>(
      io, "example.test", cfg, /* use_tls */ false);

    bool done = false;
    couchbase::core::origin::node_list resolved{};
    std::error_code resolved_ec{};
    tracker->get_srv_nodes([&](couchbase::core::origin::node_list nodes, std::error_code ec) {
      resolved = std::move(nodes);
      resolved_ec = ec;
      done = true;
      std::error_code ignore_ec;
      server.close(ignore_ec);
    });

    io.run_for(scaled_budget(3s));
    assert_true(done, "tracker lookup completed");
    assert_success(resolved_ec, "tracker root-target reply has no error");
    assert_true(resolved.empty(), "tracker delivers no seed nodes for target '.'");
  }
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(correlation_helpers_validate_questions_senders_and_replies) },
      { CASE(invalid_hostname_or_service_fails_with_invalid_argument) },
      { CASE(queries_carry_random_16_bit_transaction_ids) },
      { CASE(udp_ignores_unexpected_sender_and_accepts_subsequent_real_reply) },
      { CASE(udp_ignores_mismatched_id_question_and_owner_and_accepts_case_varied_real_reply) },
      { CASE(udp_mismatched_truncated_packet_does_not_trigger_tcp_fallback) },
      { CASE(udp_spoofed_burst_preserves_udp_deadline_and_falls_back_to_tcp) },
      { CASE(tcp_rejects_mismatched_id_question_and_owner_with_protocol_error) },
      { CASE(tracker_delivers_no_nodes_when_srv_replies_fail_correlation) },
      { CASE(udp_rearm_under_spoofed_burst_on_multithreaded_io_completes_once) },
      { CASE(udp_ignores_malformed_packets_and_accepts_real_reply) },
      { CASE(malformed_replies_fail_instead_of_returning_no_record) },
      { CASE(rfc2782_root_target_yields_no_targets) },
    },
  };
}

} // namespace couchbase::test
