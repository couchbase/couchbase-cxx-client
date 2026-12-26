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

#include "framework/context.hxx"
#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "utils/fake_kv_node.hxx"

#include "core/cluster.hxx"
#include "core/cluster_credentials.hxx"
#include "core/cluster_options.hxx"
#include "core/impl/dns_srv_tracker.hxx"
#include "core/io/dns_config.hxx"
#include "core/logger/logger.hxx"
#include "core/origin.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/error.hpp>
#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/address_v4.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ip/udp.hpp>
#include <asio/post.hpp>
#include <asio/read.hpp>
#include <asio/write.hpp>
#include <gsl/util>

#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <initializer_list>
#include <memory>
#include <mutex>
#include <random>
#include <stdexcept>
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

// Binds both sockets to the same loopback port by probing random ports in the dynamic range,
// avoiding contiguous OS-excluded port blocks on either protocol.
auto
bind_loopback_udp_tcp_pair(asio::ip::udp::socket& udp, asio::ip::tcp::acceptor& tcp)
  -> std::uint16_t
{
  constexpr int max_attempts = 128;
  constexpr std::uint32_t min_port = 49152;
  constexpr std::uint32_t max_port = 65535;
  thread_local std::mt19937 rng = [] {
    std::random_device rd;
    const auto now =
      static_cast<std::uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count());
    std::seed_seq seed{
      rd(),
      rd(),
      static_cast<std::uint32_t>(now),
      static_cast<std::uint32_t>(now >> 32U),
    };
    return std::mt19937{ seed };
  }();
  std::uniform_int_distribution<std::uint32_t> dist{ min_port, max_port };

  const auto loopback = asio::ip::address_v4::loopback();
  std::uint16_t last_port = 0;
  std::error_code last_ec{};
  int attempts = 0;

  for (int attempt = 1; attempt <= max_attempts; ++attempt) {
    attempts = attempt;
    const auto port = static_cast<std::uint16_t>(dist(rng));
    last_port = port;
    last_ec.clear();

    std::error_code ec;
    tcp.open(asio::ip::tcp::v4(), ec);
    if (!ec) {
      tcp.bind({ loopback, port }, ec);
    }
    if (!ec) {
      tcp.listen(asio::socket_base::max_listen_connections, ec);
    }
    if (!ec) {
      udp.open(asio::ip::udp::v4(), ec);
    }
    if (!ec) {
      udp.bind({ loopback, port }, ec);
    }
    if (!ec) {
      return port;
    }

    last_ec = ec;
    std::error_code ignored;
    udp.close(ignored);
    tcp.close(ignored);

    if (ec != asio::error::address_in_use && ec != asio::error::access_denied &&
        ec != std::errc::address_in_use && ec != std::errc::permission_denied) {
      break;
    }
  }

  throw std::runtime_error("no free loopback UDP/TCP port for fake_nameserver after " +
                           std::to_string(attempts) +
                           " attempts (last port=" + std::to_string(last_port) +
                           ", error=" + std::to_string(last_ec.value()) + " [" +
                           last_ec.category().name() + "]: " + last_ec.message() + ")");
}

// A DNS server on loopback, reachable over UDP and TCP on one port number. In silent mode it reads
// queries and never answers; the TCP side accepts and holds the connection, so a lookup runs into
// its deadline instead of a refused connection.
class fake_nameserver
{
public:
  enum class mode : std::uint8_t {
    silent,
    nxdomain,
    no_answer,
    servfail,
    servfail_with_record,
    notauth,
    hang_up,
    found,
  };

  fake_nameserver()
  {
    port_ = bind_loopback_udp_tcp_pair(udp_, tcp_);
    receive();
    accept();
    thread_ = std::thread([this] {
      io_.run();
    });
  }

  ~fake_nameserver()
  {
    asio::post(io_, [this] {
      std::error_code ignored;
      udp_.close(ignored);
      tcp_.close(ignored);
      // A pending read holds its socket too, so clearing the list closes nothing.
      for (const auto& socket : held_) {
        socket->close(ignored);
      }
      held_.clear();
    });
    thread_.join();
  }

  fake_nameserver(const fake_nameserver&) = delete;
  fake_nameserver(fake_nameserver&&) = delete;
  auto operator=(const fake_nameserver&) -> fake_nameserver& = delete;
  auto operator=(fake_nameserver&&) -> fake_nameserver& = delete;

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  void answer(mode m, std::string target = {}, std::uint16_t target_port = 0)
  {
    const std::scoped_lock lock(mutex_);
    mode_ = m;
    next_mode_ = m;
    target_ = std::move(target);
    target_port_ = target_port;
  }

  // Answers the next query with `m`, and the ones after it as answer() says.
  void answer_next(mode m)
  {
    const std::scoped_lock lock(mutex_);
    next_mode_ = m;
  }

  // Answers every UDP query with a truncated reply, so the client repeats it over TCP. The mode
  // then applies to the TCP query; hang_up closes the connection instead of answering.
  void truncate_udp()
  {
    const std::scoped_lock lock(mutex_);
    truncate_udp_ = true;
  }

private:
  static void put_name(std::vector<std::uint8_t>& out, std::string_view name)
  {
    std::size_t pos = 0;
    while (pos < name.size()) {
      auto dot = name.find('.', pos);
      if (dot == std::string_view::npos) {
        dot = name.size();
      }
      out.push_back(static_cast<std::uint8_t>(dot - pos));
      for (auto i = pos; i < dot; ++i) {
        out.push_back(static_cast<std::uint8_t>(name[i]));
      }
      pos = dot + 1;
    }
    out.push_back(0);
  }

  void receive()
  {
    udp_.async_receive_from(
      asio::buffer(buffer_), sender_, [this](std::error_code ec, std::size_t length) {
        if (ec) {
          return;
        }
        if (length >= 12) {
          const std::vector<std::uint8_t> query(buffer_.begin(),
                                                buffer_.begin() + static_cast<long>(length));
          if (const auto resp = udp_reply(query); !resp.empty()) {
            std::error_code ignored;
            udp_.send_to(asio::buffer(resp), sender_, 0, ignored);
          }
        }
        receive();
      });
  }

  auto udp_reply(const std::vector<std::uint8_t>& query) -> std::vector<std::uint8_t>
  {
    {
      const std::scoped_lock lock(mutex_);
      if (truncate_udp_) {
        auto resp = query;
        resp[2] = 0x83; // QR, TC, RD
        resp[3] = 0x80;
        return resp;
      }
    }
    return reply(query);
  }

  // The reply to `query`; empty in the modes that send none.
  auto reply(const std::vector<std::uint8_t>& query) -> std::vector<std::uint8_t>
  {
    mode m{};
    std::string target;
    std::uint16_t target_port{};
    {
      const std::scoped_lock lock(mutex_);
      m = std::exchange(next_mode_, mode_);
      hangs_up_ = m == mode::hang_up;
      target = target_;
      target_port = target_port_;
    }
    if (m == mode::silent || m == mode::hang_up) {
      return {};
    }
    // Header and question of the query, flags rewritten, no authority or additional records.
    auto resp = query;
    const bool with_record = m == mode::found || m == mode::servfail_with_record;
    std::uint8_t rcode = 0;
    if (m == mode::nxdomain) {
      rcode = 3;
    } else if (m == mode::servfail || m == mode::servfail_with_record) {
      rcode = 2;
    } else if (m == mode::notauth) {
      rcode = 9;
    }
    resp[2] = 0x81;
    resp[3] = static_cast<std::uint8_t>(0x80U | rcode);
    resp[6] = 0;
    resp[7] = with_record ? 1 : 0;
    resp[8] = resp[9] = resp[10] = resp[11] = 0;
    if (with_record) {
      std::vector<std::uint8_t> rdata{ 0,
                                       0,
                                       0,
                                       0,
                                       static_cast<std::uint8_t>(target_port >> 8U),
                                       static_cast<std::uint8_t>(target_port & 0xffU) };
      put_name(rdata, target);
      // Name pointer to the question, type SRV, class IN, TTL 60.
      const std::array<std::uint8_t, 10> fixed{ 0xc0, 0x0c, 0x00, 0x21, 0x00,
                                                0x01, 0x00, 0x00, 0x00, 0x3c };
      resp.insert(resp.end(), fixed.begin(), fixed.end());
      resp.push_back(static_cast<std::uint8_t>(rdata.size() >> 8U));
      resp.push_back(static_cast<std::uint8_t>(rdata.size() & 0xffU));
      resp.insert(resp.end(), rdata.begin(), rdata.end());
    }
    return resp;
  }

  // Answers one query on a TCP connection. Both directions carry a two-byte length first.
  void serve(const std::shared_ptr<asio::ip::tcp::socket>& socket)
  {
    const auto size = std::make_shared<std::array<std::uint8_t, 2>>();
    asio::async_read(
      *socket, asio::buffer(*size), [this, socket, size](std::error_code ec, std::size_t) {
        if (ec) {
          return;
        }
        const auto query = std::make_shared<std::vector<std::uint8_t>>(
          (static_cast<std::size_t>((*size)[0]) << 8U) | (*size)[1]);
        asio::async_read(
          *socket, asio::buffer(*query), [this, socket, query](std::error_code ec2, std::size_t) {
            if (ec2 || query->size() < 12) {
              return;
            }
            std::error_code ignored;
            auto resp = reply(*query);
            if (resp.empty()) {
              if (hangs_up_) {
                socket->close(ignored);
              }
              return;
            }
            const auto length = resp.size();
            resp.insert(resp.begin(),
                        { static_cast<std::uint8_t>(length >> 8U),
                          static_cast<std::uint8_t>(length & 0xffU) });
            asio::write(*socket, asio::buffer(resp), ignored);
          });
      });
  }

  void accept()
  {
    const auto socket = std::make_shared<asio::ip::tcp::socket>(io_);
    tcp_.async_accept(*socket, [this, socket](std::error_code ec) {
      if (ec) {
        return;
      }
      held_.push_back(socket);
      serve(socket);
      accept();
    });
  }

  asio::io_context io_{};
  asio::ip::udp::socket udp_{ io_ };
  asio::ip::tcp::acceptor tcp_{ io_ };
  std::uint16_t port_{};
  asio::ip::udp::endpoint sender_{};
  std::vector<std::uint8_t> buffer_ = std::vector<std::uint8_t>(512);
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> held_{};
  mutable std::mutex mutex_{};
  mode mode_{ mode::silent };
  mode next_mode_{ mode::silent };
  bool truncate_udp_{ false };
  bool hangs_up_{ false }; // the mode of the last query; the IO thread only
  std::string target_{};
  std::uint16_t target_port_{};
  std::thread thread_{};
};

auto
make_credentials() -> core::cluster_credentials
{
  core::cluster_credentials auth{};
  auth.username = "Administrator";
  auth.password = "password";
  auth.allowed_sasl_mechanisms = { "PLAIN" };
  return auth;
}

struct log_line {
  core::logger::level level;
  std::string text;
};

// Collects every line at INFO and above that mentions DNS.
class dns_log
{
public:
  dns_log()
  {
    core::logger::register_log_callback(
      [this](std::string_view message, core::logger::level level, core::logger::log_location) {
        if (level < core::logger::level::info || message.find("DNS") == std::string_view::npos) {
          return;
        }
        const std::scoped_lock lock(mutex_);
        lines_.push_back({ level, std::string{ message } });
      });
  }

  ~dns_log()
  {
    core::logger::unregister_log_callback();
  }

  dns_log(const dns_log&) = delete;
  dns_log(dns_log&&) = delete;
  auto operator=(const dns_log&) -> dns_log& = delete;
  auto operator=(dns_log&&) -> dns_log& = delete;

  [[nodiscard]] auto lines() const -> std::vector<log_line>
  {
    const std::scoped_lock lock(mutex_);
    return lines_;
  }

  // Returns once `count` lines have arrived, or after the budget; tests assert on the count.
  void wait_for(std::size_t count) const
  {
    const auto deadline = std::chrono::steady_clock::now() + scaled_budget(5s);
    while (lines().size() < count && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(5ms);
    }
  }

private:
  mutable std::mutex mutex_{};
  std::vector<log_line> lines_{};
};

// A dns_srv_tracker on its own IO thread, pointed at a fake nameserver.
class tracker_harness
{
public:
  tracker_harness(std::uint16_t nameserver_port, const std::string& hostname)
    : tracker_{ std::make_shared<core::impl::dns_srv_tracker>(
        io_,
        hostname,
        core::io::dns::dns_config{ "127.0.0.1", nameserver_port, scaled_budget(300ms) },
        /* use_tls */ false,
        /* refresh_cooldown */ 0ms) }
    , work_{ asio::make_work_guard(io_) }
    , thread_{ [this] {
      io_.run();
    } }
  {
  }

  ~tracker_harness()
  {
    work_.reset();
    thread_.join();
  }

  tracker_harness(const tracker_harness&) = delete;
  tracker_harness(tracker_harness&&) = delete;
  auto operator=(const tracker_harness&) -> tracker_harness& = delete;
  auto operator=(tracker_harness&&) -> tracker_harness& = delete;

  // The initial lookup; returns the seed nodes it found.
  auto lookup() -> core::origin::node_list
  {
    std::promise<core::origin::node_list> done;
    asio::post(io_, [this, &done] {
      tracker_->get_srv_nodes([&done](core::origin::node_list nodes, std::error_code) {
        done.set_value(std::move(nodes));
      });
    });
    return done.get_future().get();
  }

  // Installs `nodes` as the seed nodes, as the cluster does after a lookup or a rebootstrap.
  void install(const core::origin::node_list& nodes)
  {
    std::vector<std::string> addresses;
    for (const auto& [host, port] : nodes) {
      addresses.push_back(host + ":" + port);
    }
    tracker_->set_current_seeds(std::move(addresses));
  }

  // Returns once every handler posted before it has run.
  void drain()
  {
    std::promise<void> done;
    asio::post(io_, [&done] {
      done.set_value();
    });
    done.get_future().get();
  }

  // Starts a re-resolution: every known endpoint failing to bootstrap triggers one. The caller
  // waits for its line.
  void re_resolve()
  {
    tracker_->report_bootstrap_success({ "node.example.com:11210" });
    tracker_->report_bootstrap_error("node.example.com:11210", errc::common::unambiguous_timeout);
  }

private:
  asio::io_context io_{};
  std::shared_ptr<core::impl::dns_srv_tracker> tracker_;
  asio::executor_work_guard<asio::io_context::executor_type> work_;
  std::thread thread_;
};

auto
contains(const std::string& text, std::string_view needle) -> bool
{
  return text.find(needle) != std::string::npos;
}

auto
lower(std::string text) -> std::string
{
  std::transform(text.begin(), text.end(), text.begin(), [](unsigned char c) {
    return static_cast<char>(std::tolower(c));
  });
  return text;
}

// A port on loopback whose TCP connections are refused: the TCP socket is bound and never listens.
class refusing_port
{
public:
  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return socket_.local_endpoint().port();
  }

private:
  asio::io_context io_{};
  asio::ip::tcp::socket socket_{ io_, { asio::ip::make_address("127.0.0.1"), 0 } };
};

// One lookup against a nameserver answering with `m`; returns the lines it logged.
auto
initial_lookup(const std::string& hostname,
               fake_nameserver::mode m,
               const std::string& target = "node1.example.com") -> std::vector<log_line>
{
  fake_nameserver dns;
  dns.answer(m, target, 11207);
  const dns_log log;
  {
    tracker_harness harness{ dns.port(), hostname };
    harness.lookup();
  }
  return log.lines();
}

// An initial lookup answering `first`, then a re-resolution answering `second`; returns the lines.
auto
lookup_then_re_resolve(const std::string& hostname,
                       fake_nameserver::mode first,
                       fake_nameserver::mode second,
                       const std::string& second_target = "node1.example.com")
  -> std::vector<log_line>
{
  fake_nameserver dns;
  dns.answer(first, "node1.example.com", 11207);
  const dns_log log;
  tracker_harness harness{ dns.port(), hostname };
  harness.install(harness.lookup());
  log.wait_for(1);
  dns.answer(second, second_target, 11207);
  harness.re_resolve();
  log.wait_for(2);
  return log.lines();
}

void
a_lookup_with_no_answer_is_no_record_and_a_servfail_is_an_error([[maybe_unused]] context& ctx)
{
  for (const auto m : { fake_nameserver::mode::nxdomain, fake_nameserver::mode::no_answer }) {
    const auto lines = initial_lookup("db.example.com", m);
    assert_eq(lines.size(), std::size_t{ 1 }, "one line per lookup");
    assert_true(lines[0].level == core::logger::level::info, "no evidence is INFO");
    assert_true(contains(lines[0].text, "NO_RECORD"), "NXDOMAIN and an empty answer are NO_RECORD");
    assert_true(
      contains(lines[0].text, m == fake_nameserver::mode::nxdomain ? "NXDOMAIN" : "no SRV records"),
      "the RCODE is named");
    assert_true(contains(lines[0].text, "_couchbase._tcp.db.example.com"), "the record name");
    assert_true(contains(lines[0].text, "), so treating it as a regular hostname"),
                "what the SDK does next");
    assert_false(contains(lines[0].text, "so so"), "one connective");
  }

  const auto lines = initial_lookup("db.example.com", fake_nameserver::mode::servfail);
  assert_eq(lines.size(), std::size_t{ 1 }, "one line for SERVFAIL");
  assert_true(lines[0].level == core::logger::level::info, "no evidence is INFO");
  assert_true(contains(lines[0].text, "SERVFAIL"), "the RCODE is named");
  assert_false(contains(lines[0].text, "NO_RECORD"), "SERVFAIL is not NO_RECORD");

  const auto capella =
    initial_lookup("cb.abc123.cloud.couchbase.com", fake_nameserver::mode::servfail);
  assert_true(contains(capella.at(0).text, "ERROR (SERVFAIL)"), "SERVFAIL is ERROR at WARN");
}

// Regression: the records of a reply with an error RCODE were used as seed nodes and logged as
// found.
void
records_in_a_servfail_reply_are_not_used([[maybe_unused]] context& ctx)
{
  for (const bool over_tcp : { false, true }) {
    fake_nameserver dns;
    if (over_tcp) {
      dns.truncate_udp();
    }
    dns.answer(fake_nameserver::mode::servfail_with_record, "node1.example.com", 11207);
    const dns_log log;
    {
      tracker_harness harness{ dns.port(), "db.example.com" };
      assert_true(harness.lookup().empty(), "the hostname stays the seed node");
    }
    const auto lines = log.lines();
    assert_eq(lines.size(), std::size_t{ 1 }, "one line per lookup");
    assert_true(contains(lines[0].text, "SERVFAIL"), "the RCODE is named: " + lines[0].text);
    assert_false(contains(lines[0].text, "found"), "not FOUND: " + lines[0].text);
  }
}

void
a_truncated_reply_is_answered_over_tcp([[maybe_unused]] context& ctx)
{
  fake_nameserver dns;
  dns.truncate_udp();
  dns.answer(fake_nameserver::mode::found, "node1.example.com", 11207);
  const dns_log log;
  {
    tracker_harness harness{ dns.port(), "db.example.com" };
    assert_eq(harness.lookup().size(), std::size_t{ 1 }, "the record from the TCP reply");
  }
  assert_true(contains(log.lines().at(0).text, "found 1 record in"), "FOUND over TCP");
}

void
an_rcode_without_a_name_is_logged_by_its_number([[maybe_unused]] context& ctx)
{
  const auto lines = initial_lookup("db.example.com", fake_nameserver::mode::notauth);
  assert_true(contains(lines.at(0).text, "RCODE 9"), "the number: " + lines[0].text);
}

void
the_whole_record_name_is_one_system_data_value([[maybe_unused]] context& ctx)
{
  const auto restore = gsl::finally([previous = core::logger::is_log_redaction_enabled()] {
    core::logger::set_log_redaction(previous);
  });
  core::logger::set_log_redaction(true);
  const auto lines = initial_lookup("db.example.com", fake_nameserver::mode::nxdomain);
  assert_true(contains(lines.at(0).text, "(<sd>_couchbase._tcp.db.example.com</sd>,"),
              "the record name inside one tag: " + lines[0].text);
}

void
a_lookup_that_times_out_is_a_timeout([[maybe_unused]] context& ctx)
{
  const auto lines = initial_lookup("db.example.com", fake_nameserver::mode::silent);
  assert_eq(lines.size(), std::size_t{ 1 }, "one line for a timeout");
  assert_true(lines[0].level == core::logger::level::info, "no evidence is INFO");
  assert_true(contains(lines[0].text, "TIMEOUT"), "the outcome");
}

void
a_lookup_without_evidence_logs_at_info([[maybe_unused]] context& ctx)
{
  for (const auto m : { fake_nameserver::mode::nxdomain,
                        fake_nameserver::mode::no_answer,
                        fake_nameserver::mode::servfail,
                        fake_nameserver::mode::silent }) {
    const auto lines = initial_lookup("db.example.com", m);
    assert_eq(lines.size(), std::size_t{ 1 }, "one line per lookup");
    assert_true(lines[0].level == core::logger::level::info, "INFO without evidence");
  }
  // A re-resolution is evidence only after a lookup found records.
  const auto lines = lookup_then_re_resolve(
    "db.example.com", fake_nameserver::mode::nxdomain, fake_nameserver::mode::servfail);
  assert_eq(lines.size(), std::size_t{ 2 }, "a line for each lookup");
  assert_true(lines[1].level == core::logger::level::info, "no earlier FOUND is INFO");
  assert_true(contains(lines[1].text, "re-resolution"), "marked as a re-resolution");
}

void
a_re_resolution_ending_in_no_record_says_so_at_info([[maybe_unused]] context& ctx)
{
  for (const auto m : { fake_nameserver::mode::nxdomain, fake_nameserver::mode::no_answer }) {
    const auto lines = lookup_then_re_resolve("db.example.com", fake_nameserver::mode::nxdomain, m);
    assert_eq(lines.size(), std::size_t{ 2 }, "a line for each lookup");
    assert_true(lines[1].level == core::logger::level::info, "no earlier FOUND is INFO");
    assert_true(contains(lines[1].text, "NO_RECORD"), "the outcome");
    assert_true(contains(lines[1].text, "re-resolution"), "marked as a re-resolution");
    assert_true(contains(lines[1].text, "keeping the current seed nodes"), "what happens next");
    assert_false(contains(lines[0].text, "re-resolution"), "the initial lookup is not marked");
  }
}

void
a_capella_hostname_logs_at_warn([[maybe_unused]] context& ctx)
{
  for (const auto m : { fake_nameserver::mode::nxdomain,
                        fake_nameserver::mode::servfail,
                        fake_nameserver::mode::silent }) {
    const auto lines = initial_lookup("cb.abc123.CLOUD.couchbase.com", m);
    assert_eq(lines.size(), std::size_t{ 1 }, "one line per lookup");
    assert_true(lines[0].level == core::logger::level::warn, "a Capella hostname is evidence");
    assert_true(contains(lines[0].text, "Capella hostname"), "the evidence is named");
    assert_true(contains(lines[0].text, ", so treating it as a regular hostname"),
                "what the SDK does next");
    assert_false(contains(lines[0].text, "so so"), "one connective");
  }
  const auto rooted =
    initial_lookup("cb.abc123.cloud.couchbase.com.", fake_nameserver::mode::nxdomain);
  assert_true(rooted.at(0).level == core::logger::level::warn, "a trailing root dot is ignored");
}

void
a_given_record_name_logs_at_warn([[maybe_unused]] context& ctx)
{
  const auto lines =
    initial_lookup("_couchbases._tcp.cb.example.com", fake_nameserver::mode::nxdomain);
  assert_eq(lines.size(), std::size_t{ 1 }, "one line per lookup");
  assert_true(lines[0].level == core::logger::level::warn, "a record name is evidence");
  assert_true(contains(lines[0].text, "DNS SRV record name"), "the evidence is named");

  const auto upper =
    initial_lookup("_COUCHBASES._TCP.cb.example.com", fake_nameserver::mode::nxdomain);
  assert_true(upper.at(0).level == core::logger::level::warn, "DNS names ignore case");

  const auto plain =
    initial_lookup("_couchbase._tcpx.cb.example.com", fake_nameserver::mode::nxdomain);
  assert_true(plain.at(0).level == core::logger::level::info, "only the exact prefix counts");
}

void
the_connection_string_parser_accepts_a_record_name_as_a_hostname([[maybe_unused]] context& ctx)
{
  const auto connstr =
    core::utils::parse_connection_string("couchbase://_couchbases._tcp.cb.example.com");
  assert_true(!connstr.error.has_value(), "parsed");
  assert_eq(connstr.bootstrap_nodes.size(), std::size_t{ 1 }, "one node");
  assert_eq(connstr.bootstrap_nodes[0].address,
            std::string{ "_couchbases._tcp.cb.example.com" },
            "the record name is the hostname");
  assert_true(connstr.options.enable_dns_srv, "DNS SRV stays enabled");
}

void
a_re_resolution_after_found_logs_at_warn([[maybe_unused]] context& ctx)
{
  for (const auto m : { fake_nameserver::mode::nxdomain,
                        fake_nameserver::mode::servfail,
                        fake_nameserver::mode::silent }) {
    const auto lines = lookup_then_re_resolve("cb.example.com", fake_nameserver::mode::found, m);
    assert_eq(lines.size(), std::size_t{ 2 }, "a line for each lookup");
    assert_true(lines[0].level == core::logger::level::info, "FOUND is INFO");
    assert_true(lines[1].level == core::logger::level::warn, "a re-resolution after FOUND is WARN");
    assert_true(contains(lines[1].text, "earlier lookup found records"), "the evidence is named");
    assert_true(contains(lines[1].text, "keeping the current seed nodes"),
                "what the SDK does next");
  }
}

void
found_logs_at_info_with_evidence_and_compares_a_re_resolution_with_the_seeds(
  [[maybe_unused]] context& ctx)
{
  const auto capella =
    initial_lookup("cb.abc123.cloud.couchbase.com", fake_nameserver::mode::found);
  assert_eq(capella.size(), std::size_t{ 1 }, "one line per lookup");
  assert_true(capella[0].level == core::logger::level::info, "FOUND is always INFO");
  assert_true(contains(capella[0].text, "found 1 record in"), "the count and the duration");
  assert_true(contains(capella[0].text, "node1.example.com:11207"), "the target and its port");

  const auto same = lookup_then_re_resolve(
    "cb.example.com", fake_nameserver::mode::found, fake_nameserver::mode::found);
  assert_true(same.at(1).level == core::logger::level::info, "FOUND is INFO");
  assert_true(contains(same[1].text, "match the current seed nodes"), "same targets");

  const auto upper = lookup_then_re_resolve("cb.example.com",
                                            fake_nameserver::mode::found,
                                            fake_nameserver::mode::found,
                                            "NODE1.Example.COM");
  assert_true(contains(upper.at(1).text, "match the current seed nodes"), "case is ignored");

  {
    fake_nameserver dns;
    dns.answer(fake_nameserver::mode::found, "node1.example.com", 11207);
    const dns_log log;
    tracker_harness harness{ dns.port(), "cb.example.com" };
    harness.install({ { "node1.example.com", "11207" }, { "node1.example.com", "11207" } });
    harness.re_resolve();
    log.wait_for(1);
    assert_true(contains(log.lines().at(0).text, "match the current seed nodes"),
                "duplicates are ignored");
  }

  const auto changed = lookup_then_re_resolve("cb.example.com",
                                              fake_nameserver::mode::found,
                                              fake_nameserver::mode::found,
                                              "node2.example.com");
  assert_true(contains(changed.at(1).text, "differ from the current seed nodes"), "new targets");
}

// Regression: a re-resolution compared its answer with the previous answer, not with the seed
// nodes the cluster installed, so a repeated answer that was never installed read as a match.
void
a_re_resolution_compares_with_the_installed_seeds([[maybe_unused]] context& ctx)
{
  fake_nameserver dns;
  dns.answer(fake_nameserver::mode::found, "node1.example.com", 11207);
  const dns_log log;
  tracker_harness harness{ dns.port(), "cb.example.com" };
  harness.install(harness.lookup());
  log.wait_for(1);
  dns.answer(fake_nameserver::mode::found, "node2.example.com", 11207);
  harness.re_resolve();
  log.wait_for(2);
  harness.drain();
  harness.re_resolve();
  log.wait_for(3);

  const auto lines = log.lines();
  assert_eq(lines.size(), std::size_t{ 3 }, "a line for each lookup");
  assert_true(contains(lines[1].text, "differ from the current seed nodes"), "first re-resolution");
  assert_true(contains(lines[2].text, "differ from the current seed nodes"),
              "second re-resolution, with node2 never installed");
}

void
the_info_text_avoids_words_that_suggest_a_fault([[maybe_unused]] context& ctx)
{
  std::vector<log_line> lines;
  for (const auto m : { fake_nameserver::mode::nxdomain,
                        fake_nameserver::mode::no_answer,
                        fake_nameserver::mode::servfail,
                        fake_nameserver::mode::silent,
                        fake_nameserver::mode::found }) {
    for (auto& line : initial_lookup("db.example.com", m)) {
      lines.push_back(std::move(line));
    }
  }
  {
    // A nameserver that closes the TCP connection: a transport failure.
    fake_nameserver nameserver;
    nameserver.truncate_udp();
    nameserver.answer(fake_nameserver::mode::hang_up);
    const dns_log log;
    {
      tracker_harness harness{ nameserver.port(), "db.example.com" };
      harness.lookup();
    }
    for (auto& line : log.lines()) {
      assert_false(contains(line.text, "TIMEOUT"),
                   "a transport failure, not a timeout: " + line.text);
      lines.push_back(std::move(line));
    }
  }
  assert_eq(lines.size(), std::size_t{ 6 }, "a line per outcome and one for a transport failure");
  for (const auto& line : lines) {
    assert_true(line.level == core::logger::level::info, "INFO");
    for (const std::string_view word : { "failed", "error", "exception" }) {
      assert_false(contains(lower(line.text), word), "fault wording in an INFO line: " + line.text);
    }
  }
}

// Regression: a lookup that timed out closed the cluster and failed the open, while the log said
// the hostname was used instead.
void
a_timed_out_lookup_continues_with_the_hostname_as_the_seed_node([[maybe_unused]] context& ctx)
{
  fake_nameserver dns;
  dns.answer(fake_nameserver::mode::silent);
  const utils::fake_kv_node node;
  const auto kv_port = node.port();

  asio::io_context io{};
  const core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });

  core::cluster_options options{};
  options.enable_tls = false;
  options.dns_config = core::io::dns::dns_config{ "127.0.0.1", dns.port(), scaled_budget(300ms) };
  options.bootstrap_timeout = scaled_budget(10s);
  options.connect_timeout = scaled_budget(5s);
  options.key_value_timeout = scaled_budget(5s);

  std::promise<std::error_code> opened;
  cluster.open(core::origin{ make_credentials(), "127.0.0.1", kv_port, options },
               [&](std::error_code ec) {
                 opened.set_value(ec);
               });
  const auto ec = opened.get_future().get();

  std::promise<void> closed;
  cluster.close([&]() {
    closed.set_value();
  });
  closed.get_future().get();
  io_thread.join();

  assert_success(ec, "open after a DNS SRV lookup that timed out");
}

// Regression: a first lookup without records left the seed nodes of the comparison empty, so a
// re-resolution that returned the seed node itself read as a difference.
void
a_re_resolution_during_the_open_compares_with_the_given_hostname([[maybe_unused]] context& ctx)
{
  const refusing_port kv;
  fake_nameserver dns;
  dns.answer(fake_nameserver::mode::found, "127.0.0.1", kv.port());
  dns.answer_next(fake_nameserver::mode::nxdomain);
  const dns_log log;

  asio::io_context io{};
  const core::cluster cluster{ io };
  std::thread io_thread([&io]() {
    io.run();
  });

  core::cluster_options options{};
  options.enable_tls = false;
  options.dns_config = core::io::dns::dns_config{ "127.0.0.1", dns.port(), scaled_budget(2s) };
  options.bootstrap_timeout = scaled_budget(10s);
  options.connect_timeout = scaled_budget(5s);
  cluster.open(core::origin{ make_credentials(), "127.0.0.1", kv.port(), options },
               [](std::error_code) {
               });
  log.wait_for(2);
  std::promise<void> closed;
  cluster.close([&]() {
    closed.set_value();
  });
  closed.get_future().get();
  io_thread.join();

  const auto lines = log.lines();
  assert_true(lines.size() >= 2, "the lookup and a re-resolution are logged");
  assert_true(contains(lines[0].text, "NO_RECORD"), "the first lookup: " + lines[0].text);
  assert_true(contains(lines[1].text, "match the current seed nodes"),
              "the answer is the seed node: " + lines[1].text);
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_timed_out_lookup_continues_with_the_hostname_as_the_seed_node) },
      { CASE(a_lookup_with_no_answer_is_no_record_and_a_servfail_is_an_error) },
      { CASE(records_in_a_servfail_reply_are_not_used) },
      { CASE(a_truncated_reply_is_answered_over_tcp) },
      { CASE(an_rcode_without_a_name_is_logged_by_its_number) },
      { CASE(the_whole_record_name_is_one_system_data_value) },
      { CASE(a_re_resolution_during_the_open_compares_with_the_given_hostname) },
      { CASE(a_lookup_that_times_out_is_a_timeout) },
      { CASE(a_lookup_without_evidence_logs_at_info) },
      { CASE(a_re_resolution_ending_in_no_record_says_so_at_info) },
      { CASE(a_capella_hostname_logs_at_warn) },
      { CASE(a_given_record_name_logs_at_warn) },
      { CASE(the_connection_string_parser_accepts_a_record_name_as_a_hostname) },
      { CASE(a_re_resolution_after_found_logs_at_warn) },
      { CASE(found_logs_at_info_with_evidence_and_compares_a_re_resolution_with_the_seeds) },
      { CASE(a_re_resolution_compares_with_the_installed_seeds) },
      { CASE(the_info_text_avoids_words_that_suggest_a_fault) },
    },
  };
}

} // namespace couchbase::test
