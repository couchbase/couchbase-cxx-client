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
#include "core/io/dns_config.hxx"
#include "core/logger/logger.hxx"
#include "core/origin.hxx"

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ip/udp.hpp>
#include <asio/post.hpp>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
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
    found,
  };

  fake_nameserver()
  {
    // The TCP port is taken after the UDP one, so a collision is possible, if rare.
    for (int attempt = 0; attempt < 20 && !tcp_.is_open(); ++attempt) {
      auto udp = std::make_unique<asio::ip::udp::socket>(
        io_, asio::ip::udp::endpoint{ asio::ip::make_address("127.0.0.1"), 0 });
      std::error_code ec;
      tcp_.open(asio::ip::tcp::v4(), ec);
      tcp_.bind({ asio::ip::make_address("127.0.0.1"), udp->local_endpoint().port() }, ec);
      if (ec) {
        tcp_.close(ec);
        continue;
      }
      tcp_.listen(asio::socket_base::max_listen_connections, ec);
      udp_ = std::move(udp);
    }
    if (!tcp_.is_open()) {
      throw std::runtime_error("no free port for the fake nameserver");
    }
    port_ = udp_->local_endpoint().port();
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
      udp_->close(ignored);
      tcp_.close(ignored);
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
    target_ = std::move(target);
    target_port_ = target_port;
  }

  // The name in the most recent question, as dotted labels.
  [[nodiscard]] auto last_question() const -> std::string
  {
    const std::scoped_lock lock(mutex_);
    return last_question_;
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

  static auto question_name(const std::vector<std::uint8_t>& packet, std::size_t length)
    -> std::string
  {
    std::string name;
    std::size_t pos = 12;
    while (pos < length && packet[pos] != 0) {
      const std::size_t label = packet[pos++];
      if (!name.empty()) {
        name += '.';
      }
      name.append(reinterpret_cast<const char*>(packet.data()) + pos, label);
      pos += label;
    }
    return name;
  }

  void receive()
  {
    udp_->async_receive_from(
      asio::buffer(buffer_), sender_, [this](std::error_code ec, std::size_t length) {
        if (ec) {
          return;
        }
        if (length >= 12) {
          reply(length);
        }
        receive();
      });
  }

  void reply(std::size_t length)
  {
    mode m{};
    std::string target;
    std::uint16_t target_port{};
    {
      const std::scoped_lock lock(mutex_);
      m = mode_;
      target = target_;
      target_port = target_port_;
      last_question_ = question_name(buffer_, length);
    }
    if (m == mode::silent) {
      return;
    }
    // Header and question of the query, flags rewritten, no authority or additional records.
    std::vector<std::uint8_t> resp(buffer_.begin(), buffer_.begin() + static_cast<long>(length));
    std::uint8_t rcode = 0;
    if (m == mode::nxdomain) {
      rcode = 3;
    } else if (m == mode::servfail) {
      rcode = 2;
    }
    resp[2] = 0x81;
    resp[3] = static_cast<std::uint8_t>(0x80U | rcode);
    resp[6] = 0;
    resp[7] = m == mode::found ? 1 : 0;
    resp[8] = resp[9] = resp[10] = resp[11] = 0;
    if (m == mode::found) {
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
    std::error_code ignored;
    udp_->send_to(asio::buffer(resp), sender_, 0, ignored);
  }

  void accept()
  {
    auto socket = std::make_shared<asio::ip::tcp::socket>(io_);
    tcp_.async_accept(*socket, [this, socket](std::error_code ec) {
      if (ec) {
        return;
      }
      held_.push_back(socket);
      accept();
    });
  }

  asio::io_context io_{};
  std::unique_ptr<asio::ip::udp::socket> udp_{};
  asio::ip::tcp::acceptor tcp_{ io_ };
  std::uint16_t port_{};
  asio::ip::udp::endpoint sender_{};
  std::vector<std::uint8_t> buffer_ = std::vector<std::uint8_t>(512);
  std::vector<std::shared_ptr<asio::ip::tcp::socket>> held_{};
  mutable std::mutex mutex_{};
  mode mode_{ mode::silent };
  std::string target_{};
  std::uint16_t target_port_{};
  std::string last_question_{};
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

// Regression: a lookup that timed out closed the cluster and failed the open, while the log said
// the hostname was used instead.
void
a_timed_out_lookup_continues_with_the_hostname_as_the_seed_node([[maybe_unused]] context& ctx)
{
  fake_nameserver dns;
  dns.answer(fake_nameserver::mode::silent);
  utils::fake_kv_node node;
  const auto kv_port = static_cast<std::uint16_t>(std::stoi(node.address().substr(10)));

  asio::io_context io{};
  core::cluster cluster{ io };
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
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(a_timed_out_lookup_continues_with_the_hostname_as_the_seed_node) },
    },
  };
}

} // namespace couchbase::test
