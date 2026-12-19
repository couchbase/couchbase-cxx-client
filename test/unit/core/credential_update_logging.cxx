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

#include "core/cluster.hxx"
#include "core/cluster_credentials.hxx"
#include "core/origin.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/error_codes.hxx>
#include <couchbase/logger.hxx>

#include <asio/io_context.hpp>
#include <asio/ip/address.hpp>
#include <asio/ip/tcp.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>
#include <mutex>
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

constexpr std::string_view capella_clamp_warning{
  "TLS certificate verification cannot be disabled when connecting to Couchbase Capella"
};

// Static self-signed test certificate (CN=correct.example, valid 2000-2099).
// configure_tls_context() reads client credentials from PEM files on disk, so temp_cert_dir writes
// this fixture to a temp directory and deletes it after the test. It never authenticates any real
// host or service and carries no security risk or credential leak.
constexpr std::string_view fixture_cert_pem{ R"(-----BEGIN CERTIFICATE-----
MIIDMzCCAhugAwIBAgIULstz/HoRnjCkbtarc8M1y1COtUwwDQYJKoZIhvcNAQEL
BQAwGjEYMBYGA1UEAwwPY29ycmVjdC5leGFtcGxlMCAXDTAwMDEwMTAwMDAwMFoY
DzIwOTkxMjMxMjM1OTU5WjAaMRgwFgYDVQQDDA9jb3JyZWN0LmV4YW1wbGUwggEi
MA0GCSqGSIb3DQEBAQUAA4IBDwAwggEKAoIBAQDjVLUmfrjLbEiWOR9p4WrGmjdo
cXLYy01I1Dkcw50pPEtg2lTlgZ2ctB9mlHdborFOQwdSP8KRA5TZCHc793IcICrS
sG2OESAsbVwYWpJH5vB+bGJqvM3xAOBjsEH1UkIv1+yDjnZ54XOQv/6C2YQHj7xS
Kd7xCuNmoUfyli8MI/gocOtnWoCW1vwaUs2BYO3cvbuNmvWjadYWFn++1gQKek5X
+z920+sM7mP1/3rZAyooFhdVhFkzJBfy176kRS6/9XUF5iHWEi42nZ7XnUubKwFn
NI0fgvdXtkMfans1pTOyN/Zzq6Lf2MgrFOt7rq/KCCwaSqht1949W0kgqccZAgMB
AAGjbzBtMB0GA1UdDgQWBBRXenifLMKCVfYbArW04sssiF3q2zAfBgNVHSMEGDAW
gBRXenifLMKCVfYbArW04sssiF3q2zAaBgNVHREEEzARgg9jb3JyZWN0LmV4YW1w
bGUwDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOCAQEAfr/eT84yqwPD
Xa7IthMFUkqmUBVOqjOMaNvgUVS33DEHsseke8HJkT9nKMcmxzEHXiqeRxwjVDcV
TDnEOC5MQs9eOwATU4ZNyAYsCxwf1jgqiyX3kKqjVriB5B1JdfWcxfTldpEkcsNM
Z5bm5K2QndhCidFK4/zAZF3p4FxlY6J2G22QI3WDER3sA6lt/IiUYM/N3wb8rlG8
b1PzHPsHE437O5L5RuZt51DXxEcIUrv8oTIg/4kkzbD7sQVN59myt4n+ef2+5MDs
RhdSXCpuXr04sNbyw//wxf53l4/qTj2lJ4EQZqDPckxKhtIyM2C2z6ju+M6DXknn
omL1F449Qw==
-----END CERTIFICATE-----
)" };

// Static test private key paired only with fixture_cert_pem above (CN=correct.example).
// use_private_key_file() needs a matching key file for offline update_credentials() tests. It
// belongs to no real service or account and carries no security risk or secret leak.
constexpr std::string_view fixture_key_pem{ R"(-----BEGIN PRIVATE KEY-----
MIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQDjVLUmfrjLbEiW
OR9p4WrGmjdocXLYy01I1Dkcw50pPEtg2lTlgZ2ctB9mlHdborFOQwdSP8KRA5TZ
CHc793IcICrSsG2OESAsbVwYWpJH5vB+bGJqvM3xAOBjsEH1UkIv1+yDjnZ54XOQ
v/6C2YQHj7xSKd7xCuNmoUfyli8MI/gocOtnWoCW1vwaUs2BYO3cvbuNmvWjadYW
Fn++1gQKek5X+z920+sM7mP1/3rZAyooFhdVhFkzJBfy176kRS6/9XUF5iHWEi42
nZ7XnUubKwFnNI0fgvdXtkMfans1pTOyN/Zzq6Lf2MgrFOt7rq/KCCwaSqht1949
W0kgqccZAgMBAAECggEALqys790rVGrkYWGTk1HqsiGmOC242o2tTcNzAXahTT7Z
rCZPsXqCEZNC8jUP55LZDBxDg83fBRai6EeucXO97EvndvAt4jIedLi0ZLSt3ZDr
Nk3LDCa9MtsO9zDQbg3IVJnk7+LfbOlO6LyexR9jVgkbLZR2t29YnrEE/Gf8+2UB
EhVSHxzVzhi7ajx/Fv3xkLavnrgxSarTcSl4Hp9YVI6LS0GAxnUbT9qsEQRoCVFk
j6NkEoQdUn820WCAO9bxIvEgO9mGfnr7ylNaKi71opUGBXFhnnyqpwVceWd1kaWD
qBemnLN5vCTMIlpu3S33zNOKVedAVIa/kafkaoUnPQKBgQD6+X/1ApargGDYBHxI
08+gfhJqDjrMn0gfNbKngAHzH+/VfljWDPm9e9WLSDea0t8+piGmwP4iBHwy/nIQ
vbKqjlR99Gj24Pkvmq0FZ1ou9FjtZGXV7aNMG6kshbKPegP1EII5bwHYZMJiaKIq
ckzCCbSK66Qm/WXWt2ul/0K+tQKBgQDn4gJ55KY2JY/n4VlJkkBX9/rhcyB7eXy7
86ZsWKfrMNn0BOWpM45lHxj9mAfT5B1n9NmFCfbL1aGCl46a/N8VkY3hHkm9leGN
68gaqaA65XfOSKa7krnn3V3YmyzWMvISnou9phxIJAvH5OIAIJKl8Hkp20GJ3e9G
qlFoMRLBVQKBgEKmF3D9av3Ibe9v4YGFnlHEqSc4+Cx28DQ5kmQg/mOOS6aqkvTl
JT1IsYD3gKzA60A75hvejJ6ECmeQYsJHXjck7RM14NoPDJ2zudcBh1WI1kTUsKaL
IR6JCfgk2TJ4+KwP4kVWUWsh9u0jVE1pZTDyWtu5kDI6gNzwgMnoa9UxAoGAZFjJ
K4jIaPw+V2GM6yqwT6FP34qbzvNXCFs7dP20xTHh0BjibiOShq47eVr2YDsCgr9R
9qHGPJWZjFMb8nRl8gaIOJiL3tBiyLD1apxna7Vr8Eg+Z0Pq0a1ZdGhKsfNgELCt
1odxC8MVmg6xws5VyBvVw0hQB2KUrqb8DbPW4vUCgYBicTMwPN2th81I9gv/QKA/
OZwqMcnMUzqGRQ1fyr7rWxnw1WkO7y0x8za2U8c9APB2CYM9g5ubDc203DzB1pwM
/VSERuhUdAzadRW9ax5En7eWUP/ZSvT0qee0B0LrjCbXF/L8uBc5Ia4eIS0eeIKK
+pMEQRYQWT9SSDMZtw1VbQ==
-----END PRIVATE KEY-----
)" };

struct log_entry {
  couchbase::logger::log_level level;
  std::string message;
};

class captured_log
{
public:
  captured_log()
  {
    couchbase::logger::register_log_callback([state = state_](std::string_view msg,
                                                              couchbase::logger::log_level level,
                                                              auto /* location */) {
      const std::scoped_lock lock(state->mutex);
      state->entries.push_back({ level, std::string{ msg } });
    });
    couchbase::logger::set_level(couchbase::logger::log_level::trace);
  }

  captured_log(const captured_log&) = delete;
  captured_log(captured_log&&) = delete;
  auto operator=(const captured_log&) -> captured_log& = delete;
  auto operator=(captured_log&&) -> captured_log& = delete;

  ~captured_log()
  {
    couchbase::logger::unregister_log_callback();
    couchbase::logger::set_level(couchbase::logger::log_level::info);
  }

  [[nodiscard]] auto entries() const -> std::vector<log_entry>
  {
    const std::scoped_lock lock(state_->mutex);
    return state_->entries;
  }

  [[nodiscard]] auto lines(couchbase::logger::log_level level, std::string_view text) const
    -> std::vector<std::string>
  {
    std::vector<std::string> result;
    for (const auto& entry : entries()) {
      if (entry.level == level && entry.message.find(text) != std::string::npos) {
        result.push_back(entry.message);
      }
    }
    return result;
  }

  void clear()
  {
    const std::scoped_lock lock(state_->mutex);
    state_->entries.clear();
  }

private:
  struct state {
    mutable std::mutex mutex{};
    std::vector<log_entry> entries{};
  };

  std::shared_ptr<state> state_{ std::make_shared<state>() };
};

class temp_cert_dir
{
public:
  temp_cert_dir()
  {
    static std::atomic<std::uint64_t> counter{ 0 };
    const auto suffix =
      std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + "-" +
      std::to_string(counter.fetch_add(1, std::memory_order_relaxed));
    dir_ = std::filesystem::temp_directory_path() / ("cxxcbc-1306-certs-" + suffix);
    std::filesystem::create_directories(dir_);
  }

  temp_cert_dir(const temp_cert_dir&) = delete;
  temp_cert_dir(temp_cert_dir&&) = delete;
  auto operator=(const temp_cert_dir&) -> temp_cert_dir& = delete;
  auto operator=(temp_cert_dir&&) -> temp_cert_dir& = delete;

  ~temp_cert_dir()
  {
    std::error_code ignored;
    std::filesystem::remove_all(dir_, ignored);
  }

  [[nodiscard]] auto write_pair(std::string_view name) const -> core::cluster_credentials
  {
    core::cluster_credentials creds;
    creds.certificate_path = (dir_ / (std::string{ name } + ".pem")).string();
    creds.key_path = (dir_ / (std::string{ name } + ".key")).string();
    write_file(creds.certificate_path, fixture_cert_pem);
    write_file(creds.key_path, fixture_key_pem);
    return creds;
  }

  [[nodiscard]] auto missing_pair(std::string_view name) const -> core::cluster_credentials
  {
    core::cluster_credentials creds;
    creds.certificate_path = (dir_ / (std::string{ name } + "-missing.pem")).string();
    creds.key_path = (dir_ / (std::string{ name } + "-missing.key")).string();
    return creds;
  }

private:
  static void write_file(const std::string& path, std::string_view content)
  {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out.write(content.data(), static_cast<std::streamsize>(content.size()));
    assert_true(static_cast<bool>(out), "write temporary PEM fixture: " + path);
  }

  std::filesystem::path dir_{};
};

// Keeps an open cluster parked in TLS bootstrap against a silent loopback port so tests never
// depend on external DNS or network access.
class silent_tls_cluster
{
public:
  silent_tls_cluster()
    : acceptor_(io_, { asio::ip::make_address("127.0.0.1"), 0 })
  {
    thread_ = std::thread([this]() {
      io_.run();
    });
  }

  silent_tls_cluster(const silent_tls_cluster&) = delete;
  silent_tls_cluster(silent_tls_cluster&&) = delete;
  auto operator=(const silent_tls_cluster&) -> silent_tls_cluster& = delete;
  auto operator=(silent_tls_cluster&&) -> silent_tls_cluster& = delete;

  ~silent_tls_cluster()
  {
    close();
    asio::error_code ignored;
    acceptor_.close(ignored);
    work_.reset();
    thread_.join();
  }

  [[nodiscard]] auto loopback_port() const -> std::uint16_t
  {
    return acceptor_.local_endpoint().port();
  }

  [[nodiscard]] auto capella_tls_verify_none_connstr() const -> std::string
  {
    // Loopback is listed first with preserve_bootstrap_nodes_order so the socket connects locally
    // while has_capella_host() still recognises the Capella hostname in the origin.
    return "couchbases://127.0.0.1:" + std::to_string(loopback_port()) +
           ",cb.test.cloud.couchbase.com:11207"
           "?tls_verify=none&preserve_bootstrap_nodes_order=true"
           "&bootstrap_timeout=60000&connect_timeout=60000";
  }

  [[nodiscard]] auto local_tls_connstr(std::string_view tls_verify = "peer") const -> std::string
  {
    return "couchbases://127.0.0.1:" + std::to_string(loopback_port()) +
           "?tls_verify=" + std::string{ tls_verify } +
           "&bootstrap_timeout=60000&connect_timeout=60000";
  }

  void open(const std::string& connstr, const core::cluster_credentials& credentials)
  {
    core_.open(core::origin{ credentials, core::utils::parse_connection_string(connstr) },
               [](std::error_code /* ec */) {
               });
  }

  void close()
  {
    std::promise<void> closed;
    core_.close([&closed]() {
      closed.set_value();
    });
    closed.get_future().wait();
  }

  [[nodiscard]] auto core() const -> const core::cluster&
  {
    return core_;
  }

private:
  asio::io_context io_{};
  asio::executor_work_guard<asio::io_context::executor_type> work_{ asio::make_work_guard(io_) };
  asio::ip::tcp::acceptor acceptor_;
  core::cluster core_{ io_ };
  std::thread thread_{};
};

auto
jwt_credentials(std::string_view token) -> core::cluster_credentials
{
  core::cluster_credentials creds;
  creds.jwt_token = std::string{ token };
  return creds;
}

auto
password_credentials(std::string_view password) -> core::cluster_credentials
{
  core::cluster_credentials creds;
  creds.username = "Administrator";
  creds.password = std::string{ password };
  return creds;
}

void
capella_clamp_warning_logs_once_on_open_and_not_on_jwt_updates([[maybe_unused]] context& ctx)
{
  captured_log log;
  silent_tls_cluster cluster;

  cluster.open(cluster.capella_tls_verify_none_connstr(), jwt_credentials("header.payload.one"));
  assert_eq(log.lines(couchbase::logger::log_level::warn, capella_clamp_warning).size(),
            std::size_t{ 1 },
            "open logs the Capella tls_verify clamp warning once");

  log.clear();
  assert_success(cluster.core().update_credentials(jwt_credentials("header.payload.two")).ec,
                 "first JWT update succeeds");
  assert_success(cluster.core().update_credentials(jwt_credentials("header.payload.three")).ec,
                 "second JWT update succeeds");

  assert_true(log.lines(couchbase::logger::log_level::warn, capella_clamp_warning).empty(),
              "JWT credential updates do not repeat the Capella clamp warning");
  assert_eq(cluster.core().origin().second.credentials().jwt_token,
            std::string{ "header.payload.three" },
            "origin holds the latest JWT");
}

void
capella_clamp_warning_logs_once_on_open_and_not_on_certificate_updates(
  [[maybe_unused]] context& ctx)
{
  const temp_cert_dir certs;
  const auto cert_a = certs.write_pair("cert-a");
  const auto cert_b = certs.write_pair("cert-b");

  captured_log log;
  silent_tls_cluster cluster;

  cluster.open(cluster.capella_tls_verify_none_connstr(), cert_a);
  assert_eq(log.lines(couchbase::logger::log_level::warn, capella_clamp_warning).size(),
            std::size_t{ 1 },
            "open logs the Capella tls_verify clamp warning once");

  log.clear();
  assert_success(cluster.core().update_credentials(cert_b).ec, "first certificate update succeeds");
  assert_success(cluster.core().update_credentials(cert_a).ec,
                 "second certificate update succeeds");

  assert_true(log.lines(couchbase::logger::log_level::warn, capella_clamp_warning).empty(),
              "certificate credential updates do not repeat the Capella clamp warning");
  assert_eq(
    log.lines(couchbase::logger::log_level::info, "Credentials updated: client certificate").size(),
    std::size_t{ 2 },
    "each update logs one line that names the kind of credential");
  assert_eq(cluster.core().origin().second.credentials().certificate_path,
            cert_a.certificate_path,
            "origin holds the latest certificate path");
}

// Verifies that every log line emitted on the calling thread during update_credentials() runs with
// neither origin_mutex_ nor update_credentials_mutex_ held.
void
assert_locks_released_during_update_logging(const core::cluster& cluster,
                                            const std::function<void()>& run_update,
                                            const core::cluster_credentials& mismatched_probe_creds,
                                            std::string_view expected_substring)
{
  const auto caller_id = std::this_thread::get_id();
  std::mutex state_mutex;
  std::vector<std::thread> deferred_joins;
  std::size_t caller_lines = 0;
  bool saw_expected_line = false;
  bool probe_blocked = false;
  std::string blocked_line;

  struct callback_guard {
    ~callback_guard()
    {
      couchbase::logger::unregister_log_callback();
      couchbase::logger::set_level(couchbase::logger::log_level::info);
    }
  };
  const callback_guard guard;

  // Capture caller_id by value so an off-thread callback retained past unregister_log_callback()
  // returns immediately without reading this stack frame.
  couchbase::logger::register_log_callback([&, caller_id](std::string_view msg,
                                                          couchbase::logger::log_level /* level */,
                                                          auto /* location */) {
    if (std::this_thread::get_id() != caller_id) {
      return;
    }
    {
      const std::scoped_lock lock(state_mutex);
      ++caller_lines;
      if (msg.find(expected_substring) != std::string_view::npos) {
        saw_expected_line = true;
      }
      if (probe_blocked) {
        return;
      }
    }

    // Probe both mutexes from a helper thread. origin() takes origin_mutex_. A type-mismatched
    // update_credentials() takes both mutexes and returns invalid_argument without logging.
    auto done = std::make_shared<std::promise<std::error_code>>();
    auto future = done->get_future();
    std::thread probe([&cluster, mismatched_probe_creds, done]() {
      static_cast<void>(cluster.origin());
      auto res = cluster.update_credentials(mismatched_probe_creds);
      done->set_value(res.ec);
    });

    if (future.wait_for(scaled_budget(1s)) == std::future_status::ready) {
      probe.join();
      assert_error(
        future.get(), errc::common::invalid_argument, "probe rejected for mismatched auth type");
    } else {
      const std::scoped_lock lock(state_mutex);
      probe_blocked = true;
      blocked_line = std::string{ msg };
      deferred_joins.push_back(std::move(probe));
    }
  });
  couchbase::logger::set_level(couchbase::logger::log_level::trace);

  run_update();

  for (auto& t : deferred_joins) {
    t.join();
  }

  assert_true(caller_lines > 0, "update_credentials emitted at least one log line");
  assert_true(saw_expected_line,
              "update_credentials emitted expected line: " + std::string{ expected_substring });
  assert_false(probe_blocked,
               "update_credentials held a credential lock while logging: " + blocked_line);
}

void
update_credentials_does_not_hold_credential_locks_while_logging([[maybe_unused]] context& ctx)
{
  const temp_cert_dir certs;
  const auto cert_a = certs.write_pair("lock-cert-a");
  const auto cert_b = certs.write_pair("lock-cert-b");
  const auto cert_missing = certs.missing_pair("lock-cert");

  {
    silent_tls_cluster cluster;
    cluster.open(cluster.local_tls_connstr("peer"), cert_a);

    assert_locks_released_during_update_logging(
      cluster.core(),
      [&]() {
        assert_success(cluster.core().update_credentials(cert_b).ec, "certificate update succeeds");
      },
      password_credentials("probe"),
      "use default CA for TLS verify");

    assert_locks_released_during_update_logging(
      cluster.core(),
      [&]() {
        const auto err = cluster.core().update_credentials(cert_missing);
        assert_true(static_cast<bool>(err.ec), "missing certificate update returns an error");
      },
      password_credentials("probe"),
      "unable to load certificate chain");
  }

  {
    silent_tls_cluster cluster;
    cluster.open(cluster.local_tls_connstr("peer"), jwt_credentials("a.b.c"));

    assert_locks_released_during_update_logging(
      cluster.core(),
      [&]() {
        assert_success(cluster.core().update_credentials(jwt_credentials("d.e.f")).ec,
                       "JWT update succeeds");
      },
      password_credentials("probe"),
      "use default CA for TLS verify");
  }
}

void
failed_tls_update_preserves_credentials_and_returns_error([[maybe_unused]] context& ctx)
{
  const temp_cert_dir certs;
  const auto cert_a = certs.write_pair("revert-cert-a");
  const auto cert_b = certs.write_pair("revert-cert-b");
  const auto cert_missing = certs.missing_pair("revert-cert");

  silent_tls_cluster cluster;
  cluster.open(cluster.local_tls_connstr("peer"), cert_a);

  const auto err = cluster.core().update_credentials(cert_missing);
  assert_true(static_cast<bool>(err.ec), "unreadable certificate update fails with an error");
  assert_eq(cluster.core().origin().second.credentials().certificate_path,
            cert_a.certificate_path,
            "failed update keeps previous certificate path");
  assert_eq(cluster.core().origin().second.credentials().key_path,
            cert_a.key_path,
            "failed update keeps previous key path");

  assert_success(cluster.core().update_credentials(cert_b).ec,
                 "valid certificate update succeeds after a failed one");
  assert_eq(cluster.core().origin().second.credentials().certificate_path,
            cert_b.certificate_path,
            "origin reflects the valid update");
}

void
password_update_does_not_rebuild_tls_or_log_tls_lines([[maybe_unused]] context& ctx)
{
  captured_log log;
  silent_tls_cluster cluster;

  cluster.open(cluster.capella_tls_verify_none_connstr(), password_credentials("first-password"));
  assert_eq(log.lines(couchbase::logger::log_level::warn, capella_clamp_warning).size(),
            std::size_t{ 1 },
            "open logs the Capella clamp warning once");

  log.clear();
  assert_success(cluster.core().update_credentials(password_credentials("second-password")).ec,
                 "password update succeeds");

  assert_eq(cluster.core().origin().second.credentials().password,
            std::string{ "second-password" },
            "origin holds the updated password");
  assert_true(log.lines(couchbase::logger::log_level::warn, capella_clamp_warning).empty(),
              "password update logs no Capella clamp warning");
  assert_true(
    log.lines(couchbase::logger::log_level::debug, "use default CA for TLS verify").empty(),
    "password update does not rebuild the TLS context");
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(capella_clamp_warning_logs_once_on_open_and_not_on_jwt_updates), {}, timeout::fast },
      { CASE(capella_clamp_warning_logs_once_on_open_and_not_on_certificate_updates),
        {},
        timeout::fast },
      { CASE(update_credentials_does_not_hold_credential_locks_while_logging), {}, timeout::fast },
      { CASE(failed_tls_update_preserves_credentials_and_returns_error), {}, timeout::fast },
      { CASE(password_update_does_not_rebuild_tls_or_log_tls_lines), {}, timeout::fast },
    },
  };
}

} // namespace couchbase::test
