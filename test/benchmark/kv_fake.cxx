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

#include "bench_registry.hxx"
#include "fake_server.hxx"
#include "kv_cases.hxx"

#include "core/document_id.hxx"
#include "core/operations.hxx"
#include "core/origin.hxx"
#include "core/utils/binary.hxx"

#include <asio/executor_work_guard.hpp>

#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace couchbase::test::bench
{
namespace
{
constexpr const char* node_down_description =
  "Gets one of 1,000 small JSON documents on a live node, blocking on 1 or 8 threads, while a "
  "second node refuses connections: idle, or with 1,024 gets to that node retrying in the "
  "background; short_bootstrap keeps 16,384 such gets with a 500 ms bootstrap_timeout.";

constexpr const char* core_description =
  "Gets one of 1,000 small JSON documents per operation through one core cluster whose io_context "
  "runs on 4 threads, blocking on 8 threads.";
constexpr const char* core_stats_description =
  "The same as kv_get_core, with periodic statistics collected.";

// Gets kept in flight on keys owned by the refusing node. Each one retries until its timeout and is
// then replaced by the next.
class retry_load
{
public:
  retry_load(collection c, std::vector<std::string> keys, std::size_t in_flight)
    : shared_{ std::make_shared<shared>(std::move(c), std::move(keys)) }
  {
    for (std::size_t i = 0; i < in_flight; ++i) {
      issue(shared_, i);
    }
  }
  retry_load(const retry_load&) = delete;
  retry_load(retry_load&&) = delete;
  auto operator=(const retry_load&) -> retry_load& = delete;
  auto operator=(retry_load&&) -> retry_load& = delete;

  // Waits for the gets in flight, which ends within one key_value_timeout.
  ~retry_load()
  {
    std::unique_lock lock(shared_->mutex);
    shared_->stopping = true;
    shared_->drained.wait(lock, [this] {
      return shared_->active == 0;
    });
  }

private:
  struct shared {
    shared(collection c, std::vector<std::string> k)
      : coll{ std::move(c) }
      , keys{ std::move(k) }
    {
    }
    collection coll;
    std::vector<std::string> keys;
    std::mutex mutex{};
    std::condition_variable drained{};
    std::size_t active{ 0 };
    bool stopping{ false };
  };

  static void issue(const std::shared_ptr<shared>& s, std::size_t n)
  {
    {
      const std::scoped_lock lock(s->mutex);
      if (s->stopping) {
        return;
      }
      ++s->active;
    }
    s->coll.get(s->keys[n % s->keys.size()], {}, [s, n](const error&, const get_result&) {
      issue(s, n + 1);
      const std::scoped_lock lock(s->mutex);
      if (--s->active == 0) {
        s->drained.notify_all();
      }
    });
  }

  std::shared_ptr<shared> shared_;
};

struct node_down_connection {
  cluster c;
  std::vector<std::string> live;
  std::vector<std::string> refused;
};

// Connects and sorts keys by owner: a key is owned by the live node when an upsert with a short
// timeout succeeds; the rest are owned by the refusing node. Empty, with the cluster closed and
// failure set, when the connect fails or too few keys are live.
auto
connect_and_classify(const fake_server& server,
                     const cluster_options& options,
                     std::string& failure) -> std::optional<node_down_connection>
{
  auto [err, c] = cluster::connect(server.connection_string(), options).get();
  if (err) {
    failure = "connect failed: " + kv::describe(err);
    return {};
  }
  const auto coll = c.bucket("default").default_collection();
  std::vector<std::string> live;
  std::vector<std::string> refused;
  const auto body = kv::document_body();
  std::vector<std::pair<std::string, std::future<std::pair<error, mutation_result>>>> probes;
  for (std::size_t i = 0; i < 4 * kv::document_count; ++i) {
    auto key = kv::document_key(i);
    auto probe = coll.upsert(key, body, upsert_options{}.timeout(std::chrono::milliseconds{ 500 }));
    probes.emplace_back(std::move(key), std::move(probe));
  }
  for (auto& [key, probe] : probes) {
    (probe.get().first ? refused : live).push_back(key);
  }
  if (live.size() < kv::document_count || refused.empty()) {
    c.close().get();
    failure = "key classification found " + std::to_string(live.size()) + " live and " +
              std::to_string(refused.size()) + " refused keys";
    return {};
  }
  live.resize(kv::document_count);
  return node_down_connection{ std::move(c), std::move(live), std::move(refused) };
}

// Connects with the given bootstrap_timeout and measures t1/<suffix> and t8/<suffix>, first idle
// when idle_suffix is not empty, then with retry_load keeping in_flight gets running.
void
measure_node_down(state& st,
                  const fake_server& server,
                  std::chrono::milliseconds bootstrap_timeout,
                  std::size_t in_flight,
                  const std::string& idle_suffix,
                  const std::string& retrying_suffix)
{
  auto options =
    kv::connect_options(server.username(), server.password(), kv::profile::sdk_default);
  options.timeouts().bootstrap_timeout(bootstrap_timeout);
  // Known limit: the live node must bootstrap within bootstrap_timeout, for the cluster and for the
  // bucket, which 500 ms may not allow on a loaded host. Connecting and classifying is retried.
  // When every attempt fails, the case fails and this call reports no numbers.
  constexpr int connect_attempts = 3;
  std::string failure;
  std::optional<node_down_connection> conn;
  for (int attempt = 0; attempt < connect_attempts && !conn; ++attempt) {
    conn = connect_and_classify(server, options, failure);
  }
  if (!conn) {
    throw std::runtime_error(failure);
  }
  auto& c = conn->c;
  const auto& live = conn->live;
  const auto coll = c.bucket("default").default_collection();
  const auto measure_gets = [&](const std::string& suffix) {
    for (const std::size_t threads : { std::size_t{ 1 }, std::size_t{ 8 } }) {
      std::vector<std::array<std::size_t, 64 / sizeof(std::size_t)>> counters(threads);
      st.per_op("t" + std::to_string(threads) + "/" + suffix, threads, [&](std::size_t t) {
        const auto& key = live[((t * kv::thread_stride) + counters[t][0]++) % live.size()];
        if (const auto e = coll.get(key).get().first; e) {
          throw std::runtime_error("operation failed: " + kv::describe(e));
        }
        return true;
      });
    }
  };
  try {
    if (!idle_suffix.empty()) {
      measure_gets(idle_suffix);
    }
    const retry_load load{ coll, conn->refused, in_flight };
    measure_gets(retrying_suffix);
  } catch (...) {
    c.close().get();
    throw;
  }
  c.close().get();
}

// Variants t1/idle, t8/idle, t1/retrying and t8/retrying with the default bootstrap_timeout, then
// t1/retrying/short_bootstrap and t8/retrying/short_bootstrap with a short one and more gets in
// flight. A session to the refusing node stops at bootstrap_timeout without bootstrapping. A
// request routed to the node while that session exists is deferred, and waits for its own timeout
// unless another bootstrap drains the deferred queue. Between remove_session() and the next
// connect, requests routed to the node go through connect_session(), which takes config_mutex_
// and sessions_mutex_ exclusively, as restart_sessions() does.
void
kv_get_node_down(state& st)
{
  fake_server server{ fake_server::nodes::with_refusing_node };
  measure_node_down(
    st, server, timeout_options::default_bootstrap_timeout, 1024, "idle", "retrying");
  measure_node_down(
    st, server, std::chrono::milliseconds{ 500 }, 16384, "", "retrying/short_bootstrap");
}

// A core cluster with the default options, whose io_context runs on io_threads threads. The public
// cluster runs its io_context on one.
class core_connection
{
public:
  static constexpr std::size_t io_threads = 4;

  core_connection()
  {
    for (std::size_t i = 0; i < io_threads; ++i) {
      threads_.emplace_back([this] {
        io_.run();
      });
    }
  }
  core_connection(const core_connection&) = delete;
  core_connection(core_connection&&) = delete;
  auto operator=(const core_connection&) -> core_connection& = delete;
  auto operator=(core_connection&&) -> core_connection& = delete;

  ~core_connection()
  {
    std::promise<void> closed;
    core_.close([&closed] {
      closed.set_value();
    });
    closed.get_future().get();
    io_.stop();
    for (auto& thread : threads_) {
      thread.join();
    }
  }

  void open(const fake_server& server, periodic_stats_mode stats)
  {
    core::cluster_credentials credentials{};
    credentials.username = server.username();
    credentials.password = server.password();
    auto connection_string = core::utils::parse_connection_string(server.connection_string());
    connection_string.options.periodic_stats.mode = stats;
    // Intervals are aligned to the epoch. This one ends in 2069, so no report falls into the
    // measurement. The collector still harvests once an hour.
    connection_string.options.periodic_stats.interval = std::chrono::hours{ 24 * 36500 };
    const core::origin origin{ credentials, connection_string };
    require_success("connect", [&](auto&& handler) {
      core_.open(origin, std::forward<decltype(handler)>(handler));
    });
    require_success("opening the bucket", [&](auto&& handler) {
      core_.open_bucket("default", std::forward<decltype(handler)>(handler));
    });
  }

  // Runs one request and waits for it. A failure throws.
  template<typename Request>
  void execute(Request request)
  {
    require_success("operation", [&](auto&& handler) {
      core_.execute(std::move(request),
                    [handler = std::forward<decltype(handler)>(handler)](
                      typename Request::response_type&& response) mutable {
                      handler(response.ctx.ec());
                    });
    });
  }

private:
  // start(handler) starts an operation that passes its std::error_code to handler.
  template<typename Start>
  static void require_success(const std::string& what, Start start)
  {
    std::promise<std::error_code> done;
    auto result = done.get_future();
    start([done = std::move(done)](std::error_code ec) mutable {
      done.set_value(ec);
    });
    if (const auto ec = result.get(); ec) {
      throw std::runtime_error(what + " failed: " + ec.message());
    }
  }

  asio::io_context io_{};
  asio::executor_work_guard<asio::io_context::executor_type> work_{ io_.get_executor() };
  core::cluster core_{ io_ };
  std::vector<std::thread> threads_{};
};

// Variant fake/io4/t8: 8 threads share one core cluster, each with one get in flight. Thread t uses
// the keys of t8 in kv::measure().
void
measure_core(state& st, periodic_stats_mode stats)
{
  const fake_server server{};
  core_connection connection{};
  connection.open(server, stats);
  const auto document = [](std::size_t i) {
    return core::document_id{ "default", "_default", "_default", kv::document_key(i) };
  };
  const auto body = core::utils::to_binary(tao::json::to_string(kv::document_body()));
  for (std::size_t i = 0; i < kv::document_count; ++i) {
    connection.execute(core::operations::upsert_request{ document(i), body });
  }

  constexpr std::size_t threads = 8;
  std::vector<std::array<std::size_t, 64 / sizeof(std::size_t)>> counters(threads);
  st.per_op("fake/io" + std::to_string(core_connection::io_threads) + "/t" +
              std::to_string(threads),
            threads,
            [&](std::size_t t) {
              connection.execute(core::operations::get_request{
                document(((t * kv::thread_stride) + counters[t][0]++) % kv::document_count) });
              return true;
            });
}

void
kv_get_core(state& st)
{
  measure_core(st, periodic_stats_mode::disabled);
}

void
kv_get_core_stats(state& st)
{
  measure_core(st, periodic_stats_mode::log);
}

void
measure(state& st, bool write)
{
  for (const auto p : { kv::profile::sdk_default, kv::profile::bare }) {
    fake_server server{};
    kv::connect_and_measure(st,
                            "fake",
                            p,
                            server.connection_string(),
                            server.username(),
                            server.password(),
                            "default",
                            write);
  }
}

void
kv_get(state& st)
{
  measure(st, false);
}

void
kv_upsert(state& st)
{
  measure(st, true);
}

void
kv_upsert_get(state& st)
{
  fake_server server{};
  kv::measure_upsert_get(
    st, "fake", server.connection_string(), server.username(), server.password(), "default");
}
} // namespace

auto
benchmarks() -> bench_suite
{
  return { suite_name,
           { { CASE(kv_get), {}, kv::get_description },
             { CASE(kv_upsert), {}, kv::upsert_description },
             { CASE(kv_upsert_get), {}, kv::upsert_get_description },
             { CASE(kv_get_node_down), {}, node_down_description },
             { CASE(kv_get_core), {}, core_description },
             { CASE(kv_get_core_stats), {}, core_stats_description } } };
}
} // namespace couchbase::test::bench
