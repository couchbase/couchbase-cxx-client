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

// The public stream results against a cluster that closes, or is destroyed, before they are. The
// core cluster is never opened: closing it runs the close hooks, which is all the results need.

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "core/analytics_stream.hxx"
#include "core/cluster.hxx"
#include "core/conversational_query/stream.hxx"
#include "core/free_form_http_request.hxx"
#include "core/impl/internal_analytics_stream_result.hxx"
#include "core/impl/internal_conversational_stream_result.hxx"
#include "core/impl/internal_query_stream_result.hxx"
#include "core/impl/internal_scan_result.hxx"
#include "core/impl/observability_recorder.hxx"
#include "core/query_stream.hxx"
#include "core/scan_result.hxx"

#include <couchbase/error_codes.hxx>

#include <asio/experimental/concurrent_channel.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>

#include <atomic>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
// The io_context and the core cluster of a public cluster, destroyed in the same order.
class closing_cluster
{
public:
  auto io() -> asio::io_context&
  {
    return *io_;
  }

  auto core() -> const core::cluster&
  {
    return *core_;
  }

  // Runs what is ready. The core cluster keeps run() from returning until it is closed.
  void poll()
  {
    io_->restart();
    io_->poll();
  }

  // As the public cluster does: the io_context stops once the core is closed, and a receive that is
  // still waiting is destroyed with it. The stop is posted, because an in-memory body releases its
  // reader only when the cancellation the stream has posted runs.
  void close()
  {
    core_->close([this]() {
      asio::post(*io_, [this]() {
        io_->stop();
      });
    });
    io_->restart();
    io_->run();
  }

  // The posted teardown never runs, as in a forked child whose io_context cannot be repaired.
  void lose_the_teardown()
  {
    core_->close([]() {
    });
    core_->finish_teardown();
  }

  void destroy()
  {
    core_.reset();
    io_.reset();
  }

private:
  std::unique_ptr<asio::io_context> io_{ std::make_unique<asio::io_context>() };
  std::unique_ptr<core::cluster> core_{ std::make_unique<core::cluster>(*io_) };
};

// A scan that answers each pull with the next item sent to it, through a channel on the io_context,
// as range_scan_orchestrator does.
class channel_scan
  : public core::range_scan_item_iterator
  , public std::enable_shared_from_this<channel_scan>
{
public:
  explicit channel_scan(asio::io_context& io)
    : items_{ io, 16 }
  {
  }

  void send(std::string key)
  {
    items_.async_send({}, core::range_scan_item{ std::move(key), {} }, [](auto) {
    });
  }

  void finish()
  {
    items_.async_send(errc::key_value::range_scan_completed, core::range_scan_item{}, [](auto) {
    });
  }

  auto next() -> std::future<tl::expected<core::range_scan_item, std::error_code>> override
  {
    return {};
  }

  void next(
    core::utils::movable_function<void(core::range_scan_item, std::error_code)> callback) override
  {
    items_.async_receive([self = shared_from_this(), callback = std::move(callback)](
                           std::error_code ec, core::range_scan_item item) mutable {
      callback(std::move(item), ec);
    });
  }

  void cancel() override
  {
    cancelled_ = true;
  }

  auto is_cancelled() -> bool override
  {
    return cancelled_;
  }

private:
  asio::experimental::concurrent_channel<void(std::error_code, core::range_scan_item)> items_;
  std::atomic_bool cancelled_{ false };
};

auto
make_scan(const std::shared_ptr<channel_scan>& scan) -> std::shared_ptr<internal_scan_result>
{
  return std::make_shared<internal_scan_result>(
    core::scan_result{ scan },
    nullptr,
    std::make_shared<core::range_scan_span_tracker>([](std::error_code) {
    }));
}

// A response that stops after its first row, so a second pull stays outstanding.
const std::string first_row{ R"({"requestID":"r1","signature":{"a":"number"},"results":[{"a":1})" };

auto
stalled_body(asio::io_context& io) -> core::http_response_body
{
  return core::http_response_body::create_in_memory_faulty(io, first_row, 0, {}, true);
}

struct query_case {
  static auto make(asio::io_context& io) -> std::shared_ptr<internal_query_stream_result>
  {
    core::query_stream stream{ io, stalled_body(io) };
    stream.start([](std::error_code) {
    });
    io.poll();
    return std::make_shared<internal_query_stream_result>(
      std::move(stream), nullptr, core::error_context::query{});
  }
};

struct buffered_query_case {
  static auto make(asio::io_context& io) -> std::shared_ptr<internal_query_stream_result>
  {
    return std::make_shared<internal_query_stream_result>(
      core::query_stream{ io, { R"({"a":1})" }, {} }, nullptr, core::error_context::query{});
  }
};

struct analytics_case {
  static auto make(asio::io_context& io) -> std::shared_ptr<internal_analytics_stream_result>
  {
    core::analytics_stream stream{ io, stalled_body(io) };
    stream.start([](std::error_code) {
    });
    io.poll();
    return std::make_shared<internal_analytics_stream_result>(
      std::move(stream), nullptr, core::error_context::analytics{});
  }
};

struct conversational_case {
  static auto make(asio::io_context& io) -> std::shared_ptr<internal_conversational_stream_result>
  {
    core::query_stream stream{ io, stalled_body(io) };
    stream.start([](std::error_code) {
    });
    io.poll();
    return std::make_shared<internal_conversational_stream_result>(
      core::conversational_query::stream{ std::move(stream), std::nullopt, {} }, nullptr);
  }
};

struct scan_case {
  static auto make(asio::io_context& io) -> std::shared_ptr<internal_scan_result>
  {
    auto scan = std::make_shared<channel_scan>(io);
    scan->send("a");
    return make_scan(scan);
  }
};

struct pull_outcome {
  std::optional<error> err{};
  bool has_item{ false };
};

template<typename Result>
auto
pull(const std::shared_ptr<Result>& result) -> std::shared_ptr<pull_outcome>
{
  auto outcome = std::make_shared<pull_outcome>();
  result->next([outcome](error err, auto item) {
    outcome->err = std::move(err);
    outcome->has_item = item.has_value();
  });
  return outcome;
}

template<typename Case>
void
an_unread_result_outlives_the_cluster([[maybe_unused]] context& ctx)
{
  closing_cluster cluster{};
  auto result = Case::make(cluster.io());
  result->close_with(cluster.core());
  cluster.close();
  cluster.destroy();

  const auto late = pull(result);
  assert_true(late->err.has_value(), "next() completes without an io_context");
  assert_error(late->err.value(), errc::network::cluster_closed, "next() after the cluster");
  result->cancel();
  result.reset();
}

// Every pull that is outstanding when the cluster closes has to complete. An abandoned one would
// leave next().get() waiting for ever, and would keep the result alive.
template<typename Case>
void
an_outstanding_pull_completes_when_the_cluster_closes([[maybe_unused]] context& ctx)
{
  closing_cluster cluster{};
  auto result = Case::make(cluster.io());
  result->close_with(cluster.core());

  const auto first = pull(result);
  cluster.poll();
  assert_true(first->err.has_value(), "the first pull completes");
  assert_success(first->err.value(), "the first pull");
  assert_true(first->has_item, "the first pull delivers the item");

  const auto parked = pull(result);
  cluster.poll();
  assert_false(parked->err.has_value(), "nothing answers the second pull");

  const std::weak_ptr weak{ result };
  cluster.close();
  assert_true(parked->err.has_value(), "the close completes the second pull");
  assert_error(parked->err.value(), errc::network::cluster_closed, "the second pull");
  cluster.destroy();
  result.reset();
  assert_true(weak.expired(), "nothing keeps the result alive");
}

// The handler captures the result it reads from, as an asynchronous consumer does.
template<typename Case>
void
a_handler_that_owns_the_result_does_not_leak_it([[maybe_unused]] context& ctx)
{
  closing_cluster cluster{};
  auto result = Case::make(cluster.io());
  result->close_with(cluster.core());
  (void)pull(result);
  cluster.poll();

  const std::weak_ptr weak{ result };
  result->next([result](const error&, const auto&) {
    // Both calls come from inside the completion of a pull.
    result->next([](const error&, const auto&) {
    });
    result->cancel();
  });
  result.reset();
  assert_false(weak.expired(), "the outstanding pull owns the result");
  cluster.close();
  assert_true(weak.expired(), "the close releases the result");
  cluster.destroy();
}

template<typename Case>
void
a_result_created_after_the_close_is_closed([[maybe_unused]] context& ctx)
{
  closing_cluster cluster{};
  auto result = Case::make(cluster.io());
  cluster.close();
  result->close_with(cluster.core());
  cluster.poll();
  cluster.destroy();
  const auto late = pull(result);
  assert_true(late->err.has_value(), "next() completes");
  assert_error(late->err.value(), errc::network::cluster_closed, "next()");
}

template<typename Case>
void
a_result_is_closed_when_the_teardown_is_lost([[maybe_unused]] context& ctx)
{
  closing_cluster cluster{};
  auto result = Case::make(cluster.io());
  result->close_with(cluster.core());
  const auto parked = pull(result);
  cluster.lose_the_teardown();
  cluster.destroy();
  assert_true(parked->err.has_value(), "the outstanding pull completes");
  assert_error(parked->err.value(), errc::network::cluster_closed, "the outstanding pull");
  result->cancel();
}

// Dropping the result does not abandon a pull that is still outstanding.
template<typename Case>
void
a_dropped_result_still_answers_its_pull([[maybe_unused]] context& ctx)
{
  closing_cluster cluster{};
  auto result = Case::make(cluster.io());
  result->close_with(cluster.core());
  const auto outcome = pull(result);
  result.reset();
  cluster.poll();
  assert_true(outcome->err.has_value(), "the pull completes");
  assert_success(outcome->err.value(), "the pull");
  assert_true(outcome->has_item, "the item is delivered");
  cluster.close();
}

// One thread reads and drops the result while another closes and destroys the cluster.
template<typename Case>
void
a_consumer_races_the_close([[maybe_unused]] context& ctx)
{
  for (int round = 0; round < 50; ++round) {
    std::error_code last{};
    closing_cluster cluster{};
    auto result = Case::make(cluster.io());
    result->close_with(cluster.core());
    std::promise<void> reading{};
    auto started = reading.get_future();
    std::thread consumer{ [result = std::move(result), &reading, &last]() mutable {
      reading.set_value();
      for (bool more = true; more;) {
        auto barrier = std::make_shared<std::promise<std::pair<std::error_code, bool>>>();
        auto answered = barrier->get_future();
        result->next([barrier](const error& err, const auto& item) {
          barrier->set_value({ err.ec(), item.has_value() });
        });
        std::tie(last, more) = answered.get();
      }
      result->cancel();
      result.reset();
    } };
    started.wait();
    cluster.close();
    cluster.destroy();
    consumer.join();
    // Only a buffered query can be read to its end before the cluster closes.
    assert_true(last == errc::network::cluster_closed ||
                  (!last && std::is_same_v<Case, buffered_query_case>),
                "the last pull");
  }
}

// An error is reported once and then the scan is over, so a loop that ignores errors still ends.
void
a_scan_reports_the_close_once([[maybe_unused]] context& ctx)
{
  closing_cluster cluster{};
  auto result = scan_case::make(cluster.io());
  result->close_with(cluster.core());
  cluster.close();
  cluster.destroy();
  assert_error(pull(result)->err.value(), errc::network::cluster_closed, "the first next()");
  const auto again = pull(result);
  assert_success(again->err.value(), "the second next()");
  assert_false(again->has_item, "the scan is over");
}

// A scan that ended before the close is complete, and stays so.
void
a_finished_scan_stays_finished([[maybe_unused]] context& ctx)
{
  closing_cluster cluster{};
  auto scan = std::make_shared<channel_scan>(cluster.io());
  scan->finish();
  auto result = make_scan(scan);
  scan.reset();
  result->close_with(cluster.core());
  const auto end = pull(result);
  cluster.poll();
  assert_success(end->err.value(), "the end of the scan");
  cluster.close();
  cluster.destroy();
  const auto late = pull(result);
  assert_success(late->err.value(), "next() after the cluster");
  assert_false(late->has_item, "the scan is still over");
}

// The scan itself does not answer an outstanding pull when it is cancelled.
void
a_cancelled_scan_answers_its_outstanding_pull([[maybe_unused]] context& ctx)
{
  closing_cluster cluster{};
  auto result = make_scan(std::make_shared<channel_scan>(cluster.io()));
  result->close_with(cluster.core());
  const auto parked = pull(result);
  cluster.poll();
  assert_false(parked->err.has_value(), "nothing answers the pull");

  const std::weak_ptr weak{ result };
  result->cancel();
  assert_true(parked->err.has_value(), "cancel() completes the pull");
  assert_error(parked->err.value(), errc::common::request_canceled, "the pull");
  result.reset();
  assert_true(weak.expired(), "nothing keeps the result alive while the cluster is open");
  cluster.close();
}

// A next() that races cancel() reaches a closed gate while the cluster is open.
void
a_pull_after_the_gate_closed_reports_its_error([[maybe_unused]] context& ctx)
{
  asio::io_context io{};
  auto gate = std::make_shared<core::impl::stream_gate<core::scan_result, core::range_scan_item>>(
    core::scan_result{ std::make_shared<channel_scan>(io) });
  gate->close(errc::common::request_canceled);
  std::error_code reported{};
  gate->pull([&reported](const core::range_scan_item&, std::error_code ec) {
    reported = ec;
  });
  assert_error(reported, errc::common::request_canceled, "the pull");
}

// What the response said before the close is still readable after it.
void
a_query_result_keeps_its_signature_and_meta_data([[maybe_unused]] context& ctx)
{
  closing_cluster cluster{};
  auto result = query_case::make(cluster.io());
  result->close_with(cluster.core());
  auto pending = result->meta_data();
  assert_true(result->signature().has_value(), "the signature before the close");
  const auto before = result->signature();
  cluster.close();
  cluster.destroy();
  assert_true(result->signature() == before, "the signature after the close");
  assert_error(pending.get().first, errc::network::cluster_closed, "meta_data() before the close");
  assert_error(
    result->meta_data().get().first, errc::network::cluster_closed, "meta_data() after the close");
}

// The cases every kind of result has to pass. The names begin with the kind.
template<typename Case>
void
add_cases(std::vector<test_case>& cases, const std::string& kind)
{
  cases.push_back({ kind + "_unread_outlives_the_cluster",
                    an_unread_result_outlives_the_cluster<Case>,
                    {},
                    timeout::fast });
  cases.push_back({ kind + "_created_after_the_close_is_closed",
                    a_result_created_after_the_close_is_closed<Case>,
                    {},
                    timeout::fast });
  cases.push_back({ kind + "_dropped_still_answers_its_pull",
                    a_dropped_result_still_answers_its_pull<Case>,
                    {},
                    timeout::fast });
  cases.push_back({ kind + "_handler_that_owns_the_result_does_not_leak_it",
                    a_handler_that_owns_the_result_does_not_leak_it<Case>,
                    {},
                    timeout::fast });
  cases.push_back(
    { kind + "_consumer_races_the_close", a_consumer_races_the_close<Case>, {}, timeout::network });
}
} // namespace

auto
tests() -> test_suite
{
  std::vector<test_case> cases{
    { "scan_closed_when_the_teardown_is_lost",
      a_result_is_closed_when_the_teardown_is_lost<scan_case>,
      {},
      timeout::fast },
    { "buffered_query_closed_when_the_teardown_is_lost",
      a_result_is_closed_when_the_teardown_is_lost<buffered_query_case>,
      {},
      timeout::fast },
    { CASE(a_scan_reports_the_close_once), {}, timeout::fast },
    { CASE(a_finished_scan_stays_finished), {}, timeout::fast },
    { CASE(a_cancelled_scan_answers_its_outstanding_pull), {}, timeout::fast },
    { CASE(a_pull_after_the_gate_closed_reports_its_error), {}, timeout::fast },
    { CASE(a_query_result_keeps_its_signature_and_meta_data), {}, timeout::fast },
    // A buffered query answers every pull while the io_context runs, so none stays outstanding.
    { "query_outstanding_pull_completes_when_the_cluster_closes",
      an_outstanding_pull_completes_when_the_cluster_closes<query_case>,
      {},
      timeout::fast },
    { "analytics_outstanding_pull_completes_when_the_cluster_closes",
      an_outstanding_pull_completes_when_the_cluster_closes<analytics_case>,
      {},
      timeout::fast },
    { "conversational_outstanding_pull_completes_when_the_cluster_closes",
      an_outstanding_pull_completes_when_the_cluster_closes<conversational_case>,
      {},
      timeout::fast },
    { "scan_outstanding_pull_completes_when_the_cluster_closes",
      an_outstanding_pull_completes_when_the_cluster_closes<scan_case>,
      {},
      timeout::fast },
  };
  add_cases<query_case>(cases, "query");
  add_cases<buffered_query_case>(cases, "buffered_query");
  add_cases<analytics_case>(cases, "analytics");
  add_cases<conversational_case>(cases, "conversational");
  add_cases<scan_case>(cases, "scan");
  return { suite_name, std::move(cases) };
}
} // namespace couchbase::test
