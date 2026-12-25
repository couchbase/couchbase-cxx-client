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

#include "framework/errors.hxx"
#include "framework/test_registry.hxx"

#include "utils/integration_test_guard.hxx"
#include "utils/mock_llm.hxx"

#include "core/logger/logger.hxx"
#include "core/operations/document_query.hxx"
#include "core/operations/management/freeform.hxx"
#include "core/topology/configuration.hxx"
#include "core/tracing/constants.hxx"
#include "core/utils/json.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/tracing/request_span.hxx>
#include <couchbase/tracing/request_tracer.hxx>

#include <tao/json/value.hpp>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test
{
namespace
{
using namespace std::chrono_literals;

// The statement inside mock_llm::default_content, as the server reports it after unfencing.
const std::string expected_statement{
  R"(SELECT h.name FROM `travel-sample`.inventory.hotel h WHERE h.city = "Paris" LIMIT 2)"
};

auto
first_error_code(const couchbase::error& err) -> std::uint64_t
{
  const auto context = core::utils::json::parse(std::string_view{ err.ctx().to_json() });
  if (const auto* code = context.find("first_error_code"); code != nullptr && code->is_integer()) {
    return code->get_unsigned();
  }
  return 0;
}

// What is left of `deadline`, at least one millisecond, as a request timeout.
auto
time_left(std::chrono::steady_clock::time_point deadline) -> std::chrono::milliseconds
{
  return std::max(std::chrono::duration_cast<std::chrono::milliseconds>(
                    deadline - std::chrono::steady_clock::now()),
                  std::chrono::milliseconds{ 1 });
}

auto
management(const core::cluster& cluster,
           std::string method,
           std::string path,
           std::string body = {},
           std::optional<std::chrono::milliseconds> timeout = {})
  -> core::operations::management::freeform_response
{
  core::operations::management::freeform_request req{};
  req.type = core::service_type::management;
  req.method = std::move(method);
  req.path = std::move(path);
  req.timeout = timeout;
  if (!body.empty()) {
    req.headers["content-type"] = "application/json";
    req.body = std::move(body);
  }
  return ::test::utils::execute(cluster, req);
}

const std::string allowlist_path{ "/settings/querySettings/curlWhitelist" };

// The allowlist as the server returns it, parsed.
auto
read_allowlist(const core::cluster& cluster,
               tao::json::value& value,
               std::chrono::steady_clock::time_point deadline) -> std::error_code
{
  auto current = management(cluster, "GET", allowlist_path, {}, time_left(deadline));
  if (current.ctx.ec || current.status != 200) {
    return current.ctx.ec ? current.ctx.ec : errc::common::internal_server_failure;
  }
  value = core::utils::json::parse(current.body);
  return {};
}

// Held by every allowlist rewrite in the process. A rewrite is a GET then a POST, and a worker the
// runner abandoned can still be in ~allowlist_entry while the next case adds its own entry; two
// interleaved rewrites keep only the second one's view of the list. Outside the template, which
// has one instantiation per predicate.
std::mutex allowlist_mutex;

// Rewrites allowed_urls in the Query CURL allowlist: drops every entry `drop` matches, then appends
// `add` when it is not empty. Each request is timed to what is left of `deadline`.
template<typename Predicate>
auto
rewrite_allowlist(const core::cluster& cluster,
                  Predicate drop,
                  const std::string& add,
                  std::chrono::steady_clock::time_point deadline) -> std::error_code
{
  const std::scoped_lock lock(allowlist_mutex);
  tao::json::value value;
  if (const auto ec = read_allowlist(cluster, value, deadline); ec) {
    return ec;
  }
  tao::json::value urls = tao::json::empty_array;
  if (const auto* existing = value.find("allowed_urls"); existing != nullptr) {
    for (const auto& url : existing->get_array()) {
      if (!drop(url.get_string())) {
        urls.get_array().emplace_back(url);
      }
    }
  }
  if (!add.empty()) {
    urls.get_array().emplace_back(add);
  }
  value["allowed_urls"] = std::move(urls);
  auto updated = management(
    cluster, "POST", allowlist_path, core::utils::json::generate(value), time_left(deadline));
  if (updated.ctx.ec || updated.status != 200) {
    return updated.ctx.ec ? updated.ctx.ec : errc::common::internal_server_failure;
  }
  return {};
}

// The address of every Query node as query_request::send_to_node takes it.
// shortcut: default network only, as the test clusters advertise; a cluster reached through
// alternate addresses fails the case in send_to_node resolution, upgrade to hostname_for() then.
auto
query_node_addresses(::test::utils::integration_test_guard& integration) -> std::vector<std::string>
{
  std::promise<std::shared_ptr<core::topology::configuration>> barrier;
  auto f = barrier.get_future();
  integration.cluster.with_bucket_configuration(
    integration.ctx.bucket,
    [&barrier](std::error_code ec, const std::shared_ptr<core::topology::configuration>& config) {
      barrier.set_value(ec ? nullptr : config);
    });
  const auto config = f.get();
  assert_true(config != nullptr, "the bucket configuration is available");
  const auto tls = integration.origin.options().enable_tls;
  std::vector<std::string> addresses;
  for (const auto& node : config->nodes) {
    if (const auto port = node.port_or(core::service_type::query, tls, 0); port != 0) {
      addresses.push_back(node.hostname + ":" + std::to_string(port));
    }
  }
  assert_false(addresses.empty(), "the configuration lists a Query node");
  return addresses;
}

// Bounds on the fixture's set-up and teardown steps that carry a deadline, before scaling.
// fixture_budget is their sum plus timeout::integration for the case's own work. Opening the
// cluster and the configuration barrier in query_node_addresses carry no deadline of their own.
constexpr std::chrono::milliseconds allowlist_write_deadline{ 10s };
constexpr std::chrono::milliseconds query_node_deadline{ 15s };
// Matches the cluster's query_timeout.
constexpr std::chrono::milliseconds hotel_count_deadline{ 20s };
constexpr std::chrono::milliseconds hotel_seed_deadline{ 10s };
constexpr std::chrono::milliseconds allowlist_remove_deadline{ 5s };
constexpr std::chrono::milliseconds fixture_budget =
  timeout::integration + allowlist_write_deadline + query_node_deadline + hotel_count_deadline +
  hotel_seed_deadline + allowlist_remove_deadline;

// The bound on one attempt inside the fixture retry loops, before scaling, so a stalled request
// leaves deadline budget for retries.
constexpr std::chrono::milliseconds query_node_probe_timeout{ 5s };
constexpr std::chrono::milliseconds hotel_setup_attempt_timeout{ 5s };

// Admits the mock to the Query CURL allowlist for the lifetime of a case, as
// origin() + mock_llm::path_prefix. Query matches entries as URL prefixes, path included.
//
// The suite's cases never run at the same time: the test is registered with a ctest RESOURCE_LOCK,
// and a run outside ctest executes one case at a time. Setup therefore drops every entry of that
// same shape on the same host with any port: those belong to mocks left behind by a case whose
// worker the runner abandoned. Entries without the prefix were not written by this suite and are
// kept. Teardown removes this entry only, so a worker that finishes late cannot remove the entry
// of the case running after it.
class allowlist_entry
{
public:
  allowlist_entry(::test::utils::integration_test_guard& integration,
                  const ::test::utils::mock_llm& mock)
    : cluster_{ integration.cluster }
    , entry_{ mock.origin() + ::test::utils::mock_llm::path_prefix }
  {
    // No destructor runs for a constructor that throws, so a write that went through is undone
    // here.
    try {
      write(mock);
      wait_for_query_nodes(query_node_addresses(integration));
    } catch (...) {
      remove();
      throw;
    }
  }
  allowlist_entry(const allowlist_entry&) = delete;
  auto operator=(const allowlist_entry&) -> allowlist_entry& = delete;

  ~allowlist_entry()
  {
    remove();
  }

private:
  void write(const ::test::utils::mock_llm& mock)
  {
    const auto origin = mock.origin();
    const auto host_prefix = origin.substr(0, origin.rfind(':') + 1);
    const auto budget = scaled_budget(allowlist_write_deadline);
    const auto deadline = std::chrono::steady_clock::now() + budget;
    // Read back, because a writer outside this process can still leave the entry out. Each failed
    // rewrite or read-back, and each read-back without the entry, is retried until the deadline.
    while (true) {
      const auto last_error = try_write(host_prefix, deadline);
      if (last_error.empty()) {
        return;
      }
      if (std::chrono::steady_clock::now() >= deadline) {
        fail("the CURL allowlist did not keep " + entry_ + " within " +
             std::to_string(std::chrono::duration_cast<std::chrono::seconds>(budget).count()) +
             " s: " + last_error);
      }
      std::this_thread::sleep_for(500ms);
    }
  }

  // One rewrite and read-back. Empty on success, otherwise what went wrong.
  [[nodiscard]] auto try_write(const std::string& host_prefix,
                               std::chrono::steady_clock::time_point deadline) const -> std::string
  {
    if (const auto ec = rewrite_allowlist(
          cluster_,
          [&host_prefix](const std::string& url) {
            return is_mock_entry(url, host_prefix);
          },
          entry_,
          deadline);
        ec) {
      return "the rewrite failed: " + ec.message();
    }
    tao::json::value value;
    if (const auto ec = read_allowlist(cluster_, value, deadline); ec) {
      return "the read-back failed: " + ec.message();
    }
    if (!lists(value, entry_)) {
      return "the list read back does not contain it";
    }
    return {};
  }

  // A node's distinct answers, capped so a per-request message cannot grow the set with the wait.
  struct node_answers {
    static constexpr std::size_t cap = 8;
    std::set<std::string> seen{};
    std::size_t more{};

    void add(const std::string& answer)
    {
      if (seen.size() < cap || seen.count(answer) != 0U) {
        seen.insert(answer);
      } else {
        ++more;
      }
    }
  };

  // The management endpoint answers from whichever node serves the request, and each Query node
  // applies the allowlist on its own, later. Returns once every Query node admits the entry.
  void wait_for_query_nodes(std::vector<std::string> pending) const
  {
    const auto budget = scaled_budget(query_node_deadline);
    const auto deadline = std::chrono::steady_clock::now() + budget;
    std::map<std::string, node_answers> answers;
    while (true) {
      pending.erase(std::remove_if(pending.begin(),
                                   pending.end(),
                                   [this, &deadline, &answers](const std::string& node) {
                                     return admits(node, deadline, answers[node]);
                                   }),
                    pending.end());
      if (pending.empty()) {
        return;
      }
      if (std::chrono::steady_clock::now() >= deadline) {
        std::string nodes;
        for (const auto& node : pending) {
          nodes += (nodes.empty() ? "" : "; ") + node + " answered:";
          for (const auto& answer : answers[node].seen) {
            nodes += " [" + answer + "]";
          }
          if (answers[node].more > 0) {
            nodes += " (+" + std::to_string(answers[node].more) + " further responses not listed)";
          }
        }
        fail("Query node(s) did not admit " + entry_ + " within " +
             std::to_string(std::chrono::duration_cast<std::chrono::seconds>(budget).count()) +
             " s: " + nodes);
      }
      std::this_thread::sleep_for(200ms);
    }
  }

  // Asks `node` for CURL() of a URL under the entry with a method CURL does not support. Query
  // checks the allowlist before the method, so the answer says whether this node admits the
  // entry, and no request reaches the mock either way.
  [[nodiscard]] auto admits(const std::string& node,
                            std::chrono::steady_clock::time_point deadline,
                            node_answers& answers) const -> bool
  {
    core::operations::query_request req{};
    req.statement = "SELECT CURL(\"" + entry_ + "probe\", {\"request\": \"unsupported\"})";
    req.send_to_node = node;
    req.timeout = std::min(time_left(deadline), scaled_budget(query_node_probe_timeout));
    const auto resp = ::test::utils::execute(cluster_, req);
    const auto& body = resp.ctx.http_body;
    if (body.find("CURL only supports GET and POST") != std::string::npos) {
      return true;
    }
    if (body.find("is not in the allowed list") != std::string::npos) {
      answers.add("the entry is not in its allowed list");
    } else if (resp.meta.errors && !resp.meta.errors->empty()) {
      // requestID and metrics differ per round; the first error's code and message do not.
      const auto& first = resp.meta.errors->front();
      answers.add(resp.ctx.ec.message() + " " + std::to_string(first.code) + " " + first.message);
    } else {
      answers.add(resp.ctx.ec.message() + " " + body.substr(0, 200));
    }
    return false;
  }

  void remove() noexcept
  {
    try {
      const auto ec = rewrite_allowlist(
        cluster_,
        [this](const std::string& url) {
          return url == entry_;
        },
        {},
        std::chrono::steady_clock::now() + scaled_budget(allowlist_remove_deadline));
      if (ec) {
        CB_LOG_ERROR("unable to remove {} from the CURL allowlist: {}", entry_, ec.message());
      }
    } catch (const std::exception& e) {
      CB_LOG_ERROR("unable to remove {} from the CURL allowlist: {}", entry_, e.what());
    }
  }

  [[nodiscard]] static auto lists(const tao::json::value& value, const std::string& entry) -> bool
  {
    const auto* urls = value.find("allowed_urls");
    if (urls == nullptr) {
      return false;
    }
    for (const auto& url : urls->get_array()) {
      if (url.get_string() == entry) {
        return true;
      }
    }
    return false;
  }

  // `<host_prefix><digits><mock_llm::path_prefix>...`
  [[nodiscard]] static auto is_mock_entry(const std::string& url, const std::string& host_prefix)
    -> bool
  {
    if (url.rfind(host_prefix, 0) != 0) {
      return false;
    }
    auto pos = host_prefix.size();
    const auto port_begin = pos;
    while (pos < url.size() && url[pos] >= '0' && url[pos] <= '9') {
      ++pos;
    }
    return pos > port_begin && url.compare(pos,
                                           ::test::utils::mock_llm::path_prefix.size(),
                                           ::test::utils::mock_llm::path_prefix) == 0;
  }

  const core::cluster& cluster_;
  std::string entry_;
};

// The local address of the SDK's own connection to Query. TEST_MOCK_LLM_HOST overrides it where
// that address does not route back from the server.
auto
advertised_host(const context& ctx, const couchbase::cluster& cluster) -> std::string
{
  if (auto host = ctx.env("TEST_MOCK_LLM_HOST"); host) {
    return host.value();
  }
  auto [err, result] =
    cluster.ping(couchbase::ping_options{}.service_types({ couchbase::service_type::query })).get();
  assert_success(err, "Query answers a ping");
  const auto endpoints = result.endpoints();
  const auto query = endpoints.find(couchbase::service_type::query);
  assert_true(query != endpoints.end() && !query->second.empty(), "the ping reaches Query");
  // The mock listens on IPv4 only, so an IPv6 local address fails the case.
  const auto local = query->second.front().local();
  return local.substr(0, local.rfind(':'));
}

auto
hotel_collection(const couchbase::cluster& cluster) -> couchbase::collection
{
  return cluster.bucket("travel-sample").scope("inventory").collection("hotel");
}

auto
is_transient_setup_error(std::error_code ec) -> bool
{
  return ec == errc::common::request_canceled || ec == errc::common::ambiguous_timeout ||
         ec == errc::common::unambiguous_timeout || ec == errc::common::service_not_available;
}

// Fixture set-up only: retries transient errors on the count query and seed upsert until each
// deadline. Any other error fails at once.
void
ensure_a_paris_hotel(const couchbase::cluster& cluster)
{
  const auto count_budget = scaled_budget(hotel_count_deadline);
  const auto count_deadline = std::chrono::steady_clock::now() + count_budget;
  const auto attempt_timeout = scaled_budget(hotel_setup_attempt_timeout);
  couchbase::query_result result;
  while (true) {
    auto [err, counted] =
      cluster
        .query(
          R"(SELECT RAW COUNT(*) FROM `travel-sample`.inventory.hotel h WHERE h.city = "Paris")",
          couchbase::query_options{}.readonly(true).timeout(
            std::min(time_left(count_deadline), attempt_timeout)))
        .get();
    if (!err.ec()) {
      result = std::move(counted);
      break;
    }
    if (!is_transient_setup_error(err.ec())) {
      assert_success(err, "the Paris hotels can be counted");
    }
    if (std::chrono::steady_clock::now() >= count_deadline) {
      fail("the Paris hotels could not be counted within " +
           std::to_string(std::chrono::duration_cast<std::chrono::seconds>(count_budget).count()) +
           " s; last error: " + err.ec().message());
    }
    std::this_thread::sleep_for(200ms);
  }
  const auto rows = result.rows_as();
  assert_eq(rows.size(), std::size_t{ 1 }, "the count is one row");
  if (rows.front().as<std::uint64_t>() > 0) {
    return;
  }
  const tao::json::value hotel{ { "type", "hotel" },
                                { "name", "Hotel Le M" },
                                { "city", "Paris" } };
  const auto seed_budget = scaled_budget(hotel_seed_deadline);
  const auto seed_deadline = std::chrono::steady_clock::now() + seed_budget;
  while (true) {
    auto [upsert_err, upserted] = hotel_collection(cluster)
                                    .upsert("hotel_conversational_query_seed",
                                            hotel,
                                            couchbase::upsert_options{}.timeout(
                                              std::min(time_left(seed_deadline), attempt_timeout)))
                                    .get();
    if (!upsert_err.ec()) {
      return;
    }
    if (!is_transient_setup_error(upsert_err.ec())) {
      assert_success(upsert_err, "a Paris hotel is stored");
    }
    if (std::chrono::steady_clock::now() >= seed_deadline) {
      fail("a Paris hotel could not be stored within " +
           std::to_string(std::chrono::duration_cast<std::chrono::seconds>(seed_budget).count()) +
           " s; last error: " + upsert_err.ec().message());
    }
    std::this_thread::sleep_for(200ms);
  }
}

struct fixture {
  explicit fixture(const context& ctx,
                   std::shared_ptr<couchbase::tracing::request_tracer> tracer = {})
    : cluster{ integration.public_cluster([tracer](couchbase::cluster_options& options) {
      // Below the case budget, so a model call that hangs ends the operation rather than the
      // case, and the allowlist is still restored.
      options.timeouts().query_timeout(20s);
      if (tracer) {
        options.tracing().tracer(tracer);
      }
    }) }
    , mock{ advertised_host(ctx, cluster) }
    , allowlist{ integration, mock }
    , hotel{ conversational_keyspace::from_collection(hotel_collection(cluster)) }
  {
    ensure_a_paris_hotel(cluster);
  }

  [[nodiscard]] auto model() const -> conversational_model_options
  {
    return conversational_model_options{}
      .provider("slm")
      .name("mock-model")
      .endpoint(mock.endpoint());
  }

  [[nodiscard]] auto query() const -> couchbase::conversational_query
  {
    return cluster.conversational_query();
  }

  [[nodiscard]] auto begin() const -> couchbase::conversational_query_chat
  {
    auto [err, chat] =
      query().begin_chat({ hotel }, conversational_begin_chat_options{}.model(model())).get();
    assert_success(err, "a chat begins");
    return chat;
  }

  [[nodiscard]] auto attach(const std::string& handle_json) const
    -> couchbase::conversational_query_chat
  {
    auto [parse_err, handle] = conversational_query_chat_handle::from_json(handle_json);
    assert_success(parse_err, "the handle parses");
    auto [err, chat] =
      query().attach_chat(handle, conversational_attach_chat_options{}.model(model()));
    assert_success(err, "the chat attaches");
    return chat;
  }

  ::test::utils::integration_test_guard integration{};
  couchbase::cluster cluster;
  ::test::utils::mock_llm mock;
  allowlist_entry allowlist;
  conversational_keyspace hotel;
};

// Ends the chat on every path out of a case, so failing cases do not leave chats on the server.
// The result is ignored: the case has already asserted what it needs. A paused chat has no owner
// to end it on, so it is resumed first.
class ended_on_exit
{
public:
  explicit ended_on_exit(couchbase::conversational_query_chat chat)
    : chat_{ std::move(chat) }
  {
  }
  ended_on_exit(const ended_on_exit&) = delete;
  auto operator=(const ended_on_exit&) -> ended_on_exit& = delete;

  ~ended_on_exit()
  {
    auto [err, meta] = chat_.end(conversational_end_options{}.timeout(cleanup_timeout)).get();
    if (err.ec() == errc::query::conversational_chat_currently_unavailable) {
      (void)chat_.resume(conversational_resume_options{}.timeout(cleanup_timeout)).get();
      (void)chat_.end(conversational_end_options{}.timeout(cleanup_timeout)).get();
    }
  }

private:
  // Short enough that all three operations together stay well inside the case budget, so the
  // allowlist teardown that follows still runs.
  static constexpr std::chrono::milliseconds cleanup_timeout{ 3s };

  couchbase::conversational_query_chat chat_;
};

auto
handle_json(const couchbase::conversational_query_chat& chat) -> tao::json::value
{
  auto [err, handle] = chat.handle();
  assert_success(err, "a live chat has a handle");
  return core::utils::json::parse(std::string_view{ handle.to_json() });
}

auto
owner_of(const couchbase::conversational_query_chat& chat) -> std::optional<std::string>
{
  const auto handle = handle_json(chat);
  const auto& owner = handle.at("owner");
  if (owner.is_null()) {
    return {};
  }
  return owner.get_string();
}

auto
query_node_uuids(const core::cluster& cluster) -> std::set<std::string>
{
  auto resp = management(cluster, "GET", "/pools/default");
  assert_success(resp.ctx.ec, "the node list is readable");
  std::set<std::string> uuids;
  const auto pools = core::utils::json::parse(resp.body);
  for (const auto& node : pools.at("nodes").get_array()) {
    for (const auto& service : node.at("services").get_array()) {
      if (service.get_string() == "n1ql") {
        uuids.insert(node.at("nodeUUID").get_string());
      }
    }
  }
  return uuids;
}

auto
other_query_node(const core::cluster& cluster, const std::string& owner) -> std::string
{
  const auto uuids = query_node_uuids(cluster);
  assert_true(uuids.count(owner) == 1, "the chat owner is a Query node UUID");
  for (const auto& uuid : uuids) {
    if (uuid != owner) {
      return uuid;
    }
  }
  fail("the cluster has a second Query node");
  return {};
}

auto
total_tokens(const std::optional<conversational_token_usage>& usage) -> std::uint64_t
{
  assert_true(usage.has_value() && usage->total_tokens().has_value(), "token usage is reported");
  return usage->total_tokens().value();
}

class recorded_span : public couchbase::tracing::request_span
{
public:
  recorded_span(std::string name, std::shared_ptr<couchbase::tracing::request_span> parent)
    : request_span(std::move(name), std::move(parent))
  {
  }

  void add_tag(const std::string& name, std::uint64_t /* value */) override
  {
    const std::scoped_lock lock(mutex_);
    tags_.insert(name);
  }

  void add_tag(const std::string& name, const std::string& /* value */) override
  {
    const std::scoped_lock lock(mutex_);
    tags_.insert(name);
  }

  void end() override
  {
  }

  [[nodiscard]] auto has_tag(const std::string& name) const -> bool
  {
    const std::scoped_lock lock(mutex_);
    return tags_.count(name) > 0;
  }

private:
  mutable std::mutex mutex_{};
  std::set<std::string> tags_{};
};

class recording_tracer : public couchbase::tracing::request_tracer
{
public:
  auto start_span(std::string name, std::shared_ptr<couchbase::tracing::request_span> parent)
    -> std::shared_ptr<couchbase::tracing::request_span> override
  {
    auto span = std::make_shared<recorded_span>(std::move(name), std::move(parent));
    const std::scoped_lock lock(mutex_);
    spans_.push_back(span);
    return span;
  }

  [[nodiscard]] auto spans() const -> std::vector<std::shared_ptr<recorded_span>>
  {
    const std::scoped_lock lock(mutex_);
    return spans_;
  }

private:
  mutable std::mutex mutex_{};
  std::vector<std::shared_ptr<recorded_span>> spans_{};
};

class query_nodes : public requirement
{
public:
  explicit query_nodes(std::size_t at_least)
    : at_least_{ at_least }
  {
  }

  [[nodiscard]] auto describe() const -> std::string override
  {
    return "at least " + std::to_string(at_least_) + " Query nodes";
  }

  [[nodiscard]] auto check(context& /* ctx */) const -> check_result override
  {
    std::size_t found{};
    try {
      found = count();
    } catch (const std::exception& e) {
      return check_result::unknown(e.what());
    }
    // needs::service("n1ql") precedes this requirement, so zero is a misread, not a topology.
    if (found == 0) {
      return check_result::unknown("the cluster description lists no Query node");
    }
    if (found < at_least_) {
      return check_result::missing(std::to_string(found) + " Query node(s)");
    }
    return check_result::ok();
  }

private:
  // Counted on one connection per process and kept. The framework's probes do not count nodes per
  // service. A run of the whole binary in one process, as under valgrind, would otherwise open a
  // connection per check, and those time out there; under ctest each process checks once either
  // way. A failure is not kept, so it throws again on the next check rather than reading as a
  // count.
  [[nodiscard]] static auto count() -> std::size_t
  {
    static std::mutex mutex;
    static std::optional<std::size_t> found;
    const std::scoped_lock lock(mutex);
    if (!found) {
      ::test::utils::integration_test_guard integration;
      found = integration.number_of_query_nodes();
    }
    return found.value();
  }

  std::size_t at_least_;
};

void
capability_is_advertised_on_8_5([[maybe_unused]] context& ctx)
{
  ::test::utils::integration_test_guard integration;
  std::promise<std::shared_ptr<core::topology::configuration>> barrier;
  auto f = barrier.get_future();
  integration.cluster.with_bucket_configuration(
    integration.ctx.bucket,
    [&barrier](std::error_code ec, const std::shared_ptr<core::topology::configuration>& config) {
      barrier.set_value(ec ? nullptr : config);
    });
  const auto config = f.get();
  assert_true(config != nullptr, "the bucket configuration is available");
  // Regression: an 8.5 configuration without the capability makes every chat operation fail
  // locally with feature_not_available.
  assert_true(config->capabilities.supports_conversational_query(),
              "8.5 advertises n1ql.conversationalQuery");
}

void
one_shot_generates_without_executing(context& ctx)
{
  const fixture f{ ctx };
  auto [err, result] =
    f.query()
      .query("hotels in Paris",
             { f.hotel },
             conversational_query_options{}.model(f.model()).execute(false).metrics(true))
      .get();
  assert_success(err, "the one-shot query succeeds");
  assert_eq(result.generated_statement(), std::optional<std::string>{ expected_statement });
  assert_true(result.rows_as_binary().empty(), "an unexecuted statement returns no rows");
  assert_eq(result.meta_data().generated_statement_executed(), std::optional<bool>{ false });
  assert_eq(total_tokens(result.meta_data().request_tokens()), std::uint64_t{ 18 });
  assert_eq(f.mock.requests().size(), std::size_t{ 1 }, "one model call per one-shot query");
}

void
one_shot_executes_and_returns_rows(context& ctx)
{
  const fixture f{ ctx };
  auto [err, result] = f.query()
                         .query("hotels in Paris",
                                { f.hotel },
                                conversational_query_options{}
                                  .model(f.model())
                                  .execute(true)
                                  .metrics(true)
                                  .scan_consistency(query_scan_consistency::request_plus))
                         .get();
  assert_success(err, "the one-shot query succeeds");
  assert_eq(result.generated_statement(), std::optional<std::string>{ expected_statement });
  const auto rows = result.rows_as();
  assert_false(rows.empty(), "the executed statement returns rows");
  for (const auto& row : rows) {
    assert_true(row.find("name") != nullptr, "each row carries the selected field");
  }
  assert_eq(result.meta_data().generated_statement_executed(), std::optional<bool>{ true });
}

void
one_shot_stream_exposes_statement_before_rows(context& ctx)
{
  const fixture f{ ctx };
  auto [err, stream] =
    f.query()
      .query_stream("hotels in Paris",
                    { f.hotel },
                    conversational_query_options{}.model(f.model()).execute(true).scan_consistency(
                      query_scan_consistency::request_plus))
      .get();
  assert_success(err, "the stream opens");
  // Regression: the statement is available before the first row is read, not only with the
  // trailing metadata.
  assert_eq(stream.generated_statement(), std::optional<std::string>{ expected_statement });
  std::size_t rows{};
  while (true) {
    auto [row_err, row] = stream.next().get();
    assert_success(row_err, "the stream yields rows");
    if (!row) {
      break;
    }
    ++rows;
  }
  assert_true(rows > 0, "the executed statement returns rows");
  auto [meta_err, meta] = stream.meta_data().get();
  assert_success(meta_err, "the stream ends with metadata");
}

void
a_stream_outlives_the_cluster(context& ctx)
{
  const fixture f{ ctx };
  std::optional<couchbase::cluster> cluster{ f.integration.public_cluster() };
  auto [err, stream] =
    cluster->conversational_query()
      .query_stream("hotels in Paris",
                    { f.hotel },
                    conversational_query_options{}.model(f.model()).execute(true))
      .get();
  assert_success(err, "the stream opens");
  cluster.reset();
  assert_error(stream.next().get().first, errc::network::cluster_closed, "next()");
  assert_eq(stream.generated_statement(), std::optional<std::string>{ expected_statement });
  stream.cancel();
}

// What PAUSE answers while the server is still creating QUERY_METADATA and its `_system` scope.
constexpr std::uint64_t pause_failed = 19242;

// The bound on ensure_chat_persistence as a whole, and on each request in it, before scaling.
constexpr std::chrono::milliseconds persistence_deadline{ 180s };
constexpr std::chrono::milliseconds persistence_request_timeout{ 90s };

// The budget of a case that calls ensure_chat_persistence: the fixture's and the preparation's.
constexpr std::chrono::milliseconds persistence_budget = fixture_budget + persistence_deadline;

// The server creates QUERY_METADATA and the scope chats persist into on the first PAUSE in the
// cluster. That can outlast a request timeout, and until it finishes PAUSE fails with
// pause_failed. Every case that pauses or resumes calls this first, so it holds under any order,
// filter or shard. It makes one BEGIN, PAUSE, RESUME, END round trip, repeated until the deadline
// on pause_failed and timeouts only, once per process; on a cluster that has done it, the round
// trip is quick. Any other error fails the case, because it is then PAUSE itself that is broken.
void
ensure_chat_persistence(const fixture& f)
{
  static std::mutex mutex;
  static bool ready{ false };
  const std::scoped_lock lock(mutex);
  if (ready) {
    return;
  }
  const auto budget = scaled_budget(persistence_deadline);
  const auto deadline = std::chrono::steady_clock::now() + budget;
  const auto request_timeout = [&deadline]() {
    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
      deadline - std::chrono::steady_clock::now());
    return std::max(std::min(scaled_budget(persistence_request_timeout), remaining),
                    std::chrono::milliseconds{ 1 });
  };
  std::string last_error{ "none" };
  // True on success, false on an error worth retrying; fails the case on any other error.
  const auto succeeded = [&last_error](const couchbase::error& err, const std::string& what) {
    if (!err.ec()) {
      return true;
    }
    if (err.ec() == errc::common::ambiguous_timeout ||
        err.ec() == errc::common::unambiguous_timeout || first_error_code(err) == pause_failed) {
      last_error = what + ": " + err.ec().message() + ", first_error_code " +
                   std::to_string(first_error_code(err));
      return false;
    }
    assert_success(err, what);
    return false;
  };

  const auto round_trip = [&f, &request_timeout, &succeeded]() {
    auto [begin_err, chat] =
      f.query()
        .begin_chat({ f.hotel },
                    conversational_begin_chat_options{}.model(f.model()).timeout(request_timeout()))
        .get();
    if (!succeeded(begin_err, "BEGIN")) {
      return false;
    }
    const ended_on_exit end_chat{ chat };
    auto [pause_err, paused] =
      chat.pause(conversational_pause_options{}.summarize(false).timeout(request_timeout())).get();
    if (!succeeded(pause_err, "PAUSE")) {
      return false;
    }
    auto [resume_err, resumed] =
      chat.resume(conversational_resume_options{}.timeout(request_timeout())).get();
    if (!succeeded(resume_err, "RESUME")) {
      return false;
    }
    auto [end_err, ended] = chat.end(conversational_end_options{}.timeout(request_timeout())).get();
    return succeeded(end_err, "END");
  };

  while (std::chrono::steady_clock::now() < deadline) {
    if (round_trip()) {
      ready = true;
      return;
    }
    std::this_thread::sleep_for(1s);
  }
  fail("chat persistence was not ready within " +
       std::to_string(std::chrono::duration_cast<std::chrono::seconds>(budget).count()) +
       " s; last error: " + last_error);
}

void
chat_lifecycle_begin_ask_pause_resume_ask_end(context& ctx)
{
  const fixture f{ ctx };
  ensure_chat_persistence(f);
  const auto chat = f.begin();
  const ended_on_exit end_chat{ chat };
  const auto ask = conversational_ask_options{}.metrics(true);

  auto [first_err, first] = chat.ask("hotels in Paris", ask).get();
  assert_success(first_err, "the first ask succeeds");
  const auto after_first = total_tokens(first.meta_data().chat_tokens());

  auto [second_err, second] = chat.ask("only the first one", ask).get();
  assert_success(second_err, "the second ask succeeds");
  const auto after_second = total_tokens(second.meta_data().chat_tokens());
  // Regression: chat_tokens is the running total for the chat, not the usage of one request.
  assert_true(after_second > after_first, "chat_tokens accumulates across asks");

  const auto before_pause = f.mock.requests().size();
  auto [pause_err, paused] = chat.pause(conversational_pause_options{}.summarize(true)).get();
  assert_success(pause_err, "the chat pauses");
  // The positive control for pause_without_summarize_makes_no_model_call: with summarize(true)
  // PAUSE makes exactly one model call.
  assert_eq(
    f.mock.requests().size(), before_pause + 1, "pause with summarize calls the model once");
  auto [resume_err, resumed] = chat.resume().get();
  assert_success(resume_err, "the chat resumes");

  auto [third_err, third] = chat.ask("and the second one", ask).get();
  assert_success(third_err, "the ask after resume succeeds");
  assert_true(total_tokens(third.meta_data().chat_tokens()) > after_second,
              "chat_tokens accumulates across pause and resume");

  auto [end_err, ended] = chat.end().get();
  assert_success(end_err, "the chat ends");
}

void
handle_round_trip_into_second_cluster(context& ctx)
{
  const fixture f{ ctx };
  const auto chat = f.begin();
  const ended_on_exit end_chat{ chat };
  auto [ask_err, asked] = chat.ask("hotels in Paris").get();
  assert_success(ask_err, "the ask on the first cluster succeeds");
  auto [handle_err, handle] = chat.handle();
  assert_success(handle_err, "a live chat has a handle");
  const auto json = handle.to_json();

  const auto second =
    f.integration.public_cluster(::test::utils::public_cluster_readiness::do_not_open_bucket);
  auto [parse_err, parsed] = conversational_query_chat_handle::from_json(json);
  assert_success(parse_err, "the handle parses");
  auto [attach_err, attached] = second.conversational_query().attach_chat(
    parsed, conversational_attach_chat_options{}.model(f.model()));
  assert_success(attach_err, "the chat attaches to the second cluster");
  const ended_on_exit end_attached{ attached };
  // Regression: the handle carries the owner, so the second cluster routes to the node holding the
  // chat instead of answering conversational_chat_currently_unavailable.
  auto [second_ask_err, second_asked] = attached.ask("only the first one").get();
  assert_success(second_ask_err, "the ask on the second cluster succeeds");
  auto [end_err, ended] = attached.end().get();
  assert_success(end_err, "the chat ends from the second cluster");
}

void
pause_without_summarize_makes_no_model_call(context& ctx)
{
  const fixture f{ ctx };
  ensure_chat_persistence(f);
  const auto chat = f.begin();
  const ended_on_exit end_chat{ chat };
  auto [ask_err, asked] = chat.ask("hotels in Paris").get();
  assert_success(ask_err, "the ask succeeds");
  const auto before = f.mock.requests().size();
  auto [pause_err, paused] = chat.pause(conversational_pause_options{}.summarize(false)).get();
  assert_success(pause_err, "the chat pauses");
  // Regression: summarize(false) is sent with PAUSE. The lifecycle case shows that PAUSE with
  // summarize(true) calls the model, so an unchanged count is not vacuous.
  assert_eq(f.mock.requests().size(), before, "pause without summarize calls no model");
  // A model call the mock refused would also leave the count unchanged.
  assert_true(f.mock.protocol_errors().empty(), "the mock refused no request");
}

void
ask_sends_the_chat_model_inputs(context& ctx)
{
  const fixture f{ ctx };
  const auto chat = f.begin();
  const ended_on_exit end_chat{ chat };
  auto [ask_err, asked] = chat.ask("hotels in Paris").get();
  assert_success(ask_err, "the ask succeeds");
  const auto requests = f.mock.requests();
  assert_false(requests.empty(), "the ask called the model");
  // Regression: the model given to begin_chat is kept on the chat and sent with every ask.
  assert_eq(core::utils::json::parse(requests.back()).at("model").get_string(),
            std::string{ "mock-model" });
}

void
ask_with_bogus_chat_id_is_chat_currently_unavailable(context& ctx)
{
  const fixture f{ ctx };
  const auto chat = f.begin();
  const ended_on_exit end_chat{ chat };
  auto handle = handle_json(chat);
  handle["chatId"] = "00000000-0000-0000-0000-000000000000";
  const auto bogus = f.attach(core::utils::json::generate(handle));

  auto [err, result] = bogus.ask("hotels in Paris").get();
  assert_error(err, errc::query::conversational_chat_currently_unavailable);
  assert_eq(first_error_code(err), std::uint64_t{ 19236 }, "the owner reports no such chat");
}

void
resume_while_live_keeps_owner(context& ctx)
{
  const fixture f{ ctx };
  ensure_chat_persistence(f);
  const auto chat = f.begin();
  const ended_on_exit end_chat{ chat };
  const auto owner = owner_of(chat);
  assert_true(owner.has_value(), "a begun chat has an owner");

  auto [resume_err, resumed] = chat.resume().get();
  assert_true(resume_err.ec().value() != 0, "resuming a live chat fails");
  assert_eq(first_error_code(resume_err), std::uint64_t{ 19255 }, "the chat is already active");
  // Regression: 19255 comes from the node holding the chat, so the owner must survive it.
  assert_eq(owner_of(chat), owner, "the owner is kept");

  auto [ask_err, asked] = chat.ask("hotels in Paris").get();
  assert_success(ask_err, "the ask after the failed resume succeeds");
}

void
ended_chat_rejects_operations(context& ctx)
{
  const fixture f{ ctx };
  const auto chat = f.begin();
  const ended_on_exit end_chat{ chat };
  auto [end_err, ended] = chat.end().get();
  assert_success(end_err, "the chat ends");

  // Regression: a successful end closes the chat object, so it neither sends further requests nor
  // hands out a handle that would let another cluster try.
  assert_error(chat.ask("hotels in Paris").get().first, errc::common::invalid_argument, "ask");
  assert_error(
    chat.ask_stream("hotels in Paris").get().first, errc::common::invalid_argument, "ask_stream");
  assert_error(chat.pause().get().first, errc::common::invalid_argument, "pause");
  assert_error(chat.resume().get().first, errc::common::invalid_argument, "resume");
  assert_error(chat.end().get().first, errc::common::invalid_argument, "end");
  assert_error(chat.handle().first, errc::common::invalid_argument, "handle()");
}

void
chat_operations_fail_before_8_5([[maybe_unused]] context& ctx)
{
  ::test::utils::integration_test_guard integration;
  const auto cluster =
    integration.public_cluster(::test::utils::public_cluster_readiness::do_not_open_bucket);
  auto [err, chat] =
    cluster.conversational_query()
      .begin_chat({ conversational_keyspace{ integration.ctx.bucket, "_default", "_default" } })
      .get();
  // Regression: without the n1ql.conversationalQuery capability every chat operation fails with
  // feature_not_available. attach_chat is local, so it gives a chat to try the rest on.
  assert_error(err, errc::common::feature_not_available, "begin_chat");

  auto [parse_err, handle] = conversational_query_chat_handle::from_json(
    R"({"chatId":"00000000-0000-0000-0000-000000000000","owner":null})");
  assert_success(parse_err, "the handle parses");
  auto [attach_err, attached] = cluster.conversational_query().attach_chat(handle);
  assert_success(attach_err, "attach_chat needs no server");
  assert_error(attached.ask("p").get().first, errc::common::feature_not_available, "ask");
  assert_error(
    attached.ask_stream("p").get().first, errc::common::feature_not_available, "ask_stream");
  assert_error(attached.pause().get().first, errc::common::feature_not_available, "pause");
  assert_error(attached.resume().get().first, errc::common::feature_not_available, "resume");
  assert_error(attached.end().get().first, errc::common::feature_not_available, "end");

  // One-shot query is not gated on the capability, so it reaches the server, which rejects it.
  // 7.6 rejects USING AI as a parse error; 8.0 parses it and fails with 19202.
  auto [query_err, query_result] =
    cluster.conversational_query()
      .query("p", { conversational_keyspace{ integration.ctx.bucket, "_default", "_default" } })
      .get();
  assert_true(first_error_code(query_err) != 0, "the server rejects the one-shot query");
}

void
pause_on_one_node_resume_on_another(context& ctx)
{
  const fixture f{ ctx };
  ensure_chat_persistence(f);
  const auto chat = f.begin();
  const ended_on_exit end_chat{ chat };
  const auto owner = owner_of(chat);
  assert_true(owner.has_value(), "a begun chat has an owner");
  const auto other = other_query_node(f.integration.cluster, owner.value());

  auto [ask_err, asked] = chat.ask("hotels in Paris").get();
  assert_success(ask_err, "the ask succeeds");
  auto [pause_err, paused] = chat.pause().get();
  assert_success(pause_err, "the chat pauses");
  assert_eq(owner_of(chat), std::optional<std::string>{}, "a paused chat has no owner");

  auto handle = handle_json(chat);
  handle["owner"] = other;
  const auto moved = f.attach(core::utils::json::generate(handle));
  const ended_on_exit end_moved{ moved };
  auto [resume_err, resumed] = moved.resume().get();
  assert_success(resume_err, "the chat resumes on the other node");
  // Regression: RESUME pins to the requested node and records it, so the next ask goes there.
  assert_eq(owner_of(moved), std::optional<std::string>{ other }, "the resuming node owns it");

  auto [second_ask_err, second_asked] = moved.ask("only the first one").get();
  assert_success(second_ask_err, "the ask on the new owner succeeds");
  auto [end_err, ended] = moved.end().get();
  assert_success(end_err, "the chat ends");
}

void
ask_to_non_owner_is_chat_currently_unavailable(context& ctx)
{
  const fixture f{ ctx };
  const auto chat = f.begin();
  const ended_on_exit end_chat{ chat };
  const auto owner = owner_of(chat);
  assert_true(owner.has_value(), "a begun chat has an owner");

  auto handle = handle_json(chat);
  handle["owner"] = other_query_node(f.integration.cluster, owner.value());
  const auto misrouted = f.attach(core::utils::json::generate(handle));
  auto [err, result] = misrouted.ask("hotels in Paris").get();
  // Regression: a chat lives in the memory of one Query node; any other node answers 19236.
  assert_error(err, errc::query::conversational_chat_currently_unavailable);
  assert_eq(first_error_code(err), std::uint64_t{ 19236 }, "the other node has no such chat");
}

void
operation_span_parents_the_dispatch_span(context& ctx)
{
  auto tracer = std::make_shared<recording_tracer>();
  const fixture f{ ctx, tracer };
  const auto parent = tracer->start_span("parent", nullptr);
  auto [err, result] =
    f.query()
      .query("hotels in Paris",
             { f.hotel },
             conversational_query_options{}.model(f.model()).execute(false).parent_span(parent))
      .get();
  assert_success(err, "the one-shot query succeeds");
  {
    const auto chat = f.begin();
    const ended_on_exit end_chat{ chat };
    auto [ask_err, asked] = chat.ask("hotels in Paris").get();
    assert_success(ask_err, "the ask succeeds");
  }

  std::size_t conversational{};
  for (const auto& span : tracer->spans()) {
    if (span->name().rfind("conversational_query", 0) == 0) {
      ++conversational;
      // Regression: the prompt is sent as the statement, so an operation span must not carry it.
      assert_false(span->has_tag(core::tracing::attributes::op::query_statement), span->name());
      assert_false(span->has_tag("db.statement"), span->name());
    }
  }
  assert_true(conversational >= 4, "one-shot, begin_chat, ask and end each record a span");

  std::shared_ptr<couchbase::tracing::request_span> operation{};
  for (const auto& span : tracer->spans()) {
    if (span->name() == "conversational_query" && span->parent() == parent) {
      operation = span;
    }
  }
  assert_true(operation != nullptr, "the operation span is a child of parent_span");
  bool dispatched{ false };
  for (const auto& span : tracer->spans()) {
    dispatched =
      dispatched || (span->name() == "dispatch_to_server" && span->parent() == operation);
  }
  // Regression: the operation span must reach the HTTP request, or the dispatch span is a root.
  assert_true(dispatched, "the dispatch span is a child of the operation span");
}
} // namespace

auto
tests() -> test_suite
{
  const server_version v8_5{ 8, 5, 0 };
  const std::vector<requirement_ptr> on_8_5{ needs::real_cluster(),
                                             needs::cluster_version(v8_5),
                                             needs::service("n1ql") };
  auto enterprise = on_8_5;
  enterprise.push_back(needs::edition(server_edition::enterprise));
  auto cross_node = on_8_5;
  cross_node.push_back(std::make_shared<query_nodes>(2));
  auto cross_node_enterprise = enterprise;
  cross_node_enterprise.push_back(std::make_shared<query_nodes>(2));
  const std::vector<requirement_ptr> before_8_5{ needs::real_cluster(),
                                                 needs::cluster_version({ 0, 0, 0 }, v8_5) };

  return {
    suite_name,
    {
      { CASE(capability_is_advertised_on_8_5), on_8_5, timeout::integration },
      { CASE(one_shot_generates_without_executing), on_8_5, fixture_budget },
      { CASE(one_shot_executes_and_returns_rows), on_8_5, fixture_budget },
      { CASE(one_shot_stream_exposes_statement_before_rows), on_8_5, fixture_budget },
      { CASE(a_stream_outlives_the_cluster), on_8_5, fixture_budget },
      { CASE(chat_lifecycle_begin_ask_pause_resume_ask_end), enterprise, persistence_budget },
      { CASE(handle_round_trip_into_second_cluster), on_8_5, fixture_budget },
      { CASE(pause_without_summarize_makes_no_model_call), enterprise, persistence_budget },
      { CASE(ask_sends_the_chat_model_inputs), on_8_5, fixture_budget },
      { CASE(ask_with_bogus_chat_id_is_chat_currently_unavailable), on_8_5, fixture_budget },
      { CASE(resume_while_live_keeps_owner), enterprise, persistence_budget },
      { CASE(ended_chat_rejects_operations), on_8_5, fixture_budget },
      { CASE(chat_operations_fail_before_8_5), before_8_5, timeout::integration },
      { CASE(pause_on_one_node_resume_on_another), cross_node_enterprise, persistence_budget },
      { CASE(ask_to_non_owner_is_chat_currently_unavailable), cross_node, fixture_budget },
      { CASE(operation_span_parents_the_dispatch_span), on_8_5, fixture_budget },
    },
  };
}
} // namespace couchbase::test
