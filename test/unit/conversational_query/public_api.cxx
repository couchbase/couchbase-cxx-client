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
#include "framework/test_registry.hxx"

#include "framework/errors.hxx"

#include "core/cluster.hxx"
#include "core/conversational_query/encoding.hxx"
#include "core/conversational_query/stream.hxx"
#include "core/conversational_query/types.hxx"
#include "core/conversational_query/types_fmt.hxx"
#include "core/impl/chat_state.hxx"
#include "core/impl/conversational_query.hxx"
#include "core/impl/internal_conversational_stream_result.hxx"
#include "core/impl/observability_recorder.hxx"
#include "core/query_stream.hxx"
#include "core/tracing/tracer_wrapper.hxx"
#include "core/utils/json.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/codec/tao_json_serializer.hxx>
#include <couchbase/conversational_query.hxx>
#include <couchbase/conversational_query_chat.hxx>
#include <couchbase/error_codes.hxx>
#include <couchbase/tracing/request_span.hxx>
#include <couchbase/tracing/request_tracer.hxx>

#include <asio/io_context.hpp>

#include <spdlog/fmt/bundled/core.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <future>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <system_error>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace couchbase
{
// Defined in core/impl/public_cluster.cxx for unit tests: a cluster that is never opened.
auto
make_unopened_cluster(std::string connection_string) -> cluster;
} // namespace couchbase

namespace couchbase::test
{
namespace
{
namespace cq = couchbase::core::conversational_query;
using couchbase::core::impl::chat_state;
using couchbase::core::impl::conversational_query_impl;
using namespace std::chrono_literals;

const std::string chat_id = "95272400-bfbe-433a-9f2b-0e518aa714b5";

auto
public_handle(const std::string& owner) -> couchbase::conversational_query_chat_handle
{
  auto [err, handle] = couchbase::conversational_query_chat_handle::from_json(
    fmt::format(R"({{"chatId":"{}","owner":"{}"}})", chat_id, owner));
  assert_success(err, "the handle parses");
  return handle;
}

// A conversational_query over a core cluster that is never opened. A request that reached the core
// would wait for the open until its deadline, so a result within the wait bound came from the
// public layer.
struct unopened {
  asio::io_context io{};
  couchbase::core::cluster core{ io };

  auto impl(bool couchbase2 = false,
            std::shared_ptr<couchbase::core::tracing::tracer_wrapper> tracer = {})
    -> std::shared_ptr<conversational_query_impl>
  {
    return std::make_shared<conversational_query_impl>(core, couchbase2, std::move(tracer));
  }
};

class recorded_span : public couchbase::tracing::request_span
{
public:
  recorded_span(std::string name, std::shared_ptr<couchbase::tracing::request_span> parent)
    : request_span(std::move(name), std::move(parent))
  {
  }

  void add_tag(const std::string& /* name */, std::uint64_t /* value */) override
  {
  }

  void add_tag(const std::string& /* name */, const std::string& /* value */) override
  {
  }

  void end() override
  {
    ended = true;
  }

  bool ended{ false };
};

class recording_tracer : public couchbase::tracing::request_tracer
{
public:
  auto start_span(std::string name, std::shared_ptr<couchbase::tracing::request_span> parent)
    -> std::shared_ptr<couchbase::tracing::request_span> override
  {
    auto span = std::make_shared<recorded_span>(std::move(name), std::move(parent));
    spans.push_back(span);
    return span;
  }

  std::vector<std::shared_ptr<recorded_span>> spans{};
};

auto
raw_text(const couchbase::core::json_string& value) -> std::string
{
  return couchbase::core::utils::json::generate(couchbase::core::utils::json::parse(value));
}

template<typename T>
auto
ready(std::future<T>& f) -> T
{
  assert_true(f.wait_for(1s) == std::future_status::ready, "completes without I/O");
  return f.get();
}

void
options_map_to_core_request([[maybe_unused]] context& ctx)
{
  const auto model = conversational_model_options{}
                       .provider("openai")
                       .name("gpt-4o")
                       .endpoint("https://llm.example")
                       .output_token_limit(512)
                       .moderation(true)
                       .raw("temperature", 0.5);

  {
    const auto options = conversational_query_options{}
                           .model(model)
                           .credential(conversational_model_credential::api_key("k"))
                           .hint("hotels")
                           .execute(true)
                           .output(conversational_output::js_udf)
                           .use_knowledge(false)
                           .scan_consistency(query_scan_consistency::request_plus)
                           .scan_wait(5ms)
                           .use_replica(true)
                           .client_context_id("ccid")
                           .metrics(true)
                           .profile(query_profile::timings)
                           .raw("max_parallelism", 3)
                           .timeout(1234ms);
    const auto request = core::impl::build_request("p", {}, options.build(), nullptr);
    assert_eq(request.prompt, std::string{ "p" });
    assert_true(request.model.model.has_value(), "model is set");
    const auto& m = request.model.model.value();
    assert_eq(m.provider, std::optional<std::string>{ "openai" });
    assert_eq(m.name, std::optional<std::string>{ "gpt-4o" });
    assert_eq(m.endpoint, std::optional<std::string>{ "https://llm.example" });
    assert_eq(m.output_token_limit, std::optional<std::uint64_t>{ 512 });
    assert_eq(m.moderation, std::optional<bool>{ true });
    assert_eq(raw_text(m.raw.at("temperature")), std::string{ "0.5" });
    assert_true(request.model.credential.has_value(), "credential is set");
    const auto* key = std::get_if<cq::api_key_credential>(&request.model.credential.value());
    assert_true(key != nullptr, "api key credential");
    assert_eq(key->key, std::string{ "k" });
    assert_eq(request.hint, std::optional<std::string>{ "hotels" });
    assert_eq(request.execute, std::optional<bool>{ true });
    assert_true(request.output_kind == cq::output::js_udf, "output");
    assert_eq(request.use_knowledge, std::optional<bool>{ false });
    assert_true(request.controls.scan_consistency == query_scan_consistency::request_plus,
                "scan consistency");
    assert_true(request.controls.scan_wait == std::optional{ 5ms }, "scan wait");
    assert_eq(request.controls.use_replica, std::optional<bool>{ true });
    assert_eq(request.controls.client_context_id, std::optional<std::string>{ "ccid" });
    assert_true(request.controls.metrics, "metrics");
    assert_true(request.controls.profile == query_profile::timings, "profile");
    assert_eq(raw_text(request.controls.raw.at("max_parallelism")), std::string{ "3" });
    assert_true(request.controls.timeout == std::optional{ 1234ms }, "timeout");
  }
  {
    const auto request =
      core::impl::build_request("p", {}, conversational_query_options{}.build(), nullptr);
    assert_true(!request.model.model.has_value(), "unset model is omitted");
    assert_true(!request.model.credential.has_value(), "unset credential is omitted");
    assert_true(!request.hint && !request.execute && !request.output_kind && !request.use_knowledge,
                "unset prompt options are omitted");
    assert_true(!request.controls.metrics, "metrics default to false");
    assert_true(!request.controls.timeout.has_value(), "unset timeout is omitted");
  }
  {
    const auto capella = core::impl::build_model_inputs(
      conversational_attach_chat_options{}
        .credential(conversational_model_credential::capella("a@example.com", "pw", "org"))
        .build());
    const auto* c = std::get_if<cq::capella_credential>(&capella.credential.value());
    assert_true(c != nullptr, "capella credential");
    assert_eq(c->email, std::string{ "a@example.com" });
    assert_eq(c->password, std::string{ "pw" });
    assert_eq(c->organization_id, std::string{ "org" });
    const auto store = core::impl::build_model_inputs(
      conversational_begin_chat_options{}
        .credential(conversational_model_credential::credential_store("cred-1"))
        .model(model)
        .build());
    const auto* s = std::get_if<cq::credential_store_credential>(&store.credential.value());
    assert_true(s != nullptr, "credential store credential");
    assert_eq(s->name, std::string{ "cred-1" });
    assert_eq(store.model.value().provider, std::optional<std::string>{ "openai" });
  }
  {
    const auto request = core::impl::build_request({},
                                                   conversational_begin_chat_options{}
                                                     .inactivity_timeout(2h)
                                                     .use_knowledge(true)
                                                     .timeout(7s)
                                                     .build(),
                                                   nullptr);
    assert_true(request.inactivity_timeout == std::optional<std::chrono::milliseconds>{ 2h },
                "inactivity timeout");
    assert_eq(request.use_knowledge, std::optional<bool>{ true });
    assert_true(request.controls.timeout == std::optional<std::chrono::milliseconds>{ 7s },
                "begin timeout");
  }
  const cq::chat_handle handle{ chat_id, "n-1" };
  cq::model_inputs inputs{};
  inputs.credential = cq::api_key_credential{ "k" };
  {
    const mutation_state state{};
    const auto request = core::impl::build_request(handle,
                                                   inputs,
                                                   "q",
                                                   conversational_ask_options{}
                                                     .hint("h")
                                                     .execute(false)
                                                     .output(conversational_output::fts_sqlpp)
                                                     .consistent_with(state)
                                                     .metrics(true)
                                                     .timeout(3s)
                                                     .build(),
                                                   nullptr);
    assert_eq(request.handle.chat_id, chat_id);
    assert_eq(request.handle.owner, std::optional<std::string>{ "n-1" });
    assert_eq(request.prompt, std::string{ "q" });
    assert_true(request.model.credential.has_value(), "ask carries the chat's model inputs");
    assert_eq(request.hint, std::optional<std::string>{ "h" });
    assert_eq(request.execute, std::optional<bool>{ false });
    assert_true(request.output_kind == cq::output::fts_sqlpp, "ask output");
    assert_true(!request.controls.scan_consistency.has_value(), "consistent_with clears it");
    assert_true(request.controls.metrics, "ask metrics");
    assert_true(request.controls.timeout == std::optional<std::chrono::milliseconds>{ 3s },
                "ask timeout");
  }
  {
    const auto request = core::impl::build_request(
      handle, inputs, conversational_pause_options{}.summarize(false).timeout(4s).build(), nullptr);
    assert_eq(request.summarize, std::optional<bool>{ false });
    assert_true(request.model.credential.has_value(), "pause carries the chat's model inputs");
    assert_true(request.controls.timeout == std::optional<std::chrono::milliseconds>{ 4s },
                "pause timeout");
  }
  {
    const auto resume = core::impl::build_request(
      handle, conversational_resume_options{}.timeout(5s).build(), nullptr);
    assert_true(resume.controls.timeout == std::optional<std::chrono::milliseconds>{ 5s },
                "resume timeout");
    const auto end =
      core::impl::build_request(handle, conversational_end_options{}.timeout(6s).build(), nullptr);
    assert_true(end.controls.timeout == std::optional<std::chrono::milliseconds>{ 6s },
                "end timeout");
    assert_eq(end.handle.owner, std::optional<std::string>{ "n-1" });
  }
}

void
attach_chat_is_local_and_validates([[maybe_unused]] context& ctx)
{
  unopened u{};
  const couchbase::conversational_query cq_api{ u.impl() };
  const auto capella = conversational_model_credential::capella("a@example.com", "pw", "org");

  auto [bad, unused] =
    cq_api.attach_chat(public_handle("n-1"),
                       conversational_attach_chat_options{}
                         .model(conversational_model_options{}.endpoint("https://llm.example"))
                         .credential(capella));
  assert_error(bad, errc::common::invalid_argument, "the Capella path rejects an endpoint");

  auto [err, chat] = cq_api.attach_chat(public_handle("n-1"),
                                        conversational_attach_chat_options{}
                                          .model(conversational_model_options{}.provider("openai"))
                                          .credential(capella));
  assert_success(err, "a valid model attaches");
  auto [handle_err, handle] = chat.handle();
  assert_success(handle_err, "the attached chat has a handle");
  assert_eq(handle.to_json(), public_handle("n-1").to_json());
}

void
ended_chat_rejects_operations_and_handle([[maybe_unused]] context& ctx)
{
  auto state = std::make_shared<chat_state>(cq::chat_handle{ chat_id, "n-1" }, cq::model_inputs{});
  assert_success(state->snapshot().first, "an open chat snapshots");
  state->close();
  assert_error(state->snapshot().first, errc::common::invalid_argument, "closed");

  unopened u{};
  const couchbase::conversational_query_chat chat{ u.impl(), state };
  assert_error(chat.handle().first, errc::common::invalid_argument, "handle()");
  auto ask = chat.ask("p", conversational_ask_options{}.timeout(10s));
  assert_error(ready(ask).first, errc::common::invalid_argument, "ask");
  auto ask_stream = chat.ask_stream("p", conversational_ask_options{}.timeout(10s));
  assert_error(ready(ask_stream).first, errc::common::invalid_argument, "ask_stream");
  auto pause = chat.pause(conversational_pause_options{}.timeout(10s));
  assert_error(ready(pause).first, errc::common::invalid_argument, "pause");
  auto resume = chat.resume(conversational_resume_options{}.timeout(10s));
  assert_error(ready(resume).first, errc::common::invalid_argument, "resume");
  auto end = chat.end(conversational_end_options{}.timeout(10s));
  assert_error(ready(end).first, errc::common::invalid_argument, "end");
}

void
concurrent_operations_on_one_chat_are_race_free([[maybe_unused]] context& ctx)
{
  chat_state state{ cq::chat_handle{ chat_id, std::nullopt }, cq::model_inputs{} };
  constexpr std::size_t threads = 8;
  std::set<std::string> applied{};
  std::atomic_bool torn{ false };
  std::vector<std::thread> workers{};
  workers.reserve(threads);
  for (std::size_t i = 0; i < threads; ++i) {
    applied.insert(fmt::format("owner-{}", i));
    workers.emplace_back([&state, &torn, i] {
      for (int n = 0; n < 1000; ++n) {
        auto [ec, snapshot] = state.snapshot();
        if (ec || snapshot.first.chat_id != chat_id) {
          torn = true;
        }
        state.apply(snapshot.first, cq::chat_handle{ chat_id, fmt::format("owner-{}", i) });
      }
    });
  }
  for (auto& worker : workers) {
    worker.join();
  }
  assert_true(!torn, "every snapshot is open and carries the chat id");
  auto [ec, snapshot] = state.snapshot();
  assert_success(ec, "the chat is open");
  assert_eq(snapshot.first.chat_id, chat_id);
  assert_true(snapshot.first.owner.has_value() && applied.count(snapshot.first.owner.value()) == 1,
              "the final owner is one of the applied values");
}

void
a_failed_completion_keeps_a_concurrent_change([[maybe_unused]] context& ctx)
{
  const cq::chat_handle a{ chat_id, "a" };
  const cq::chat_handle b{ chat_id, "b" };
  const cq::chat_handle none{ chat_id, std::nullopt };
  chat_state state{ a, cq::model_inputs{} };
  auto owner = [&state] {
    return state.snapshot().second.first.owner;
  };

  state.apply(a, b);
  assert_eq(owner(), std::optional<std::string>{ "b" });
  // An operation that started from `a` and failed reports `a` unchanged.
  state.apply(a, a);
  assert_eq(owner(), std::optional<std::string>{ "b" });
  // An operation that started from `a` and changed it completes last, so its outcome is kept.
  state.apply(a, none);
  assert_true(!owner().has_value(), "the last completion that changed the handle wins");
}

void
attach_does_not_inherit_model([[maybe_unused]] context& ctx)
{
  unopened u{};
  const couchbase::conversational_query cq_api{ u.impl() };
  auto [err_a, first] =
    cq_api.attach_chat(public_handle("n-1"),
                       conversational_attach_chat_options{}
                         .model(conversational_model_options{}.provider("openai").name("gpt-4o"))
                         .credential(conversational_model_credential::api_key("k")));
  assert_success(err_a, "first attach");
  auto [handle_err, handle] = first.handle();
  assert_success(handle_err, "first handle");

  auto [err_b, bare] = cq_api.attach_chat(handle);
  assert_success(err_b, "attach without a model");
  auto [snap_err, snap] = core::impl::chat_access::state(bare)->snapshot();
  assert_success(snap_err, "snapshot");
  const auto bare_ask = core::impl::build_request(
    snap.first, snap.second, "q", conversational_ask_options{}.build(), nullptr);
  assert_true(!bare_ask.model.model.has_value() && !bare_ask.model.credential.has_value(),
              "no model or credential is inherited");

  auto [err_c, other] = cq_api.attach_chat(handle,
                                           conversational_attach_chat_options{}.model(
                                             conversational_model_options{}.provider("anthropic")));
  assert_success(err_c, "attach with another model");
  auto [other_err, other_snap] = core::impl::chat_access::state(other)->snapshot();
  assert_success(other_err, "snapshot");
  const auto other_ask = core::impl::build_request(
    other_snap.first, other_snap.second, "q", conversational_ask_options{}.build(), nullptr);
  assert_eq(other_ask.model.model.value().provider, std::optional<std::string>{ "anthropic" });
  assert_true(!other_ask.model.model.value().name.has_value(), "the first chat's name is not sent");
  assert_true(!other_ask.model.credential.has_value(), "the first chat's credential is not sent");
}

void
public_types_format_without_secrets([[maybe_unused]] context& ctx)
{
  const std::vector<std::string> secrets{
    "s3cret-password", "s3cret-key", "s3cret-raw", "s3cret-endpoint"
  };
  auto assert_clean = [&secrets](const std::string& text, std::string_view what) {
    for (const auto& secret : secrets) {
      assert_true(text.find(secret) == std::string::npos, what);
    }
  };

  const auto model = conversational_model_options{}
                       .provider("openai")
                       .endpoint("https://s3cret-endpoint.example")
                       .raw("extra", std::string{ "s3cret-raw" });
  for (const auto& credential :
       { conversational_model_credential::capella("a@example.com", "s3cret-password", "org"),
         conversational_model_credential::api_key("s3cret-key") }) {
    const auto request = core::impl::build_request(
      "p", {}, conversational_query_options{}.model(model).credential(credential).build(), nullptr);
    assert_clean(fmt::format("{}", request.model.credential.value()), "credential");
    assert_clean(fmt::format("{}", request.model.model.value()), "model options");

    unopened u{};
    const couchbase::conversational_query cq_api{ u.impl() };
    auto [attach_err, chat] =
      cq_api.attach_chat(public_handle("n-1"),
                         conversational_attach_chat_options{}
                           .model(conversational_model_options{}.provider("openai"))
                           .credential(credential));
    assert_success(attach_err, "attach");
    auto [handle_err, handle] = chat.handle();
    assert_success(handle_err, "handle");
    assert_clean(handle.to_json(), "the handle carries no credential");
    assert_true(handle.to_json().find("openai") == std::string::npos,
                "the handle carries no model");
  }
}

void
couchbase2_accessor_refuses_every_operation([[maybe_unused]] context& ctx)
{
  auto cluster = couchbase::make_unopened_cluster("couchbase2://127.0.0.1");
  const auto cq_api = cluster.conversational_query();
  const auto expected = errc::common::feature_not_available;

  auto query = cq_api.query("p", {}, conversational_query_options{}.timeout(10s));
  assert_error(ready(query).first, expected, "query");
  auto query_backtick = cq_api.query("p",
                                     { conversational_keyspace{ "`travel-sample`", "s", "c" } },
                                     conversational_query_options{}.timeout(10s));
  assert_error(ready(query_backtick).first, expected, "query with backtick on couchbase2");
  auto query_stream = cq_api.query_stream("p", {}, conversational_query_options{}.timeout(10s));
  assert_error(ready(query_stream).first, expected, "query_stream");
  auto begin = cq_api.begin_chat({}, conversational_begin_chat_options{}.timeout(10s));
  assert_error(ready(begin).first, expected, "begin_chat");
  assert_error(cq_api.attach_chat(public_handle("n-1")).first, expected, "attach_chat");

  // A chat cannot be obtained from this accessor, so one is built over a couchbase2 impl.
  unopened u{};
  const couchbase::conversational_query_chat chat{
    u.impl(true),
    std::make_shared<chat_state>(cq::chat_handle{ chat_id, "n-1" }, cq::model_inputs{})
  };
  auto ask = chat.ask("p", conversational_ask_options{}.timeout(10s));
  assert_error(ready(ask).first, expected, "ask");
  auto ask_stream = chat.ask_stream("p", conversational_ask_options{}.timeout(10s));
  assert_error(ready(ask_stream).first, expected, "ask_stream");
  auto pause = chat.pause(conversational_pause_options{}.timeout(10s));
  assert_error(ready(pause).first, expected, "pause");
  auto resume = chat.resume(conversational_resume_options{}.timeout(10s));
  assert_error(ready(resume).first, expected, "resume");
  auto end = chat.end(conversational_end_options{}.timeout(10s));
  assert_error(ready(end).first, expected, "end");
}

void
an_empty_keyspace_list_fails_before_the_open([[maybe_unused]] context& ctx)
{
  unopened u{};
  const couchbase::conversational_query cq_api{ u.impl() };
  const auto expected = errc::common::invalid_argument;

  auto query = cq_api.query("p", {}, conversational_query_options{}.timeout(10s));
  assert_error(ready(query).first, expected, "query");
  auto query_stream = cq_api.query_stream("p", {}, conversational_query_options{}.timeout(10s));
  assert_error(ready(query_stream).first, expected, "query_stream");
  auto begin = cq_api.begin_chat({}, conversational_begin_chat_options{}.timeout(10s));
  assert_error(ready(begin).first, expected, "begin_chat");
}

void
invalid_keyspace_names_fail_before_the_open([[maybe_unused]] context& ctx)
{
  unopened u{};
  const couchbase::conversational_query cq_api{ u.impl() };
  const auto expected = errc::common::invalid_argument;
  const std::vector<conversational_keyspace> invalid{
    conversational_keyspace{ "b`k", "s", "c" },
    conversational_keyspace{ "b", "s`1", "c" },
    conversational_keyspace{ "b", "s", "c`1" },
    conversational_keyspace{ "`travel-sample`", "inventory", "hotel" },
    conversational_keyspace{ "", "s", "c" },
    conversational_keyspace{ "b", "", "c" },
    conversational_keyspace{ "b", "s", "" },
  };
  for (const auto& ks : invalid) {
    auto query = cq_api.query("p", { ks }, conversational_query_options{}.timeout(10s));
    assert_error(ready(query).first, expected, "query");
    auto query_stream =
      cq_api.query_stream("p", { ks }, conversational_query_options{}.timeout(10s));
    assert_error(ready(query_stream).first, expected, "query_stream");
    auto begin = cq_api.begin_chat({ ks }, conversational_begin_chat_options{}.timeout(10s));
    assert_error(ready(begin).first, expected, "begin_chat");
  }
}

void
scoped_query_rejects_backticks_before_the_open([[maybe_unused]] context& ctx)
{
  auto cluster = couchbase::make_unopened_cluster("couchbase://127.0.0.1");
  const auto expected = errc::common::invalid_argument;
  for (const auto& [bucket, scope] : std::vector<std::pair<std::string, std::string>>{
         { "b`1", "s" },
         { "b", "s`1" },
         { "`travel-sample`", "inventory" },
         { "", "s" },
         { "b", "" },
       }) {
    auto query =
      cluster.bucket(bucket).scope(scope).query("SELECT 1", query_options{}.timeout(10s));
    assert_error(ready(query).first, expected, "scope.query");
    auto stream =
      cluster.bucket(bucket).scope(scope).query_stream("SELECT 1", query_options{}.timeout(10s));
    assert_error(ready(stream).first, expected, "scope.query_stream");
  }
}

void
keyspace_from_names_and_from_collection_encode_alike([[maybe_unused]] context& ctx)
{
  auto cluster = couchbase::make_unopened_cluster("couchbase://127.0.0.1");
  const auto from_names =
    core::impl::build_request("p",
                              { conversational_keyspace{ "tenant.eu", "s", "c" } },
                              conversational_query_options{}.build(),
                              nullptr);
  const auto from_collection =
    core::impl::build_request("p",
                              { conversational_keyspace::from_collection(
                                cluster.bucket("tenant.eu").scope("s").collection("c")) },
                              conversational_query_options{}.build(),
                              nullptr);
  assert_eq(from_names.keyspaces.size(), std::size_t{ 1 });
  assert_eq(from_names.keyspaces[0].bucket, std::string{ "tenant.eu" });
  assert_eq(from_names.keyspaces[0].scope, std::string{ "s" });
  assert_eq(from_names.keyspaces[0].collection, std::string{ "c" });

  const auto names_body = cq::encode(from_names, "ccid", 30s);
  const auto collection_body = cq::encode(from_collection, "ccid", 30s);
  assert_success(names_body.first, "the keyspace built from names encodes");
  assert_success(collection_body.first, "the keyspace built from a collection encodes");
  assert_eq(names_body.second, collection_body.second, "both keyspaces encode the same request");
  assert_true(names_body.second.find(R"(\"`tenant.eu`.`s`.`c`\")") != std::string::npos,
              "the dotted bucket name is one quoted name");
}
void
attach_chat_rejects_an_empty_handle([[maybe_unused]] context& ctx)
{
  unopened u{};
  const couchbase::conversational_query cq_api{ u.impl() };
  assert_error(cq_api.attach_chat(couchbase::conversational_query_chat_handle{}).first,
               errc::common::invalid_argument,
               "a handle without a chat id");
}

void
local_rejections_record_a_span([[maybe_unused]] context& ctx)
{
  auto tracer = std::make_shared<recording_tracer>();
  auto wrapper = couchbase::core::tracing::tracer_wrapper::create(tracer, nullptr);
  const auto parent = tracer->start_span("parent", nullptr);
  unopened u{};

  const couchbase::conversational_query local{ u.impl(false, wrapper) };
  auto query = local.query(
    "p",
    { conversational_keyspace{ "b", "s", "c" } },
    conversational_query_options{}
      .model(conversational_model_options{}.endpoint("https://llm.example"))
      .credential(conversational_model_credential::capella("a@example.com", "pw", "org"))
      .parent_span(parent));
  assert_error(ready(query).first, errc::common::invalid_argument, "validation failure");

  const couchbase::conversational_query_chat closed{
    u.impl(false, wrapper),
    std::make_shared<chat_state>(cq::chat_handle{ chat_id, "n-1" }, cq::model_inputs{})
  };
  couchbase::core::impl::chat_access::state(closed)->close();
  auto ask = closed.ask("p", conversational_ask_options{}.parent_span(parent));
  assert_error(ready(ask).first, errc::common::invalid_argument, "closed chat");

  const couchbase::conversational_query refused{ u.impl(true, wrapper) };
  auto begin = refused.begin_chat({}, conversational_begin_chat_options{}.parent_span(parent));
  assert_error(ready(begin).first, errc::common::feature_not_available, "couchbase2");

  const std::vector<std::string> expected{
    "parent", "conversational_query", "conversational_query_ask", "conversational_query_begin_chat"
  };
  assert_eq(tracer->spans.size(), expected.size());
  for (std::size_t i = 1; i < expected.size(); ++i) {
    const auto& span = tracer->spans[i];
    assert_eq(span->name(), expected[i]);
    assert_true(span->ended, "the operation span is ended");
    assert_true(span->parent() == parent, "the operation span is a child of parent_span");
  }
}

void
build_request_carries_the_operation_span([[maybe_unused]] context& ctx)
{
  const auto span = std::make_shared<recorded_span>("op", nullptr);
  const cq::chat_handle handle{ chat_id, "n-1" };
  assert_true(core::impl::build_request("p", {}, conversational_query_options{}.build(), span)
                  .controls.parent_span == span,
              "one-shot");
  assert_true(core::impl::build_request({}, conversational_begin_chat_options{}.build(), span)
                  .controls.parent_span == span,
              "begin");
  assert_true(core::impl::build_request(handle, {}, "q", conversational_ask_options{}.build(), span)
                  .controls.parent_span == span,
              "ask");
  assert_true(core::impl::build_request(handle, {}, conversational_pause_options{}.build(), span)
                  .controls.parent_span == span,
              "pause");
  assert_true(core::impl::build_request(handle, conversational_resume_options{}.build(), span)
                  .controls.parent_span == span,
              "resume");
  assert_true(core::impl::build_request(handle, conversational_end_options{}.build(), span)
                  .controls.parent_span == span,
              "end");
}

void
stream_rows_are_conversational_rows([[maybe_unused]] context& ctx)
{
  static_assert(std::is_same_v<decltype(std::declval<conversational_stream_result>().next().get()),
                               std::pair<couchbase::error, std::optional<conversational_row>>>);
  auto [err, row] = conversational_stream_result{}.next().get();
  assert_success(err, "an empty result ends cleanly");
  assert_true(!row.has_value(), "an empty result has no rows");
}
void
a_handler_may_reenter_the_result_after_cancel([[maybe_unused]] context& ctx)
{
  asio::io_context io;
  couchbase::core::operations::query_response::query_meta_data meta{};
  meta.status = "success";
  auto internal = std::make_shared<couchbase::internal_conversational_stream_result>(
    cq::stream{ couchbase::core::query_stream{ io, std::vector<std::string>{ R"({"a":1})" }, meta },
                std::nullopt,
                {} },
    nullptr);
  internal->cancel();

  // Regression: the terminal was re-delivered with the result's lock held, so a handler that
  // touched the same result deadlocked.
  std::optional<couchbase::error> inner{};
  std::optional<couchbase::error> reported{};
  internal->next([&](couchbase::error /* err */, std::optional<conversational_row> /* row */) {
    internal->next([&](couchbase::error err, std::optional<conversational_row> /* row */) {
      inner = std::move(err);
    });
    reported = internal->meta_data().get().first;
  });
  assert_true(inner.has_value(), "the nested next() completes");
  assert_error(inner.value(), errc::common::request_canceled, "the nested next()");
  assert_true(reported.has_value(), "meta_data() completes inside the handler");
  assert_error(reported.value(), errc::common::request_canceled, "meta_data()");
}

void
fallback_tracer_outlives_the_recorder([[maybe_unused]] context& ctx)
{
  unopened u{};
  // The core never opened, so it has no tracer and the recorder uses the no-op fallback.
  const auto recorder = u.impl()->recorder("conversational_query", nullptr);
  const auto child = recorder->record_suboperation("child");
  assert_true(child->operation_span() != nullptr, "the suboperation has a span");
  assert_true(recorder->create_request_encoding_span() != nullptr, "the encoding span is created");
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(options_map_to_core_request), {}, timeout::instant },
      { CASE(attach_chat_is_local_and_validates), {}, timeout::fast },
      { CASE(ended_chat_rejects_operations_and_handle), {}, timeout::network },
      { CASE(concurrent_operations_on_one_chat_are_race_free), {}, timeout::fast },
      { CASE(a_failed_completion_keeps_a_concurrent_change), {}, timeout::instant },
      { CASE(attach_does_not_inherit_model), {}, timeout::fast },
      { CASE(public_types_format_without_secrets), {}, timeout::network },
      // Starts and stops a public cluster's I/O thread.
      { CASE(couchbase2_accessor_refuses_every_operation), {}, timeout::network },
      { CASE(an_empty_keyspace_list_fails_before_the_open), {}, timeout::fast },
      { CASE(invalid_keyspace_names_fail_before_the_open), {}, timeout::fast },
      { CASE(scoped_query_rejects_backticks_before_the_open), {}, timeout::network },
      { CASE(keyspace_from_names_and_from_collection_encode_alike), {}, timeout::network },
      { CASE(attach_chat_rejects_an_empty_handle), {}, timeout::fast },
      { CASE(local_rejections_record_a_span), {}, timeout::fast },
      { CASE(build_request_carries_the_operation_span), {}, timeout::instant },
      { CASE(stream_rows_are_conversational_rows), {}, timeout::instant },
      { CASE(fallback_tracer_outlives_the_recorder), {}, timeout::instant },
      { CASE(a_handler_may_reenter_the_result_after_cancel), {}, timeout::fast },
    },
  };
}
} // namespace couchbase::test
