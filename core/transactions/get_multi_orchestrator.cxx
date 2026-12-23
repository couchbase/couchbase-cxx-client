/*
 *     Copyright 2021-Present Couchbase, Inc.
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

#include "get_multi_orchestrator.hxx"

#include "active_transaction_record.hxx"
#include "attempt_context_impl.hxx"
#include "attempt_context_testing_hooks.hxx"
#include "core/cluster.hxx"
#include "core/document_id.hxx"
#include "core/transactions/error_class.hxx"
#include "core/transactions/exceptions.hxx"
#include "forward_compat.hxx"
#include "get_multi_fetch.hxx"
#include "get_multi_transaction_id.hxx"
#include "internal/transaction_context.hxx"
#include "internal/utils.hxx"

#include <asio/post.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>
#include <spdlog/fmt/bundled/core.h>

#include <algorithm>
#include <chrono>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <queue>
#include <set>
#include <utility>
#include <vector>

namespace couchbase::core::transactions
{
enum class get_multi_mode : std::uint8_t {
  prioritise_latency,
  disable_read_skew_detection,
  prioritise_read_skew_detection,
};

namespace
{
auto
convert_mode(transaction_get_multi_mode mode) -> get_multi_mode
{
  switch (mode) {
    case transaction_get_multi_mode::prioritise_latency:
      return get_multi_mode::prioritise_latency;
    case transaction_get_multi_mode::disable_read_skew_detection:
      return get_multi_mode::disable_read_skew_detection;
    case transaction_get_multi_mode::prioritise_read_skew_detection:
      return get_multi_mode::prioritise_read_skew_detection;
  }
  return get_multi_mode::prioritise_latency;
}

auto
convert_mode(transaction_get_multi_replicas_from_preferred_server_group_mode mode) -> get_multi_mode
{
  switch (mode) {
    case transaction_get_multi_replicas_from_preferred_server_group_mode::prioritise_latency:
      return get_multi_mode::prioritise_latency;
    case transaction_get_multi_replicas_from_preferred_server_group_mode::
      disable_read_skew_detection:
      return get_multi_mode::disable_read_skew_detection;
    case transaction_get_multi_replicas_from_preferred_server_group_mode::
      prioritise_read_skew_detection:
      return get_multi_mode::prioritise_read_skew_detection;
  }
  return get_multi_mode::prioritise_latency;
}
} // namespace

enum class get_multi_phase : std::uint8_t {
  first_doc_fetch,
  subsequent_to_first_doc_fetch,
  discovered_docs_in_t1,
  resolving_t1_atr_entry_missing,
};

struct get_multi_spec {
  std::size_t index{};
  core::document_id id{};
};

struct get_multi_result {
  get_multi_spec spec;
  std::optional<transaction_get_result> get_result{};
  bool fetched{ false };

  [[nodiscard]] auto doc_exists() const -> bool
  {
    return get_result.has_value();
  }

  [[nodiscard]] auto has_transactional_metadata() const -> bool
  {
    if (const auto& result = get_result; result) {
      return result->links().atr_id().has_value();
    }
    return false;
  }

  [[nodiscard]] auto extract_transaction_id() const -> std::optional<transaction_id>
  {
    if (const auto& result = get_result; result) {
      return make_transaction_id(result->links().staged_transaction_id(),
                                 result->links().staged_attempt_id(),
                                 result->links().staged_operation_id());
    }
    return {};
  }

  void apply_committed_staged_operation()
  {
    if (auto& result = get_result; result) {
      switch (resolve_get_multi_committed_doc(result->links().is_document_being_removed())) {
        case get_multi_staged_resolution::treat_as_absent:
          get_result.reset();
          break;
        case get_multi_staged_resolution::use_staged_content:
          result->content(result->links().staged_content_json_or_binary());
          break;
        case get_multi_staged_resolution::keep_body:
          break;
      }
    }
  }

  void apply_uncommitted_staged_operation()
  {
    if (auto& result = get_result; result) {
      if (resolve_get_multi_uncommitted_doc(result->links().is_document_being_inserted()) ==
          get_multi_staged_resolution::treat_as_absent) {
        get_result.reset();
      }
    }
  }

  [[nodiscard]] auto extract_atr_document_id() const -> std::optional<core::document_id>
  {
    if (const auto& result = get_result; result) {
      auto id = result->links().atr_id();
      auto bucket = result->links().atr_bucket_name();
      auto scope = result->links().atr_scope_name();
      auto collection = result->links().atr_collection_name();

      if (id && bucket && scope && collection) {
        return core::document_id{
          bucket.value(),
          scope.value(),
          collection.value(),
          id.value(),
        };
      }
    }
    return {};
  }
};

/**
 * Drives a single transactional get-multi operation: fetch N documents and, where there is
 * evidence of read skew, resolve it to return a consistent snapshot.
 *
 * This implements the algorithm in the "ExtGetMulti" transactions spec
 * (couchbase-transactions-specs/transactions-get-multi.md). The spec is written as a set of
 * function-like sections that call one another; the methods here mirror those sections:
 *   - fetch_multiple_documents()  -> "Fetching multiple documents"
 *   - fetch_individual_document() -> "Fetching an individual document"
 *   - disambiguate_results()      -> "Document disambiguation"
 *   - resolve_read_skew()         -> "Read skew resolution"
 * The driving loop (spec "GetMulti" / "Implementation") is realised asynchronously: each fetch
 * round completes into disambiguate_results(), which either finishes the operation or schedules a
 * further round via retry()/reset_and_retry(). The spec's control-flow signals (Continue, Retry,
 * ResetAndRetry, Completed, BoundExceeded) are expressed as those direct method calls rather than
 * as returned values.
 */
class get_multi_operation : public std::enable_shared_from_this<get_multi_operation>
{
public:
  static constexpr std::size_t default_number_of_concurrent_requests{ 100 };
  // Spec "Fetching an individual document": bound each read by min(remaining, the default 2.5s KV
  // read timeout).
  static constexpr std::chrono::milliseconds get_multi_key_value_read_timeout{ 2500 };
  // Backstop on per-document transient retries; the read-skew bound is the primary terminator, so
  // this only caps a document that keeps failing before the bound elapses.
  static constexpr std::size_t get_multi_max_transient_retries{ 100 };

  ~get_multi_operation() = default;
  get_multi_operation(const get_multi_operation&) = delete;
  get_multi_operation(get_multi_operation&&) = delete;
  auto operator=(const get_multi_operation&) -> get_multi_operation& = delete;
  auto operator=(get_multi_operation&&) -> get_multi_operation& = delete;

  get_multi_operation(
    std::shared_ptr<attempt_context_impl> attempt,
    const std::vector<core::document_id>& ids,
    get_multi_mode mode,
    std::size_t number_of_concurrent_requests,
    bool use_replicas,
    utils::movable_function<void(std::exception_ptr, std::vector<get_multi_result>)> callback)
    : attempt_{ std::move(attempt) }
    , overall_{ attempt_->overall() }
    , strand_{ overall_->cluster_ref().io_context().get_executor() }
    , responses_left_{ ids.size() }
    , mode_{ mode }
    , number_of_concurrent_requests_{ number_of_concurrent_requests }
    , use_replicas_{ use_replicas }
    , callback_{ std::move(callback) }
  {
    results_.resize(ids.size());
    for (std::size_t index = 0; index < ids.size(); ++index) {
      specs_.emplace_back(get_multi_spec{ index, ids[index] });
      to_fetch_.emplace(get_multi_spec{ index, ids[index] });
    }
  }

  void handle_individual_document_absent(get_multi_spec spec)
  {
    handle_individual_document_success(std::move(spec), {});
  }

  void handle_individual_document_success(get_multi_spec spec,
                                          std::optional<transaction_get_result> res)
  {
    auto index = spec.index;
    results_[index] = { std::move(spec), std::move(res), true };
    --responses_left_;
  }

  auto pop_next_spec() -> std::optional<get_multi_spec>
  {
    if (to_fetch_.empty()) {
      return {};
    }
    auto spec = to_fetch_.front();
    to_fetch_.pop();
    return spec;
  }

  [[nodiscard]] auto has_callback() const -> bool
  {
    const std::scoped_lock lock(callback_mutex_);
    return static_cast<bool>(callback_);
  }

  void invoke_callback(std::exception_ptr error = nullptr)
  {
    utils::movable_function<void(std::exception_ptr, std::vector<get_multi_result>)> callback;
    std::uint64_t token{ 0 };
    std::vector<get_multi_result> results;
    {
      const std::scoped_lock lock(callback_mutex_);
      callback = std::move(callback_);
      token = std::exchange(shutdown_token_, 0);
      if (callback && !error) {
        results = std::move(results_);
      }
    }
    if (token != 0) {
      if (auto reg = overall_->shutdown_registry_ptr(); reg) {
        reg->unregister(token);
      }
    }
    if (callback) {
      callback(std::move(error), std::move(results));
    }
  }

  void cancel_for_close()
  {
    invoke_callback(make_hard_failure_ptr());
  }

  void start()
  {
    if (overall_->is_closed()) {
      return cancel_for_close();
    }
    std::uint64_t tok{ 0 };
    if (auto reg = overall_->shutdown_registry_ptr(); reg) {
      tok = reg->register_cancel([weak = weak_from_this()]() {
        if (auto self = weak.lock(); self) {
          self->cancel_for_close();
        }
      });
      if (tok == 0) {
        return cancel_for_close();
      }
    }
    const std::scoped_lock lock(callback_mutex_);
    if (!callback_) {
      return;
    }
    shutdown_token_ = tok;
    asio::post(strand_, [self = shared_from_this()]() {
      if (!self->has_callback()) {
        return;
      }
      if (self->overall_->is_closed()) {
        return self->cancel_for_close();
      }
      if (self->specs_.empty()) {
        return self->completed();
      }
      self->fetch_multiple_documents();
    });
  }

  auto check_expiry(const std::string& stage,
                    std::optional<const std::string> doc_id = std::nullopt) -> bool
  {
    if (attempt_->check_expiry_pre_commit(stage, std::move(doc_id))) {
      invoke_callback(std::make_exception_ptr(
        transaction_operation_failed(FAIL_EXPIRY, "transaction expired during get_multi")
          .expired()));
      return true;
    }
    return false;
  }

  void run_forward_compat_check(forward_compat_stage stage,
                                const std::optional<tao::json::value>& fc,
                                utils::movable_function<void(std::optional<std::exception_ptr>)> cb)
  {
    try {
      check_forward_compat(
        overall_->cluster_ref().io_context(),
        stage,
        fc,
        [self = shared_from_this(),
         cb = std::move(cb)](std::optional<transaction_operation_failed> fc_err) mutable {
          if (self->overall_->is_closed()) {
            return self->cancel_for_close();
          }
          asio::post(self->strand_,
                     [self, cb = std::move(cb), fc_err = std::move(fc_err)]() mutable {
                       if (!self->has_callback()) {
                         return;
                       }
                       if (fc_err) {
                         return cb(std::make_exception_ptr(std::move(fc_err).value()));
                       }
                       return cb(std::nullopt);
                     });
        },
        overall_->shutdown_registry_ptr());
    } catch (const transaction_operation_failed&) {
      cb(std::current_exception());
    } catch (const std::exception& ex) {
      cb(std::make_exception_ptr(transaction_operation_failed(FAIL_OTHER, ex.what())));
    }
  }

  [[nodiscard]] auto all_slots_fetched() const -> bool
  {
    return std::all_of(results_.begin(), results_.end(), [](const auto& result) {
      return result.fetched;
    });
  }

  void complete_on_bound_exceeded()
  {
    if (!all_slots_fetched()) {
      return invoke_callback(std::make_exception_ptr(
        transaction_operation_failed(
          FAIL_TRANSIENT, "get_multi read-skew bound exceeded without a result for every document")
          .retry()));
    }
    complete_best_effort();
  }

  void schedule_round_retry(utils::movable_function<void()>&& action)
  {
    if (!has_callback()) {
      return;
    }
    if (overall_->is_closed()) {
      return cancel_for_close();
    }
    if (check_expiry(STAGE_GET_MULTI)) {
      return;
    }
    if (read_skew_bound_exceeded()) {
      return complete_on_bound_exceeded();
    }
    if (!round_backoff_) {
      round_backoff_ = std::make_shared<async_exp_delay>(
        std::make_shared<asio::steady_timer>(overall_->cluster_ref().io_context()),
        std::chrono::milliseconds{ 1 },
        std::chrono::milliseconds{ 100 },
        std::numeric_limits<std::size_t>::max(),
        overall_->shutdown_registry_ptr());
    }
    (*round_backoff_)(
      [action = std::move(action), self = shared_from_this()](std::exception_ptr err) mutable {
        if (self->overall_->is_closed()) {
          return self->cancel_for_close();
        }
        asio::post(self->strand_,
                   [action = std::move(action), err = std::move(err), self]() mutable {
                     if (!self->has_callback()) {
                       return;
                     }
                     if (self->overall_->is_closed()) {
                       return self->cancel_for_close();
                     }
                     if (self->check_expiry(STAGE_GET_MULTI)) {
                       return;
                     }
                     if (self->read_skew_bound_exceeded()) {
                       return self->complete_on_bound_exceeded();
                     }
                     if (err) {
                       return self->invoke_callback(std::make_exception_ptr(
                         transaction_operation_failed(
                           FAIL_TRANSIENT, "get_multi read-skew resolution retries exhausted")
                           .retry()));
                     }
                     action();
                   });
      },
      phase_ != get_multi_phase::first_doc_fetch ? std::optional{ deadline_ } : std::nullopt);
  }

  /**
   * Realises the spec's "Retry" signal: invalidate the affected slots immediately, then refetch
   * that subset of specs after exponential backoff and re-run disambiguation when they complete.
   */
  void retry(std::vector<get_multi_spec> specs)
  {
    std::queue<get_multi_spec> to_fetch;
    for (const auto& spec : specs) {
      results_[spec.index] = {};
      to_fetch.emplace(spec);
    }
    schedule_round_retry([to_fetch = std::move(to_fetch), self = shared_from_this()]() mutable {
      self->to_fetch_ = std::move(to_fetch);
      self->responses_left_ = self->to_fetch_.size();
      self->fetch_multiple_documents();
    });
  }

  /**
   * Realises the spec's "ResetAndRetry" signal: discard all fetched slots immediately before
   * exponential backoff, then refetch every original spec from scratch.
   */
  void reset_and_retry()
  {
    // Restore one unfetched slot per spec before backoff so a BoundExceeded signal fails retryably
    // rather than publishing a known-inconsistent multi-transaction snapshot.
    results_.clear();
    results_.resize(specs_.size());
    if (phase_ != get_multi_phase::first_doc_fetch) {
      phase_ = get_multi_phase::subsequent_to_first_doc_fetch;
    }
    schedule_round_retry([self = shared_from_this()]() {
      std::queue<get_multi_spec> to_fetch;
      for (const auto& spec : self->specs_) {
        to_fetch.emplace(spec);
      }
      self->to_fetch_ = std::move(to_fetch);
      self->responses_left_ = self->to_fetch_.size();
      self->fetch_multiple_documents();
    });
  }

  void completed()
  {
    invoke_callback();
  }

  // Hide uncommitted staged-insert tombstones when returning a best-effort snapshot whose entries
  // were not resolved through T1's ATR.
  void complete_best_effort()
  {
    for (auto& result : results_) {
      result.apply_uncommitted_staged_operation();
    }
    completed();
  }

  /**
   * Implements the spec's "Read skew resolution" section. Reaches here only when exactly one other
   * transaction T1 is involved in the fetched documents. Fetches T1's ATR entry and, based on its
   * state and the current phase, either: returns the documents as-is (T1 not committed), refetches
   * the documents we missed were in T1 (committed, "SubsequentToFirstDocFetch"/"DiscoveredDocsInT1"
   * branches), disambiguates a missing ATR entry, or resets and retries.
   */
  void resolve_read_skew()
  {
    std::string other_attempt_id;
    document_id atr_document_id{};

    for (const auto& result : results_) {
      if (!result.doc_exists()) {
        continue;
      }

      auto txn_id = result.extract_transaction_id();
      if (!txn_id) {
        continue;
      }
      if (other_attempt_id.empty()) {
        auto atr_id = result.extract_atr_document_id();
        if (!atr_id) {
          continue;
        }

        other_attempt_id = txn_id->attempt;
        atr_document_id = atr_id.value();

      } else if (other_attempt_id != txn_id->attempt) {
        return reset_and_retry();
      }
    }

    if (other_attempt_id.empty()) {
      return reset_and_retry();
    }

    const auto atr_timeout = get_multi_fetch_timeout(deadline_ - std::chrono::steady_clock::now(),
                                                     get_multi_key_value_read_timeout);

    active_transaction_record::get_atr(
      overall_->cluster_ref(),
      atr_document_id,
      atr_timeout,
      [other_attempt_id, self = shared_from_this()](std::error_code ec,
                                                    std::optional<active_transaction_record> atr) {
        asio::post(self->strand_, [other_attempt_id, self, ec, atr = std::move(atr)]() mutable {
          if (!self->has_callback()) {
            return;
          }
          if (ec) {
            const auto atr_outcome = classify_get_multi_atr_error(
              ec,
              self->mode_ == get_multi_mode::prioritise_read_skew_detection ||
                self->specs_.size() == 1,
              self->overall_->is_closed());
            if (atr_outcome != get_multi_atr_error_outcome::fail_without_rollback &&
                self->check_expiry(STAGE_GET_MULTI)) {
              return;
            }
            switch (atr_outcome) {
              case get_multi_atr_error_outcome::retry_round:
                return self->schedule_round_retry([self]() {
                  self->disambiguate_results();
                });
              case get_multi_atr_error_outcome::bound_exceeded:
                return self->complete_on_bound_exceeded();
              case get_multi_atr_error_outcome::fail_retryable:
                return self->invoke_callback(std::make_exception_ptr(
                  transaction_operation_failed(
                    FAIL_OTHER,
                    fmt::format("error fetching ATR during get_multi read-skew resolution: {}",
                                ec.message()))
                    .retry()));
              case get_multi_atr_error_outcome::fail_without_rollback:
                return self->cancel_for_close();
            }
          }

          std::vector<get_multi_result*> fetched_in_t1;
          for (auto& result : self->results_) {
            if (result.doc_exists()) {
              auto txn_id = result.extract_transaction_id();
              if (txn_id && txn_id->attempt == other_attempt_id) {
                fetched_in_t1.push_back(&result);
              }
            }
          }

          std::optional<atr_entry> attempt{};
          if (atr) {
            for (const auto& entry : atr->entries()) {
              if (entry.attempt_id() == other_attempt_id) {
                attempt = entry;
              }
            }
          }
          if (attempt) {
            // Reading T1's ATR entry must run the GETS_READING_ATR forward-compatibility
            // check, matching the standard MAV get path.
            auto fc = attempt->forward_compat();
            return self->run_forward_compat_check(
              forward_compat_stage::GETS_READING_ATR,
              fc,
              [self, other_attempt_id, attempt = std::move(*attempt)](
                std::optional<std::exception_ptr> fc_err) mutable {
                if (fc_err) {
                  return self->invoke_callback(*fc_err);
                }
                std::vector<get_multi_result*> fetched_in_t1;
                for (auto& result : self->results_) {
                  if (result.fetched) {
                    const auto txn_id = result.extract_transaction_id();
                    if (txn_id && txn_id->attempt == other_attempt_id) {
                      fetched_in_t1.push_back(&result);
                    }
                  }
                }
                auto state = attempt.state();

                if (state == attempt_state::PENDING || state == attempt_state::ABORTED) {
                  for (auto& result : fetched_in_t1) {
                    result->apply_uncommitted_staged_operation();
                  }
                  return self->completed();
                }

                if (state == attempt_state::COMMITTED ||
                    (self->specs_.size() == 1 && state == attempt_state::COMPLETED)) {
                  if (self->phase_ == get_multi_phase::subsequent_to_first_doc_fetch) {
                    // Read-skew victims are documents fetched without T1's metadata (or
                    // absent before T1 inserted them) that T1's ATR entry records as
                    // mutated.
                    std::vector<get_multi_result> were_in_t1;
                    for (auto& result : self->results_) {
                      if (is_read_skew_victim(result.doc_exists(),
                                              result.extract_transaction_id(),
                                              other_attempt_id,
                                              result.spec.id,
                                              attempt.inserted_ids(),
                                              attempt.replaced_ids(),
                                              attempt.removed_ids())) {
                        were_in_t1.emplace_back(result);
                      }
                    }

                    if (were_in_t1.empty()) {
                      for (auto& result : fetched_in_t1) {
                        result->apply_committed_staged_operation();
                      }
                      return self->completed();
                    }

                    self->phase_ = get_multi_phase::discovered_docs_in_t1;

                    std::vector<get_multi_spec> to_fetch;
                    to_fetch.reserve(were_in_t1.size());
                    for (const auto& result : were_in_t1) {
                      to_fetch.emplace_back(result.spec);
                    }
                    return self->retry(std::move(to_fetch));
                  }
                  if (self->phase_ == get_multi_phase::discovered_docs_in_t1) {
                    for (auto& result : fetched_in_t1) {
                      result->apply_committed_staged_operation();
                    }
                    return self->completed();
                  }
                }

                return self->reset_and_retry();
              });
          }

          // No ATR record for T1: either the ATR document holds no entry for T1, or the
          // ATR document itself is absent (get_atr yields an empty record on
          // document-not-found). Both follow the spec's "ATR entry missing" branch. A refetched
          // document can belong to another attempt by now, whose state is not known yet.
          if (self->phase_ == get_multi_phase::resolving_t1_atr_entry_missing &&
              self->missing_attempt_id_ == other_attempt_id) {
            if (fetched_in_t1.empty()) {
              return self->reset_and_retry();
            }
            for (auto& result : fetched_in_t1) {
              result->apply_uncommitted_staged_operation();
            }
            return self->completed();
          }
          self->phase_ = get_multi_phase::resolving_t1_atr_entry_missing;
          self->missing_attempt_id_ = other_attempt_id;
          std::vector<get_multi_spec> to_fetch;
          to_fetch.reserve(fetched_in_t1.size());
          for (const auto& result : fetched_in_t1) {
            to_fetch.emplace_back(result->spec);
          }
          return self->retry(std::move(to_fetch));
        });
      });
  }

  /**
   * Implements the spec's "Document disambiguation" section. Runs once a fetch round has completed.
   * Counts how many distinct other transactions the fetched documents are involved in: zero means
   * no detectable read skew (done); exactly one proceeds to read-skew resolution; two or more is
   * too complex to resolve and resets. A refetch for T1's missing ATR entry that finds none of T1's
   * metadata also resets, as "Implementation if T1's ATR entry is missing" requires.
   */
  void disambiguate_results()
  {
    if (check_expiry(STAGE_GET_MULTI)) {
      return;
    }

    std::set<transaction_id> transaction_ids{};

    for (const auto& result : results_) {
      if (const auto& id = result.extract_transaction_id(); id) {
        transaction_ids.insert(id.value());
      }
    }

    // T1's ATR entry is missing, and the refetched documents no longer carry T1's metadata. T1 may
    // have committed after the other documents were read, so they are fetched again as well.
    if (phase_ == get_multi_phase::resolving_t1_atr_entry_missing && specs_.size() > 1 &&
        std::none_of(transaction_ids.begin(), transaction_ids.end(), [this](const auto& id) {
          return id.attempt == missing_attempt_id_;
        })) {
      return reset_and_retry();
    }

    switch (transaction_ids.size()) {
      case 0:
        // no read skew
        return completed();

      case 1:
        // one other transaction is involved, maybe we can resolve
        return resolve_read_skew();

      default:
        // several transactions, too complex to resolve
        return reset_and_retry();
    }
  }

  /**
   * Implements the spec's "Fetching an individual document" section. Performs a raw lookupIn for
   * the document body and transactional metadata (explicitly not a MAV read), runs the
   * forward-compatibility checks the normal get path would, and records the result. As each fetch
   * completes it pulls the next queued spec, and once the round is drained it advances the deadline
   * per the mode and hands off to disambiguate_results().
   */
  void fetch_individual_document(const get_multi_spec& spec,
                                 std::shared_ptr<async_exp_delay> backoff = nullptr)
  {
    if (check_expiry(STAGE_GET_MULTI_INDIVIDUAL_DOCUMENT, spec.id.key())) {
      return;
    }

    // Per spec, a read-skew-resolution fetch is bounded by min(time left before the bound, the KV
    // read timeout); the first-doc fetch has no bound yet, so it uses the SDK's default read
    // timeout (a nullopt override).
    std::optional<std::chrono::milliseconds> timeout{};
    if (phase_ != get_multi_phase::first_doc_fetch) {
      timeout = get_multi_fetch_timeout(deadline_ - std::chrono::steady_clock::now(),
                                        get_multi_key_value_read_timeout);
    }

    // get_multi must fetch the raw document body and transactional metadata with a plain lookupIn
    // so the orchestrator receives staged metadata directly for read-skew resolution.
    attempt_->get_doc(
      spec.id,
      use_replicas_,
      timeout,
      [spec, backoff, self = shared_from_this()](std::optional<error_class> ec,
                                                 std::optional<external_exception> cause,
                                                 std::optional<std::string> message,
                                                 std::optional<transaction_get_result> res,
                                                 bool timed_out) mutable {
        asio::post(
          self->strand_,
          [spec,
           backoff = std::move(backoff),
           self,
           ec,
           cause,
           message = std::move(message),
           res = std::move(res),
           timed_out]() mutable {
            if (!self->has_callback()) {
              // The operation already completed (e.g. a sibling fetch hit a forward-compat failure
              // or expiry and invoked the callback, moving results_ out). Ignore late completions.
              return;
            }

            if (res) {
              // Run the two forward-compatibility checks required by the spec in order:
              // GET_MULTI_GET ("GM_G") then GETS ("G").
              auto fc = res->links().forward_compat();
              return self->run_forward_compat_check(
                forward_compat_stage::GET_MULTI_GET,
                fc,
                [self, spec, res = std::move(res), fc](
                  std::optional<std::exception_ptr> fc_err) mutable {
                  if (fc_err) {
                    return self->invoke_callback(*fc_err);
                  }
                  self->run_forward_compat_check(
                    forward_compat_stage::GETS,
                    fc,
                    [self, spec, res = std::move(res)](
                      std::optional<std::exception_ptr> fc_err2) mutable {
                      if (fc_err2) {
                        return self->invoke_callback(*fc_err2);
                      }
                      if (!res->links().is_document_in_transaction() && res->links().is_deleted()) {
                        // Non-transactional tombstones returned by access_deleted lookups represent
                        // absent documents.
                        self->handle_individual_document_absent(spec);
                        return self->advance_after_fetch();
                      }
                      self->handle_individual_document_success(spec, std::move(res));
                      return self->advance_after_fetch();
                    });
                });
            }

            // No document: classify the failure per the spec's "Fetching an individual document /
            // Error handling" section.
            if (self->overall_->is_closed()) {
              return self->cancel_for_close();
            }
            if (timed_out) {
              // A replica read that timed out fails with document_irretrievable, which would read
              // as an absent document.
              if (cause == DOCUMENT_UNRETRIEVABLE_EXCEPTION) {
                message = "replica read timed out";
              }
              ec = FAIL_TRANSIENT;
              cause.reset();
            }
            // A timeout is transient only when read-skew detection has priority. The other modes
            // end the fetch, also in the first round, which has no bound yet.
            const bool bound_exceeded =
              self->read_skew_bound_exceeded() ||
              (timed_out && self->mode_ != get_multi_mode::prioritise_read_skew_detection);
            const auto fetch_outcome = classify_get_multi_fetch_error(ec, cause, bound_exceeded);
            switch (fetch_outcome) {
              case get_multi_fetch_outcome::document_absent:
                // Record the document as absent so the round completes.
                self->handle_individual_document_absent(spec);
                return self->advance_after_fetch();
              case get_multi_fetch_outcome::bound_exceeded:
                if (self->check_expiry(STAGE_GET_MULTI_INDIVIDUAL_DOCUMENT, spec.id.key())) {
                  return;
                }
                return self->fail_on_bound_exceeded(ec, cause, message);
              case get_multi_fetch_outcome::retry_after_backoff:
                return self->retry_individual_document_after_backoff(
                  spec, std::move(backoff), ec, cause, message);
              case get_multi_fetch_outcome::fail_expired:
              case get_multi_fetch_outcome::fail_without_rollback:
              case get_multi_fetch_outcome::fail_with_rollback: {
                auto err = transaction_operation_failed(
                  ec.value(), message.value_or("error fetching document in get_multi"));
                if (cause) {
                  err.cause(cause.value());
                }
                if (fetch_outcome == get_multi_fetch_outcome::fail_expired) {
                  err = err.expired();
                } else if (fetch_outcome == get_multi_fetch_outcome::fail_without_rollback) {
                  err = err.no_rollback();
                }
                // Any individual failure fails the whole operation. Fetches still in flight are
                // ignored when they complete.
                return self->invoke_callback(std::make_exception_ptr(err));
              }
            }
          });
      });
  }

  // True once the read-skew resolution bound has elapsed. There is no bound during the first fetch
  // round (it uses the SDK read timeout), so a transient error there other than a timeout always
  // retries.
  [[nodiscard]] auto read_skew_bound_exceeded() const -> bool
  {
    return phase_ != get_multi_phase::first_doc_fetch &&
           std::chrono::steady_clock::now() >= deadline_;
  }

  // Every queued fetch starts with an unfetched slot (first_doc_fetch, retry, and reset_and_retry
  // all clear affected slots before fetching), so a fetch that hits the read-skew bound, or times
  // out outside prioritise_read_skew_detection, always fails retryably per spec ("Global signal
  // handling").
  void fail_on_bound_exceeded(std::optional<error_class> ec,
                              std::optional<external_exception> cause,
                              const std::optional<std::string>& message)
  {
    auto err =
      transaction_operation_failed(ec.value_or(FAIL_TRANSIENT),
                                   message.value_or("get_multi read-skew bound exceeded before the "
                                                    "document could be fetched"))
        .retry();
    if (cause) {
      err.cause(cause.value());
    }
    invoke_callback(std::make_exception_ptr(err));
  }

  // Spec "Fetching an individual document / Error handling": a transient failure retries this fetch
  // after an exponential backoff starting from 1ms. The backoff is threaded through the retries of
  // one document so the delay grows across them; a fresh document starts a new one. If it is
  // exhausted the document has stayed transiently unavailable for too long, so retry the whole
  // transaction.
  void retry_individual_document_after_backoff(const get_multi_spec& spec,
                                               std::shared_ptr<async_exp_delay> backoff,
                                               std::optional<error_class> last_ec,
                                               std::optional<external_exception> last_cause,
                                               std::optional<std::string> last_message)
  {
    if (!backoff) {
      backoff = std::make_shared<async_exp_delay>(
        std::make_shared<asio::steady_timer>(overall_->cluster_ref().io_context()),
        std::chrono::milliseconds{ 1 },
        std::chrono::milliseconds{ 100 },
        get_multi_max_transient_retries,
        overall_->shutdown_registry_ptr());
    }
    (*backoff)(
      [spec, backoff, last_ec, last_cause, last_message, self = shared_from_this()](
        std::exception_ptr err) mutable {
        if (self->overall_->is_closed()) {
          return self->cancel_for_close();
        }
        asio::post(self->strand_,
                   [spec,
                    backoff = std::move(backoff),
                    last_ec,
                    last_cause,
                    last_message = std::move(last_message),
                    self,
                    err = std::move(err)]() mutable {
                     if (!self->has_callback()) {
                       return;
                     }
                     if (self->overall_->is_closed()) {
                       return self->cancel_for_close();
                     }
                     if (self->check_expiry(STAGE_GET_MULTI_INDIVIDUAL_DOCUMENT, spec.id.key())) {
                       return;
                     }
                     if (self->read_skew_bound_exceeded()) {
                       return self->fail_on_bound_exceeded(last_ec, last_cause, last_message);
                     }
                     if (err) {
                       auto tof = transaction_operation_failed(
                                    last_ec.value_or(FAIL_TRANSIENT),
                                    last_message.value_or(
                                      "get_multi document fetch kept failing transiently"))
                                    .retry();
                       if (last_cause) {
                         tof.cause(last_cause.value());
                       }
                       return self->invoke_callback(std::make_exception_ptr(tof));
                     }
                     self->fetch_individual_document(spec, std::move(backoff));
                   });
      },
      phase_ != get_multi_phase::first_doc_fetch ? std::optional{ deadline_ } : std::nullopt);
  }

  // Common tail of a completed individual fetch: start the next queued spec, or, once the round is
  // drained, set the read-skew bound (once, on leaving the first-doc-fetch phase) and hand off to
  // disambiguation. The bound is set only on the first-doc-fetch -> subsequent transition and left
  // fixed for the remaining rounds; recomputing it every round in latency mode would push the 100ms
  // bound indefinitely into the future and defeat the best-effort BoundExceeded return.
  void advance_after_fetch()
  {
    if (auto next_spec = pop_next_spec(); next_spec) {
      return fetch_individual_document(next_spec.value());
    }
    if (responses_left_ == 0) {
      if (phase_ == get_multi_phase::first_doc_fetch) {
        switch (mode_) {
          case get_multi_mode::disable_read_skew_detection:
            break;
          case get_multi_mode::prioritise_latency:
            // Per spec ("Document disambiguation"), a single-document get_multi performs standard
            // MAV resolution rather than stopping at a 100ms read-skew latency bound.
            deadline_ = specs_.size() == 1
                          ? attempt_->expiry_time()
                          : std::chrono::steady_clock::now() + std::chrono::milliseconds{ 100 };
            break;
          case get_multi_mode::prioritise_read_skew_detection:
            deadline_ = attempt_->expiry_time();
            break;
        }
        phase_ = get_multi_phase::subsequent_to_first_doc_fetch;
      }

      if (mode_ == get_multi_mode::disable_read_skew_detection) {
        return complete_best_effort();
      }
      disambiguate_results();
    }
  }

  /**
   * Implements the spec's "Fetching multiple documents" section. Schedules the queued specs to be
   * fetched concurrently, with no more than default_number_of_concurrent_requests in flight at
   * once; each completing fetch starts the next, so the cap is maintained without a barrier.
   */
  void fetch_multiple_documents()
  {
    if (check_expiry(STAGE_GET_MULTI)) {
      return;
    }

    std::size_t requests_scheduled{ 0 };
    while (requests_scheduled < number_of_concurrent_requests_) {
      if (!has_callback()) {
        break;
      }
      if (auto next_spec = pop_next_spec(); next_spec) {
        fetch_individual_document(next_spec.value());
        ++requests_scheduled;
      } else {
        break;
      }
    }
  }

private:
  std::shared_ptr<attempt_context_impl> attempt_;
  std::shared_ptr<transaction_context> overall_;
  asio::strand<asio::io_context::executor_type> strand_;
  std::size_t responses_left_;
  get_multi_mode mode_;
  std::size_t number_of_concurrent_requests_;
  bool use_replicas_;
  mutable std::mutex callback_mutex_{};
  utils::movable_function<void(std::exception_ptr, std::vector<get_multi_result>)> callback_;
  std::uint64_t shutdown_token_{ 0 };

  std::vector<get_multi_spec> specs_{};
  std::queue<get_multi_spec> to_fetch_{};
  std::vector<get_multi_result> results_{};

  std::chrono::steady_clock::time_point deadline_{};
  get_multi_phase phase_{ get_multi_phase::first_doc_fetch };
  // T1's attempt, set with resolving_t1_atr_entry_missing.
  std::string missing_attempt_id_{};
  std::shared_ptr<async_exp_delay> round_backoff_{ nullptr };
};

get_multi_orchestrator::get_multi_orchestrator(std::shared_ptr<attempt_context_impl> attempt,
                                               std::vector<core::document_id> ids)
  : attempt_{ std::move(attempt) }
  , ids_{ std::move(ids) }
{
}

void
get_multi_orchestrator::get_multi(
  transaction_get_multi_mode mode,
  utils::movable_function<void(std::exception_ptr, std::optional<transaction_get_multi_result>)>&&
    cb)
{
  auto operation = std::make_shared<get_multi_operation>(
    attempt_,
    ids_,
    convert_mode(mode),
    get_multi_operation::default_number_of_concurrent_requests,
    false,
    [cb = std::move(cb), self = shared_from_this()](std::exception_ptr error,
                                                    std::vector<get_multi_result> results) {
      if (error) {
        return cb(std::move(error), {});
      }

      std::vector<std::optional<codec::encoded_value>> content{};
      content.resize(results.size());
      for (auto& result : results) {
        if (auto& get = result.get_result; get) {
          content[result.spec.index] = get->content();
        }
      }
      return cb(nullptr, transaction_get_multi_result{ content });
    });
  operation->start();
}

void
get_multi_orchestrator::get_multi_replicas_from_preferred_server_group(
  transaction_get_multi_replicas_from_preferred_server_group_mode mode,
  utils::movable_function<
    void(std::exception_ptr,
         std::optional<transaction_get_multi_replicas_from_preferred_server_group_result>)>&& cb)
{
  auto operation = std::make_shared<get_multi_operation>(
    attempt_,
    ids_,
    convert_mode(mode),
    get_multi_operation::default_number_of_concurrent_requests,
    true,
    [cb = std::move(cb), self = shared_from_this()](std::exception_ptr error,
                                                    std::vector<get_multi_result> results) {
      if (error) {
        return cb(std::move(error), {});
      }

      std::vector<std::optional<codec::encoded_value>> content{};
      content.resize(results.size());
      for (auto& result : results) {
        if (auto& get = result.get_result; get) {
          content[result.spec.index] = get->content();
        }
      }
      return cb(nullptr,
                transaction_get_multi_replicas_from_preferred_server_group_result{ content });
    });
  operation->start();
}
} // namespace couchbase::core::transactions
