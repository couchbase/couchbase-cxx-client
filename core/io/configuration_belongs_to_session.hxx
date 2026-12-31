/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-2021 Couchbase, Inc.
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

#pragma once

#include "core/topology/configuration.hxx"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace couchbase::core::io
{
/**
 * Decide whether a freshly received cluster map belongs to this session and must
 * therefore be accepted.
 *
 * A session's bucket binding is fixed for its entire lifetime (set once in the
 * constructor, never reassigned), so the rule reduces to a single invariant:
 * the bucket identity carried by the configuration must match the bucket identity
 * of the session.
 *
 *   - a cluster-level (bucket-less) session accepts only cluster-level configs;
 *   - a bucket-level session accepts only configs for *its own* bucket.
 *
 * @param config_bucket   bucket name embedded in the configuration payload
 *                        (std::nullopt  =>  cluster-level / GCCCP config)
 * @param session_bucket  bucket this session is bound to
 *                        (std::nullopt  =>  cluster-level / GCCCP session)
 * @return true if the configuration must be accepted, false if it must be ignored
 */
[[nodiscard]] inline auto
configuration_belongs_to_session(const std::optional<std::string>& config_bucket,
                                 const std::optional<std::string>& session_bucket) -> bool
{
  // Stage 1 — cluster-level config for a cluster-level session.
  // Neither side names a bucket: this is a GCCCP (cluster) map and the session is
  // not bound to any bucket, so the config belongs here. Accept.
  if (!config_bucket.has_value() && !session_bucket.has_value()) {
    return true;
  }

  // Stage 2 — cardinality mismatch: exactly one side names a bucket. Reject.
  // Either a bucket-less config arrived on a bucket-bound session, or a bucket
  // config arrived on a cluster-level session. In both cases the config does not
  // belong to this session.
  if (config_bucket.has_value() != session_bucket.has_value()) {
    return false;
  }

  // Stage 3 — both sides name a bucket: accept only if it is the *same* bucket.
  // Guards against applying another bucket's map to this session.
  return config_bucket == session_bucket;
}

/**
 * Decide, from a cluster_map_change_notification's key and extras alone, whether its
 * configuration could replace the session's current one and is therefore worth parsing.
 *
 * Decides from the key and extras, which the server keeps consistent with the body. Rejects
 * what the handler or update_configuration() would discard after the parse: a bucket other
 * than the session's (an empty key is the global configuration), and a revision no newer
 * than the current one. A notification without a revision is parsed if its key matches.
 * update_configuration() would accept a revision that is not newer if the bucket cannot use the
 * current configuration. This check does not cover that case.
 *
 * @param notification_bucket   the notification's key
 * @param notification_revision (epoch, revision) from the extras, if they carry one
 * @param session_bucket        bucket this session is bound to (std::nullopt => cluster-level)
 * @param current               the session's configuration, or nullptr before it has one
 */
[[nodiscard]] inline auto
pushed_configuration_may_apply(
  const std::string& notification_bucket,
  const std::optional<topology::configuration::revision_id>& notification_revision,
  const std::optional<std::string>& session_bucket,
  const topology::configuration* current) -> bool
{
  const auto bucket = notification_bucket.empty() ? std::optional<std::string>{}
                                                  : std::optional{ notification_bucket };
  if (!configuration_belongs_to_session(bucket, session_bucket)) {
    return false;
  }
  return current == nullptr || !notification_revision.has_value() ||
         current->revision() < notification_revision.value();
}

/**
 * Tracks the newest configuration revision applied by a bucket and any revisions posted for
 * delivery by its sessions.
 *
 * The bucket owns one instance and shares it with each session it listens to. Only the bucket
 * advances the confirmed revision or resets it on a forced configuration (incrementing the
 * generation and clearing in-flight claims). A session holds a scoped pending claim while its
 * posted update awaits delivery, so another session in the same I/O batch skips the parse while a
 * stopped or dropped session never pins a revision the bucket did not apply.
 *
 * It also keeps the last dropped revision, and the last forced one, for record_dropped(). They do
 * not affect current() or covers().
 */
class applied_revision
{
public:
  class pending_claim
  {
  public:
    pending_claim(std::shared_ptr<applied_revision> owner, std::uint64_t token)
      : owner_(std::move(owner))
      , token_(token)
    {
    }

    pending_claim(const pending_claim&) = delete;
    auto operator=(const pending_claim&) -> pending_claim& = delete;
    pending_claim(pending_claim&&) = delete;
    auto operator=(pending_claim&&) -> pending_claim& = delete;

    ~pending_claim()
    {
      release();
    }

    void release()
    {
      if (const auto token = token_.exchange(0, std::memory_order_acq_rel);
          token != 0 && owner_ != nullptr) {
        owner_->release_pending(token);
      }
    }

  private:
    std::shared_ptr<applied_revision> owner_{};
    std::atomic<std::uint64_t> token_{ 0 };
  };

  [[nodiscard]] auto generation() const -> std::uint64_t
  {
    const std::scoped_lock lock(mutex_);
    return generation_;
  }

  void advance(const topology::configuration::revision_id& revision,
               std::shared_ptr<const topology::configuration> config = {})
  {
    const std::scoped_lock lock(mutex_);
    if (!applied_ || applied_.value() < revision) {
      applied_ = revision;
      applied_config_ = std::move(config);
    }
  }

  void reset(const topology::configuration::revision_id& revision,
             std::shared_ptr<const topology::configuration> config = {})
  {
    const std::scoped_lock lock(mutex_);
    ++generation_;
    pending_.clear();
    dropped_.reset();
    dropped_forced_.reset();
    applied_ = revision;
    applied_config_ = std::move(config);
  }

  void clear()
  {
    const std::scoped_lock lock(mutex_);
    ++generation_;
    pending_.clear();
    dropped_.reset();
    dropped_forced_.reset();
    applied_.reset();
    applied_config_.reset();
  }

  struct drop_claim {
    bool should_log{ false };
    /// The applied config, if it is known.
    std::shared_ptr<const topology::configuration> previous{};
  };

  /// Decides whether a dropped config has to be logged, and remembers its revision if so. The
  /// revision has to differ from both remembered ones. Unless the config is forced, it also has to
  /// be newer than the applied and the last dropped one.
  ///
  /// A config from an outdated generation is always logged. Its revision is not remembered, because
  /// it can be higher than every revision after the reset.
  [[nodiscard]] auto record_dropped(const topology::configuration& config,
                                    std::optional<std::uint64_t> expected_generation = {})
    -> drop_claim
  {
    const auto revision = config.revision();
    const std::scoped_lock lock(mutex_);
    if (expected_generation && expected_generation.value() != generation_) {
      return { true, {} };
    }
    if (dropped_ == revision || dropped_forced_ == revision) {
      return {};
    }
    if (!config.force && ((applied_ && !(applied_.value() < revision)) ||
                          (dropped_ && !(dropped_.value() < revision)))) {
      return {};
    }
    (config.force ? dropped_forced_ : dropped_) = revision;
    return { true, applied_config_ };
  }

  [[nodiscard]] auto claim_pending(const std::shared_ptr<applied_revision>& self,
                                   const topology::configuration::revision_id& revision,
                                   std::uint64_t expected_generation)
    -> std::shared_ptr<pending_claim>
  {
    std::uint64_t token{ 0 };
    {
      const std::scoped_lock lock(mutex_);
      if (expected_generation != generation_) {
        return nullptr;
      }
      token = ++next_token_;
      pending_.emplace_back(token, revision);
    }
    return std::make_shared<pending_claim>(self, token);
  }

  /// Highest revision currently applied or pending delivery, if any.
  [[nodiscard]] auto current() const -> std::optional<topology::configuration::revision_id>
  {
    const std::scoped_lock lock(mutex_);
    auto highest = applied_;
    for (const auto& [token, pending_rev] : pending_) {
      static_cast<void>(token);
      if (!highest || highest.value() < pending_rev) {
        highest = pending_rev;
      }
    }
    return highest;
  }

  /// True if an applied or in-flight revision is at least as new as @p revision.
  [[nodiscard]] auto covers(
    const std::optional<topology::configuration::revision_id>& revision) const -> bool
  {
    if (!revision) {
      return false;
    }
    const std::scoped_lock lock(mutex_);
    if (applied_ && !(applied_.value() < revision.value())) {
      return true;
    }
    for (const auto& [token, pending_rev] : pending_) {
      static_cast<void>(token);
      if (!(pending_rev < revision.value())) {
        return true;
      }
    }
    return false;
  }

private:
  void release_pending(std::uint64_t token)
  {
    const std::scoped_lock lock(mutex_);
    pending_.erase(std::remove_if(pending_.begin(),
                                  pending_.end(),
                                  [token](const auto& entry) {
                                    return entry.first == token;
                                  }),
                   pending_.end());
  }

  mutable std::mutex mutex_{};
  std::uint64_t generation_{ 0 };
  std::uint64_t next_token_{ 0 };
  std::optional<topology::configuration::revision_id> applied_{};
  std::shared_ptr<const topology::configuration> applied_config_{};
  std::optional<topology::configuration::revision_id> dropped_{};
  std::optional<topology::configuration::revision_id> dropped_forced_{};
  std::vector<std::pair<std::uint64_t, topology::configuration::revision_id>> pending_{};
};
} // namespace couchbase::core::io
