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
#pragma once

#include <couchbase/transactions/transaction_query_result.hxx>
#include <couchbase/transactions/transactions_config.hxx>

#include "core/document_id.hxx"
#include "core/operations/document_lookup_in.hxx"
#include "core/transactions/result.hxx"
#include "core/utils/movable_function.hxx"
#include "exceptions_internal.hxx"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>

#include <asio/post.hpp>
#include <asio/steady_timer.hpp>

namespace couchbase::core
{
class cluster;
namespace transactions
{
// returns the parsed server time from the result of a
// lookup_in_spec::get(subdoc::lookup_in_macro::vbucket).xattr() call
std::uint64_t
now_ns_from_vbucket(const tao::json::value& vbucket);

/**
 * ${Mutation.CAS} is written by kvengine with 'macroToString(htonll(info.cas))'. Discussed this
 * with the KV team and, though there is consensus that this is off (htonll is definitely wrong,
 * and a string is an odd choice), there are clients (SyncGateway) that consume the current
 * string, so it can't be changed.
 *
 * The byte order inside that string is therefore fixed by the server, whatever host reads it,
 * so recovering the value needs an unconditional reversal rather than a network-to-host
 * conversion. See core::utils::reverse_bytes.
 *
 * Looks like: "0x000058a71dd25c15"
 * Want:        0x155CD21DA7580000  (1539336197457313792 in base10, an epoch time in
 *                                   nanoseconds)
 *
 * @return epoch time in milliseconds, or 0 for an empty string
 */
std::uint64_t
parse_mutation_cas(const std::string& cas);

std::string
jsonify(const tao::json::value& obj);

std::string
collection_spec_from_id(const core::document_id& id);

bool
document_ids_equal(const core::document_id& id1, const core::document_id& id2);

template<typename OStream>
OStream&
operator<<(OStream& os, const core::document_id& id)
{
  os << "document_id{bucket: " << id.bucket() << ", scope: " << id.scope()
     << ", collection: " << id.collection() << ", key: " << id.key() << "}";
  return os;
}

template<typename T>
T&
wrap_durable_request(T&& req, const couchbase::transactions::transactions_config::built& config)
{
  req.durability_level = config.level;
  return req;
}

template<typename T>
T&
wrap_durable_request(T&& req, durability_level level)
{
  req.durability_level = level;
  return req;
}

void
validate_operation_result(result& res,
                          bool ignore_subdoc_errors = true,
                          bool cluster_closed = false);

std::optional<error_class>
wait_for_hook(
  const std::function<void(utils::movable_function<void(std::optional<error_class>)>)>& hook);

inline void
wrap_collection_call(result& res, const std::function<void(result&)>& call);

template<typename Resp>
bool
is_error(const Resp& resp)
{
  return !!resp.ctx.ec();
}

template<>
bool
is_error(const core::operations::mutate_in_response& resp);

template<typename Resp>
std::optional<error_class>
error_class_from_response_extras(const Resp&)
{
  return {};
}

template<>
std::optional<error_class>
error_class_from_response_extras(const core::operations::mutate_in_response& resp);

template<typename Resp>
std::optional<error_class>
error_class_from_response(const Resp& resp, bool cluster_closed = false)
{
  if (!is_error(resp)) {
    return {};
  }
  if (is_cluster_closed_error(resp.ctx.ec(), cluster_closed)) {
    return FAIL_HARD;
  }
  if (resp.ctx.ec() == couchbase::errc::key_value::document_not_found) {
    return FAIL_DOC_NOT_FOUND;
  }
  if (resp.ctx.ec() == couchbase::errc::key_value::document_exists) {
    return FAIL_DOC_ALREADY_EXISTS;
  }
  if (resp.ctx.ec() == couchbase::errc::common::cas_mismatch) {
    return FAIL_CAS_MISMATCH;
  }
  if (resp.ctx.ec() == couchbase::errc::key_value::value_too_large) {
    return FAIL_ATR_FULL;
  }
  if (resp.ctx.ec() == couchbase::errc::common::unambiguous_timeout ||
      resp.ctx.ec() == couchbase::errc::common::temporary_failure ||
      resp.ctx.ec() == couchbase::errc::key_value::durable_write_in_progress) {
    return FAIL_TRANSIENT;
  }
  if (resp.ctx.ec() == couchbase::errc::key_value::durability_ambiguous ||
      resp.ctx.ec() == couchbase::errc::common::ambiguous_timeout ||
      resp.ctx.ec() == couchbase::errc::common::request_canceled) {
    return FAIL_AMBIGUOUS;
  }
  if (resp.ctx.ec() == couchbase::errc::key_value::path_not_found) {
    return FAIL_PATH_NOT_FOUND;
  }
  if (resp.ctx.ec() == couchbase::errc::key_value::path_exists) {
    return FAIL_PATH_ALREADY_EXISTS;
  }
  if (auto ec = error_class_from_response_extras(resp); ec) {
    return ec;
  }
  if (resp.ctx.ec()) {
    return FAIL_OTHER;
  }
  return {};
}

static constexpr std::chrono::milliseconds DEFAULT_RETRY_OP_DELAY{ 3 };
static constexpr std::chrono::milliseconds DEFAULT_RETRY_OP_EXP_DELAY{ 1 };
static constexpr std::chrono::milliseconds DEFAULT_RETRY_OP_MAX_EXP_DELAY{ 100 };
static constexpr std::size_t DEFAULT_RETRY_OP_MAX_RETRIES{ 100 };
static constexpr std::size_t RETRY_OP_MAX_EXPONENT{ 62 };
static constexpr double RETRY_OP_JITTER{ 0.1 }; // means +/- 10% for jitter.

static inline double
jitter()
{
  static std::mutex mtx;
  static std::random_device rd;
  static std::mt19937 gen(rd());
  static std::uniform_real_distribution<> dist(1 - RETRY_OP_JITTER, 1 + RETRY_OP_JITTER);

  std::scoped_lock<std::mutex> lock(mtx);
  return dist(gen);
}

template<typename Duration, typename R1, typename P1, typename R2, typename P2>
inline auto
compute_exp_backoff_delay(std::chrono::duration<R1, P1> initial_delay,
                          std::chrono::duration<R2, P2> max_delay,
                          std::size_t retry_attempt) -> Duration
{
  const auto exp = static_cast<double>(std::min(retry_attempt, RETRY_OP_MAX_EXPONENT));
  const auto initial_ticks =
    static_cast<double>(std::chrono::duration_cast<Duration>(initial_delay).count());
  const auto max_ticks =
    static_cast<double>(std::chrono::duration_cast<Duration>(max_delay).count());
  const auto clamped_ticks =
    std::max(0.0, std::min(initial_ticks * (jitter() * std::pow(2.0, exp)), max_ticks));
  return Duration{ static_cast<typename Duration::rep>(clamped_ticks) };
}

template<typename R, typename R1, typename P1, typename R2, typename P2, typename R3, typename P3>
R
retry_op_exponential_backoff_timeout(std::chrono::duration<R1, P1> initial_delay,
                                     std::chrono::duration<R2, P2> max_delay,
                                     std::chrono::duration<R3, P3> timeout,
                                     std::function<R()> func)
{
  auto end_time = std::chrono::steady_clock::now() + timeout;
  std::uint32_t retries = 0;
  while (true) {
    try {
      return func();
    } catch (const retry_operation&) {
      auto now = std::chrono::steady_clock::now();
      if (now > end_time) {
        break;
      }
      const auto delay =
        compute_exp_backoff_delay<std::chrono::nanoseconds>(initial_delay, max_delay, retries++);
      const auto remaining = end_time - now;
      if (delay > remaining) {
        std::this_thread::sleep_for(remaining);
      } else {
        std::this_thread::sleep_for(delay);
      }
    }
  }
  throw retry_operation_timeout("timed out");
}

class shutdown_registry
{
public:
  using cancel_fn = utils::movable_function<void()>;

  [[nodiscard]] auto register_cancel(cancel_fn&& fn) -> std::uint64_t
  {
    const std::scoped_lock lock(mutex_);
    if (closed_.load(std::memory_order_relaxed)) {
      return 0;
    }
    const auto token = next_token_++;
    entries_.emplace(token, std::move(fn));
    return token;
  }

  void unregister(std::uint64_t token)
  {
    if (token == 0) {
      return;
    }
    cancel_fn dropped;
    {
      const std::scoped_lock lock(mutex_);
      if (auto it = entries_.find(token); it != entries_.end()) {
        dropped = std::move(it->second);
        entries_.erase(it);
      }
    }
  }

  void close()
  {
    std::unordered_map<std::uint64_t, cancel_fn> pending;
    {
      const std::scoped_lock lock(mutex_);
      if (closed_.exchange(true, std::memory_order_acq_rel)) {
        return;
      }
      pending.swap(entries_);
    }
    for (auto& [_, fn] : pending) {
      if (fn) {
        fn();
      }
    }
  }

  [[nodiscard]] auto is_closed() const -> bool
  {
    return closed_.load(std::memory_order_acquire);
  }

private:
  std::mutex mutex_{};
  std::atomic<bool> closed_{ false };
  std::uint64_t next_token_{ 1 };
  std::unordered_map<std::uint64_t, cancel_fn> entries_{};
};

namespace detail
{
inline auto
cluster_closed_retry_error() -> std::exception_ptr
{
  return std::make_exception_ptr(retry_operation_cluster_closed("cluster closed"));
}

template<typename Callback>
struct one_shot_shutdown_state {
  std::mutex mutex{};
  bool completed{ false };
  std::shared_ptr<shutdown_registry> shutdown;
  std::uint64_t token{ 0 };
  Callback callback;

  auto claim(bool closed, asio::steady_timer* timer_to_cancel = nullptr) -> Callback
  {
    Callback cb;
    std::shared_ptr<shutdown_registry> reg;
    std::uint64_t tok{ 0 };
    {
      const std::scoped_lock lock(mutex);
      if (completed) {
        return {};
      }
      completed = true;
      cb = std::move(callback);
      if (closed) {
        shutdown.reset();
        token = 0;
      } else {
        reg = std::move(shutdown);
        tok = std::exchange(token, 0);
      }
      if (timer_to_cancel != nullptr) {
        timer_to_cancel->cancel();
      }
    }
    if (reg) {
      reg->unregister(tok);
    }
    return cb;
  }
};

struct cancellable_wait_state
  : one_shot_shutdown_state<utils::movable_function<void(std::error_code, bool)>> {
  std::shared_ptr<asio::steady_timer> timer;

  void complete(std::error_code ec)
  {
    if (auto cb = claim(/* closed = */ false); cb) {
      cb(ec, false);
    }
  }

  void abort_for_close()
  {
    if (auto cb = claim(/* closed = */ true, timer.get()); cb) {
      cb({}, true);
    }
  }

  void cancel()
  {
    (void)claim(/* closed = */ false, timer.get());
  }
};

template<typename State, typename OnClose, typename ArmUnderLock>
auto
register_and_arm(const std::shared_ptr<State>& state,
                 std::shared_ptr<shutdown_registry> shutdown,
                 OnClose&& on_close,
                 ArmUnderLock&& arm_under_lock) -> bool
{
  std::uint64_t tok{ 0 };
  if (shutdown) {
    tok = shutdown->register_cancel(
      [weak = std::weak_ptr<State>(state), on_close = std::forward<OnClose>(on_close)]() mutable {
        if (auto s = weak.lock(); s) {
          on_close(*s);
        }
      });
    if (tok == 0) {
      return false;
    }
    state->shutdown = std::move(shutdown);
  }
  const std::scoped_lock lock(state->mutex);
  if (state->completed) {
    return true;
  }
  state->token = tok;
  std::forward<ArmUnderLock>(arm_under_lock)();
  return true;
}
} // namespace detail

class cancellable_wait_handle
{
public:
  cancellable_wait_handle() = default;
  explicit cancellable_wait_handle(std::weak_ptr<detail::cancellable_wait_state> state)
    : state_(std::move(state))
  {
  }

  void cancel()
  {
    if (auto s = state_.lock(); s) {
      s->cancel();
    }
    state_.reset();
  }

private:
  std::weak_ptr<detail::cancellable_wait_state> state_{};
};

// Arms `timer` to expire at `expiry` and registers a one-shot close hook with `shutdown` (when
// non-null). On normal completion, `callback(ec, false)` runs; on shutdown, `timer->cancel()` and
// `callback({}, true)` run synchronously so callers unblock before `io_context::stop()`.
inline auto
arm_cancellable_wait(std::shared_ptr<asio::steady_timer> timer,
                     std::shared_ptr<shutdown_registry> shutdown,
                     std::chrono::steady_clock::time_point expiry,
                     utils::movable_function<void(std::error_code, bool)> callback)
  -> cancellable_wait_handle
{
  if (shutdown && shutdown->is_closed()) {
    if (timer) {
      timer->cancel();
    }
    callback({}, true);
    return {};
  }
  auto state = std::make_shared<detail::cancellable_wait_state>();
  state->timer = std::move(timer);
  state->callback = std::move(callback);

  if (!detail::register_and_arm(
        state,
        std::move(shutdown),
        [](detail::cancellable_wait_state& s) {
          s.abort_for_close();
        },
        [&]() {
          state->timer->expires_at(expiry);
          state->timer->async_wait([state](std::error_code ec) {
            state->complete(ec);
          });
        })) {
    state->abort_for_close();
    return {};
  }
  return cancellable_wait_handle{ state };
}

template<typename Rep, typename Period>
auto
arm_cancellable_wait(std::shared_ptr<asio::steady_timer> timer,
                     std::shared_ptr<shutdown_registry> shutdown,
                     std::chrono::duration<Rep, Period> delay,
                     utils::movable_function<void(std::error_code, bool)> callback)
  -> cancellable_wait_handle
{
  return arm_cancellable_wait(
    std::move(timer),
    std::move(shutdown),
    std::chrono::steady_clock::now() +
      std::chrono::duration_cast<std::chrono::steady_clock::duration>(delay),
    std::move(callback));
}

// Posts `callback(false)` onto `executor`, or invokes `callback(true)` synchronously when
// `shutdown` closes before the posted handler runs (including if `shutdown` is already closed).
template<typename Executor>
void
post_or_abort_on_close(Executor&& executor,
                       std::shared_ptr<shutdown_registry> shutdown,
                       utils::movable_function<void(bool)> callback)
{
  if (!shutdown) {
    asio::post(std::forward<Executor>(executor), [cb = std::move(callback)]() mutable {
      cb(false);
    });
    return;
  }
  if (shutdown->is_closed()) {
    callback(true);
    return;
  }
  using post_state = detail::one_shot_shutdown_state<utils::movable_function<void(bool)>>;
  auto state = std::make_shared<post_state>();
  state->callback = std::move(callback);

  // Keep asio::post under state->mutex so close() cannot invoke callback(true) and unblock
  // ~io_context() concurrently with asio::post().
  if (!detail::register_and_arm(
        state,
        std::move(shutdown),
        [](post_state& s) {
          if (auto cb = s.claim(/* closed = */ true); cb) {
            cb(true);
          }
        },
        [&]() {
          asio::post(std::forward<Executor>(executor), [state]() {
            if (auto cb = state->claim(/* closed = */ false); cb) {
              cb(false);
            }
          });
        })) {
    if (auto cb = state->claim(/* closed = */ true); cb) {
      cb(true);
    }
  }
}

namespace detail
{
template<typename AbortException>
void
arm_retry_delay(std::shared_ptr<asio::steady_timer> timer,
                std::shared_ptr<shutdown_registry> shutdown,
                std::chrono::steady_clock::time_point expiry,
                utils::movable_function<void(std::exception_ptr)> callback)
{
  if (!shutdown) {
    timer->expires_at(expiry);
    timer->async_wait([cb = std::move(callback)](std::error_code ec) mutable {
      if (ec == asio::error::operation_aborted) {
        return cb(std::make_exception_ptr(AbortException("retry aborted")));
      }
      cb({});
    });
    return;
  }
  arm_cancellable_wait(std::move(timer),
                       std::move(shutdown),
                       expiry,
                       [cb = std::move(callback)](std::error_code ec, bool closed) mutable {
                         if (closed) {
                           return cb(cluster_closed_retry_error());
                         }
                         if (ec == asio::error::operation_aborted) {
                           return cb(std::make_exception_ptr(AbortException("retry aborted")));
                         }
                         cb({});
                       });
}
} // namespace detail

// Exponential backoff bounded by a timeout, waiting on a timer so that it is safe to call from a
// completion handler. The first call starts the timeout and completes inline. Later calls complete
// after the backoff, or with retry_operation_timeout past the timeout or on cancellation, or with
// retry_operation_retries_exhausted after max_retries, or with retry_operation_cluster_closed when
// `shutdown` closes. Calls must not overlap: state is unsynchronised and expires_after cancels a
// pending wait.
struct async_timed_exp_delay {
  std::shared_ptr<asio::steady_timer> timer;
  std::chrono::nanoseconds initial_delay;
  std::chrono::nanoseconds max_delay;
  std::chrono::nanoseconds timeout;
  mutable std::uint32_t retries{ 0 };
  mutable std::optional<std::chrono::time_point<std::chrono::steady_clock>> end_time{};
  std::size_t max_retries{ 100 };
  std::shared_ptr<shutdown_registry> shutdown{};

  template<typename R1, typename P1, typename R2, typename P2, typename R3, typename P3>
  async_timed_exp_delay(std::shared_ptr<asio::steady_timer> timer,
                        std::chrono::duration<R1, P1> initial,
                        std::chrono::duration<R2, P2> max,
                        std::chrono::duration<R3, P3> limit,
                        std::shared_ptr<shutdown_registry> shutdown = nullptr)
    : timer(std::move(timer))
    , initial_delay(std::chrono::duration_cast<std::chrono::nanoseconds>(initial))
    , max_delay(std::chrono::duration_cast<std::chrono::nanoseconds>(max))
    , timeout(std::chrono::duration_cast<std::chrono::nanoseconds>(limit))
    , shutdown(std::move(shutdown))
  {
  }
  ~async_timed_exp_delay() = default;
  async_timed_exp_delay(const async_timed_exp_delay&) = delete;
  auto operator=(const async_timed_exp_delay&) -> async_timed_exp_delay& = delete;
  async_timed_exp_delay(async_timed_exp_delay&&) = delete;
  auto operator=(async_timed_exp_delay&&) -> async_timed_exp_delay& = delete;
  void operator()(utils::movable_function<void(std::exception_ptr)> callback) const
  {
    if (shutdown && shutdown->is_closed()) {
      return callback(detail::cluster_closed_retry_error());
    }
    auto now = std::chrono::steady_clock::now();
    if (retries >= max_retries) {
      return callback(
        std::make_exception_ptr(retry_operation_retries_exhausted("retries exhausted")));
    }
    if (!end_time) {
      end_time = std::chrono::steady_clock::now() + timeout;
      return callback({});
    }
    if (now > *end_time) {
      return callback(std::make_exception_ptr(retry_operation_timeout("timed out")));
    }
    auto delay =
      compute_exp_backoff_delay<std::chrono::nanoseconds>(initial_delay, max_delay, retries++);
    const auto remaining = *end_time - now;
    if (delay > remaining) {
      delay = std::chrono::duration_cast<std::chrono::nanoseconds>(remaining);
    }
    detail::arm_retry_delay<retry_operation_timeout>(
      timer,
      shutdown,
      now + std::chrono::duration_cast<std::chrono::steady_clock::duration>(delay),
      std::move(callback));
  }
};

struct async_exp_delay {
  std::shared_ptr<asio::steady_timer> timer;
  std::chrono::microseconds initial_delay;
  std::chrono::microseconds max_delay;
  std::size_t max_retries;
  mutable std::size_t retries;
  std::shared_ptr<shutdown_registry> shutdown{};

  template<typename R1, typename P1, typename R2, typename P2>
  async_exp_delay(std::shared_ptr<asio::steady_timer> timer,
                  std::chrono::duration<R1, P1> initial,
                  std::chrono::duration<R2, P2> max,
                  std::size_t max_retries,
                  std::shared_ptr<shutdown_registry> shutdown = nullptr)
    : timer(std::move(timer))
    , initial_delay(std::chrono::duration_cast<std::chrono::microseconds>(initial))
    , max_delay(std::chrono::duration_cast<std::chrono::microseconds>(max))
    , max_retries(max_retries)
    , retries(0)
    , shutdown(std::move(shutdown))
  {
  }

  async_exp_delay(std::shared_ptr<asio::steady_timer> timer,
                  std::shared_ptr<shutdown_registry> shutdown = nullptr)
    : async_exp_delay(std::move(timer),
                      DEFAULT_RETRY_OP_EXP_DELAY,
                      DEFAULT_RETRY_OP_MAX_EXP_DELAY,
                      DEFAULT_RETRY_OP_MAX_RETRIES,
                      std::move(shutdown))
  {
  }
  ~async_exp_delay() = default;
  async_exp_delay(const async_exp_delay&) = delete;
  auto operator=(const async_exp_delay&) -> async_exp_delay& = delete;
  async_exp_delay(async_exp_delay&&) = delete;
  auto operator=(async_exp_delay&&) -> async_exp_delay& = delete;

  void operator()(
    utils::movable_function<void(std::exception_ptr)> callback,
    std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt) const
  {
    if (shutdown && shutdown->is_closed()) {
      callback(detail::cluster_closed_retry_error());
      return;
    }
    // retries must be incremented once per call after the limit check. Clamp the exponent and
    // floating-point delay before converting to integral microseconds so high retry counts cannot
    // overflow int64_t.
    if (retries >= max_retries) {
      callback(std::make_exception_ptr(retry_operation_retries_exhausted("retries exhausted")));
      return;
    }
    auto delay =
      compute_exp_backoff_delay<std::chrono::microseconds>(initial_delay, max_delay, retries++);
    const auto now = std::chrono::steady_clock::now();
    if (deadline && *deadline <= now) {
      post_or_abort_on_close(
        timer->get_executor(), shutdown, [callback = std::move(callback)](bool closed) mutable {
          callback(closed ? detail::cluster_closed_retry_error() : std::exception_ptr{});
        });
      return;
    }
    const auto delay_expiry =
      now + std::chrono::duration_cast<std::chrono::steady_clock::duration>(delay);
    const auto expiry = deadline ? std::min(*deadline, delay_expiry) : delay_expiry;
    detail::arm_retry_delay<retry_operation_retries_exhausted>(
      timer, shutdown, expiry, std::move(callback));
  }
};

struct async_constant_delay {
  std::shared_ptr<asio::steady_timer> timer;
  std::chrono::microseconds delay;
  std::size_t max_retries;
  std::size_t retries;
  std::shared_ptr<shutdown_registry> shutdown{};

  template<typename R, typename P>
  async_constant_delay(std::shared_ptr<asio::steady_timer> timer,
                       std::chrono::duration<R, P> d,
                       std::size_t max,
                       std::shared_ptr<shutdown_registry> shutdown = nullptr)
    : timer(std::move(timer))
    , delay(std::chrono::duration_cast<std::chrono::microseconds>(d))
    , max_retries(max)
    , retries(0)
    , shutdown(std::move(shutdown))
  {
  }

  explicit async_constant_delay(std::shared_ptr<asio::steady_timer> timer,
                                std::shared_ptr<shutdown_registry> shutdown = nullptr)
    : async_constant_delay(std::move(timer),
                           DEFAULT_RETRY_OP_DELAY,
                           DEFAULT_RETRY_OP_MAX_RETRIES,
                           std::move(shutdown))
  {
  }
  ~async_constant_delay() = default;
  async_constant_delay(const async_constant_delay&) = delete;
  auto operator=(const async_constant_delay&) -> async_constant_delay& = delete;
  async_constant_delay(async_constant_delay&&) = delete;
  auto operator=(async_constant_delay&&) -> async_constant_delay& = delete;

  void operator()(utils::movable_function<void(std::exception_ptr)> callback)
  {
    if (shutdown && shutdown->is_closed()) {
      callback(detail::cluster_closed_retry_error());
      return;
    }
    if (retries++ >= max_retries) {
      callback(std::make_exception_ptr(retry_operation_retries_exhausted("retries exhausted")));
      return;
    }
    detail::arm_retry_delay<retry_operation_retries_exhausted>(
      timer,
      shutdown,
      std::chrono::steady_clock::now() +
        std::chrono::duration_cast<std::chrono::steady_clock::duration>(delay),
      std::move(callback));
  }
};

core::document_id
atr_id_from_bucket_and_key(const couchbase::transactions::transactions_config::built& cfg,
                           const std::string& bucket,
                           const std::string& key);

} // namespace transactions
} // namespace couchbase::core
