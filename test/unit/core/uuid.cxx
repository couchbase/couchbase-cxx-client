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

#include "framework/test_registry.hxx"

#include "core/platform/uuid.h"

#include <array>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#ifndef _WIN32
#include <poll.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace couchbase::test
{
namespace
{
#ifndef _WIN32
using couchbase::core::uuid::uuid_t;

struct forked_uuids {
  pid_t pid{ -1 };
  int fd{ -1 };
};

// A forked process that is still alive after this many seconds is killed by SIGALRM.
auto
child_lifetime_seconds() -> unsigned int
{
  return static_cast<unsigned int>(scaled_budget(std::chrono::seconds{ 10 }).count() / 1000);
}

auto
write_uuid(int fd) -> bool
{
  const auto uuid = couchbase::core::uuid::random();
  return write(fd, uuid.data(), uuid.size()) == static_cast<ssize_t>(uuid.size());
}

// Runs in a forked child and never returns. Writes a UUID to fd. With a grandchild, forks it right
// after and writes the child's next UUID, then the one the grandchild drew.
[[noreturn]] void
run_child(int fd, bool with_grandchild)
{
  alarm(child_lifetime_seconds());
  try {
    bool ok = write_uuid(fd);
    if (ok && with_grandchild) {
      std::array<int, 2> fds{};
      // NOLINTNEXTLINE(android-cloexec-pipe): macOS has no pipe2()
      ok = pipe(fds.data()) == 0;
      const auto grandchild = ok ? fork() : -1;
      if (grandchild == 0) {
        alarm(child_lifetime_seconds());
        close(fds[0]);
        close(fd);
        const bool written = write_uuid(fds[1]);
        close(fds[1]);
        _exit(written ? 0 : 1);
      }
      ok = grandchild > 0;
      if (ok) {
        close(fds[1]);
        uuid_t from_grandchild{};
        ok = write_uuid(fd) &&
             read(fds[0], from_grandchild.data(), from_grandchild.size()) ==
               static_cast<ssize_t>(from_grandchild.size()) &&
             write(fd, from_grandchild.data(), from_grandchild.size()) ==
               static_cast<ssize_t>(from_grandchild.size());
        close(fds[0]);
        int status = 0;
        waitpid(grandchild, &status, 0);
      }
    }
    close(fd);
    _exit(ok ? 0 : 1);
  } catch (...) {
    _exit(2);
  }
}

auto
fork_child(bool with_grandchild) -> forked_uuids
{
  std::array<int, 2> fds{};
  // NOLINTNEXTLINE(android-cloexec-pipe): macOS has no pipe2()
  assert_eq(pipe(fds.data()), 0, "the pipe is created");
  const auto child = fork();
  assert_true(child >= 0, "fork succeeds");
  if (child == 0) {
    setpgid(0, 0);
    close(fds[0]);
    run_child(fds[1], with_grandchild);
  }
  setpgid(child, child);
  close(fds[1]);
  return { child, fds[0] };
}

struct collected {
  std::vector<std::string> uuids;
  bool exited_cleanly{ false };
};

// Reads up to count UUIDs, waiting at most the budget below for all of them, then reaps the child.
// A child that dies or stays silent is killed together with its descendants. The caller asserts on
// the result, so that every child is reaped before the first assertion fires. Each call has its own
// wait: a case that calls it n times needs n times the wait to fit under its budget.
auto
collect_uuids(const forked_uuids& forked, std::size_t count) -> collected
{
  const auto deadline =
    std::chrono::steady_clock::now() + scaled_budget(std::chrono::milliseconds{ 2000 });
  collected result;
  bool complete = true;
  for (std::size_t i = 0; i < count && complete; ++i) {
    uuid_t uuid{};
    std::size_t have = 0;
    while (have < uuid.size() && complete) {
      const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
        deadline - std::chrono::steady_clock::now());
      pollfd readable{ forked.fd, POLLIN, 0 };
      const auto polled = left.count() > 0 ? poll(&readable, 1, static_cast<int>(left.count())) : 0;
      const auto got = polled == 1 ? read(forked.fd, uuid.data() + have, uuid.size() - have) : -1;
      if (got <= 0) {
        complete = false;
      } else {
        have += static_cast<std::size_t>(got);
      }
    }
    if (complete) {
      result.uuids.push_back(couchbase::core::uuid::to_string(uuid));
    }
  }
  close(forked.fd);
  if (!complete) {
    kill(-forked.pid, SIGKILL);
  }
  int status = 0;
  result.exited_cleanly =
    waitpid(forked.pid, &status, 0) == forked.pid && WIFEXITED(status) && WEXITSTATUS(status) == 0;
  return result;
}
#endif

void
forked_children_draw_different_uuids([[maybe_unused]] context& ctx)
{
#ifdef _WIN32
  skip("fork() is not available on Windows");
#else
  // A UUID drawn before the fork leaves whatever state the generator keeps in the children.
  static_cast<void>(couchbase::core::uuid::random());

  // One child at a time: a later child would inherit the descriptors of an earlier one.
  const auto first_result = collect_uuids(fork_child(false), 1);
  const auto second_result = collect_uuids(fork_child(false), 1);
  const auto parent_uuid = couchbase::core::uuid::to_string(couchbase::core::uuid::random());

  assert_true(first_result.exited_cleanly && first_result.uuids.size() == 1,
              "the first child reported its UUID");
  assert_true(second_result.exited_cleanly && second_result.uuids.size() == 1,
              "the second child reported its UUID");
  assert_ne(first_result.uuids.at(0),
            second_result.uuids.at(0),
            "two children of one parent draw different UUIDs");
  assert_ne(
    first_result.uuids.at(0), parent_uuid, "a child draws a UUID different from its parent's");
  assert_ne(
    second_result.uuids.at(0), parent_uuid, "a child draws a UUID different from its parent's");
#endif
}

void
a_grandchild_draws_a_uuid_different_from_its_ancestors([[maybe_unused]] context& ctx)
{
#ifdef _WIN32
  skip("fork() is not available on Windows");
#else
  static_cast<void>(couchbase::core::uuid::random());

  const auto result = collect_uuids(fork_child(true), 3);
  const auto parent_uuid = couchbase::core::uuid::to_string(couchbase::core::uuid::random());

  assert_true(result.exited_cleanly && result.uuids.size() == 3,
              "the child reported its UUIDs and the grandchild's");
  // The child's second UUID is the one a grandchild that kept the copied state would repeat.
  const auto& child_before_fork = result.uuids.at(0);
  const auto& child_after_fork = result.uuids.at(1);
  const auto& grandchild = result.uuids.at(2);
  assert_ne(grandchild, child_after_fork, "a grandchild does not repeat its parent's next UUID");
  assert_ne(grandchild, child_before_fork, "a grandchild draws a UUID different from its parent's");
  assert_ne(grandchild, parent_uuid, "a grandchild draws a UUID different from its grandparent's");
  assert_ne(child_before_fork, parent_uuid, "a child draws a UUID different from its parent's");
  assert_ne(child_after_fork, parent_uuid, "a child draws a UUID different from its parent's");
#endif
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(forked_children_draw_different_uuids), {}, timeout::network },
      { CASE(a_grandchild_draws_a_uuid_different_from_its_ancestors), {}, timeout::network },
    },
  };
}

} // namespace couchbase::test
