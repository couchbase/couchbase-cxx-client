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

#include "framework/test_registry.hxx"

#include "core/cluster.hxx"
#include "core/logger/logger.hxx"
#include "core/origin.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/logger.hxx>

#include <asio/io_context.hpp>
#include <spdlog/details/os.h>

#include <array>
#include <cstddef>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <string_view>
#include <system_error>

#ifndef _WIN32
#include <csignal>
#include <fcntl.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

#if defined(__SANITIZE_THREAD__)
#define COUCHBASE_LOGGING_WARNING_TSAN 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define COUCHBASE_LOGGING_WARNING_TSAN 1
#endif
#endif

namespace couchbase::test
{
namespace
{
constexpr std::string_view cxx_warning{ "couchbase-cxx-client: SDK logging is not enabled." };

// The warning is written before connect() and open() return, so no child waits for an outcome.
void
connect()
{
  couchbase::cluster::connect("couchbase://127.0.0.1:1",
                              couchbase::cluster_options{ "user", "password" },
                              [](const auto& /* err */, const auto& /* cluster */) {
                              });
}

void
open_core(const std::string& warning)
{
  asio::io_context io{};
  const core::cluster cluster{ io };
  auto connection_string = core::utils::parse_connection_string("couchbase://127.0.0.1:1");
  connection_string.options.logging_disabled_warning = warning;
  cluster.open(core::origin{ {}, connection_string }, [](std::error_code /* ec */) {
  });
}

// What `body` writes to stderr in a forked child. The warning is once per process, so each
// scenario needs a process of its own.
template<typename Body>
auto
stderr_of([[maybe_unused]] Body body) -> std::string
{
#if defined(_WIN32)
  skip("fork() is not available on Windows");
#elif defined(COUCHBASE_LOGGING_WARNING_TSAN)
  skip("ThreadSanitizer kills a child that starts a thread after a multithreaded fork");
#else
  std::array<int, 2> fds{};
  // NOLINTNEXTLINE(android-cloexec-pipe): macOS has no pipe2()
  if (pipe(fds.data()) != 0) {
    fail("pipe() succeeds");
  }
  const auto child_pid = fork();
  if (child_pid == 0) {
    if (dup2(fds[1], STDERR_FILENO) < 0) {
      std::_Exit(1);
    }
    close(fds[0]);
    close(fds[1]);
    body();
    std::_Exit(0);
  }
  close(fds[1]);
  if (child_pid < 0) {
    close(fds[0]);
    fail("fork() succeeds");
  }
  std::string output{};
  std::array<char, 1024> buffer{};
  for (ssize_t size = 0; (size = read(fds[0], buffer.data(), buffer.size())) > 0;) {
    output.append(buffer.data(), static_cast<std::size_t>(size));
  }
  close(fds[0]);
  int status{};
  waitpid(child_pid, &status, 0);
  assert_true(WIFEXITED(status) && WEXITSTATUS(status) == 0, "the child exits cleanly");
  return output;
#endif
}

enum class stderr_pipe {
  without_reader,
  full,
};

// Called in a child: points stderr at a pipe that cannot take the warning.
void
replace_stderr([[maybe_unused]] stderr_pipe state)
{
#ifndef _WIN32
  std::array<int, 2> fds{};
  // NOLINTNEXTLINE(android-cloexec-pipe): macOS has no pipe2()
  if (pipe(fds.data()) != 0) {
    std::_Exit(1);
  }
  if (state == stderr_pipe::without_reader) {
    std::signal(SIGPIPE, SIG_DFL);
    close(fds[0]);
  } else {
    fcntl(fds[1], F_SETFL, O_NONBLOCK);
    while (write(fds[1], "x", 1) == 1) {
    }
    fcntl(fds[1], F_SETFL, 0);
    // A blocked write ends the child instead of hanging the test.
    alarm(60);
  }
  if (dup2(fds[1], STDERR_FILENO) < 0) {
    std::_Exit(1);
  }
#endif
}

auto
warnings_in(const std::string& output) -> std::size_t
{
  std::size_t count{ 0 };
  for (auto at = output.find(cxx_warning); at != std::string::npos;
       at = output.find(cxx_warning, at + 1)) {
    ++count;
  }
  return count;
}

void
connect_without_logging_warns_once_per_process(context& /* ctx */)
{
  assert_eq(warnings_in(stderr_of([] {
              connect();
              connect();
            })),
            1U,
            "two connects print one warning");
  assert_eq(warnings_in(stderr_of([] {
              couchbase::logger::set_level(couchbase::logger::log_level::info);
              connect();
            })),
            1U,
            "set_level() alone does not enable logging");
  const auto directory = std::filesystem::temp_directory_path() /
                         ("cb-logging-warning-" + std::to_string(spdlog::details::os::pid()));
  std::filesystem::create_directories(directory);
  const auto output = stderr_of([&directory] {
    couchbase::logger::initialize_protocol_logger((directory / "protocol").string());
    if (!core::logger::should_log_protocol()) {
      std::_Exit(1);
    }
    connect();
  });
  std::filesystem::remove_all(directory);
  assert_eq(warnings_in(output), 1U, "the protocol logger alone does not enable logging");
}

void
connect_with_logging_configured_does_not_warn(context& /* ctx */)
{
  assert_eq(warnings_in(stderr_of([] {
              couchbase::logger::initialize_console_logger();
              connect();
            })),
            0U,
            "a console logger enables logging");
  assert_eq(stderr_of([] {
              couchbase::logger::initialize_console_logger();
              couchbase::logger::set_level(couchbase::logger::log_level::off);
              connect();
            }),
            std::string{},
            "a logger at level off silences the warning");
  assert_eq(stderr_of([] {
              couchbase::logger::register_log_callback([](auto, auto, const auto&) {
              });
              connect();
            }),
            std::string{},
            "a log callback enables logging");
}

void
a_wrapper_replaces_or_suppresses_the_warning(context& /* ctx */)
{
  assert_eq(stderr_of([] {
              core::logger::warn_if_logging_disabled("wrapper advice");
              connect();
            }),
            std::string{ "wrapper advice\n" },
            "the wrapper's text replaces the C++ text");
  assert_eq(stderr_of([] {
              core::logger::suppress_logging_disabled_warning();
              connect();
            }),
            std::string{},
            "a suppressed warning is not printed");
}

void
the_core_warns_only_with_the_text_in_its_options(context& /* ctx */)
{
  assert_eq(stderr_of([] {
              open_core("");
            }),
            std::string{},
            "the core does not warn by default");
  assert_eq(stderr_of([] {
              open_core("wrapper advice");
            }),
            std::string{ "wrapper advice\n" },
            "the core prints the text from its options");
}

// stderr_of() fails when a signal ends the child.
void
connect_survives_a_stderr_that_cannot_take_the_warning(context& /* ctx */)
{
  stderr_of([] {
    replace_stderr(stderr_pipe::without_reader);
    connect();
  });
  stderr_of([] {
    replace_stderr(stderr_pipe::full);
    connect();
  });
}
} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(connect_without_logging_warns_once_per_process), {}, timeout::integration },
      { CASE(connect_with_logging_configured_does_not_warn), {}, timeout::integration },
      { CASE(a_wrapper_replaces_or_suppresses_the_warning), {}, timeout::integration },
      { CASE(the_core_warns_only_with_the_text_in_its_options), {}, timeout::integration },
      { CASE(connect_survives_a_stderr_that_cannot_take_the_warning), {}, timeout::integration },
    },
  };
}

} // namespace couchbase::test
