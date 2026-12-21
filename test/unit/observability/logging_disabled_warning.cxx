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
#include "core/logger/configuration.hxx"
#include "core/logger/logger.hxx"
#include "core/origin.hxx"
#include "core/utils/connection_string.hxx"

#include <couchbase/cluster.hxx>
#include <couchbase/logger.hxx>

#include <asio/io_context.hpp>
#include <spdlog/details/os.h>
#include <spdlog/sinks/null_sink.h>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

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

// connect() installs the default logger, and open() writes the warning, before they return, so no
// child waits for an outcome.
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

// Where the child `pid` writes log files. stderr_of() removes it once the child has exited.
auto
log_directory_of(int pid) -> std::filesystem::path
{
  return std::filesystem::temp_directory_path() / ("cb-default-logger-" + std::to_string(pid));
}

#ifndef _WIN32
// The bound after which SIGALRM ends a hung child, also one blocked writing.
auto
child_alarm_seconds() -> unsigned
{
  const auto bound =
    std::chrono::duration_cast<std::chrono::seconds>(scaled_budget(std::chrono::seconds{ 20 }))
      .count();
  return static_cast<unsigned>(
    std::clamp<decltype(bound)>(bound, 1, std::numeric_limits<int>::max()));
}
#endif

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
  const auto alarm_seconds = child_alarm_seconds();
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
    // Each scenario starts unconfigured, and SIGALRM ends a hung child, also one blocked writing.
    unsetenv("COUCHBASE_CXX_CLIENT_LOG_LEVEL");
    alarm(alarm_seconds);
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
  std::error_code ignored;
  std::filesystem::remove_all(log_directory_of(child_pid), ignored);
  assert_true(WIFEXITED(status) && WEXITSTATUS(status) == 0, "the child exits cleanly");
  return output;
#endif
}

enum class stderr_pipe {
  without_reader,
  full,
};

#ifndef _WIN32
// The read end of the full pipe replace_stderr() installed.
int full_stderr_reader{ -1 };
#endif
// How many bytes fill the full pipe replace_stderr() installed.
std::size_t full_stderr_filled{ 0 };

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
      ++full_stderr_filled;
    }
    fcntl(fds[1], F_SETFL, 0);
    full_stderr_reader = fds[0];
  }
  if (dup2(fds[1], STDERR_FILENO) < 0) {
    std::_Exit(1);
  }
#endif
}

// Called in a child: everything in the full pipe that replace_stderr() installed, which is empty
// afterwards.
auto
drain_full_stderr() -> std::string
{
  std::string content{};
#ifndef _WIN32
  fcntl(full_stderr_reader, F_SETFL, O_NONBLOCK);
  std::array<char, 4096> buffer{};
  for (ssize_t size = 0; (size = read(full_stderr_reader, buffer.data(), buffer.size())) > 0;) {
    content.append(buffer.data(), static_cast<std::size_t>(size));
  }
#endif
  return content;
}

// Called in a child: a failed check ends it with a status that stderr_of() reports.
void
require(bool condition)
{
  if (!condition) {
    std::_Exit(1);
  }
}

// Called in a child: a directory of its own for log files.
auto
child_directory() -> std::filesystem::path
{
  auto directory = log_directory_of(spdlog::details::os::pid());
  std::filesystem::create_directories(directory);
  return directory;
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

// What the process has after connect(), given what it did before.
enum class logging_after_connect {
  default_logger,        // connect() installed its logger, at `level`
  application_logging,   // the logger or callback installed before connect() is still there
  application_spdlogger, // only the application's spdlog logger under the SDK's name
  none,
};

struct before_connect {
  std::string name;
  std::function<void()> prepare;
  logging_after_connect logging;
  bool cxx_warning;
  core::logger::level level{ core::logger::level::info };
  int connects{ 1 };
  std::string other_text{};
  // Runs in the child after the checks above; a failed require() fails the row.
  std::function<void()> after_connect{};
  std::string also_on_stderr{};
};

auto
log_level_check(core::logger::level lvl) -> bool
{
  using core::logger::level;
  using core::logger::should_log;
  return should_log(lvl) &&
         (lvl == level::trace || !should_log(static_cast<level>(static_cast<int>(lvl) - 1)));
}

void
set_log_level_variable([[maybe_unused]] const char* value)
{
#ifndef _WIN32
  setenv("COUCHBASE_CXX_CLIENT_LOG_LEVEL", value, 1);
#endif
}

// After connect() the process has SDK logs, has turned them off, or has been told once that it has
// none. Catches each configuration that ends silently without logs, and each that the default
// logger overrides.
void
connect_leaves_logs_or_a_warning_after_every_configuration(context& /* ctx */)
{
  using core::logger::level;
  using couchbase::logger::log_level;
  const auto no_callback = [](auto, auto, const auto&) {
  };
  const std::vector<before_connect> rows{
    { "nothing",
      [] {
      },
      logging_after_connect::default_logger,
      false },
    { "env debug",
      [] {
        set_log_level_variable("debug");
      },
      logging_after_connect::default_logger,
      false,
      level::debug },
    { "env off",
      [] {
        set_log_level_variable("off");
      },
      logging_after_connect::none,
      false },
    { "set_level(debug)",
      [] {
        couchbase::logger::set_level(log_level::debug);
      },
      logging_after_connect::default_logger,
      false,
      level::debug },
    { "set_level(debug), env warn",
      [] {
        set_log_level_variable("warn");
        couchbase::logger::set_level(log_level::debug);
      },
      logging_after_connect::default_logger,
      false,
      level::debug },
    { "set_level(off)",
      [] {
        couchbase::logger::set_level(log_level::off);
      },
      logging_after_connect::none,
      false },
    { "set_level(off), then set_level(debug)",
      [] {
        couchbase::logger::set_level(log_level::off);
        couchbase::logger::set_level(log_level::debug);
      },
      logging_after_connect::none,
      true },
    { "initialize_protocol_logger()",
      [] {
        couchbase::logger::initialize_protocol_logger((child_directory() / "protocol").string());
      },
      logging_after_connect::default_logger,
      false },
    { "initialize_file_logger() that throws",
      [] {
        const auto blocker = child_directory() / "blocker";
        std::ofstream{ blocker } << "a file, not a directory";
        try {
          couchbase::logger::initialize_file_logger((blocker / "file").string());
          std::_Exit(1);
        } catch (const couchbase::logger::initialization_error&) { // NOLINT(bugprone-empty-catch)
          // the application carries on without its logger
        }
      },
      logging_after_connect::default_logger,
      false },
    { "initialize_console_logger()",
      [] {
        couchbase::logger::initialize_console_logger();
      },
      logging_after_connect::application_logging,
      false },
    { "initialize_file_logger()",
      [] {
        couchbase::logger::initialize_file_logger((child_directory() / "file").string());
      },
      logging_after_connect::application_logging,
      false },
    { "create_blackhole_logger()",
      [] {
        core::logger::create_blackhole_logger();
      },
      logging_after_connect::application_logging,
      false },
    { "register_log_callback()",
      [no_callback] {
        couchbase::logger::register_log_callback(no_callback);
      },
      logging_after_connect::application_logging,
      false },
    { "register_log_callback(), then unregister_log_callback()",
      [no_callback] {
        couchbase::logger::register_log_callback(no_callback);
        couchbase::logger::unregister_log_callback();
      },
      logging_after_connect::none,
      true },
    { "reset()",
      [] {
        core::logger::reset();
      },
      logging_after_connect::none,
      true },
    { "shutdown_all_loggers()",
      [] {
        couchbase::logger::shutdown_all_loggers();
      },
      logging_after_connect::none,
      true },
    { "suppress_logging_disabled_warning()",
      [] {
        core::logger::suppress_logging_disabled_warning();
      },
      logging_after_connect::none,
      false },
    { "warn_if_logging_disabled(\"wrapper text\")",
      [] {
        core::logger::warn_if_logging_disabled("wrapper text");
      },
      logging_after_connect::none,
      false,
      level::info,
      1,
      "wrapper text\n" },
    { "register_spdlog_logger()",
      [] {
        core::logger::register_spdlog_logger(
          std::make_shared<spdlog::logger>("app", std::make_shared<spdlog::sinks::null_sink_mt>()));
      },
      logging_after_connect::none,
      true },
#ifdef COUCHBASE_TEST_STATIC_CLIENT
    // Only a test linked to the static client shares the SDK's spdlog registry.
    { "spdlog logger under the SDK's name",
      [] {
        spdlog::register_logger(std::make_shared<spdlog::logger>(
          "couchbase_cxx_client_file_logger", std::make_shared<spdlog::sinks::null_sink_mt>()));
      },
      logging_after_connect::application_spdlogger,
      true },
    { "spdlog logger under the SDK's name, set_level(off)",
      [] {
        spdlog::register_logger(std::make_shared<spdlog::logger>(
          "couchbase_cxx_client_file_logger", std::make_shared<spdlog::sinks::null_sink_mt>()));
        couchbase::logger::set_level(log_level::off);
      },
      logging_after_connect::application_spdlogger,
      false },
#endif
    { "stderr closed",
      [] {
#ifndef _WIN32
        close(STDERR_FILENO);
#endif
      },
      logging_after_connect::none,
      false },
    { "stderr a pipe without a reader",
      [] {
        replace_stderr(stderr_pipe::without_reader);
      },
      logging_after_connect::none,
      false },
    { "stderr a full pipe",
      [] {
        replace_stderr(stderr_pipe::full);
      },
      logging_after_connect::none,
      false,
      level::info,
      1,
      {},
      [] {
        require(drain_full_stderr() == std::string(full_stderr_filled, 'x'));
      } },
    { "stderr a full pipe, drained before a second connect()",
      [] {
        replace_stderr(stderr_pipe::full);
      },
      logging_after_connect::none,
      false,
      level::info,
      1,
      {},
      [] {
        require(drain_full_stderr() == std::string(full_stderr_filled, 'x'));
        connect();
        require(core::logger::is_initialized());
        CB_LOG_INFO("after-drain");
        const auto written = drain_full_stderr();
        require(written.find("after-drain") != std::string::npos);
        require(written.find(cxx_warning) == std::string::npos);
      } },
    { "connect(), then connect() in a forked child",
      [] {
      },
      logging_after_connect::default_logger,
      false,
      level::info,
      1,
      {},
      [] {
#ifndef _WIN32
        core::logger::notify_fork(couchbase::fork_event::prepare);
        const auto pid = fork();
        if (pid == 0) {
          alarm(child_alarm_seconds());
          core::logger::notify_fork(couchbase::fork_event::child);
          require(!core::logger::is_initialized());
          connect();
          require(core::logger::is_initialized());
          CB_LOG_INFO("forked-probe");
          std::_Exit(0);
        }
        core::logger::notify_fork(couchbase::fork_event::parent);
        int status{};
        require(pid > 0 && waitpid(pid, &status, 0) == pid);
        require(WIFEXITED(status) && WEXITSTATUS(status) == 0);
#endif
      },
      "forked-probe" },
    // An install_default_logger() that throws has no seam to drive it from a test.
    { "connect() twice",
      [] {
      },
      logging_after_connect::default_logger,
      false,
      level::info,
      2 },
  };
  std::string failed{};
  for (const auto& row : rows) {
    try {
      const auto output = stderr_of([&row] {
        row.prepare();
        const auto* logger_before = core::logger::get();
        connect();
        const auto* logger_after_first = core::logger::get();
        for (int i = 1; i < row.connects; ++i) {
          connect();
          require(core::logger::get() == logger_after_first);
        }
        switch (row.logging) {
          case logging_after_connect::default_logger:
            require(logger_before == nullptr && core::logger::is_initialized());
            require(log_level_check(row.level));
            CB_LOG_INFO("row-probe");
            break;
          case logging_after_connect::application_logging:
            require(core::logger::get() == logger_before);
            require(logger_before != nullptr || core::logger::has_custom_callback());
            break;
          case logging_after_connect::application_spdlogger:
            require(!core::logger::is_initialized() &&
                    spdlog::get("couchbase_cxx_client_file_logger") != nullptr);
            break;
          case logging_after_connect::none:
            require(!core::logger::is_initialized() && !core::logger::has_custom_callback());
            break;
        }
        if (row.after_connect) {
          row.after_connect();
        }
      });
      assert_eq(warnings_in(output), row.cxx_warning ? 1U : 0U, row.name + ": the C++ warning");
      if (row.logging == logging_after_connect::default_logger) {
        assert_contains(output, "row-probe", row.name + ": an INFO line reaches stderr");
      }
      if (!row.other_text.empty()) {
        assert_eq(output, row.other_text, row.name + ": only the wrapper's text");
      }
      if (!row.also_on_stderr.empty()) {
        assert_contains(output, row.also_on_stderr, row.name + ": the line logged after connect()");
      }
    } catch (const test_assertion_failure& e) {
      failed += row.name + " (" + e.what() + ")\n";
    }
  }
  assert_eq(failed, std::string{}, "every row holds");
}

void
a_wrapper_warns_once_or_suppresses_the_warning(context& /* ctx */)
{
  assert_eq(stderr_of([] {
              core::logger::warn_if_logging_disabled("wrapper advice");
              core::logger::warn_if_logging_disabled("second advice");
            }),
            std::string{ "wrapper advice\n" },
            "the warning is written once per process");
  assert_eq(stderr_of([] {
              core::logger::suppress_logging_disabled_warning();
              core::logger::warn_if_logging_disabled("wrapper advice");
            }),
            std::string{},
            "a suppressed warning is not printed");
}

void
the_core_warns_only_with_the_text_in_its_options(context& /* ctx */)
{
  assert_eq(stderr_of([] {
              open_core("");
              if (core::logger::is_initialized()) {
                std::_Exit(1);
              }
            }),
            std::string{},
            "the core neither warns nor installs a logger by default");
  assert_eq(stderr_of([] {
              open_core("wrapper advice");
            }),
            std::string{ "wrapper advice\n" },
            "the core prints the text from its options");
}

void
the_environment_variable_sets_the_default_level(context& /* ctx */)
{
  using core::logger::level;
  using core::logger::should_log;
  const std::vector<std::pair<std::string, std::function<bool()>>> scenarios{
    { "debug",
      [] {
        return should_log(level::debug) && !should_log(level::trace);
      } },
    { "warn",
      [] {
        return should_log(level::warn) && !should_log(level::info);
      } },
    { "DEBUG",
      [] {
        return should_log(level::debug);
      } },
    { "verbose",
      [] {
        return should_log(level::info) && !should_log(level::debug);
      } },
    { "off",
      [] {
        return !core::logger::is_initialized();
      } },
    { "OFF",
      [] {
        return !core::logger::is_initialized();
      } },
  };
  for (const auto& [value, holds] : scenarios) {
    stderr_of([&value = value, &holds = holds] {
#ifndef _WIN32
      setenv("COUCHBASE_CXX_CLIENT_LOG_LEVEL", value.c_str(), 1);
#endif
      connect();
      require(holds());
    });
  }
}

void
the_default_logger_gives_way_to_logging_configured_after_it(context& /* ctx */)
{
  stderr_of([] {
    core::logger::install_default_logger();
    const auto* installed = core::logger::get();
    require(installed != nullptr);
    core::logger::install_default_logger();
    require(core::logger::get() == installed);
  });
  stderr_of([] {
    core::logger::install_default_logger();
    couchbase::logger::set_level(couchbase::logger::log_level::off);
    require(!core::logger::should_log(core::logger::level::critical));
  });
  stderr_of([] {
    core::logger::install_default_logger();
    std::size_t captured{ 0 };
    couchbase::logger::register_log_callback([&captured](auto, auto, const auto&) {
      ++captured;
    });
    require(!core::logger::is_initialized());
    CB_LOG_INFO("after the callback");
    require(captured == 1);
  });
  stderr_of([] {
    core::logger::install_default_logger();
    core::logger::create_blackhole_logger();
    const auto* chosen = core::logger::get();
    couchbase::logger::register_log_callback([](auto, auto, const auto&) {
    });
    require(core::logger::get() == chosen);
  });
}

// stderr_of() fails when a signal ends the child.
void
the_warning_survives_a_stderr_that_cannot_take_it(context& /* ctx */)
{
  stderr_of([] {
    replace_stderr(stderr_pipe::without_reader);
    core::logger::warn_if_logging_disabled("advice");
  });
  stderr_of([] {
    replace_stderr(stderr_pipe::full);
    core::logger::warn_if_logging_disabled("advice");
  });
}

} // namespace

auto
tests() -> test_suite
{
  return {
    suite_name,
    {
      { CASE(connect_leaves_logs_or_a_warning_after_every_configuration),
        {},
        timeout::integration },
      { CASE(a_wrapper_warns_once_or_suppresses_the_warning), {}, timeout::integration },
      { CASE(the_core_warns_only_with_the_text_in_its_options), {}, timeout::integration },
      { CASE(the_warning_survives_a_stderr_that_cannot_take_it), {}, timeout::integration },
      { CASE(the_environment_variable_sets_the_default_level), {}, timeout::integration },
      { CASE(the_default_logger_gives_way_to_logging_configured_after_it),
        {},
        timeout::integration },
    },
  };
}

} // namespace couchbase::test
