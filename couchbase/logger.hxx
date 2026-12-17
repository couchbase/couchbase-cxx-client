/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-Present Couchbase, Inc.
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

#include <exception>
#include <functional>
#include <string>
#include <string_view>
#include <utility>

namespace couchbase::logger
{
enum class log_level {
  trace,
  debug,
  info,
  warn,
  error,
  critical,
  off,
};

struct log_location {
  std::string file;
  std::string function;
  int line;
};

/**
 * Thrown when the file of a logger cannot be opened. what() names the file and the error of the
 * operating system.
 */
class initialization_error : public std::exception
{
public:
  explicit initialization_error(std::string message)
    : message_{ std::move(message) }
  {
  }

  [[nodiscard]] auto what() const noexcept -> const char* override
  {
    return message_.c_str();
  }

private:
  std::string message_;
};

using log_callback = std::function<void(std::string_view, log_level, log_location)>;

void
register_log_callback(const log_callback& callback);

void
unregister_log_callback();

void
set_level(log_level level);

/**
 * Logs to standard error, at @ref log_level::info and above.
 *
 * @note @ref cluster::connect() writes a warning to standard error, at most once per process, when
 * no console logger, file logger or log callback is installed. To run without SDK logging and
 * without the warning, call this function and then @ref set_level() with @ref log_level::off.
 */
void
initialize_console_logger();

/**
 * Logs to a file and to standard error, at @ref log_level::info and above.
 *
 * @param filename the path and the first part of the name of the file. When it is empty, the logger
 * writes to standard error only.
 * @throws initialization_error if the file cannot be opened. A logger installed before stays in
 * place.
 */
void
initialize_file_logger(std::string_view filename);

/**
 * Logs the raw bytes of every MCBP, HTTP and DNS exchange at trace level, to @p filename and to
 * standard error.
 *
 * The bytes are not redacted. They include the cluster credentials (the HTTP `Authorization`
 * header) and request bodies, such as conversational query `natural_cred` and `natural_config`.
 * Treat the output as a credential store.
 *
 * @param filename the path and the first part of the name of the file
 * @throws initialization_error if @p filename is empty or the file cannot be opened. A protocol
 * logger installed before stays in place.
 */
void
initialize_protocol_logger(std::string_view filename);

void
flush_all_loggers();

void
shutdown_all_loggers();
} // namespace couchbase::logger
