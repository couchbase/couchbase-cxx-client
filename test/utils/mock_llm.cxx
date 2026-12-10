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

#include "mock_llm.hxx"

#include "core/utils/json.hxx"

#include <asio/buffer.hpp>
#include <asio/buffers_iterator.hpp>
#include <asio/completion_condition.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/address_v4.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/read.hpp>
#include <asio/read_until.hpp>
#include <asio/streambuf.hpp>
#include <asio/write.hpp>
#include <tao/json/value.hpp>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>

namespace test::utils
{
const std::string mock_llm::default_content =
  "```sql\nSELECT h.name FROM `travel-sample`.inventory.hotel h WHERE h.city = \"Paris\" LIMIT "
  "2\n```";

const std::string mock_llm::path_prefix{ "/couchbase-cxx-mock-llm/" };

namespace
{
// Bodies larger than this are refused, so a corrupt length cannot make the mock wait or allocate
// without bound.
constexpr std::size_t max_body_size = 64 * 1024 * 1024;

auto
lowercase(std::string text) -> std::string
{
  std::transform(text.begin(), text.end(), text.begin(), [](unsigned char c) {
    return static_cast<char>(std::tolower(c));
  });
  return text;
}

// The request body length, or std::nullopt when the framing is anything but one well-formed
// Content-Length: absent, malformed, over max_body_size, or alongside Transfer-Encoding.
auto
content_length(const std::string& headers) -> std::optional<std::size_t>
{
  const auto lower = lowercase(headers);
  if (lower.find("\r\ntransfer-encoding:") != std::string::npos) {
    return {};
  }
  const std::string name{ "\r\ncontent-length:" };
  const auto pos = lower.find(name);
  if (pos == std::string::npos || lower.find(name, pos + 1) != std::string::npos) {
    return {};
  }
  auto first = lower.data() + pos + name.size();
  const auto* last = lower.data() + lower.find("\r\n", pos + name.size());
  while (first < last && (*first == ' ' || *first == '\t')) {
    ++first;
  }
  std::size_t value{};
  const auto [end, ec] = std::from_chars(first, last, value);
  if (ec != std::errc{} || end == first || value > max_body_size) {
    return {};
  }
  for (const auto* rest = end; rest < last; ++rest) {
    if (*rest != ' ' && *rest != '\t') {
      return {};
    }
  }
  return value;
}

auto
bad_request() -> std::string
{
  return "HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n";
}

auto
completion(const std::string& content) -> std::string
{
  const tao::json::value reply{
    { "id", "chatcmpl-mock" },
    { "object", "chat.completion" },
    { "created", 0 },
    { "model", "mock-model" },
    { "choices",
      tao::json::value::array({
        {
          { "index", 0 },
          { "message", { { "role", "assistant" }, { "content", content } } },
          { "finish_reason", "stop" },
        },
      }) },
    { "usage", { { "prompt_tokens", 11 }, { "completion_tokens", 7 }, { "total_tokens", 18 } } },
  };
  auto body = couchbase::core::utils::json::generate(reply);
  return "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: "
         "close\r\nContent-Length: " +
         std::to_string(body.size()) + "\r\n\r\n" + body;
}
} // namespace

struct mock_llm::impl {
  explicit impl(std::string host)
    : advertised_host{ std::move(host) }
  {
  }

  void accept()
  {
    acceptor.async_accept([self = this](std::error_code ec, asio::ip::tcp::socket s) {
      if (ec) {
        return;
      }
      self->serve(std::make_shared<asio::ip::tcp::socket>(std::move(s)));
      self->accept();
    });
  }

  void respond(const std::shared_ptr<asio::ip::tcp::socket>& socket, std::string text)
  {
    auto reply = std::make_shared<std::string>(std::move(text));
    asio::async_write(*socket,
                      asio::buffer(*reply),
                      [socket, reply](std::error_code /* ec */, std::size_t /* bytes */) {
                        std::error_code ignored;
                        socket->shutdown(asio::ip::tcp::socket::shutdown_both, ignored);
                      });
  }

  void reject(const std::shared_ptr<asio::ip::tcp::socket>& socket, std::string why)
  {
    {
      const std::scoped_lock lock(mutex);
      errors.emplace_back(std::move(why));
    }
    respond(socket, bad_request());
  }

  // Nothing thrown in a handler may leave io.run(): on this thread that is std::terminate, which
  // skips every destructor in the test process.
  void serve(std::shared_ptr<asio::ip::tcp::socket> socket)
  {
    auto buffer = std::make_shared<asio::streambuf>(max_body_size + 64 * 1024);
    asio::async_read_until(
      *socket,
      *buffer,
      "\r\n\r\n",
      [self = this, socket, buffer](std::error_code ec, std::size_t header_end) {
        if (ec) {
          return;
        }
        try {
          const std::string headers{ asio::buffers_begin(buffer->data()),
                                     asio::buffers_begin(buffer->data()) +
                                       static_cast<std::ptrdiff_t>(header_end) };
          buffer->consume(header_end);
          const auto length = content_length(headers);
          if (!length) {
            return self->reject(socket, "unsupported request framing: " + headers);
          }
          const auto missing =
            length.value() > buffer->size() ? length.value() - buffer->size() : 0;
          asio::async_read(*socket,
                           *buffer,
                           asio::transfer_exactly(missing),
                           [self, socket, buffer, length = length.value()](
                             std::error_code read_ec, std::size_t /* bytes */) {
                             if (read_ec) {
                               return;
                             }
                             try {
                               std::string body{ asio::buffers_begin(buffer->data()),
                                                 asio::buffers_begin(buffer->data()) +
                                                   static_cast<std::ptrdiff_t>(length) };
                               std::string reply;
                               {
                                 const std::scoped_lock lock(self->mutex);
                                 self->bodies.emplace_back(std::move(body));
                                 reply = completion(self->content);
                               }
                               self->respond(socket, std::move(reply));
                             } catch (const std::exception& e) {
                               self->reject(socket, e.what());
                             }
                           });
        } catch (const std::exception& e) {
          self->reject(socket, e.what());
        }
      });
  }

  std::string advertised_host;
  asio::io_context io{};
  asio::ip::tcp::acceptor acceptor{ io, { asio::ip::address_v4::any(), 0 } };
  // Read once here: the acceptor is not safe to query while async_accept is pending.
  std::uint16_t port{ acceptor.local_endpoint().port() };
  std::thread thread{};

  mutable std::mutex mutex{};
  std::string content{ default_content };
  std::vector<std::string> bodies{};
  std::vector<std::string> errors{};
};

mock_llm::mock_llm(std::string advertised_host)
  : impl_{ std::make_unique<impl>(std::move(advertised_host)) }
{
  impl_->accept();
  impl_->thread = std::thread([io = &impl_->io]() {
    io->run();
  });
}

mock_llm::~mock_llm()
{
  impl_->io.stop();
  impl_->thread.join();
}

auto
mock_llm::origin() const -> std::string
{
  return "http://" + impl_->advertised_host + ":" + std::to_string(impl_->port);
}

auto
mock_llm::endpoint() const -> std::string
{
  return origin() + path_prefix + "v1/chat/completions";
}

void
mock_llm::reply_with(std::string content)
{
  const std::scoped_lock lock(impl_->mutex);
  impl_->content = std::move(content);
}

auto
mock_llm::requests() const -> std::vector<std::string>
{
  const std::scoped_lock lock(impl_->mutex);
  return impl_->bodies;
}

auto
mock_llm::protocol_errors() const -> std::vector<std::string>
{
  const std::scoped_lock lock(impl_->mutex);
  return impl_->errors;
}
} // namespace test::utils
