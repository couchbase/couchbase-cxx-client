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

#pragma once

#include <asio/buffer.hpp>
#include <asio/error_code.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/address.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/steady_timer.hpp>
#include <asio/write.hpp>

#include <array>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace couchbase::test::utils
{
// A single-node KV server on an ephemeral loopback port, for tests of how the SDK connects and
// reconnects. It serves bucket "default" with SASL PLAIN only, so a client must authenticate with
// password_authenticator::ldap_compatible(). GET always answers not_found; every opcode it does not
// serve is answered with unknown_command.
//
// Two faults model a node whose front end is overloaded:
//
// - login_delay(): SASL_AUTH is answered only after the delay.
// - stall(): nothing is answered on any connection, new or existing, until resume().
//
// When FAKE_KV_NODE_TRACE names a file, every accept, HELLO, bootstrap and drop is appended to it
// as "<ms since the node started> <event> <client id>" when the node is destroyed.
//
// Frames are encoded by hand so that the server shares no code with the SDK it serves.
class fake_kv_node
{
public:
  using clock = std::chrono::steady_clock;

  // A HELLO, which the SDK sends first on every connection: the client id from its key, and when
  // it arrived.
  struct hello_event {
    std::string client_id;
    std::string connection_id; // "<client id>/<session id>"
    clock::time_point time;
  };

  // With a query port, the node also advertises the query service on that port. With an alternate
  // network name, the node's entry in both configurations carries an alternate address of that
  // name, with the given hostname and the node's own ports.
  explicit fake_kv_node(std::optional<std::uint16_t> query_port = std::nullopt,
                        const std::string& alternate_network = {},
                        const std::string& alternate_hostname = {})
  {
    std::string services = R"("kv":)" + std::to_string(port_);
    if (query_port.has_value()) {
      services += R"(,"n1ql":)" + std::to_string(*query_port);
    }
    const auto alternate = alternate_network.empty()
                             ? std::string{}
                             : R"(,"alternateAddresses":{")" + alternate_network +
                                 R"(":{"hostname":")" + alternate_hostname + R"("}})";
    const auto nodes_ext = R"("nodesExt":[{"thisNode":true,"hostname":"127.0.0.1","services":{)" +
                           services + "}" + alternate + "}]";
    cluster_config_ = R"({"rev":1,)" + nodes_ext + "}";
    std::string vbucket_map;
    for (std::uint16_t i = 0; i < 1024; ++i) {
      vbucket_map += i == 0 ? "[0]" : ",[0]";
    }
    bucket_config_ = R"({"rev":1,"name":"default","nodeLocator":"vbucket",)"
                     R"("bucketCapabilities":["collections","xattr","cccp"],)" +
                     nodes_ext +
                     R"(,"vBucketServerMap":{"hashAlgorithm":"CRC","numReplicas":0,)"
                     R"("serverList":["127.0.0.1:)" +
                     std::to_string(port_) + R"("],"vBucketMap":[)" + vbucket_map + "]}}";
    accept();
    io_thread_ = std::thread([this] {
      ctx_.run();
    });
  }

  ~fake_kv_node()
  {
    asio::post(ctx_, [this] {
      asio::error_code ignored;
      acceptor_.close(ignored);
      for (const auto& conn : connections_) {
        conn->close();
      }
    });
    io_thread_.join();
    const std::scoped_lock lock(mutex_);
    held_requests_.clear();
  }

  fake_kv_node(const fake_kv_node&) = delete;
  fake_kv_node(fake_kv_node&&) = delete;
  auto operator=(const fake_kv_node&) -> fake_kv_node& = delete;
  auto operator=(fake_kv_node&&) -> fake_kv_node& = delete;

  // host:port of this node, for a connection string that names several nodes.
  [[nodiscard]] auto address() const -> std::string
  {
    return "127.0.0.1:" + std::to_string(port_);
  }

  [[nodiscard]] auto port() const -> std::uint16_t
  {
    return port_;
  }

  [[nodiscard]] auto connection_string() const -> std::string
  {
    return "couchbase://" + address();
  }

  void login_delay(std::chrono::milliseconds delay)
  {
    const std::scoped_lock lock(mutex_);
    login_delay_ = delay;
  }

  void stall()
  {
    const std::scoped_lock lock(mutex_);
    stalled_ = true;
  }

  void resume()
  {
    const std::scoped_lock lock(mutex_);
    stalled_ = false;
  }

  // Answers every later request with this opcode with the status and JSON value.
  void answer(std::uint8_t opcode, std::uint16_t status, std::string json = {})
  {
    const std::scoped_lock lock(mutex_);
    const std::uint8_t datatype = json.empty() ? 0x00 : 0x01;
    answers_[opcode] = { status, {}, std::move(json), datatype };
  }

  // Answers every later request with this opcode with raw extras and value bytes.
  void answer_raw(std::uint8_t opcode,
                  std::uint16_t status,
                  std::string extras = {},
                  std::string value = {})
  {
    const std::scoped_lock lock(mutex_);
    answers_[opcode] = { status, std::move(extras), std::move(value), 0x00 };
  }

  // Holds every later request with this opcode until release_held() answers it.
  void hold(std::uint8_t opcode)
  {
    const std::scoped_lock lock(mutex_);
    held_opcodes_.insert(opcode);
  }

  [[nodiscard]] auto wait_for_held(std::uint8_t opcode,
                                   std::size_t count,
                                   std::chrono::milliseconds budget) -> bool
  {
    std::unique_lock lock(mutex_);
    return held_cv_.wait_for(lock, budget, [this, opcode, count] {
      const auto it = held_requests_.find(opcode);
      return it != held_requests_.end() && it->second.size() >= count;
    });
  }

  void release_held(std::uint8_t opcode,
                    std::uint16_t status,
                    std::string extras = {},
                    std::string value = {})
  {
    std::vector<held_request> pending;
    {
      const std::scoped_lock lock(mutex_);
      if (const auto it = held_requests_.find(opcode); it != held_requests_.end()) {
        pending = std::move(it->second);
        held_requests_.erase(it);
      }
    }
    if (pending.empty()) {
      return;
    }
    auto done = std::make_shared<std::promise<void>>();
    auto future = done->get_future();
    asio::post(ctx_,
               [pending = std::move(pending),
                status,
                extras = std::move(extras),
                value = std::move(value),
                done]() mutable {
                 for (const auto& entry : pending) {
                   entry.conn->send_raw_response(entry.req, status, extras, value);
                 }
                 done->set_value();
               });
    future.wait();
  }

  [[nodiscard]] auto received(std::uint8_t opcode) const -> std::size_t
  {
    const std::scoped_lock lock(mutex_);
    if (const auto it = received_.find(opcode); it != received_.end()) {
      return it->second;
    }
    return 0;
  }

  // Leaves every later request with this opcode without an answer.
  void ignore(std::uint8_t opcode)
  {
    const std::scoped_lock lock(mutex_);
    ignored_.insert(opcode);
  }

  // While enabled, the node pushes the cluster configuration right before it answers
  // get_cluster_config on a connection without a bucket. Both carry the same revision.
  void push_before_cluster_config(bool enabled)
  {
    const std::scoped_lock lock(mutex_);
    push_before_cluster_config_ = enabled;
  }

  // While enabled, a connection that selected the bucket is closed once it has been sent the bucket
  // configuration: the node accepts every session and then drops it.
  void close_bucket_sessions_after_bootstrap(bool enabled)
  {
    const std::scoped_lock lock(mutex_);
    close_bucket_sessions_after_bootstrap_ = enabled;
  }

  // Closes every open connection, as a node restart does.
  void drop_all_connections()
  {
    std::promise<void> done;
    asio::post(ctx_, [this, &done] {
      for (const auto& conn : connections_) {
        conn->close();
      }
      done.set_value();
    });
    done.get_future().wait();
  }

  void reset_counters()
  {
    const std::scoped_lock lock(mutex_);
    accepted_ = 0;
    bootstrapped_ = 0;
    hellos_.clear();
    received_.clear();
  }

  [[nodiscard]] auto accepted() const -> std::size_t
  {
    const std::scoped_lock lock(mutex_);
    return accepted_;
  }

  // Connections that authenticated and then asked for the cluster configuration, which is the last
  // step of the SDK's bootstrap.
  [[nodiscard]] auto bootstrapped() const -> std::size_t
  {
    const std::scoped_lock lock(mutex_);
    return bootstrapped_;
  }

  [[nodiscard]] auto connection_ids() const -> std::vector<std::string>
  {
    const std::scoped_lock lock(mutex_);
    std::vector<std::string> result;
    for (const auto& event : hellos_) {
      result.push_back(event.connection_id);
    }
    return result;
  }

  [[nodiscard]] auto hellos_by_client() const
    -> std::map<std::string, std::vector<clock::time_point>>
  {
    const std::scoped_lock lock(mutex_);
    std::map<std::string, std::vector<clock::time_point>> result;
    for (const auto& event : hellos_) {
      result[event.client_id].push_back(event.time);
    }
    return result;
  }

  // When each session sent its first HELLO, per client. A session's attempts share its
  // "<client id>/<session id>", so this counts sessions rather than connection attempts.
  [[nodiscard]] auto session_starts_by_client() const
    -> std::map<std::string, std::vector<clock::time_point>>
  {
    const std::scoped_lock lock(mutex_);
    std::set<std::string> seen;
    std::map<std::string, std::vector<clock::time_point>> result;
    for (const auto& event : hellos_) {
      if (seen.insert(event.connection_id).second) {
        result[event.client_id].push_back(event.time);
      }
    }
    return result;
  }

private:
  struct raw_answer {
    std::uint16_t status{ 0 };
    std::string extras{};
    std::string value{};
    std::uint8_t datatype{ 0 };
  };

  struct frame {
    std::string header;
    std::uint8_t opcode{ 0 };
    std::string key;
    std::string value;
  };

  class connection : public std::enable_shared_from_this<connection>
  {
  public:
    connection(fake_kv_node& node, asio::ip::tcp::socket socket)
      : node_{ node }
      , socket_{ std::move(socket) }
      , login_timer_{ node.ctx_ }
    {
    }

    void start()
    {
      read();
    }

    void close()
    {
      asio::error_code ignored;
      login_timer_.cancel();
      socket_.close(ignored);
    }

    void send_raw_response(const frame& req,
                           std::uint16_t status,
                           std::string_view extras,
                           std::string_view value)
    {
      if (!socket_.is_open()) {
        return;
      }
      respond(req, status, value, 0x00, extras);
      flush();
    }

  private:
    static constexpr std::size_t header_size = 24;

    static auto read16(const unsigned char* p) -> std::uint16_t
    {
      return static_cast<std::uint16_t>((p[0] << 8U) | p[1]);
    }

    static auto read32(const unsigned char* p) -> std::uint32_t
    {
      return (static_cast<std::uint32_t>(p[0]) << 24U) | (static_cast<std::uint32_t>(p[1]) << 16U) |
             (static_cast<std::uint32_t>(p[2]) << 8U) | static_cast<std::uint32_t>(p[3]);
    }

    template<typename T>
    static void put_be(std::string& out, T value)
    {
      for (auto shift = static_cast<int>(sizeof(T) * 8) - 8; shift >= 0; shift -= 8) {
        out.push_back(static_cast<char>((value >> static_cast<unsigned>(shift)) & 0xffU));
      }
    }

    void read()
    {
      socket_.async_read_some(asio::buffer(chunk_),
                              [self = shared_from_this()](asio::error_code ec, std::size_t n) {
                                if (ec) {
                                  return self->drop();
                                }
                                self->input_.append(self->chunk_.data(), n);
                                if (!self->dispatch()) {
                                  return self->drop();
                                }
                                self->flush();
                                self->read();
                              });
    }

    void drop()
    {
      close();
      node_.connections_.erase(shared_from_this());
    }

    auto dispatch() -> bool
    {
      std::size_t offset = 0;
      while (input_.size() - offset >= header_size) {
        const auto* h = reinterpret_cast<const unsigned char*>(input_.data() + offset);
        const std::size_t body_size = read32(h + 8);
        if (h[0] != 0x80 && h[0] != 0x08) {
          return false;
        }
        if (input_.size() - offset - header_size < body_size) {
          break;
        }
        const bool alt = h[0] == 0x08;
        const std::size_t framing_size = alt ? h[2] : 0;
        const std::size_t key_size = alt ? h[3] : read16(h + 2);
        const std::size_t extras_size = h[4];
        if (framing_size + extras_size + key_size > body_size) {
          return false;
        }
        const auto body = offset + header_size + framing_size;
        handle({ input_.substr(offset, header_size),
                 h[1],
                 input_.substr(body + extras_size, key_size),
                 input_.substr(body + extras_size + key_size,
                               body_size - framing_size - extras_size - key_size) });
        offset += header_size + body_size;
      }
      input_.erase(0, offset);
      return true;
    }

    void respond(const frame& req,
                 std::uint16_t status,
                 std::string_view value = {},
                 std::uint8_t datatype = 0,
                 std::string_view extras = {})
    {
      output_.push_back(static_cast<char>(0x81));
      output_.push_back(static_cast<char>(req.opcode));
      put_be<std::uint16_t>(output_, 0);
      output_.push_back(static_cast<char>(extras.size())); // extras
      output_.push_back(static_cast<char>(datatype));
      put_be(output_, status);
      put_be(output_, static_cast<std::uint32_t>(extras.size() + value.size()));
      output_.append(req.header, 12, 4); // opaque
      put_be<std::uint64_t>(output_, 0); // cas
      output_.append(extras);
      output_.append(value);
    }

    // A cluster_map_change_notification that names no bucket.
    void push(std::string_view config)
    {
      output_.push_back(static_cast<char>(0x82));
      output_.push_back(0x01);
      put_be<std::uint16_t>(output_, 0); // key
      output_.push_back(4);              // extras
      output_.push_back(0x01);           // JSON
      put_be<std::uint16_t>(output_, 0); // vbucket
      put_be(output_, static_cast<std::uint32_t>(4 + config.size()));
      put_be<std::uint32_t>(output_, 0); // opaque
      put_be<std::uint64_t>(output_, 0); // cas
      put_be<std::uint32_t>(output_, 1); // extras: protocol revision
      output_.append(config);
    }

    void handle(const frame& req)
    {
      std::chrono::milliseconds login_delay{};
      bool close_after_bootstrap{ false };
      bool push_before_config{ false };
      {
        const std::scoped_lock lock(node_.mutex_);
        ++node_.received_[req.opcode];
        // HELLO: the key is {"a":"<agent>","i":"<client id>/<session id>"}
        if (req.opcode == 0x1f) {
          std::string client_id;
          std::string connection_id;
          if (const auto start = req.key.find(R"("i":")"); start != std::string::npos) {
            const auto end = req.key.find('/', start + 5);
            client_id = req.key.substr(start + 5, end == std::string::npos ? end : end - start - 5);
            connection_id = req.key.substr(start + 5, req.key.find('"', start + 5) - start - 5);
          }
          node_.hellos_.push_back({ client_id, connection_id, clock::now() });
        }
        if (node_.stalled_ || node_.ignored_.count(req.opcode) > 0) {
          return;
        }
        if (node_.held_opcodes_.count(req.opcode) > 0) {
          node_.held_requests_[req.opcode].push_back({ shared_from_this(), req });
          node_.held_cv_.notify_all();
          return;
        }
        if (const auto it = node_.answers_.find(req.opcode); it != node_.answers_.end()) {
          const auto& ans = it->second;
          return respond(req, ans.status, ans.value, ans.datatype, ans.extras);
        }
        if (req.opcode == 0xb5 && authenticated_) {
          ++node_.bootstrapped_;
        }
        login_delay = node_.login_delay_;
        close_after_bootstrap = node_.close_bucket_sessions_after_bootstrap_;
        push_before_config = node_.push_before_cluster_config_;
      }
      switch (req.opcode) {
        case 0x1f: { // HELLO: accept xerror, select_bucket, json and collections
          std::string accepted;
          for (std::size_t i = 0; i + 1 < req.value.size(); i += 2) {
            const auto f = read16(reinterpret_cast<const unsigned char*>(req.value.data() + i));
            if (f == 0x07 || f == 0x08 || f == 0x0b || f == 0x12) {
              put_be(accepted, f);
            }
          }
          return respond(req, 0x00, accepted);
        }
        case 0x20: // SASL_LIST_MECHS
          return respond(req, 0x00, "PLAIN");
        case 0x21: // SASL_AUTH
          if (login_delay.count() == 0) {
            authenticated_ = true;
            return respond(req, 0x00);
          }
          login_timer_.expires_after(login_delay);
          login_timer_.async_wait([self = shared_from_this(), req](asio::error_code ec) {
            if (ec) {
              return;
            }
            self->authenticated_ = true;
            self->respond(req, 0x00);
            self->flush();
          });
          return;
        case 0xfe: // GET_ERROR_MAP
          return respond(req, 0x00, R"({"version":2,"revision":1,"errors":{}})", 0x01);
        case 0x89: // SELECT_BUCKET
          bucket_selected_ = req.key == "default";
          return respond(req, bucket_selected_ ? 0x00 : 0x24);
        case 0xb5: // GET_CLUSTER_CONFIG
          closing_ = bucket_selected_ && close_after_bootstrap;
          if (push_before_config && !bucket_selected_) {
            push(node_.cluster_config_);
          }
          return respond(
            req, 0x00, bucket_selected_ ? node_.bucket_config_ : node_.cluster_config_, 0x01);
        case 0x00: // GET
          return respond(req, 0x01);
        default:
          return respond(req, 0x81);
      }
    }

    void flush()
    {
      if (writing_ || output_.empty()) {
        return;
      }
      writing_ = true;
      std::swap(sending_, output_);
      output_.clear();
      asio::async_write(socket_,
                        asio::buffer(sending_),
                        [self = shared_from_this()](asio::error_code ec, std::size_t) {
                          self->writing_ = false;
                          if (ec || (self->closing_ && self->output_.empty())) {
                            return self->drop();
                          }
                          self->flush();
                        });
    }

    fake_kv_node& node_;
    asio::ip::tcp::socket socket_;
    asio::steady_timer login_timer_;
    std::array<char, std::size_t{ 16 } * 1024> chunk_{};
    std::string input_{};
    std::string output_{};
    std::string sending_{};
    bool writing_{ false };
    bool authenticated_{ false };
    bool bucket_selected_{ false };
    // Close once the pending output is written.
    bool closing_{ false };
  };

  void accept()
  {
    acceptor_.async_accept([this](asio::error_code ec, asio::ip::tcp::socket socket) {
      if (ec || !acceptor_.is_open()) {
        return;
      }
      {
        const std::scoped_lock lock(mutex_);
        ++accepted_;
      }
      const auto conn = std::make_shared<connection>(*this, std::move(socket));
      connections_.insert(conn);
      conn->start();
      accept();
    });
  }

  asio::io_context ctx_{ 1 };
  asio::ip::tcp::acceptor acceptor_{ ctx_, { asio::ip::make_address("127.0.0.1"), 0 } };
  std::uint16_t port_{ acceptor_.local_endpoint().port() };
  std::string cluster_config_{};
  std::string bucket_config_{};
  std::set<std::shared_ptr<connection>> connections_{}; // touched only on the io thread
  std::thread io_thread_{};

  struct held_request {
    std::shared_ptr<connection> conn;
    frame req;
  };

  mutable std::mutex mutex_{};
  std::condition_variable held_cv_{};
  std::chrono::milliseconds login_delay_{ 0 };
  bool stalled_{ false };
  std::map<std::uint8_t, raw_answer> answers_{};
  std::set<std::uint8_t> ignored_{};
  std::set<std::uint8_t> held_opcodes_{};
  std::map<std::uint8_t, std::vector<held_request>> held_requests_{};
  std::map<std::uint8_t, std::size_t> received_{};
  bool push_before_cluster_config_{ false };
  bool close_bucket_sessions_after_bootstrap_{ false };
  std::size_t accepted_{ 0 };
  std::size_t bootstrapped_{ 0 };
  std::vector<hello_event> hellos_{};
};

} // namespace couchbase::test::utils
