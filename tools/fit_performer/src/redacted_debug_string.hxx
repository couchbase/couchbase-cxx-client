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

#include <google/protobuf/descriptor.h>
#include <google/protobuf/descriptor.pb.h>
#include <google/protobuf/message.h>

#include <memory>
#include <string>
#include <string_view>

namespace TxnSvcUtils
{
namespace detail
{
inline auto
is_secret_field_name(std::string_view name) -> bool
{
  return name == "password" || name == "cluster_password" || name == "new_password" ||
         name == "api_key" || name == "jwt" || name == "key" || name == "cert";
}

inline void
clear_secret_fields(google::protobuf::Message& message)
{
  const auto* descriptor = message.GetDescriptor();
  const auto* reflection = message.GetReflection();
  for (int i = 0; i < descriptor->field_count(); ++i) {
    const auto* field = descriptor->field(i);
    if (field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_STRING) {
      // The key of a map entry is the map's own key, not a credential.
      if (is_secret_field_name(field->name()) && !descriptor->options().map_entry()) {
        reflection->ClearField(&message, field);
      }
    } else if (field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) {
      if (field->is_repeated()) {
        for (int n = 0, size = reflection->FieldSize(message, field); n < size; ++n) {
          clear_secret_fields(*reflection->MutableRepeatedMessage(&message, field, n));
        }
      } else if (reflection->HasField(message, field)) {
        clear_secret_fields(*reflection->MutableMessage(&message, field));
      }
    }
  }
}
} // namespace detail

/**
 * DebugString() of a copy of the message with every string or bytes field named password,
 * cluster_password, new_password, api_key, jwt, key or cert cleared, at any depth. A secret under
 * another field name is not cleared.
 */
inline auto
redacted_debug_string(const google::protobuf::Message& message) -> std::string
{
  const std::unique_ptr<google::protobuf::Message> copy{ message.New() };
  copy->CopyFrom(message);
  detail::clear_secret_fields(*copy);
  return copy->DebugString();
}
} // namespace TxnSvcUtils
