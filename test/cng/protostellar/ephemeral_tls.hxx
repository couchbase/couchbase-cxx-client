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

#pragma once

#include "framework/test_framework.hxx"

// BoringSSL's vendored headers are passed via -I so they take precedence over system OpenSSL.
// Suppress C-style cast, useless cast and GNU extension warnings emitted by those headers under
// -Werror.
#if defined(__clang__) || defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wold-style-cast"
#pragma GCC diagnostic ignored "-Wpedantic"
#endif
#if defined(__clang__)
#pragma clang diagnostic ignored "-Wgnu-anonymous-struct"
#pragma clang diagnostic ignored "-Wnested-anon-types"
#elif defined(__GNUC__)
#pragma GCC diagnostic ignored "-Wuseless-cast"
#endif
#include <openssl/bio.h>
#include <openssl/ec.h>
#include <openssl/evp.h>
#include <openssl/obj_mac.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#if defined(__clang__) || defined(__GNUC__)
#pragma GCC diagnostic pop
#endif

#include <cstddef>
#include <memory>
#include <string>

namespace couchbase::test
{
struct ephemeral_tls_pair {
  std::string private_key_pem{};
  std::string certificate_pem{};
};

inline auto
make_ephemeral_self_signed_tls(const std::string& common_name = "127.0.0.1") -> ephemeral_tls_pair
{
  std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> key_ctx{
    EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr), &EVP_PKEY_CTX_free
  };
  assert_true(key_ctx != nullptr && EVP_PKEY_keygen_init(key_ctx.get()) == 1 &&
                EVP_PKEY_CTX_set_ec_paramgen_curve_nid(key_ctx.get(), NID_X9_62_prime256v1) == 1,
              "EC keygen context initialized");
  EVP_PKEY* raw_key = nullptr;
  assert_true(EVP_PKEY_keygen(key_ctx.get(), &raw_key) == 1 && raw_key != nullptr,
              "ephemeral EC key generated");
  std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key{ raw_key, &EVP_PKEY_free };

  std::unique_ptr<X509, decltype(&X509_free)> cert{ X509_new(), &X509_free };
  assert_true(cert != nullptr, "X509 allocated");
  ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), 1);
  X509_gmtime_adj(X509_getm_notBefore(cert.get()), 0);
  X509_gmtime_adj(X509_getm_notAfter(cert.get()), 3600);
  X509_set_pubkey(cert.get(), key.get());
  std::unique_ptr<X509_NAME, decltype(&X509_NAME_free)> name{ X509_NAME_new(), &X509_NAME_free };
  assert_true(name != nullptr, "X509_NAME allocated");
  assert_true(
    X509_NAME_add_entry_by_txt(name.get(),
                               "CN",
                               MBSTRING_ASC,
                               reinterpret_cast<const unsigned char*>(common_name.c_str()),
                               -1,
                               -1,
                               0) == 1,
    "the common name is set");
  X509_set_subject_name(cert.get(), name.get());
  X509_set_issuer_name(cert.get(), name.get());
  assert_true(X509_sign(cert.get(), key.get(), EVP_sha256()) > 0, "certificate signed");

  auto bio_to_string = [](BIO* bio) -> std::string {
    char* data = nullptr;
    const auto len = BIO_ctrl(bio, BIO_CTRL_INFO, 0, &data);
    assert_true(len > 0 && data != nullptr, "PEM serialized to memory BIO");
    return std::string(data, static_cast<std::size_t>(len));
  };

  std::unique_ptr<BIO, decltype(&BIO_free)> key_bio{ BIO_new(BIO_s_mem()), &BIO_free };
  assert_true(
    key_bio != nullptr &&
      PEM_write_bio_PrivateKey(key_bio.get(), key.get(), nullptr, nullptr, 0, nullptr, nullptr) > 0,
    "private key serialized");
  std::unique_ptr<BIO, decltype(&BIO_free)> cert_bio{ BIO_new(BIO_s_mem()), &BIO_free };
  assert_true(cert_bio != nullptr && PEM_write_bio_X509(cert_bio.get(), cert.get()) > 0,
              "certificate serialized");

  return { bio_to_string(key_bio.get()), bio_to_string(cert_bio.get()) };
}
} // namespace couchbase::test
