include(${CMAKE_CURRENT_LIST_DIR}/DeriveVersion.cmake)

function(assert_eq name actual expected)
  if(NOT "${actual}" STREQUAL "${expected}")
    message(FATAL_ERROR "${name}: expected '${expected}', got '${actual}'")
  endif()
endfunction()

function(check_case label proj desc rev build exp_semver exp_pkg_ver exp_pkg_rel exp_apk exp_commits exp_snap)
  couchbase_cxx_derive_version(
    PROJECT_VERSION "${proj}"
    GIT_DESCRIBE "${desc}"
    GIT_REVISION_SHORT "${rev}"
    BUILD_NUMBER "${build}")
  assert_eq("${label} SEMVER" "${COUCHBASE_CXX_CLIENT_SEMVER}" "${exp_semver}")
  assert_eq("${label} PACKAGE_VERSION" "${COUCHBASE_CXX_CLIENT_PACKAGE_VERSION}" "${exp_pkg_ver}")
  assert_eq("${label} PACKAGE_RELEASE" "${COUCHBASE_CXX_CLIENT_PACKAGE_RELEASE}" "${exp_pkg_rel}")
  assert_eq("${label} APK_VERSION" "${COUCHBASE_CXX_CLIENT_APK_VERSION}" "${exp_apk}")
  assert_eq("${label} NUMBER_OF_COMMITS" "${COUCHBASE_CXX_CLIENT_NUMBER_OF_COMMITS}" "${exp_commits}")
  assert_eq("${label} IS_SNAPSHOT" "${COUCHBASE_CXX_CLIENT_IS_SNAPSHOT}" "${exp_snap}")
  if(PRINT_ORDER_LIST)
    message(STATUS "ORDER|${COUCHBASE_CXX_CLIENT_PACKAGE_VERSION}-${COUCHBASE_CXX_CLIENT_PACKAGE_RELEASE}|${COUCHBASE_CXX_CLIENT_APK_VERSION}-r${build}|${COUCHBASE_CXX_CLIENT_SEMVER}")
  endif()
endfunction()

# Note: 0xab = 171 -> 71, 0xcd = 205 -> 05, 0xef = 239 -> 39 => sha_pack = 710539
#       0x12 = 18  -> 18, 0x34 = 52  -> 52, 0x56 = 86  -> 86 => sha_pack = 185286

# 1. Exact final release tag (long and bare forms).
check_case("exact 1.5.1 long"
  "1.5.1" "1.5.1-0-gabcdef0" "abcdef0" "1"
  "1.5.1" "1.5.1" "1" "1.5.1" "0" "OFF")
check_case("exact 1.5.1 bare"
  "1.5.1" "1.5.1" "abcdef0" "1"
  "1.5.1" "1.5.1" "1" "1.5.1" "0" "OFF")

# 2. Unbumped post-release commits (legacy tree before bump).
check_case("unbumped 1.5.1 +45"
  "1.5.1" "1.5.1-45-gabcdef0" "abcdef0" "1"
  "1.5.1+45.1.abcdef0" "1.5.1" "45.1.abcdef0" "1.5.1_p450710539" "45" "ON")

# 3. release-1.5 bumped to 1.5.2: tagless shallow clone, snapshots, RCs, final 1.5.2.
check_case("1.5.2 shallow tagless build 42"
  "1.5.2" "abcdef0" "abcdef0" "42"
  "1.5.2-dev.0+42.abcdef0" "1.5.2~dev.0.abcdef0" "42" "1.5.2_pre710539" "0" "ON")
check_case("1.5.2 snapshot +1"
  "1.5.2" "1.5.1-1-gabcdef0" "abcdef0" "1"
  "1.5.2-dev.1+1.abcdef0" "1.5.2~dev.1.abcdef0" "1" "1.5.2_pre10710539" "1" "ON")
check_case("1.5.2 snapshot +2"
  "1.5.2" "1.5.1-2-g1234567" "1234567" "1"
  "1.5.2-dev.2+1.1234567" "1.5.2~dev.2.1234567" "1" "1.5.2_pre20185286" "2" "ON")
check_case("1.5.2-rc.1 exact"
  "1.5.2" "1.5.2-rc.1-0-gabcdef0" "abcdef0" "1"
  "1.5.2-rc.1" "1.5.2~rc.1" "1" "1.5.2_rc1" "0" "OFF")
check_case("1.5.2-rc.1 +5"
  "1.5.2" "1.5.2-rc.1-5-gabcdef0" "abcdef0" "1"
  "1.5.2-rc.1.dev.5+1.abcdef0" "1.5.2~rc.1.dev.5.abcdef0" "1" "1.5.2_rc1_p50710539" "5" "ON")
check_case("1.5.2-rc.2 exact"
  "1.5.2" "1.5.2-rc.2-0-gabcdef0" "abcdef0" "1"
  "1.5.2-rc.2" "1.5.2~rc.2" "1" "1.5.2_rc2" "0" "OFF")
check_case("1.5.2 final"
  "1.5.2" "1.5.2-0-gabcdef0" "abcdef0" "1"
  "1.5.2" "1.5.2" "1" "1.5.2" "0" "OFF")

# 4. main bumped to 1.6.0: tagless, snapshots, rebuild with higher build number, RCs, final 1.6.0.
check_case("1.6.0 shallow tagless build 42"
  "1.6.0" "abcdef0" "abcdef0" "42"
  "1.6.0-dev.0+42.abcdef0" "1.6.0~dev.0.abcdef0" "42" "1.6.0_pre710539" "0" "ON")
check_case("1.6.0 snapshot +1"
  "1.6.0" "1.5.1-1-gabcdef0" "abcdef0" "1"
  "1.6.0-dev.1+1.abcdef0" "1.6.0~dev.1.abcdef0" "1" "1.6.0_pre10710539" "1" "ON")
check_case("1.6.0 snapshot +45 build 1"
  "1.6.0" "1.5.1-45-g1234567" "1234567" "1"
  "1.6.0-dev.45+1.1234567" "1.6.0~dev.45.1234567" "1" "1.6.0_pre450185286" "45" "ON")
check_case("1.6.0 snapshot +45 build 2"
  "1.6.0" "1.5.1-45-g1234567" "1234567" "2"
  "1.6.0-dev.45+2.1234567" "1.6.0~dev.45.1234567" "2" "1.6.0_pre450185286" "45" "ON")
check_case("1.6.0-rc.1 exact"
  "1.6.0" "1.6.0-rc.1-0-gabcdef0" "abcdef0" "1"
  "1.6.0-rc.1" "1.6.0~rc.1" "1" "1.6.0_rc1" "0" "OFF")
check_case("1.6.0-rc.1 +3"
  "1.6.0" "1.6.0-rc.1-3-gabcdef0" "abcdef0" "1"
  "1.6.0-rc.1.dev.3+1.abcdef0" "1.6.0~rc.1.dev.3.abcdef0" "1" "1.6.0_rc1_p30710539" "3" "ON")
check_case("1.6.0-rc.2 bare"
  "1.6.0" "1.6.0-rc.2" "abcdef0" "1"
  "1.6.0-rc.2" "1.6.0~rc.2" "1" "1.6.0_rc2" "0" "OFF")
check_case("1.6.0 final"
  "1.6.0" "1.6.0-0-gabcdef0" "abcdef0" "1"
  "1.6.0" "1.6.0" "1" "1.6.0" "0" "OFF")

# 5. Other pre-release labels (alpha, beta, dp, pre) and no-git fallback.
set(_saved_print "${PRINT_ORDER_LIST}")
set(PRINT_ORDER_LIST OFF)
check_case("1.6.0 unknown git"
  "1.6.0" "unknown" "unknown" "1"
  "1.6.0-dev.0+1.unknown" "1.6.0~dev.0.unknown" "1" "1.6.0_pre0" "0" "ON")
check_case("alpha.2"
  "2.0.0" "2.0.0-alpha.2-0-gabcdef0" "abcdef0" "1"
  "2.0.0-alpha.2" "2.0.0~alpha.2" "1" "2.0.0_alpha2" "0" "OFF")
check_case("beta.4"
  "2.0.0" "2.0.0-beta.4-0-gabcdef0" "abcdef0" "1"
  "2.0.0-beta.4" "2.0.0~beta.4" "1" "2.0.0_beta4" "0" "OFF")
check_case("dp.15"
  "2.0.0" "2.0.0-dp.15-0-gabcdef0" "abcdef0" "1"
  "2.0.0-dp.15" "2.0.0~dp.15" "1" "2.0.0_alpha15" "0" "OFF")
set(PRINT_ORDER_LIST "${_saved_print}")

message(STATUS "TestDeriveVersion: ok")
