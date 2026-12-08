# Derives SemVer, RPM/DEB package version/release, Alpine APK version, and snapshot state
# from CMakeLists.txt's project VERSION and git describe output.
#
# Snapshot and pre-release versions are anchored to PROJECT_VERSION using each format's
# pre-release ordering so upgrades remain strictly monotonic across releases:
#   prev_release < next_snapshot < next_rc < next_rc_snapshot < next_release
#
# Sets in PARENT_SCOPE:
#   COUCHBASE_CXX_CLIENT_SEMVER
#   COUCHBASE_CXX_CLIENT_PACKAGE_VERSION
#   COUCHBASE_CXX_CLIENT_PACKAGE_RELEASE
#   COUCHBASE_CXX_CLIENT_APK_VERSION
#   COUCHBASE_CXX_CLIENT_NUMBER_OF_COMMITS
#   COUCHBASE_CXX_CLIENT_IS_SNAPSHOT

function(_couchbase_cxx_apk_prerelease prerelease out_var)
  if(prerelease MATCHES "^rc\\.([0-9]+)$")
    set(${out_var} "_rc${CMAKE_MATCH_1}" PARENT_SCOPE)
  elseif(prerelease MATCHES "^pre\\.([0-9]+)$")
    set(${out_var} "_pre${CMAKE_MATCH_1}" PARENT_SCOPE)
  elseif(prerelease MATCHES "^beta\\.([0-9]+)$")
    set(${out_var} "_beta${CMAKE_MATCH_1}" PARENT_SCOPE)
  elseif(prerelease MATCHES "^(alpha|dp)\\.([0-9]+)$")
    set(${out_var} "_alpha${CMAKE_MATCH_2}" PARENT_SCOPE)
  else()
    set(${out_var} "_pre0" PARENT_SCOPE)
  endif()
endfunction()

function(_couchbase_cxx_apk_sha_pack sha_short out_var)
  if(sha_short MATCHES "^([0-9a-fA-F][0-9a-fA-F])([0-9a-fA-F][0-9a-fA-F])([0-9a-fA-F][0-9a-fA-F])")
    math(EXPR _b1 "0x${CMAKE_MATCH_1}")
    math(EXPR _b2 "0x${CMAKE_MATCH_2}")
    math(EXPR _b3 "0x${CMAKE_MATCH_3}")
    math(EXPR _packed "(${_b1} % 100) * 10000 + (${_b2} % 100) * 100 + (${_b3} % 100)")
    set(${out_var} "${_packed}" PARENT_SCOPE)
  else()
    set(${out_var} "0" PARENT_SCOPE)
  endif()
endfunction()

function(couchbase_cxx_derive_version)
  cmake_parse_arguments(ARG "" "PROJECT_VERSION;GIT_DESCRIBE;GIT_REVISION_SHORT;BUILD_NUMBER" "" ${ARGN})

  set(_v "${ARG_PROJECT_VERSION}")
  set(_build "${ARG_BUILD_NUMBER}")
  if(NOT _build)
    set(_build "1")
  endif()

  set(_commits 0)
  set(_matched FALSE)
  set(_tag_ver "")
  set(_tag_pre "")
  set(_sha "${ARG_GIT_REVISION_SHORT}")

  if(ARG_GIT_DESCRIBE MATCHES "^([0-9]+\\.[0-9]+\\.[0-9]+)(-([a-zA-Z0-9\\.]+))?(-([0-9]+)-g([a-zA-Z0-9]+))?$")
    set(_matched TRUE)
    set(_tag_ver "${CMAKE_MATCH_1}")
    set(_tag_pre "${CMAKE_MATCH_3}")
    if(CMAKE_MATCH_5)
      set(_commits "${CMAKE_MATCH_5}")
    endif()
    if(CMAKE_MATCH_6)
      set(_sha "${CMAKE_MATCH_6}")
    endif()
  endif()

  if(NOT _sha)
    set(_sha "unknown")
  endif()

  _couchbase_cxx_apk_sha_pack("${_sha}" _sha_pack)
  math(EXPR _apk_pack "${_commits} * 10000000 + ${_sha_pack}")

  if(_matched AND _tag_ver STREQUAL _v)
    if(_tag_pre STREQUAL "")
      if(_commits EQUAL 0)
        # Exact final release tag.
        set(_semver "${_v}")
        set(_pkg_ver "${_v}")
        set(_pkg_rel "${_build}")
        set(_apk_ver "${_v}")
        set(_snapshot OFF)
      else()
        # Commits after a final tag whose version has not been bumped yet.
        set(_semver "${_v}+${_commits}.${_build}.${_sha}")
        set(_pkg_ver "${_v}")
        set(_pkg_rel "${_commits}.${_build}.${_sha}")
        set(_apk_ver "${_v}_p${_apk_pack}")
        set(_snapshot ON)
      endif()
    else()
      _couchbase_cxx_apk_prerelease("${_tag_pre}" _apk_pre)
      if(_commits EQUAL 0)
        # Exact pre-release tag for the target version (e.g. 1.6.0-rc.1).
        set(_semver "${_v}-${_tag_pre}")
        set(_pkg_ver "${_v}~${_tag_pre}")
        set(_pkg_rel "${_build}")
        set(_apk_ver "${_v}${_apk_pre}")
        set(_snapshot OFF)
      else()
        # Commits after a pre-release tag of the target version.
        set(_semver "${_v}-${_tag_pre}.dev.${_commits}+${_build}.${_sha}")
        set(_pkg_ver "${_v}~${_tag_pre}.dev.${_commits}.${_sha}")
        set(_pkg_rel "${_build}")
        set(_apk_ver "${_v}${_apk_pre}_p${_apk_pack}")
        set(_snapshot ON)
      endif()
    endif()
  else()
    # Development snapshot targeting PROJECT_VERSION (after an older tag or without tags).
    set(_semver "${_v}-dev.${_commits}+${_build}.${_sha}")
    set(_pkg_ver "${_v}~dev.${_commits}.${_sha}")
    set(_pkg_rel "${_build}")
    set(_apk_ver "${_v}_pre${_apk_pack}")
    set(_snapshot ON)
  endif()

  set(COUCHBASE_CXX_CLIENT_SEMVER "${_semver}" PARENT_SCOPE)
  set(COUCHBASE_CXX_CLIENT_PACKAGE_VERSION "${_pkg_ver}" PARENT_SCOPE)
  set(COUCHBASE_CXX_CLIENT_PACKAGE_RELEASE "${_pkg_rel}" PARENT_SCOPE)
  set(COUCHBASE_CXX_CLIENT_APK_VERSION "${_apk_ver}" PARENT_SCOPE)
  set(COUCHBASE_CXX_CLIENT_NUMBER_OF_COMMITS "${_commits}" PARENT_SCOPE)
  set(COUCHBASE_CXX_CLIENT_IS_SNAPSHOT "${_snapshot}" PARENT_SCOPE)
endfunction()
