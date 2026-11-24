# The shared test framework and the benchmark framework built on it:
#
# - test_framework_core (context, probes, requirements), test_framework_main (the test runner and
#   its main()), the probe backends, couchbase_add_test() and the framework's self-tests;
# - benchmark_framework (histogram, statistics, the benchmark runner and its reports),
#   benchmark_framework_main, couchbase_add_benchmark() and the runner's timing self-test.
#
# Hand-rolled (CXXCBC-885), deliberately NOT Catch2. It lives outside either test subdirectory
# because both test trees link it. See test/cng/README.md to build and run the CNG tests.

find_package(Threads REQUIRED)

# Context, probes and requirements, shared by the test runner and any other main() (the benchmark
# runner). fmt comes from spdlog's bundled copy (header include dirs only).
# ${PROJECT_SOURCE_DIR}/test is PUBLIC so every consumer spells its includes from one root:
# "framework/test_runner.hxx", "cng/fixtures/live_fixture.hxx".
add_library(test_framework_core STATIC ${PROJECT_SOURCE_DIR}/test/framework/context.cxx
                                       ${PROJECT_SOURCE_DIR}/test/framework/requirement.cxx)
target_include_directories(test_framework_core PUBLIC ${PROJECT_SOURCE_DIR}/test
                                                      ${PROJECT_SOURCE_DIR})
# spdlog is linked, not merely included, so the framework compiles bundled fmt in the same mode as
# the client library. Borrowing only spdlog's include directories left SPDLOG_COMPILED_LIB undefined
# here, and spdlog/fmt/fmt.h responds by defining FMT_HEADER_ONLY, which emits definitions of
# fmt::v11::vformat, report_error, is_printable, write_loc and friends into test_runner.obj and
# test_main.obj. A test that also links the client then puts those next to the compiled spdlog's
# copies of the same symbols. ld folds that silently; link.exe does not, and fails with LNK2005.
# declare_system_library() already marks spdlog's includes SYSTEM, so linking it keeps its headers
# out of /W4 /WX without the manual BEFORE override.
target_link_libraries(test_framework_core PUBLIC Threads::Threads spdlog::spdlog)
set_project_options(test_framework_core)
set_project_warnings(test_framework_core)
# Sanitized like test_utils, for the reason test/utils/CMakeLists.txt gives.
enable_sanitizers(test_framework_core)

# Each test executable links this and provides its own tests().
add_library(test_framework_main STATIC ${PROJECT_SOURCE_DIR}/test/framework/test_runner.cxx
                                       ${PROJECT_SOURCE_DIR}/test/framework/test_main.cxx)
target_link_libraries(test_framework_main PUBLIC test_framework_core)
set_project_options(test_framework_main)
set_project_warnings(test_framework_main)
enable_sanitizers(test_framework_main)

# The shared cluster helpers. Promoted out of test/CMakeLists.txt because the framework's cluster
# probes are built on them, so they have to exist whenever either suite is built rather than only
# when the Catch2 suite is.
if(NOT TARGET test_utils)
  add_subdirectory(test/utils)
endif()

# Exactly one of these provides make_probe_backend(), and couchbase_add_test() picks which by
# whether the test links the client library. OBJECT rather than STATIC so the definition is always
# contributed: an archive is only searched when something already references what it holds, and the
# reference here comes from the framework's own main().
#
# The null one answers every probe with "I cannot ask", which the runner reports as undetermined and
# therefore as a failure. A test that asks about the server from a binary with no way to reach one
# is a registration mistake, and skipping it would hide the mistake for as long as it existed.
add_library(test_framework_null_probes OBJECT ${PROJECT_SOURCE_DIR}/test/framework/null_probes.cxx)
target_include_directories(test_framework_null_probes PRIVATE ${PROJECT_SOURCE_DIR}/test)
target_include_directories(
  test_framework_null_probes SYSTEM BEFORE
  PRIVATE $<BUILD_INTERFACE:$<TARGET_PROPERTY:spdlog::spdlog,INTERFACE_INCLUDE_DIRECTORIES>>)
set_target_properties(test_framework_null_probes PROPERTIES POSITION_INDEPENDENT_CODE ON)
set_project_options(test_framework_null_probes)
set_project_warnings(test_framework_null_probes)
enable_sanitizers(test_framework_null_probes)

# The real one drives a connection through test::utils::integration_test_guard, so it is the only
# part of the framework that includes core headers -- and it is a .cxx, which is what keeps
# context.hxx lean.
add_library(test_framework_cluster_probes OBJECT
            ${PROJECT_SOURCE_DIR}/test/framework/cluster_probes.cxx)
target_include_directories(
  test_framework_cluster_probes PRIVATE ${PROJECT_SOURCE_DIR}/test ${PROJECT_SOURCE_DIR}
                                       ${PROJECT_BINARY_DIR}/generated
                                       ${PROJECT_BINARY_DIR}/generated_$<CONFIG>)
target_include_directories(
  test_framework_cluster_probes SYSTEM BEFORE
  PRIVATE $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/third_party/expected/include>
          $<BUILD_INTERFACE:$<TARGET_PROPERTY:spdlog::spdlog,INTERFACE_INCLUDE_DIRECTORIES>>
          $<BUILD_INTERFACE:$<TARGET_PROPERTY:asio,INTERFACE_INCLUDE_DIRECTORIES>>)
propagate_public_compile_definitions(test_framework_cluster_probes spdlog::spdlog asio)
target_link_libraries(test_framework_cluster_probes PRIVATE $<BUILD_INTERFACE:Microsoft.GSL::GSL>
                                                            $<BUILD_INTERFACE:taocpp::json>)
set_target_properties(test_framework_cluster_probes PROPERTIES POSITION_INDEPENDENT_CODE ON)
set_project_options(test_framework_cluster_probes)
set_project_warnings(test_framework_cluster_probes)
enable_sanitizers(test_framework_cluster_probes)

# couchbase_discover_tests(<target> PROPERTIES <prop> <value>...)
#
# Registers one ctest entry per case, named <target>.<case>, the way catch_discover_tests does for
# the Catch2 suites. Per-executable registration would be coarser than what the suite already
# depends on: bin/run-integration-tests shards the valgrind leg with `ctest -I i,,n`, whose stride
# runs over ctest entries, and --output-junit builds the CI report from one row per entry.
#
# The list is produced at post-build by running the executable with --list-tests, which reports
# every case regardless of what the environment satisfies -- so the registered set does not depend
# on the machine that built it.
#
# NAMING RULE, which the whole scheme relies on: a case name is the name of the function that
# implements it -- the CASE macro in test/framework/test_registry.hxx stringifies the identifier, so
# the two cannot drift -- and is therefore a C++ identifier, [A-Za-z_][A-Za-z0-9_]* and nothing
# else, lower_snake_case by convention rather than by enforcement. No spaces, no punctuation, no
# colons. A Catch2 case is
# converted to one ONCE, when it is migrated: the category prefix is dropped because the target's
# ctest label and the case's own requirements already carry it, and the remaining words are joined
# with underscores. So
# "integration: cluster remains usable in a forked child" is migrated as the function
# cluster_remains_usable_in_a_forked_child.
#
# Keep that rule and nothing here needs quoting or escaping: the name is safe as a CMake list
# element, as a ctest -R pattern, and as an argv entry in bash, zsh, cmd and PowerShell alike. Break
# it and the fix is the name, never an escaping scheme in this file.
function(couchbase_discover_tests target)
  cmake_parse_arguments(ARG "" "" "PROPERTIES" ${ARGN})

  get_property(is_multi_config GLOBAL PROPERTY GENERATOR_IS_MULTI_CONFIG)
  if(is_multi_config)
    set(ctest_file "${CMAKE_CURRENT_BINARY_DIR}/${target}_tests_$<CONFIG>.cmake")
    set(ctest_file_at_test_time "${CMAKE_CURRENT_BINARY_DIR}/${target}_tests_\${CTEST_CONFIGURATION_TYPE}.cmake")
    # No BYPRODUCTS here. It accepts a generator expression only from CMake 3.20, and this project
    # declares 3.19, so a multi-config generate would break on the minimum version this repository
    # claims to support. The declaration only tells the build graph that the command writes this
    # file -- it is a `clean` and dependency-tracking hint, not a correctness requirement, and the
    # per-config file name is worth more than the hint. catch_discover_tests() avoids the question
    # by keying its file on an argument hash rather than the configuration, which is why one file
    # there serves every config.
    set(byproducts "")
  else()
    set(ctest_file "${CMAKE_CURRENT_BINARY_DIR}/${target}_tests.cmake")
    set(ctest_file_at_test_time "${ctest_file}")
    set(byproducts BYPRODUCTS "${ctest_file}")
  endif()

  add_custom_command(
    TARGET ${target}
    POST_BUILD
    ${byproducts}
    COMMAND
      "${CMAKE_COMMAND}" -D "TEST_TARGET=${target}" -D "TEST_EXECUTABLE=$<TARGET_FILE:${target}>" -D
      "TEST_PROPERTIES=${ARG_PROPERTIES}" -D "CTEST_FILE=${ctest_file}" -P
      "${PROJECT_SOURCE_DIR}/cmake/TestFrameworkAddTests.cmake"
    COMMENT "Enumerating test cases in ${target}"
    VERBATIM)

  # ctest reads TEST_INCLUDE_FILES at the start of a run, when the generated file may not exist --
  # a fresh configure, or a build that never got as far as linking this target. Registering a test
  # that cannot pass is the point: an unbuilt binary must not read as a binary with no failures.
  #
  # The placeholder runs cmake -E false rather than a command named after the target: a missing
  # command fails with a different message on every platform ("command not found", "file not
  # found", a Windows error box), and one of them has to be recognisable as the intended failure.
  set(include_file "${CMAKE_CURRENT_BINARY_DIR}/${target}_include.cmake")
  file(
    WRITE "${include_file}"
    "if(EXISTS \"${ctest_file_at_test_time}\")\n"
    "  include(\"${ctest_file_at_test_time}\")\n"
    "else()\n"
    # Positional, not add_test(NAME ... COMMAND ...): the keyword signature is a CMakeLists
    # feature. Meeting one in an include file, ctest takes the first argument as the test name and
    # the rest as the command, so it registers an entry literally called "NAME" that reports Not
    # Run. The positional form is what makes the entry carry the target's name and fail for the
    # reason it was registered.
    "  add_test([==[${target}_NOT_BUILT]==] [==[${CMAKE_COMMAND}]==] -E false)\n"
    # The placeholder carries the same labels as the real cases would. Without them a labelled run
    # -- which is how CI runs everything -- would filter the placeholder out, and an unbuilt binary
    # would once again read as a binary with no failures.
    "  set(properties [==[${ARG_PROPERTIES}]==])\n"
    "  set_tests_properties(${target}_NOT_BUILT PROPERTIES \${properties})\n"
    "endif()\n")
  set_property(DIRECTORY APPEND PROPERTY TEST_INCLUDE_FILES "${include_file}")
endfunction()

# Which client library a LINK_CLIENT test links. test/cng/CMakeLists.txt narrows this for the
# couchbase2 tests, which also link the generated protobuf stubs directly.
set(couchbase_cxx_client_test_library ${couchbase_cxx_client_DEFAULT_LIBRARY})

# couchbase_link_test_backend(<target> <link_client>)
#
# What a test or benchmark executable needs besides its framework library: the client library, its
# core header include set and the cluster probes when <link_client> is true, the null probes
# otherwise.
function(couchbase_link_test_backend target link_client)
  target_include_directories(${target} PRIVATE ${PROJECT_SOURCE_DIR})
  target_include_directories(
    ${target} SYSTEM BEFORE
    PRIVATE $<BUILD_INTERFACE:$<TARGET_PROPERTY:spdlog::spdlog,INTERFACE_INCLUDE_DIRECTORIES>>)
  if(link_client)
    target_include_directories(${target} PRIVATE ${PROJECT_BINARY_DIR}/generated
                                                 ${PROJECT_BINARY_DIR}/generated_$<CONFIG>)
    target_include_directories(
      ${target} SYSTEM BEFORE
      PRIVATE $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/third_party/expected/include>
              $<BUILD_INTERFACE:$<TARGET_PROPERTY:asio,INTERFACE_INCLUDE_DIRECTORIES>>)
    propagate_public_compile_definitions(${target} spdlog::spdlog asio)
    target_link_libraries(
      ${target}
      PRIVATE ${couchbase_cxx_client_test_library} test_framework_cluster_probes test_utils
              $<BUILD_INTERFACE:Microsoft.GSL::GSL> $<BUILD_INTERFACE:taocpp::json>)
    # The TLS backend the tree settled on, named the way test/utils/CMakeLists.txt names it:
    # cmake/OpenSSL.cmake switches to the pkg-config target where find_package(OpenSSL) is absent
    # or fails its usability probe, and creates neither under
    # COUCHBASE_CXX_CLIENT_POST_LINKED_OPENSSL, where the application supplies the symbols.
    # Naming OpenSSL::SSL unconditionally fails to generate in both of those configurations.
    if(TARGET PkgConfig::PKG_CONFIG_OPENSSL)
      target_link_libraries(${target} PRIVATE PkgConfig::PKG_CONFIG_OPENSSL)
    elseif(TARGET OpenSSL::SSL)
      target_link_libraries(${target} PRIVATE OpenSSL::SSL)
    endif()
    if(COUCHBASE_CXX_CLIENT_STATIC_BORINGSSL AND MSVC)
      # Ignore the `LNK4099: PDB ['crypto.pdb'|'ssl.pdb'] was not found` warnings: the BoringSSL
      # build's *.PDB files are not kept. bin/build-tests.rb configures every Windows test build
      # with STATIC_BORINGSSL, and cmake/Testing.cmake carries the same line for each Catch2
      # target, so without this a migrated test is the only executable in the tree that reports it.
      set_target_properties(${target} PROPERTIES LINK_FLAGS "/ignore:4099")
    endif()
  else()
    target_link_libraries(${target} PRIVATE test_framework_null_probes)
  endif()
endfunction()

# couchbase_add_test(<relpath> LABEL <label> [LINK_CLIENT] [RESOURCE_LOCK <name>] [LIBS <lib>...])
#
# relpath is under test/ without the extension (e.g. cng/protostellar/dispatcher). The target name
# is that path with the separators flattened, which makes it unique by construction: keying on the
# file stem instead would collide the moment two subsystems each have a parser.cxx. LINK_CLIENT
# links the client library and its core header include set, for tests that exercise core code.
# RESOURCE_LOCK is the ctest property of that name, applied to every case of the binary.
function(couchbase_add_test relpath)
  cmake_parse_arguments(ARG "LINK_CLIENT" "LABEL;RESOURCE_LOCK" "LIBS" ${ARGN})

  # Every entry is a label some script in bin/ or job in .github/workflows/ selects with
  # --label-regex. A label no runner selects is worse than a typo: it configures, builds and links,
  # and the cases are then never executed by anything. Do not add one here without the job that
  # runs it.
  set(known_labels unit integration transaction cng)
  if(NOT ARG_LABEL IN_LIST known_labels)
    # A typo here is invisible at build time and then quietly drops the binary out of the CI job
    # that was supposed to run it.
    message(FATAL_ERROR "couchbase_add_test(${relpath}): LABEL must be one of ${known_labels}, "
                        "got \"${ARG_LABEL}\"")
  endif()

  string(REPLACE "/" "_" target "${relpath}")
  add_executable(${target} ${PROJECT_SOURCE_DIR}/test/${relpath}.cxx)
  # The suite name in the run's own output, taken from the path rather than written out again in
  # the file: a hand-written one drifts the moment the file is renamed and nothing notices.
  target_compile_definitions(${target} PRIVATE COUCHBASE_TEST_SUITE_NAME="${target}")
  target_link_libraries(${target} PRIVATE test_framework_main Threads::Threads)
  couchbase_link_test_backend(${target} ${ARG_LINK_CLIENT})
  if(ARG_LIBS)
    target_link_libraries(${target} PRIVATE ${ARG_LIBS})
  endif()
  set_project_options(${target})
  set_project_warnings(${target})

  # Join the aggregate that build_<suite>_tests depends on. bin/build-tests builds that aggregate
  # rather than `all` whenever CB_TEST_SUITE is set, and a target missing from it is not built --
  # which leaves the discovery file absent and the case registered as the _NOT_BUILT placeholder.
  #
  # cmake/Testing.cmake blanks these properties, and it is included after this file, so an append
  # made while this file is being read is discarded. Only calls from test/CMakeLists.txt, which
  # Testing.cmake reads later, survive -- which is why a framework test that needs to be in an
  # aggregate is registered there and not here. cng has no aggregate; it is built only by `all`.
  if(ARG_LABEL STREQUAL "unit")
    set_property(GLOBAL APPEND PROPERTY COUCHBASE_UNIT_TESTS ${target})
  elseif(ARG_LABEL STREQUAL "integration")
    set_property(GLOBAL APPEND PROPERTY COUCHBASE_INTEGRATION_TESTS ${target})
  elseif(ARG_LABEL STREQUAL "transaction")
    set_property(GLOBAL APPEND PROPERTY COUCHBASE_TRANSACTION_TESTS ${target})
  endif()

  # The harness returns 77 when every case was skipped; map that to ctest's "Skipped".
  set(properties SKIP_RETURN_CODE 77 LABELS "${ARG_LABEL}")
  # Cases that share external state, such as one cluster-wide setting, name a lock here so ctest
  # never runs two of them at once under -j.
  if(ARG_RESOURCE_LOCK)
    list(APPEND properties RESOURCE_LOCK "${ARG_RESOURCE_LOCK}")
  endif()
  # Sanitizers are applied per target (cmake/Sanitizers.cmake), so dependencies fetched and built
  # as ordinary packages -- gRPC and abseil among them -- carry no instrumentation, and TSan cannot
  # see the happens-before edges inside their event-engine and futex code. Without
  # ignore_noninstrumented_modules it reports those as races: the dispatcher tests drive real gRPC
  # threads and produced 54 such reports. Set on the test rather than in CI so a local `ctest` under
  # TSan behaves the same way.
  if(DEFINED COUCHBASE_CXX_CLIENT_TSAN_SUPPRESSIONS AND EXISTS "${COUCHBASE_CXX_CLIENT_TSAN_SUPPRESSIONS}")
    list(
      APPEND
      properties
      ENVIRONMENT
      "TSAN_OPTIONS=halt_on_error=0,second_deadlock_stack=1,ignore_noninstrumented_modules=1,suppressions=${COUCHBASE_CXX_CLIENT_TSAN_SUPPRESSIONS}"
    )
  endif()
  couchbase_discover_tests(${target} PROPERTIES ${properties})

endfunction()

# cng, because that is the leg whose steps deliberately do not apply --test-action memcheck: the
# inner suites here assert on absolute millisecond budgets, which valgrind would blow with no
# multiplier able to reach them.
couchbase_add_test(framework/selftest LABEL cng)

# What assert_success prints. It needs couchbase::error, and therefore the client library, but no
# server: every value it asserts on is constructed by hand. cng for the same reason as above.
couchbase_add_test(framework/errors_selftest LABEL cng LINK_CLIENT)

# The in-tree benchmark framework: histogram, statistics, the runner, the reports and the resource
# usage snapshot. Standard library, the platform's process accounting and test_framework_core
# only; the fake MCBP server is a separate library.
add_library(
  benchmark_framework STATIC
  ${PROJECT_SOURCE_DIR}/test/benchmark/statistics.cxx
  ${PROJECT_SOURCE_DIR}/test/benchmark/bench_runner.cxx
  ${PROJECT_SOURCE_DIR}/test/benchmark/report.cxx
  ${PROJECT_SOURCE_DIR}/test/benchmark/resource_usage.cxx)
target_link_libraries(benchmark_framework PUBLIC test_framework_core)
if(WIN32)
  # GetProcessMemoryInfo
  target_link_libraries(benchmark_framework PRIVATE psapi)
endif()
set_project_options(benchmark_framework)
set_project_warnings(benchmark_framework)
enable_sanitizers(benchmark_framework)

# Each benchmark executable links this and provides its own benchmarks().
add_library(benchmark_framework_main STATIC ${PROJECT_SOURCE_DIR}/test/benchmark/bench_main.cxx)
target_link_libraries(benchmark_framework_main PUBLIC benchmark_framework)
set_project_options(benchmark_framework_main)
set_project_warnings(benchmark_framework_main)
enable_sanitizers(benchmark_framework_main)

# The runner's stopping rules, which assert on wall-clock durations. cng for the reason
# framework/selftest is; the rest of the benchmark framework's self-test is benchmark/selftest,
# under unit (test/CMakeLists.txt).
couchbase_add_test(benchmark/timing_selftest LABEL cng LIBS benchmark_framework)

# couchbase_add_benchmark(<relpath> [LINK_CLIENT] [LIBS <lib>...])
#
# relpath is under test/ without the extension. The target is that path with the separators
# flattened, prefixed with benchmark_ unless it already starts so: benchmark/kv_fake builds
# benchmark_kv_fake. bin/check-perf finds the executables through benchmarks.txt
# (cmake/Testing.cmake). Nothing is registered with ctest: a benchmark reports numbers, not a
# verdict.
function(couchbase_add_benchmark relpath)
  cmake_parse_arguments(ARG "LINK_CLIENT" "" "LIBS" ${ARGN})
  string(REPLACE "/" "_" target "${relpath}")
  if(NOT target MATCHES "^benchmark_")
    set(target "benchmark_${target}")
  endif()
  add_executable(${target} ${PROJECT_SOURCE_DIR}/test/${relpath}.cxx)
  target_compile_definitions(${target} PRIVATE COUCHBASE_BENCH_SUITE_NAME="${target}")
  target_link_libraries(${target} PRIVATE benchmark_framework_main Threads::Threads)
  couchbase_link_test_backend(${target} ${ARG_LINK_CLIENT})
  if(ARG_LIBS)
    target_link_libraries(${target} PRIVATE ${ARG_LIBS})
  endif()
  set_project_options(${target})
  set_project_warnings(${target})
  set_property(GLOBAL APPEND PROPERTY COUCHBASE_BENCHMARKS ${target})
endfunction()
