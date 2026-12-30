couchbase_add_test(unit/core/asio_io_behavior LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/asio_strand_lifecycle LABEL unit LINK_CLIENT)

# Verify that a consumer linking couchbase_cxx_client alongside an external, unversioned standalone
# Asio build compiles, links, and runs both io_context instances concurrently without symbol
# collisions.
if(DEFINED asio_SOURCE_DIR)
  add_library(external_unversioned_asio STATIC ${asio_SOURCE_DIR}/src/asio.cpp)
  target_include_directories(external_unversioned_asio SYSTEM PUBLIC ${asio_SOURCE_DIR}/include)
  target_compile_definitions(external_unversioned_asio PUBLIC ASIO_STANDALONE=1 ASIO_NO_DEPRECATED=1
                                                              ASIO_SEPARATE_COMPILATION=1)
  target_link_libraries(external_unversioned_asio PRIVATE Threads::Threads)
  set_target_properties(
    external_unversioned_asio
    PROPERTIES C_VISIBILITY_PRESET hidden
               CXX_VISIBILITY_PRESET hidden
               POSITION_INDEPENDENT_CODE TRUE)
  couchbase_optimize_third_party_target(external_unversioned_asio)
  enable_sanitizers(external_unversioned_asio)
  if(WIN32)
    target_compile_definitions(external_unversioned_asio PUBLIC _WIN32_WINNT=${_WIN32_WINNT} WIN32_LEAN_AND_MEAN
                                                                ASIO_HAS_THREADS=1)
    if(MSVC)
      target_compile_options(external_unversioned_asio INTERFACE /bigobj)
    elseif(MINGW)
      target_link_libraries(external_unversioned_asio PUBLIC ws2_32 mswsock bcrypt)
      if(CMAKE_SIZEOF_VOID_P EQUAL 8)
        target_compile_options(external_unversioned_asio INTERFACE -Wa,-mbig-obj)
      endif()
    endif()
  endif()

  add_executable(unit_core_asio_symbol_isolation ${PROJECT_SOURCE_DIR}/test/unit/core/asio_symbol_isolation.cxx)
  target_compile_definitions(unit_core_asio_symbol_isolation PRIVATE COUCHBASE_TEST_SUITE_NAME="unit_core_asio_symbol_isolation")
  if(TARGET couchbase_cxx_client_static_intermediate)
    set(_asio_isolation_client_lib couchbase_cxx_client_static_intermediate)
  else()
    set(_asio_isolation_client_lib ${couchbase_cxx_client_DEFAULT_LIBRARY})
  endif()
  target_link_libraries(
    unit_core_asio_symbol_isolation
    PRIVATE test_framework_main test_framework_null_probes Threads::Threads external_unversioned_asio
            ${_asio_isolation_client_lib})
  if(COUCHBASE_CXX_CLIENT_STATIC_BORINGSSL AND MSVC)
    set_target_properties(unit_core_asio_symbol_isolation PROPERTIES LINK_FLAGS "/ignore:4099")
  endif()
  set_project_options(unit_core_asio_symbol_isolation)
  set_project_warnings(unit_core_asio_symbol_isolation)
  enable_sanitizers(unit_core_asio_symbol_isolation)
  set_property(GLOBAL APPEND PROPERTY COUCHBASE_UNIT_TESTS unit_core_asio_symbol_isolation)
  set(_asio_isolation_props SKIP_RETURN_CODE 77 LABELS "unit")
  if(DEFINED COUCHBASE_CXX_CLIENT_TSAN_SUPPRESSIONS AND EXISTS "${COUCHBASE_CXX_CLIENT_TSAN_SUPPRESSIONS}")
    list(
      APPEND
      _asio_isolation_props
      ENVIRONMENT
      "TSAN_OPTIONS=halt_on_error=0,second_deadlock_stack=1,ignore_noninstrumented_modules=1,suppressions=${COUCHBASE_CXX_CLIENT_TSAN_SUPPRESSIONS}"
    )
  endif()
  couchbase_discover_tests(unit_core_asio_symbol_isolation PROPERTIES ${_asio_isolation_props})
endif()
couchbase_add_test(unit/core/bucket_applied_revision LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/bucket_config_polling LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/bucket_deferred_queue LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/bucket_rebootstrap_rollback LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/bucket_request_completion LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/bucket_routing LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/byteswap LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/cluster_gcccp LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/cluster_rebootstrap_coordination LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/collections_component LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/config_ordering LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/config_profiles LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/configuration_diff LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/credential_update_logging LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/crypto LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/deadline_queue LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/durable_timeout LABEL unit LINK_CLIENT LIBS benchmark_fake_server)
couchbase_add_test(unit/core/dns_client LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/dns_codec LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/dns_srv_rebootstrap LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/formatters LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/get_projected LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/get_replica LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/get_response_value LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/jwt LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/key_value_error_context LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/kv_session_recovery LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/kv_stats LABEL unit LINK_CLIENT LIBS benchmark_fake_server)
couchbase_add_test(unit/core/legacy_durability LABEL unit LINK_CLIENT LIBS benchmark_fake_server)
couchbase_add_test(unit/core/lookup_in_any_replica LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/mcbp_command_completion LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/mcbp_command_deadline_race LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/movable_function LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/mozilla_ca_bundle LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/mutate_in_doc_flags LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/node_id LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/public_cluster_open_teardown LABEL unit LINK_CLIENT LIBS benchmark_fake_server)
couchbase_add_test(unit/core/range_scan LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/range_scan_cancel LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/response_handler LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/retry_context LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/startup_lines LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/topology_configuration LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/topology_lines LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/utils LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/uuid LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/vbucket_map_forward LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/wait_until_ready LABEL unit LINK_CLIENT)
couchbase_add_test(unit/core/websocket_codec LABEL unit LINK_CLIENT)

# The wrapper SDK ID is fixed at build time and empty here. This test compiles its own copy of
# version.cxx with an ID set. The linker then takes nothing from the copy in the static client, so
# the rest of the client uses the ID too. A shared client would keep its own copy.
if(TARGET couchbase_cxx_client_static_intermediate)
  function(add_wrapper_sdk_id_test)
    set(COUCHBASE_CXX_CLIENT_WRAPPER_UNIFIED_ID "test-wrapper/1.2.3")
    set(wrapper_include_dir ${CMAKE_CURRENT_BINARY_DIR}/wrapper_sdk_id)
    configure_file(${PROJECT_SOURCE_DIR}/cmake/build_version.hxx.in
                   ${wrapper_include_dir}/couchbase/build_version.hxx @ONLY)

    set(couchbase_cxx_client_test_library couchbase_cxx_client::couchbase_cxx_client_static_intermediate)
    couchbase_add_test(unit/core/wrapper_sdk_id LABEL unit LINK_CLIENT LIBS llhttp::llhttp snappy hdr_histogram_static)
    target_sources(unit_core_wrapper_sdk_id PRIVATE ${PROJECT_SOURCE_DIR}/core/meta/version.cxx)
    target_include_directories(unit_core_wrapper_sdk_id BEFORE PRIVATE ${wrapper_include_dir})
    # Each link of the whole client takes over 2 GB in a sanitizer build. Waiting for the shared
    # library keeps this link from raising the peak of a parallel build.
    if(TARGET couchbase_cxx_client)
      add_dependencies(unit_core_wrapper_sdk_id couchbase_cxx_client)
    endif()
    if(COUCHBASE_CXX_CLIENT_BUILD_OPENTELEMETRY)
      target_link_libraries(unit_core_wrapper_sdk_id PRIVATE opentelemetry_api)
    endif()
  endfunction()
  add_wrapper_sdk_id_test()
endif()
