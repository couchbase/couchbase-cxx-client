couchbase_add_test(unit/observability/app_telemetry_meter LABEL unit LINK_CLIENT)
couchbase_add_test(unit/observability/app_telemetry_reporter LABEL unit LINK_CLIENT)
couchbase_add_test(unit/observability/boolean_span_attributes LABEL unit LINK_CLIENT)
if(COUCHBASE_CXX_CLIENT_BUILD_OPENTELEMETRY)
  target_include_directories(
    unit_observability_boolean_span_attributes SYSTEM
    PRIVATE $<TARGET_PROPERTY:opentelemetry_api,INTERFACE_INCLUDE_DIRECTORIES>)
endif()
couchbase_add_test(unit/observability/diagnostics LABEL unit LINK_CLIENT)
couchbase_add_test(unit/observability/logger LABEL unit LINK_CLIENT)
couchbase_add_test(unit/observability/logger_fork LABEL unit LINK_CLIENT)
couchbase_add_test(unit/observability/logger_exit LABEL unit LINK_CLIENT)
couchbase_add_test(unit/observability/logging_disabled_warning LABEL unit LINK_CLIENT)
couchbase_add_test(unit/observability/meter_wrapper LABEL unit LINK_CLIENT)
couchbase_add_test(unit/observability/metrics LABEL unit LINK_CLIENT)
couchbase_add_test(unit/observability/orphan_reporter LABEL unit LINK_CLIENT)
if(COUCHBASE_CXX_CLIENT_BUILD_OPENTELEMETRY)
  couchbase_add_test(unit/observability/otel_span_clock LABEL unit LINK_CLIENT)
  target_include_directories(
    unit_observability_otel_span_clock SYSTEM
    PRIVATE $<TARGET_PROPERTY:opentelemetry_api,INTERFACE_INCLUDE_DIRECTORIES>)
endif()
couchbase_add_test(unit/observability/periodic_stats LABEL unit LINK_CLIENT LIBS benchmark_fake_server)
couchbase_add_test(unit/observability/recorder LABEL unit LINK_CLIENT)
couchbase_add_test(unit/observability/request_span LABEL unit LINK_CLIENT)
couchbase_add_test(unit/observability/stats_recorder LABEL unit LINK_CLIENT)
couchbase_add_test(unit/observability/w3c_trace_context LABEL unit LINK_CLIENT)
if(COUCHBASE_CXX_CLIENT_BUILD_OPENTELEMETRY)
  target_include_directories(
    unit_observability_w3c_trace_context SYSTEM
    PRIVATE $<TARGET_PROPERTY:opentelemetry_api,INTERFACE_INCLUDE_DIRECTORIES>)
endif()
# A shared client has its own copy of spdlog, so only a test linked to the static client reaches the
# SDK's spdlog registry. Set last: it changes the library of every later test in this directory.
if(TARGET couchbase_cxx_client::couchbase_cxx_client_static_intermediate)
  set(couchbase_cxx_client_test_library couchbase_cxx_client::couchbase_cxx_client_static_intermediate)
  couchbase_add_test(unit/observability/logging_disabled_warning_static LABEL unit LINK_CLIENT)
endif()
