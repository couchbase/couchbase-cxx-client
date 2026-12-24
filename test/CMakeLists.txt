add_subdirectory(unit/streaming)
add_subdirectory(unit/conversational_query)

add_subdirectory(unit/connection)

add_subdirectory(unit/json)

add_subdirectory(unit/observability)

add_subdirectory(unit/http)

add_subdirectory(unit/core)

add_subdirectory(unit/mcbp)

add_subdirectory(unit/management)

add_subdirectory(unit/transactions)

add_subdirectory(unit/utils)

add_subdirectory(integration/kv)
add_subdirectory(integration/query)
add_subdirectory(integration/streaming)

# Registered here rather than in cmake/TestFramework.cmake beside the framework's own self-tests:
# only a call from this file reaches build_unit_tests. They are pure computation over the tools
# helpers and need no server, so unit is the label, and unit is a label with an aggregate.
couchbase_add_test(tools/document_body_generator LABEL unit LINK_CLIENT)
couchbase_add_test(tools/system_metrics LABEL unit LIBS system_metrics_cxx)
couchbase_add_test(tools/fit_metrics LABEL unit LIBS system_metrics_cxx taocpp::json)
couchbase_add_test(tools/key_picker LABEL unit LINK_CLIENT)
couchbase_add_test(tools/key_range LABEL unit LINK_CLIENT)
couchbase_add_test(tools/operation_weights LABEL unit LINK_CLIENT)
couchbase_add_test(tools/token_bucket LABEL unit LINK_CLIENT)
couchbase_add_test(tools/overload_detector LABEL unit LINK_CLIENT)
couchbase_add_test(tools/aimd_controller LABEL unit LINK_CLIENT)
couchbase_add_test(tools/throttle_sizing LABEL unit LINK_CLIENT)

integration_test(connect)
integration_test(crud)
integration_test(query)
integration_test(diagnostics)
integration_test(binary_operations)
integration_test(durability)
integration_test(arithmetic)
integration_test(collections)
integration_test(subdoc)
integration_test(analytics)
integration_test(read_replica)
integration_test(log_redaction)
integration_test(tracer)
integration_test(wrapper_tracer)
integration_test(meter)
integration_test(transcoders)
integration_test(range_scan)
integration_test(search)
integration_test(management)
integration_test(management_eventing)
integration_test(management_search_index)
integration_test(http_session_manager)
integration_test(node_id)
integration_test(bucket_bootstrap)
integration_test(handler_drop_lifetime)
integration_test(wait_until_ready)
integration_test(fork)

transaction_test(context)
transaction_test(simple)
transaction_test(simple_async)
transaction_test(public_blocking_api)
transaction_test(public_async_api)

integration_test(examples)
integration_test(examples_streaming)
transaction_test(examples)

# The framework's cluster-probe selftest. Registered here rather than in cmake/TestFramework.cmake
# because couchbase_add_test() appends the target to COUCHBASE_INTEGRATION_TESTS, and
# cmake/Testing.cmake blanks that property after TestFramework.cmake has been read -- an append made
# from there would be discarded, and build_integration_tests would omit the target. It links the
# client, so it has no place in the CNG-only configuration that reads TestFramework.cmake alone.
couchbase_add_test(framework/cluster_probes_selftest LABEL integration LINK_CLIENT)

couchbase_add_test(transactions/attempt_loop LABEL transaction LINK_CLIENT)
couchbase_add_test(transactions/cleanup_shutdown LABEL transaction LINK_CLIENT)
couchbase_add_test(transactions/get_multi_errors LABEL transaction LINK_CLIENT)
couchbase_add_test(transactions/get_multi_read_skew LABEL transaction LINK_CLIENT)
couchbase_add_test(transactions/query_expiry LABEL transaction LINK_CLIENT)
couchbase_add_test(transactions/retry_waits LABEL transaction LINK_CLIENT)

# The benchmark framework's own self-test, run with the unit tests, less the wall-clock cases of
# benchmark/timing_selftest (cmake/TestFramework.cmake). It links the client only for tao::json, to
# parse the reports it checks. Registered here for the reason given above for
# framework/cluster_probes_selftest.
couchbase_add_test(benchmark/selftest LABEL unit LINK_CLIENT LIBS benchmark_framework)

# The fake MCBP server the KV benchmarks run against. Asio only: its frames are encoded by hand, so
# it shares no code with core/io or core/protocol and costs the same whichever SDK runs on top.
add_library(benchmark_fake_server STATIC ${PROJECT_SOURCE_DIR}/test/benchmark/fake_server.cxx)
target_include_directories(benchmark_fake_server PUBLIC ${PROJECT_SOURCE_DIR}/test)
target_link_libraries(benchmark_fake_server PRIVATE asio Threads::Threads)
set_project_options(benchmark_fake_server)
set_project_warnings(benchmark_fake_server)
enable_sanitizers(benchmark_fake_server)

couchbase_add_test(benchmark/fake_server_selftest LABEL unit LINK_CLIENT LIBS benchmark_fake_server benchmark_framework)

# CPU-only component cases for the hot paths: vbucket hashing, JSON generation and streaming, and
# the MCBP parser.
couchbase_add_benchmark(benchmark/vbucket_hash LINK_CLIENT)
couchbase_add_benchmark(benchmark/json LINK_CLIENT)
couchbase_add_benchmark(benchmark/mcbp_parser LINK_CLIENT LIBS snappy)
couchbase_add_benchmark(benchmark/mcbp_session LINK_CLIENT)
couchbase_add_benchmark(benchmark/observability LINK_CLIENT)
couchbase_add_benchmark(benchmark/streaming LINK_CLIENT)
couchbase_add_benchmark(benchmark/kv_fake LINK_CLIENT LIBS benchmark_fake_server)
couchbase_add_benchmark(benchmark/kv_cluster LINK_CLIENT)
