couchbase_add_test(unit/utils/drop_guard LABEL unit LINK_CLIENT)
couchbase_add_test(unit/utils/jittered_exponential_backoff LABEL unit LINK_CLIENT)
couchbase_add_test(unit/utils/public_cluster_readiness LABEL unit LINK_CLIENT LIBS benchmark_fake_server)
