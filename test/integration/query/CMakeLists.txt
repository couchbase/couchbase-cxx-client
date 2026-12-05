# The cases rewrite the cluster-wide CURL allowlist, so no two of them may run at once.
couchbase_add_test(integration/query/conversational_query LABEL integration LINK_CLIENT
                   RESOURCE_LOCK query_curl_allowlist)
