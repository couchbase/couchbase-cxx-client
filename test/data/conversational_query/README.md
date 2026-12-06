# Conversational query fixtures

Each `<name>.json` is a Query response body; `<name>.status` is its HTTP status. Servers are Couchbase Server 8.5.0-1513 or 8.5.0-1392 as noted.

| Fixture | Request | Server | Status |
|---|---|---|---|
| oneshot_not_executed | `USING AI WITH {keyspaces, execute:false}`, metrics unset | 1513 | 200 |
| oneshot_executed | `USING AI WITH {keyspaces, execute:true}`, metrics unset | 1513 | 200 |
| begin | `BEGIN CHAT WITH {keyspaces}` | 1392 | 200 |
| ask_executed | `USING AI` with `natural_chatid` | 1392 | 200 |
| ask_not_executed | `USING AI` with `natural_chatid`, `execute:false` | 1513 | 200 |
| pause | `PAUSE CHAT` | 1392 | 200 |
| pause_summarize | `PAUSE CHAT` with summarize | 1513 | 200 |
| resume | `RESUME CHAT` on a paused chat | 1392 | 200 |
| resume_live | `RESUME CHAT` on the node where the chat is live (19255) | 1513 | 500 |
| resume_other_node | `RESUME CHAT` on another node while the chat is live (19243) | 1513 | 500 |
| end | `END CHAT` | 1392 | 200 |
| ask_bogus_chat_id | `USING AI` with an unknown `natural_chatid` (19236) | 1392 | 404 |
| ask_as_other_user | `USING AI` as a user outside the chat (19241) | 1392 | 401 |
| metrics_true | `USING AI WITH {keyspaces}`, `"metrics":true` | 1513 | 200 |
| metrics_false | `USING AI WITH {keyspaces}`, `"metrics":false` | 1513 | 200 |
| resume_cache_full | constructed from the error shape in couchbase/query `server/http/service_response.go`, not captured (19243 with nested 19240) | none | none |
