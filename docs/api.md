# API contract
Start with GET /docs. Use JSON for POST. Protected endpoints require X-Key when APP_KEY is configured.

| Endpoint | Contract |
|---|---|
| GET /health | Checks silver availability |
| GET /overview | Filter options, batch metadata, reconciliation, up to 50 quarantine reasons and optional full profile summary |
| GET /dashboard | Weekly totals, 10 products and 7 agency-route pairs ranked by returned units and up to 100 weekly detail rows. Optional product, agency and route parameters. Supply agency and route together. |
| POST /ask | {"question":"Which route has the highest return ratio?"} returns answer, trace, SQL rows, procedure excerpts, batch IDs and review ID |
| GET /history | Latest 25 investigations in this instance |
| POST /review/{id} | {"status":"approved"} or {"status":"rejected"} transitions pending once |
| GET /evaluation | Saved synthetic benchmark independent of current source |
| GET /genie/questions | Returns the active mode and the supported business questions |
| POST /genie/ask | Accepts a question and an optional opaque session handle. Returns bounded verified rows, source, batch, latest business date, trace, citation and a rotated handle |

For a first retail turn send `{"question":"How many daytime hours were out of stock in total?"}`. For the next turn send `{"question":"And for evaluation?","session":"<latest returned handle>"}`. Keep that handle in memory. Each successful turn invalidates its predecessor. The sample app uses one worker, one operator, 15 minutes of idle time and eight turns per conversation.

Check 401 for access, 409 for a stale session or duplicate decision, 415 for content type, 422 for unsupported questions, 429 for rate or concurrency limits, 502 for a verification mismatch, 503 for a pipeline or provider failure and 504 for a timeout. The older /ask workflow persists local history. The retail adapter keeps session state in memory. Databricks maintains its own conversations. A shared application key alone is insufficient for public multi-user deployment.
