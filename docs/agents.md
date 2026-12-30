# Investigation workflow

## Retail analytics

The [Retail Operations Analyst](genie.md) uses three curated views and an independent health check. The application calls monitoring, quality checks, the Genie API, reference SQL validation and local knowledge retrieval in a fixed sequence. It returns matched values with definitions. No model output can select a local procedure or submit a review.

## Local reverse logistics
Read agents.py from route to build. The supervisor extracts an optional product ID and chooses a queue. A cause question runs product and route rankings sequentially against approved views. Reusing one graph node keeps state small. Each SQL statement fixes output columns and binds numeric parameters. User SQL is never executed. Requests beyond the supported grammar can be misclassified, particularly compound requests and time filters.

Retrieval splits original Markdown at headings, hashes chunks, replaces changed vectors, removes stale chunks and ranks exact term overlap plus normalized character n-gram similarity with a heading bonus. These sparse hashed vectors capture spelling overlap, with limited semantic understanding. Only one citation is returned. Reviewed documents are escaped in the UI and cannot select tools. Pattern rejection is supplemental.

Validation compares numeric tokens against returned values. This does not prove correct attribution or causal reasoning. Read the returned rows alongside the text. The final node chooses a review step or abstains. Local rules are the default. The optional Azure JSON advisor receives aggregates and document IDs only. It cannot execute actions. Output must pass a Pydantic allowlist. Timeout or schema failure suppresses advice. No automatic billing retries. Live model performance, provider compatibility and costs remain unverified.

The UI records a decision in SQLite. The graph has no operational write connector. Review is an application checkpoint. There is no persistent graph resume, distributed agent execution or independent approver identity.
