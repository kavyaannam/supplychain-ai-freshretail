# Release runbook

## FreshRetailNet

Follow [weekly ETL and serving](operations.md) for the current Free Edition job, Genie, recovery test, owner email settings and Snowflake publication. The original cloud bootstrap is documented in [source preparation](freshretail.md).

## Local synthetic application

Use a private development directory with no shared access. APP_ENV defaults to development. Pass variables via the process environment, as .env.example is illustrative. Staging and production require APP_KEY of at least 32 characters. Production refuses reviews but still persists investigation history. Keep the demo on loopback. Do not expose this shared-key prototype publicly.

Build with `docker build -t supply:local .` and run `docker run --rm -p 127.0.0.1:8000:8000 supply:local`. Container data is disposable. The GitHub workflow gates a temporary Linux staging smoke check on tests and evaluation. No production promotion is configured. Protect main, require code review and checks, retain the last passing image digest and mount separately backed-up storage before persistent use. Restore previous image plus compatible history snapshot on failure.

Poll /health and run monitor.py every five minutes via a scheduler. Treat nonzero exit, 503, failed reconciliation or unexpected rejection count as an incident. MAX_REJECTED defaults to two for the fixture. Set it from real profiling. Investigate batch IDs and service trace logs. External paging is not connected. Restore SQLite from an offline backup or rebuild into a fresh path and switch WAREHOUSE after reconciliation.
