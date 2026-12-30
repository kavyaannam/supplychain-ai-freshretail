# SupplyChain AI | integrated delivery plan

## Current status · FreshRetailNet-50K

The [initial release](docs/freshretail.md) covers source verification, full hourly PySpark ETL on Databricks Free Edition, Snowflake loading and city-day reconciliation. The local LangGraph returns demo uses an independent fixture.

The [weekly Databricks pipeline](docs/operations.md) adds incremental fact and feature updates, dimension history, calendar, baseline forecasts, spike detection, scheduled execution, timing comparisons and quality checks. Erroneous input and corrected replay were tested with isolated data.

Full-scale recovery in a separate schema reconciled 4.85 million keys. The private Genie space now reads v2, and three answers matched direct SQL. Snowflake MART_V2 matched all city-days on publication and repeat validation. Owner-only failure notifications are configured. Future Snowflake refreshes use interactive authentication.

## Genie roadmap

1. Delivered the documented Gold views, KPI definitions, four parameterized SQL examples, guarded FastAPI conversation path and isolated mock fixtures.
2. Deployed the private [Retail Operations Analyst](docs/genie.md), linked the native panel, and compared multi-turn answers with direct SQL. The 32-question benchmark and application smoke cases have separate measures.
3. Before wider release, test an independently provisioned reader, confirm effective permissions including inherited grants, add per-user OAuth and shared session storage, and validate unseen business questions with a reviewer. Recheck benchmark regressions after source or instruction changes.
