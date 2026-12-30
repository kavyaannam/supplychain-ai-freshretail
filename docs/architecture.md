# SupplyChain AI architecture

[![Retail data architecture and verified answer flow](architecture.svg)](architecture.svg)

[Full-size SVG](architecture.svg) · [Download PNG](architecture.png)

The source release contains 50,000 store–SKU pairs across 97 days. The weekly job reads any new revision and checks pipeline health. Snowflake refreshes through a separate authenticated export. The application uses synthetic data by default and supports an authenticated reader for live queries.

## Architecture guardrails

1. **Intake and recovery.** The [weekly ETL job](operations.md) checks the schema, business keys and paired arrays. A rejected batch leaves the success checkpoint unchanged. After an interrupted MERGE, a file digest binds recovery to the same revision. Individual Delta tables commit separately, so downstream readers must wait for a successful run.
2. **Warehouse publication.** The [Snowflake publisher](../cloud/load_fresh.py) checks the revision before and after extraction, reconciles city-day totals and uses a transaction for publication. A failed transaction leaves the previous snapshot in place.
3. **Query access.** The Genie configuration exposes three documented analytical views. The application reads a separate status view. The [reader template](../cloud/genie_reader.sql) requires administrator review and a dedicated identity test, including inherited permissions. The native dashboard does not use the application’s prompt restrictions.
4. **Answer verification.** The [FastAPI adapter](../genie_service.py) accepts supported questions and follow-ups, checks the ETL event before and after the turn, and compares Genie’s source, columns and ordered values with reference SQL. A mismatch or changed checkpoint blocks the answer. A match includes a reviewed KPI citation. Result verification occurs after execution and cannot prevent an unauthorized read by an overprivileged identity.

See the [guardrail tests](../test_genie.py) and [recorded failure and retest](genie.md#what-was-verified).

<details>
<summary>View the detailed data flow, including the initial release and offline snapshot</summary>

```mermaid
flowchart LR
 A[Kaggle Parquet] --> B[Unity Catalog volume]
 B --> C[Delta Bronze]
 C --> D[Validated daily and hourly Silver]
 C --> Q[Quarantine]
 D --> E[City-day Gold]
 P --> F[City-only Genie]
 P --> U[Curated Unity Catalog views]
 L --> U
 U --> V[Retail Operations Analyst]
 V --> W[Verified conversation API]
 R --> W
 C --> M[Weekly Delta MERGE]
 N[Ordered Parquet revisions] --> M
 M --> O[Store and product histories + calendar]
 M --> L[Sales features and stockout alerts]
 M --> P[Reconciled city totals]
 L --> K[Native AI/BI dashboard]
 P --> K
 P --> S[Authenticated Snowflake v2 publication]
 M --> R[Run and quality events]
 R --> K
 E --> G[Verified export]
 A --> H[Independent DuckDB totals]
 H --> G
 G --> I[Snowflake secure view]
 G --> J[Interactive snapshot]
```

</details>

## Deployed FreshRetailNet path

Unity Catalog holds the original Parquet files. The [initial PySpark job](../cloud/fresh_etl.py) builds daily and hourly Delta facts in freshretail_v1. A compact city-day export matched independent source totals and a Snowflake secure view.

The [weekly job](operations.md) bootstraps from v1 Bronze, then accepts sequential files in a separate volume. It merges facts in freshretail_v2, updates affected feature windows and recomputes dimension histories and city aggregates. The native dashboard reads v2 tables. Genie queries the v2 city-day mart. A separate OAuth command validates the complete snapshot against hourly data, checks run status before and after extraction, then publishes to Snowflake MART_V2 under a transaction. Job state, query results and authentication data stay outside Git.

## Retail Operations Analyst

```mermaid
flowchart LR
  A[Gold Delta facts and forecast scores] --> B[Three documented Unity Catalog views]
  B --> C[Databricks Genie Agent]
  B --> D[Reference SQL]
  E[Retail Genie tab] --> F[FastAPI question and session checks]
  F --> G[Pipeline Monitoring]
  H[Redacted health view] --> G
  G --> I[Data Quality]
  I --> D
  I --> C
  C --> J[Compare source and ordered values]
  D --> J
  K[Reviewed local KPI knowledge] --> L[RAG Knowledge]
  J --> L
  L --> E
  M[Dashboard Genie panel] --> C
```

The [agent runbook](genie.md) distinguishes the native, open-ended Genie interface from the application's narrower verified questions. The dashboard panel uses the Retail Operations Analyst. The existing city-only link remains separate. The FastAPI route uses the same retrieval engine as the original demo with a dedicated index and no write tools. Monitoring and quality specialists are deterministic checks on the latest redacted ETL event. Neither can alter a pipeline or inventory. Only the deployment command writes view definitions or agent settings.

## Local returns demo

The standalone SQLite pipeline reads the synthetic fixture in fixtures/demo.csv. The fixture is separate from the retail lakehouse and its measured results.
