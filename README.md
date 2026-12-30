# SupplyChain AI | Retail demand and stockout analytics

SupplyChain AI turns 116.4 million hourly sales and stock availability observations into demand forecasts and stockout alerts for 898 stores. The PySpark pipeline pairs each sales reading with its stock status so analysts can tell when low sales coincide with an empty shelf.

The architecture uses three Delta Lake layers to separate source records, validated observations and business metrics. Analysts can explore those metrics in a dashboard or ask the Databricks Genie Agent questions in plain English. The companion app checks pipeline health and verifies answers against reference SQL before displaying them.

[Portfolio report](https://kavyaannam.github.io/supplychain-ai-freshretail/) · [16 Genie trials with SQL](https://kavyaannam.github.io/supplychain-ai-freshretail/genie_trials.html)

## Which data did I use?

I used [FreshRetailNet-50K on Kaggle](https://www.kaggle.com/datasets/phmnguynph/freshretailnet-50k), released by Dingdong-Inc under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The [source and data contract](docs/freshretail.md) explain how to reproduce the analysis.

| Coverage | Historical data |
|---|---|
| Dates | March 28 to July 2, 2024 · 90 training days and 7 evaluation days |
| Network | 898 stores · 865 products · 18 anonymized cities · 50,000 observed store-product pairs |
| Daily grain | 4,850,000 unique combinations of store, product and date |
| Hourly grain | Each daily row contains 24 normalized sales values and 24 stockout flags. Matching by hour gives 116,400,000 paired observations |

The dataset measures observed sales and stock availability. It cannot establish lost revenue, unmet demand, returns or shipment delays. The repository contains code and aggregate findings. Download the source Parquet files separately to reproduce the cloud run.

## What I built

1. **Extract.** I checked the training and evaluation files against their checksums, landed them in a Unity Catalog volume and preserved the source rows in Bronze.
2. **Transform.** I paired sales and stockout flags by hour in PySpark, validated the daily totals and quarantined invalid records. Delta MERGE handles new and corrected records. The weekly pipeline expands hourly pairs through a view to avoid rewriting the full hourly history.
3. **Load and monitor.** I built Gold city totals, SCD Type 2 store and product histories, a date dimension, rolling forecasts and stockout spike flags. A Monday job runs quality checks and records pipeline status. A separate on-demand export reconciled all 1,746 city-days in Snowflake.
4. **Serve and verify.** I connected a three-page Databricks dashboard and the **Retail Operations Analyst** Genie Agent to Gold data. The FastAPI application checks pipeline health and compares answers against reference SQL.

## Architecture

[![FreshRetailNet through Bronze, Silver and Gold to the dashboard, Genie Agent, FastAPI and Snowflake](docs/architecture.svg)](docs/architecture.svg)

[Architecture guide](docs/architecture.md) · [Data model](docs/model.md) · [Weekly ETL](docs/operations.md) · [Testing strategy](docs/testing.md)

### Architecture guardrails

| Stage | What the system checks | What happens on failure |
|---|---|---|
| Bronze to Silver | Schema, unique keys, 24 hourly pairs and valid stockout flags | Invalid rows go to quarantine. The batch stops before the success checkpoint advances |
| Incremental updates | Revision sequence, file checksum and reconciliation | The job rejects conflicting retries. Replaying the original file recovers interrupted updates |
| Gold to Snowflake | Successful run, stable revision and matching city-day totals | The export stops on a mismatch. A failed transaction rolls back |
| FastAPI to Genie | Approved questions and follow-ups, data quality and pipeline status | The app blocks unsupported prompts, failed or active runs and checks older than eight days |
| Genie to analyst | Approved source, expected columns, ordered values and an unchanged checkpoint | The app withholds mismatches. Verified answers include a KPI citation |

**A failure caught during testing.** Genie returned two forecast error measures when the application requested one. The app withheld the result. After the prompt specified the single measure, the verified response matched the reference SQL.

The native dashboard chat relies on Databricks permissions. FastAPI applies the additional question and answer checks only to its own requests. Genie executes SQL in Databricks before the app verifies the result. [Access controls and remaining permission tests](docs/genie.md#guardrails-and-access)

## Databricks AI/BI Genie Agent

**Which five SKUs had the most stockout spikes during evaluation?** The dashboard's Genie panel ranked SKU 4 first with 820 spikes from June 26 to July 2, 2024. An [independent DuckDB calculation](docs/testing.md#native-genie-screenshot) on the source Parquet files matched all five product IDs and counts.

[![Native Databricks Genie panel showing 820 spikes for SKU 4, 718 for SKU 500, 573 for SKU 215, 552 for SKU 71 and 496 for SKU 554](docs/databricks-genie.jpg)](docs/databricks-genie.jpg)

**Example from the live trials** · In June 2024, which cities had the largest increase in daytime stockout rate on weekends compared with weekdays?

| City | Weekend rate minus weekday rate | SQL verification |
|---|---:|---|
| 7 | +4.79 percentage points | Matched |
| 10 | +4.46 percentage points | Matched |
| 13 | +4.35 percentage points | Matched |

Genie calculated a separate weighted rate for each period using total flagged hours divided by total observed daytime hours. The [weekend comparison and 15 other trials](https://kavyaannam.github.io/supplychain-ai-freshretail/genie_trials.html) show the generated SQL alongside an independent reference query.

**Multi-turn example.** When asked for total daytime stockout hours, the guarded agent returned **15,325,567**. The follow-up “And for evaluation?” narrowed the same measure to the final seven days and returned **1,014,031**.

**Agent integration.** Pipeline Monitoring and Data Quality check the latest ETL event. The RAG Knowledge agent retrieves reviewed KPI definitions for citations.

**[Retail Operations Analyst](docs/genie.md)** connects Databricks AI/BI Genie to three documented Unity Catalog views. The native evaluation graded 32 of 32 curated questions correct. All generated and reference queries executed successfully. Four verified application turns had a median elapsed time of 12.97 seconds. See [benchmark SQL and agent configuration](cloud/retail_genie.json) and [measured results](docs/genie_results.json).

Try **Retail Genie** in the local application for a clearly labeled mock conversation. The private dashboard's Genie panel uses live Delta data. The FastAPI path checks pipeline health, enforces a question list, verifies answer values and cites reviewed KPI definitions.

**[16 complex live trials](docs/genie_trials.html)** tested new questions outside the agent's examples and registered benchmark. All 16 first responses matched the ordered SQL results. Median response time was 14.05 seconds. The slowest query took 75.44 seconds. Open the [interactive report](https://kavyaannam.github.io/supplychain-ai-freshretail/genie_trials.html) to compare the answers and SQL.

## Databricks AI/BI dashboard

These screenshots show the three pages of the published Databricks dashboard. Select an image to open it at full size. The live dashboard requires workspace access.

**Network overview.** Across 77.6 million daytime store-product hours, the stockout rate was 19.75%. The lower charts compare each city's rate with its total stockout hours.

[![Network overview with daytime stockout metrics, daily trends and city comparisons](docs/databricks-network.jpg)](docs/databricks-network.jpg)

<details>
<summary><strong>Product investigation</strong> · Compare stockout hours and rates by SKU</summary>

SKU 834 recorded 468,346 daytime stockout hours over all 97 days. SKU 129 had fewer hours but a higher rate, 47.04% versus 40.72%. The Genie example above counts unusual spikes over the seven evaluation days.

[![Product investigation showing all-city SKU rankings by stockout hours and affected store-days](docs/databricks-products.jpg)](docs/databricks-products.jpg)

</details>

<details>
<summary><strong>ETL health &amp; forecasts</strong> · Review forecast errors and stockout alerts</summary>

Across 350,000 evaluation observations, the seven-day rolling average had lower mean absolute error than the same weekday last week. The dashboard rounds the figures to 0.41 and 0.50. The charts show daily spike rates and alert counts by city.

[![ETL health and forecasts page with model errors, spike detection criteria and city alert counts](docs/databricks-forecast.jpg)](docs/databricks-forecast.jpg)

</details>

[Dashboard definition](cloud/freshretail_operations.lvdash.json) · [ETL and quality checks](docs/operations.md) · [Separate offline viewer](docs/freshretail.md)

### Verified cloud run

| Stage | Measured result |
|---|---|
| Extract | 4,850,000 unique store-product-days across 97 dates |
| Transform | 116,400,000 paired hourly observations in Delta, 87.591 seconds inside the notebook |
| Load | 1,746 city-day rows matched across the original files, Delta and a Snowflake secure view |
| Investigate | The city-only agent matched three SQL checks. The separate Retail Operations Analyst handles store, SKU, city and forecast questions |
| Recovery | Recovered all 4,850,000 distinct keys and matched 1,746 city-days after a forced interruption. The isolated retry took 113.834 seconds |
| Databricks AI/BI | Published three pages covering network trends, products, and ETL health with forecasts |
| Forecast evaluation | 350,000 one-day predictions. Seven-day mean absolute error was 0.4129 vs 0.4991 for the same weekday last week |
| Stockout review | 256,308 store-product-days met the spike rule. An independent calculation from Parquet agreed |

**19.75%** of observed daytime store-product hours were out of stock. City 3 had the highest daytime stockout rate at 22.57%. City 0 had the largest count at 7,680,632. Observed sales are normalized. Stockout flags alone cannot quantify lost sales.

[Incremental ETL and monitoring](docs/operations.md) · [Original cloud run](docs/freshretail.md) · [Databricks AI/BI definition](cloud/freshretail_operations.lvdash.json) · [Spark transformations](cloud/operations.py) · [Snowflake loader](cloud/load_fresh.py) · [Genie validation](cloud/genie.py)

Source: Dingdong-Inc, Wang et al. (2025), [FreshRetailNet-50K](https://huggingface.co/datasets/Dingdong-Inc/FreshRetailNet-50K) via [Kaggle](https://www.kaggle.com/datasets/phmnguynph/freshretailnet-50k), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Hourly arrays were aligned, expanded and aggregated.

## Separate synthetic reverse logistics demo

This local FastAPI and LangGraph application uses six original fixture records to demonstrate SQL guardrails, citations, review history and 56 regression cases. Its results are independent of the cloud metrics. The returns and routing examples cannot be inferred from FreshRetailNet.

![Control tower with synthetic product and route comparisons](docs/tower.png)

### Local fixture verification

| Local Windows run | Result |
|---|---|
| Synthetic ingestion | 6 records, 4 accepted, 2 quarantined |
| Automated checks | See [testing](docs/testing.md) for local workflows and [cloud checks](docs/operations.md) for Delta validation |
| Regression | 56/56 after retrieval tuning, originally 50/56 |
| Graph latency | 13.967 ms p95 in the recorded fixture run |
| Model calls | None. Routing, text rendering and retrieval run locally |

[Benchmark report](docs/evaluation.md) · [Test coverage](docs/testing.md) · [Release runbook](docs/deployment.md)

### Run from the repository root

Use Python 3.12. On this prepared Windows workspace, run `./run.ps1` or use the last two commands below in the activated environment.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python pipeline.py fixtures/demo.csv data/control.db
python -m uvicorn app:app --host 127.0.0.1 --port 8000
```

On Linux use `source .venv/bin/activate`. Visit [the control tower](http://127.0.0.1:8000) and [OpenAPI](http://127.0.0.1:8000/docs). Filter product 21 and investigate. Compare returned units with sales, inspect the cited procedure and reject the proposed review. Ask "How did demand change for product 22?" Try a supplier question to see the fallback. Keep private information out of local history.

![Review of evidence and investigation steps](docs/copilot.png)

### Local application and repository guide

- [Architecture](docs/architecture.md) and [data model](docs/model.md) cover pipeline.py, profile_sample.py and the cloud directory.
- [Specialists and controls](docs/agents.md) cover agents.py, retrieval.py, knowledge and advisor.py.
- [API](docs/api.md) describes app.py and index.html. [Power BI](docs/powerbi.md) covers the proposed semantic model.
- [Testing](docs/testing.md), [evaluation](docs/evaluation.md) and [deployment](docs/deployment.md) explain gold.psv, evaluate.py, GitHub Actions, Docker and monitor.py.
- [Implementation plan](PLAN.md) covers deployment status.
