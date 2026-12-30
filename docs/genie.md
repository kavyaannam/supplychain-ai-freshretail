# Retail Operations Analyst

Open **Genie Agents → SupplyChain AI | Retail Operations Analyst** in the private Databricks workspace, or open Genie in the published dashboard. The separate **Ask Genie about city trends** text link still opens the original city-only agent. The application has a **Retail Genie** tab with a deliberately smaller vocabulary. It defaults to a synthetic fixture.

## What was verified

[Recorded results](genie_results.json) use the 4.85 million daily FreshRetailNet records through July 2, 2024. The native evaluation returned **GOOD for 32 of 32** curated questions. All 32 generated statements and all 32 reference statements succeeded. The native grading result does not estimate accuracy on unseen questions. The questions share KPI definitions with the examples. No cost, token or uptime estimates were measured.

| Guarded live retest | Matched SQL result | Seconds |
|---|---|---:|
| Total daytime hours out of stock | 15,325,567 | 15.00 |
| And for evaluation? | 1,014,031 in the same conversation | 10.92 |
| Top five SKUs by evaluation spikes | 4, 500, 215, 71, 554 in descending count order | 15.78 |
| Trailing seven-day evaluation MAE | 0.4129 | 10.94 |

The median of these four application service calls was 12.97 seconds including health checks, reference SQL and retrieval. The live test used the signed-in author through OAuth. Local HTTP and browser tests used mock data. An initial request for rolling MAE returned both MAEs. The application withheld the extra column and returned a verification error. After specifying the single metric in the application request, all four checks passed. The native benchmark used the original questions.

## Vocabulary and lineage

[The contract](../genie_contract.py) contains 32 business questions with reference SQL, column definitions, synonyms and four named parameter examples. The [agent configuration](../cloud/retail_genie.json) is portable. [Unity Catalog views](../cloud/retail_views.sql) select explicit columns and contain descriptions. The agent uses three views in `workspace.freshretail_genie` without joins. A fourth status view is available only to the application workflow in this configuration.

| Term | Rule |
|---|---|
| Observed hour | One SKU in one store for one hour. A city with more stores has more exposure |
| Daytime stockout percentage | 100 × summed daytime stockout hours / summed observed hours from 06:00 through 21:59. A store-product-day contributes 16 hours |
| Full-day stockout percentage | 100 × summed stockout hours / summed observed hours across all 24 hours |
| Normalized sales | Recorded volume in normalized units. Unmet demand and monetary revenue are unknown |
| Spike | A rise above the preceding 28-day mean of at least four daytime hours and two sample standard deviations, with at least 21 prior days. Ignore null flags for an eligibility denominator |
| MAE | Average absolute prediction error. Seasonal uses the same weekday last week. Rolling uses seven complete prior days. Lower error is better |
| Seasonal WAPE | Summed absolute error divided by summed actual sales on scored observations. Multiply the fraction by 100 for a percentage |

The parameterized examples cover a city, a product, an evaluation split and a business date. Deployment binds the default parameters through the Statement Execution API and reconciles against the underlying v2 objects. Recorded defaults returned 22.57% for City 3, 231,090 daytime stockout hours for SKU 4, 0.4991 and 0.4129 for evaluation MAE, and 4,500 flags on July 2. These are verified SQL assets. A generated variation of an example still requires independent validation.

## Guardrails and access

- The [FastAPI adapter](../genie_service.py) accepts only the versioned question list and explicitly supported follow-ups. It maps the request to a controlled prompt before contacting Genie. Unknown questions, raw SQL, embedded instructions and caller-supplied workspace or conversation identifiers are rejected. Native dashboard chat is open-ended and does not run through these application checks.
- Pipeline Monitoring checks the latest event before and after each turn. It stops on failure, running state, an event older than eight days or a changing checkpoint. Data Quality checks revision, rejected rows, row counts and latest business date. It relies on the upstream [ETL checks](operations.md). Historical dates and processing freshness are different concepts.
- The adapter submits only predefined reference statements. The [Genie API](https://docs.databricks.com/aws/en/genie-agents/conversation-api) executes generated SQL in Databricks. Source and result checks happen **after** that execution. They cannot replace catalog permissions. The app requires a single bounded result, the approved source, matching shape, ordered values and an unchanged checkpoint. It renders the verified values and a reviewed [knowledge citation](../retail_knowledge/kpis.md). It does not run generated SQL locally or send retrieved text as instructions.
- The demo is single-operator and loopback-only. It permits one in-flight request and ten requests per minute per process. An opaque in-memory bearer handle rotates after every successful turn and expires after 15 idle minutes or eight turns. Start over after an uncertain response. No retail prompts are saved in the SQLite review history. Service logs include only case number, mode, duration and status. Protect private API evidence and Databricks conversation history.
- The [reader template](../cloud/genie_reader.sql) is for administrator review. Give a dedicated non-admin identity only USE CATALOG, USE SCHEMA, SELECT on the four views, CAN VIEW on the agent, SQL access and CAN USE on the existing warehouse. Verify inherited grants and that direct reads of Bronze, quarantine, files and raw run logs, DDL, writes and agent edits are denied. Recheck grants after replacing views. No users, shares or grants were added. A dedicated reader and its negative tests are still required before production.
- For the optional live application, use an authenticated Databricks CLI OAuth profile for the reader and set `GENIE_MODE=live`, `DATABRICKS_HOST`, `GENIE_READER`, `GENIE_SPACE_ID`, `GENIE_WAREHOUSE_ID` and a secret `APP_KEY` of at least 32 characters outside the repository. The adapter checks identity, administrator group and warehouse before use. This check cannot infer every inherited permission. Use the cloud dependencies in a virtual environment. The included container is for the mock demo. Use per-user authentication, shared rate limits and protected session storage before exposing any service to multiple users.

## Reproduction and change control

From the repository root in Python 3.12, install the original requirements and optional Kaggle dependencies for the full offline suite. The fixture deliberately uses the same SQL to simulate Genie for plumbing tests. Do not use mock agreement as an accuracy estimate.

```powershell
python -m cloud.retail_agent build
python -m pytest -q
python genie_eval.py
python pipeline.py fixtures/demo.csv data/control.db
python -m uvicorn app:app --host 127.0.0.1 --port 8013
```

Open [the local mock](http://127.0.0.1:8013/#genie). Choose the total daytime stockout hours question, then **And for evaluation?**. The fixture yields 10 and 8. The [API contract](api.md) describes response fields and errors.

For a workspace with the [validated v2 pipeline](operations.md), use the installed cloud dependencies and existing Free Edition warehouse. Check available quota. The commands below use the deployment author's interactive browser OAuth. The native run creates a new benchmark. To resume a recorded run, use `--resume` with the benchmark command.

```powershell
$workspace = Read-Host "Enter your Databricks Free Edition workspace URL"
python -m cloud.retail_agent metadata --free-workspace $workspace
python -m cloud.retail_agent deploy --free-workspace $workspace
python cloud/native_dashboard.py --operations --free-workspace $workspace
python -m cloud.genie_benchmark --free-workspace $workspace
python -m cloud.retail_agent smoke --free-workspace $workspace
python -m cloud.genie_evidence
```

The default application test uses representative turns. For a separate strict, sequential 32-question API evaluation, `python genie_eval.py --free-workspace $workspace` records exact agreement, SQL success, error category, median and nearest-rank p95 response latency. This consumes additional quota and is distinct from native grading. Keep `data/` private. Review any failed case or unexpected source before promoting a change. Preserve the last good configuration and review recorded workspace edits before rollback. The agent deployment checks the saved revision and retains the previous definition in `data/genie_pre_update.json` when updating.
