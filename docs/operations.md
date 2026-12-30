# FreshRetail weekly ETL and quality

Open **Jobs & Pipelines → SupplyChain AI | FreshRetail weekly ETL and quality** in Databricks. The schedule is Monday at 08:00 UTC with one concurrent run. This weekly interval limits Free Edition usage. The dashboard's **ETL health & forecasts** page shows events, forecast errors and stockout spikes. Refresh the page to query updated data.

## What was measured

| Check | Result |
|---|---|
| Initial Delta run | 4,850,000 daily facts, 97 calendar days, 116,400,000 represented hours and zero rejected rows in 123.506 s |
| No-input checks | 11.146 s initially and 13.251 s with the additional date and as-of dimension checks. Counts and evaluation scores stayed unchanged |
| City-day comparison | All 1,746 groups and measures matched. Reading the hourly facts took 4.846 s and aggregating daily arrays took 4.098 s |
| Controlled Databricks test | One 97-day series. Rejected one invalid row, corrected an earlier day and inserted day 98. Both dimension histories split, the seven-day lag changed, replay stayed at 98 rows and the alert cleared |
| Interrupted write | A forced failure after MERGE left 98 daily rows and 97 feature rows. A different file under the pending revision was rejected. Retrying the original file recovered both tables at 98 rows without duplicate keys |
| Full recovery drill | Forced an exception 56.907 s into an isolated baseline after the 4,850,000-row Silver MERGE. The alert appeared and no success checkpoint was recorded. Retry took 113.834 s including verification. All daily keys were distinct and all 1,746 Gold groups matched v1 in both directions. The alert cleared and replay took 6.937 s |
| Snowflake v2 | The first temporary publication was rolled back and the empty target verified. A committed publication and a second, read-only check of the same revision both matched all 1,746 city-days |
| Genie v2 | Live SQL matched hourly counts, top three cities by daytime hours out of stock and 1,014,031 evaluation stockout hours. The three checks took 13.45, 14.44 and 13.83 s |
| Independent check | DuckDB recomputed 256,308 flags and matched the Spark forecast scores from the original Parquet |

The initial notebook clock includes QA and both comparison queries. It excludes startup, initial setup, final logging and the original v1 import. The comparison runs the hourly path first, then the daily path, collecting the same results on the same release. This single pair can reflect caching and startup effects. It cannot establish a repeatable speedup. V1 retains physical hourly facts. V2 pairs and expands arrays on demand in a view, so the weekly job avoids rewriting 116.4 million hourly rows.

## Input and update contract

The [original release](freshretail.md) supplies immutable `workspace.freshretail_v1.bronze`. The [PySpark notebook](../cloud/operations.py) reads that table once for batch zero. All subsequent work targets `workspace.freshretail_v2`. The upstream dataset ends on July 2, 2024. A successful no-change run confirms that checks passed, without implying that new observations arrived.

1. Stage one complete Parquet file per revision under `/Volumes/workspace/freshretail_v2/inbox/`. Start with `00000001.parquet`, then `00000002.parquet`. Deliver a finished file before the job starts. Only eight-digit file names with the lowercase extension are recognized. The job processes one consecutive revision per run. Keep accepted files immutable. An already committed number is ignored.
2. Match the names and Spark data types of `SELECT * EXCEPT(source_file, ingested_at) FROM workspace.freshretail_v1.bronze`. Include all source fields, both 24-element arrays, the original `dt` and `split`. Use train for March 28–June 25, eval for June 26–July 2, and live for later dates. All dates refer to 2024 unless later. Each row replaces a full store-product-day. Deletes and partial field patches are unsupported.
3. [Delta MERGE](../cloud/retail_sql.py) inserts new keys and updates an existing key only for a higher revision. Changed series read the preceding 28 days and recompute through 28 days after the last change. Other series retain their features. Dimensions, calendar and city aggregates rebuild across the complete daily table.
4. Store history tracks city. Product history tracks management group and three category levels. Each entity must have one attribute combination per date. Supply all affected facts together when correcting an attribute. The observed release has stable mappings. Changed histories in QA are simulated and remain isolated.

### Prepare the next file

Use [stage_revision.py](../cloud/stage_revision.py) for a genuine new or corrected file with the original 19 fields. It checks the source against the evaluation file schema and derives the split. The first command below is a local dry run. The second uploads the next revision and verifies the bytes, leaving the weekly job to process it. Change the file path and sequence for later deliveries. Run one writer at a time, outside the ETL window.

```powershell
python cloud/stage_revision.py data/incoming/revision.parquet --revision 1
python cloud/stage_revision.py data/incoming/revision.parquet --revision 1 --free-workspace $workspace
```

Dry run validation used the 350,000 evaluation records. No historical file was pushed to the live inbox. The upload path checks for an active run, a consecutive number and a vacant path. It refuses to overwrite an existing file. The scheduled notebook applies additional quality checks.

Use an inclusive start and exclusive end for historical joins. The current version has an open end. The date table covers the entire observed range including gaps.

```sql
USE SCHEMA workspace.freshretail_v2;
SELECT d.date_key, d.week_start, s.city_id, p.management_group_id, f.sale_amount
FROM silver_daily f
JOIN dim_date d ON d.business_date = f.business_date
JOIN dim_store s ON s.store_id = f.store_id AND f.business_date >= s.valid_from
  AND (s.valid_to IS NULL OR f.business_date < s.valid_to)
JOIN dim_product p ON p.product_id = f.product_id AND f.business_date >= p.valid_from
  AND (p.valid_to IS NULL OR f.business_date < p.valid_to)
LIMIT 20;
```

## Forecasts and investigation

`gold_features` uses calendar lags of 1 and 7 days and averages over the previous 7 and 28 days. Missing dates stay missing. Counts expose partial history. For June 26–July 2, both one-day baselines scored all 350,000 store-product-days. The trailing seven-day mean produced **0.4129 MAE** versus **0.4991 MAE** and **41.83% WAPE** using the same weekday last week. The rolling estimate uses observed data through yesterday, including earlier evaluation days. These are normalized sales errors. Demand during stockouts is unobserved.

`stockout_alerts` flags store-product-days when daytime stockout hours reach the previous 28-day mean plus the larger of four hours or two sample standard deviations. At least 21 prior observations are required. Daytime covers 06:00–21:59. Flags are investigation candidates. There are no labeled incidents to measure precision. Check exposure and availability history before interpreting city rankings.

## Monitoring and recovery

```sql
USE SCHEMA workspace.freshretail_v2;
SELECT * FROM alerts;
SELECT * FROM quality_monitor ORDER BY recorded_at DESC LIMIT 20;
SELECT * FROM forecast_scorecard WHERE split = 'eval';
SELECT * FROM stockout_alerts ORDER BY out_hours - prior_out_avg_28 DESC LIMIT 25;
```

- Check Lakeflow run status first, including startup failures. The `alerts` view flags the latest failed event, a running event older than 45 minutes or an event gap beyond eight days. The weekly job emails its owner on failure only. Skips and cancellations are suppressed. Configuration was verified through the API. Actual delivery remains untested. The SQL view itself does not send email on a missed schedule.
- A duplicate key, invalid split or date, missing key, invalid sales, unequal hourly totals, invalid stock status or inconsistent daytime count rejects the batch. Inspect `quarantine` by run ID after a row failure. Schema, sequencing and dimension conflicts fail at batch level. Read the failure in `quality_monitor` and the task output. A rejected file can be corrected under the same number before its digest is recorded.
- After validation, `revisions` pins a file digest. On interruption pause scheduling, restore the identical file and rerun. Do not skip a revision. The success event advances the checkpoint. Reconciliation covers counts, sales, stockout hours, feature windows, calendar coverage and dimension validity. Delta commits are per table. During failure readers could see different versions across tables. Hold downstream use until the run succeeds and totals match. Both recovery drills used controlled exceptions in separate schemas.

## Serving and refresh

The original city-only Genie shortcut reads `workspace.freshretail_v2.gold_city_day`. Its three checks require both v2 source attribution and agreement with SQL. The dashboard's built-in panel now links to the separate [Retail Operations Analyst](genie.md). It reads three curated Unity Catalog views over the v2 facts and scores.

The original Snowflake view and offline dashboard remain snapshots. To refresh **FRESHRETAIL_DEV.MART_V2.GOLD_CITY_DAY**, use the authenticated export command below after ETL succeeds. The weekly job does not store Snowflake credentials or run this export. The command checks the latest event and alerts, compares each city-day with the hourly Delta view and checks that the ETL run did not change. For batch zero it also checks the original Parquet. Export is bounded to a single compact result chunk. Use one publisher at a time.

The trial publisher uses the existing X-Small warehouse. It stages the complete snapshot, updates the mart and records the revision and content hash in `MART_V2.PUBLICATIONS` in one transaction. A newer snapshot can remove a city-day if a store was reassigned. An identical revision checks the secure view again without changing the target. An older revision or a different hash for an existing revision fails. Verify the highest revision against the latest successful batch in Databricks before comparing dashboards.

## Reproduce in a Free Edition workspace

Complete [source preparation and v1 ETL](freshretail.md) first. Use the repository root and an authenticated workspace with available free quota. The CLI checks workspace shape but cannot determine billing eligibility. Keep private job state under the ignored `data/` directory.

```powershell
$workspace = Read-Host "Enter your Databricks Free Edition workspace URL"
python -m pytest -q
python cloud/deploy_operations.py deploy --free-workspace $workspace
python cloud/deploy_operations.py replay --free-workspace $workspace
python cloud/verify_operations.py
python cloud/revision_probe.py --free-workspace $workspace
python cloud/revision_probe.py --full --free-workspace $workspace
python cloud/genie.py --operations --free-workspace $workspace
python -m cloud.retail_agent metadata --free-workspace $workspace
python -m cloud.retail_agent deploy --free-workspace $workspace
python cloud/native_dashboard.py --operations --free-workspace $workspace
python cloud/deploy_operations.py enable --free-workspace $workspace
python cloud/deploy_operations.py failure-email --free-workspace $workspace
python cloud/load_fresh.py --free-workspace $workspace --trial-account (Read-Host "Enter your Snowflake trial account identifier")
```

Deployment pauses the schedule and starts one run. Replay launches the real job, so keep the inbox free of pending files for a no-change test. Enablement checks prior baseline reconciliation, a current no-change result and the isolated revision probe. Each probe retains its own `freshretail_probe_*` schema and notebook for inspection. The optional full probe stores a full Silver and feature copy, so account for free quota before repeating it. Use the `pause` or `inspect` action with the same workspace argument to manage the job. Private evidence under `data/` includes operations_job.json, operations_reference.json, revision_probe.json, full_recovery.json, snowflake_v2.json and genie_fresh.json.
