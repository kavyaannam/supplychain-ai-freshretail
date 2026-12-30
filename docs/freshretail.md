# FreshRetailNet-50K | release and verification

This guide reproduces the original release used by the offline dashboard and the first Snowflake mart. For current Genie, Snowflake v2 and the three-page Databricks dashboard, continue with [weekly ETL, monitoring and forecasts](operations.md).

**Data credit.** Dingdong-Inc, Wang et al. (2025), [FreshRetailNet-50K](https://huggingface.co/datasets/Dingdong-Inc/FreshRetailNet-50K), [paper](https://arxiv.org/abs/2505.16319), [Kaggle mirror](https://www.kaggle.com/datasets/phmnguynph/freshretailnet-50k), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Changes include typing dates, pairing hourly vectors and aggregating to city and day. No endorsement is implied.

## Reproduce the run

Use Python 3.12 and a virtual environment. Run from the repository root. Authenticate interactively. Use an existing [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) workspace and an active [Snowflake trial](https://docs.snowflake.com/en/user-guide/admin-trial-account). Confirm free status before running. These scripts consume warehouse resources and do not enforce provider billing limits. No payment details are needed. The trial expires at 30 days or credit exhaustion.

```powershell
python -m pip install -r requirements.txt -r requirements-cloud.txt -r requirements-kaggle.txt
kaggle auth login
kaggle datasets download -d phmnguynph/freshretailnet-50k -p data/candidates
python cloud/prepare_fresh.py
$workspace = Read-Host "Enter your Databricks Free Edition workspace URL"
python cloud/run_fresh.py --free-workspace $workspace
python cloud/load_fresh.py
python cloud/load_fresh.py --trial-account (Read-Host "Enter your Snowflake trial account identifier")
python cloud/dashboard.py $workspace
python -m uvicorn fresh_viewer:app --host 127.0.0.1 --port 8011
```

Open data/fresh.html locally. For the optional browser check, install Playwright 1.66.1 with Microsoft Edge present and run `python verify_fresh.py`. Browser tests refresh docs/fresh.png. The dashboard is a snapshot. Its Genie button opens the private workspace where questions run live. The link does not send local filters.

<details>
<summary>View the local offline snapshot of the original release</summary>

![Local FreshRetailNet viewer showing historical stockout comparisons across cities](fresh.png)

</details>

## Native Databricks AI/BI dashboard

In Databricks, choose **Dashboards** and open **SupplyChain AI | Fresh retail demand and stockouts**. The dashboard is stored under the owner's **SupplyChainAI** folder. It runs on the existing Free Edition SQL warehouse with viewer credentials. Publishing did not grant new permissions or configure scheduled refresh.

- **Network overview** queries gold_city_day. Choose dates, cities or a split to compare the daily sales and stockout trends, rates and absolute hours by city.
- **Product investigation** queries gold_features in v2 and gold_store_product_day in v1. Select one or more SKUs, cities or a split. Rates use summed hours across the selection. The affected-day measure counts store-product-days, so one calendar day can contribute multiple observations.
- **ETL health & forecasts** shows evaluation errors, stockout spikes and job events from v2. The Genie shortcut now answers from the v2 city-day table.

Both dataset queries returned 77,600,000 daytime observations, 15,325,567 stockouts and 4,911,229.31 normalized sales. In the published product page, the Evaluation selection displayed 18.11% over 5.6 million observations, consistent with 1,014,031 divided by 5,600,000.

Run `python cloud/native_dashboard.py --operations` to rebuild the portable three-page definition offline. With the workspace argument, the script checks all five datasets, adds the Genie link when available, saves and publishes. Omitting `--operations` selects the original two-page design. The private ID and revision are retained in data/native_dashboard.json to guard against overwriting workspace edits. The separate local snapshot above remains available offline.

## Contract and grain

The train and evaluation splits contain 90 and 7 days respectively, from March 28 through July 2, 2024. There are 50,000 store-product pairs across 898 stores, 865 products and 18 anonymized cities. Each date and pair supplies 24 normalized sales values and 24 binary stockout indicators. Positionally zipping before exploding prevents multiplying the two arrays together. Hour 0 is midnight. Indices 6 through 21 inclusive reproduce the source daytime count on every row.

| Layer | Data and controls |
|---|---|
| Unity Catalog landing | Two Parquet files verified locally and after upload using SHA-256 |
| Bronze | Original daily rows plus split, source path and ingestion timestamp. Skip previously loaded immutable files. |
| Silver | Reject key, array, status, count or sales violations. Stop on duplicate store-product-date keys. Materialize hourly pairs in Delta. |
| Gold | Daily store-product facts and city-day aggregates. Reconcile all-hour and daytime sums before publishing the city table. |
| Snowflake | Use the small Delta job result as the handoff. Compare every row against a separate DuckDB aggregation before staging. Merge by city and date and check the secure view before commit. |
| Genie | The original agent used workspace.freshretail_v1.gold_city_day. Its current single source is workspace.freshretail_v2.gold_city_day. The SQLite LangGraph demo runs separately. |

## Verified results

One serverless notebook run processed 4,850,000 daily inputs and published 116,400,000 hourly observations. Zero rows entered quarantine under these checks. Runtime was 87.591 seconds from notebook timing start through the city export, excluding file transfer, provisioning, final audit append, Snowflake and Genie. This is one run only. Direct source aggregation and Snowflake agreed with all 1,746 city-days, including the split label. Snowflake used existing X-Small COMPUTE_WH and the SYSADMIN role. The secure view is FRESHRETAIL_DEV.MART.GOLD_CITY_DAY. No separate production reader role was validated.

| Measure | Observed result |
|---|---:|
| Normalized sales | 4,911,229.31 |
| All-hour stockout observations | 28,789,469 |
| Daytime stockout observations | 15,325,567 |
| Daytime observations | 77,600,000 |
| Weighted daytime stockout rate | 19.7494% |

The rate divides summed daytime stockouts by summed daytime hours. City 3 leads by rate at 22.57%. City 0 leads by volume with 7,680,632 daytime stockout observations. A manager might investigate replenishment timing first in City 3 and investigate exposure in City 0. The data cannot establish a cause or prove missed revenue.

Two original Genie checks matched independent SQL exactly. Network hourly totals took 13.66 seconds and the three largest city counts took 13.17 seconds. No general accuracy, token cost or reliability conclusions follow from two questions. Private evidence for v1 ETL and Snowflake is in data/fresh_etl.json and data/snowflake_verified.json. The current Genie report covers v2.

## Recovery and limits

Run a single writer. If a job fails, inspect the run and quarantine before retrying. The fixed version uses checksum-pinned files, skips ingested paths and rebuilds downstream tables. Use a new versioned schema for changed sources. Individual Delta writes are atomic, with no transaction across the whole pipeline. Snowflake DDL is separate from the transaction that publishes facts. The bounded JSON handoff is for this compact mart only. For larger exports use staged Parquet and a managed batch manifest. Test full replay, failure recovery, restricted roles, costs and unseen questions before production use.
