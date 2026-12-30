"""Rebuild the trial inputs locally from the pinned FreshRetailNet release.
Run from the repository root with python -m cloud.check_trials.
"""
import json
from pathlib import Path

import duckdb

from cloud.complex_trials import TRIALS
from genie_contract import CITY, SKU
from genie_service import evidence_equal


def baseline():
    with duckdb.connect(config={"threads":"2","memory_limit":"768MB",
                                "temp_directory":"data/validation_spill"}) as db:
        db.execute("SET enable_progress_bar=false")
        db.read_parquet(["data/candidates/train.parquet","data/candidates/eval.parquet"],
                        filename=True).create_view("raw")
        db.execute("""CREATE TEMP TABLE network AS
            SELECT city_id,dt::DATE AS business_date,
             if(filename LIKE '%eval.parquet','eval','train') AS split,
             sum(sale_amount::decimal(14,6)) AS normalized_sales,
             sum(list_sum(hours_stock_status)) AS stockout_hours,
             sum(stock_hour6_22_cnt) AS daytime_stockouts,
             count(*)*24 AS observed_hours,count(*)*16 AS daytime_hours
            FROM raw GROUP BY ALL""")
        # Every SKU case is restricted to evaluation. Keep exactly the additional
        # 28 preceding days required for reconstructing its lagged features.
        db.execute("""CREATE TEMP TABLE features AS
            WITH histories AS (
             SELECT city_id,store_id,product_id,dt::DATE AS business_date, 'eval' AS split,
              stock_hour6_22_cnt AS out_hours, sale_amount::decimal(14,6) AS observed_sales,
              lag(sale_amount,7) OVER w AS sales_lag_7,avg(sale_amount) OVER s AS prior_sales_avg_7,
              sum(sale_amount::decimal(14,6)) OVER h AS prior_sales_sum_28,count(*) OVER s AS samples_7,
              count(*) OVER h AS samples_28,avg(stock_hour6_22_cnt) OVER h AS prior_oos,
              stddev_samp(stock_hour6_22_cnt) OVER h AS sd
             FROM raw WHERE dt>='2024-05-29'
             WINDOW w AS (PARTITION BY store_id,product_id ORDER BY dt),
                    s AS (w ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING),
                    h AS (w ROWS BETWEEN 28 PRECEDING AND 1 PRECEDING)
            )
            SELECT *, abs(observed_sales-sales_lag_7) AS seasonal_abs_error,
              out_hours>=prior_oos+greatest(4.0,2*sd) AS stockout_spike
            FROM histories WHERE business_date>=DATE '2024-06-26'""")
        if db.sql("SELECT count(*),min(samples_28) FROM features").fetchall()!=[(350000,28)]:
            raise ValueError("Expected a complete historical release")
        answers=[]
        for i,(title,case) in enumerate(TRIALS,1):
            # Compare to twice the 28-day mean by cross-multiplying exact decimals.
            # A floating mean can put equal values just below this inclusive cutoff.
            statement=(case.sql.replace(CITY,"network").replace(SKU,"features")
                       .replace("observed_sales>=2*prior_sales_avg_28","28*observed_sales>=2*prior_sales_sum_28")
                       .replace("prior_sales_avg_28>0","prior_sales_sum_28>0")
                       .replace("dayofweek(business_date) IN (1,7)","dayofweek(business_date) IN (0,6)")
                       .replace("datediff(business_date,prev)","date_diff('day',prev,business_date)"))
            rows=[[str(v) for v in r] for r in db.sql(statement).fetchall()]
            if not rows or len(rows[0])!=len(case.columns):
                raise ValueError(title)
            answers.append(rows)
            print(i,title,rows,flush=True)
        return answers


def reconcile(report,answers):
    if not report["complete"] or str(report["status"][1])!="0":
        raise ValueError("Requires a completed live trial on the historical release")
    if len(report["results"])!=len(TRIALS) or len(answers)!=len(TRIALS):
        raise ValueError("Incomplete trials")
    for (title,case),row,local in zip(TRIALS,report["results"],answers):
        if (row["question"]!=case.question or row["reference"]!=case.sql or
                not evidence_equal(row.get("expected"),local)):
            raise ValueError("Review reference for "+title)


if __name__=="__main__":
    answers=baseline()
    Path("data/trial_baseline.json").write_text(json.dumps(answers,indent=2))
    path=Path("data/complex_trials.json")
    if path.exists() and json.loads(path.read_text())["complete"]:
        reconcile(json.loads(path.read_text()),answers)
        print("All trial references reconciled")
