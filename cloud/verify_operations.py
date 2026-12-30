"""Independent baseline verification using daily Parquet, numeric date windows and explicit joins."""
import json
from pathlib import Path
import math
import duckdb


def reference():
    with duckdb.connect(config={"memory_limit":"900MB","threads":"2",
                                "temp_directory":"data/validation_spill"}) as db:
        db.execute("SET enable_progress_bar=false")
        db.read_parquet(["data/candidates/train.parquet","data/candidates/eval.parquet"]).create_view("raw_daily")
        errors=db.execute("""
            WITH days AS (
                SELECT store_id,product_id,dt::DATE AS d,sale_amount AS actual
                FROM raw_daily WHERE dt >= '2024-06-19'
            ), predictions AS (
                SELECT t.store_id,t.product_id,t.d,t.actual,
                    avg(h.actual) AS rolling,
                    max(h.actual) FILTER (WHERE t.d=h.d+7) AS seasonal
                FROM days t JOIN days h ON t.store_id=h.store_id AND t.product_id=h.product_id
                    AND h.d BETWEEN t.d-7 AND t.d-1
                WHERE t.d>='2024-06-26' GROUP BY ALL
            )
            SELECT count(seasonal),avg(abs(actual-seasonal)),sum(abs(actual-seasonal))/sum(actual),
                   avg(abs(actual-rolling)) FROM predictions""").fetchone()
        # Independent implementation: fixed 97-day complete histories make 28 rows equal 28 days.
        spikes=db.execute("""WITH w AS (
            SELECT stock_hour6_22_cnt AS x,
                count(*) OVER h AS n,
                sum(stock_hour6_22_cnt) OVER h AS s,
                sum(stock_hour6_22_cnt*stock_hour6_22_cnt) OVER h AS ss
            FROM raw_daily WINDOW h AS (PARTITION BY store_id,product_id ORDER BY dt
                ROWS BETWEEN 28 PRECEDING AND 1 PRECEDING))
            SELECT count(*) FROM w WHERE n>=21 AND x>=s/n+greatest(4,
                2*sqrt(greatest(0,(ss-s*s/n)/(n-1))))""").fetchone()[0]
    return dict(spikes=spikes,forecast=dict(zip(("scored","seasonal_mae","seasonal_wape","rolling_mae"),errors)))


if __name__=="__main__":
    path=Path("data/operations_reference.json")
    result=reference()
    print(result,flush=True)
    path.write_text(json.dumps(result,indent=2))
    checks=json.loads(Path("data/operations_job.json").read_text())["checks"]
    for c in checks:
        if c["batch"]==0:
            assert c["spikes"]==result["spikes"],"Review threshold rounding"
            for metric,value in result["forecast"].items():
                assert math.isclose(c["forecast"][metric],value,rel_tol=1e-7),metric
