"""Validate the compact daily Delta export locally, then publish to the Snowflake trial."""
from decimal import Decimal
from datetime import date
import argparse
import json
from pathlib import Path
import re
import time
import hashlib


def checked_rows(data):
    rows = [(s,date.fromisoformat(dt),int(city),int(hours),Decimal(sales),int(oos),int(day),int(d_oos))
            for s,dt,city,hours,sales,oos,day,d_oos in data]
    if not rows or len({(r[1],r[2]) for r in rows})!=len(rows):
        raise ValueError("Missing or duplicate city-days")
    for split,dt,city,hours,sales,oos,day,d_oos in rows:
        if (split not in ("train","eval","live") or hours<=0 or hours%24 or hours*2!=day*3
                or not sales.is_finite() or sales<0 or not 0<=d_oos<=day
                or not 0<=oos-d_oos<=hours-day):
            raise ValueError("Invalid city-day totals")
    return sorted(rows,key=lambda row:row[1:3])


def verified_rows():
    import duckdb
    report = json.loads(Path("data/fresh_etl.json").read_text())
    rows = checked_rows(report["rows"])
    with duckdb.connect(config={"threads":"2","memory_limit":"768MB"}) as db:
        db.execute("SET enable_progress_bar=false")
        db.read_parquet(["data/candidates/train.parquet","data/candidates/eval.parquet"],filename=True).create_view("daily")
        independent = db.execute("""
            SELECT CASE WHEN filename LIKE '%train.parquet' THEN 'train' ELSE 'eval' END AS split,
                   cast(dt as date), city_id, count(*)*24, sum(cast(sale_amount as decimal(14,6))),
                   sum(list_sum(hours_stock_status)),count(*)*16,sum(stock_hour6_22_cnt)
            FROM daily GROUP BY 1,2,3 ORDER BY 2,3""").fetchall()
    if len(rows)!=1746 or rows!=independent:
        raise ValueError("Export differs from independent source totals by city and day")
    print("All 1746 city-days match source",flush=True)
    return rows


def operations_rows(host):
    from databricks.sdk import WorkspaceClient
    state=json.loads(Path("data/operations_job.json").read_text())
    if host!=state["host"] or not re.fullmatch(r"https://[a-z0-9-]+\.cloud\.databricks\.com",host):
        raise ValueError("Use the deployed Free Edition workspace")
    w=WorkspaceClient(host=host,auth_type="external-browser")
    wh=list(w.warehouses.list())
    if len(wh)!=1 or wh[0].cluster_size!="2X-Small":
        raise RuntimeError("Review workspace and warehouse")
    def query(statement):
        result=w.statement_execution.execute_statement(warehouse_id=wh[0].id,statement=statement,wait_timeout="50s")
        for _ in range(45):
            if result.status.state.value=="SUCCEEDED":
                if result.manifest.truncated or result.manifest.total_chunk_count!=1:
                    raise RuntimeError("Expected one complete compact result")
                return result.result.data_array
            if result.status.state.value not in ("PENDING","RUNNING"):
                raise RuntimeError(result.status.error)
            time.sleep(3)
            result=w.statement_execution.get_statement(result.statement_id)
        raise TimeoutError("Validation timed out")
    latest="""SELECT run_id,status,batch_id FROM workspace.freshretail_v2.quality_monitor
              ORDER BY recorded_at DESC LIMIT 1"""
    run,status,batch=query(latest)[0]
    if status not in ("SUCCESS","NO_CHANGE") or query("SELECT count(*) FROM workspace.freshretail_v2.alerts")!=[["0"]]:
        raise RuntimeError("Require healthy completed ETL before export")
    rows=checked_rows(query("""SELECT split,business_date,city_id,observed_hours,normalized_sales,
        stockout_hours,daytime_hours,daytime_stockouts FROM workspace.freshretail_v2.gold_city_day"""))
    # Independent computation from individual hourly flags, including on corrected batches.
    hourly=checked_rows(query("""SELECT split,business_date,city_id,count(*),sum(normalized_sales),
        sum(is_stockout),count_if(hour_of_day BETWEEN 6 AND 21),
        sum(IF(hour_of_day BETWEEN 6 AND 21,is_stockout,0))
        FROM workspace.freshretail_v2.silver_hourly GROUP BY split,business_date,city_id"""))
    if rows!=hourly or (int(batch)==0 and rows!=verified_rows()):
        raise ValueError("City-day reconciliation failed")
    if query(latest)!=[[run,status,batch]]:
        raise RuntimeError("ETL changed during validation. Retry after completion")
    print("Reconciled v2 hourly and daily results",len(rows),"batch",batch,flush=True)
    return rows,int(batch)


def publish_needed(prior, batch, digest):
    if prior and (prior[0]>batch or (prior[0]==batch and prior[1]!=digest)):
        raise ValueError("Refusing stale or conflicting export")
    return not prior or prior[0]<batch


def load(account,rows,batch=None):
    import snowflake.connector
    if not re.fullmatch(r"[a-zA-Z0-9]+-[a-zA-Z0-9]+",account):
        raise ValueError("Use the trial organization-account identifier")
    with snowflake.connector.connect(account=account,authenticator="OAUTH_AUTHORIZATION_CODE",
            role="SYSADMIN",warehouse="COMPUTE_WH",login_timeout=180,network_timeout=60,
            client_store_temporary_credential=False,session_parameters={"STATEMENT_TIMEOUT_IN_SECONDS":120,
            "QUERY_TAG":"FreshRetailNet_50K_trial_gold"}) as db:
        with db.cursor() as cur:
            cur.execute("SHOW WAREHOUSES LIKE 'COMPUTE_WH'")
            settings = [dict(zip([d.name.lower() for d in cur.description],r)) for r in cur.fetchall()]
            if len(settings)!=1 or settings[0]["size"].lower() not in ("x-small","xsmall") or not settings[0]["auto_suspend"]:
                raise RuntimeError("Expected the existing X-Small auto-suspending trial warehouse")
            print("Verified X-Small trial warehouse",flush=True)
            cur.execute("CREATE DATABASE IF NOT EXISTS FRESHRETAIL_DEV")
            schema="MART" if batch is None else "MART_V2"
            cur.execute("CREATE SCHEMA IF NOT EXISTS FRESHRETAIL_DEV."+schema)
            cur.execute("USE SCHEMA FRESHRETAIL_DEV."+schema)
            cur.execute("""CREATE TABLE IF NOT EXISTS CITY_DAY (
                SPLIT VARCHAR, BUSINESS_DATE DATE, CITY_ID NUMBER, OBSERVED_HOURS NUMBER,
                NORMALIZED_SALES NUMBER(20,6), STOCKOUT_HOURS NUMBER, DAYTIME_HOURS NUMBER, DAYTIME_STOCKOUTS NUMBER)
                COMMENT='FreshRetailNet-50K, Dingdong-Inc, CC BY 4.0. Aggregated from hourly data.'""")
            cur.execute("CREATE TEMPORARY TABLE FRESH_STAGE LIKE CITY_DAY")
            cur.executemany("INSERT INTO FRESH_STAGE VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",rows)
            cur.execute("""CREATE SECURE VIEW IF NOT EXISTS GOLD_CITY_DAY AS SELECT *,
                DAYTIME_STOCKOUTS / NULLIF(DAYTIME_HOURS,0) AS DAYTIME_STOCKOUT_RATE FROM CITY_DAY""")
            publish=True
            prior=None
            digest=None
            if batch is not None:
                cur.execute("""CREATE TABLE IF NOT EXISTS PUBLICATIONS (
                    REVISION NUMBER, CONTENT_HASH VARCHAR, CITY_DAYS NUMBER, LOADED_AT TIMESTAMP_LTZ)""")
                digest=hashlib.sha256(json.dumps(rows,default=str).encode()).hexdigest()
                prior=cur.execute("SELECT REVISION,CONTENT_HASH FROM PUBLICATIONS ORDER BY REVISION DESC LIMIT 1").fetchone()
                publish=publish_needed(prior,batch,digest)
                if cur.execute("SELECT COUNT(*) FROM FRESH_STAGE").fetchone()[0]!=len(rows):
                    raise ValueError("Incomplete staging load")
            select="""SELECT SPLIT,BUSINESS_DATE,CITY_ID,OBSERVED_HOURS,NORMALIZED_SALES,
                    STOCKOUT_HOURS,DAYTIME_HOURS,DAYTIME_STOCKOUTS FROM GOLD_CITY_DAY ORDER BY 2,3"""
            merge="""MERGE INTO CITY_DAY AS t USING FRESH_STAGE AS s
                    ON t.BUSINESS_DATE=s.BUSINESS_DATE AND t.CITY_ID=s.CITY_ID
                    WHEN MATCHED THEN UPDATE ALL BY NAME WHEN NOT MATCHED THEN INSERT ALL BY NAME"""
            if batch is not None and not prior:
                before=cur.execute(select).fetchall()
                if before:
                    raise ValueError("Existing mart has no publication ledger")
                cur.execute("BEGIN")
                try:
                    cur.execute(merge)
                    if cur.execute(select).fetchall()!=rows:
                        raise ValueError("Trial merge mismatch")
                finally:
                    cur.execute("ROLLBACK")
                if cur.execute(select).fetchall()!=before:
                    raise RuntimeError("Rollback check failed")
                print("Verified rollback before first v2 publication",flush=True)
            cur.execute("BEGIN")
            try:
                if publish:
                    cur.execute(merge)
                    if batch is not None:
                        # A store reassignment can remove a city-day from the complete snapshot.
                        if prior:
                            cur.execute("""DELETE FROM CITY_DAY WHERE NOT EXISTS
                                (SELECT 1 FROM FRESH_STAGE s WHERE s.BUSINESS_DATE=CITY_DAY.BUSINESS_DATE
                                 AND s.CITY_ID=CITY_DAY.CITY_ID)""")
                        cur.execute("INSERT INTO PUBLICATIONS VALUES (%s,%s,%s,CURRENT_TIMESTAMP())",(batch,digest,len(rows)))
                actual=cur.execute(select).fetchall()
                if rows!=actual:
                    raise ValueError("Warehouse differs from validated Delta export")
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise
            print("Snowflake reconciled",len(actual),"rows",flush=True)
            evidence="snowflake_verified" if batch is None else "snowflake_v2"
            Path(f"data/{evidence}.json").write_text(json.dumps({"rows":len(actual),"verified":True,
                "schema":schema,"batch":batch,"digest":digest}))


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--trial-account")
    parser.add_argument("--free-workspace")
    args=parser.parse_args()
    rows,batch=operations_rows(args.free_workspace.rstrip("/")) if args.free_workspace else (verified_rows(),None)
    if args.trial_account:
        load(args.trial_account,rows,batch)
