# Databricks notebook source
# MAGIC %md
# MAGIC # FreshRetailNet · weekly processing and quality review
# MAGIC Source: Dingdong-Inc, FreshRetailNet-50K, CC BY 4.0. Daily facts, derived histories and anomaly signals.

# COMMAND ----------
# INJECT_RETAIL_SQL
import hashlib
import json
import os
import re
import time
import uuid
from pyspark.sql import functions as F, Window

sql = spark.sql
sql("USE CATALOG workspace")
sql("CREATE SCHEMA IF NOT EXISTS freshretail_v2")
sql("USE SCHEMA freshretail_v2")
sql("CREATE VOLUME IF NOT EXISTS inbox")
sql("""CREATE TABLE IF NOT EXISTS run_log (
    run_id STRING, recorded_at TIMESTAMP, status STRING, batch_id BIGINT,
    source_hash STRING, elapsed_s DOUBLE, details STRING) USING DELTA""")
sql("""CREATE OR REPLACE VIEW quality_monitor AS
    SELECT run_id, recorded_at, status, batch_id, elapsed_s,
        get_json_object(details, '$.daily_rows') AS daily_rows,
        get_json_object(details, '$.rejected') AS rejected,
        get_json_object(details, '$.spikes') AS spikes,
        get_json_object(details, '$.error') AS failure,
        get_json_object(details, '$.max_date') AS last_business_date
    FROM run_log""")
sql("""CREATE OR REPLACE VIEW alerts AS
    WITH latest AS (
      SELECT *,row_number() OVER (ORDER BY recorded_at DESC) AS rn FROM quality_monitor
    ) SELECT * FROM latest WHERE rn=1 AND (status='FAILED'
       OR (status='RUNNING' AND recorded_at<current_timestamp()-INTERVAL 45 MINUTES)
       OR recorded_at<current_timestamp()-INTERVAL 8 DAYS)""")
run_id = uuid.uuid4().hex
started = time.monotonic()
stats = {}
batch = -1
checksum = ""
origin = "workspace.freshretail_v1"
inbox = "/Volumes/workspace/freshretail_v2/inbox"
sql("CREATE TABLE IF NOT EXISTS revisions (revision BIGINT, digest STRING) USING DELTA")


def log(status):
    stats["elapsed_s"] = round(time.monotonic()-started, 3)
    event = (run_id, status, batch, checksum, stats["elapsed_s"], json.dumps(stats))
    (spark.createDataFrame([event], "run_id string,status string,batch_id long,source_hash string,elapsed_s double,details string")
     .withColumn("recorded_at", F.current_timestamp()).write.mode("append").format("delta").saveAsTable("run_log"))
    print(status, batch, stats)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def replace(frame, table):
    frame.write.format("delta").mode("overwrite").saveAsTable(table)


def qa():
    # Tiny isolated Delta test. No fabricated records enter freshretail_v2 facts.
    sql("CREATE SCHEMA IF NOT EXISTS freshretail_qa")
    table = "workspace.freshretail_qa.merge_probe"
    replace(sql("""SELECT * FROM VALUES
        (1,1,DATE '2025-01-01',10,0),(1,1,DATE '2025-01-03',10,0)
        AS t(store_id,product_id,business_date,city_id,revision)"""), table)
    sql("""CREATE OR REPLACE TEMP VIEW qa_batch AS SELECT * FROM VALUES
        (1,1,DATE '2025-01-02',20,1),(1,1,DATE '2025-01-03',20,1)
        AS t(store_id,product_id,business_date,city_id,revision)""")
    for _ in range(2):
        sql(merge_sql(table,"qa_batch"))
    rows=sql(f"SELECT city_id FROM {table} ORDER BY business_date").collect()
    require([r[0] for r in rows]==[10,20,20],"Insert, update or replay failure")
    history=sql(history_sql(table,"store_id",["city_id"])).orderBy("valid_from").collect()
    require(len(history)==2 and history[0].valid_to==history[1].valid_from
            and history[1].is_current and not history[0].is_current,"SCD test failed")
    stats["qa"]="insert, correction, replay and SCD2 passed"


def benchmark():
    # Same source release, output grain and metric checks on both paths.
    reference = f"""SELECT split,business_date,city_id,count(*) AS observed_hours,
        sum(normalized_sales) AS normalized_sales,sum(is_stockout) AS stockout_hours,
        count_if(hour_of_day BETWEEN 6 AND 21) AS daytime_hours,
        sum(IF(hour_of_day BETWEEN 6 AND 21,is_stockout,0)) AS daytime_stockouts
        FROM {origin}.silver_hourly GROUP BY split,business_date,city_id"""
    results=[]
    for label, statement in [("hourly",reference),("daily",city_sql(origin+".silver_daily"))]:
        before=time.monotonic()
        data=sql(statement).collect()
        stats[label+"_seconds"]=round(time.monotonic()-before,3)
        results.append(sorted(tuple(r) for r in data))
    require(len(results[0])==1746 and results[0]==results[1],"Rollup comparison failed")
    stats["matched_groups"]=len(results[0])


def process():
    global batch, checksum
    committed = {r.batch_id:r.source_hash for r in sql(
        "SELECT DISTINCT batch_id,source_hash FROM run_log WHERE status='SUCCESS'").collect()}
    batch=max(committed,default=-1)+1
    files={int(n[:8]):n for n in os.listdir(inbox) if re.fullmatch(r"[0-9]{8}\.parquet",n)}
    require(0 not in files, "Batch zero is reserved for the original release")
    if batch and batch not in files:
        require(not any(i>batch for i in files),"Missing earlier revision in inbox")
        require(not sql(f"SELECT 1 FROM revisions WHERE revision={batch}").take(1),"Missing in-flight file")
        batch-=1
        log("RUNNING")
        checks()
        return "NO_CHANGE"
    source = spark.table(origin+".bronze").drop("source_file","ingested_at")
    if batch:
        path=inbox+"/"+files[batch]
        with open(path,"rb") as f:
            checksum=hashlib.file_digest(f,"sha256").hexdigest()
        frame=spark.read.parquet(path)
        require(dict(frame.dtypes)==dict(source.dtypes),"Schema drift in revision")
        source=frame.select(*source.columns)
    else:
        checksum="FreshRetailNet-50K-v1"
    log("RUNNING")
    candidate=source.withColumn("business_date",F.expr("try_cast(dt as date)")).withColumn(
        "revision",F.lit(batch).cast("long"))
    if batch:
        # Once staged, retries must use the identical revision payload.
        recorded=sql(f"SELECT digest FROM revisions WHERE revision={batch}").collect()
        if recorded:
            require(recorded[0][0]==checksum,"Changed in-flight revision")
    checked=candidate.withColumn("reason",F.expr(QUALITY_RULE)).withColumn(
        "duplicates",F.count("*").over(Window.partitionBy(*KEYS)))
    bad=checked.where("reason IS NOT NULL OR duplicates>1").withColumn(
        "reason",F.coalesce("reason",F.lit("duplicate_key")))
    stats["rejected"]=bad.count()
    if stats["rejected"]:
        bad.withColumn("run_id",F.lit(run_id)).write.format("delta").mode("append").saveAsTable("quarantine")
        raise ValueError("Rejected batch; inspect quarantine by run_id")
    require(candidate.take(1),"Empty input")
    candidate.createOrReplaceTempView("incoming")
    if not spark.catalog.tableExists("silver_daily"):
        require(batch==0,"Missing silver baseline")
        replace(candidate.limit(0),"silver_daily")
    if batch:
        # Delta may store columns in a different physical order from the new file.
        retained = spark.table("silver_daily").join(candidate.select(*KEYS),list(KEYS),"left_anti")
        retained.unionByName(candidate).createOrReplaceTempView("proposed")
    else:
        sql("CREATE OR REPLACE TEMP VIEW proposed AS SELECT * FROM incoming")
    for key,attrs in HIERARCHIES.items():
        cols=", ".join(attrs)
        require(not sql(f"""SELECT 1 FROM proposed GROUP BY {key},business_date
            HAVING count(distinct struct({cols})) > 1 LIMIT 1""").take(1), "Conflicting dimension "+key)
    if batch:
        stats["input_rows"]=candidate.count()
        stats["new_keys"]=sql("""SELECT count(*) FROM incoming i LEFT ANTI JOIN silver_daily s
            USING(store_id,product_id,business_date)""").first()[0]
        stats["existing_keys"]=stats["input_rows"]-stats["new_keys"]
        if not recorded:
            # Lock only accepted files so invalid input can be corrected under the same sequence.
            sql(f"INSERT INTO revisions VALUES ({batch},'{checksum}')")
    sql(merge_sql("silver_daily","incoming"))
    sql("""CREATE OR REPLACE VIEW silver_hourly AS
        SELECT split, city_id, store_id, product_id, business_date, hour_of_day,
            cast(pair.hours_sale AS DECIMAL(14,6)) AS normalized_sales,
            pair.hours_stock_status AS is_stockout
        FROM silver_daily LATERAL VIEW posexplode(arrays_zip(hours_sale,hours_stock_status)) x
            AS hour_of_day,pair""")
    for key,attrs in HIERARCHIES.items():
        dim="dim_"+key[:-3]
        replace(sql(history_sql("silver_daily",key,attrs)),dim)
    replace(sql("""WITH bounds AS (SELECT min(business_date) lo, max(business_date) hi FROM silver_daily),
        calendar AS (SELECT explode(sequence(lo,hi,INTERVAL 1 DAY)) AS d FROM bounds)
        SELECT int(date_format(d,'yyyyMMdd')) AS date_key, d AS business_date,
            year(d) AS calendar_year, quarter(d) AS calendar_quarter, month(d) AS calendar_month,
            weekofyear(d) AS iso_week, weekday(d)+1 AS iso_weekday, weekday(d)>=5 AS weekend,
            date_sub(d,weekday(d)) AS week_start FROM calendar"""),"dim_date")
    if batch:
        sql("""CREATE OR REPLACE TEMP VIEW touched AS SELECT store_id, product_id,
            min(business_date) AS lo, max(business_date) AS hi FROM incoming GROUP BY store_id,product_id""")
        sql("""CREATE OR REPLACE TEMP VIEW feature_input AS SELECT s.* FROM silver_daily s JOIN touched t
            USING(store_id,product_id) WHERE s.business_date BETWEEN date_sub(t.lo,28) AND date_add(t.hi,28)""")
        sql(features_sql("feature_input")).createOrReplaceTempView("feature_window")
        sql("""CREATE OR REPLACE TEMP VIEW changed_features AS SELECT w.* FROM feature_window w JOIN touched t
            USING(store_id,product_id) WHERE w.business_date BETWEEN t.lo AND date_add(t.hi,28)""")
        sql("""MERGE INTO gold_features t USING changed_features s ON
            t.store_id=s.store_id AND t.product_id=s.product_id AND t.business_date=s.business_date
            WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    else:
        replace(sql(features_sql("silver_daily")),"gold_features")
    sql("""CREATE OR REPLACE VIEW stockout_alerts AS SELECT * FROM gold_features WHERE stockout_spike""")
    sql("""CREATE OR REPLACE VIEW forecast_scorecard AS SELECT split,
        count(sales_lag_7) AS scored, avg(seasonal_abs_error) AS seasonal_mae,
        sum(seasonal_abs_error)/nullif(sum(IF(sales_lag_7 IS NOT NULL,observed_sales,0)),0) AS seasonal_wape,
        avg(IF(samples_7=7,abs(observed_sales-prior_sales_avg_7),NULL)) AS rolling_mae
        FROM gold_features GROUP BY split""")
    replace(sql(city_sql("silver_daily")),"candidate_city_day")
    checks("candidate_city_day")
    if batch==0:
        qa()
        benchmark()
    replace(spark.table("candidate_city_day"),"gold_city_day")
    return "SUCCESS"


def checks(mart="gold_city_day"):
    daily=sql("""SELECT count(*) AS n, max(business_date) AS latest,
        sum(cast(sale_amount AS DECIMAL(14,6))) AS sales, sum(stock_hour6_22_cnt) AS oos
        FROM silver_daily""").first()
    totals=sql(f"SELECT sum(observed_hours),sum(normalized_sales),sum(daytime_stockouts) FROM {mart}").first()
    features=sql("""SELECT count(*),sum(observed_sales),sum(out_hours),count_if(stockout_spike),
        count_if(samples_7>7 OR samples_28>28) FROM gold_features""").first()
    stats.update(daily_rows=daily.n, max_date=str(daily.latest),spikes=features[3],
                 daytime_stockouts=daily.oos,observed_hours=totals[0])
    require((daily.n,daily.sales,daily.oos)==tuple(features[:3]) and not features[4],"Feature reconciliation")
    require((daily.n*24,daily.sales,daily.oos)==tuple(totals),"City reconciliation")
    if batch==0:
        require((daily.n,daily.oos)==(4850000,15325567),"Baseline drift")
    for dim,key in [("dim_store","store_id"),("dim_product","product_id")]:
        require(not sql(f"""SELECT 1 FROM {dim} GROUP BY {key} HAVING count_if(is_current)<>1 OR
            count_if(valid_to<=valid_from)>0 LIMIT 1""").take(1),"Invalid "+dim)
    stats["dates"]=spark.table("dim_date").count()
    require(not sql("""SELECT 1 FROM silver_daily f LEFT ANTI JOIN dim_date d
        ON f.business_date=d.business_date LIMIT 1""").take(1),"Missing calendar date")
    for dim,key in [("dim_store","store_id"),("dim_product","product_id")]:
        require(not sql(f"""SELECT 1 FROM silver_daily f LEFT ANTI JOIN {dim} d
            ON f.{key}=d.{key} AND f.business_date >= d.valid_from
            AND (d.valid_to IS NULL OR f.business_date < d.valid_to) LIMIT 1""").take(1),
            "Missing as-of version in "+dim)
    stats["forecast"]=sql("SELECT * FROM forecast_scorecard WHERE split='eval'").first().asDict()
    stats["forecast"]={k:float(v) if k.endswith(("mae","wape")) and v is not None else v
                       for k,v in stats["forecast"].items()}


try:
    state=process()
    log(state)
except Exception as exc:
    stats["error"]=str(exc)[:500]
    log("FAILED")
    raise
dbutils.notebook.exit(json.dumps(dict(status=state,batch=batch,run_id=run_id,**stats)))
