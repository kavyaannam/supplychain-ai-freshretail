# Databricks notebook source
# MAGIC %md
# MAGIC # SupplyChain AI · serverless Delta validation
# MAGIC Extract six synthetic observations from a private Unity Catalog volume.

# COMMAND ----------
import json
import time
from pyspark.sql import functions as F, Window

started = time.monotonic()
schema = "supplychain_etl_v2"
spark.sql("USE CATALOG workspace")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
spark.sql(f"USE SCHEMA {schema}")
keys = ["week", "agency", "channel", "route", "client", "product"]
measures = ["sold", "revenue", "returned", "credit", "demand"]
fields = keys + measures
fixture = [
    "3,1,1,101,11,21,100,200,5,10,95",
    "3,1,1,102,12,22,120,240,2,4,118",
    "4,1,1,101,11,21,160,320,20,40,140",
    "4,1,1,102,12,22,90,180,1,2,89",
    "4,1,1,102,12,22,90,180,1,2,89",
    "4,1,1,102,12,23,-1,0,0,0,0",
]
input_path = "/Volumes/workspace/supplychain_fixture_v1/landing/demo-v1.csv"
raw = spark.read.option("header", True).option("mode","FAILFAST").schema(
    "line long, raw string").csv(input_path)
expected = spark.createDataFrame(list(enumerate(fixture, start=2)), "line long, raw string")
assert raw.count() == len(fixture) and not raw.exceptAll(expected).take(1), "Invalid extract"
raw.withColumn("source", F.lit("synthetic/demo-v1.csv")).withColumn(
    "loaded", F.current_timestamp()).createOrReplaceTempView("fixture_input")

# COMMAND ----------
spark.sql("""CREATE TABLE IF NOT EXISTS bronze (
    line BIGINT, raw STRING, source STRING, loaded TIMESTAMP
) USING DELTA TBLPROPERTIES ('comment'='SupplyChain AI synthetic fixture')""")
merge = """MERGE INTO bronze AS old USING fixture_input AS incoming
ON old.source=incoming.source AND old.line=incoming.line
WHEN NOT MATCHED THEN INSERT *"""
spark.sql(merge)
first = spark.table("bronze").count()
spark.sql(merge)
bronze = spark.table("bronze")
assert first == bronze.count() == len(fixture), "Unexpected rows after replay"
assert not bronze.select("line","raw").exceptAll(raw).take(1), "Fixture drift"

# COMMAND ----------
typed = bronze.select("*", *[
    F.expr(f"try_cast(get(split(raw, ','), {i}) as "
           f"{'decimal(20,4)' if field in ('revenue','credit') else 'bigint'})").alias(field)
    for i, field in enumerate(fields)
])
invalid = F.expr(" OR ".join(f"{x} IS NULL OR {x}<0" for x in fields))
valid = typed.where(~invalid)
ranked = valid.withColumn("rn", F.row_number().over(Window.partitionBy(*keys).orderBy("line")))
failed = typed.where(invalid).withColumn("reason", F.lit("invalid measure or identifier"))
duplicates = ranked.where("rn>1").drop("rn").withColumn("reason", F.lit("duplicate grain"))

def publish(df, name):
    df.write.format("delta").mode("overwrite").saveAsTable(name)

publish(failed.unionByName(duplicates), "quarantine")
publish(ranked.where("rn=1").drop("rn","raw"), "silver")
silver = spark.table("silver")
metrics = ["sold", "returned", "demand"]
publish(silver.groupBy("week","agency","route","product").agg(
    *[F.sum(x).alias(x) for x in metrics]), "gold")
publish(silver.select("agency","route").distinct(), "dim_route")
publish(silver.select("product").distinct(), "dim_product")

# COMMAND ----------
def totals(table):
    return tuple(spark.table(table).agg(*[F.sum(x) for x in metrics]).first())

counts = {name: spark.table(name).count() for name in ["bronze","silver","quarantine","gold"]}
assert counts == {"bronze":6, "silver":4, "quarantine":2, "gold":4}, counts
assert totals("silver") == totals("gold") == (470,28,442)
gold_rows = [list(row) for row in spark.table("gold").select(
    "week","agency","route","product","sold","returned","demand").orderBy("week","product").collect()]
result = dict(source=input_path, counts=counts, replay=True, gold_rows=gold_rows,
              seconds=round(time.monotonic()-started,3), totals=totals("gold"))
spark.createDataFrame([(json.dumps(result),)], "report string").withColumn(
    "finished", F.current_timestamp()).write.format("delta").mode("append").saveAsTable("runs")
print(json.dumps(result))
dbutils.notebook.exit(json.dumps(result))
