# Databricks notebook source
# MAGIC %md
# MAGIC # FreshRetailNet-50K · demand and availability
# MAGIC Dingdong-Inc, Wang et al. (2025), [source](https://huggingface.co/datasets/Dingdong-Inc/FreshRetailNet-50K), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
# MAGIC Derived hourly observations and aggregates. Sales are normalized, not revenue or latent demand.

# COMMAND ----------
import json
import time
from pyspark.sql import functions as F

start = time.monotonic()
spark.sql("USE CATALOG workspace")
spark.sql("USE SCHEMA freshretail_v1")
base = "/Volumes/workspace/freshretail_v1/landing/"
columns = """city_id store_id management_group_id first_category_id second_category_id
third_category_id product_id dt sale_amount hours_sale stock_hour6_22_cnt hours_stock_status
discount holiday_flag activity_flag precpt avg_temperature avg_humidity avg_wind_level""".split()

def publish(df, name):
    df.write.format("delta").mode("overwrite").saveAsTable(name)

for partition in ["train","eval"]:
    file = base + partition + ".parquet"
    if spark.catalog.tableExists("bronze") and spark.table("bronze").where(F.col("source_file")==file).take(1):
        continue
    source = spark.read.parquet(file)
    if source.columns != columns:
        raise ValueError("Review schema drift")
    (source.withColumn("source_file",F.lit(file)).withColumn("split",F.lit(partition))
     .withColumn("ingested_at",F.current_timestamp()).write.format("delta").mode("append").saveAsTable("bronze"))

# COMMAND ----------
bronze = spark.table("bronze")
source_counts = {row.split:row["count"] for row in bronze.groupBy("split").count().collect()}
assert source_counts == {"train":4500000,"eval":350000},source_counts
checked = bronze.withColumn("business_date",F.expr("try_cast(dt as date)")).withColumn("reason",F.expr("""
CASE WHEN store_id IS NULL OR product_id IS NULL OR city_id IS NULL OR business_date IS NULL THEN 'key'
WHEN hours_sale IS NULL OR hours_stock_status IS NULL OR size(hours_sale)<>24 OR size(hours_stock_status)<>24 THEN 'array_length'
WHEN exists(hours_sale,x -> x IS NULL OR isnan(x) OR x<0) OR sale_amount IS NULL OR isnan(sale_amount) OR sale_amount<0 THEN 'sales'
WHEN exists(hours_stock_status,x -> x IS NULL OR x NOT IN (0,1)) THEN 'status'
WHEN stock_hour6_22_cnt IS NULL OR aggregate(slice(hours_stock_status,7,16),0L,(a,x)->a+x)<>stock_hour6_22_cnt THEN 'daytime_count'
END"""))
publish(checked.where("reason IS NOT NULL"),"quarantine")
bad = spark.table("quarantine").count()
assert bad == 0, f"Review {bad} quarantined rows before publication"
valid = checked.drop("reason")
key = ["store_id","product_id","business_date"]
assert not valid.groupBy(*key).count().where("count>1").take(1), "Duplicate source key"
publish(valid,"silver_daily")

# COMMAND ----------
daily = spark.table("silver_daily")
hourly = daily.select("split","city_id",*key,
    F.posexplode(F.arrays_zip("hours_sale","hours_stock_status")).alias("hour_of_day","pair"))
publish(hourly.select("split","city_id",*key,F.col("hour_of_day").cast("tinyint").alias("hour_of_day"),
    F.col("pair.hours_sale").cast("decimal(14,6)").alias("normalized_sales"),
    F.col("pair.hours_stock_status").cast("tinyint").alias("is_stockout")),"silver_hourly")
hours = spark.table("silver_hourly")
business = F.col("hour_of_day").between(6,21)
gold = hours.groupBy("split","city_id","business_date").agg(
    F.count("*").alias("observed_hours"),
    F.sum("normalized_sales").alias("normalized_sales"),
    F.sum("is_stockout").alias("stockout_hours"),
    F.sum(F.when(business,1).otherwise(0)).alias("daytime_hours"),
    F.sum(F.when(business,F.col("is_stockout")).otherwise(0)).alias("daytime_stockouts"))
publish(gold,"city_day_candidate")
candidate = spark.table("city_day_candidate")
metrics = ["observed_hours","normalized_sales","stockout_hours","daytime_hours","daytime_stockouts"]
def rollup(df):
    return [F.sum(x).alias(x) for x in metrics]
totals = candidate.agg(*rollup(candidate)).first()
assert tuple(map(str,totals)) == ("116400000","4911229.310000","28789469","77600000","15325567"),str(totals)
publish(candidate,"gold_city_day")
publish(daily.select("store_id","city_id").distinct(),"dim_store")
publish(daily.select("product_id","management_group_id","first_category_id","second_category_id","third_category_id").distinct(),"dim_product")
publish(daily.select("split","business_date","city_id","store_id","product_id","discount",
    "sale_amount","stock_hour6_22_cnt","holiday_flag","activity_flag"),"gold_store_product_day")

# COMMAND ----------
final = spark.table("gold_city_day")
rows = [[str(v) for v in r] for r in final.orderBy("business_date","city_id").select(
    "split","business_date","city_id",*metrics).collect()]
result = dict(source=source_counts, quarantine=bad, totals=list(map(str,totals)), city_days=len(rows),
              seconds=round(time.monotonic()-start,3))
spark.createDataFrame([(json.dumps(result),)],"report string").withColumn("finished",F.current_timestamp()).write.format("delta").mode("append").saveAsTable("run_audit")
print(json.dumps(result))
dbutils.notebook.exit(json.dumps(dict(result,rows=rows)))
