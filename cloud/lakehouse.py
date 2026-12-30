"""Databricks Python task. Run from repo root with an immutable input file."""
import argparse
import time
from pyspark.sql import SparkSession, functions as F, Window
from delta.tables import DeltaTable

spark=SparkSession.builder.getOrCreate()
parser=argparse.ArgumentParser()
parser.add_argument("--source",required=True)
args=parser.parse_args()
start=time.perf_counter()
spark.sql("CREATE SCHEMA IF NOT EXISTS supply_ops")
spark.sql("USE SCHEMA supply_ops")
names="week agency channel route client product sold revenue returned credit demand".split()
keys=names[:6]
header="Semana Agencia_ID Canal_ID Ruta_SAK Cliente_ID Producto_ID Venta_uni_hoy Venta_hoy Dev_uni_proxima Dev_proxima Demanda_uni_equil".split()
raw=spark.read.option("header",True).option("mode","FAILFAST").csv(args.source)
if raw.columns!=header:
    raise ValueError("Review schema drift before processing")
raw=raw.select("*",F.col("_metadata.file_path").alias("source"),F.current_timestamp().alias("loaded"))
# Immutable files only. Single writer prevents concurrent file discovery races.
if spark.catalog.tableExists("bronze"):
    raw=raw.join(spark.table("bronze").select("source").distinct(),"source","left_anti")
raw.write.format("delta").mode("append").saveAsTable("bronze")
bronze=spark.table("bronze")
typed=bronze.select("*",*[F.expr(f"try_cast({h} as {'decimal(20,4)' if i in (7,9) else 'bigint'})").alias(n) for i,(h,n) in enumerate(zip(header,names))])
invalid=" OR ".join(f"{n} is null or {n}<0" for n in names)
valid=typed.filter(f"NOT ({invalid})")
# Rebuild from history so retries converge after any partial write.
rank=Window.partitionBy(*keys).orderBy("loaded","source",*names[6:])
tagged=valid.withColumn("rn",F.row_number().over(rank))
bad=typed.filter(invalid).withColumn("reason",F.lit("invalid")).unionByName(
    tagged.filter("rn>1").drop("rn").withColumn("reason",F.lit("key conflict")))
silver=tagged.filter("rn=1").select(*names,"source","loaded")
def publish(df,name):
    df.write.format("delta").mode("overwrite").saveAsTable(name)
publish(bad,"quarantine")
publish(silver,"silver")
fact=spark.table("silver")
n,ok,rejected=[spark.table(t).count() for t in ("bronze","silver","quarantine")]
assert n==ok+rejected and ok>0
publish(fact.groupBy("week","agency","route","product").agg(*[F.sum(k).alias(k) for k in ("sold","returned","demand")]),"gold")
publish(fact.select("agency","route").distinct(),"dim_route")
for k in ("product","agency","week"):
    publish(fact.select(k).distinct(),"dim_"+k)
profile=typed.agg(*[F.count(F.when(F.col(k).isNull(),1)).alias("missing_"+k) for k in names],
                   F.min("week").alias("first_week"),F.max("week").alias("last_week"),
                   F.approx_count_distinct("product").alias("products"))
publish(profile,"profile")
size=sum(spark.sql("DESCRIBE DETAIL "+t).first()["sizeInBytes"] for t in ("bronze","silver","quarantine","gold"))
spark.createDataFrame([(args.source,n,ok,rejected,size,time.perf_counter()-start)],
    "source string, input long, accepted long, rejected long, active_bytes long, seconds double").withColumn("finished",F.current_timestamp()).write.format("delta").mode("append").saveAsTable("runs")
