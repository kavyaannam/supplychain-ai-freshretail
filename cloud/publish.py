# Databricks notebook source
# Requires installed Spark Snowflake connector, Python connector and authorized secrets.
import snowflake.connector
from pyspark.sql import functions as F

def secret(k):
    return dbutils.secrets.get(scope="supply-dev",key=k)

account=secret("account")
user=secret("user")
password=secret("password")
warehouse=secret("warehouse")
gold=spark.table("supply_ops.gold")
expected=tuple(gold.agg(F.count("*"),F.sum("sold"),F.sum("returned"),F.sum("demand")).first())
if not expected[0]:
    raise ValueError("Empty gold")
with snowflake.connector.connect(account=account,user=user,password=password,warehouse=warehouse,
        database="SUPPLY_DEV",schema="MART",role="SUPPLY_LOADER_DEV") as conn:
    cur=conn.cursor()
    cur.execute("TRUNCATE TABLE INCOMING")
    gold.write.format("snowflake").options(sfURL=account+".snowflakecomputing.com",sfUser=user,
        sfPassword=password,sfWarehouse=warehouse,sfDatabase="SUPPLY_DEV",sfSchema="MART",
        sfRole="SUPPLY_LOADER_DEV",dbtable="INCOMING").mode("append").save()
    if cur.execute("SELECT COUNT(*), SUM(SOLD), SUM(RETURNED), SUM(DEMAND) FROM INCOMING").fetchone()!=expected:
        raise ValueError("Staging totals differ")
    cur.execute("BEGIN")
    try:
        cur.execute("DELETE FROM WEEKLY")
        cur.execute("INSERT INTO WEEKLY SELECT * FROM INCOMING")
        cur.execute("COMMIT")
    except Exception:
        cur.execute("ROLLBACK")
        raise
