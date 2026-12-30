"""Integration test against a private, disposable Databricks schema."""
import argparse
import base64
import hashlib
import json
import re
from uuid import uuid4
from deploy_operations import notebook, STATE


PROBE = '''
require(sql("SELECT current_schema()").first()[0].startswith("freshretail_probe_"),"Invalid target")
seed=spark.table(origin+".bronze").drop("source_file","ingested_at").where("store_id=0 AND product_id=38")
require(seed.count()==97,"Expected one full series")
initial=seed.withColumn("business_date",F.to_date("dt")).withColumn("revision",F.lit(0).cast("long"))
replace(initial,"silver_daily")
replace(sql(features_sql("silver_daily")),"gold_features")
batch=0
log("SUCCESS")

def stage(df,label):
    global inbox
    inbox=base_dir+"/"+label
    scratch=base_dir+"/parts_"+label
    dbutils.fs.mkdirs(inbox)
    df.coalesce(1).write.parquet(scratch)
    src=next(item.path for item in dbutils.fs.ls(scratch) if item.name.endswith(".parquet"))
    require(dbutils.fs.cp(src,inbox+"/00000001.parquet"),"Copy failed")

def reset():
    global stats,run_id,started,batch,checksum
    stats={}
    run_id=uuid.uuid4().hex
    started=time.monotonic()
    batch=-1
    checksum=""

base_dir=inbox
first=seed.where("dt='2024-06-26'")
old_value=first.select("sale_amount").first()[0]
stage(first.withColumn("sale_amount",F.lit(-1.0)),"invalid")
reset()
try:
    process()
except ValueError as exc:
    require("Rejected batch" in str(exc),"Unexpected failure: "+str(exc))
    stats["error"]=str(exc)
    log("FAILED")
else:
    raise ValueError("Malformed input was accepted")
require(spark.table("quarantine").count()==1 and spark.table("alerts").count()==1,"Quarantine or alert failure")
require(spark.table("revisions").count()==0,"Rejected batch blocked correction")
change=first.withColumn("sale_amount",F.col("sale_amount")+1.0).withColumn(
    "hours_sale",F.expr("transform(hours_sale,(x,i)->IF(i=12,x+1D,x))"))
extra=seed.where("dt='2024-07-02'").withColumn("dt",F.lit("2024-07-03")).withColumn(
    "split",F.lit("live")).withColumn("city_id",F.lit(99).cast("long")).withColumn(
    "management_group_id",F.lit(999).cast("long"))
stage(change.unionByName(extra),"corrected")
accepted_inbox=inbox
# Simulate a downstream outage after the real Delta merge, before dimension writes.
save_table=replace
def fail_dimension_write(frame,table):
    if table=="dim_store":
        raise RuntimeError("Injected interruption")
    save_table(frame,table)

replace=fail_dimension_write
reset()
try:
    process()
except RuntimeError as exc:
    require(str(exc)=="Injected interruption","Unexpected runtime error")
    stats["error"]=str(exc)
    log("FAILED")
else:
    raise ValueError("Did not exercise the interruption")
finally:
    replace=save_table
require(spark.table("silver_daily").count()==98 and spark.table("gold_features").count()==97,
        "Expected partially written revision")
require(stats["new_keys"]==1 and stats["existing_keys"]==1,"Incorrect change counts")
require(spark.table("revisions").count()==1 and spark.table("alerts").count()==1,"Missing recovery state")
inbox=base_dir+"/invalid"
reset()
try:
    process()
except ValueError as exc:
    require("Changed in-flight revision" in str(exc),"Retry did not enforce the original digest")
    stats["error"]=str(exc)
    log("FAILED")
else:
    raise ValueError("Different revision accepted after partial write")
inbox=accepted_inbox
reset()
require(process()=="SUCCESS","Revision not committed")
require(stats["new_keys"]==0 and stats["existing_keys"]==2,"Retry inserted duplicate keys")
require(stats["daily_rows"]==98 and stats["dates"]==98,"Missing insert or calendar extension")
for dim in ["dim_store","dim_product"]:
    require(spark.table(dim).count()==2, "Missing SCD version")
lag=sql("SELECT sales_lag_7 FROM gold_features WHERE business_date=DATE '2024-07-03'").first()[0]
require(abs(float(lag)-old_value-1)<1e-6,"Late correction not propagated")
reference=sql(features_sql("silver_daily"))
cols=["store_id","product_id","business_date","sales_lag_7","prior_sales_avg_28","stockout_spike"]
require(not reference.select(*cols).exceptAll(spark.table("gold_features").select(*cols)).take(1),
        "Partial feature update differs from full rebuild")
log("SUCCESS")
reset()
require(process()=="NO_CHANGE","Replay modified data")
log("NO_CHANGE")
require(stats["daily_rows"]==98 and spark.table("alerts").count()==0,"Recovery failed")
dbutils.notebook.exit(json.dumps({"rows":98,"quality":"PASS","correction":"PASS",
    "interruption":"PASS","digest_guard":"PASS",
    "insert":"PASS","scd":"PASS","replay":"PASS","alert_recovery":"PASS"}))
'''


FULL_PROBE = '''
require(sql("SELECT current_schema()").first()[0].startswith("freshretail_probe_"),"Invalid target")
require(not spark.catalog.tableExists("silver_daily"),"Use a new schema")
save_table=replace
def stop_after_merge(frame,table):
    if table=="dim_store":
        raise RuntimeError("Injected interruption")
    save_table(frame,table)

replace=stop_after_merge
try:
    process()
except RuntimeError as exc:
    require(str(exc)=="Injected interruption","Unexpected runtime error")
    stats["error"]=str(exc)
    log("FAILED")
else:
    raise ValueError("Missing interruption")
finally:
    replace=save_table
partial_seconds=stats["elapsed_s"]
require(spark.table("silver_daily").count()==4850000,"Expected full Silver commit")
require(not spark.catalog.tableExists("gold_features") and spark.table("alerts").count()==1,
        "Unexpected publication or missing incident")
require(not sql("SELECT 1 FROM run_log WHERE status='SUCCESS'").take(1),"Invalid checkpoint")

stats={}
started=time.monotonic()
run_id=uuid.uuid4().hex
require(process()=="SUCCESS","Failed full retry")
require(stats["spikes"]==256308 and stats["forecast"]["scored"]==350000,"Score drift")
require(spark.table("silver_daily").select(*KEYS).distinct().count()==4850000,"Duplicate fact")
truth=spark.table(origin+".gold_city_day")
restored=spark.table("gold_city_day").select(*truth.columns)
require(not truth.exceptAll(restored).take(1) and not restored.exceptAll(truth).take(1),"Gold drift")
log("SUCCESS")
require(spark.table("alerts").count()==0,"Alert was not cleared")
recovered=stats.copy()
stats={}
started=time.monotonic()
run_id=uuid.uuid4().hex
require(process()=="NO_CHANGE" and stats["daily_rows"]==4850000,"Replay failure")
log("NO_CHANGE")
dbutils.notebook.exit(json.dumps(dict(partial_seconds=partial_seconds,recovered=recovered,
    replay_seconds=stats["elapsed_s"],interruption="PASS",keys="PASS",gold="PASS",alerts="PASS")))
'''


def run(host, full=False):
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.jobs import NotebookTask,SubmitTask
    from databricks.sdk.service.workspace import ImportFormat,Language
    if not re.fullmatch(r"https://[a-z0-9-]+\.cloud\.databricks\.com",host):
        raise ValueError("Free Edition origin required")
    w=WorkspaceClient(host=host,auth_type="external-browser")
    schema="freshretail_probe_"+uuid4().hex[:8]
    path=f"/Users/{w.current_user.me().user_name}/SupplyChainAI/{schema}"
    source=notebook()
    version=hashlib.sha256(source).hexdigest()[:12]
    template,marker,_=source.decode().partition("\ntry:\n    state=process()")
    if not marker or "freshretail_v2" not in template:
        raise ValueError("Review probe isolation before deployment")
    code=template.replace("freshretail_v2",schema).replace("freshretail_qa",schema)+(FULL_PROBE if full else PROBE)
    compile(code,"revision_probe","exec")
    w.workspace.import_(path,content=base64.b64encode(code.encode()).decode(),format=ImportFormat.SOURCE,
                        language=Language.PYTHON,overwrite=False)
    label="FreshRetail full recovery test" if full else "FreshRetail isolated correction test"
    job=w.jobs.submit(run_name=label,timeout_seconds=1000,
        tasks=[SubmitTask(task_key="probe",notebook_task=NotebookTask(notebook_path=path))])
    print(schema,job.run_id,flush=True)
    try:
        job.result()
    finally:
        task=w.jobs.get_run(job.run_id).tasks[0]
        output=w.jobs.get_run_output(task.run_id)
        if output.error:
            print(output.error[:600])
    result=json.loads(output.notebook_output.result)
    STATE.parent.mkdir(exist_ok=True)
    report="full_recovery.json" if full else "revision_probe.json"
    STATE.with_name(report).write_text(json.dumps(dict(host=host,version=version,run=job.run_id,**result)))
    print(result)


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--free-workspace",required=True)
    p.add_argument("--full",action="store_true")
    args=p.parse_args()
    run(args.free_workspace.rstrip("/"),args.full)
