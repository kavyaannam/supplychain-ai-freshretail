"""Prepare a FreshRetailNet revision locally. Upload only to the configured project inbox."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import tempfile


INBOX="/Volumes/workspace/freshretail_v2/inbox"


def prepare(source, target, baseline):
    import duckdb
    if not source.is_file() or source.suffix.lower()!=".parquet" or target.exists():
        raise ValueError("Supply one Parquet file and a new output path")
    with duckdb.connect(config={"threads":"2","memory_limit":"768MB"}) as db:
        ref=db.read_parquet(str(baseline),hive_partitioning=False)
        raw=db.read_parquet(str(source),hive_partitioning=False)
        if dict(zip(ref.columns,ref.types))!=dict(zip(raw.columns,raw.types)):
            raise ValueError("Expected the original source columns and types without split")
        raw.create_view("incoming")
        db.execute("""CREATE VIEW dated AS SELECT *,try_cast(dt AS DATE) AS d FROM incoming""")
        n,keys,bad=db.execute("""SELECT count(*),count(distinct (store_id,product_id,d)),
            count_if(store_id IS NULL OR product_id IS NULL OR d IS NULL OR d<DATE '2024-03-28'
                OR sale_amount IS NULL OR NOT isfinite(sale_amount) OR sale_amount<0
                OR coalesce(len(hours_sale),0)<>24 OR coalesce(len(hours_stock_status),0)<>24
                OR abs(list_sum(hours_sale)-sale_amount)>0.000001)
            FROM dated""").fetchall()[0]
        if n==0 or n!=keys or bad:
            raise ValueError("Review dates, keys, sales, arrays or duplicate records")
        db.sql("""SELECT * EXCLUDE(d), CASE WHEN d<=DATE '2024-06-25' THEN 'train'
                  WHEN d<=DATE '2024-07-02' THEN 'eval' ELSE 'live' END AS split FROM dated""").write_parquet(str(target))
    return n


def upload(host, revision, path, digest):
    from databricks.sdk import WorkspaceClient
    state=json.loads(Path("data/operations_job.json").read_text())
    if host!=state["host"] or not re.fullmatch(r"https://[a-z0-9-]+\.cloud\.databricks\.com",host):
        raise ValueError("Use the configured Free Edition workspace")
    w=WorkspaceClient(host=host,auth_type="external-browser")
    if list(w.jobs.list_runs(job_id=state["id"],active_only=True)):
        raise RuntimeError("Wait until ETL completes")
    wh=list(w.warehouses.list())
    if len(wh)!=1 or wh[0].cluster_size!="2X-Small":
        raise ValueError("Review warehouse")
    latest=w.statement_execution.execute_statement(warehouse_id=wh[0].id,wait_timeout="50s",
        statement="""SELECT max(batch_id)+1 FROM workspace.freshretail_v2.run_log WHERE status='SUCCESS'""")
    if not latest.result or latest.result.data_array!=[[str(revision)]]:
        raise ValueError("Check next uncommitted revision")
    remote=f"{INBOX}/{revision:08d}.parquet"
    with path.open("rb") as src:
        w.files.upload(remote,src,overwrite=False)
    with w.files.download(remote).contents as src:
        check=hashlib.sha256()
        for block in iter(lambda:src.read(1024*1024),b""):
            check.update(block)
    if check.hexdigest()!=digest:
        raise RuntimeError("Upload mismatch. Pause ETL and inspect the staged file")
    print("Verified staged revision",revision)


if __name__=="__main__":
    cli=argparse.ArgumentParser()
    cli.add_argument("input",type=Path)
    cli.add_argument("--revision",type=int,required=True)
    cli.add_argument("--free-workspace",help="Omit for a local dry run")
    args=cli.parse_args()
    if not 1<=args.revision<=99999999:
        cli.error("Expected a positive eight-digit revision number or shorter")
    with tempfile.TemporaryDirectory(dir="data") as tmp:
        path=Path(tmp)/"batch.parquet"
        rows=prepare(args.input,path,Path("data/candidates/eval.parquet"))
        with path.open("rb") as f:
            digest=hashlib.file_digest(f,"sha256").hexdigest()
        print("Local checks passed for",rows,"rows")
        if args.free_workspace:
            upload(args.free_workspace.rstrip("/"),args.revision,path,digest)
