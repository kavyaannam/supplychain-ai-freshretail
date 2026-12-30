"""Measure execution, agreement and latency separately. Never score mock runs as cloud answers."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import statistics
import time

from genie_contract import CASES
from genie_service import (Live, Mock, check_pipeline, check_quality, evidence_equal, permitted_result)


def summarize(results):
    ms=sorted(r["response_ms"] for r in results if "response_ms" in r)
    return dict(attempts=len(results),correct=sum(r["correct"] for r in results),
                sql_success=sum(r["sql_success"] for r in results),
                reference_success=sum(r["reference_success"] for r in results),
                errors=sum("error" in r for r in results),responses=len(ms),
                median_ms=statistics.median(ms) if ms else None,
                p95_ms=ms[math.ceil(.95*len(ms))-1] if ms else None)


def measure(backend,i):
    case=CASES[i]
    record=dict(id=i+1,correct=False,sql_success=False,reference_success=False)
    try:
        expected=backend.sql(case.sql)
        record["reference_success"]=True
        started=time.monotonic()
        _,statement,rows=backend.generate(case.question,case,None)
        record.update(response_ms=round((time.monotonic()-started)*1000,1),sql_success=True)
        record["source_ok"]=permitted_result(statement,case.source)
        record["correct"]=record["source_ok"] and evidence_equal(rows,expected)
        if not record["correct"]:
            record["review"]="source" if not record["source_ok"] else "values_or_order"
    except Exception as exc:
        record["error"]=type(exc).__name__
    return record


def evaluate(backend,output,resume=False):
    digest=hashlib.sha256(repr(CASES).encode()).hexdigest()
    status=backend.status()
    check_pipeline(status)
    check_quality(status)
    report=dict(mode=backend.mode,benchmark=digest,event=status[-1],results=[])
    if resume and output.exists():
        previous=json.loads(output.read_text())
        if any(previous[k]!=report[k] for k in ("mode","benchmark","event")):
            raise ValueError("Use a new report for a different run")
        report=previous
    for i in range(len(report["results"]),len(CASES)):
        start=time.monotonic()
        row=measure(backend,i)
        report["results"].append(row)
        report["metrics"]=summarize(report["results"])
        output.write_text(json.dumps(report,indent=2))
        print(i+1,row.get("error",row["correct"]),row.get("response_ms"),flush=True)
        if backend.mode=="live":
            if row.get("error") in ("TooManyRequests","PermissionDenied","Unauthenticated","ResourceExhausted"):
                raise RuntimeError("Review access or quota before continuing")
            if (i+1)%8==0 and backend.status()!=status:
                raise RuntimeError("Pipeline changed during evaluation")
            if i+1<len(CASES):
                time.sleep(max(0,12.5-(time.monotonic()-start)))
    print(report["metrics"])
    return report


if __name__=="__main__":
    cli=argparse.ArgumentParser()
    cli.add_argument("--free-workspace")
    cli.add_argument("--resume",action="store_true")
    args=cli.parse_args()
    backend=Mock()
    if args.free_workspace:
        from cloud.retail_agent import connect, REPORT
        host=args.free_workspace.rstrip("/")
        config=json.loads(REPORT.read_text())
        client,warehouse=connect(host)
        if config["host"]!=host or config["warehouse"]!=warehouse:
            raise ValueError("Review workspace")
        backend=Live(client,config["space"],warehouse)
    dest=Path(f"data/genie_{backend.mode}_eval.json")
    dest.parent.mkdir(exist_ok=True)
    evaluate(backend,dest,args.resume)
