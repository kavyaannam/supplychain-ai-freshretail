"""Launch and inspect a native Databricks Genie benchmark. No user prompts or credentials in reports."""
import argparse
from collections import Counter
import json
from pathlib import Path
import time

from cloud.retail_agent import REPORT, connect, definition
from genie_contract import CASES


def run(host,resume):
    client,warehouse=connect(host)
    saved=json.loads(REPORT.read_text())
    if saved["host"]!=host or saved["warehouse"]!=warehouse:
        raise ValueError("Check benchmark workspace")
    api=client.genie
    uid=saved["space"]
    path=Path("data/genie_native_eval.json")
    remote=api.get_space(uid,include_serialized_space=True)
    questions=json.loads(remote.serialized_space)["benchmarks"]["questions"]
    def content(items):
        return {q["id"]:("".join(q["question"]),q["answer"][0]["format"],
                         "".join(q["answer"][0]["content"]).strip()) for q in items}
    if content(questions)!=content(definition()["benchmarks"]["questions"]):
        raise ValueError("Review benchmark question or ground-truth SQL changes")
    if resume:
        report=json.loads(path.read_text())
        if report["space"]!=uid:
            raise ValueError("Wrong space")
    else:
        result=api.genie_create_eval_run(uid)
        report=dict(space=uid,run=result.eval_run_id,checks=[])
        path.write_text(json.dumps(report))
    rid=report["run"]
    print("Native evaluation",rid,flush=True)
    for _ in range(90):
        result=api.genie_get_eval_run(uid,rid)
        state=result.eval_run_status.value
        report.update(status=state,attempts=result.num_questions,complete=result.num_done,
                      correct=result.num_correct,needs_review=result.num_needs_review)
        path.write_text(json.dumps(report,indent=2))
        if state not in ("RUNNING","NOT_STARTED"):
            break
        time.sleep(10)
    print(state,result.num_done,result.num_correct,result.num_needs_review,flush=True)
    if state!="DONE":
        raise RuntimeError("Evaluation incomplete. Inspect the run before retrying.")
    token=None
    rows=[]
    while True:
        page=api.genie_list_eval_results(uid,rid,page_token=token)
        for item in page.eval_results or []:
            detail=api.genie_get_eval_result_details(uid,rid,item.result_id)
            def states(parts):
                return [part.sql_execution_result.status.state.value for part in parts or []
                        if part.sql_execution_result and part.sql_execution_result.status]
            rows.append(dict(id=int(item.benchmark_question_id[1:],16),
                             assessment=detail.assessment.value if detail.assessment else "UNRATED",
                             actual=states(detail.actual_response),reference=states(detail.expected_response)))
        token=page.next_page_token
        if not token:
            break
    report["checks"]=sorted(rows,key=lambda r:r["id"])
    report["assessments"]=dict(Counter(r["assessment"] for r in rows))
    report["sql_success"]=sum(r["actual"]==["SUCCEEDED"] for r in rows)
    report["reference_success"]=sum(r["reference"]==["SUCCEEDED"] for r in rows)
    path.write_text(json.dumps(report,indent=2))
    print(report["assessments"],report["sql_success"],report["reference_success"])
    if [r["id"] for r in report["checks"]]!=list(range(1,len(CASES)+1)):
        raise ValueError("Incomplete evaluation evidence")


if __name__=="__main__":
    cli=argparse.ArgumentParser()
    cli.add_argument("--free-workspace",required=True)
    cli.add_argument("--resume",action="store_true")
    args=cli.parse_args()
    run(args.free_workspace.rstrip("/"),args.resume)
