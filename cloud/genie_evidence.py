"""Write a sanitized review artifact using only completed native and application checks."""
import json
from pathlib import Path
from statistics import median
from genie_contract import CASES


def summarize(native, smoke):
    checks=native["checks"]
    ids=list(range(1,len(CASES)+1))
    if native["status"]!="DONE" or [c["id"] for c in checks]!=ids or len(smoke)!=4:
        raise ValueError("Missing native results or application turns")
    latencies=[r["seconds"] for r in smoke]
    return {
        "scope":"Private workspace, FreshRetailNet historical release",
        "native":{
            "questions":len(checks),"correct":native["correct"],"needs_review":native["needs_review"],
            "generated_sql_succeeded":[c["id"] for c in checks if c["actual"]==["SUCCEEDED"]],
            "ground_truth_sql_succeeded":[c["id"] for c in checks if c["reference"]==["SUCCEEDED"]],
            "graded_good":[c["id"] for c in checks if c["assessment"]=="GOOD"]},
        "guarded_retest":{
            "turns":["daytime hours out","evaluation follow-up","top five evaluation spike SKUs","rolling MAE"],
            "elapsed_seconds":latencies,"median_seconds":round(median(latencies),3)},
        "scope_notes":["Native grading and guarded API validation use different acceptance criteria.",
                       "The four retest timings include reference SQL and ETL health checks.",
                       "An earlier response containing an unrequested second MAE was blocked."]}


if __name__=="__main__":
    result=summarize(*(json.loads(Path(f"data/genie_{file}.json").read_text())
                       for file in ("native_eval","smoke")))
    Path("docs/genie_results.json").write_text(json.dumps(result,indent=2)+"\n",encoding="utf8")
