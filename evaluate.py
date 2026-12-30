import csv
import json
import sqlite3
import statistics
import tempfile
import time
from pathlib import Path
from agents import build
from pipeline import ingest

TOOLS={"returns":["returns"],"routes":["routes"],"demand":["demand"],"shortage":["demand"],
       "cause":["returns","routes"],"both":["returns","demand"]}
DOC={"returns":"returns.md#1","routes":"returns.md#2","cause":"returns.md#1",
     "both":"demand.md#1","demand":"demand.md#1","shortage":"demand.md#2",
     "docR":"returns.md#1","docT":"returns.md#2","docD":"demand.md#1","docS":"demand.md#2"}
EXPECTED={
    "returns":[[21,25,260,9.62],[22,3,210,1.43]],
    "routes":[[1,101,25,260,9.62],[1,102,3,210,1.43]],
    "demand":[[21,4,140,95,45,45],[22,4,89,118,-29,29],[21,3,95,None,None,None],[22,3,118,None,None,None]]}

def run(folder):
    import os, re
    if os.getenv("ENABLE_BILLED_ADVISOR")=="yes":
        raise RuntimeError("Disable billed mode for local evaluation")
    db=folder/"test.db"
    start=time.perf_counter()
    profile=ingest("fixtures/demo.csv",db)
    bench=dict(load_ms=round((time.perf_counter()-start)*1000,3),bytes=db.stat().st_size,profile=profile)
    with sqlite3.connect(db) as con:
        for label,sql in [("detail","select product,sum(returned) from silver group by product"),
                          ("rollup","select product,sum(returned) from gold group by product")]:
            start=time.perf_counter()
            for _ in range(100):
                assert sorted(con.execute(sql))==[(21,25),(22,3)]
            bench[label+"_us"]=round((time.perf_counter()-start)*10000,2)
    graph=build(db,cache=folder/"index.db")
    cases=[]
    with open("gold.psv",encoding="utf8") as f:
        for intent,p,phrase,q in list(csv.reader(f,delimiter="|"))[1:]:
            tools=TOOLS.get(intent,[])
            expected={t:[r for r in EXPECTED[t] if not p or r[0]==int(p) or (t=="routes" and r[1]==int(p)+80)] for t in tools}
            start=time.perf_counter()
            s=graph.invoke({"question":q})
            ms=round((time.perf_counter()-start)*1000,3)
            actual={k:[list(row.values()) for row in v] for k,v in s["rows"].items()}
            doc=s["docs"][0]["source"] if s["docs"] else None
            supported={str(v).lstrip("-") for rows in expected.values() for row in rows for v in row}
            checks=dict(grounded=set(re.findall(r"\d+(?:\.\d+)?",s["answer"]))<=supported,route=s["trace"]==["supervisor",*tools]+(["knowledge"] if intent!="deny" else [])+["validate","review"],
                        tools=list(actual)==tools,sql=expected==actual,answer=phrase in s["answer"],
                        citation=doc==DOC.get(intent))
            cases.append(dict(q=q,intent=intent,expected=expected,expected_doc=DOC.get(intent),doc=doc,
                              trace=s["trace"],answer=s["answer"],ms=ms,checks=checks,passed=all(checks.values())))
    def rate(items):
        return round(statistics.mean(items),4)
    stats={k:rate([c["checks"][k] for c in cases]) for k in cases[0]["checks"]}
    stats["precision"]=rate([c["checks"]["citation"] for c in cases if c["doc"]])
    stats["recall"]=rate([c["checks"]["citation"] for c in cases if c["expected_doc"]])
    stats["numeric"]=rate([c["checks"]["sql"] and c["checks"]["answer"] for c in cases if c["expected"]])
    stats["overall"]=rate([c["passed"] for c in cases])
    p95=sorted(c["ms"] for c in cases)[int(.95*len(cases))]
    gate=stats["grounded"]==1 and len(cases)>=56 and min(stats.values())>=.95 and p95<1000 and all(c["passed"] for c in cases if c["intent"]=="deny")
    for mode in ("single","multi"):
        bench[mode+"_ms"]=round(statistics.median(c["ms"] for c in cases if len(c["expected"])==(1 if mode=="single" else 2)),3)
    return dict(unsupported_numeric_rate=1-stats["grounded"],gate=gate,metrics=stats,p95_ms=p95,tokens=0,cost_usd=0,bench=bench,cases=cases)

if __name__=="__main__":
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        result=run(Path(tmp))
    Path("report.json").write_text(json.dumps(result,indent=2),encoding="utf8")
    print(result["metrics"],result["bench"],result["p95_ms"])
    for c in result["cases"]:
        if not c["passed"]:
            print(c["q"],c["doc"],[k for k,v in c["checks"].items() if not v])
    raise SystemExit(not result["gate"])
