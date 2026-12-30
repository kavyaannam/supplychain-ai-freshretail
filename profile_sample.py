"""Bounded local preflight. Do not use this to infer population rates."""
from pathlib import Path
import json
import sqlite3
import time
from pipeline import ingest,FIELDS

def profile(source,target):
    started=time.perf_counter()
    record=ingest(source,target)
    with sqlite3.connect(target) as c:
        cols=[r[1] for r in c.execute("pragma table_info(silver)")][:-1]
        summary={field:c.execute(f"select min({k}),max({k}),count(distinct {k}) from silver").fetchone() for field,k in zip(FIELDS,cols)}
        counts={t:c.execute("select count(*) from "+t).fetchone()[0] for t in ("bronze","silver","quarantine")}
        if counts["bronze"]!=counts["silver"]+counts["quarantine"]:
            raise ValueError("Unreconciled source")
        missing=[0]*len(FIELDS)
        for raw, in c.execute("select raw from bronze"):
            values=json.loads(raw)
            for i in range(len(missing)):
                if i>=len(values) or not values[i].strip():
                    missing[i]+=1
    return dict(last_batch=record,counts=counts,missing=dict(zip(FIELDS,missing)),min_max_distinct=summary,
                elapsed_s=time.perf_counter()-started,db_bytes=Path(target).stat().st_size)

if __name__=="__main__":
    result=profile("data/train.csv","data/sample.db")
    Path("data/profile.json").write_text(json.dumps(result,indent=2))
    print(result["counts"])
