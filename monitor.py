"""Run periodically against the local service. Exit nonzero on failed readiness or reconciliation."""
import json
import os
import httpx

with httpx.Client(base_url="http://127.0.0.1:"+str(int(os.getenv("DEMO_PORT","8000"))),trust_env=False,headers={"X-Key":os.getenv("APP_KEY","")},timeout=5) as client:
    client.get("/health").raise_for_status()
    r=client.get("/overview")
    r.raise_for_status()
    data=r.json()
    rejected=sum(b["rejected"] for b in data["batches"])
    print(json.dumps(dict(batches=len(data["batches"]),quarantine=rejected,latest=data["batches"][0]["loaded"])))
    if not data["reconciled"] or rejected>int(os.getenv("MAX_REJECTED","2")):
        raise SystemExit(1)
