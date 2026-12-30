# Synthetic reverse logistics demo

This local FastAPI and LangGraph application uses six original fixture records to demonstrate SQL guardrails, citations, review history and 56 regression cases. Its results are independent of the cloud metrics. The returns and routing examples cannot be inferred from FreshRetailNet.

![Control tower with synthetic product and route comparisons](tower.png)

## Local fixture verification

| Local Windows run | Result |
|---|---|
| Synthetic ingestion | 6 records, 4 accepted, 2 quarantined |
| Automated checks | See [testing](testing.md) for local workflows and [cloud checks](operations.md) for Delta validation |
| Regression | 56/56 after retrieval tuning, originally 50/56 |
| Graph latency | 13.967 ms p95 in the recorded fixture run |
| Model calls | None. Routing, text rendering and retrieval run locally |

[Benchmark report](evaluation.md) · [Release runbook](deployment.md)

## Run from the repository root

Use Python 3.12 and run these commands from the repository root. On Linux, activate the environment with `source .venv/bin/activate`.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python pipeline.py fixtures/demo.csv data/control.db
python -m uvicorn app:app --host 127.0.0.1 --port 8000
```

Visit [the control tower](http://127.0.0.1:8000) and [OpenAPI](http://127.0.0.1:8000/docs). Filter product 21 and investigate. Compare returned units with sales, inspect the cited procedure and reject the proposed review. Ask "How did demand change for product 22?" Try a supplier question to see the fallback. Keep private information out of local history.

## Local application and repository guide

- [Architecture](architecture.md) and [data model](model.md) cover pipeline.py, profile_sample.py and the cloud directory.
- [Specialists and controls](agents.md) cover agents.py, retrieval.py, knowledge and advisor.py.
- [API](api.md) describes app.py and index.html. [Power BI](powerbi.md) covers the proposed semantic model.
- [Testing](testing.md), [evaluation](evaluation.md) and [deployment](deployment.md) explain gold.psv, evaluate.py, GitHub Actions, Docker and monitor.py.
- [Implementation plan](../PLAN.md) covers deployment status.
