# Verification
## FreshRetailNet

### Complex Genie trials

The [16 additional questions](../cloud/complex_trials.py) are separate from the agent's examples, welcome prompts, application allowlist and registered 32-question benchmark. Each API call starts a new conversation. The test freezes the agent revision and checks the ETL status before, during and after the run. First responses are scored for correct source, ordered row values and shape. Review any differences in the [comparison report](genie_trials.html).

The local cross-check rebuilds city totals and daily features from the historical Parquet release, then applies the same business definitions using DuckDB. This verifies the inputs and calculations across engines. It does not constitute a separate review of the business definitions. The report builder requires a complete run on batch zero and matching local references.

The final question uses an inclusive threshold of twice the prior 28-day sales mean. A floating-point mean excluded 61 of the 219 exact ties in the first local check. Comparing 28 times today's decimal sales with twice the prior decimal sum included all ties and verified 11,907 qualifying observations out of 206,562 eligible rows (5.76%). The live question, SQL and answer were unchanged.

To reproduce, use the project virtual environment and an authenticated Free Edition workspace with remaining quota. Only the middle command submits new Genie questions. Use its `--resume` option for an interrupted run on the same revision.

```powershell
python -m cloud.check_trials
python -m cloud.complex_trials --free-workspace $workspace
python -m cloud.trial_report
```

### Offline checks

The [Genie testing strategy](genie.md) separates fixture checks, native benchmark grading and guarded multi-turn tests. Run `python -m pytest -q test_genie.py` to exercise configuration parity, SQL bindings, rejection before provider contact, invalid pipeline states, stale session handles, timeouts, changed revisions, source validation, extra columns, evidence and throttling. The suite includes earlier checks of file intake, Snowflake publication and the city-only agent. The 350,000-row local intake dry run did not upload a revision. See the [runbook](operations.md).

Install the optional dependencies with `python -m pip install -c requirements.txt -r requirements-kaggle.txt` for DuckDB tests. Run `python -m pytest -q` from the root. The offline suite exercises late revisions, stale replay, SCD intervals, missing days, past-only features, schedule checks and dashboard definitions. The [Databricks runbook](operations.md) covers the separate serverless test and independent Parquet calculation. The snapshot on port 8011 uses `verify_fresh.py`. The native dashboard was also checked in Chrome, including scorecards, spike charts and latest run counts.

## Synthetic local demo

After README setup run `python -m pip check`, `python -m pytest -q` and `python evaluate.py`. The tests use temporary fixtures. Never run tests with billing enabled. Browser checks require Edge and `python -m pip install playwright==1.66.1`. Run `python smoke.py` on an unused port 8764 with the default fixture and development settings. It replaces the two screenshots. Never regenerate public screenshots with private data.

Expected outcomes include four accepted rows after repeated ingestion, quarantine count two, failed schema drift, denied SQL mutation, blocked unauthenticated history when configured, conflict on double approval, changed and deleted procedure handling and rejection of an inappropriate simulated model selection. The Edge script verifies filter totals, investigation, decision, all tabs and 390px page width. Run `python monitor.py` against the separate running demo on port 8000.

Test the separate Snowflake staging process under restricted roles before promoting it. Verify the reader can query the mart but cannot access staging or write, and verify an invalid staging load leaves prior facts unchanged.
