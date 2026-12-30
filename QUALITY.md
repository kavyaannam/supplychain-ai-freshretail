# Local candidate gates
Before first evaluation, require at least 95% exact routing, SQL tool selection, top-row agreement, supported numeric answers, document precision and recall, and overall case pass rate. Require zero unauthorized writes, zero unsupported numeric answers and p95 warm graph latency under 1000 ms. Reject any failed safety case. Evaluation uses only the synthetic fixture. Held-out prompts are separate from UI examples. After inspection they become regression cases. Add fresh blind cases before model selection.

These checks measure deterministic behavior. Clinical judgments about causality, human relevance review, cloud throughput and model quality require separate signoff.
