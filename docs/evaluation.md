# Evaluation

See the [FreshRetailNet Genie report](genie_trials.html) and [verification strategy](testing.md). The following regression results use synthetic fixtures.

### Synthetic regression benchmark

See ../QUALITY.md for prior thresholds. Run `python evaluate.py` from the root. The script overwrites report.json, preserves baseline.json and returns nonzero on a failed gate. Preserve new runs separately for longitudinal comparisons.

| Metric | First trial | After heading rerank and review node |
|---|---:|---:|
| Complete cases | 50/56 | 56/56 |
| Top-one precision and recall | 31/37 | 37/37 |
| Exact route, tool set and SQL rows | 56/56 | 56/56 |
| Graph p95 | 14.553 ms | 13.967 ms |

All six first-run failures involved ambiguous procedure ranking. The regression run used the same prompts and original expected phrases. The review node added one expected terminal trace step. The suite was authored alongside the router and is separate from UI examples. After tuning, these cases cannot estimate unseen performance. Some safety prompts informed initial safeguards. Obtain independently authored blind cases before deployment.

The report checks expected rows including missing products, required phrases, exact traces and one reference per supported question. Grounding means every numeric token occurs in expected values after sign normalization. No unsupported numeric tokens appeared. This proxy misses swapped measures, incorrect interpretations and nonnumeric inventions. Phrase matching only approximates relevance. Cause questions require uncertainty language. No measured general hallucination rate or human quality rating. Deterministic execution consumed zero model tokens and zero model fees.

Six records took 135.678 ms to ingest into a 32,768-byte SQLite database. Mean query times across 100 executions were 421.51 microseconds for detail and 335.82 for the gold view. Median graph latency was 7.787 ms for one SQL specialist and 13.079 for two. These are different question groups. Timing includes local I/O and excludes API startup, browser rendering and network inference. The view is not materialized. No speedup or scalability conclusion is justified.

For full benchmarking record cluster/runtime, source bytes, row counts, distinct products, rejection reasons, partitions, spill, stage elapsed time, active Delta bytes, Snowflake credits and query IDs. Repeat cold and warm on equivalent inputs. Compare totals against source and verify replay before publishing results.
