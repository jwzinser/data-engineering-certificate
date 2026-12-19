# On-call agent eval — heuristic

- Dataset: `/Users/juanzinser/Documents/projects/data-engineering-certificate/airflow_interw_prep/oncall_agent/evals/datasets/latest.jsonl` (40 failures)
- Run at: 20261219T042054Z

| Metric | Value |
|---|---|
| Classification accuracy | 100.0% |
| Time to diagnosis (mean / median / max) | 0.57s / 0.56s / 0.9s |
| False retries (non-transient retried) | 0 |
| Missed retries (transient not retried) | 0 |
| Predicted unknown | 0 |
| Transient resolved by retry | 10/10 |

## Per class

| Label | n | Accuracy |
|---|---|---|
| late_upstream | 10 | 1.0 |
| schema_change | 10 | 1.0 |
| transient_api | 10 | 1.0 |
| code_bug | 10 | 1.0 |

## Confusion matrix (rows = label, columns = prediction)

| label \ predicted | late_upstream | schema_change | transient_api | code_bug | unknown |
|---|---|---|---|---|---|
| late_upstream | 10 | 0 | 0 | 0 | 0 |
| schema_change | 0 | 10 | 0 | 0 | 0 |
| transient_api | 0 | 0 | 10 | 0 | 0 |
| code_bug | 0 | 0 | 0 | 10 | 0 |
