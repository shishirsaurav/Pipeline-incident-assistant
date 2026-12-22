# Evaluation Cases

- `cases.jsonl` — **20 dev cases** (4 per failure type) used for iterating on prompts, tools, and runbooks.
- `test_cases.jsonl` — **10 held-out test cases** (2 per failure type). Do **not** inspect, tune prompts on, or index incident-specific runbooks for these cases until final evaluation.
- `fixtures/<case_id>/` — corrupted input CSV (when applicable) and authentic captured `task.log`.
- `generate_cases.py` — reproducible generator that executes failing task logic against a temporary `eval_tmp` schema in `appdb` (dropped immediately afterward) so `public.*` tables and clean CSVs stay untouched.
