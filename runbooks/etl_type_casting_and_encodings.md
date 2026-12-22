# Runbook: ETL Type Casting and Encodings

## Symptoms
- Pandas fails with `UnicodeDecodeError: 'utf-8' codec can't decode byte ...` when reading a CSV.
- First column name contains an unexpected UTF-8 BOM prefix (`\ufeff`), causing missing-column errors despite looking identical visually.
- Numeric overflow (`NumericValueOutOfRange`) or timezone-shifted timestamps appear during casts.

## Investigation Steps
1. Inspect exact error bytes, column names, and `repr()` output in `get_logs`.
2. Compare raw header strings against `schema_snapshots` using `get_schema` to spot invisible BOM or trailing whitespace characters.
3. Verify whether the upstream producer changed export encoding (for example `cp1252` / `latin-1`) or timestamp timezone format.

## Proposed Fix Options (Human Approval Required)
- Request UTF-8 without BOM from the upstream exporter, or explicitly pass `encoding="utf-8-sig"` when BOM headers are expected.
- Standardize timestamps to UTC on ingest before casting to `date` or `timestamptz`.
- Widen target SQL precision only after confirming legitimate value ranges with the data owner.
