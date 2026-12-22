"""Evaluation runner for the Pipeline Incident Assistant.

Measures:
- root-cause type accuracy (overall and by failure_type)
- runbook retrieval accuracy (retrieved via tool AND cited in report.sources)
- evidence-backed answers (non-empty evidence + expected keyword recall)
- latency (avg & p95 ms), token usage (avg & total), steps, repair rate

Defaults strictly to the 20 dev cases (`evals/cases.jsonl`).
Running the 10 held-out test cases requires `--split test --confirm-final`.
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from agent.loop import investigate

EVALS_DIR = REPO_ROOT / "evals"
RESULTS_DIR = EVALS_DIR / "results"


def _load_cases(split: str) -> list[dict[str, Any]]:
    path = EVALS_DIR / ("cases.jsonl" if split == "dev" else "test_cases.jsonl")
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def _percentile(values: list[int], pct: float) -> int:
    if not values:
        return 0
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, math.ceil(pct * len(ordered)) - 1))
    return ordered[idx]


def _score_case(case: dict[str, Any], result: dict[str, Any]) -> dict[str, Any]:
    report = result["report"]
    expected_type = case["failure_type"]
    predicted_type = report["failure_type"]
    type_correct = predicted_type == expected_type

    # Evidence check against report text (root_cause + summary + evidence list).
    haystack = " ".join(
        [report.get("root_cause", ""), report.get("summary", ""), *report.get("evidence", [])]
    ).lower()
    keywords = case.get("expected_evidence_keywords", [])
    matched_kw = [kw for kw in keywords if kw.lower() in haystack]
    kw_recall = (len(matched_kw) / len(keywords)) if keywords else 1.0
    evidence_backed = bool(report.get("evidence")) and kw_recall >= 0.5
    evidence_all_kw = bool(report.get("evidence")) and len(matched_kw) == len(keywords)

    # Runbook retrieval check (tool trace) and citation check (report.sources).
    expected_rb = case.get("expected_runbook")
    cited_sources = [Path(s).name for s in report.get("sources", [])]
    runbook_cited = expected_rb in cited_sources if expected_rb else True

    retrieved_sources: set[str] = set()
    for step in result.get("tool_trace", []):
        if step.get("tool") == "search_runbooks":
            preview = step.get("result_preview", "")
            if expected_rb and expected_rb in preview:
                retrieved_sources.add(expected_rb)
    runbook_retrieved = (expected_rb in retrieved_sources) or runbook_cited

    return {
        "case_id": case["case_id"],
        "dag_id": case["dag_id"],
        "expected_type": expected_type,
        "predicted_type": predicted_type,
        "type_correct": type_correct,
        "expected_runbook": expected_rb,
        "cited_sources": cited_sources,
        "runbook_retrieved": runbook_retrieved,
        "runbook_cited": runbook_cited,
        "matched_keywords": matched_kw,
        "missing_keywords": [kw for kw in keywords if kw not in matched_kw],
        "kw_recall": round(kw_recall, 4),
        "evidence_backed": evidence_backed,
        "evidence_all_kw": evidence_all_kw,
        "steps": result["steps"],
        "tokens": result["tokens"],
        "latency_ms": result["latency_ms"],
        "repaired": result.get("repaired", False),
        "root_cause": report.get("root_cause", ""),
    }


def _summarize(scored: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(scored)
    by_type: dict[str, dict[str, Any]] = {}
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in scored:
        groups[row["expected_type"]].append(row)

    for ftype in sorted(groups):
        items = groups[ftype]
        m = len(items)
        by_type[ftype] = {
            "count": m,
            "type_accuracy": round(sum(r["type_correct"] for r in items) / m, 4),
            "runbook_cited": round(sum(r["runbook_cited"] for r in items) / m, 4),
            "evidence_backed": round(sum(r["evidence_backed"] for r in items) / m, 4),
            "avg_tokens": round(statistics.mean(r["tokens"] for r in items)),
            "avg_latency_ms": round(statistics.mean(r["latency_ms"] for r in items)),
        }

    latencies = [r["latency_ms"] for r in scored if r["steps"] > 0]
    tokens = [r["tokens"] for r in scored if r["steps"] > 0]
    steps = [r["steps"] for r in scored if r["steps"] > 0]
    error_count = sum(1 for r in scored if r["steps"] == 0)

    return {
        "total_cases": n,
        "error_count": error_count,
        "type_accuracy": round(sum(r["type_correct"] for r in scored) / n, 4) if n else 0.0,
        "runbook_retrieved_rate": round(sum(r["runbook_retrieved"] for r in scored) / n, 4) if n else 0.0,
        "runbook_cited_rate": round(sum(r["runbook_cited"] for r in scored) / n, 4) if n else 0.0,
        "evidence_backed_rate": round(sum(r["evidence_backed"] for r in scored) / n, 4) if n else 0.0,
        "evidence_all_kw_rate": round(sum(r["evidence_all_kw"] for r in scored) / n, 4) if n else 0.0,
        "avg_kw_recall": round(statistics.mean(r["kw_recall"] for r in scored), 4) if n else 0.0,
        "avg_steps": round(statistics.mean(steps), 2) if steps else 0.0,
        "avg_tokens": round(statistics.mean(tokens)) if tokens else 0,
        "total_tokens": sum(tokens),
        "avg_latency_ms": round(statistics.mean(latencies)) if latencies else 0,
        "p95_latency_ms": _percentile(latencies, 0.95),
        "repair_rate": round(sum(r["repaired"] for r in scored) / n, 4) if n else 0.0,
        "by_type": by_type,
    }


def _print_summary(label: str, split: str, summary: dict[str, Any], scored: list[dict[str, Any]]) -> None:
    print(f"\n=== Eval: {label} (split={split}, n={summary['total_cases']}, errors={summary.get('error_count', 0)}) ===")
    print(f"Root-cause type accuracy : {summary['type_accuracy']*100:.1f}%")
    print(f"Runbook retrieved rate   : {summary['runbook_retrieved_rate']*100:.1f}%")
    print(f"Runbook cited rate       : {summary['runbook_cited_rate']*100:.1f}%")
    print(f"Evidence-backed (>=50%)  : {summary['evidence_backed_rate']*100:.1f}% (all kw: {summary['evidence_all_kw_rate']*100:.1f}%, avg recall: {summary['avg_kw_recall']*100:.1f}%)")
    print(f"Avg steps / repairs      : {summary['avg_steps']} / {summary['repair_rate']*100:.1f}%")
    print(f"Avg / p95 latency        : {summary['avg_latency_ms']/1000:.2f}s / {summary['p95_latency_ms']/1000:.2f}s")
    print(f"Avg / total tokens       : {summary['avg_tokens']:,} / {summary['total_tokens']:,}")
    print("\nBy failure type:")
    print(f"  {'Type':<16} {'Acc':>6} {'RB Cited':>9} {'Evidence':>9} {'Tokens':>8} {'Latency':>8}")
    for ftype, stats in summary["by_type"].items():
        print(
            f"  {ftype:<16} {stats['type_accuracy']*100:>5.0f}% "
            f"{stats['runbook_cited']*100:>8.0f}% {stats['evidence_backed']*100:>8.0f}% "
            f"{stats['avg_tokens']:>8,} {stats['avg_latency_ms']/1000:>7.2f}s"
        )

    misses = [
        r for r in scored
        if (not r["type_correct"]) or (not r["runbook_cited"]) or (not r["evidence_all_kw"])
    ]
    if misses:
        print(f"\nCases with any miss ({len(misses)}):")
        for r in misses:
            flags = []
            if not r["type_correct"]:
                flags.append(f"type={r['predicted_type']}!= {r['expected_type']}")
            if not r["runbook_cited"]:
                flags.append(f"cited={r['cited_sources']}!={r['expected_runbook']}")
            if not r["evidence_all_kw"]:
                flags.append(f"missing_kw={r['missing_keywords']}")
            print(f"  - {r['case_id']}: " + "; ".join(flags))


def _print_comparison(before_path: Path, after_path: Path) -> None:
    b = json.loads(before_path.read_text())["summary"]
    a = json.loads(after_path.read_text())["summary"]
    print(f"\n=== Comparison: {before_path.stem} -> {after_path.stem} ===")
    rows = [
        ("Type accuracy", f"{b['type_accuracy']*100:.1f}%", f"{a['type_accuracy']*100:.1f}%"),
        ("Runbook cited", f"{b['runbook_cited_rate']*100:.1f}%", f"{a['runbook_cited_rate']*100:.1f}%"),
        ("Evidence (>=50%)", f"{b['evidence_backed_rate']*100:.1f}%", f"{a['evidence_backed_rate']*100:.1f}%"),
        ("Evidence (all kw)", f"{b['evidence_all_kw_rate']*100:.1f}%", f"{a['evidence_all_kw_rate']*100:.1f}%"),
        ("Avg steps", f"{b['avg_steps']}", f"{a['avg_steps']}"),
        ("Avg latency", f"{b['avg_latency_ms']/1000:.2f}s", f"{a['avg_latency_ms']/1000:.2f}s"),
        ("Avg tokens", f"{b['avg_tokens']:,}", f"{a['avg_tokens']:,}"),
        ("Total tokens", f"{b['total_tokens']:,}", f"{a['total_tokens']:,}"),
    ]
    print(f"  {'Metric':<18} {'Before':>10} {'After':>10}")
    for name, bv, av in rows:
        print(f"  {name:<18} {bv:>10} {av:>10}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluate the Pipeline Incident Assistant.")
    parser.add_argument("--split", choices=["dev", "test"], default="dev")
    parser.add_argument(
        "--confirm-final",
        action="store_true",
        help="Required guard flag when running the held-out test split.",
    )
    parser.add_argument("--label", default="baseline", help="Name for the saved JSON report.")
    parser.add_argument("--case", help="Run a single case_id for debugging.")
    parser.add_argument("--delay", type=float, default=2.0, help="Seconds to pause between cases (rate-limit politeness).")
    parser.add_argument("--compare", nargs=2, metavar=("BEFORE", "AFTER"), help="Compare two saved result JSON files.")
    args = parser.parse_args()

    if args.compare:
        _print_comparison(Path(args.compare[0]), Path(args.compare[1]))
        return

    if args.split == "test" and not args.confirm_final:
        raise SystemExit(
            "Refusing to run held-out test split without --confirm-final. "
            "Use --split dev during iteration."
        )

    cases = _load_cases(args.split)
    if args.case:
        cases = [c for c in cases if c["case_id"] == args.case]
        if not cases:
            raise SystemExit(f"Case '{args.case}' not found in split '{args.split}'.")

    scored: list[dict[str, Any]] = []
    started = time.perf_counter()
    for idx, case in enumerate(cases, start=1):
        cid = case["case_id"]
        print(f"[{idx}/{len(cases)}] Running {cid} ({case['dag_id']} / {case['failure_type']})...", flush=True)
        try:
            res = investigate(
                dag_id=case["dag_id"],
                run_id=case["run_id"],
                task_id=case["failed_task"],
                log_file=str(REPO_ROOT / case["log_file"]),
                data_file=str(REPO_ROOT / case["data_file"]) if case.get("data_file") else None,
            )
            payload = res.model_dump()
        except Exception as exc:
            payload = {
                "report": {
                    "root_cause": f"Eval error: {exc}",
                    "failure_type": "unknown",
                    "summary": str(exc),
                    "evidence": [],
                    "proposed_fix": "",
                    "confidence": "low",
                    "sources": [],
                },
                "steps": 0,
                "tokens": 0,
                "latency_ms": 0,
                "repaired": False,
                "tool_trace": [],
            }
        row = _score_case(case, payload)
        scored.append(row)
        mark = "OK" if (row["type_correct"] and row["runbook_cited"] and row["evidence_backed"]) else "MISS"
        print(
            f"   -> {mark} type={row['predicted_type']} rb={row['cited_sources']} "
            f"kw={row['kw_recall']*100:.0f}% steps={row['steps']} {row['latency_ms']/1000:.1f}s {row['tokens']:,} tok",
            flush=True,
        )
        if args.delay > 0 and idx < len(cases):
            time.sleep(args.delay)

    summary = _summarize(scored)
    summary["wall_time_s"] = round(time.perf_counter() - started, 1)

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out_path = RESULTS_DIR / f"{args.label}.json"
    out_path.write_text(json.dumps({"label": args.label, "split": args.split, "summary": summary, "cases": scored}, indent=2))

    _print_summary(args.label, args.split, summary, scored)
    print(f"\nSaved full results to {out_path.relative_to(REPO_ROOT)}")


if __name__ == "__main__":
    main()
