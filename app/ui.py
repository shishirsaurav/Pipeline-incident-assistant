"""Streamlit UI for the Pipeline Incident Assistant."""

from __future__ import annotations

import os
import time
from typing import Any

import httpx
import streamlit as st

API_URL = os.environ.get("API_URL", "http://localhost:8000").rstrip("/")

st.set_page_config(
    page_title="Pipeline Incident Assistant",
    page_icon="🛠️",
    layout="wide",
)

st.title("Pipeline Incident Assistant")
st.caption(
    "Read-only AI agent that investigates failed Airflow runs, gathers evidence, "
    "searches runbooks, and proposes a fix for human approval."
)


def _api_get(path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    with httpx.Client(timeout=15.0) as client:
        resp = client.get(f"{API_URL}{path}", params=params)
        resp.raise_for_status()
        return resp.json()


def _api_post(path: str, payload: dict[str, Any]) -> dict[str, Any]:
    with httpx.Client(timeout=15.0) as client:
        resp = client.post(f"{API_URL}{path}", json=payload)
        resp.raise_for_status()
        return resp.json()


def _render_report(inv: dict[str, Any]) -> None:
    report = inv.get("report") or {}
    status = inv.get("status", "unknown")

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Status", status.upper())
    col2.metric("Failure Type", report.get("failure_type", "unknown"))
    col3.metric("Confidence", str(report.get("confidence", "low")).upper())
    latency_s = (inv.get("latency_ms") or 0) / 1000
    col4.metric("Latency / Tokens", f"{latency_s:.1f}s / {inv.get('tokens') or 0:,}")

    st.subheader("Root Cause")
    st.error(report.get("root_cause", "No root cause returned."))

    st.subheader("Summary")
    st.write(report.get("summary", ""))

    left, right = st.columns(2)
    with left:
        st.subheader("Evidence")
        evidence = report.get("evidence") or []
        if evidence:
            for item in evidence:
                st.markdown(f"- `{item}`")
        else:
            st.write("No evidence recorded.")

    with right:
        st.subheader("Proposed Fix (Human Approval Required)")
        st.info(report.get("proposed_fix", "Inspect the task logs manually."))
        sources = report.get("sources") or []
        if sources:
            st.markdown("**Cited Runbooks:** " + ", ".join(f"`{s}`" for s in sources))

    trace = report.get("tool_trace") or []
    if trace:
        with st.expander(f"Tool Call Trace ({len(trace)} calls, {report.get('steps', 0)} steps)"):
            for entry in trace:
                st.markdown(f"**Step {entry['step']} — `{entry['tool']}`**")
                st.json({"args": entry["args"], "result_preview": entry["result_preview"]})


with st.sidebar:
    st.header("Incident Source")
    mode = st.radio("Choose source", ["Sample Incidents (dev)", "Live Airflow Failed Runs"])

    try:
        _api_get("/health")
        st.success(f"API connected ({API_URL})")
    except Exception as exc:
        st.error(f"API unreachable: {exc}")
        st.stop()

    st.divider()
    st.header("Recent Investigations")
    try:
        history = _api_get("/investigations", params={"limit": 10}).get("investigations", [])
        if not history:
            st.caption("No investigations yet.")
        for item in history:
            label = f"{item['dag_id']} · {item['run_id']} ({item['status']})"
            if st.button(label, key=f"hist_{item['id']}", use_container_width=True):
                st.session_state["selected_inv_id"] = item["id"]
    except Exception as exc:
        st.caption(f"History unavailable: {exc}")


selected_payload: dict[str, Any] | None = None

if mode == "Live Airflow Failed Runs":
    try:
        data = _api_get("/runs", params={"state": "failed"})
        runs = data.get("runs", [])
        if not runs:
            st.info("No failed Airflow runs found right now. Switch to **Sample Incidents (dev)** in the sidebar to demo on fixture failures.")
        else:
            options = {f"{r['dag_id']}  |  {r['run_id']}  ({r.get('start_date') or 'n/a'})": r for r in runs}
            choice = st.selectbox("Select a failed Airflow run", list(options.keys()))
            picked = options[choice]
            selected_payload = {"dag_id": picked["dag_id"], "run_id": picked["run_id"]}
    except Exception as exc:
        st.error(f"Could not fetch Airflow runs: {exc}")
else:
    data = _api_get("/demo-cases")
    cases = data.get("cases", [])
    options = {
        f"{c['case_id']}  |  {c['dag_id']}.{c['task_id']}  ({c.get('exception_type', '')})": c
        for c in cases
    }
    choice = st.selectbox("Select a sample dev incident", list(options.keys()))
    picked = options[choice]
    selected_payload = {
        "dag_id": picked["dag_id"],
        "run_id": picked["run_id"],
        "task_id": picked["task_id"],
        "case_id": picked["case_id"],
    }

if selected_payload and st.button("Investigate", type="primary"):
    with st.spinner("Starting investigation..."):
        created = _api_post("/investigations", selected_payload)
        inv_id = created["id"]
        st.session_state["selected_inv_id"] = inv_id

inv_id = st.session_state.get("selected_inv_id")
if inv_id:
    st.divider()
    inv = _api_get(f"/investigations/{inv_id}")
    if inv["status"] == "running":
        with st.spinner(f"Investigating {inv['dag_id']} / {inv['run_id']}..."):
            for _ in range(90):
                time.sleep(1.5)
                inv = _api_get(f"/investigations/{inv_id}")
                if inv["status"] != "running":
                    break
    _render_report(inv)
