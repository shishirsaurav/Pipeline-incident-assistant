"""Pydantic schemas for investigation reports and agent results."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

FailureType = Literal[
    "schema_change",
    "data_quality",
    "duplicates",
    "missing_input",
    "code_or_config",
    "unknown",
]

ConfidenceLevel = Literal["high", "medium", "low"]


class Report(BaseModel):
    root_cause: str = Field(
        description="Concise diagnosis naming the exact cause (e.g., renamed column, bad value, missing file)."
    )
    failure_type: FailureType = Field(
        description="Category of failure: schema_change, data_quality, duplicates, missing_input, code_or_config, or unknown."
    )
    summary: str = Field(
        description="Short 1-3 sentence explanation of what failed and why."
    )
    evidence: list[str] = Field(
        min_length=1,
        description="Concrete quotes/facts observed directly in tool outputs (log lines, column diffs, counts).",
    )
    proposed_fix: str = Field(
        description="Actionable fix for a human engineer to approve and apply. Read-only agent never applies fixes."
    )
    confidence: ConfidenceLevel = Field(
        description="Confidence in the diagnosis: high, medium, or low."
    )
    sources: list[str] = Field(
        default_factory=list,
        description="Runbook filenames or reference sources cited (e.g. 'schema_change.md').",
    )

    @classmethod
    def unknown(cls, reason: str) -> "Report":
        return cls(
            root_cause=f"Unknown ({reason})",
            failure_type="unknown",
            summary=f"The agent could not produce a verified diagnosis: {reason}.",
            evidence=[reason],
            proposed_fix="Inspect the failed task logs and input data manually.",
            confidence="low",
        )


class ToolCallTrace(BaseModel):
    step: int
    tool: str
    args: dict[str, Any]
    result_preview: str


class InvestigationResult(BaseModel):
    dag_id: str
    run_id: str
    report: Report
    steps: int
    tokens: int
    latency_ms: int
    repaired: bool = False
    tool_trace: list[ToolCallTrace] = Field(default_factory=list)
