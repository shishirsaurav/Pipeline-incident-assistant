"""Optional Langfuse tracing wrapper (no-op unless keys are configured)."""

from __future__ import annotations

import os
from typing import Any


class InvestigationTracer:
    def __init__(self, dag_id: str, run_id: str, model: str) -> None:
        self._trace = None
        self._client = None
        public_key = os.environ.get("LANGFUSE_PUBLIC_KEY")
        secret_key = os.environ.get("LANGFUSE_SECRET_KEY")
        if not (public_key and secret_key):
            return
        try:
            from langfuse import Langfuse

            self._client = Langfuse(
                public_key=public_key,
                secret_key=secret_key,
                host=os.environ.get("LANGFUSE_HOST", "https://cloud.langfuse.com"),
            )
            self._trace = self._client.trace(
                name="pipeline_investigation",
                input={"dag_id": dag_id, "run_id": run_id, "model": model},
            )
        except Exception:
            self._client = None
            self._trace = None

    def log_tool(self, name: str, args: dict[str, Any], output_preview: str) -> None:
        if not self._trace:
            return
        try:
            self._trace.span(name=f"tool:{name}", input=args, output=output_preview)
        except Exception:
            pass

    def finish(self, output: dict[str, Any], *, tokens: int, latency_ms: int, steps: int) -> None:
        if not self._trace:
            return
        try:
            self._trace.update(
                output=output,
                metadata={"tokens": tokens, "latency_ms": latency_ms, "steps": steps},
            )
            if self._client:
                self._client.flush()
        except Exception:
            pass
