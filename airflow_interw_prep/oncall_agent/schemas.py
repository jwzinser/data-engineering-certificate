"""The diagnosis both classifiers (Claude and the heuristic baseline) must produce."""
from typing import Literal

from pydantic import BaseModel, Field

FailureType = Literal["late_upstream", "schema_change", "transient_api", "code_bug", "unknown"]


class Diagnosis(BaseModel):
    failure_type: FailureType = Field(description=(
        "late_upstream: an expected input (file, partition, upstream DAG) did not arrive in time. "
        "schema_change: the input arrived but its structure or format changed. "
        "transient_api: an external dependency failed temporarily (rate limit, 5xx, timeout). "
        "code_bug: our own code raised on data it should handle. "
        "unknown: the evidence does not support any of these."))
    retry_safe: bool = Field(description=(
        "True only if re-running the task unchanged is likely to succeed AND is safe "
        "(the task is idempotent). Only transient failures qualify."))
    confidence: float = Field(description="Between 0 and 1.")
    root_cause: str = Field(description="One or two sentences naming the specific cause.")
    evidence: list[str] = Field(description="Short quotes or facts from logs, source or data that support the diagnosis.")
    recommended_action: str = Field(description="What a human (or the agent) should do next.")
