"""Rule-based baseline classifier.

It reads the same evidence the Claude classifier gets (the task log, mainly the final
exception) and applies fixed rules. It exists so that:
  1. the whole agent and eval pipeline runs without API credentials, and
  2. the Claude classifier has a baseline to beat. Rules are brittle: anything they did not
     anticipate becomes "unknown" (no retry, a note for a human), which is the safe default.
"""
import ast
import re

from oncall_agent.schemas import Diagnosis

TRANSIENT_PATTERNS = [
    r"\b50[234]\b", r"\b429\b", r"Too Many Requests", r"Service Unavailable",
    r"ReadTimeout", r"ConnectTimeout", r"Timeout", r"timed out", r"ConnectionError",
    r"Connection reset", r"Temporary failure",
]
CODE_BUG_EXCEPTIONS = [
    "ZeroDivisionError", "UnboundLocalError", "NameError", "IndexError", "AttributeError",
    "TypeError", "max() iterable argument is empty", "max() arg is an empty sequence",
    "min() iterable argument is empty",
]
SCHEMA_PATTERNS = [r"could not convert string to float", r"Invalid isoformat string",
                   r"time data .* does not match format"]


def _columns_received(log: str) -> list[str] | None:
    m = re.search(r"columns received: (\[.*?\])", log)
    if not m:
        return None
    try:
        return list(ast.literal_eval(m.group(1)))
    except (ValueError, SyntaxError):
        return None


def _final_exception(log: str) -> str:
    """The last line that looks like `SomeError: message` (the exception that failed the task)."""
    lines = [l.strip() for l in log.splitlines() if re.match(r"\s*[A-Za-z_.]*(Error|Exception|Timeout)\b.*:", l)]
    return lines[-1] if lines else ""


def classify(log: str, dag_id: str = "", task_id: str = "") -> Diagnosis:
    exc = _final_exception(log)
    evidence = [f"final exception: {exc}"] if exc else ["no exception line found in the log"]
    cols = _columns_received(log)
    if cols is not None:
        evidence.append(f"columns received: {cols}")

    def diag(kind, retry_safe, conf, cause, action):
        return Diagnosis(failure_type=kind, retry_safe=retry_safe, confidence=conf,
                         root_cause=cause, evidence=evidence, recommended_action=action)

    # 1. Sensor gave up: the upstream file never arrived.
    if "AirflowSensorTimeout" in log or "Sensor has timed out" in log:
        path = re.search(r"Poking for file (\S+)", log)
        if path:
            evidence.append(f"sensor was waiting for {path.group(1)}")
        return diag("late_upstream", False, 0.9,
                    "The sensor timed out waiting for an upstream file that was not delivered.",
                    "Contact the upstream owner; once the file lands, clear the sensor task.")

    # 2. Schema drift: a column the code expects is missing, or a value no longer parses.
    key = re.search(r"KeyError: '([^']+)'", log)
    if key and cols is not None and key.group(1) not in cols:
        return diag("schema_change", False, 0.85,
                    f"Input file no longer has column '{key.group(1)}' (received {cols}).",
                    "Confirm the new format with the producer, then update the loader's column mapping.")
    if any(re.search(p, log) for p in SCHEMA_PATTERNS):
        return diag("schema_change", False, 0.75,
                    "A column's values no longer parse in the expected format.",
                    "Check the producer's format change and update the parsing logic.")

    # 3. Transient dependency failure: rate limit, 5xx, timeout.
    if exc and any(re.search(p, exc) for p in TRANSIENT_PATTERNS) or \
            any(re.search(p, log) for p in (r"HTTPError: (429|50[234])", r"ReadTimeout")):
        return diag("transient_api", True, 0.8,
                    "The external API returned a transient error (rate limit, 5xx or timeout).",
                    "Retry the task; if it keeps failing, check the API's status.")

    # 4. Logic error in our own code.
    if any(e in exc for e in CODE_BUG_EXCEPTIONS):
        return diag("code_bug", False, 0.75,
                    f"An unhandled case in the task code raised: {exc}",
                    "Fix the code path (an edge case in the data hit it), deploy, then clear the task.")

    return diag("unknown", False, 0.2, "No rule matched this failure.",
                "Needs a human to investigate.")
