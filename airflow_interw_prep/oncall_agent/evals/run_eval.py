"""Run the agent over a labeled failure dataset and score it.

    python -m oncall_agent.evals.run_eval --classifier heuristic            # live: retries really happen
    python -m oncall_agent.evals.run_eval --classifier claude --dry-run     # classify only, no retries

Metrics
- accuracy: first diagnosis' failure_type == label (overall, per class, confusion matrix)
- time to diagnosis: seconds from the start of the investigation to the first diagnosis
- false retries: retries on failures that are NOT transient (the costly mistake: re-running a
  broken load can duplicate data or hammer a dependency). In --dry-run, counts "would retry".
- missed retries: transient failures the agent did not retry
- retry success: transient failures that ended `resolved_by_retry` (live mode only)

Live mode changes Airflow state (clears tasks), so run it once per generated dataset. After a
live run, regenerate failures before evaluating again. --dry-run never writes to Airflow, so
it can compare classifiers on the same dataset any number of times (run it FIRST).
"""
import argparse
import json
import statistics
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone

from oncall_agent import config
from oncall_agent.cli import diagnose

LABELS = ["late_upstream", "schema_change", "transient_api", "code_bug"]
PREDICTIONS = LABELS + ["unknown"]


def score(records: list[dict], dry_run: bool) -> dict:
    n = len(records)
    correct = sum(r["predicted"] == r["label"] for r in records)
    per_class = {}
    for lab in LABELS:
        rs = [r for r in records if r["label"] == lab]
        per_class[lab] = {"n": len(rs), "accuracy": round(sum(r["predicted"] == lab for r in rs) / len(rs), 3) if rs else None}
    confusion = {lab: dict(Counter(r["predicted"] for r in records if r["label"] == lab)) for lab in LABELS}
    times = [r["time_to_diagnosis_s"] for r in records if r["time_to_diagnosis_s"] is not None]
    retried = (lambda r: r["would_retry"]) if dry_run else (lambda r: r["retries_used"] > 0)
    transient = [r for r in records if r["label"] == "transient_api"]
    out = {
        "n": n,
        "accuracy": round(correct / n, 3) if n else None,
        "per_class": per_class,
        "confusion": confusion,
        "time_to_diagnosis_s": {"mean": round(statistics.mean(times), 2), "median": round(statistics.median(times), 2),
                                "max": round(max(times), 2)} if times else None,
        "false_retries": sum(retried(r) for r in records if r["label"] != "transient_api"),
        "missed_retries": sum(not retried(r) for r in transient),
        "unknown_predictions": sum(r["predicted"] == "unknown" for r in records),
    }
    if not dry_run:
        out["retry_success"] = f"{sum(r['outcome'] == 'resolved_by_retry' for r in transient)}/{len(transient)}"
        out["retries_total"] = sum(r["retries_used"] for r in records)
    usage = defaultdict(int)
    for r in records:
        for k, v in (r.get("usage") or {}).items():
            usage[k] += v
    if usage:
        out["usage"] = dict(usage)
    return out


def to_markdown(meta: dict, s: dict, records: list[dict]) -> str:
    lines = [f"# On-call agent eval — {meta['classifier']}{' (dry run)' if meta['dry_run'] else ''}", "",
             f"- Dataset: `{meta['dataset']}` ({s['n']} failures)", f"- Run at: {meta['run_at']}", "",
             "| Metric | Value |", "|---|---|",
             f"| Classification accuracy | {s['accuracy']:.1%} |",
             f"| Time to diagnosis (mean / median / max) | {s['time_to_diagnosis_s']['mean']}s / "
             f"{s['time_to_diagnosis_s']['median']}s / {s['time_to_diagnosis_s']['max']}s |",
             f"| False retries (non-transient retried) | {s['false_retries']} |",
             f"| Missed retries (transient not retried) | {s['missed_retries']} |",
             f"| Predicted unknown | {s['unknown_predictions']} |"]
    if "retry_success" in s:
        lines.append(f"| Transient resolved by retry | {s['retry_success']} |")
    lines += ["", "## Per class", "", "| Label | n | Accuracy |", "|---|---|---|"]
    lines += [f"| {k} | {v['n']} | {v['accuracy']} |" for k, v in s["per_class"].items()]
    lines += ["", "## Confusion matrix (rows = label, columns = prediction)", "",
              "| label \\ predicted | " + " | ".join(PREDICTIONS) + " |", "|---" * (len(PREDICTIONS) + 1) + "|"]
    for lab in LABELS:
        lines.append(f"| {lab} | " + " | ".join(str(s["confusion"][lab].get(p, 0)) for p in PREDICTIONS) + " |")
    wrong = [r for r in records if r["predicted"] != r["label"]]
    if wrong:
        lines += ["", "## Misclassified", ""]
        lines += [f"- `{r['run_id']}` {r['label']}/{r['variant']} → **{r['predicted']}**: {r['root_cause']}" for r in wrong]
    return "\n".join(lines) + "\n"


def main(argv=None) -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--dataset", default=str(config.EVALS_DIR / "datasets" / "latest.jsonl"))
    p.add_argument("--classifier", choices=["heuristic", "claude"], default="heuristic")
    p.add_argument("--dry-run", action="store_true", help="classify only; never clear tasks")
    p.add_argument("--limit", type=int, default=0)
    a = p.parse_args(argv)

    rows = [json.loads(l) for l in open(a.dataset)]
    rows = [r for r in rows if r.get("task_state") == "failed"]
    if a.limit:
        rows = rows[:a.limit]
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    tag = f"eval-{a.classifier}-{'dry' if a.dry_run else 'live'}-{stamp}"
    print(f"{len(rows)} failures, classifier={a.classifier}, {'dry run' if a.dry_run else 'LIVE (retries happen)'}")

    records = []
    for i, r in enumerate(rows, 1):
        t0 = time.time()
        res = diagnose(r["dag_id"], r["run_id"], r["task_id"], a.classifier, auto_approve=True, tag=tag,
                       max_retries=0 if a.dry_run else config.MAX_AGENT_RETRIES, quiet=True)
        first = (res.get("diagnoses") or [res.get("diagnosis") or {}])[0]
        rec = {
            **{k: r[k] for k in ("dag_id", "run_id", "task_id", "label", "variant")},
            "predicted": first.get("failure_type", "unknown"),
            "retry_safe": first.get("retry_safe", False),
            "would_retry": first.get("failure_type") == "transient_api" and first.get("retry_safe", False),
            "confidence": first.get("confidence"),
            "root_cause": first.get("root_cause", ""),
            "retries_used": res.get("retries_used", 0),
            "outcome": res.get("outcome"),
            "time_to_diagnosis_s": round(res["t_first_diagnosis"] - res["t_start"], 2)
                                   if res.get("t_first_diagnosis") and res.get("t_start") else None,
            "wall_s": round(time.time() - t0, 2),
            "usage": res.get("usage") or {},
            "note": res.get("note_path"),
        }
        records.append(rec)
        mark = "✓" if rec["predicted"] == rec["label"] else "✗"
        print(f"[{i:2}/{len(rows)}] {mark} {r['label']:14} {r['variant']:22} → {rec['predicted']:14} "
              f"retries={rec['retries_used']} outcome={rec['outcome']} ({rec['time_to_diagnosis_s']}s)")

    s = score(records, a.dry_run)
    meta = {"dataset": a.dataset, "classifier": a.classifier, "dry_run": a.dry_run, "run_at": stamp, "model":
            config.MODEL if a.classifier == "claude" else None}
    out_dir = config.EVALS_DIR / "results"
    out_dir.mkdir(parents=True, exist_ok=True)
    base = out_dir / tag
    base.with_suffix(".json").write_text(json.dumps({"meta": meta, "summary": s, "records": records}, indent=2))
    base.with_suffix(".md").write_text(to_markdown(meta, s, records))
    print("\n" + json.dumps(s, indent=2))
    print(f"\nresults: {base}.md")


if __name__ == "__main__":
    main()
