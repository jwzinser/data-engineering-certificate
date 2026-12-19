"""Command line for the on-call agent.

    python -m oncall_agent.cli scan                              # list failed oncall_* tasks
    python -m oncall_agent.cli diagnose --dag D --run R --task T [--classifier claude|heuristic] [--auto-approve]
    python -m oncall_agent.cli pending                           # threads waiting for approval
    python -m oncall_agent.cli resume --thread "D:R:T" --decision approve|reject
    python -m oncall_agent.cli run-all [--classifier ...] [--auto-approve]   # every failed task
"""
import argparse
import json
import sys

from oncall_agent import agent, config, mcp_client


def _print_result(tid: str, result: dict, graph, cfg) -> None:
    snap = graph.get_state(cfg)
    if snap.next:                                         # paused at interrupt()
        req = snap.tasks[0].interrupts[0].value if snap.tasks and snap.tasks[0].interrupts else {}
        d = req.get("diagnosis", {})
        print(f"⏸  PAUSED for approval  thread={tid}")
        print(f"   {d.get('failure_type')} (confidence {d.get('confidence', 0):.2f}): {d.get('root_cause')}")
        print(f"   resume with: python -m oncall_agent.cli resume --thread '{tid}' --decision approve|reject")
        return
    d = result.get("diagnosis", {})
    print(f"✔  {result.get('outcome')}  [{d.get('failure_type')}]  {d.get('root_cause')}")
    print(f"   note: {result.get('note_path')}")


def diagnose(dag: str, run: str, task: str, classifier: str, auto_approve: bool, tag: str = "",
             max_retries: int = config.MAX_AGENT_RETRIES, quiet: bool = False) -> dict:
    with agent.checkpointer() as saver:
        graph = agent.build_graph(saver)
        tid = agent.thread_id(dag, run, task, tag)
        cfg = {"configurable": {"thread_id": tid}}
        if graph.get_state(cfg).next:
            if not quiet:
                print(f"thread {tid} is waiting for approval; use `resume`.")
            return {"thread_id": tid, "paused": True}
        result = graph.invoke({
            "dag_id": dag, "run_id": run, "task_id": task, "classifier": classifier,
            "auto_approve": auto_approve, "max_retries": max_retries, "retries_used": 0,
            "actions": [], "diagnoses": [], "usage": {}, "decision": "", "outcome": "",
            "t_start": 0.0, "t_first_diagnosis": 0.0,
        }, cfg)
        if not quiet:
            _print_result(tid, result, graph, cfg)
        result["thread_id"] = tid
        result["paused"] = bool(graph.get_state(cfg).next)
        return result


def resume(tid: str, decision: str) -> dict:
    from langgraph.types import Command
    with agent.checkpointer() as saver:
        graph = agent.build_graph(saver)
        cfg = {"configurable": {"thread_id": tid}}
        if not graph.get_state(cfg).next:
            print(f"thread {tid} is not waiting for approval.")
            return {}
        result = graph.invoke(Command(resume=decision), cfg)
        _print_result(tid, result, graph, cfg)
        return result


def pending() -> None:
    with agent.checkpointer() as saver:
        graph = agent.build_graph(saver)
        # Collect ids first: get_state() needs the saver's lock, which list() holds while iterating.
        seen = list(dict.fromkeys(cp.config["configurable"]["thread_id"] for cp in list(saver.list(None))))
        for tid in seen:
            snap = graph.get_state({"configurable": {"thread_id": tid}})
            if snap.next:
                d = snap.values.get("diagnosis", {})
                print(f"{tid}\n   {d.get('failure_type')}: {d.get('root_cause')}")
        if not seen:
            print("no threads")


def failed_tasks() -> list[dict]:
    return json.loads(mcp_client.call_sync("list_failed_tasks", {"limit": 100}))


def main(argv=None) -> None:
    p = argparse.ArgumentParser(prog="oncall_agent.cli")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("scan")
    sub.add_parser("pending")
    for name in ("diagnose", "run-all"):
        sp = sub.add_parser(name)
        if name == "diagnose":
            sp.add_argument("--dag", required=True)
            sp.add_argument("--run", required=True)
            sp.add_argument("--task", required=True)
        sp.add_argument("--classifier", choices=["claude", "heuristic"], default="heuristic")
        sp.add_argument("--auto-approve", action="store_true")
    rp = sub.add_parser("resume")
    rp.add_argument("--thread", required=True)
    rp.add_argument("--decision", choices=["approve", "reject"], required=True)
    a = p.parse_args(argv)

    if a.cmd == "scan":
        for t in failed_tasks():
            print(f"{t['dag_id']:24} {t['dag_run_id']:28} {t['task_id']:22} try={t.get('try_number')}")
    elif a.cmd == "pending":
        pending()
    elif a.cmd == "diagnose":
        diagnose(a.dag, a.run, a.task, a.classifier, a.auto_approve)
    elif a.cmd == "resume":
        resume(a.thread, a.decision)
    elif a.cmd == "run-all":
        tasks = failed_tasks()
        print(f"{len(tasks)} failed task(s)")
        for t in tasks:
            print(f"\n→ {t['dag_id']}.{t['task_id']} {t['dag_run_id']}")
            diagnose(t["dag_id"], t["dag_run_id"], t["task_id"], a.classifier, a.auto_approve)


if __name__ == "__main__":
    sys.exit(main())
