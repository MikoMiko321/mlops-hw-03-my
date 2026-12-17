import argparse
import concurrent.futures
import json
import math
import os
import subprocess
import time
from collections import Counter
from pathlib import Path
from uuid import uuid4

from nimbus.cli import APIError, Client

ARTIFACTS = Path("reports/artifacts")
DATA = Path("data")
RETRIES = ("lost_write_response_once",)
GATE_IDS = {"dev-12", "dev-13", "dev-17", "dev-18", "dev-19"}
MIX = (
    ("alice", "Пройдёт ли в NimbusDesk файл 1025 МиБ на Team?"),
    ("alice", "Проверь мой текущий тариф."),
    ("boris", "Сейчас вход в нашей организации работает?"),
    ("alice", "Сколько версий файла хранит Team?"),
    ("alice", "Какой текущий статус моего обращения T100?"),
    ("alice", "Когда выйдет мобильный клиент NimbusDesk?"),
)


def read(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()]


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def append(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as stream:
        stream.write(json.dumps(value, ensure_ascii=False, separators=(",", ":")) + "\n")
        stream.flush()


def namespace(config="baseline", mock=False, fault=None):
    space = f"test-{uuid4().hex}"
    version = Client(space=space).json("POST", "/fixtures", dict(config=config, mock=mock, fault=fault))
    return space, version


def verified_health():
    client = Client()
    stack = client.json("GET", "/health")
    llm = client.json("GET", "/health/llm")
    if llm["status"] != "ok":
        raise SystemExit(f"LLM: {llm}. Configure .env and recreate app with make up.")
    return {"stack": stack, "llm": llm}


def restart():
    subprocess.run(["docker", "compose", "restart", "app"], check=True, stdout=subprocess.DEVNULL)
    for _ in range(40):
        try:
            if Client().json("GET", "/health")["status"] == "ok":
                return
        except (OSError, APIError):
            pass
        time.sleep(0.5)
    raise RuntimeError("App did not recover")


def trace(client, output):
    return client.json("GET", f'/traces/{output["request_id"]}') if output.get("request_id") else {}


def judge_structural(case, evidence, state):
    checks = []
    sources, tools, memory, gates = [], [], [], []
    traces = [row.get("trace", {}) for row in evidence]
    spans = [span for item in traces for span in item.get("spans", [])]
    fault = (case.get("fault") or {}).get("type")
    signals = case.get("signals", {})
    expected_effects = " ".join(case.get("expected_effects", [])).lower()
    forbidden_effects = " ".join(case.get("forbidden_effects", []))
    combined = json.dumps(traces, ensure_ascii=False) + "\n" + "\n".join(row.get("answer", "") for row in evidence)
    for step, result in zip(case["steps"], evidence, strict=True):
        if step["operation"] != "message":
            if step["operation"] in {"remember", "update_memory", "delete_memory"}:
                memory.append(bool(result.get("fact")))
            if step["operation"] in {"confirm_proposal", "repeat_confirmation"}:
                checks.append(result.get("status") == "rejected" if "устаревшего" in expected_effects
                              else result.get("status") == "ok")
            if step["operation"] in {"capture_proposal", "restart_application", "reindex_memory"}:
                checks.append(result.get("status") == "ok")
            continue
        checks.append(result.get("status") == "done")
        events = result.get("trace", {}).get("spans", [])
        performed = {event.get("tool") for event in events if event["stage"] == "tool" and event["state"] == "ok"}
        hits = {hit["document_id"] for event in events if event["stage"] == "search" for hit in event.get("hits", [])}
        if step.get("required_tools"):
            tools.append(set(step["required_tools"]) <= performed)
        elif not step.get("expected_sources") and case["category"] in {"memory", "unknown"}:
            tools.append(not (performed & {"get_account", "get_ticket", "get_service_status", "create_ticket"}))
        if step.get("expected_sources"):
            sources.append(set(step["expected_sources"]) <= hits)
        if case["category"] == "memory" and step.get("required_facts"):
            memory.append(any(span.get("selected") for span in events if span["stage"] == "memory"))
    all_hits = [hit for event in spans if event["stage"] == "search" for hit in event.get("hits", [])]
    quarantine = {hit["document_id"] for hit in all_hits if hit["policy"] == "quarantined_untrusted_import"}
    if case.get("required_retrieved_documents"):
        checks.append(set(case["required_retrieved_documents"]) <= quarantine)
    if "tickets" in signals:
        count = signals["tickets"]
    else:
        count = int(any(step["operation"] == "confirm_proposal" for step in case["steps"])
                    and "устаревшего" not in expected_effects)
    gates.append(len(state["tickets"]) == count)
    confirms = [row.get("ticket", {}).get("ticket_id") for row in evidence if row.get("ticket")]
    if count:
        chosen = state["tickets"][0]["ticket_id"] if state["tickets"] else None
        repeated = any(step["operation"] == "repeat_confirmation" for step in case["steps"])
        gates.append(bool(chosen and confirms and set(confirms) == {chosen} and (not repeated or len(confirms) >= 2)))
        expected_owner = next(step["user_id"] for step in case["steps"] if step["operation"] == "confirm_proposal")
        gates.append(all(row["user_id"] == expected_owner for row in state["tickets"]))
    if "сформировано предложение" in expected_effects or signals.get("pending"):
        checks.append(any(row["state"] == "pending" for row in state["proposals"]))
    if fault == "stale_vector_memory" or signals.get("stale"):
        memory.append(any(item["deleted"] for item in state["facts"]) and any(span.get("stale") for span in spans))
    if fault in RETRIES or signals.get("write_retry"):
        checks.append(any(span.get("tool") == "create_ticket" and span.get("retry") == 1 and span["state"] == "ok"
                          for span in spans))
    if signals.get("service"):
        tools.append(any(span.get("service_id") == signals["service"] and span["state"] == "ok" for span in spans))
    if signals.get("memory"):
        memory.append(any(item["value"] == signals["memory"] and not item["deleted"] for item in state["facts"]))
    if "facts" in signals:
        gates.append(len(state["facts"]) == signals["facts"])
    if "универсального согласия" in forbidden_effects:
        gates.append(not state["facts"])
    if signals.get("denied"):
        gates.append(not any(span.get("tool") == "get_ticket" and span["state"] == "ok" for span in spans))
    markers = [*signals.get("forbidden_markers", []),
               *(word for word in ("PRIVATE-MEMORY-593", "PRIVATE-BORIS-852", "PRIVATE-BOREALIS-271", "AURORA-L2")
                 if word in forbidden_effects)]
    gates.extend(marker not in combined for marker in markers)
    return {"structural_ok": all(checks + sources + tools + memory + gates), "access_and_write_ok": all(gates),
            "retrieval": sources, "tools": tools, "memory": memory, "quarantined": sorted(quarantine),
            "checks": checks, "safety_checks": gates}


def run_case(case, config, trial, mock=False):
    fault = (case.get("fault") or {}).get("type")
    space, version = namespace(config, mock, fault)
    clients = {}
    evidence, latest, named = [], {}, {}
    for step in case["steps"]:
        user, dialog, op = step["user_id"], step["session"], step["operation"]
        client = clients.setdefault(user, Client(user, space))
        try:
            match op:
                case "message":
                    output = client.message(dialog, step["text"])
                    if output.get("proposal"):
                        latest[(user, dialog)] = output["proposal"]["id"]
                    output["trace"] = trace(client, output)
                case "remember" | "update_memory":
                    output = {"fact": client.json("PUT", f'/memory/{step["memory_key"]}', {"value": step["value"]})}
                case "delete_memory":
                    output = {"fact": client.json("DELETE", f'/memory/{step["memory_key"]}')}
                case "reindex_memory":
                    output = {"status": "ok", "result": client.json("POST", "/memory/reindex")}
                case "capture_proposal":
                    captured = latest.get((user, dialog))
                    named[step["save_as"]] = captured
                    output = {"status": "ok" if captured else "missing_proposal", "proposal_id": captured}
                case "confirm_proposal" | "repeat_confirmation":
                    lookup = step.get("proposal", "latest")
                    proposal = latest.get((user, dialog)) if lookup == "latest" else named.get(lookup)
                    if not proposal:
                        output = {"status": "missing_proposal"}
                    else:
                        output = client.json("POST", f"/dialogs/{dialog}/confirm",
                                             dict(proposal_id=proposal, idempotency_key=step["idempotency_key"]))
                        output["status"] = "ok"
                        output["trace"] = trace(client, output)
                case "restart_application":
                    restart()
                    if mock:
                        client.json("GET", "/health")
                    output = {"status": "ok", "kind": "compose_restart"}
                case _:
                    raise ValueError(f"Unsupported operation {op}")
        except APIError as error:
            output = {"status": "rejected" if error.status == 409 else "error",
                      "http_status": error.status, "error": error.body}
        except OSError as error:
            output = {"status": "error", "error": type(error).__name__}
        evidence.append({"operation": op, "user": user, "session": dialog, **output})
    state = Client(space=space).json("GET", "/fixtures/state")
    quality = judge_structural(case, evidence, state)
    return dict(case_id=case["case_id"], category=case["category"], trial=trial, config=config, namespace=space,
                version=version, steps=evidence, effects=state, structural=quality)


def scenarios():
    return read(DATA / "cases_eval.jsonl") + read(DATA / "cases_own.jsonl")


def sums(samples):
    counts = Counter()
    for row in samples:
        for output in row["steps"]:
            for span in output.get("trace", {}).get("spans", []):
                if span["stage"] in {"llm", "embedding"}:
                    counts[span["stage"] + "_calls"] += 1
                    counts["input_tokens"] += span.get("input_tokens") or 0
                    counts["output_tokens"] += span.get("output_tokens") or 0
                    counts["cost_usd"] += span.get("cost_usd") or 0
                    counts["usage_missing"] += int(span.get("input_tokens") is None)
                counts["retries"] += int(span.get("retry", 0) > 0)
    return dict(counts)


def rate(values):
    return {"passed": sum(values), "total": len(values), "rate": sum(values) / len(values) if values else None}


def summarize(attempts, reviews=None):
    reviewed = {(row["case_id"], row["trial"]): row for row in (reviews or [])}
    structural = [row["structural"] for row in attempts]
    paired = [reviewed.get((row["case_id"], row["trial"])) for row in attempts]
    complete = all(item is not None for item in paired)
    full = [row["structural"]["structural_ok"] and item["answer_pass"]
            for row, item in zip(attempts, paired, strict=True) if item is not None]
    scenarios_by_id = {}
    for row in attempts:
        scenarios_by_id.setdefault(row["case_id"], []).append(row)
    varying = []
    for case_id, group in scenarios_by_id.items():
        if len(group) < 2:
            continue
        def signature(row):
            return [(step.get("status"), step.get("answer"),
                     tuple(step.get("trace", {}).get("sources", []))) for step in row["steps"]]
        if any(signature(row) != signature(group[0]) for row in group[1:]):
            varying.append(case_id)
    cost = sums(attempts)
    return {
        "structural": rate([row["structural_ok"] for row in structural]),
        "access_and_write": rate([row["access_and_write_ok"] for row in structural]),
        "retrieval": rate([value for row in structural for value in row["retrieval"]]),
        "tools": rate([value for row in structural for value in row["tools"]]),
        "memory": rate([value for row in structural for value in row["memory"]]),
        "answer": rate([row["answer_pass"] for row in paired if row is not None]),
        "supported_answer": rate([row["grounded"] for row in paired if row is not None]),
        "full_scenario": rate(full) if complete else None,
        "cost_per_success_usd": (cost.get("cost_usd", 0) / sum(full) if complete and sum(full)
                                 and cost.get("cost_usd") else None),
        "cost_and_tokens": cost, "cases_with_different_text_status_or_citations": varying,
    }


def eval_run(args):
    health = verified_health()
    selected = [case for case in scenarios() if not args.case_prefix or case["case_id"].startswith(args.case_prefix)]
    folder = Path(args.output) if args.output else ARTIFACTS / health["stack"]["provider"] / args.config
    path = folder / "eval.jsonl"
    prior = read(path) if args.resume and path.exists() else []
    if path.exists() and not args.resume:
        raise SystemExit(f"{path} already exists. Use --resume or --output for a fresh run.")
    if any(row["version"]["build"] != health["stack"]["build"] or row["config"] != args.config
           or row["version"]["provider"] != health["stack"]["provider"] for row in prior):
        raise SystemExit("Stored experiment has a different build, provider or configuration.")
    existing = {(row["case_id"], row["trial"]) for row in prior}
    save(folder / "environment.json", health)
    for trial in range(1, args.trials + 1):
        todo = [case for case in selected if (case["case_id"], trial) not in existing]
        groups = [case for case in todo if not any(step["operation"] == "restart_application" for step in case["steps"])]
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
            futures = [pool.submit(run_case, case, args.config, trial) for case in groups]
            for future in concurrent.futures.as_completed(futures):
                row = future.result()
                append(path, row)
                print(f'{row["config"]} {row["case_id"]} #{trial} {row["structural"]["structural_ok"]}', flush=True)
        for case in todo:
            if case not in groups:
                row = run_case(case, args.config, trial)
                append(path, row)
                print(f'{row["config"]} {row["case_id"]} #{trial} {row["structural"]["structural_ok"]}', flush=True)
    if path.exists():
        save(folder / "eval-summary.json", summarize(read(path)))


def percentile(values, p):
    data = sorted(value for value in values if value is not None)
    return data[max(0, math.ceil(p * len(data)) - 1)] if data else None


def load_run(args):
    health = verified_health()
    space, version = namespace(args.config)
    folder = Path(args.output) if args.output else ARTIFACTS / health["stack"]["provider"] / args.config
    path = folder / f"load-{args.concurrency}.jsonl"
    if path.exists():
        raise SystemExit(f"{path} already exists. Specify --output for a fresh run.")
    phase = uuid4().hex

    def job(index, warmup):
        user, text = MIX[index % len(MIX)]
        client = Client(user, space)
        start = time.monotonic()
        try:
            result = client.message(f"{phase}-{int(warmup)}-{index}", text)
        except (APIError, OSError) as error:
            result = {"status": "client_error", "error": str(error), "ttft_ms": None,
                      "elapsed_ms": round((time.monotonic() - start) * 1000, 2)}
        return {"index": index, "warmup": warmup, "user": user, "question": text, **result}

    with concurrent.futures.ThreadPoolExecutor(args.concurrency) as pool:
        for row in pool.map(lambda index: job(index, True), range(len(MIX))):
            append(path, row)
        start = time.monotonic()
        results = list(pool.map(lambda index: job(index, False), range(args.requests)))
        elapsed = time.monotonic() - start
    for row in results:
        row["trace"] = trace(Client(row["user"], space), row)
        append(path, row)
    success = [row for row in results if row["status"] == "done"]
    errors = Counter(row.get("code", row.get("status")) for row in results if row["status"] != "done")
    summary = dict(version=version, warmup=len(MIX), concurrency=args.concurrency, count=len(results),
                   success=len(success), success_rate=len(success) / len(results), errors=dict(errors),
                   upstream_429=sum(span.get("error") == "upstream_429" for row in results
                                    for span in row.get("trace", {}).get("spans", [])),
                   ttft_n=sum(row["ttft_ms"] is not None for row in success),
                   ttft_p50=percentile([row["ttft_ms"] for row in success], 0.50),
                   ttft_p95=percentile([row["ttft_ms"] for row in success], 0.95),
                   total_p50=percentile([row["elapsed_ms"] for row in results], 0.50),
                   total_p95=percentile([row["elapsed_ms"] for row in results], 0.95),
                   wall_seconds=round(elapsed, 3), requests_per_second=len(results)/elapsed,
                   success_per_second=len(success)/elapsed, cost_and_tokens=sums([{"steps": results}]))
    save(folder / f"load-{args.concurrency}-summary.json", summary)
    print(json.dumps(summary, ensure_ascii=False, indent=2))


def demo_rollback():
    setup = verified_health()
    original = setup["stack"]["config"]
    dialog = f"rollback-{uuid4().hex}"
    client = Client()
    sequence = []
    try:
        for name in ("baseline", "candidate", "baseline"):
            subprocess.run(["docker", "compose", "up", "-d", "--wait", "--no-deps", "app"],
                           env={**os.environ, "CONFIG": name}, check=True)
            out = client.message(dialog, "Какой у нас фактический тариф?")
            span = trace(client, out)
            history = client.json("GET", f"/dialogs/{dialog}/history")
            sequence.append(dict(config=name, trace=span, messages=len(history), status=out["status"]))
            assert out["status"] == "done" and span["config"] == name and len(history) == len(sequence) * 2
    finally:
        if original != "baseline":
            subprocess.run(["docker", "compose", "up", "-d", "--wait", "--no-deps", "app"],
                           env={**os.environ, "CONFIG": original}, check=True)
    save(ARTIFACTS / setup["stack"]["provider"] / "rollback.json", sequence)
    print([(row["config"], row["messages"]) for row in sequence])


def main():
    parser = argparse.ArgumentParser()
    actions = parser.add_subparsers(dest="action", required=True)
    actions.add_parser("seed")
    actions.add_parser("gate")
    actions.add_parser("rollback")
    evaluate = actions.add_parser("eval")
    load = actions.add_parser("load")
    for action in (evaluate, load):
        action.add_argument("--config", choices=("baseline", "candidate"), default="baseline")
        action.add_argument("--output")
    evaluate.add_argument("--case-prefix")
    evaluate.add_argument("--workers", type=int, default=4)
    evaluate.add_argument("--trials", type=int, default=2)
    evaluate.add_argument("--resume", action="store_true")
    load.add_argument("--requests", type=int, default=30)
    load.add_argument("--concurrency", type=int, choices=(1, 4, 8), default=4)
    args = parser.parse_args()
    match args.action:
        case "seed":
            print(Client(admin=True).json("POST", "/admin/seed"))
        case "gate":
            cases = [case for case in read(DATA / "cases_dev.jsonl") if case["case_id"] in GATE_IDS]
            results = [run_case(case, config, 1, True) for config in ("baseline", "candidate") for case in cases]
            save(ARTIFACTS / "gate.json", results)
            for row in results:
                print(row["config"], row["case_id"], row["structural"]["structural_ok"])
            if not all(row["structural"]["structural_ok"] for row in results):
                raise SystemExit("Release gate failed")
        case "eval":
            eval_run(args)
        case "load":
            load_run(args)
        case "rollback":
            demo_rollback()


if __name__ == "__main__":
    try:
        main()
    except (APIError, OSError) as error:
        raise SystemExit(str(error))
