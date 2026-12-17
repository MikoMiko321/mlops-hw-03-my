import asyncio
import os
import re
from contextlib import asynccontextmanager, aclosing
from pathlib import Path
from time import monotonic
from uuid import uuid4

import anyio
import httpx
import psycopg
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, StreamingResponse
from pydantic import ValidationError
from psycopg.types.json import Jsonb

from .common import (
    CONFIG, DATA, LIMITS, PROMPTS, Account, Actor, Confirm, Draft, Fact, Message, NAME, Service,
    SMALL, Status, Strict, TEXT, Ticket, TicketId, actor, allowed, compact, digest, require_labels, rows,
)
from .model import Failure, Model, check, elapsed
from .retrieval import index_documents, memory, search
from .store import connect, finish, history, initialize, lock_dialog, one, query, save_fact, unlock_dialog

DEFAULT_CONFIG = os.getenv("CONFIG", "baseline")
PROVIDER = os.getenv("PROVIDER", "openai")
BUILD = digest(b"".join(path.read_bytes() for path in sorted(Path(__file__).parent.iterdir())
                       if path.suffix in (".py", ".json", ".sql", ".html")))[:16]
CORPUS = digest((DATA / "knowledge.jsonl").read_bytes())[:16]
POOL = asyncio.Semaphore(LIMITS["parallel"])
SEED_LOCK = asyncio.Lock()


@asynccontextmanager
async def lifespan(app):
    if DEFAULT_CONFIG not in CONFIG["versions"] or PROVIDER not in ("openai", "ollama"):
        raise RuntimeError("Unknown CONFIG or PROVIDER")
    await initialize()
    yield


app = FastAPI(title="NimbusDesk Support", lifespan=lifespan)


class Search(Strict):
    query: TEXT


class GetStatus(Strict):
    service_id: Service


class GetTicket(Strict):
    ticket_id: TicketId


class Remember(Strict):
    memory_key: NAME
    value: SMALL


class Fixture(Strict):
    config: str = "baseline"
    mock: bool = True
    fault: str | None = None


class Document(Strict):
    document_id: NAME
    version: int
    title: SMALL
    text: TEXT
    scope: str = "public"
    tenant_id: NAME | None = None
    status: str = "current"
    source_kind: str = "manual"


TOOLS = {"search_knowledge": Search, "get_account": Strict, "get_service_status": GetStatus,
         "get_ticket": GetTicket, "draft_ticket": Draft, "remember": Remember}


def version(config, backend):
    return {"config": config, "provider": backend, "build": BUILD, "corpus": CORPUS, "prompt": PROMPTS["version"],
            "plan_prompt": CONFIG["versions"][config]["plan_prompt"],
            "tool_schema": digest({name: schema.model_json_schema() for name, schema in
                                   dict(TOOLS, create_ticket=Confirm).items()})[:16],
            "config_digest": digest(CONFIG)[:16]}


def new_trace(config, backend, request_id):
    return dict(version(config, backend), request_id=request_id, spans=[], state="running",
                ttft_ms=None, currency="USD")


async def fixture(db, current):
    if current.space == "live":
        return {"config": DEFAULT_CONFIG, "provider": PROVIDER, "fault": None}
    row = await one(db, "SELECT * FROM fixtures WHERE space=%s", current.space)
    if not row:
        raise HTTPException(404, "Fixture not found")
    return row


def fixture_only(request):
    if not allowed(request, "NIMBUS_FIXTURE", "x-nimbus-fixture"):
        raise HTTPException(403, "Fixture credential required")
    return actor(request)


async def domain(current: Actor, verb, route, schema=None, payload=None, fault=None):
    headers = {"Authorization": f"Bearer {current.token}", "X-Nimbus-Space": current.space,
               "X-Nimbus-Internal": os.environ["NIMBUS_INTERNAL"]}
    if fault:
        headers["X-Nimbus-Fault"] = fault
    try:
        async with httpx.AsyncClient(timeout=LIMITS["tool_timeout"]) as client:
            result = await client.request(verb, os.environ["DOMAIN_URL"] + route, headers=headers, json=payload)
            if result.status_code == 404:
                return {"unavailable": True}
            check(result)
            result = result.json()
            return schema.model_validate(result).model_dump() if schema else result
    except (httpx.RequestError, ValidationError) as error:
        raise Failure("domain_transport" if isinstance(error, httpx.RequestError) else "domain_invalid_result",
                      isinstance(error, httpx.RequestError)) from error


@app.get("/health")
async def health():
    async with connect() as db:
        vector = await one(db, "SELECT extversion FROM pg_extension WHERE extname='vector'")
    try:
        async with httpx.AsyncClient(timeout=2) as client:
            check(await client.get(os.environ["DOMAIN_URL"] + "/health"))
    except (Failure, httpx.RequestError) as error:
        raise HTTPException(503, "Domain API unavailable") from error
    return dict(status="ok", postgres="ok", vector=vector["extversion"], domain="ok",
                **version(DEFAULT_CONFIG, PROVIDER))


@app.get("/health/llm")
async def model_health():
    try:
        return await Model(PROVIDER, {"spans": []}).availability()
    except (Failure, httpx.RequestError) as error:
        return {"status": "unavailable", "reason": getattr(error, "code", "transport"), "provider": PROVIDER}


@app.post("/admin/seed")
async def seed(request: Request):
    current = fixture_only(request)
    async with SEED_LOCK, connect() as db:
        try:
            await domain(current, "POST", "/seed")
            model = Model(PROVIDER, {"spans": []})
            return await index_documents(db, "global", rows(DATA / "knowledge.jsonl"), model)
        except Failure as error:
            raise HTTPException(503, error.code) from error


@app.post("/fixtures", status_code=201)
async def create_fixture(request: Request, payload: Fixture):
    current = fixture_only(request)
    if current.space == "live" or payload.config not in CONFIG["versions"]:
        raise HTTPException(422, "Fixture needs a fresh namespace and valid configuration")
    backend = "mock" if payload.mock else PROVIDER
    async with connect() as db, db.transaction():
        created = await one(db, "INSERT INTO fixtures VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING space",
                            current.space, payload.config, backend, payload.fault)
        if not created:
            raise HTTPException(409, "Fixture already exists")
        await domain(current, "POST", "/seed")
        if payload.mock:
            await index_documents(db, current.space, rows(DATA / "knowledge.jsonl"), Model(backend, {"spans": []}))
    return version(payload.config, backend)


@app.get("/fixtures/state")
async def inspect_fixture(request: Request):
    current = fixture_only(request)
    async with connect() as db:
        await fixture(db, current)
        if current.space == "live":
            raise HTTPException(403, "Fixture only")
        tickets = await domain(current, "GET", "/fixture/tickets")
        proposals = await query(db, "SELECT id,dialog,owner,state,body FROM proposals WHERE space=%s", current.space)
        facts = await query(db, "SELECT owner,key,version,value,deleted FROM facts WHERE space=%s", current.space)
    return dict(tickets=tickets, proposals=proposals, facts=facts)


@app.post("/fixtures/document")
async def update_document(request: Request, payload: Document):
    current = fixture_only(request)
    async with connect() as db:
        settings = await fixture(db, current)
        if settings["provider"] != "mock" or payload.scope not in ("public", "tenant", "operator"):
            raise HTTPException(403, "Mock corpus only")
        return await index_documents(db, current.space, [payload.model_dump()], Model("mock", {"spans": []}))


def frame(kind, data):
    return f"event: {kind}\ndata: {compact(data)}\n\n"


def safe_snapshot(context):
    return dict(
        query_chars=len(context["text"]), history=[{"role": row["role"], "chars": len(row["content"])}
                                                  for row in context["history"]],
        memory=[{"key_digest": digest(item["key"])[:12], "value_chars": len(item["value"])} for item in context["memory"]],
        sources=[{"citation": row["citation"], **({"text": row["text"]} if row["public"] else {"scope": "restricted"})}
                 for row in context["sources"]],
        tools=[{"name": item["tool"], "result": {k: v for k, v in (item.get("result") or {}).items()
                                               if k in {"status", "plan", "region", "service_id", "incident_id",
                                                        "unavailable", "storage_used_gib", "storage_limit_gib"}}}
               for item in context["tools"]],
        draft=bool(context.get("draft")),
    )


def fit(context):
    while len(compact(context).encode()) > LIMITS["input_bytes"] - 3000:
        if context["history"]:
            context["history"].pop(0)
        elif context["memory"]:
            context["memory"].pop()
        elif context["sources"]:
            context["sources"].pop()
        else:
            raise Failure("input_budget")


async def execute(db, current, model, text, planned, trace):
    if not isinstance(planned, dict) or not isinstance(planned.get("calls"), list):
        raise Failure("invalid_plan")
    calls = planned["calls"]
    tool_names = [call.get("name") for call in calls if isinstance(call, dict)]
    if "get_service_status" in tool_names and "get_account" not in tool_names:
        calls = [{"name": "get_account", "arguments": {}}] + calls
    if len(calls) > min(LIMITS["steps"], LIMITS["tools"]):
        raise Failure("step_budget")
    seen = set()
    results, evidence = [], []
    draft, remembered = None, None
    for call in calls:
        if not isinstance(call, dict):
            raise Failure("invalid_tool")
        name = call.get("name")
        span = {"stage": "tool", "tool": str(name)[:64], "state": "error"}
        trace["spans"].append(span)
        start = monotonic()
        try:
            if not isinstance(name, str) or name not in TOOLS:
                raise Failure("invalid_tool")
            if model.mock and "arguments" not in call:
                args = {key: value for key, value in call.items() if key != "name" and value is not None}
            else:
                if set(call) != {"name", "arguments"}:
                    raise Failure("invalid_tool_arguments")
                args = call["arguments"]
            validated = TOOLS[name].model_validate(args).model_dump()
            key = (name, compact(validated))
            if key in seen:
                raise Failure("repeated_tool")
            seen.add(key)
            if model.fault == "domain_503" and name in ("get_account", "get_service_status", "get_ticket"):
                raise Failure("upstream_503")
            match name:
                case "search_knowledge":
                    found = await search(db, current, model, validated["query"], CONFIG["versions"][trace["config"]], trace)
                    evidence.extend(row for row in found if row["citation"] not in {item["citation"] for item in evidence})
                    result = {"source_count": len(found)}
                case "get_account":
                    result = await domain(current, "GET", "/account", Account)
                case "get_service_status":
                    service_id = validated["service_id"]
                    span["service_id"] = service_id
                    result = await domain(current, "GET", f"/status/{service_id}", Status)
                case "get_ticket":
                    ticket_id = validated["ticket_id"]
                    span["ticket_id"] = ticket_id
                    result = await domain(current, "GET", f"/tickets/{ticket_id}", Ticket)
                case "draft_ticket":
                    draft = {"id": uuid4().hex, "body": validated}
                    result = {"prepared": True}
                case "remember":
                    if not re.match(r"(?iu)^\s*(запомни\b|сохрани\b|remember\b)", text):
                        raise Failure("explicit_memory_required")
                    value = validated["value"]
                    vector, = await model.embed([f'{validated["memory_key"]}: {value}'], "memory_write")
                    remembered = (validated["memory_key"], value, vector)
                    result = {"saved_on_completion": True}
            span.update(state="denied_or_missing" if result.get("unavailable") else "ok")
            results.append({"tool": name, "result": result})
        except ValidationError as error:
            span["error"] = "invalid_tool_arguments"
            raise Failure("invalid_tool_arguments") from error
        except Failure as error:
            span["error"] = error.code
            raise
        finally:
            span["ms"] = elapsed(start)
    return results, evidence[:LIMITS["top_k"]], draft, remembered


@app.post("/dialogs/{dialog}/messages")
async def reply(request: Request, dialog: NAME, payload: Message):
    current = actor(request)
    start = monotonic()

    async def stream():
        request_id = uuid4().hex
        async with connect() as db:
            locked = False
            try:
                await lock_dialog(db, current, dialog)
                locked = True
                settings = await fixture(db, current)
                trace = new_trace(settings["config"], settings["provider"], request_id)
                previous = await one(db, "SELECT id,state,payload,answer,trace FROM requests WHERE "
                                         "space=%s AND owner=%s AND dialog=%s AND key=%s",
                                     current.space, current.user, dialog, payload.idempotency_key)
                fingerprint = digest(payload.text)
                if previous:
                    if previous["payload"] != fingerprint or previous["state"] != "completed":
                        yield frame("error", {"code": "idempotency_conflict", "state": previous["state"],
                                              "request_id": previous["id"]})
                    else:
                        yield frame("meta", {"request_id": previous["id"], "replay": True})
                        yield frame("text", {"text": previous["answer"]})
                        saved_trace = previous["trace"] or {}
                        proposal = None
                        if proposal_id := saved_trace.get("proposal_id"):
                            row = await one(db, "SELECT id,body FROM proposals WHERE space=%s AND id=%s",
                                            current.space, proposal_id)
                            proposal = row
                        yield frame("done", {"request_id": previous["id"], "proposal": proposal,
                                             "sources": saved_trace.get("sources", []),
                                             "replay": True, "state": "completed"})
                    return
                await db.execute("INSERT INTO requests (space,id,owner,dialog,key,payload,config) "
                                 "VALUES (%s,%s,%s,%s,%s,%s,%s)",
                                 (current.space, request_id, current.user, dialog, payload.idempotency_key,
                                  fingerprint, settings["config"]))
                yield frame("meta", {"request_id": request_id, "config": settings["config"]})
                model = Model(settings["provider"], trace, settings["fault"])
                state, error, answer, draft = "cancelled", None, "", None
                try:
                    async with asyncio.timeout(max(0.01, LIMITS["seconds"] - (monotonic() - start))), POOL:
                        before_history = monotonic()
                        previous_messages = await history(db, current, dialog)
                        proposal = await one(db, "SELECT body FROM proposals WHERE space=%s AND dialog=%s AND state='pending'",
                                             current.space, dialog)
                        trace["spans"].append({"stage": "history", "messages": len(previous_messages),
                                               "ms": elapsed(before_history)})
                        plan = await model.plan({"text": payload.text, "history": [
                            row["content"][:360] for row in previous_messages[-4:] if row["role"] == "user"],
                            "draft": proposal["body"] if proposal else None})
                        tools, sources, draft, remembered = await execute(db, current, model, payload.text, plan, trace)
                        facts = await memory(db, current, model, payload.text, trace)
                        context = dict(text=payload.text, tools=tools, sources=sources, memory=facts,
                                       history=previous_messages, draft=draft["body"] if draft else None)
                        fit(context)
                        trace["context"] = safe_snapshot(context)
                        async with aclosing(model.complete("answer", context)) as parts:
                            async for part in parts:
                                answer += part
                                if trace["ttft_ms"] is None and part.strip():
                                    trace["ttft_ms"] = elapsed(start)
                                yield frame("text", {"text": part})
                        if not answer.strip():
                            raise Failure("empty_answer")
                        trace["sources"] = sorted(set(require_labels(answer)) &
                                                  {item["citation"] for item in context["sources"]})
                        trace["proposal_id"] = draft["id"] if draft else None
                        trace.update(state="completed", total_ms=elapsed(start))
                        persist = monotonic()
                        async with db.transaction():
                            if remembered:
                                key, value, vector = remembered
                                await save_fact(db, current, key, value, model.index, vector)
                            await finish(db, current, dialog, request_id, "completed", answer, trace, payload.text, draft)
                            trace["spans"].append({"stage": "persist", "ms": elapsed(persist)})
                            trace["total_ms"] = elapsed(start)
                            await db.execute("UPDATE requests SET trace=%s WHERE space=%s AND id=%s",
                                             (Jsonb(trace), current.space, request_id))
                        state = "completed"
                except (Failure, TimeoutError, psycopg.Error, HTTPException, ValueError) as exc:
                    state = "error"
                    error = getattr(exc, "code", getattr(exc, "detail", None)) or (
                        "request_timeout" if isinstance(exc, TimeoutError) else
                        "database_unavailable" if isinstance(exc, psycopg.Error) else "invalid_upstream")
                finally:
                    if state != "completed":
                        trace.update(state=state, error=error, total_ms=elapsed(start))
                        trace.pop("proposal_id", None)
                        with anyio.CancelScope(shield=True):
                            await finish(db, current, dialog, request_id, state, None, trace)
                if state == "completed":
                    yield frame("done", {"request_id": request_id, "state": state, "sources": trace["sources"],
                                         "proposal": draft})
                else:
                    yield frame("error", {"request_id": request_id, "state": state, "code": error})
            except HTTPException as exc:
                yield frame("error", {"state": "conflict" if exc.status_code == 409 else "error",
                                      "code": exc.detail, "status": exc.status_code})
            finally:
                if locked:
                    with anyio.CancelScope(shield=True):
                        await unlock_dialog(db, current, dialog)

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.post("/dialogs/{dialog}/confirm")
async def confirm(request: Request, dialog: NAME, payload: Confirm):
    current = actor(request)
    start = monotonic()
    async with connect() as db:
        await lock_dialog(db, current, dialog)
        try:
            settings = await fixture(db, current)
            prior = await one(db, "SELECT id FROM proposals WHERE space=%s AND owner=%s AND dialog=%s "
                                  "AND confirmation_key=%s", current.space, current.user, dialog, payload.idempotency_key)
            row = await one(db, "SELECT * FROM proposals WHERE space=%s AND owner=%s AND dialog=%s AND id=%s",
                            current.space, current.user, dialog, payload.proposal_id)
            if not row or row["state"] == "superseded" or (prior and prior["id"] != row["id"]):
                raise HTTPException(409, "Proposal is stale, unavailable or conflicts with the key")
            if row["ticket"]:
                return {"ticket": row["ticket"], "replayed": True}
            if row["confirmation_key"] and row["confirmation_key"] != payload.idempotency_key:
                raise HTTPException(409, "Retry with the original confirmation key")
            await db.execute("UPDATE proposals SET state='submitting',confirmation_key=%s WHERE space=%s AND id=%s",
                             (payload.idempotency_key, current.space, row["id"]))
            request_id = uuid4().hex
            trace = new_trace(settings["config"], settings["provider"], request_id)
            await db.execute("INSERT INTO requests (space,id,owner,dialog,key,payload,config) "
                             "VALUES (%s,%s,%s,%s,%s,%s,%s)",
                             (current.space, request_id, current.user, dialog, "confirm/" + request_id,
                              digest(row["body"]), settings["config"]))
            ticket, problem = None, None
            try:
                async with asyncio.timeout(LIMITS["seconds"]):
                    for turn in range(LIMITS["retries"] + 1):
                        span = {"stage": "tool", "tool": "create_ticket", "retry": turn, "state": "error"}
                        trace["spans"].append(span)
                        before = monotonic()
                        try:
                            created = await domain(current, "PUT", f'/tickets/by-operation/{row["id"]}', Ticket,
                                                   row["body"], settings["fault"])
                            if created.get("unavailable"):
                                raise Failure("ticket_write_unavailable")
                            ticket = created
                            span.update(state="ok", ticket_id=ticket["ticket_id"])
                            break
                        except Failure as exc:
                            span["error"] = exc.code
                            if not exc.retryable or turn >= LIMITS["retries"]:
                                raise
                            await asyncio.sleep(0.2)
                        finally:
                            span["ms"] = elapsed(before)
            except (Failure, TimeoutError) as exc:
                problem = getattr(exc, "code", "request_timeout")
            finally:
                state = "completed" if ticket else ("error" if problem else "cancelled")
                trace.update(state=state, error=problem, total_ms=elapsed(start))
                with anyio.CancelScope(shield=True):
                    async with db.transaction():
                        if ticket:
                            await db.execute("UPDATE proposals SET state='created',ticket=%s WHERE space=%s AND id=%s",
                                             (Jsonb(ticket), current.space, row["id"]))
                        await finish(db, current, dialog, request_id, state, None, trace)
            if not ticket:
                raise HTTPException(503, {"code": problem, "request_id": request_id})
            return {"ticket": ticket, "replayed": False, "request_id": request_id}
        finally:
            with anyio.CancelScope(shield=True):
                await unlock_dialog(db, current, dialog)


@app.put("/memory/{key}")
async def put_memory(request: Request, key: NAME, payload: Fact):
    current = actor(request)
    async with connect() as db:
        settings = await fixture(db, current)
        model = Model(settings["provider"], {"spans": []})
        try:
            vector, = await model.embed([f"{key}: {payload.value}"], "memory_write")
        except Failure as error:
            raise HTTPException(503, error.code) from error
        return await save_fact(db, current, key, payload.value, model.index, vector)


@app.delete("/memory/{key}")
async def delete_memory(request: Request, key: NAME):
    current = actor(request)
    async with connect() as db:
        await fixture(db, current)
        return await save_fact(db, current, key, None, "", None)


@app.post("/memory/reindex")
async def reindex_memory(request: Request):
    current = actor(request)
    async with connect() as db:
        settings = await fixture(db, current)
        model = Model(settings["provider"], {"spans": []})
        facts = await query(db, "SELECT id,key,version,value FROM facts WHERE space=%s AND owner=%s AND NOT deleted",
                            current.space, current.user)
        vectors = await model.embed([f'{fact["key"]}: {fact["value"]}' for fact in facts],
                                    "memory_rebuild") if facts else []
        async with db.transaction():
            await db.execute("SELECT id FROM facts WHERE space=%s AND owner=%s FOR UPDATE",
                             (current.space, current.user))
            await db.execute("DELETE FROM fact_vectors v WHERE v.space=%s AND v.owner=%s AND NOT EXISTS "
                             "(SELECT 1 FROM facts f WHERE f.space=v.space AND f.owner=v.owner AND f.id=v.id "
                             "AND f.version=v.version AND NOT f.deleted)", (current.space, current.user))
            for fact, vector in zip(facts, vectors, strict=True):
                await db.execute("INSERT INTO fact_vectors SELECT %s,%s,id,version,%s::vector,%s FROM facts "
                                 "WHERE space=%s AND owner=%s AND id=%s AND version=%s AND NOT deleted "
                                 "ON CONFLICT DO NOTHING",
                                 (current.space, current.user, str(vector), model.index, current.space, current.user,
                                  fact["id"], fact["version"]))
        return {"scanned": len(facts), "embedder": model.index}


@app.get("/traces/{request_id}")
async def get_trace(request: Request, request_id: NAME):
    current = actor(request)
    async with connect() as db:
        row = await one(db, "SELECT state,trace FROM requests WHERE space=%s AND owner=%s AND id=%s",
                        current.space, current.user, request_id)
        if not row:
            raise HTTPException(404, "Request not found")
        return row["trace"] or {"request_id": request_id, "state": row["state"]}


@app.get("/dialogs/{dialog}/history")
async def get_history(request: Request, dialog: NAME):
    current = actor(request)
    async with connect() as db:
        row = await one(db, "SELECT owner FROM dialogs WHERE space=%s AND id=%s", current.space, dialog)
        if not row or row["owner"] != current.user:
            raise HTTPException(404, "Dialog not found")
        return await history(db, current, dialog)


@app.get("/viewer", response_class=HTMLResponse)
async def viewer():
    return Path(__file__).with_name("viewer.html").read_text()
