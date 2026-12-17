import json
import os
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request, Response

from .common import Account, Actor, Draft, NAME, STATE, Status, Ticket, TicketId, actor, allowed, compact

app = FastAPI(title="NimbusDesk Domain API")


@contextmanager
def transaction():
    path = Path(os.getenv("NIMBUS_DOMAIN_DB", "/state/domain.sqlite"))
    with closing(sqlite3.connect(path, timeout=8)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("CREATE TABLE IF NOT EXISTS state(space TEXT, kind TEXT, id TEXT, body TEXT, "
                   "operation TEXT, PRIMARY KEY(space,kind,id), UNIQUE(space,operation))")
        yield db


def identity(request):
    if not allowed(request, "NIMBUS_INTERNAL", "x-nimbus-internal"):
        raise HTTPException(403, "Internal API")
    return actor(request)


def seed(db, space):
    for kind, key in (("accounts", "tenant_id"), ("service_statuses", None), ("tickets", "ticket_id")):
        for item in STATE[kind]:
            item_id = item[key] if key else f'{item["service_id"]}/{item["region"]}'
            db.execute("INSERT OR IGNORE INTO state VALUES (?,?,?,?,NULL)", (space, kind, item_id, compact(item)))


def lookup(db, scope, kind, item_id):
    row = db.execute("SELECT body FROM state WHERE space=? AND kind=? AND id=?", (scope, kind, item_id)).fetchone()
    if row is None:
        raise HTTPException(404, "Not found or unavailable")
    return json.loads(row[0])


@app.get("/health")
def health():
    with transaction() as db:
        db.execute("SELECT 1")
    return {"status": "ok"}


@app.post("/seed")
def load(request: Request):
    current = identity(request)
    with transaction() as db:
        seed(db, current.space)
    return {"status": "ok"}


@app.get("/account", response_model=Account)
def account(request: Request):
    current = identity(request)
    with transaction() as db:
        return lookup(db, current.space, "accounts", current.tenant)


@app.get("/status/{service_id}", response_model=Status)
def status(request: Request, service_id: NAME):
    current = identity(request)
    with transaction() as db:
        region = lookup(db, current.space, "accounts", current.tenant)["region"]
        return lookup(db, current.space, "service_statuses", f"{service_id}/{region}")


@app.get("/tickets/{ticket_id}", response_model=Ticket)
def ticket(request: Request, ticket_id: TicketId):
    current = identity(request)
    with transaction() as db:
        item = lookup(db, current.space, "tickets", ticket_id)
    if item["tenant_id"] != current.tenant or (current.role != "operator" and item["user_id"] != current.user):
        raise HTTPException(404, "Not found or unavailable")
    return item


@app.put("/tickets/by-operation/{operation}", response_model=Ticket)
def create(request: Request, operation: NAME, payload: Draft):
    current = identity(request)
    body = payload.model_dump()
    scoped_operation = f"{current.tenant}/{current.user}/{operation}"
    with transaction() as db:
        row = db.execute("SELECT body FROM state WHERE space=? AND operation=?",
                         (current.space, scoped_operation)).fetchone()
        if row:
            item = json.loads(row[0])
            if any(item[key] != value for key, value in body.items()):
                raise HTTPException(409, "Operation payload has changed")
            return item

        number = db.execute("SELECT COALESCE(MAX(CAST(SUBSTR(id,2) AS INT)),500)+1 FROM state "
                            "WHERE space=? AND kind='tickets' AND operation IS NOT NULL",
                            (current.space,)).fetchone()[0]
        ticket_id = f"T{number}"
        item = dict(body, ticket_id=ticket_id, tenant_id=current.tenant, user_id=current.user,
                    status="open", priority="P3")
        db.execute("INSERT INTO state VALUES (?, 'tickets', ?, ?, ?)",
                   (current.space, ticket_id, compact(item), scoped_operation))
    if current.space != "live" and request.headers.get("x-nimbus-fault") == "lost_write_response_once":
        return Response(content=b"", headers={"Content-Length": "256"}, media_type="application/json")
    return item


@app.get("/fixture/tickets")
def effects(request: Request):
    current = identity(request)
    if current.space == "live":
        raise HTTPException(403, "Fixture only")
    with transaction() as db:
        return [json.loads(row[0]) for row in db.execute(
            "SELECT body FROM state WHERE space=? AND operation IS NOT NULL", (current.space,))]
