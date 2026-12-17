import hashlib
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from secrets import compare_digest

from fastapi import HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, StringConstraints
from typing import Annotated, Literal

DATA = Path("data")
CONFIG = json.loads(Path(__file__).with_name("config.json").read_text())
LIMITS = CONFIG["limits"]
PROMPTS = json.loads(Path(__file__).with_name("prompts.json").read_text())
STATE = json.loads((DATA / "service_state.json").read_text())
IDENTITIES = {item["user_id"]: item for item in STATE["identities"]}
SERVICES = {item["service_id"] for item in STATE["service_statuses"]}
NAME = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}$")]
TEXT = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=1800)]
SMALL = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=160)]
Service = Literal["upload", "auth", "search"]
TicketId = Annotated[str, StringConstraints(pattern=r"^T[0-9]{1,16}$")]


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class Message(Strict):
    text: TEXT
    idempotency_key: NAME


class Draft(Strict):
    service_id: Service
    subject: SMALL
    description: TEXT


class Confirm(Strict):
    proposal_id: NAME
    idempotency_key: NAME


class Fact(Strict):
    value: SMALL


class Ticket(Draft):
    ticket_id: TicketId
    tenant_id: NAME
    user_id: NAME
    priority: SMALL
    status: SMALL


class Account(Strict):
    tenant_id: NAME
    name: SMALL
    plan: SMALL
    region: NAME
    storage_used_gib: int
    storage_limit_gib: int


class Status(Strict):
    service_id: Service
    region: NAME
    status: SMALL
    incident_id: SMALL | None
    description: TEXT


@dataclass(frozen=True)
class Actor:
    user: str
    tenant: str
    role: str
    space: str
    token: str


def allowed(request: Request, name: str, header: str) -> bool:
    token = os.getenv(name, "")
    return bool(token) and compare_digest(request.headers.get(header, ""), token)


def actor(request: Request) -> Actor:
    space = request.headers.get("x-nimbus-space", "live")
    if space != "live" and (
        not re.fullmatch(r"test-[0-9a-f]{32}", space)
        or not (allowed(request, "NIMBUS_FIXTURE", "x-nimbus-fixture")
                or allowed(request, "NIMBUS_INTERNAL", "x-nimbus-internal"))
    ):
        raise HTTPException(403, "Unknown namespace")
    bearer = request.headers.get("authorization", "")
    for user, identity in IDENTITIES.items():
        token = os.getenv(f"NIMBUS_{user.upper()}", "")
        if token and compare_digest(bearer, f"Bearer {token}"):
            return Actor(user, identity["tenant_id"], identity["role"], space, token)
    raise HTTPException(401, "Invalid bearer token")


def compact(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def digest(value):
    return hashlib.sha256(value if isinstance(value, bytes) else compact(value).encode()).hexdigest()


def rows(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()]


def require_labels(text):
    return re.findall(r"\[([a-zA-Z0-9_-]+@v\d+)\]", text)


def read_env(path):
    return dict(line.split("=", 1) for line in Path(path).read_text().splitlines()
                if "=" in line and not line.lstrip().startswith("#")) if Path(path).is_file() else {}
