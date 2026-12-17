import os
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

import psycopg
from fastapi import HTTPException
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb


@asynccontextmanager
async def connect():
    async with await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True,
                                                      row_factory=dict_row, connect_timeout=3) as connection:
        yield connection


async def query(db, sql, *params):
    return await (await db.execute(sql, params)).fetchall()


async def one(db, sql, *params):
    return await (await db.execute(sql, params)).fetchone()


async def initialize():
    async with connect() as db:
        await db.execute(Path(__file__).with_name("schema.sql").read_text())
        await db.execute("UPDATE requests SET state='error', trace=jsonb_build_object('error','process_restarted') "
                         "WHERE state='running'")


def lock_id(actor, dialog):
    return f"{actor.space}/{dialog}"


async def lock_dialog(db, actor, dialog):
    result = await one(db, "SELECT pg_try_advisory_lock(hashtextextended(%s,0)) AS acquired",
                       lock_id(actor, dialog))
    if not result["acquired"]:
        raise HTTPException(409, "Dialog already has an active operation")
    try:
        await db.execute("INSERT INTO dialogs VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                         (actor.space, dialog, actor.user, actor.tenant))
        row = await one(db, "SELECT owner,tenant FROM dialogs WHERE space=%s AND id=%s", actor.space, dialog)
        if row["owner"] != actor.user or row["tenant"] != actor.tenant:
            raise HTTPException(404, "Dialog not found")
    except BaseException:
        await unlock_dialog(db, actor, dialog)
        raise


async def unlock_dialog(db, actor, dialog):
    await db.execute("SELECT pg_advisory_unlock(hashtextextended(%s,0))", (lock_id(actor, dialog),))


async def history(db, actor, dialog):
    recent = await query(db, "SELECT role,content FROM messages WHERE space=%s AND dialog=%s "
                            "ORDER BY seq DESC LIMIT 10", actor.space, dialog)
    return list(reversed(recent))


async def save_fact(db, actor, key, value, embedder, vector):
    async with db.transaction():
        row = await one(db, """
            INSERT INTO facts VALUES (%s,%s,%s,%s,1,%s,%s)
            ON CONFLICT (space,owner,key) DO UPDATE SET version=facts.version+1,
            value=excluded.value, deleted=excluded.deleted RETURNING id,version,deleted
            """, actor.space, actor.user, key, uuid4().hex, value, value is None)
        if vector is not None:
            await db.execute("INSERT INTO fact_vectors VALUES (%s,%s,%s,%s,%s::vector,%s)",
                             (actor.space, actor.user, row["id"], row["version"], str(vector), embedder))
    return row


async def finish(db, actor, dialog, request_id, state, answer, trace, user_text=None, draft=None):
    async with db.transaction():
        if state == "completed":
            if draft:
                changed = await one(db, "SELECT id FROM proposals WHERE space=%s AND dialog=%s AND state='submitting'",
                                    actor.space, dialog)
                if changed:
                    raise HTTPException(409, "Resolve the previous confirmation first")
                await db.execute("UPDATE proposals SET state='superseded' WHERE space=%s AND dialog=%s AND state='pending'",
                                 (actor.space, dialog))
                await db.execute("INSERT INTO proposals (space,id,dialog,owner,body,state) "
                                 "VALUES (%s,%s,%s,%s,%s,'pending')",
                                 (actor.space, draft["id"], dialog, actor.user, Jsonb(draft["body"])))
            if user_text is not None:
                await db.execute("INSERT INTO messages (space,dialog,role,content) VALUES "
                                 "(%s,%s,'user',%s),(%s,%s,'assistant',%s)",
                                 (actor.space, dialog, user_text, actor.space, dialog, answer))
        await db.execute("UPDATE requests SET state=%s,answer=%s,trace=%s WHERE space=%s AND id=%s",
                         (state, answer if state == "completed" else None, Jsonb(trace), actor.space, request_id))
