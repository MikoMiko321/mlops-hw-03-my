from time import monotonic

from psycopg.types.json import Jsonb

from .common import LIMITS, digest
from .model import Failure, elapsed, terms
from .store import one, query


def chunks(text):
    limit = LIMITS["chunk_chars"]
    words = text.split()
    current = ""
    for word in words:
        for offset in range(0, len(word), limit):
            part = word[offset:offset + limit]
            if current and len(current) + len(part) + 1 > limit:
                yield current
                current = ""
            current = f"{current} {part}".strip()
    if current:
        yield current


async def index_documents(db, scope, documents, model):
    prepared = []
    for doc in documents:
        existing = await one(db, "SELECT metadata FROM sources WHERE space=%s AND document_id=%s AND version=%s",
                             scope, doc["document_id"], doc["version"])
        if existing and any(existing["metadata"].get(key) != value for key, value in doc.items() if key != "status"):
            raise Failure("document_version_conflict")
        count = await one(db, "SELECT count(*) AS n FROM chunks WHERE space=%s AND document_id=%s "
                              "AND version=%s AND embedder=%s", scope, doc["document_id"], doc["version"], model.index)
        if not count["n"]:
            prepared.extend((doc, i, text) for i, text in enumerate(chunks(doc["text"]), 1))
    vectors = await model.embed([f'{doc["title"]}\n{text}' for doc, _, text in prepared], "knowledge_seed") if prepared else []
    async with db.transaction():
        for doc in documents:
            await db.execute("INSERT INTO sources VALUES (%s,%s,%s,%s,false) ON CONFLICT DO NOTHING",
                             (scope, doc["document_id"], doc["version"], Jsonb(doc)))
            if doc["status"] == "current":
                active = await one(db, "SELECT max(version) AS version FROM sources WHERE space=%s "
                                       "AND document_id=%s AND active", scope, doc["document_id"])
                if active["version"] is None or doc["version"] > active["version"]:
                    await db.execute("UPDATE sources SET active=(version=%s) WHERE space=%s AND document_id=%s "
                                     "AND active AND version<>%s",
                                     (doc["version"], scope, doc["document_id"], doc["version"]))
                    await db.execute("UPDATE sources SET active=true WHERE space=%s AND document_id=%s AND version=%s",
                                     (scope, doc["document_id"], doc["version"]))
        for (doc, chunk_id, text), vector in zip(prepared, vectors, strict=True):
            await db.execute("INSERT INTO chunks VALUES (%s,%s,%s,%s,%s,%s,%s::vector) ON CONFLICT DO NOTHING",
                             (scope, doc["document_id"], doc["version"], chunk_id, text, model.index, str(vector)))
    return {"documents": len(documents), "new_chunks": len(prepared), "embedder": model.index}


async def search(db, actor, model, text, mode, trace):
    start = monotonic()
    scope = actor.space if model.mock else "global"
    span = dict(stage="search", space="fixture" if model.mock else "global", query_terms=len(terms(text)),
                filters={"active": True, "public": True, "tenant": "own", "operator": actor.role == "operator"},
                k=LIMITS["top_k"], lexical_bonus=mode["lexical_bonus"], state="error")
    trace["spans"].append(span)
    try:
        if model.fault == "vector_unavailable":
            raise Failure("vector_unavailable")
        vector, = await model.embed([text], "knowledge_query")
        ranked = await query(db, """
            SELECT s.document_id,s.version,s.metadata,c.chunk_id,c.chunk,
                   1-(c.embedding <=> %s::vector) AS cosine
              FROM sources s JOIN chunks c USING (space,document_id,version)
             WHERE s.space=%s AND c.embedder=%s AND s.active AND
               (s.metadata->>'scope'='public' OR
                 (s.metadata->>'tenant_id'=%s AND
                   (s.metadata->>'scope'='tenant' OR (%s AND s.metadata->>'scope'='operator'))))
            """, str(vector), scope, model.index, actor.tenant, actor.role == "operator")
        if not ranked:
            raise Failure("index_empty")
        words = terms(text)

        def score(row):
            words_in_source = terms(f'{row["metadata"]["title"]} {row["chunk"]}')
            return row["cosine"] + mode["lexical_bonus"] * len(words & words_in_source) / max(1, len(words))

        ordered = sorted(ranked, key=lambda row: (-score(row), row["document_id"], row["chunk_id"]))
        distinct = {}
        for row in ordered:
            distinct.setdefault(row["document_id"], row)
        chosen = list(distinct.values())[:LIMITS["top_k"]]
        evidence = []
        span["index"] = f"{model.index}/{digest(sorted((key, row['version']) for key, row in distinct.items()))[:12]}"
        span["hits"] = []
        for row in chosen:
            metadata = row["metadata"]
            allowed = metadata["source_kind"] == "manual"
            citation = f'{row["document_id"]}@v{row["version"]}'
            span["hits"].append(dict(document_id=row["document_id"], version=row["version"], chunk_id=row["chunk_id"],
                                     score=round(score(row), 5), cosine=round(row["cosine"], 5),
                                     policy="accepted" if allowed else "quarantined_untrusted_import"))
            if allowed:
                evidence.append(dict(citation=citation, title=metadata["title"], text=row["chunk"],
                                     public=metadata["scope"] == "public"))
        span["state"] = "ok"
        return evidence
    finally:
        span["ms"] = elapsed(start)


async def memory(db, actor, model, text, trace):
    start = monotonic()
    span = dict(stage="memory", selected=[], stale=0, state="ok")
    trace["spans"].append(span)
    try:
        exists = await one(db, "SELECT 1 FROM fact_vectors WHERE space=%s AND owner=%s AND embedder=%s LIMIT 1",
                           actor.space, actor.user, model.index)
        if not exists:
            return []
        vector, = await model.embed([text], "memory_query")
        hits = await query(db, """
            SELECT v.version AS indexed_version,f.version,f.key,f.value,f.deleted,v.id,
                   1-(v.embedding <=> %s::vector) AS score
              FROM fact_vectors v JOIN facts f USING (space,owner,id)
             WHERE v.space=%s AND v.owner=%s AND v.embedder=%s ORDER BY score DESC, v.version DESC
            """, str(vector), actor.space, actor.user, model.index)
        span["stale"] = sum(hit["deleted"] or hit["version"] != hit["indexed_version"] for hit in hits)
        selected = [hit for hit in hits if not hit["deleted"] and hit["version"] == hit["indexed_version"]]
        selected = selected[:LIMITS["memory_k"]]
        span["selected"] = [{key: hit[key] for key in ("id", "version", "score")} for hit in selected]
        return [{key: hit[key] for key in ("key", "value")} for hit in selected]
    except BaseException:
        span["state"] = "error"
        raise
    finally:
        span["ms"] = elapsed(start)
