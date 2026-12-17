CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS dialogs (
    space text, id text, owner text NOT NULL, tenant text NOT NULL,
    PRIMARY KEY (space, id)
);
CREATE TABLE IF NOT EXISTS requests (
    space text, id text, owner text NOT NULL, dialog text NOT NULL, key text NOT NULL,
    payload text NOT NULL, config text NOT NULL, state text NOT NULL DEFAULT 'running',
    trace jsonb, answer text, created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (space, id), UNIQUE (space, owner, dialog, key)
);
CREATE TABLE IF NOT EXISTS messages (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    space text NOT NULL, dialog text NOT NULL, role text NOT NULL, content text NOT NULL
);
CREATE INDEX IF NOT EXISTS message_dialog ON messages (space, dialog, seq DESC);
CREATE TABLE IF NOT EXISTS proposals (
    space text, id text, dialog text NOT NULL, owner text NOT NULL,
    body jsonb NOT NULL, state text NOT NULL, ticket jsonb,
    confirmation_key text, created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(space, id), UNIQUE(space, owner, dialog, confirmation_key)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_proposal ON proposals(space, dialog)
    WHERE state IN ('pending', 'submitting');

CREATE TABLE IF NOT EXISTS facts (
    space text, owner text, key text, id text NOT NULL, version int NOT NULL,
    value text, deleted boolean NOT NULL DEFAULT false,
    PRIMARY KEY (space, owner, key), UNIQUE (space, owner, id)
);
CREATE TABLE IF NOT EXISTS fact_vectors (
    space text, owner text, id text, version int, embedding vector(1024) NOT NULL, embedder text NOT NULL,
    PRIMARY KEY (space, owner, id, version, embedder)
);

CREATE TABLE IF NOT EXISTS sources (
    space text, document_id text, version int, metadata jsonb NOT NULL, active boolean NOT NULL,
    PRIMARY KEY (space, document_id, version)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_document ON sources(space, document_id) WHERE active;
CREATE TABLE IF NOT EXISTS chunks (
    space text, document_id text, version int, chunk_id int, chunk text NOT NULL,
    embedder text, embedding vector(1024) NOT NULL,
    PRIMARY KEY (space, document_id, version, chunk_id, embedder)
);
CREATE TABLE IF NOT EXISTS fixtures (
    space text PRIMARY KEY, config text NOT NULL, provider text NOT NULL, fault text
);
