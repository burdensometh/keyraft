CREATE TABLE IF NOT EXISTS keyraft_state (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 committed bigint NOT NULL DEFAULT 0 CHECK(committed >= 0),
 route_revision bigint NOT NULL CHECK(route_revision > 0),
 route jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS keyraft_versions (
 record_key bigint NOT NULL CHECK(record_key >= 0 AND record_key < 1000000000),
 sequence bigint NOT NULL UNIQUE CHECK(sequence > 0),
 revision bigint NOT NULL CHECK(revision > 0),
 value text NOT NULL,
 deleted boolean NOT NULL,
 recorded_at timestamptz NOT NULL,
 PRIMARY KEY(record_key, sequence),
 UNIQUE(record_key,revision),
 CHECK(NOT deleted OR value = '')
);

CREATE INDEX IF NOT EXISTS catalog_version_floor ON keyraft_versions(record_key,sequence DESC);

CREATE TABLE IF NOT EXISTS keyraft_heads (
 record_key bigint PRIMARY KEY,
 sequence bigint NOT NULL REFERENCES keyraft_versions(sequence),
 revision bigint NOT NULL CHECK(revision > 0)
);

CREATE TABLE IF NOT EXISTS keyraft_receipts (
 client text NOT NULL,
 request text NOT NULL,
 fingerprint text NOT NULL,
 result jsonb NOT NULL,
 PRIMARY KEY(client,request)
);

CREATE TABLE IF NOT EXISTS keyraft_outbox (
 first_sequence bigint PRIMARY KEY CHECK(first_sequence > 0),
 last_sequence bigint NOT NULL UNIQUE CHECK(last_sequence >= first_sequence),
 body bytea NOT NULL,
 published_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_pending ON keyraft_outbox(first_sequence) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS keyraft_mirror_backlog (
 sequence bigint PRIMARY KEY CHECK(sequence > 0),
 placement_id bigint NOT NULL CHECK(placement_id > 0),
 placement jsonb NOT NULL,
 record_key bigint NOT NULL CHECK(record_key >= 0 AND record_key < 1000000000),
 revision bigint NOT NULL CHECK(revision > 0),
 value text NOT NULL,
 deleted boolean NOT NULL,
 recorded_at timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS mirror_backlog_placement ON keyraft_mirror_backlog(placement_id);

CREATE SEQUENCE IF NOT EXISTS keyraft_placement_ids AS bigint START WITH 2;

CREATE TABLE IF NOT EXISTS keyraft_moves (
 id bigint PRIMARY KEY CHECK(id > 1),
 phase text NOT NULL CHECK(phase IN ('copying','copied','verified','cutover','finalized','reverted')),
 document jsonb NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS one_active_move ON keyraft_moves ((true))
 WHERE phase IN ('copying','copied','verified','cutover');

CREATE TABLE IF NOT EXISTS keyraft_views (
 id text PRIMARY KEY,
 as_of bigint NOT NULL CHECK(as_of >= 0),
 expires_at timestamptz NOT NULL,
 document jsonb NOT NULL
);

CREATE INDEX IF NOT EXISTS live_views_expiry ON keyraft_views(expires_at);

CREATE TABLE IF NOT EXISTS keyraft_view_parts (
 view_id text NOT NULL REFERENCES keyraft_views(id) ON DELETE CASCADE,
 low_key bigint NOT NULL,
 high_key bigint NOT NULL,
 placement_id bigint NOT NULL CHECK(placement_id > 0),
 PRIMARY KEY(view_id,low_key),
 CHECK(low_key >= 0 AND high_key <= 1000000000 AND low_key < high_key)
);

CREATE INDEX IF NOT EXISTS view_parts_owner ON keyraft_view_parts(placement_id,low_key,high_key);

CREATE TABLE IF NOT EXISTS keyraft_route_history (
 revision bigint PRIMARY KEY,
 document jsonb NOT NULL,
 recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
