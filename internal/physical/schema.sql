CREATE TABLE IF NOT EXISTS keyraft_legacy (
 record_key bigint NOT NULL CHECK (record_key >= 0 AND record_key < 1000000000),
 sequence bigint NOT NULL CHECK(sequence > 0),
 revision bigint NOT NULL CHECK(revision > 0),
 value text NOT NULL,
 deleted boolean NOT NULL,
 recorded_at timestamptz NOT NULL,
 PRIMARY KEY(record_key, sequence, recorded_at),
 CHECK(NOT deleted OR value = '')
) PARTITION BY RANGE(recorded_at);

CREATE INDEX IF NOT EXISTS legacy_visible_lookup ON keyraft_legacy(record_key, sequence DESC);

CREATE TABLE IF NOT EXISTS keyraft_range (
 placement_id bigint NOT NULL CHECK(placement_id > 1),
 record_key bigint NOT NULL CHECK (record_key >= 0 AND record_key < 1000000000),
 sequence bigint NOT NULL CHECK(sequence > 0),
 revision bigint NOT NULL CHECK(revision > 0),
 value text NOT NULL,
 deleted boolean NOT NULL,
 recorded_at timestamptz NOT NULL,
 PRIMARY KEY(placement_id, record_key, sequence),
 CHECK(NOT deleted OR value = '')
) PARTITION BY LIST(placement_id);

CREATE INDEX IF NOT EXISTS range_visible_lookup ON keyraft_range(placement_id, record_key, sequence DESC);

CREATE TABLE IF NOT EXISTS keyraft_placements (
 id bigint PRIMARY KEY CHECK(id > 1),
 low_key bigint NOT NULL,
 high_key bigint NOT NULL,
 CHECK(low_key >= 0 AND high_key <= 1000000000 AND low_key < high_key)
);

CREATE TABLE IF NOT EXISTS keyraft_progress (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 applied bigint NOT NULL DEFAULT 0 CHECK(applied >= 0),
 applied_batches bigint NOT NULL DEFAULT 0 CHECK(applied_batches >= 0),
 changed_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO keyraft_progress(singleton) VALUES(true) ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS keyraft_inbox (
 first_sequence bigint PRIMARY KEY CHECK(first_sequence > 0),
 last_sequence bigint NOT NULL UNIQUE CHECK(last_sequence >= first_sequence),
 fingerprint bytea NOT NULL CHECK(length(fingerprint) = 32),
 received_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS keyraft_site (
 singleton boolean PRIMARY KEY CHECK(singleton),
 site text NOT NULL CHECK(site IN ('a','b'))
);

CREATE TABLE IF NOT EXISTS keyraft_retirement_steps (
 move_id bigint NOT NULL,
 after_key bigint NOT NULL,
 last_key bigint NOT NULL,
 deleted_keys integer NOT NULL CHECK(deleted_keys>=0),
 deleted_rows bigint NOT NULL CHECK(deleted_rows>=0),
 done boolean NOT NULL,
 PRIMARY KEY(move_id,after_key),
 CHECK(last_key>=after_key)
);
