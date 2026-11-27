-- Leave-one-reference-sweep-out diagnostics.
-- A diagnosis is pinned to the readings present when it was initiated
-- (reference_ids / spot_reading_ids / last_reading).  Later field
-- re-measurements never change its samples.  Each removed-sweep group is a
-- durable row so an interrupted worker can resume without recomputing groups
-- that already reached a terminal state.  Findings are diagnostic only and
-- never reference or create a signable loop_profiles row.

CREATE TABLE IF NOT EXISTS sweep_diagnostics (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    room_code text NOT NULL REFERENCES auditoriums(code),
    revision integer NOT NULL CHECK (revision > 0),
    job_id bigint REFERENCES jobs(id),
    source_profile_id bigint REFERENCES loop_profiles(id),
    last_reading bigint NOT NULL REFERENCES loop_readings(id),
    reference_ids jsonb NOT NULL,
    spot_reading_ids jsonb NOT NULL DEFAULT '[]'::jsonb,
    idempotency_key text,
    status text NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'running', 'succeeded', 'failed')),
    baseline jsonb,
    report jsonb,
    total_groups integer NOT NULL DEFAULT 0,
    completed_groups integer NOT NULL DEFAULT 0,
    skipped_groups integer NOT NULL DEFAULT 0,
    failed_groups integer NOT NULL DEFAULT 0,
    created_by bigint REFERENCES users(id),
    created_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    completed_at timestamptz,
    FOREIGN KEY (room_code, revision) REFERENCES layouts(room_code, revision)
);

-- Idempotent retries of the same initiation request return one diagnosis.
CREATE UNIQUE INDEX IF NOT EXISTS sweep_diagnostics_idem_idx
    ON sweep_diagnostics(room_code, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS sweep_diagnostics_room_idx
    ON sweep_diagnostics(room_code, id DESC);

CREATE INDEX IF NOT EXISTS sweep_diagnostics_job_idx
    ON sweep_diagnostics(job_id);

CREATE TABLE IF NOT EXISTS sweep_diagnosis_groups (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    diagnosis_id bigint NOT NULL
        REFERENCES sweep_diagnostics(id) ON DELETE CASCADE,
    sweep_index integer NOT NULL,
    reference_reading_id bigint NOT NULL REFERENCES loop_readings(id),
    meter_ref text NOT NULL,
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'running', 'completed', 'skipped', 'failed')),
    reason_code text,
    reason text,
    result jsonb,
    attempt_count integer NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    completed_at timestamptz,
    UNIQUE (diagnosis_id, reference_reading_id)
);

CREATE INDEX IF NOT EXISTS sweep_diagnosis_groups_pending_idx
    ON sweep_diagnosis_groups(diagnosis_id, sweep_index)
    WHERE status IN ('pending', 'running');
