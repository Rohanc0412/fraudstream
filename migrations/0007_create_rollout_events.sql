-- Every state change of a rollout, and the health check at the end of each step. Rows are only added,
-- so the table is the history of all rollouts. "time" is event time.
CREATE TABLE rollout_events (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    time timestamptz NOT NULL,
    model_version text NOT NULL,
    step text NOT NULL CHECK (step IN ('shadow', 'canary', 'promote', 'stop')),
    pct integer NOT NULL CHECK (pct BETWEEN 0 AND 100),
    metrics jsonb,
    result text NOT NULL CHECK (
        result IN ('started', 'passed', 'failed', 'completed', 'promoted', 'stopped')
    )
);
