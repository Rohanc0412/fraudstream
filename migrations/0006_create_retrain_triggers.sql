-- Every time the retrain trigger fired, with the values it saw. The trigger reads the latest row to
-- keep its cooldown, so the cooldown also holds after a restart. All times are event time.
CREATE TABLE retrain_triggers (
    fired_at timestamptz PRIMARY KEY,
    signals text[] NOT NULL CHECK (
        cardinality(signals) > 0
        AND signals <@ ARRAY['drift_share', 'score_psi', 'capture_rate']
    ),
    drift_share double precision,
    score_psi double precision,
    capture_rate double precision,
    capture_baseline double precision NOT NULL,
    model_version text NOT NULL
);
