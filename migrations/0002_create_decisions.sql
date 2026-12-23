-- Scoring decisions, one per transaction. The scoring consumer writes a row before it changes any
-- card state; the primary key turns a retry after a crash into no change.
CREATE TABLE decisions (
    trans_num text PRIMARY KEY,
    ts timestamptz NOT NULL,
    features jsonb NOT NULL,
    score double precision NOT NULL,
    decision text NOT NULL CHECK (decision IN ('approve', 'review', 'decline')),
    model_version text NOT NULL,
    model_role text NOT NULL CHECK (model_role IN ('champion', 'challenger'))
);
