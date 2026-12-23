-- What the challenger would have decided, one row per transaction scored in shadow mode. Nothing acts
-- on these rows; they are compared with decisions by trans_num.
CREATE TABLE shadow_scores (
    trans_num text PRIMARY KEY,
    ts timestamptz NOT NULL,
    score double precision NOT NULL,
    decision text NOT NULL CHECK (decision IN ('approve', 'review', 'decline')),
    model_version text NOT NULL
);
