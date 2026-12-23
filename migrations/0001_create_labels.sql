-- Fraud labels, one per transaction. The replayer writes them; label joins may read a row only once
-- event time has reached available_at, because a chargeback arrives long after its transaction.
CREATE TABLE labels (
    trans_num text PRIMARY KEY,
    is_fraud boolean NOT NULL,
    ts timestamptz NOT NULL,
    available_at timestamptz NOT NULL,
    source text NOT NULL DEFAULT 'chargeback',
    CHECK (available_at >= ts)
);
