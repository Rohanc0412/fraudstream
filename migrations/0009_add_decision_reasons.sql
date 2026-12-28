-- Why a transaction was reviewed or declined: the features with the most weight in the score, as a
-- JSON array. Empty for approvals and for decisions from before this migration.
ALTER TABLE decisions
    ADD COLUMN reasons jsonb NOT NULL DEFAULT '[]';
