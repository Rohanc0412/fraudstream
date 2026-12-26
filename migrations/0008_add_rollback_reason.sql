-- Why a rollout gave all traffic back to the champion, for example decline_rate. Rows from before
-- this migration say stopped instead and have no reason.
ALTER TABLE rollout_events
    ADD COLUMN reason text,
    DROP CONSTRAINT rollout_events_result_check,
    ADD CONSTRAINT rollout_events_result_check CHECK (
        result IN (
            'started', 'passed', 'failed', 'completed', 'promoted', 'stopped', 'rolled_back'
        )
    ),
    ADD CONSTRAINT rollout_events_reason_check CHECK (
        (result = 'rolled_back') = (reason IS NOT NULL)
    );
