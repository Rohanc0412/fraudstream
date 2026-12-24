-- The drift pipeline reads decisions by event time: the latest one every few seconds, and one window
-- of them per run. Without the index, each read would scan the whole table.
CREATE INDEX decisions_ts ON decisions (ts);
