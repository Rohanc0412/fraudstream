-- A label is a customer's chargeback or an analyst's verdict. A transaction can have one of each, so
-- that a verdict never replaces the chargeback that the live metrics are computed from.
ALTER TABLE labels
    ADD CONSTRAINT labels_source_check CHECK (source IN ('chargeback', 'analyst')),
    DROP CONSTRAINT labels_pkey,
    ADD PRIMARY KEY (trans_num, source);
