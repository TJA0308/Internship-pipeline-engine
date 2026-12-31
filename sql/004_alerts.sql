-- One row per posting you have already been told about. The primary key is what stops a
-- second alert, however many workers or retries there are.
CREATE TABLE alerts_sent (
    posting_id bigint      PRIMARY KEY REFERENCES postings (id) ON DELETE CASCADE,
    sent_at    timestamptz NOT NULL DEFAULT now()
);

-- Whatever is already stored when alerts are switched on is old news.
INSERT INTO alerts_sent (posting_id) SELECT id FROM postings;
