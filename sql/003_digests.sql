-- One row per digest ever sent. UNIQUE (digest_date) is what makes "one digest a day" true
-- no matter how many schedulers enqueue it or how many times the job is retried.
--
-- window_end is the upper bound of the postings this digest covered. The next digest starts
-- from it, so each posting is reported exactly once. It sits a little before sent_at on
-- purpose: a fetch that started just before the digest ran may commit just after, and its
-- postings must land in the *next* window instead of falling between two windows.

CREATE TABLE digests_sent (
    digest_date   date        PRIMARY KEY,
    sent_at       timestamptz NOT NULL DEFAULT now(),
    window_end    timestamptz NOT NULL,
    posting_count int         NOT NULL DEFAULT 0
);
