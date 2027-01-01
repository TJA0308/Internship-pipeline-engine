-- Roles marked as applied on the local page, with the recruiting term they were for.
-- One row per posting; unticking deletes it.
CREATE TABLE applications (
    posting_id bigint      PRIMARY KEY REFERENCES postings (id) ON DELETE CASCADE,
    term       text        NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
);
