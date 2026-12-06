-- Day 1: raw postings. Everything the sources give us, normalised to one shape.
--
-- UNIQUE (source, external_id) is the dedupe mechanism: re-fetching a posting
-- is an upsert that bumps last_seen, never a second row.

CREATE TABLE postings (
    id            bigserial   PRIMARY KEY,
    source        text        NOT NULL CHECK (source IN ('greenhouse', 'lever', 'ashby', 'simplify')),
    external_id   text        NOT NULL,          -- id inside the source's own system
    company       text        NOT NULL,          -- slug from companies.yaml
    company_name  text,
    title         text        NOT NULL,
    location      text,
    url           text        NOT NULL,
    description   text,
    content_hash  text        NOT NULL,          -- sha256 of title+location+description
    first_seen    timestamptz NOT NULL DEFAULT now(),
    last_seen     timestamptz NOT NULL DEFAULT now(),
    closed_at     timestamptz,                   -- set when a successful fetch no longer lists it
    UNIQUE (source, external_id)
);

-- "Open postings for one company": used when closing postings that disappeared.
CREATE INDEX postings_company_open_idx ON postings (source, company) WHERE closed_at IS NULL;

-- Cheap first-pass filter until the LLM tagger exists.
CREATE VIEW intern_postings AS
SELECT *
FROM postings
WHERE closed_at IS NULL
  AND title ~* '\m(intern|internship|co-?op)\M';
