from __future__ import annotations

import os

import pytest

from pipeline import db


@pytest.fixture(scope="session")
def pg_url():
    """A real Postgres. Locking and upsert bugs only show up against the real thing.

    Uses TEST_DATABASE_URL if set, else starts a throwaway container with
    testcontainers. The `conn` fixture wipes the schema before every test, so an
    explicit URL must point at a database whose name contains "test"
    (e.g. `pipeline_test`), never the dev database.
    """
    explicit = os.environ.get("TEST_DATABASE_URL")
    if explicit:
        yield explicit
        return

    try:
        from testcontainers.community.postgres import PostgresContainer
    except ImportError:  # older testcontainers
        from testcontainers.postgres import PostgresContainer

    with PostgresContainer("postgres:16-alpine", driver=None) as pg:
        yield pg.get_connection_url()


@pytest.fixture
def conn(pg_url):
    c = db.connect(pg_url)
    dbname = c.execute("SELECT current_database()").fetchone()[0]
    if "test" not in dbname.lower():
        c.close()
        pytest.exit(
            f"Refusing to wipe database {dbname!r}: tests drop the whole public schema. "
            "Point TEST_DATABASE_URL at a database with 'test' in its name.",
            returncode=2,
        )
    c.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
    db.migrate(c)
    yield c
    c.close()
