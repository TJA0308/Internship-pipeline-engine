from __future__ import annotations

import os

import pytest

from pipeline import db


@pytest.fixture(scope="session")
def pg_url():
    """A real Postgres. Locking and upsert bugs only show up against the real thing.

    Uses TEST_DATABASE_URL if set (e.g. the docker-compose db), else starts a
    throwaway container with testcontainers.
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
    c.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
    db.migrate(c)
    yield c
    c.close()
