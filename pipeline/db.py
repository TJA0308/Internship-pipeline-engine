from __future__ import annotations

import os
from pathlib import Path

import psycopg

DEFAULT_URL = "postgresql://pipeline:pipeline@localhost:5433/pipeline"
SQL_DIR = Path(__file__).resolve().parent.parent / "sql"


def database_url() -> str:
    return os.environ.get("DATABASE_URL", DEFAULT_URL)


def connect(url: str | None = None) -> psycopg.Connection:
    """Plain psycopg 3 connection. Callers use `with conn.transaction():` explicitly."""
    return psycopg.connect(url or database_url(), autocommit=True)


def migrate(conn: psycopg.Connection) -> list[str]:
    """Apply sql/*.sql in filename order, once each. Returns the files applied."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            filename   text        PRIMARY KEY,
            applied_at timestamptz NOT NULL DEFAULT now()
        )
        """
    )
    done = {row[0] for row in conn.execute("SELECT filename FROM schema_migrations")}
    applied = []
    for path in sorted(SQL_DIR.glob("*.sql")):
        if path.name in done:
            continue
        with conn.transaction():
            conn.execute(path.read_text(encoding="utf-8"))
            conn.execute("INSERT INTO schema_migrations (filename) VALUES (%s)", (path.name,))
        applied.append(path.name)
    return applied


if __name__ == "__main__":
    with connect() as c:
        applied = migrate(c)
    print("applied:", ", ".join(applied) if applied else "nothing (up to date)")
