"""Minimal Postgres migration runner - no Alembic.

Applies numbered *.sql files under migrations/ that are not yet recorded in
schema_migrations, in filename order, each inside its own transaction.
See docs/refactor-plan.md S9 for the design this supports.
"""
import os
from pathlib import Path

import psycopg

REPO_ROOT = Path(__file__).resolve().parent.parent
MIGRATIONS_DIR = REPO_ROOT / "migrations"


def _dsn() -> str:
    dsn = os.environ.get("POSTGRES_DSN")
    if not dsn:
        raise RuntimeError("POSTGRES_DSN environment variable is not set")
    return dsn


def _ensure_migrations_table(conn: psycopg.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            filename    TEXT PRIMARY KEY,
            applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
        )
        """
    )
    conn.commit()


def _applied_filenames(conn: psycopg.Connection) -> set[str]:
    rows = conn.execute("SELECT filename FROM schema_migrations").fetchall()
    return {row[0] for row in rows}


def migrate(dsn: str | None = None) -> list[str]:
    """Apply every pending migration file. Returns the list of filenames applied."""
    dsn = dsn or _dsn()
    applied_now = []
    with psycopg.connect(dsn) as conn:
        _ensure_migrations_table(conn)
        already_applied = _applied_filenames(conn)

        migration_files = sorted(MIGRATIONS_DIR.glob("*.sql"))
        if not migration_files:
            print(f"No migration files found under {MIGRATIONS_DIR}")
            return applied_now

        for path in migration_files:
            if path.name in already_applied:
                continue
            sql = path.read_text(encoding="utf-8")
            print(f"Applying {path.name} ...")
            with conn.transaction():
                conn.execute(sql)
                conn.execute(
                    "INSERT INTO schema_migrations (filename) VALUES (%s)", (path.name,)
                )
            applied_now.append(path.name)
            print(f"Applied {path.name}")

    if not applied_now:
        print("Database already up to date, nothing to apply.")
    return applied_now


if __name__ == "__main__":
    applied = migrate()
    if applied:
        print(f"Applied {len(applied)} migration(s): {', '.join(applied)}")
