"""Engine and session plumbing.

SQLite is the zero-setup default; any other SQLAlchemy URL (PostgreSQL in
particular) works without code changes.

The scheduler writes check results from worker threads while requests read, so
SQLite runs in WAL mode with a busy timeout rather than failing on contention.
"""

from __future__ import annotations

from collections.abc import Iterator

from sqlalchemy import create_engine, event
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import settings

_is_sqlite = settings.database_url.startswith("sqlite")

engine: Engine = create_engine(
    settings.database_url,
    connect_args={"check_same_thread": False, "timeout": 15} if _is_sqlite else {},
    pool_pre_ping=not _is_sqlite,
    future=True,
)

SessionLocal = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


if _is_sqlite:

    @event.listens_for(engine, "connect")
    def _sqlite_pragmas(dbapi_connection, _record) -> None:  # noqa: ANN001
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA synchronous=NORMAL")
        cursor.execute("PRAGMA busy_timeout=15000")
        cursor.close()


def get_db() -> Iterator[Session]:
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def init_db() -> None:
    from app import models  # noqa: F401  (registers mappers)
    from app.db.base import Base

    Base.metadata.create_all(bind=engine)
    _ensure_backup_round_columns()


def _ensure_backup_round_columns() -> None:
    """Add columns introduced for backup entries to pre-existing databases.

    The project creates tables directly rather than using Alembic.  ``create_all``
    creates the new columns in fresh databases but does not alter old tables, so
    apply the small additive migration here for existing deployments.
    """
    from sqlalchemy import inspect, text

    inspector = inspect(engine)
    additions = {
        "monitors": {"backup_url": "VARCHAR(2048)"},
        "monitor_checks": {
            "observations": "JSON",
            "details": "JSON",
        },
    }
    with engine.begin() as connection:
        for table, columns in additions.items():
            if table not in inspector.get_table_names():
                continue
            existing = {column["name"] for column in inspector.get_columns(table)}
            for name, column_type in columns.items():
                if name not in existing:
                    connection.execute(text(f"ALTER TABLE {table} ADD COLUMN {name} {column_type}"))
