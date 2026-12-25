"""Canonical storage backends powered by SQLAlchemy 2.0 ORM."""

from .base import CanonicalStore, CommitOutcome, ExistingListingRef
from .sqlalchemy_store import SQLAlchemyCanonicalStore, normalize_sqlalchemy_url


def make_sqlite_store(path: str = ":memory:") -> SQLAlchemyCanonicalStore:
    """Create an ORM-backed SQLite store for local runs and offline tests."""
    url = "sqlite:///:memory:" if path == ":memory:" else f"sqlite:///{path}"
    return SQLAlchemyCanonicalStore(url)


def make_postgres_store(dsn: str) -> SQLAlchemyCanonicalStore:
    """Create an ORM-backed PostgreSQL store for canonical production persistence."""
    return SQLAlchemyCanonicalStore(dsn)


__all__ = [
    "CanonicalStore",
    "CommitOutcome",
    "ExistingListingRef",
    "SQLAlchemyCanonicalStore",
    "make_postgres_store",
    "make_sqlite_store",
    "normalize_sqlalchemy_url",
]
