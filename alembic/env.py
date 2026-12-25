"""Alembic environment reading POSTGRES_URI from env (never hardcoded)."""

from __future__ import annotations

import os
from logging.config import fileConfig

from alembic import context
from dotenv import load_dotenv
from sqlalchemy import engine_from_config, pool, text

from jobfindr_etl.db.models import Base
from jobfindr_etl.store.sqlalchemy_store import normalize_sqlalchemy_url

load_dotenv(override=False)

config = context.config
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def _get_url() -> str:
    raw = (
        os.environ.get("POSTGRES_URI")
        or config.get_main_option("sqlalchemy.url")
    )
    if not raw:
        raise RuntimeError(
            "Set POSTGRES_URI before running Alembic migrations."
        )
    return normalize_sqlalchemy_url(raw)


def run_migrations_offline() -> None:
    url = _get_url()
    is_sqlite = url.startswith("sqlite")
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        include_schemas=not is_sqlite,
        version_table_schema=None if is_sqlite else "ingestion",
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        if not is_sqlite:
            # Must precede Alembic's CREATE TABLE ingestion.alembic_version on a fresh Postgres DB
            context.execute("CREATE SCHEMA IF NOT EXISTS ingestion")
            context.execute("CREATE SCHEMA IF NOT EXISTS catalog")
        context.run_migrations()


def run_migrations_online() -> None:
    url = _get_url()
    is_sqlite = url.startswith("sqlite")
    section = config.get_section(config.config_ini_section, {})
    section["sqlalchemy.url"] = url

    connectable = engine_from_config(
        section,
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
        hide_parameters=True,
    )

    with connectable.connect() as connection:
        if not is_sqlite:
            connection.execute(text("CREATE SCHEMA IF NOT EXISTS ingestion"))
            connection.execute(text("CREATE SCHEMA IF NOT EXISTS catalog"))
            connection.commit()
        else:
            connection = connection.execution_options(
                schema_translate_map={"ingestion": None, "catalog": None}
            )

        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            include_schemas=not is_sqlite,
            version_table_schema=None if is_sqlite else "ingestion",
        )
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
