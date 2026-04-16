from sqlalchemy import inspect, text

from shared.db import engine, Base
from shared import models  # noqa: F401


SCHEMA_INIT_LOCK_ID = 482731905128447201


def ensure_archive_batches_columns(connection) -> None:
    inspector = inspect(connection)
    tables = inspector.get_table_names()

    if "archive_batches" not in tables:
        return

    columns = {col["name"] for col in inspector.get_columns("archive_batches")}

    if "retry_count" not in columns:
        connection.execute(
            text(
                """
                ALTER TABLE archive_batches
                ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0
                """
            )
        )

    if "last_error" not in columns:
        connection.execute(
            text(
                """
                ALTER TABLE archive_batches
                ADD COLUMN last_error TEXT NULL
                """
            )
        )


def init_db() -> None:
    with engine.begin() as connection:
        connection.execute(
            text("SELECT pg_advisory_lock(:lock_id)"),
            {"lock_id": SCHEMA_INIT_LOCK_ID},
        )
        try:
            Base.metadata.create_all(bind=connection)
            ensure_archive_batches_columns(connection)
        finally:
            connection.execute(
                text("SELECT pg_advisory_unlock(:lock_id)"),
                {"lock_id": SCHEMA_INIT_LOCK_ID},
            )