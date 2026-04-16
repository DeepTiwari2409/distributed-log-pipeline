from sqlalchemy import text

from shared.db import engine, Base
from shared import models  # noqa: F401


SCHEMA_INIT_LOCK_ID = 482731905128447201


def init_db() -> None:
    with engine.begin() as connection:
        connection.execute(text("SELECT pg_advisory_lock(:lock_id)"), {"lock_id": SCHEMA_INIT_LOCK_ID})
        try:
            Base.metadata.create_all(bind=connection)
        finally:
            connection.execute(text("SELECT pg_advisory_unlock(:lock_id)"), {"lock_id": SCHEMA_INIT_LOCK_ID})
