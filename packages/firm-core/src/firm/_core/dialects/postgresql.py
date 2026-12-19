"""PostgreSQL dialect — plain transaction + ``FOR UPDATE SKIP LOCKED``."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from contextlib import AbstractContextManager
from typing import Any

from sqlalchemy import Engine, Insert, Select, Table
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import Connection

from ..database import transaction
from .base import Dialect


class PostgresDialect(Dialect):
    name = "postgresql"

    def row_token(self, *columns: Any) -> Any:
        from sqlalchemy import Text, cast, func

        document = cast(func.json_build_array(*columns), Text)
        return func.encode(func.sha256(func.convert_to(document, "UTF8")), "hex")

    def reset_identity(self, conn: Connection, table: Table) -> None:
        from sqlalchemy import func, select, text

        maximum = conn.execute(select(func.max(table.c.id))).scalar_one()
        if maximum is not None:
            conn.execute(
                text("SELECT setval(pg_get_serial_sequence(:name, 'id'), :value, true)"),
                {"name": table.name, "value": maximum},
            )

    def begin_claim_tx(self, engine: Engine) -> AbstractContextManager[Connection]:
        return transaction(engine)

    def with_skip_locked(self, stmt: Select) -> Select:
        return stmt.with_for_update(skip_locked=True)

    def with_row_lock(self, stmt: Select) -> Select:
        return stmt.with_for_update()

    def upsert(
        self,
        table: Table,
        values: Mapping[str, Any],
        *,
        index_elements: Sequence[str],
        update_columns: Sequence[str],
    ) -> Insert:
        stmt = pg_insert(table).values(**values)
        return stmt.on_conflict_do_update(
            index_elements=list(index_elements),
            set_={c: stmt.excluded[c] for c in update_columns},
        )

    def insert_ignore(
        self, table: Table, values: Mapping[str, Any], *, index_elements: Sequence[str]
    ) -> Insert:
        # RETURNING the PK is how callers can tell insert from ignored conflict: psycopg
        # reports rowcount -1 for compiled single-row INSERTs, so inserted_count() counts the
        # returned rows instead (one on insert, none on conflict).
        return (
            pg_insert(table)
            .values(**values)
            .on_conflict_do_nothing(index_elements=list(index_elements))
            .returning(*table.primary_key.columns)
        )
