"""A package's version stamp compared with its bundled migrations."""

from __future__ import annotations

import sqlalchemy

from firm._core.schema_setup import SchemaRevision, schema_revision
from firm.cache import schema as cache_schema


def _revision(engine) -> SchemaRevision:
    with engine.connect() as conn:
        return schema_revision(
            conn,
            migrations_package="firm.cache.migrations",
            version_table=cache_schema.VERSION_TABLE,
        )


def _stamp(engine, version: str) -> None:
    table = sqlalchemy.table(cache_schema.VERSION_TABLE, sqlalchemy.column("version_num"))
    with engine.begin() as conn:
        conn.execute(table.update().values(version_num=version))


def test_schema_revision_tells_the_four_states_apart(tmp_path) -> None:
    engine = sqlalchemy.create_engine(f"sqlite:///{tmp_path / 'app.db'}")
    try:
        assert _revision(engine).state == "unstamped"
        cache_schema.create_all(engine)
        current = _revision(engine)
        assert current.state == "current"
        assert current.stamped == current.head
        table = sqlalchemy.table(cache_schema.VERSION_TABLE, sqlalchemy.column("version_num"))
        with engine.begin() as conn:
            conn.execute(table.insert().values(version_num="9999"))
        assert _revision(engine) == SchemaRevision("unknown", f"{current.head}, 9999", current.head)
        with engine.begin() as conn:
            conn.execute(table.delete().where(table.c.version_num == "9999"))
        with engine.begin() as conn:
            conn.execute(table.insert().values(version_num="0001"))
        assert _revision(engine) == SchemaRevision("unknown", f"0001, {current.head}", current.head)
        with engine.begin() as conn:
            conn.execute(table.delete().where(table.c.version_num == current.head))

        assert _revision(engine) == SchemaRevision("behind", "0001", current.head)
        _stamp(engine, "9999")  # a newer release's migration, unknown to this one
        assert _revision(engine) == SchemaRevision("unknown", "9999", current.head)
    finally:
        engine.dispose()
