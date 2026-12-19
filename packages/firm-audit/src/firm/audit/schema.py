"""Audit schema — append-only events plus independent tamper-evidence records.

Append-only: nothing in this package updates or deletes a ``firm_audit_events`` row except
:mod:`.retention`'s opt-in pruning. Every column :func:`~firm.audit.log.AuditLog.history`
filters on (action/subject/actor/correlation_id/created_at) is indexed; ``data``/``changes``/
``context`` are opaque JSON strings (see :mod:`.serialization`) and are never filtered on in SQL.
``subject_label``/``actor_label`` are optional human-readable names captured at event time (so a
row stays legible after the referenced record is deleted or renamed); like the JSON payloads they
are display-only and never filtered on.

The Table object is a supported *read* surface (the dashboard's queries build on it); renaming
a column is a breaking change. Writes must go through :func:`~firm.audit.record` /
:class:`~firm.audit.AuditLog` — nothing else may insert, and only retention may delete.

**Tamper-evidence runtime behavior is opt-in and inert without a key** (design review 4A).
The columns and side tables always exist in the migrated schema. When no ``FIRM_AUDIT_KEY`` is
configured, ordinary SQL writes leave ``entry_id``/``row_mac``/``key_id`` NULL. Explicitly
prepared retries use an ``entry_id`` even without a key, with no MAC or signer. The side tables
stay empty until the opt-in sealer or verifier writes to them:

* ``firm_audit_events.entry_id`` — client-generated ULID, unique index; identity + anti-replay.
* ``firm_audit_events.row_mac`` — hex ``HMAC-SHA256`` over the canonical row (:mod:`.integrity`).
* ``firm_audit_events.key_id`` — which key signed the row (rotation).
* ``firm_audit_seals`` — independent range seals plus signed activation/floor markers.
* ``firm_audit_verify_status`` — single-row snapshot of the latest verification, read by the
  dashboard's integrity panel.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import (
    DDL,
    BigInteger,
    Boolean,
    Column,
    Float,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    event,
)
from sqlalchemy.engine import Connection, Engine

from .._core.clock import now_utc
from .._core.schema import dt_type, long_text, pk_bigint
from .._core.schema_setup import create_all_and_stamp, drop_all_and_unstamp

metadata = MetaData()

VERSION_TABLE = "firm_audit_alembic_version"

_DT = dt_type()

audit_events = Table(
    "firm_audit_events",
    metadata,
    Column("id", pk_bigint(), primary_key=True),
    Column("action", String(255), nullable=False),
    Column("subject_type", String(255)),
    Column("subject_id", String(255)),
    Column("subject_label", String(255)),
    Column("actor_type", String(255)),
    Column("actor_id", String(255)),
    Column("actor_label", String(255)),
    Column("correlation_id", String(255)),
    Column("data", Text),
    Column("changes", Text),
    Column("context", Text),
    Column("created_at", _DT, nullable=False, default=now_utc),
    # Tamper-evidence (Layer 1). Nullable: a key-less deployment leaves all three NULL and is
    # behaviorally identical to an unkeyed write. See :mod:`.integrity` / :mod:`.events`.
    Column("entry_id", String(26)),
    Column("row_mac", String(64)),
    Column("key_id", String(16)),
    Index("index_firm_audit_events_on_subject", "subject_type", "subject_id"),
    Index("index_firm_audit_events_on_actor", "actor_type", "actor_id"),
    Index("index_firm_audit_events_on_action", "action"),
    Index("index_firm_audit_events_on_correlation_id", "correlation_id"),
    Index("index_firm_audit_events_on_created_at", "created_at"),
    # Unique on the ULID: rejects a replayed row at insert and gives verify an anti-replay
    # check. NULLs are exempt (multiple NULLs are allowed under a unique index on every
    # supported dialect), so pre-key rows never collide. Migration 0002 builds this index
    # CONCURRENTLY on Postgres; here (fresh create_all) it is inline on an empty table.
    Index("index_firm_audit_events_on_entry_id", "entry_id", unique=True),
    sqlite_autoincrement=True,
)

# Layer 2 — three independent signed record kinds. A ``seal`` covers ``(from_id, to_id]`` and
# supplies ``row_count``/``rows_mac``. The one ``activation`` marker stores its ``boundary_id`` in
# ``to_id`` and reserves ``from_id=-1`` so racing first sealers hit the same unique constraint. A
# ``floor`` advance stores ``through_id`` in ``to_id`` and leaves ``from_id`` NULL; advances are
# append-only. NULL ``from_id`` values do not collide on any supported database, while the unique
# index arbitrates racing covering seals by their shared high-water mark.
seals = Table(
    "firm_audit_seals",
    metadata,
    Column("id", pk_bigint(), primary_key=True),
    Column("kind", String(32), nullable=False),  # seal | floor | activation
    Column("from_id", BigInteger),
    Column("to_id", BigInteger, nullable=False),
    Column("row_count", Integer),
    Column("rows_mac", String(64)),
    Column("seal_mac", String(64), nullable=False),
    Column("sealed_at", _DT, nullable=False),
    Column("key_id", String(16), nullable=False),
    Index("index_firm_audit_seals_on_from_id", "from_id", unique=True),
)

# Single-row snapshot of the latest verification run, upserted by ``verify`` and read by the
# dashboard's integrity panel (design review D11, D22-D25). "Single-row" is a contract the
# writer keeps (it upserts one fixed row), not a schema constraint; the surrogate ``id`` PK
# keeps the convention. Every field mirrors something the panel's state table renders.
verify_status = Table(
    "firm_audit_verify_status",
    metadata,
    Column("id", pk_bigint(), primary_key=True),
    Column("ran_at", _DT, nullable=False),
    Column("outcome", String(16), nullable=False),  # ok | warning | error | tampered
    Column("ok_count", Integer, nullable=False, default=0),
    Column("warning_count", Integer, nullable=False, default=0),
    Column("unprotected_count", Integer, nullable=False, default=0),
    Column("tampered_count", Integer, nullable=False, default=0),
    Column("error_message", Text),  # populated on the ERROR outcome (design D24)
    Column("last_full_coverage_at", _DT),  # last explicit ``--full`` coverage
    Column("newest_anchor_at", _DT),  # age of the freshest anchor the run saw
    Column("anchor_configured", Boolean, nullable=False, default=False),  # vs. "no anchor" (D22)
    # Monotonic verifier memory for the explicitly weaker no-anchor wiped-side-table guard.
    Column("sealing_observed", Boolean, nullable=False, default=False),
    Column("unsealed_tail_count", Integer, nullable=False, default=0),
    Column("unsealed_tail_oldest_at", _DT),  # oldest unsealed row → tail age via ``When``
    # JSON list of the top-N tampered findings on tampering (kind/label/id?/message/verdict), read
    # by the dashboard's integrity banner as linked chips + per-finding "what/why" (D22).
    Column("affected_identifiers", Text),
    Column("duration_seconds", Float),
)


# Archival state is independent of the supported audit event Table read surface.
archive_policy = Table(
    "firm_audit_archive_policy",
    metadata,
    Column("id", String(1), primary_key=True),
    Column("stream", String(36)),
    Column("destination", Text),
)

archive_batches = Table(
    "firm_audit_archive_batches",
    metadata,
    Column("id", String(36), primary_key=True),
    Column("body", long_text()),
    Column("receipt", Text),
)

archive_members = Table(
    "firm_audit_archive_members",
    metadata,
    Column("fingerprint", String(64), primary_key=True),
    Column("event_id", pk_bigint(), nullable=False, unique=True),
    Column("batch_id", String(36), nullable=False),
    Index("firm_audit_archive_members_on_batch_id", "batch_id"),
)


archive_imports = Table(
    "firm_audit_archive_imports",
    metadata,
    Column("event_id", pk_bigint(), primary_key=True, autoincrement=False),
    Column("provenance", Text, nullable=False),
)


# Derived search data only. Retention always recomputes the original fingerprint.
archive_index = Table(
    "firm_audit_archive_index",
    metadata,
    Column(
        "event_id",
        pk_bigint(),
        ForeignKey("firm_audit_archive_members.event_id", ondelete="CASCADE"),
        primary_key=True,
        autoincrement=False,
    ),
    Column("stream", String(36), nullable=False),
    Column("fingerprint", String(64), nullable=False),
    Column("token", String(64), nullable=False),
)
# SQLite invalidation triggers need both source tables to exist first.
archive_index.add_is_dependent_on(archive_imports)
archive_index.add_is_dependent_on(audit_events)


def _sqlite_invalidation() -> None:
    """SQLite has no built-in row digest. Invalidate even for external SQL and REPLACE."""
    for table, field in ((audit_events, "id"), (archive_imports, "event_id")):
        for operation, versions in (
            ("INSERT", ("NEW",)),
            ("UPDATE", ("OLD", "NEW")),
            ("DELETE", ("OLD",)),
        ):
            name = f"{table.name}_archive_{operation.lower()}"
            ids = ", ".join(f"{version}.{field}" for version in versions)
            create = DDL(
                "CREATE TRIGGER %(trigger)s AFTER %(operation)s ON %(source)s BEGIN "
                "DELETE FROM %(fullname)s WHERE event_id IN (%(ids)s); END",
                context={"trigger": name, "operation": operation, "source": table.name, "ids": ids},
            )
            event.listen(archive_index, "after_create", create.execute_if(dialect="sqlite"))
            drop = DDL(f"DROP TRIGGER IF EXISTS {name}")
            event.listen(archive_index, "before_drop", drop.execute_if(dialect="sqlite"))


_sqlite_invalidation()


# Events an AuditLog with S3 storage staged in the caller's transaction (record(conn=...)),
# waiting for the relay. The caller's database needs no other audit table;
# firm.audit.s3_outbox.create_outbox creates just this table.
s3_outbox = Table(
    "firm_audit_s3_outbox",
    metadata,
    Column("id", pk_bigint(), primary_key=True),
    Column("stream", String(36), nullable=False),
    Column("destination", String(64)),  # NULL for pre-binding rows, never relayed
    Column("entry_id", String(26), nullable=False, unique=True),
    Column("body", long_text(), nullable=False),
    Column("created_at", _DT, nullable=False, default=now_utc),
    Index("firm_audit_s3_outbox_on_stream_id", "stream", "id"),
)


# Derived search index. The signed event carries the authoritative links and labels.
audit_references = Table(
    "firm_audit_references",
    metadata,
    Column(
        "event_id",
        pk_bigint(),
        ForeignKey("firm_audit_events.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    # Case-insensitive collations can equate distinct snapshot IDs in the same event.
    Column("position", Integer, primary_key=True),
    Column("ref_type", String(255), nullable=False),
    Column("ref_id", String(255), nullable=False),
    Index("firm_audit_references_on_target", "ref_type", "ref_id", "event_id"),
)


def create_all(bind: Engine | Connection) -> None:
    """Create the firm-audit table and stamp the Alembic baseline, so an auto-created schema
    stays ``alembic upgrade``-able later."""
    create_all_and_stamp(
        bind, metadata, migrations_package="firm.audit.migrations", version_table=VERSION_TABLE
    )


@event.listens_for(archive_policy, "after_create")
def _seed_policy(table: Table, connection: Connection, **kwargs: Any) -> None:
    """Only initial creation may install an inactive policy."""
    connection.execute(table.insert().values(id="1"))


def drop_all(bind: Engine | Connection) -> None:
    drop_all_and_unstamp(bind, metadata, version_table=VERSION_TABLE)
