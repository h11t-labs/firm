"""Row-level audit I/O: the append-only write primitive and the read query.

``append`` is the *only* function in this package that inserts a row — both the module-level
``firm.audit.record`` and ``AuditLog.record`` funnel through it, which is what makes the
append-only contract enforceable: there is one writer, and it only inserts. (The only other
mutator anywhere in the package is :mod:`.retention`'s opt-in, age-based pruning.)
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime
from typing import Any, NamedTuple, Union

from sqlalchemy import Connection, select

from .._core.clock import now_utc
from . import schema
from .integrity import Key, new_ulid, row_mac
from .serialization import context_fields, dump_context, dump_json, load_json

_audits = schema.audit_events

#: The scalar columns that are ``VARCHAR(n)`` on MySQL — a value longer than the column width is
#: silently truncated under a non-strict ``sql_mode``, leaving the *stored* bytes different
#: from the *signed* bytes and make an untouched row verify as TAMPERED. Each mapped to its width,
#: read from the schema (not hard-coded) so the guard tracks the column definition if it is widened.
_VARCHAR_SIGNED_COLUMNS = (
    "action",
    "subject_type",
    "subject_id",
    "subject_label",
    "actor_type",
    "actor_id",
    "actor_label",
    "correlation_id",
)
#: ``name -> max character width`` for the columns above, resolved once from the schema. ``getattr``
#: keeps the type checker happy (only ``String`` carries ``length``) and skips any non-length type.
_VARCHAR_LIMITS: dict[str, int] = {
    name: length
    for name in _VARCHAR_SIGNED_COLUMNS
    if isinstance(length := getattr(_audits.c[name].type, "length", None), int)
}

#: The JSON payload columns are ``TEXT``; MySQL ``TEXT`` holds at most 65535 **bytes** and silently
#: truncates a longer value under a non-strict ``sql_mode``. ``Text`` carries no length in the
#: SQLAlchemy column definition, so this dialect limit lives here as a constant.
_JSON_SIGNED_COLUMNS = ("data", "changes", "context")
_TEXT_MAX_BYTES = 65535


def _validate_signed_lengths(values: dict[str, Any]) -> None:
    """Reject a value MySQL would silently truncate, *before* the insert (fail loud, not silent).

    Runs only on the signed write path (a key is configured): under tamper-evidence a truncated
    value makes the untouched row verify as TAMPERED, so a length that would be clipped is a hard
    :class:`ValueError` at ``record()`` time rather than silent corruption discovered later by a
    false alarm. The un-keyed path never calls this — its behavior stays byte-identical to the
    pre-tamper-evidence insert (a non-strict MySQL truncates as it always did, no MAC to break).
    """
    for name, limit in _VARCHAR_LIMITS.items():
        value = values.get(name)
        if value is not None and len(value) > limit:
            raise ValueError(
                f"audit {name} is {len(value)} characters but the {name} column holds at most "
                f"{limit}; a longer value is silently truncated under a non-strict MySQL and would "
                "make the row verify as TAMPERED. Shorten it (put large detail in data=)."
            )
    for name in _JSON_SIGNED_COLUMNS:
        value = values.get(name)
        if value is not None:
            nbytes = len(value.encode("utf-8"))
            if nbytes > _TEXT_MAX_BYTES:
                raise ValueError(
                    f"audit {name} JSON is {nbytes} bytes but MySQL TEXT holds at most "
                    f"{_TEXT_MAX_BYTES}; a longer payload is silently truncated under a non-strict "
                    "MySQL and would make the row verify as TAMPERED. Store less, or split it."
                )


class Ref(NamedTuple):
    """An explicit audit reference; each of ``type``, ``id`` and ``name`` is independently optional.

    ``name`` is a human-readable label captured at event time (an email, a title) and stored so the
    row stays legible after the referenced record is deleted or renamed. It is display-only — no
    filter ever touches it. Use ``Ref`` when you want to attach a name or be explicit; a plain
    ``("Type", id)`` tuple, a bare ``"label"`` string, or a domain object with ``.id`` all work too.
    """

    type: str | None = None
    id: Any | None = None
    name: str | None = None


# Anything acceptable as a subject/actor: a domain object with ``.id`` (or a ``__firm_audit_ref__``
# method), an explicit ``("Type", id)`` tuple, a :class:`Ref`, a bare ``"label"`` string (a role/
# kind — stored as the *type*), or ``None``.
Reference = Union[Any, "Ref", tuple, str, None]
Subject = Reference  # backwards-compatible alias for the old name


def _norm(value: Any) -> str | None:
    """Coerce one reference part to a non-empty string, or ``None``. Empty string collapses to
    ``None`` so absent / ``None`` / ``""`` are one canonical "no value" (never the literal
    ``"None"``)."""
    if value is None:
        return None
    text = str(value)
    return text or None


def _ref(obj: Reference) -> tuple[str | None, str | None, str | None]:
    """Coerce any accepted reference form to ``(type, id, name)`` strings, each optional.

    Accepts ``None`` → all null; a bare ``"label"`` string → ``type`` (a role/kind, e.g.
    ``"cron"``); a :class:`Ref`; an explicit ``("Type", id)`` 2-tuple; an object exposing
    ``__firm_audit_ref__()`` (its return value is coerced in turn); or any domain object with
    ``.id`` → ``(ClassName, id)``.
    """
    if obj is None:
        return None, None, None
    if isinstance(obj, str):
        return _norm(obj), None, None
    if isinstance(obj, Ref):  # before the generic tuple branch — Ref *is* a tuple
        return _norm(obj.type), _norm(obj.id), _norm(obj.name)
    if isinstance(obj, tuple):
        if len(obj) != 2:
            raise TypeError(
                f"a tuple reference must be (type, id); got {len(obj)} elements. "
                "Use Ref(type, id, name=...) to attach a display name."
            )
        kind, ident = obj
        return _norm(kind), _norm(ident), None
    hook = getattr(obj, "__firm_audit_ref__", None)
    if callable(hook):
        return _ref(hook())
    if not hasattr(obj, "id"):
        raise TypeError(
            f"{type(obj).__name__} is not a valid audit reference; pass a domain object with "
            '`.id`, an ("Type", id) tuple, a Ref, or a plain "label" string.'
        )
    return type(obj).__name__, _norm(obj.id), None


def _snapshot(obj: Reference) -> tuple[str, str, str | None]:
    kind, ident, label = _ref(obj)
    if not kind or not ident:
        raise ValueError("related objects require both type and id")
    if len(kind) > 255 or len(ident) > 255:
        raise ValueError("reference type and id must each fit 255 characters")
    return kind, ident, label


def snapshots(items: Iterable[Reference]) -> tuple[Ref, ...]:
    return tuple(Ref(*_snapshot(item)) for item in items)


def _links(
    items: Iterable[Reference], subject: tuple[str | None, str | None]
) -> list[dict[str, Any]]:
    names: dict[tuple[str, str], str | None] = {}
    for item in items:
        kind, ident, label = _snapshot(item)
        pair = (kind, ident)
        if pair != subject:
            names[pair] = label or names.get(pair)
    return [{"type": k, "id": i, "name": names[k, i]} for k, i in sorted(names)]


def index_links(conn: Connection, event_id: int, links: list[dict[str, Any]]) -> None:
    """Insert the normalized lookup keys in the event transaction."""
    conn.execute(
        schema.audit_references.insert(),
        [
            {"event_id": event_id, "position": pos, "ref_type": link["type"], "ref_id": link["id"]}
            for pos, link in enumerate(links)
        ],
    )


def related_predicate(obj: Reference) -> Any:
    """Use both target indexes before ordering and limiting the combined timeline."""
    kind, ident, _ = _snapshot(obj)
    refs = schema.audit_references.c
    direct = select(_audits.c.id).where(
        _audits.c.subject_type == kind, _audits.c.subject_id == ident
    )
    linked = select(refs.event_id).where(refs.ref_type == kind, refs.ref_id == ident)
    return _audits.c.id.in_(direct.union_all(linked))


def append(
    conn: Connection,
    *,
    action: str,
    subject: Reference = None,
    actor: Reference = None,
    data: dict[str, Any] | None = None,
    changes: dict[str, Any] | None = None,
    correlation_id: str | None = None,
    references: Iterable[Reference] = (),
    context: dict[str, Any] | None = None,
    key: Key | None = None,
) -> None:
    """Insert one audit row on ``conn``. The sole mutating call on the write path.

    Without links or ``key`` this is exactly the pre-tamper-evidence insert: the same columns, one
    statement, no extra reads or round-trips, ``entry_id``/``row_mac``/``key_id`` left NULL.

    With ``key`` (Layer 1) the writer additionally, still in this one INSERT and without any
    coordination: mints a ULID ``entry_id``, captures ``created_at`` **once** and feeds that
    same value to both the MAC input and the row (two ``now_utc()`` calls would differ by
    microseconds and make the row verify as TAMPERED), and computes ``row_mac`` over the
    canonical row. The JSON payloads are serialized once and fed verbatim to both the MAC and
    the insert, so the signed bytes are exactly the bytes stored.
    """
    subject_type, subject_id, subject_label = _ref(subject)
    actor_type, actor_id, actor_label = _ref(actor)
    data_json = dump_json(data)
    changes_json = dump_json(changes)
    links = _links(references, (subject_type, subject_id))
    context_json = dump_context(context, links)
    if links and context_json and len(context_json.encode()) > _TEXT_MAX_BYTES:
        raise ValueError("combined audit references and context exceed 65535 bytes")
    values: dict[str, Any] = {
        "action": action,
        "subject_type": subject_type,
        "subject_id": subject_id,
        "subject_label": subject_label,
        "actor_type": actor_type,
        "actor_id": actor_id,
        "actor_label": actor_label,
        "correlation_id": correlation_id,
        "data": data_json,
        "changes": changes_json,
        "context": context_json,
        "created_at": now_utc(),
    }
    if key is not None:
        _validate_signed_lengths(values)
        entry_id = new_ulid(values["created_at"])
        values["entry_id"] = entry_id
        values["key_id"] = key.id
        values["row_mac"] = row_mac(
            key,
            entry_id=entry_id,
            action=action,
            subject_type=subject_type,
            subject_id=subject_id,
            subject_label=subject_label,
            actor_type=actor_type,
            actor_id=actor_id,
            actor_label=actor_label,
            correlation_id=correlation_id,
            data=data_json,
            changes=changes_json,
            context=context_json,
            created_at=values["created_at"],
        )
    result = conn.execute(_audits.insert().values(**values))
    if links:
        primary_key = result.inserted_primary_key
        if primary_key is None:
            raise ValueError("provider did not return audit event identity")
        index_links(conn, primary_key[0], links)


def _row_to_dict(row: Any) -> dict[str, Any]:
    return {
        "id": row.id,
        "action": row.action,
        "subject_type": row.subject_type,
        "subject_id": row.subject_id,
        "subject_label": row.subject_label,
        "actor_type": row.actor_type,
        "actor_id": row.actor_id,
        "actor_label": row.actor_label,
        "correlation_id": row.correlation_id,
        "data": load_json(row.data),
        "changes": load_json(row.changes),
        **context_fields(row.context),
        "created_at": row.created_at,
    }


def get(conn: Connection, event_id: int) -> dict[str, Any] | None:
    """Fetch a single event by id, or ``None`` if it doesn't exist."""
    row = conn.execute(select(_audits).where(_audits.c.id == event_id)).first()
    return None if row is None else _row_to_dict(row)


def history(
    conn: Connection,
    *,
    subject: Reference = None,
    related_to: Reference = None,
    subject_type: str | None = None,
    subject_id: Any | None = None,
    actor: Reference = None,
    actor_type: str | None = None,
    actor_id: Any | None = None,
    action: str | None = None,
    correlation_id: str | None = None,
    since: datetime | None = None,
    limit: int = 100,
) -> list[dict[str, Any]]:
    """Read matching rows, newest first. Filters only ever hit indexed scalar columns — never
    the ``data``/``changes``/``context`` JSON-string payloads, nor the display-only labels.

    ``subject``/``actor`` filter on the ``(type, id)`` of any accepted reference (a domain object,
    an explicit tuple, a :class:`Ref`, or a bare ``"label"`` string → type only — any ``name`` is
    ignored for filtering); ``subject_type``/``subject_id``/``actor_type``/``actor_id`` filter on
    either half independently, so e.g. ``subject_type="Invoice"`` alone matches every invoice
    regardless of id. Passing both forms for the same field is a ``ValueError`` rather than
    silently picking one. A ``None`` id (paired or split) means "no filter on id", not "id is null"
    — there is no way to match rows where the id column is literally null.
    """
    if subject is not None and (subject_type is not None or subject_id is not None):
        raise ValueError("pass either subject= or subject_type=/subject_id=, not both")
    if actor is not None and (actor_type is not None or actor_id is not None):
        raise ValueError("pass either actor= or actor_type=/actor_id=, not both")

    stmt = select(_audits).order_by(_audits.c.id.desc()).limit(limit)
    if subject is not None:
        subject_type, subject_id, _ = _ref(subject)
    if subject_type is not None:
        stmt = stmt.where(_audits.c.subject_type == subject_type)
    if subject_id is not None:
        stmt = stmt.where(_audits.c.subject_id == str(subject_id))
    if actor is not None:
        actor_type, actor_id, _ = _ref(actor)
    if actor_type is not None:
        stmt = stmt.where(_audits.c.actor_type == actor_type)
    if actor_id is not None:
        stmt = stmt.where(_audits.c.actor_id == str(actor_id))
    if action is not None:
        stmt = stmt.where(_audits.c.action == action)
    if correlation_id is not None:
        stmt = stmt.where(_audits.c.correlation_id == correlation_id)
    if related_to is not None:
        stmt = stmt.where(related_predicate(related_to))
    if since is not None:
        stmt = stmt.where(_audits.c.created_at >= since)
    return [_row_to_dict(row) for row in conn.execute(stmt).all()]
