"""Canonical row format and bounded verification projections."""

from __future__ import annotations

import json
from datetime import datetime
from types import SimpleNamespace
from typing import Any

from ...prepared import (
    EVENT_FIELDS,
)
from .journal import EventRef

#: Signed scalar columns, in table order (``data``/``changes``/``context`` are stored JSON text).
ROW_FIELDS = EVENT_FIELDS


def _when(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def decode_row(body: bytes, ref: EventRef) -> dict[str, Any] | None:
    """A well-formed event object as a row dict, or ``None`` for anything malformed."""
    try:
        value = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(value, dict) or "id" in value:
        return None
    if value.get("entry_id") != ref.entry_id:
        return None
    if not isinstance(value.get("created_at"), str) or _when(value["created_at"]) is None:
        return None
    for name in (*ROW_FIELDS, "row_mac", "key_id"):
        if value.get(name) is not None and not isinstance(value[name], str):
            return None
    if not isinstance(value.get("action"), str):
        return None
    return {**value, "id": ref.id}


def projection(key_id: int, key_entry: str, body: bytes | None) -> SimpleNamespace:
    """The bounded row projection verification reads, matching the SQL projection:
    strings cut one past their column limit, ``created_at`` as text, and ``oversized`` set for
    anything a well-formed row could not hold — which classifies it as tampered."""
    from ...verify import _MAX_JSON_CHARS, _MAX_SCALAR_CHARS

    limits = dict.fromkeys(ROW_FIELDS, _MAX_SCALAR_CHARS)
    limits.update(data=_MAX_JSON_CHARS, changes=_MAX_JSON_CHARS, context=_MAX_JSON_CHARS)
    limits.update(entry_id=26, row_mac=64, key_id=16)
    row = decode_row(body, EventRef(key_id, key_entry)) if body is not None else None
    values: dict[str, Any] = dict.fromkeys((*limits, "created_at"))
    oversized = True
    if row is not None and row["id"] == key_id and row["entry_id"] == key_entry:
        oversized = False
        for name, limit in limits.items():
            value = row.get(name)
            if value is not None and len(value) > limit:
                oversized = True
                value = value[: limit + 1]
            values[name] = value
        created = row["created_at"]
        if len(created) > 64:
            oversized = True
        values["created_at"] = created[:65]
    return SimpleNamespace(id=key_id, oversized=oversized, **values)


def row_dict(row: dict[str, Any]) -> dict[str, Any]:
    """An event as ``history()`` returns it: the SQL ``_row_to_dict`` shape."""
    from ...serialization import context_fields, load_json

    created = datetime.fromisoformat(row["created_at"])
    return {
        "id": row["id"],
        "action": row["action"],
        "subject_type": row.get("subject_type"),
        "subject_id": row.get("subject_id"),
        "subject_label": row.get("subject_label"),
        "actor_type": row.get("actor_type"),
        "actor_id": row.get("actor_id"),
        "actor_label": row.get("actor_label"),
        "correlation_id": row.get("correlation_id"),
        "data": load_json(row.get("data")),
        "changes": load_json(row.get("changes")),
        **context_fields(row.get("context")),
        "created_at": created,
    }


def jsonable(values: dict[str, Any]) -> dict[str, Any]:
    return {
        name: value.isoformat() if isinstance(value, datetime) else value
        for name, value in values.items()
    }
