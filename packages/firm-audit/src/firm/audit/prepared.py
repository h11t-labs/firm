"""Storage-independent, signed event envelopes for durable retries."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from decimal import InvalidOperation
from typing import Any

from .event_format import canonical
from .integrity import canonical_created_at
from .object_store import UnknownWriteOutcome

EVENT_FIELDS = (
    "action",
    "subject_type",
    "subject_id",
    "subject_label",
    "actor_type",
    "actor_id",
    "actor_label",
    "correlation_id",
    "data",
    "changes",
    "context",
)


@dataclass(frozen=True)
class PreparedEvent:
    """One event, fully formed (entry id, timestamp, signature) but not yet written.

    Persist ``body`` to retry identically after a process restart: every retry of the same body
    lands on the same event, whichever process sends it.
    """

    body: str

    @property
    def entry_id(self) -> str:
        return str(json.loads(self.body)["entry_id"])


class UnknownBatchOutcome(UnknownWriteOutcome):
    """Retry the entire input because any subset may already be durable."""

    def __init__(self, events: tuple[PreparedEvent, ...]) -> None:
        super().__init__("Audit batch outcome unknown. Retry exception.events")
        self.events = events


class UnknownEventOutcome(UnknownWriteOutcome):
    """The prepared event must be retried; its previous outcome is unknown."""

    def __init__(self, prepared: PreparedEvent) -> None:
        super().__init__("Audit write outcome unknown; retry exception.prepared")
        self.prepared = prepared


def freeze_values(values: dict[str, Any]) -> PreparedEvent:
    """Freeze the exact stored JSON strings and timestamp, including signature metadata."""
    body: dict[str, Any] = {**dict.fromkeys((*EVENT_FIELDS, "row_mac", "key_id")), **values}
    body["created_at"] = canonical_created_at(body["created_at"])
    return PreparedEvent(canonical(body).decode())


def decode_prepared(prepared: PreparedEvent) -> dict[str, Any]:
    from .serialization import link_pairs, load_json

    if not isinstance(prepared.body, str):
        raise ValueError("invalid prepared body")
    try:
        value = json.loads(prepared.body)
        if not isinstance(value, dict) or canonical(value).decode() != prepared.body:
            raise ValueError("event body must retain the canonical format produced by prepare()")
        if value.get("provenance") is not None and not isinstance(value["provenance"], dict):
            raise ValueError("invalid prepared provenance")
        for name in (*EVENT_FIELDS, "row_mac", "key_id"):
            if value.get(name) is not None and not isinstance(value[name], str):
                raise ValueError(f"invalid prepared field {name}")
        for name in ("data", "changes", "context"):
            load_json(value.get(name))
        for kind, ident in link_pairs(value.get("context")):
            if not isinstance(kind, str) or not isinstance(ident, str):
                raise ValueError("invalid prepared reference")
        if (
            not isinstance(value.get("created_at"), str)
            or datetime.fromisoformat(value["created_at"]).tzinfo is not None
        ):
            raise ValueError("expected naive UTC timestamp")
    except (
        TypeError,
        KeyError,
        AttributeError,
        IndexError,
        OverflowError,
        RecursionError,
        InvalidOperation,
    ) as exc:
        raise ValueError("malformed prepared event") from exc
    allowed = {*EVENT_FIELDS, "entry_id", "created_at", "row_mac", "key_id", "provenance"}
    if set(value) - allowed or not isinstance(value.get("action"), str):
        raise ValueError("not a prepared audit event")
    if not isinstance(value.get("entry_id"), str) or not value["entry_id"]:
        raise ValueError("prepared event has no entry id")
    return value
