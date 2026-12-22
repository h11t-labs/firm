"""``history()`` filtering and ``get()`` lookup by id."""

from __future__ import annotations

from datetime import timedelta

import pytest
from sqlalchemy import update

from firm._core.clock import now_utc
from firm._core.database import transaction
from firm.audit import AuditLog, events, schema


@pytest.fixture
def log(contract_backend):
    from firm.audit import S3Storage

    if "bucket" in contract_backend:
        source = AuditLog(
            storage=S3Storage(**contract_backend, log_id="00000000-0000-0000-0000-000000000001")
        )
    else:
        source = AuditLog(**contract_backend)
    with source:
        yield source


def test_filter_by_subject(log: AuditLog) -> None:
    log.record("a", subject=("Invoice", "1"))
    log.record("b", subject=("Invoice", "2"))
    rows = log.history(subject=("Invoice", "1"))
    assert [r["action"] for r in rows] == ["a"]


def test_filter_by_actor(log: AuditLog) -> None:
    log.record("a", actor=("User", "1"))
    log.record("b", actor=("User", "2"))
    rows = log.history(actor=("User", "2"))
    assert [r["action"] for r in rows] == ["b"]


def test_filter_by_action(log: AuditLog) -> None:
    log.record("invoice.paid")
    log.record("invoice.voided")
    rows = log.history(action="invoice.paid")
    assert [r["action"] for r in rows] == ["invoice.paid"]


def test_filter_by_correlation_id(log: AuditLog) -> None:
    log.record("a", correlation_id="req-1")
    log.record("b", correlation_id="req-2")
    rows = log.history(correlation_id="req-1")
    assert [r["action"] for r in rows] == ["a"]


def test_filter_by_since(audit: AuditLog) -> None:
    audit.record("old")
    with transaction(audit.engine) as conn:
        conn.execute(
            update(schema.audit_events)
            .where(schema.audit_events.c.action == "old")
            .values(created_at=now_utc() - timedelta(days=2))
        )
    audit.record("new")

    cutoff = now_utc() - timedelta(hours=1)
    rows = audit.history(since=cutoff)
    assert [r["action"] for r in rows] == ["new"]


def test_combined_filters_and_together(log: AuditLog) -> None:
    log.record("a", subject=("Invoice", "1"), actor=("User", "1"))
    log.record("a", subject=("Invoice", "1"), actor=("User", "2"))
    rows = log.history(action="a", subject=("Invoice", "1"), actor=("User", "1"))
    assert len(rows) == 1
    assert rows[0]["actor_id"] == "1"


def test_default_limit_and_order_newest_first(log: AuditLog) -> None:
    for i in range(5):
        log.record(f"e{i}")
    rows = log.history(limit=3)
    assert [r["action"] for r in rows] == ["e4", "e3", "e2"]


def test_no_match_returns_empty(log: AuditLog) -> None:
    log.record("a")
    assert log.history(action="nonexistent") == []


def test_get_returns_the_row_by_id(audit: AuditLog) -> None:
    audit.record("invoice.paid", subject=("Invoice", "1"), data={"amount": 100})
    row_id = audit.history()[0]["id"]
    with transaction(audit.engine) as conn:
        event = events.get(conn, row_id)
    assert event is not None
    assert event["action"] == "invoice.paid"
    assert event["subject_type"] == "Invoice"
    assert event["data"] == {"amount": 100}


def test_get_returns_none_when_missing(audit: AuditLog) -> None:
    with transaction(audit.engine) as conn:
        assert events.get(conn, 999999) is None


def test_filter_by_subject_type_alone(log: AuditLog) -> None:
    log.record("a", subject=("Invoice", "1"))
    log.record("b", subject=("Rule", "1"))
    rows = log.history(subject_type="Invoice")
    assert [r["action"] for r in rows] == ["a"]


def test_filter_by_subject_id_alone(log: AuditLog) -> None:
    log.record("a", subject=("Invoice", "1"))
    log.record("b", subject=("Rule", "1"))
    rows = log.history(subject_id="1")
    assert {r["action"] for r in rows} == {"a", "b"}


def test_filter_by_actor_type_alone(log: AuditLog) -> None:
    log.record("a", actor=("Model", "9"))
    log.record("b", actor=("User", "9"))
    rows = log.history(actor_type="Model")
    assert [r["action"] for r in rows] == ["a"]


def test_filter_by_actor_id_alone(log: AuditLog) -> None:
    log.record("a", actor=("Model", "9"))
    log.record("b", actor=("User", "9"))
    rows = log.history(actor_id="9")
    assert {r["action"] for r in rows} == {"a", "b"}


def test_split_subject_matches_paired_form(log: AuditLog) -> None:
    log.record("a", subject=("Invoice", "1"))
    log.record("b", subject=("Invoice", "2"))
    split = log.history(subject_type="Invoice", subject_id=1)
    paired = log.history(subject=("Invoice", "1"))
    assert split == paired
    assert [r["action"] for r in split] == ["a"]


def test_split_actor_matches_paired_form(log: AuditLog) -> None:
    log.record("a", actor=("Model", "9"))
    log.record("b", actor=("Model", "10"))
    split = log.history(actor_type="Model", actor_id=9)
    paired = log.history(actor=("Model", "9"))
    assert split == paired
    assert [r["action"] for r in split] == ["a"]


def test_mixing_subject_and_split_params_raises(log: AuditLog) -> None:
    with pytest.raises(ValueError, match="subject"):
        log.history(subject=("Invoice", "1"), subject_type="Invoice")
    with pytest.raises(ValueError, match="subject"):
        log.history(subject=("Invoice", "1"), subject_id="1")


def test_mixing_actor_and_split_params_raises(log: AuditLog) -> None:
    with pytest.raises(ValueError, match="actor"):
        log.history(actor=("User", "1"), actor_type="User")
    with pytest.raises(ValueError, match="actor"):
        log.history(actor=("User", "1"), actor_id="1")


def test_bare_string_actor_filters_by_type_only(log: AuditLog) -> None:
    log.record("a", actor="cron")
    log.record("b", actor=("User", "1"))
    rows = log.history(actor="cron")
    assert [r["action"] for r in rows] == ["a"]


def test_public_lookup(log: AuditLog) -> None:
    log.record("posted", subject=("Invoice", 42), data={"amount": 100})
    ident = log.history()[0]["id"]
    event = log.get(ident)
    assert event["action"] == "posted" and event["data"] == {"amount": 100}
    assert log.get(ident + 1) is None


def test_grouped_retry_preserves_receipts_and_history(log: AuditLog) -> None:
    group = [log.prepare(name, actor=("User", 3)) for name in ("created", "updated")]
    locators = log.write_many(group)
    assert log.write_many(group) == locators
    assert [log.get(item)["action"] for item in locators] == ["created", "updated"]
    assert [row["action"] for row in log.history(actor=("User", 3))] == ["updated", "created"]


def test_empty_split_filters_never_widen_search(log: AuditLog) -> None:
    log.record("a", subject=("Invoice", 333), actor=("User", 9))
    for field in ("actor_id", "actor_type", "subject_id", "subject_type"):
        filters = {field: ""}
        assert log.history(**filters) == log.search(**filters) == []
        assert log.count(**filters) == 0
    assert log.count() == 1
