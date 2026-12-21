"""Specs for the filtered job reads and the per-hour counts in :mod:`firm.queue.queries`."""

from __future__ import annotations

from datetime import timedelta

import pytest
from sqlalchemy import update

from firm._core.clock import now_utc
from firm.queue import queries, schema

GATEWAY = (
    "Traceback (most recent call last):\n"
    '  File "app/billing.py", line 3, in charge\n'
    "    raise GatewayTimeout('upstream did not answer')\n"
    "app.errors.GatewayTimeout: upstream did not answer\n"
)
SMTP = "Traceback (most recent call last):\n  ...\nsmtplib.SMTPRecipientsRefused: 550 refused\n"
CHAINED = (
    "Traceback (most recent call last):\n  ...\nKeyError: 'id'\n\n"
    "During handling of the above exception, another exception occurred:\n\n"
    "Traceback (most recent call last):\n  ...\nValueError: bad id\n"
)


def _seed_failures(seed) -> dict[str, int]:
    return {
        "charge1": seed.failed(error=GATEWAY, queue="billing", class_name="app.Charge"),
        "charge2": seed.failed(error=GATEWAY, queue="default", class_name="app.Charge"),
        "mail": seed.failed(error=SMTP, queue="mailers", class_name="app.SendWelcome"),
        "chained": seed.failed(error=CHAINED, queue="default", class_name="app.Reindex"),
    }


def test_filtered_jobs_narrow_by_queue_class_exception_and_search(engine, seed) -> None:
    ids = _seed_failures(seed)
    with engine.connect() as conn:

        def found(**filters) -> set[int]:
            return {row["id"] for row in queries.filtered_jobs(conn, "failed", **filters)}

        assert found() == set(ids.values())
        assert found(queue="billing") == {ids["charge1"]}
        assert found(class_name="app.Charge") == {ids["charge1"], ids["charge2"]}
        assert found(exception="GatewayTimeout") == {ids["charge1"], ids["charge2"]}
        assert found(exception="GatewayTimeout", queue="default") == {ids["charge2"]}
        assert found(search="WELCOME") == {ids["mail"]}  # case-insensitive substring
        assert found(search="%") == set()  # LIKE wildcards in the search are literal
        assert found(exception="Timeout") == set()  # a whole class name, not a fragment
        rows = queries.filtered_jobs(conn, "failed", exception="SMTPRecipientsRefused")
    assert rows[0]["error"] == SMTP


def test_the_exception_filter_also_matches_an_earlier_exception_in_a_chain(engine, seed) -> None:
    ids = _seed_failures(seed)
    with engine.connect() as conn:
        final = queries.filtered_jobs(conn, "failed", exception="ValueError")
        earlier = queries.filtered_jobs(conn, "failed", exception="KeyError")
    assert [row["id"] for row in final] == [ids["chained"]]
    # The documented approximation: the chained-from exception matches too.
    assert [row["id"] for row in earlier] == [ids["chained"]]


def test_count_and_ids_use_the_same_filters_as_the_list(engine, seed) -> None:
    ids = _seed_failures(seed)
    with engine.connect() as conn:
        assert queries.count_jobs(conn, "failed") == 4
        assert queries.count_jobs(conn, "failed", exception="GatewayTimeout") == 2
        assert queries.count_jobs(conn, "failed", search="charge", queue="billing") == 1
        matched = queries.job_ids(conn, "failed", class_name="app.Charge")
        assert matched == sorted([ids["charge1"], ids["charge2"]])
        assert queries.job_ids(conn, "failed", class_name="app.Charge", after=matched[0]) == [
            matched[1]
        ]
        assert queries.job_ids(conn, "failed", limit=1) == [min(ids.values())]
        among = queries.job_ids(conn, "failed", among=[ids["mail"], 99999])
    assert among == [ids["mail"]]


def test_job_ids_for_another_state_ignore_failed_jobs(engine, seed) -> None:
    ready = seed.ready()
    failed = seed.failed()
    with engine.connect() as conn:
        assert queries.job_ids(conn, "ready", among=[ready, failed]) == [ready]
        assert queries.count_jobs(conn, "finished") == 0


def test_the_exception_filter_is_for_failed_jobs_only(engine) -> None:
    with engine.connect() as conn, pytest.raises(ValueError, match="failed jobs only"):
        queries.filtered_jobs(conn, "ready", exception="ValueError")


def test_job_groups_count_per_queue_and_class_within_the_other_filters(engine, seed) -> None:
    _seed_failures(seed)
    seed.ready(queue="default")
    with engine.connect() as conn:
        by_queue = queries.job_groups(conn, "failed", "queue")
        by_class = queries.job_groups(conn, "failed", "class", queue="default")
        gateway_queues = queries.job_groups(conn, "failed", "queue", exception="GatewayTimeout")
        with pytest.raises(ValueError, match="unknown grouping"):
            queries.job_groups(conn, "failed", "priority")
    assert by_queue == [
        {"name": "default", "count": 2},
        {"name": "billing", "count": 1},
        {"name": "mailers", "count": 1},
    ]
    assert by_class == [{"name": "app.Charge", "count": 1}, {"name": "app.Reindex", "count": 1}]
    assert {g["name"] for g in gateway_queues} == {"billing", "default"}


def test_failed_exceptions_counts_exactly_only_within_its_sample(engine, seed) -> None:
    _seed_failures(seed)
    with engine.connect() as conn:
        everything = queries.failed_exceptions(conn)
        in_default = queries.failed_exceptions(conn, queue="default")
        from_one_row = queries.failed_exceptions(conn, sample=1)
    assert everything == [
        {"name": "GatewayTimeout", "count": 2},
        {"name": "SMTPRecipientsRefused", "count": 1},
        {"name": "ValueError", "count": 1},
    ]
    assert in_default == [
        {"name": "GatewayTimeout", "count": 1},
        {"name": "ValueError", "count": 1},
    ]
    # More failures than the sample: the names stay, but nothing searches every traceback.
    assert from_one_row == [{"name": "ValueError", "count": None}]


def test_job_ids_up_to_a_mark_leave_out_later_failures(engine, seed) -> None:
    first = seed.failed()
    with engine.connect() as conn:
        mark = queries.newest_failure(conn)
    later = seed.failed()
    with engine.connect() as conn:
        assert queries.job_ids(conn, "failed", failed_upto=mark) == [first]
        assert queries.job_ids(conn, "failed") == [first, later]
        with pytest.raises(ValueError, match="failed jobs only"):
            queries.job_ids(conn, "ready", failed_upto=mark)


def test_exception_name_is_not_taken_from_inside_a_multi_line_message() -> None:
    error = (
        "Traceback (most recent call last):\n  ...\npsycopg.errors.UniqueViolation: duplicate key\n"
        "DETAIL:  Key (id)=(1) already exists.\n\n"
        "The above exception was the direct cause of the following exception:\n\n"
        "Traceback (most recent call last):\n  ...\n"
        "sqlalchemy.exc.IntegrityError: (psycopg.errors.UniqueViolation) duplicate key\n"
        "DETAIL:  Key (id)=(1) already exists.\n[SQL: INSERT ...]\n"
    )
    assert queries.exception_name(error) == "IntegrityError"


def test_exception_name_reads_the_last_exception_line() -> None:
    assert queries.exception_name(GATEWAY) == "GatewayTimeout"
    assert queries.exception_name(CHAINED) == "ValueError"
    assert queries.exception_name("Traceback...\nStopIteration\n") == "StopIteration"
    assert queries.exception_name("something went wrong") is None
    assert queries.exception_name(None) is None


def test_jobs_per_hour_buckets_finished_and_failed(engine, seed) -> None:
    now = now_utc()
    recent_finished = seed.finished()
    old_finished = seed.finished()
    failed = seed.failed()
    with engine.begin() as conn:
        conn.execute(
            update(schema.jobs)
            .where(schema.jobs.c.id == recent_finished)
            .values(finished_at=now - timedelta(minutes=10))
        )
        conn.execute(
            update(schema.jobs)
            .where(schema.jobs.c.id == old_finished)
            .values(finished_at=now - timedelta(hours=3, minutes=30))
        )
        conn.execute(
            update(schema.failed_executions)
            .where(schema.failed_executions.c.job_id == failed)
            .values(created_at=now - timedelta(hours=30))  # outside the window
        )
    with engine.connect() as conn:
        hours = queries.jobs_per_hour(conn, now)
        with pytest.raises(ValueError, match="hours"):
            queries.jobs_per_hour(conn, now, hours=0)
    assert len(hours) == 24
    assert hours[-1] == {"finished": 1, "failed": 0}
    assert hours[-4] == {"finished": 1, "failed": 0}
    assert sum(h["finished"] for h in hours) == 2
    assert sum(h["failed"] for h in hours) == 0
