"""Retention + manual-retry specs."""

from __future__ import annotations

from collections.abc import Callable
from datetime import timedelta

from sqlalchemy import Engine, select, update

import firm.queue as bq
from firm._core.clock import now_utc
from firm._core.config import Runtime
from firm.queue import config, maintenance, schema
from firm.queue.worker import run_ready


@bq.job()
def ok_job() -> None:
    pass


@bq.job(attempts=1)
def boom_job() -> None:
    raise ValueError("x")


@bq.job(concurrency={"limit": 1, "duration": 60})
def limited_job(n: int = 0) -> None:
    pass


def test_clear_finished_removes_preserved_jobs(runtime: Runtime, count: Callable[..., int]) -> None:
    ok_job.enqueue()
    run_ready(runtime)
    assert count(schema.jobs) == 1
    assert maintenance.clear_finished(runtime) == 1
    assert count(schema.jobs) == 0


def test_clear_finished_respects_older_than(
    runtime: Runtime, engine: Engine, count: Callable[..., int]
) -> None:
    ok_job.enqueue()
    run_ready(runtime)
    assert maintenance.clear_finished(runtime, older_than=timedelta(hours=1)) == 0
    with engine.begin() as conn:
        conn.execute(update(schema.jobs).values(finished_at=now_utc() - timedelta(hours=2)))
    assert maintenance.clear_finished(runtime, older_than=timedelta(hours=1)) == 1


def test_retry_failed_moves_back_to_ready(runtime: Runtime, count: Callable[..., int]) -> None:
    boom_job.enqueue()
    run_ready(runtime)
    assert count(schema.failed_executions) == 1

    with runtime.engine.connect() as conn:
        job_id = conn.execute(select(schema.failed_executions.c.job_id)).scalar()
    assert maintenance.retry_failed(runtime, job_id) is True
    assert count(schema.failed_executions) == 0
    assert count(schema.ready_executions) == 1


def test_retry_all_failed(runtime: Runtime, count: Callable[..., int]) -> None:
    boom_job.enqueue()
    boom_job.enqueue()
    run_ready(runtime)
    assert count(schema.failed_executions) == 2
    assert maintenance.retry_all_failed(runtime) == 2
    assert count(schema.failed_executions) == 0
    assert count(schema.ready_executions) == 2


def test_retry_all_failed_batches(runtime: Runtime, count: Callable[..., int]) -> None:
    # retry_all_failed processes in chunks: with batch_size=2 over 3 failed jobs it takes two
    # passes, and every job is re-enqueued to ready with its failed row cleared.
    for _ in range(3):
        boom_job.enqueue()
    run_ready(runtime)
    assert count(schema.failed_executions) == 3

    assert maintenance.retry_all_failed(runtime, batch_size=2) == 3
    assert count(schema.failed_executions) == 0
    assert count(schema.ready_executions) == 3


def test_retry_all_failed_retries_each_job_once(
    runtime: Runtime, count: Callable[..., int]
) -> None:
    """A job that fails again while retry_all_failed is still working through the backlog is
    not retried a second time by the same call: the chunks walk job ids up to the highest one
    failed at the start, instead of looping until no failed rows are left."""
    from collections.abc import Iterator
    from contextlib import contextmanager
    from types import SimpleNamespace

    from sqlalchemy import Connection
    from sqlalchemy import delete as sa_delete
    from sqlalchemy import insert as sa_insert

    boom_job.enqueue()
    boom_job.enqueue()
    run_ready(runtime)
    assert count(schema.failed_executions) == 2

    real = runtime.engine
    chunks = 0

    @contextmanager
    def begin(engine: Engine) -> Iterator[Connection]:
        # Fast workers: by the time the next chunk starts, whatever the previous one re-readied
        # has been claimed and has failed again (for two rounds, so a regression still ends).
        nonlocal chunks
        chunks += 1
        with runtime.dialect.begin_claim_tx(engine) as conn:
            if 1 < chunks <= 3:
                ready = schema.ready_executions
                for job_id in conn.execute(select(ready.c.job_id)).scalars().all():
                    conn.execute(sa_delete(ready).where(ready.c.job_id == job_id))
                    conn.execute(
                        sa_insert(schema.failed_executions).values(job_id=job_id, error="again")
                    )
            yield conn

    racing = SimpleNamespace(
        engine=real,
        dialect=SimpleNamespace(begin_claim_tx=begin, with_row_lock=runtime.dialect.with_row_lock),
    )
    assert maintenance.retry_all_failed(racing, batch_size=1) == 2


def test_retry_all_failed_resets_attempts(runtime: Runtime, engine: Engine) -> None:
    # The batched path mirrors retry_failed's per-job state reset (attempts -> 0, finished_at
    # cleared) so a retried job gets a fresh run.
    boom_job.enqueue()
    run_ready(runtime)
    assert maintenance.retry_all_failed(runtime) == 1
    with engine.connect() as conn:
        row = conn.execute(select(schema.jobs.c.attempts, schema.jobs.c.finished_at)).one()
    assert row.attempts == 0
    assert row.finished_at is None


def test_discard_forfeits_slot_promoted_concurrently(
    runtime: Runtime, engine: Engine, count: Callable[..., int]
) -> None:
    """A discard must not leak a concurrency slot when a dispatcher promotes the same scheduled
    job concurrently. discard_job now locks the jobs row up front, so it serializes against the
    promotion (FOR UPDATE on Postgres/MySQL; BEGIN IMMEDIATE on SQLite) and forfeits the slot the
    promotion acquired. On SQLite the race can't actually occur — BEGIN IMMEDIATE already
    serializes writers — so here the locking path is exercised functionally; on Postgres/MySQL
    (when configured via the backend fixture) the same test genuinely covers the row lock."""
    import threading
    import time as _time
    from datetime import timedelta as _td

    from sqlalchemy import insert as sa_insert
    from sqlalchemy import select as sa_select

    key = "promote-race"
    with engine.begin() as conn:
        job_a = conn.execute(
            sa_insert(schema.jobs).values(
                queue_name="default", class_name="J", priority=0, concurrency_key=key
            )
        ).inserted_primary_key[0]
        job_b = conn.execute(
            sa_insert(schema.jobs).values(
                queue_name="default", class_name="J", priority=0, concurrency_key=key
            )
        ).inserted_primary_key[0]
        # A holds the only slot (value 0); B waits blocked behind it.
        conn.execute(
            sa_insert(schema.semaphores).values(
                key=key, value=0, expires_at=now_utc() + _td(seconds=60)
            )
        )
        conn.execute(
            sa_insert(schema.blocked_executions).values(
                job_id=job_b,
                queue_name="default",
                priority=0,
                concurrency_key=key,
                expires_at=now_utc() + _td(seconds=60),
            )
        )

    outcome: dict[str, bool] = {}
    done = threading.Event()

    def _discarder() -> None:
        outcome["discarded"] = maintenance.discard_job(runtime, job_a)
        done.set()

    discarder = threading.Thread(target=_discarder)
    # A dispatcher mid-promotion of A: hold A's jobs row FOR UPDATE (as dispatch_once does via
    # its scheduled⋈jobs join) and insert its ready row — uncommitted.
    with runtime.dialect.begin_claim_tx(engine) as conn:
        conn.execute(
            runtime.dialect.with_row_lock(
                sa_select(schema.jobs.c.id).where(schema.jobs.c.id == job_a)
            )
        )
        conn.execute(
            sa_insert(schema.ready_executions).values(
                job_id=job_a, queue_name="default", priority=0
            )
        )
        discarder.start()
        _time.sleep(0.3)
        assert not done.is_set(), "discard slipped past a concurrent promotion"
    discarder.join(10)

    assert outcome["discarded"] is True
    assert count(schema.blocked_executions) == 0  # B was promoted
    assert count(schema.ready_executions) == 1  # A's ready cascaded away; B is now ready
    # The slot moved to B rather than leaking: capacity stays exhausted.
    with engine.connect() as conn:
        value = conn.execute(sa_select(schema.semaphores.c.value)).scalar()
    assert value == 0


def test_discard_job_only_failed_refuses_a_job_that_was_retried(runtime, seed) -> None:
    failed = seed.failed()
    retried = seed.failed()
    assert maintenance.retry_failed(runtime, retried)
    assert maintenance.discard_job(runtime, retried, only_failed=True) is False
    assert maintenance.discard_job(runtime, failed, only_failed=True) is True
    assert maintenance.discard_job(runtime, retried) is True  # unchanged without it


def test_discard_job_deletes_job_and_executions(
    runtime: Runtime, count: Callable[..., int]
) -> None:
    job_id = ok_job.enqueue()
    assert maintenance.discard_job(runtime, job_id) is True
    assert count(schema.jobs) == 0
    assert count(schema.ready_executions) == 0
    assert maintenance.discard_job(runtime, job_id) is False  # already gone


def test_discard_job_refuses_claimed(
    runtime: Runtime, engine: Engine, count: Callable[..., int]
) -> None:
    from firm.queue.claim import claim_ready

    job_id = ok_job.enqueue()
    # A real claim: the ready row is consumed and the claim row written atomically.
    assert claim_ready(engine, runtime.dialect, ["*"], 5, None) == [job_id]
    assert maintenance.discard_job(runtime, job_id) is False
    assert count(schema.jobs) == 1
    assert count(schema.claimed_executions) == 1


def test_discard_slot_holder_promotes_next_blocked(
    runtime: Runtime, count: Callable[..., int]
) -> None:
    """Discarding the ready job that holds the only concurrency slot hands the slot to the
    next blocked job — no stranding until the semaphore-expiry failsafe."""
    first = limited_job.enqueue(1)  # acquires the slot -> ready
    limited_job.enqueue(2)  # blocked behind it
    assert count(schema.blocked_executions) == 1

    assert maintenance.discard_job(runtime, first) is True
    assert count(schema.blocked_executions) == 0
    assert count(schema.ready_executions) == 1  # the second job was promoted
    # The slot moved with the promotion: semaphore capacity is still exhausted.
    with runtime.engine.connect() as conn:
        value = conn.execute(select(schema.semaphores.c.value)).scalar()
    assert value == 0


def test_discard_slot_holder_releases_capacity_when_none_blocked(runtime: Runtime) -> None:
    job_id = limited_job.enqueue(1)
    assert maintenance.discard_job(runtime, job_id) is True
    with runtime.engine.connect() as conn:
        value = conn.execute(select(schema.semaphores.c.value)).scalar()
    assert value == 1  # the held unit was returned


def test_preserve_finished_false_deletes_on_finish(
    db_url: str, engine: Engine, count: Callable[..., int]
) -> None:
    rt = config.configure(database_url=db_url, preserve_finished_jobs=False)
    try:
        ok_job.enqueue()
        run_ready(rt)
        assert count(schema.jobs) == 0
    finally:
        config.set_runtime(None)
        rt.reset()


def test_discard_refuses_job_being_claimed_concurrently(
    runtime: Runtime, engine, add_ready, count: Callable[..., int]
) -> None:
    """Q-F7: the old non-locking claimed-check could report "discarded" while a racing claim
    transaction went on to run the job anyway. Taking the ready row first serializes the
    discard against the in-flight claim, which must win."""
    import threading
    import time as _time

    from sqlalchemy import delete as sa_delete
    from sqlalchemy import insert as sa_insert
    from sqlalchemy import select as sa_select

    from firm._core.clock import now_utc

    job_id = add_ready()
    outcome: dict[str, bool] = {}
    done = threading.Event()

    def _discarder() -> None:
        outcome["discarded"] = maintenance.discard_job(runtime, job_id)
        done.set()

    discarder = threading.Thread(target=_discarder)
    with runtime.dialect.begin_claim_tx(engine) as conn:
        # An in-flight claim: ready row locked, claim inserted, ready deleted — uncommitted.
        picked = conn.execute(
            runtime.dialect.with_skip_locked(
                sa_select(schema.ready_executions.c.id, schema.ready_executions.c.job_id).where(
                    schema.ready_executions.c.job_id == job_id
                )
            )
        ).one()
        conn.execute(
            sa_insert(schema.claimed_executions).values(job_id=job_id, created_at=now_utc())
        )
        conn.execute(
            sa_delete(schema.ready_executions).where(schema.ready_executions.c.id == picked.id)
        )
        discarder.start()
        _time.sleep(0.3)
        assert not done.is_set(), "discard slipped past an in-flight claim"
    discarder.join(10)

    assert outcome["discarded"] is False
    assert count(schema.jobs) == 1
    assert count(schema.claimed_executions) == 1


def test_discard_does_not_deadlock_with_a_claim_in_progress(
    runtime: Runtime, engine, add_ready, count: Callable[..., int], is_sqlite: bool
) -> None:
    """A claim in progress holds the ready row, then takes a key-share lock on the jobs row
    through the claimed_executions foreign key. discard_job locks the jobs row first, so it must
    not then wait on that ready row: on Postgres/MySQL the two would deadlock and one of them be
    aborted. The discard backs off instead (the job is being claimed) and the claim goes through.
    On SQLite BEGIN IMMEDIATE serializes the two, with the same outcome."""
    import threading
    import time as _time

    from sqlalchemy import delete as sa_delete
    from sqlalchemy import insert as sa_insert
    from sqlalchemy import select as sa_select

    job_id = add_ready()
    outcome: dict[str, object] = {}

    def _discarder() -> None:
        try:
            outcome["discarded"] = maintenance.discard_job(runtime, job_id)
        except Exception as exc:  # a deadlock victim surfaces here
            outcome["error"] = exc

    discarder = threading.Thread(target=_discarder)
    with runtime.dialect.begin_claim_tx(engine) as conn:
        # The claim has picked (locked) the ready row, but not yet inserted its claim.
        picked = conn.execute(
            runtime.dialect.with_skip_locked(
                sa_select(schema.ready_executions.c.id).where(
                    schema.ready_executions.c.job_id == job_id
                )
            )
        ).one()
        discarder.start()
        if is_sqlite:
            _time.sleep(0.3)  # BEGIN IMMEDIATE holds the discard back until we commit
        else:
            # The discard takes the jobs row lock, meets the ready row we hold, and backs off
            # instead of waiting on it — so it is done before the claim goes on.
            discarder.join(5)
            assert not discarder.is_alive(), "discard waited on a ready row a claim holds"
        conn.execute(
            sa_insert(schema.claimed_executions).values(job_id=job_id, created_at=now_utc())
        )
        conn.execute(
            sa_delete(schema.ready_executions).where(schema.ready_executions.c.id == picked.id)
        )
    discarder.join(10)

    assert outcome == {"discarded": False}
    assert count(schema.jobs) == 1
    assert count(schema.claimed_executions) == 1


def test_expired_blocked_jobs_are_released_by_maintenance(
    runtime: Runtime, engine: Engine, count: Callable[..., int]
) -> None:
    """QL-2: blocked_executions.expires_at was written but never read — the failsafe
    promised in semaphore.py did not exist. Maintenance now releases expired blocked rows."""
    from datetime import timedelta as _td

    from sqlalchemy import insert as sa_insert

    from firm.queue.dispatcher import run_maintenance

    with engine.begin() as conn:
        job_id = conn.execute(
            sa_insert(schema.jobs).values(
                queue_name="default", class_name="J", priority=0, concurrency_key="wedged"
            )
        ).inserted_primary_key[0]
        conn.execute(
            sa_insert(schema.blocked_executions).values(
                job_id=job_id,
                queue_name="default",
                priority=0,
                concurrency_key="wedged",
                expires_at=now_utc() - _td(seconds=1),
            )
        )

    assert run_maintenance(runtime) == 1
    assert count(schema.blocked_executions) == 0
    assert count(schema.ready_executions) == 1


def test_unknown_concurrency_spec_keeps_failed_job(
    runtime: Runtime, count: Callable[..., int]
) -> None:
    from unittest.mock import patch

    @bq.job(concurrency={"to": 1, "on_conflict": "discard"})
    def fails() -> None:
        raise ValueError("boom")

    ident = fails.enqueue()
    run_ready(runtime)
    assert fails.enqueue() is not None
    with patch("firm.queue.maintenance._spec_for", return_value=None):
        assert not maintenance.retry_failed(runtime, ident)
        assert maintenance.retry_all_failed(runtime, batch_size=1) == 0
    assert count(schema.failed_executions) == 1
    assert count(schema.scheduled_executions) == 0
    assert count(schema.ready_executions) == 1
    assert maintenance.retry_failed(runtime, ident)
    assert count(schema.blocked_executions) == 1
