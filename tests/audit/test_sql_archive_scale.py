"""Opt-in SQL dashboard workload with an acknowledged archive and a deep page."""

import os
from time import perf_counter
from unittest.mock import patch

import pytest

from firm.audit import AuditLog, queries, schema
from firm.audit.archive import Archiver
from tests.audit.test_s3_pruning import STREAM


@pytest.mark.skipif(os.getenv("FIRM_AUDIT_SCALE") != "1", reason="opt-in SQL scale fixture")
def test_sql_archive_filter(archive):
    with AuditLog("sqlite://") as log:
        with log.engine.begin() as conn:
            for _ in range(20):
                conn.execute(schema.audit_events.insert(), [{"action": "one"}] * 10000)
        worker = Archiver(log, archive, stream=STREAM)
        worker.enable()
        for _ in range(20):
            assert worker.run_once(batch_size=1000)
        # Assert work instead of a machine-dependent time threshold.
        with (
            patch("firm.audit.storage.sql.archive.entry_for", side_effect=AssertionError),
            log.engine.connect() as conn,
        ):
            start = perf_counter()
            assert queries.audit_count(conn, archived=False) == 180000
            middle = perf_counter()
            rows = queries.audit_search(conn, archived=False, offset=170000, limit=25)
            end = perf_counter()
            assert [r["id"] for r in rows] == list(range(30000, 29975, -1))
            conn.close()
            assert worker.status()["unarchived"] == 180000
            print("SQL archive count", middle - start, "deep page", end - middle)
