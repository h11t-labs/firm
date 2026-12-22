"""Benchmark correctness, error propagation and reporting contracts."""

import json
import sys

import pytest

from benchmarks.__main__ import main
from benchmarks.metrics import Metrics
from benchmarks.report import cost, table


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
def test_profile(backend, monkeypatch, capsys):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "benchmarks",
            "--backend",
            backend,
            "--items",
            "10",
            "--workers",
            "2",
            "--batch",
            "5",
            "--maintenance",
            "--preload",
            "3",
        ],
    )
    main()
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    result = {row["phase"]: row for row in rows}
    assert result["storage"]["growth_bytes"] > 0
    assert result["audit.verify"]["items"] == 23
    assert result["audit.prune"]["items"] == 10
    assert result["queue.drain"]["ms"]["enqueue_to_finish"]["samples"] == 10
    assert result["channel.deliver"]["ms"]["publish_to_receive"]["samples"] == 10
    assert result["cache.increment"]["items_s"] > 0
    calls = result["audit.record"]["io"]
    assert calls["put_object" if backend == "memory" else "sql_commits"] >= 10
    assert "dashboard.queue" in table(rows, {})


def test_latency_and_error_reporting(capsys):
    m = Metrics("test")
    with m.phase("sample", 100):
        for i in range(1, 101):
            m.latency("operation", i / 1000)
    assert m.max_p99 == 99
    with pytest.raises(RuntimeError, match="TimeoutError"), m.phase("broken", 1):
        m.error(TimeoutError())
    last = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert last["items_s"] is None and last["errors"] == {"TimeoutError": 1}


def test_incomplete_prices_never_look_free():
    row = {"items": 100, "io": {"put_object": 100, "get_object": 50, "bytes_read": 2000}}
    assert cost(row, {"put_object": 0.01}) is None
    assert cost(row, {"put_object": 0.01, "get_object": 0.002}) == pytest.approx(11)


def test_boundary_and_pressure(monkeypatch, capsys):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "benchmarks",
            "--backend",
            "memory",
            "--boundaries",
            "--audit-pressure",
            "100000",
            "--capacity",
            "1",
            "--workers",
            "1",
            "--items",
            "20",
        ],
    )
    main()
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [r["last"] for r in rows[:-1]] == [254, 255, 256, 257, 510, 511, 512, 513]
    assert rows[2]["io"]["put_object"] > rows[1]["io"]["put_object"]
    p = rows[-1]
    assert p["peak_slots"] == 1
    assert p["items"] == p["committed"] == p["ms"]["operation"]["samples"]
    assert p["rejected"] + p["items"] == 20
    assert "rejected" in table(rows, {})


def test_sql_dashboard_shares_the_workload_pool():
    from benchmarks.backend import open_backend

    with open_backend("sqlite") as b:
        dash = b.dashboard.dashboard
        assert dash.queue.engine is b.engine
        assert dash.audit is dash.cache is dash.channel is b.engine


def test_release_continues_after_failure_and_exits_nonzero(tmp_path, monkeypatch):
    import os
    import subprocess
    from pathlib import Path

    runner = Path(__file__).resolve().parents[1] / "benchmarks" / "run-ci.sh"
    fake = tmp_path / "uv"
    fake.write_text('#!/bin/sh\necho "$@" >> invoked\ncase "$*" in *--boundaries*) exit 7;; esac\n')
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    run = subprocess.run(  # noqa: S603 - fixed repository script and local fixture
        ["/bin/bash", str(runner), "sqlite", "release"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
    )
    assert run.returncode != 0 and "Failed scenarios: pressure" in run.stderr
    calls = (tmp_path / "invoked").read_text().splitlines()
    assert len(calls) == 6 and "--preload 10000" in calls[-1]
    assert "--payload 61440" in calls[-2]


def test_large_profile_fits_signed_log_and_oversize_stays_rejected():
    from benchmarks.backend import open_backend
    from benchmarks.workloads import audit

    with open_backend("sqlite") as b:
        audit(b, 2, 1, "x" * 61440, 1)
        with pytest.raises(ValueError, match="65535"):
            b.log.record("too.large", data={"payload": "x" * 102400})
        assert b.log.count() == 2
