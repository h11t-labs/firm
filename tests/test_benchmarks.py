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
