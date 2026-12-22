"""Open one fresh SQL database or isolated S3 prefix for a benchmark process."""

from __future__ import annotations

import os
from collections.abc import Generator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from uuid import uuid4

from sqlalchemy import Engine, event, inspect

from firm._core.config import Runtime
from firm._core.database import create_engine_for
from firm.audit import AuditLog, S3Storage
from firm.cache import Cache, S3Cache
from firm.channel import Channel, S3Channel
from firm.queue import S3Queue, schema
from firm.queue.config import QueueSettings
from firm.ui import build_dashboard
from firm.ui.app import DashboardApp
from firm.ui.context import Dashboard

from .metrics import MeasuredClient, Metrics


class Backend:
    engine: Engine | None = None
    runtime: Runtime | None = None
    queue: S3Queue | None = None
    client: Any = None
    bucket: str = ""
    prefix: str = ""
    url: str = ""
    log: AuditLog
    cache: Cache | S3Cache
    dashboard: DashboardApp

    def __init__(self, name: str, stack: ExitStack) -> None:
        self.stack = stack
        self.metrics = Metrics(name)
        self.log_id = str(uuid4())
        self.signing_key = uuid4().hex + uuid4().hex
        if name in ("sqlite", "postgres", "mysql"):
            self.url = (
                "sqlite:///" + stack.enter_context(TemporaryDirectory()) + "/bench.db"
                if name == "sqlite"
                else os.environ["FIRM_BENCH_DATABASE_URL"]
            )
            self.engine = create_engine_for(self.url)
            stack.callback(self.engine.dispose)
            if (
                self.engine.dialect.name != ("postgresql" if name == "postgres" else name)
                or inspect(self.engine).get_table_names()
            ):
                raise ValueError("use an empty disposable database of the selected type")
            self._instrument()
            schema.create_all(self.engine)
            self.runtime = Runtime(QueueSettings(database_url=self.url), engine=self.engine)
            self.cache = stack.enter_context(
                Cache(engine=self.engine, auto_expire=False, max_age=None, max_size=None)
            )
        else:
            if name == "memory":
                from tests.audit.conftest import MemoryS3

                client: Any = MemoryS3()
                self.bucket = "bench"
            else:
                import boto3
                from botocore.config import Config

                self.bucket = os.environ["FIRM_BENCH_BUCKET"]
                client = boto3.client(
                    "s3",
                    endpoint_url=os.environ["FIRM_BENCH_ENDPOINT"],
                    region_name="us-east-1",
                    config=Config(max_pool_connections=96, retries={"total_max_attempts": 1}),
                )
                stack.callback(client.close)
                client.head_bucket(Bucket=self.bucket)
            self.client = MeasuredClient(client, self.metrics)
            self.prefix = "firm-bench/" + uuid4().hex + "/"
            self.cache = stack.enter_context(S3Cache(**self.options, max_age=None))
            self.queue = stack.enter_context(S3Queue(**self.options, on_error=self.metrics.error))
        self.log = stack.enter_context(self.audit())
        channel = stack.enter_context(self.channel())
        if self.engine is not None:
            # One database per scenario. Reuse its pool instead of retaining four
            # additional idle pools after the dashboard phases. The stack owns it.
            dash = Dashboard(
                queue=self.runtime, cache=self.engine, channel=self.engine, audit=self.engine
            )
        else:
            dash = build_dashboard(
                cache_s3=self.cache if isinstance(self.cache, S3Cache) else None,
                queue_s3=self.queue,
                channel_s3=channel if isinstance(channel, S3Channel) else None,
                audit_s3=self.log,
            )
            stack.callback(dash.close)
        self.dashboard = DashboardApp(dash)

    @property
    def options(self) -> dict[str, Any]:
        return {"bucket": self.bucket, "prefix": self.prefix, "client": self.client}

    def channel(self) -> Channel | S3Channel:
        opts: dict[str, Any] = {
            "auto_trim": False,
            "polling_interval": 0.01,
            "on_error": self.metrics.error,
        }
        if self.engine is not None:
            return Channel(engine=self.engine, **opts)
        return S3Channel(**self.options, **opts)

    def audit(self) -> AuditLog:
        if self.engine is not None:
            return AuditLog(engine=self.engine, mac_key=self.signing_key)
        return AuditLog(
            storage=S3Storage(**self.options, log_id=self.log_id), mac_key=self.signing_key
        )

    def _instrument(self) -> None:
        def statement(*args: Any) -> None:
            self.metrics.count("sql_statements")

        def commit(*args: Any) -> None:
            self.metrics.count("sql_commits")

        for key, fn in [("before_cursor_execute", statement), ("commit", commit)]:
            event.listen(Engine, key, fn)
            self.stack.callback(event.remove, Engine, key, fn)

    def storage(self) -> int:
        if self.client:
            after = ""
            total = 0
            while True:
                result = self.client.list_objects_v2(
                    Bucket=self.bucket, Prefix=self.prefix, StartAfter=after, MaxKeys=1000
                )
                rows = result.get("Contents", [])
                total += sum(row["Size"] for row in rows)
                if not result.get("IsTruncated"):
                    return total
                after = rows[-1]["Key"]
        assert self.engine is not None
        if self.engine.dialect.name == "sqlite":
            path = Path(self.url.removeprefix("sqlite:///"))
            return sum(f.stat().st_size for f in path.parent.glob(path.name + "*"))
        with self.engine.connect() as conn:
            query = (
                "SELECT pg_database_size(current_database())"
                if self.engine.dialect.name == "postgresql"
                else "SELECT SUM(data_length+index_length) FROM information_schema.tables "
                "WHERE table_schema=DATABASE()"
            )
            return int(conn.exec_driver_sql(query).scalar_one() or 0)


@contextmanager
def open_backend(name: str) -> Generator[Backend]:
    with ExitStack() as stack:
        yield Backend(name, stack)
