"""Cross-instance contracts for the optional S3 backends."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal
from threading import Event
from unittest.mock import patch

import pytest

from firm._core.clock import now_utc
from firm._core.s3.objects import ObjectConflict
from firm.cache import S3Cache, generate_key
from firm.channel import S3Channel
from firm.queue import S3Queue, job
from tests.audit.conftest import MemoryS3, S3Error


@pytest.fixture
def client():
    return MemoryS3()


@pytest.mark.parametrize("backend", [S3Queue, S3Channel, S3Cache, "audit"])
def test_alpha_warning_only_on_first_primary_s3_use(client, backend, monkeypatch):
    from uuid import uuid4

    from firm._core import s3
    from firm._core.s3.objects import ObjectStore
    from firm.audit import S3Storage
    from firm.audit.archive.store import Archive

    monkeypatch.setattr(s3, "_warned_pid", None)
    with pytest.warns(RuntimeWarning, match="alpha.*production") as caught:
        Archive(ObjectStore("b", prefix="archive", client=client))
        assert not caught
        if backend == "audit":
            S3Storage("b", client=client, log_id=str(uuid4())).close()
        else:
            backend("b", client=client).close()
        assert len(caught) == 1
        S3Cache("b", client=client).close()
        assert len(caught) == 1


def test_cache_methods_and_isolation(client):
    with S3Cache("b", client=client) as cache, S3Cache("b", client=client, prefix="other") as other:
        assert cache.set("a", None, unless_exist=True)
        assert not cache.set(b"a", 1, unless_exist=True)
        assert cache.exist("a") and cache.fetch("a", 3) is None
        assert cache.fetch("a", lambda: 5, force=True) == 5
        assert cache.fetch("b", None, skip_nil=True) is None and not cache.exist("b")
        cache.set_multi({"x": 1, "y": 2})
        assert cache.get_multi(["x", "z"]) == {"x": 1, "z": None}
        assert cache.fetch_multi(["x", "z"], lambda key: key) == {"x": 1, "z": "z"}
        other.set("x", 4)
        assert cache.delete_multi(["a", "a", "z"]) == 2
        assert cache.clear() == 2
        assert other.get("x") == 4


def test_cache_expiry_and_concurrent_replace(client):
    cache = S3Cache("b", client=client, max_age=1)
    cache.set("old", "old")
    cache.set("replace", 99)
    delete = client.delete_object

    def race(**kwargs):
        cache.set("old", "current")
        return delete(**kwargs)

    with patch("firm.cache.s3.now_utc", return_value=now_utc() + timedelta(days=1)):
        assert cache.get("old") is None
        assert cache.set("replace", 3, unless_exist=True)
        with patch.object(client, "delete_object", race):
            assert cache.expire() == 0
        assert cache.get("old") == "current"
    with patch("firm.cache.s3.now_utc", return_value=now_utc() + timedelta(days=2)):
        assert cache.expire() == 2


def test_encrypted_cache_and_failed_reads(client):
    errors = []
    cache = S3Cache("bucket", client=client, encrypt_key=generate_key(), on_error=errors.append)
    cache.set("a", "private")
    assert cache.get("a") == "private"
    undecodable = []
    other = S3Cache("bucket", client=client, on_error=undecodable.append)
    assert other.get("a") is None and len(undecodable) == 1
    with pytest.raises(ValueError, match="refusing to overwrite"):
        other.fetch("a", "fallback")
    assert len(undecodable) == 2 and cache.get("a") == "private"
    client.fail_key = "entries"
    assert cache.get("a") is None and len(errors) == 1
    with pytest.raises(S3Error):
        cache.fetch("a", "fallback")
    assert len(errors) == 2 and isinstance(errors[-1], S3Error)


def test_no_automatic_replay_after_unknown_outcome(client):
    cache = S3Cache("b", client=client)
    client.fail_after_put = True
    with pytest.raises(TimeoutError):
        cache.increment("n")
    assert cache.get("n") == 1


def test_atomic_cache_updates(client):
    caches = [S3Cache("b", client=client) for _ in range(6)]
    with ThreadPoolExecutor(6) as pool:
        assert sum(pool.map(lambda c: c.set("n", 0, unless_exist=True), caches)) == 1
        assert sorted(pool.map(lambda c: c.increment("n"), caches * 10)) == list(range(1, 61))
    assert caches[0].decrement("n", 2) == 58


def test_subscriber_anchors_and_trim(client):
    seen, late = [], []
    with (
        S3Channel("b", client=client) as writer,
        S3Channel("b", client=client) as reader,
        patch.object(reader._listener, "start"),
    ):
        writer.broadcast("x", "old")
        reader.subscribe("x", seen.append)
        writer.broadcast("x", b"first")
        reader.subscribe("x", late.append)
        writer.broadcast("x", "second")
        assert reader._dispatch_new() == 3
        assert seen == [b"first", b"second"] and late == [b"second"]
        assert reader._dispatch_new() == 0
        reader.unsubscribe("x", seen.append)
        with patch("firm.channel.s3.now_utc", return_value=now_utc() + timedelta(days=2)):
            assert writer.trim() == 3
        writer.broadcast("x", "after")
        assert reader._dispatch_new() == 1 and late[-1] == b"after"


def test_channel_listener_and_concurrent_publish(client):
    ready = Event()
    seen = []

    def receive(data):
        seen.append(data)
        if len(seen) == 20:
            ready.set()

    with S3Channel("b", client=client, polling_interval=0.01) as reader:
        reader.subscribe("x", receive)
        with ThreadPoolExecutor(4) as pool:
            list(
                pool.map(lambda i: S3Channel("b", client=client).broadcast(b"x", str(i)), range(20))
            )
        assert ready.wait(5)
    assert sorted(int(x) for x in seen) == list(range(20))


def test_queue_claim_recovery_and_fencing(client):
    first, second = [S3Queue("b", client=client, lease_seconds=10) for _ in range(2)]
    task = job()(lambda: None)
    ident = first.enqueue(task)
    old = first.claim()
    assert old.id == ident and second.claim() is None
    first.renew(old)
    with patch("firm.queue.s3.now_utc", return_value=now_utc() + timedelta(seconds=11)):
        fresh = second.claim()
        assert fresh.id == ident and fresh.token != old.token
        for action in (first.acknowledge, first.fail, first.renew):
            with pytest.raises(ObjectConflict):
                action(old)
        second.acknowledge(fresh)
    assert first.claim() is None


def test_priority_retry_schedule_and_failures(client):
    ran, errors = [], []

    @job(attempts=2, backoff=0, priority=-1)
    def urgent(arg):
        ran.append(arg)
        raise ValueError("boom")

    @job()
    def ordinary(*, value):
        ran.append(value)

    queue = S3Queue("b", client=client, on_error=errors.append)
    queue.enqueue(ordinary, value=1)
    queue.enqueue_in(timedelta(days=1), ordinary, value=2)
    ident = queue.enqueue(urgent, Decimal("3.4"))
    assert queue.run_once() and queue.run_once() and queue.run_once()
    assert ran == [Decimal("3.4"), Decimal("3.4"), 1]
    assert len(errors) == 2 and queue.failed() == {ident: urgent.class_name}
    assert not queue.run_once()
    assert queue.retry(ident) and not queue.discard(ident)
    assert queue.run_once() and queue.run_once() and queue.discard(ident)
    with patch("firm.queue.s3.now_utc", return_value=now_utc() + timedelta(days=2)):
        assert queue.run_once() and ran[-1] == 2


def test_multiple_workers(client):
    ran = []
    task = job()(ran.append)
    queues = [S3Queue("b", client=client) for _ in range(4)]
    for i in range(20):
        queues[0].enqueue(task, i)
    with ThreadPoolExecutor(4) as pool:
        assert sum(pool.map(lambda q: q.run_once(), queues * 6)) == 20
    assert sorted(ran) == list(range(20))


def test_queue_worker_renewal_and_capacity(client):
    renewed = Event()
    finished = Event()
    queue = S3Queue("b", client=client, lease_seconds=1)

    @job()
    def task():
        if renewed.wait(3):
            finished.set()

    renew = queue.renew

    def track(claim):
        renew(claim)
        renewed.set()

    queue.enqueue(task)
    with patch("firm.queue.s3.MAX_OBJECT_BYTES", 50), pytest.raises(ValueError, match="full"):
        queue.enqueue(task)
    with patch.object(queue, "renew", track):
        worker = queue.worker(polling_interval=0.01)
        worker.start()
        try:
            assert finished.wait(5)
        finally:
            worker.stop()
    assert not queue.run_once()


def test_channel_close_inside_callback(client):
    stopped = Event()
    channel = S3Channel("b", client=client)

    def shutdown(_):
        channel.close()
        stopped.set()

    channel.subscribe("x", shutdown)
    channel.broadcast("x", "bye")
    assert stopped.wait(3)
    with pytest.raises(RuntimeError, match="closed"):
        channel.subscribe("x", shutdown)


def test_overflow_preserves_channel_backlog(client):
    received = []
    with S3Channel("b", client=client) as channel, patch.object(channel._listener, "start"):
        channel.subscribe("x", received.append)
        channel.broadcast("x", b"first")
        with (
            patch("firm._core.s3.objects.MAX_OBJECT_BYTES", 512),
            pytest.raises(ValueError, match="size"),
        ):
            channel.broadcast("x", b"x" * 512)
        assert channel._dispatch_new() == 1
        assert received == [b"first"]


def test_repeated_conflicts_do_not_commit_partial_state(client):
    cache = S3Cache("b", client=client)
    cache.set("key", 41)
    with (
        patch.object(cache.store, "swap", return_value=False),
        patch("firm._core.s3.state.time.sleep"),
        pytest.raises(ObjectConflict, match="busy"),
    ):
        cache.increment("key")
    assert cache.get("key") == 41


def test_incompatible_jobs_are_rejected(client):
    queue = S3Queue("b", client=client)
    with pytest.raises(ValueError, match="different queue"):
        queue.enqueue(job(queue="other")(lambda: None))
    task = job()(lambda: None)
    with (
        patch.object(task, "concurrency", object()),
        pytest.raises(ValueError, match="concurrency"),
    ):
        queue.enqueue(task)
    assert not queue.run_once()


def test_async_completion_and_failure(client):
    seen, errors = [], []

    @job(attempts=1)
    async def perform(value):
        import asyncio

        await asyncio.sleep(0)
        if not value:
            raise ValueError("failed")
        seen.append(value)

    queue = S3Queue("b", client=client, on_error=errors.append)
    queue.enqueue(perform, 1)
    ident = queue.enqueue(perform, 0)
    assert queue.run_once() and seen == [1]
    assert queue.run_once() and isinstance(errors[0], ValueError)
    assert ident in queue.failed()


def test_expired_put_response_never_starts_handler(client):
    seen = []
    first, second = [S3Queue("b", client=client, lease_seconds=1) for _ in range(2)]
    first.enqueue(job()(lambda: seen.append(1)))
    swap = first.store.swap
    with patch("firm.queue.s3.now_utc", return_value=now_utc()) as clock:

        def delayed(*args, **kwargs):
            result = swap(*args, **kwargs)
            clock.return_value += timedelta(seconds=2)
            assert second.run_once()
            return result

        with (
            patch.object(first.store, "swap", delayed),
            pytest.raises(ObjectConflict, match="expired"),
        ):
            first.run_once()
    assert seen == [1] and first.claim() is None


def test_bad_message_does_not_stall_topics(client):
    import json

    errors, seen = [], []
    with (
        S3Channel("b", client=client, on_error=errors.append) as channel,
        patch.object(channel._listener, "start"),
    ):
        for topic in ("bad", "good"):
            channel.subscribe(topic, seen.append)
            channel.broadcast(topic, topic)
        versions = client.objects["b", channel._topic("bad")]
        doc = json.loads(versions[-1])
        doc["messages"][0][2] = "!!!"
        versions[-1] = json.dumps(doc).encode()
        channel.broadcast("bad", "later")
        assert channel._dispatch_new() == 2
        assert channel._dispatch_new() == 0
        assert sorted(seen) == [b"good", b"later"] and len(errors) == 1


def test_unreadable_counter_never_reset(client):
    original = S3Cache("b", client=client, encrypt_key=generate_key())
    wrong = S3Cache("b", client=client, encrypt_key=generate_key())
    original.set("counter", 77)
    with pytest.raises(ValueError):
        wrong.increment("counter")
    assert original.get("counter") == 77


def test_hidden_sdk_retry_is_not_replayed(client):
    put = client.put_object

    def retry(**kwargs):
        try:
            return put(**kwargs)
        except TimeoutError:
            return put(**kwargs)

    with patch.object(client, "put_object", retry):
        client.fail_after_put = True
        cache = S3Cache("b", client=client)
        assert cache.increment("a") == cache.get("a") == 1
        client.fail_after_put = True
        channel = S3Channel("b", client=client)
        channel.broadcast("x", "once")
        assert channel.inspect_page()["rows"][0]["sequence"] == 1
        queue = S3Queue("b", client=client)

        def replay(**kwargs):
            client.fail_after_put = kwargs["Key"] == queue.key
            return retry(**kwargs)

        with patch.object(client, "put_object", replay):
            assert queue.enqueue(job()(lambda: None)) == 1
        assert len(queue.inspect_page()["rows"]) == 1


def test_queue_rollover_and_restart(client):
    queue = S3Queue("b", client=client)
    task = job()(lambda data: None)
    for i in range(130):
        queue.enqueue(task, i)
    urgent = job(priority=-1)(lambda data: None)
    queue.enqueue(urgent, "important")
    restarted = S3Queue("b", client=client)
    with patch.object(restarted.store, "read", side_effect=AssertionError):
        first = restarted.inspect_page(limit=3)
        assert first["next"] == "129"
        assert restarted.inspect_page(first["next"])["rows"][0]["id"] == 128
    claim = restarted.claim()
    assert claim.id == 131
    restarted.acknowledge(claim)
    assert restarted.claim().id == 1
    assert b"important" not in client.objects["b", queue._page(queue.key, 1)][-1]


def test_channel_rollover_trim_restart(client):
    seen = []
    with S3Channel("b", client=client) as channel, patch.object(channel._listener, "start"):
        channel.subscribe("x", seen.append)
        for i in range(130):
            channel.broadcast("x", str(i))
        assert channel._dispatch_new() == 130
        assert list(map(int, seen)) == list(range(130))
        with patch("firm.channel.s3.now_utc", return_value=now_utc() + timedelta(days=2)):
            assert channel.trim() == 130
        S3Channel("b", client=client).broadcast("x", "later")
        assert channel._dispatch_new() == 1 and seen[-1] == b"later"


def test_s3_dashboard_and_actions(client):
    from firm.ui import build_dashboard
    from firm.ui.app import DashboardApp, Headers, UIRequest

    cache = S3Cache("b", client=client)
    queue = S3Queue("b", client=client)
    channel = S3Channel("b", client=client)
    cache.set("a", "sensitive")
    channel.broadcast("t", "sensitive")
    queue.enqueue(job()(lambda value: None), "sensitive")
    queue.fail(queue.claim())
    dash = build_dashboard(queue_s3=queue, cache_s3=cache, channel_s3=channel)
    app = DashboardApp(dash)

    def request(method, path, **kwargs):
        return app.handle(UIRequest(method, path, prefix="/ops", **kwargs))

    assert dict(request("GET", "/").headers)["Location"] == "/ops/s3/queue"
    for part in ("queue", "cache", "channels"):
        response = request("GET", "/s3/" + part)
        assert response.status == 200
        assert b">Alpha<" in response.body
        assert b"/ops/s3/" in response.body and b"sensitive" not in response.body
        totals = request("POST", "/s3/" + part + "/summary")
        assert totals.status == 200 and b"sensitive" not in totals.body
        target = f"/ops/s3/{part}"
        assert f'name="return" value="{target}"'.encode() in totals.body
        assert f'name="return" value="{target}/summary"'.encode() not in totals.body
        for setting, value in (("theme", "theme=dark"), ("refresh", "seconds=10")):
            saved = request(
                "POST", "/settings/" + setting, body=f"{value}&return={target}".encode()
            )
            assert saved.status == 303 and dict(saved.headers)["Location"] == target
            assert request("GET", target.removeprefix("/ops")).status == 200
        assert {"queue": b"Failed", "cache": b"Estimated Bytes", "channels": b"Payload Bytes"}[
            part
        ] in totals.body
        assert request("GET", "/s3/" + part, query="cursor=../").status == 400
    assert (
        request(
            "POST",
            "/s3/cache/clear",
            headers=Headers([("Host", "localhost"), ("Origin", "https://other.example")]),
        ).status
        == 403
    )
    assert cache.get("a") == "sensitive"
    assert request("POST", "/s3/queue/1/retry").status == 303
    assert request("POST", "/s3/queue/1/discard").status == 409
    queue.fail(queue.claim())
    assert request("POST", "/s3/queue/1/discard").status == 303 and not queue.failed()
    assert request("POST", "/s3/cache/clear").status == 303 and not cache.exist("a")
    with patch("firm.channel.s3.now_utc", return_value=now_utc() + timedelta(days=2)):
        assert request("POST", "/s3/channels/trim").status == 303
    assert channel.inspect_page()["rows"][0]["latest_page_messages"] == 0
    dash.close()


def test_s3_cli(client):
    import json

    from click.testing import CliRunner

    from firm.cache.cli import main as cache
    from firm.channel.cli import main as channel
    from firm.queue.cli import main as queue
    from firm.ui.cli import main as ui

    with patch("boto3.client", return_value=client), patch.object(client, "close", create=True):
        for command in (cache, channel, queue):
            result = CliRunner().invoke(command, ["s3", "--bucket", "b", "stats"])
            assert result.exit_code == 0, result.exception
            assert json.loads(result.output) == {"rows": [], "next": ""}
            result = CliRunner().invoke(command, ["s3", "--bucket", "b", "summary"])
            assert result.exit_code == 0 and not any(json.loads(result.output).values())
        with patch("firm.ui.cli.create_server") as server:
            ui(["--queue-s3-bucket", "b", "--cache-s3-bucket", "b", "--channel-s3-bucket", "b"])
            assert set(server.call_args.args[0].s3_sources) == {"queue", "cache", "channels"}


def test_backlogs_larger_than_one_object(client):
    data = "a" * (1024 * 1024)
    task = job()(lambda _: None)
    queue = S3Queue("b", client=client)
    with (
        S3Channel("b", client=client, auto_trim=False) as channel,
        patch.object(channel._listener, "start"),
    ):
        received = []
        channel.subscribe("x", lambda payload: received.append(len(payload)))
        for _ in range(17):
            queue.enqueue(task, data)
            channel.broadcast("x", data)
        assert len(queue.inspect_page()["rows"]) == 17
        assert channel._dispatch_new() == 17
        assert received == [len(data)] * 17
        claim = queue.claim()
        queue.renew(claim)
        assert len(client.objects["b", queue.key][-1]) < 8192
        queue.acknowledge(claim)


def test_sdk_retry_after_intervening_writer_is_ambiguous(client):
    from firm._core.s3.objects import UnknownWriteOutcome

    cache = S3Cache("b", client=client)
    put = client.put_object

    def race(**kwargs):
        put(**kwargs)
        with patch.object(client, "put_object", put):
            cache.increment("a")
        exc = S3Error("PreconditionFailed")
        exc.response["ResponseMetadata"] = {"RetryAttempts": 1}
        raise exc

    with patch.object(client, "put_object", race), pytest.raises(UnknownWriteOutcome):
        cache.increment("a")
    assert cache.get("a") == 2


def test_scheduled_jobs_wake_up_without_a_metadata_change(client):
    queue = S3Queue("b", client=client)
    task = job()(lambda: None)
    for _ in range(129):
        queue.enqueue_in(timedelta(hours=1), task)
    assert queue.claim() is None
    with patch.object(queue.store, "read_tagged", wraps=queue.store.read_tagged) as reads:
        assert queue.claim() is None and reads.call_count == 1
    with patch("firm.queue.s3.now_utc", return_value=now_utc() + timedelta(hours=2)):
        assert queue.claim().id == 1


def test_conflict_reuses_winning_revision(client):
    cache = S3Cache("b", client=client)
    cache.set("count", 1)
    swap = cache.store.swap
    calls = 0

    def race(key, data, *, etag):
        nonlocal calls
        calls += 1
        if calls == 1:
            S3Cache("b", client=client).set("count", 5)
        return swap(key, data, etag=etag)

    before = client.request_count
    with patch.object(cache.store, "swap", side_effect=race):
        assert cache.increment("count") == 6
    # Initial GET, competing GET/PUT, rejected PUT, reconciliation GET, retry PUT.
    assert client.request_count - before == 6
    assert cache.get("count") == 6


def test_s3_cache_capacity_and_conditional_eviction(client):
    with S3Cache("b", client=client, max_entries=1, expiry_batch_size=1) as cache:
        cache.set("a", "first")
        cache.set("b", "second")
        cache.set("a", "updated")
        assert cache.expiry.run_once() == 1
        assert cache.get("a") is None
        assert cache.summary()["entries"] == 1
        cache.max_size = 1
        delete = client.delete_object

        def race(**kwargs):
            cache.set("b", "new")
            return delete(**kwargs)

        with patch.object(client, "delete_object", race):
            assert cache.expiry.run_once() == 0
        assert cache.get("b") == "new"
        assert cache.expiry.run_once() == 1


def test_s3_auto_expiry_and_shutdown(client):
    with S3Cache("b", client=client, max_entries=0, expiry_batch_size=1, auto_expire=True) as cache:
        evicted = Event()
        delete = client.delete_object

        def signal(**kwargs):
            result = delete(**kwargs)
            evicted.set()
            return result

        with patch.object(client, "delete_object", signal):
            cache.increment("n")
            assert evicted.wait(5)
        assert not cache.exist("n")
    assert cache.expiry.stopping


def test_s3_topic_summary_and_bounded_trim(client):
    with S3Channel(
        "b", client=client, auto_trim=False, trim_batch_size=1, message_retention=0
    ) as channel:
        channel.broadcast("x", b"123")
        channel.broadcast("y", b"four")
        assert channel.summary() == {"topics": 2, "messages": 2, "payload_bytes": 7}
        assert channel.trim() == 1
        assert channel.summary()["messages"] == 1
