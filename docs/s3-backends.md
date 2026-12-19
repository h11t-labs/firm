# S3 cache, channels and queues

The experimental adapters use an existing bucket without a database or local volume.
Install only the modules you need. Each extra supplies the optional S3 client.

```bash
pip install "firm-cache[s3]" "firm-channel[s3]" "firm-queue[s3]"
```

All three accept `bucket`, `prefix=`, `region=`, `endpoint_url=` and `client=`.
The default prefixes are `firm-cache`, `firm-channel` and `firm-queue`.
Use a separate prefix per environment. Keep the bucket private and grant writes
only to trusted producers and workers. A queue writer can submit arguments to
registered jobs. Use the SDK credential chain. Injected clients stay caller-owned.

## Cache

```python
from firm.cache import S3Cache

with S3Cache("my-bucket", max_age=3600) as cache:
    cache.set("rate", 0, unless_exist=True)
    total = cache.increment("rate")
    values = cache.get_multi(["rate", "last"])
```

Each normalized key maps to one object under `entries/v1/`. The key name is hashed.
Values use the same coders and optional `encrypt_key=` as the SQL cache. Set the same
age and coder options on all clients. Expired entries read as misses. Run `expire()`
to reclaim them. Both `expire()` and `clear()` scan this namespace and delete only
the version they read. A concurrent replacement survives. No size-based eviction
runs in the background. Batch operations commit one key at a time. Two concurrent
`fetch()` calls may both compute their defaults.

## Channels

```python
from threading import Event
from firm.channel import S3Channel

received = Event()
with S3Channel("my-bucket", message_retention=300) as channel:
    channel.subscribe("updates", lambda data: received.set())
    channel.broadcast("updates", b"refresh")
    received.wait(5)
```

Each subscription starts at the last committed sequence on that topic. A background
listener polls each subscribed topic every second by default. Callbacks receive bytes
in commit order. Subscriber cursors live in memory. Restarting a subscriber does
not replay messages and a subscriber that falls behind retention may miss messages.
By default each broadcast drops expired messages for that topic. Call `trim("updates")`
for an idle topic or `trim()` to scan all topics. Empty topics retain their sequence.

## Queue

```python
from firm.queue import S3Queue, job

@job(queue="reports", attempts=3)
def build_report(number):
    print(number)

with S3Queue("my-bucket", name="reports") as queue:
    ident = queue.enqueue(build_report, 42)
    queue.run_once()
```

Import the decorated jobs in every worker process. Use `queue.enqueue_at(when, job, ...)`
or `queue.enqueue_in(delay, job, ...)` for scheduled work. The decorator's own
`job.enqueue()` continues to use the SQL runtime. Lower priority numbers run first,
then lower ids. For continuous processing call `worker = queue.worker()`, then
`worker.start()`. Call `worker.stop(timeout=None)` before closing the queue.

Delivery is at least once. Make handlers idempotent. Workers renew their claim
every third of `lease_seconds` (default lease 300 seconds). Another worker may take
over after expiry. A stale claim cannot acknowledge its successor or undo external
effects of a handler. Keep worker clocks synchronized. Reported exceptions use the
job retry policy. Worker crashes allow redelivery without consuming a retry attempt.
Use `failed()` to inspect exhausted jobs and `retry(id)` or `discard(id)` to resolve
them. Successful jobs leave the queue immediately. Concurrency groups are rejected.
Recurring scheduling, transactional SQL enqueue, results, SQL CLI and dashboard
views are outside these adapters.

## Limits and failure handling

A topic window under `topics/v1/` or an entire named queue under `queues/v1/`
occupies one object. **Use these adapters for small, low-rate workloads.**
Polling reads the whole object. Each mutation rewrites it. The limit is 16 MiB
per encoded object including JSON, base64 where applicable and reserved queue
metadata. A full window or queue rejects new writes. Split traffic across topics
or queues and remove failed jobs promptly. On versioned buckets configure lifecycle
cleanup for noncurrent versions. Never expire active queue or topic objects.

Require strong read-after-write consistency, conditional PUT with `If-Match` and
`If-None-Match`, and conditional DELETE for the cache. Cleanup across keys needs LIST.
Conflicting mutations retry up to 32 times. Network errors may leave the outcome
unknown. Check the resulting state before repeating an increment, enqueue or broadcast.
Use SDK clients with automatic retries disabled for these writes. The built-in
client uses one attempt. A failed cache read reports the error via `on_error` and
returns a miss. Writes propagate errors.

See [audit storage and archives](audit/s3-and-archives.md) for the separate
append-only, indexed audit layout.
