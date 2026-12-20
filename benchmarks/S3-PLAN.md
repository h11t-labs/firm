# Native S3 audit writes after PR #93

Design proposal against [07f64c7](https://github.com/h11t-labs/firm/pull/93).
Keep the existing writer as the baseline and default. Compare two prototypes before
selecting a storage format. A is the first experiment because one successful PUT
could both store and publish a batch. Neither design has passed the release gates.

## Contract

- Run on stateless Kubernetes pods with only an S3 endpoint. No required SQL store,
  persistent volume, elected leader or always-on indexer. Keep the optional transactional
  SQL outbox for applications that need atomicity with their own database changes.
- A successful receipt means a fresh reader on another pod can find the event immediately
  by ID and through filtered history. Preserve individual signatures, ordered numeric IDs,
  prepared-event retries, archive fingerprints, verification, seals and restore gaps.
- RAM is volatile. A crash before publication can lose pending work. An application that
  cannot lose an intent must durably retain the prepared event upstream and replay it.
  An S3 commit cannot atomically cover an independent business transaction.
- Preserve the existing logs/v1 reader and isolate prototype formats. Before rollout,
  specify reader compatibility, mixed-writer exclusion, upgrade and rollback. Never let
  an old reader silently omit new events.

## Stack and decision record

| PR | Scope |
|---|---|
| #90 | Shared conditional edit retry across cache, channel and queue |
| #91 | Queue admission control, recovery and local dashboard counters |
| #92 | Endpoint consistency contracts with optional peers |
| #93 | Page boundaries, paced arrivals, generator rejection and audit soak |
| Audit follow-up | Grouped v1 page updates, dashboard, replay and lifecycle tests, isolated segment prototypes |

The sections below are work areas inside this stack. The decision is to keep both
segment formats experimental. Cold replay currently needs every segment and the
identity map grows with the log. Neither prototype implements partial retention,
seals or filtered history. Do not select either as a production writer.

On MemoryS3, 512 unique correlation IDs in groups of 64 took 4,110 SDK calls for
individual v1 publication and 2,598 for grouped v1. The isolated slots and manifest
experiments took 16 and 24 calls respectively, excluding cold reconciliation and
the missing lifecycle and search work. Reproduce with
`python -m benchmarks.segments --backend memory`. Revisit the choice after the
bounded recovery and lifecycle gates below pass.

## Acceptance criteria

### 1. Establish the baseline and verify the backend

Extend the [benchmark suite](../docs/backend-benchmarks.md) with a reproducible request
counter and an arrival-rate driven load generator. On MemoryS3 at 07f64c7, 512 sequential
signed writes with 1 KiB payloads took 3,086 requests without targets, 4,110 with unique
correlation IDs and 7,182 with unique correlations, actors and subjects. In the last case
event 256 alone cost 1,038 requests. These are operation counts. The 20-write live smoke
run misses page closure. Include 255/256/257 and 511/512/513, repeated and unique targets.

Run one storage contract against MemoryS3, RustFS, MinIO and opt-in AWS S3. Exercise
independent clients on different nodes behind the same endpoint and directly where possible.
Race create-only PUTs and updates with the same ETag. Require one winner, immediate
cross-client GET/HEAD/LIST visibility, rejection of stale writes and valid range reads.
Check checksum enforcement with both matching and deliberately mismatched input. Skip
read-back only when the verified upload response supplies the required integrity and
version information. Keep audit signatures independent of ETags and transfer checksums.

Reuse the existing firm-core object store. Share only proven storage operations with
queue, cache and channel. Keep audit publication policy in firm-audit. Disable the
prototype on endpoints that fail required consistency or conditional-write tests.

### 2. Compare two publication protocols behind the same test interface

| Decision | A — ordered immutable segments | B — immutable segments and a manifest |
|---|---|---|
| Prepare | Read the last committed range and construct its successor | Upload a uniquely named segment and prepare a new manifest generation |
| Commit | Create the next numbered segment with If-None-Match: * | Replace the head with If-Match against its previous ETag, using create-only for bootstrap |
| Concurrent loser | Read the winner, reconcile entries, recompute IDs and retry remaining work | Reload the committed head, reconcile entries and rebase before retrying |
| Timeout after PUT | Read the attempted slot and verify identity and contents | Check committed ancestry even if a newer head has already won |
| Maintenance | Keep permanent evidence of occupied slots after pruning | Keep immutable generation history and fence collection of unreferenced uploads |

Use the last committed ID plus the actual batch length. Never derive IDs from a fixed
batch size. For A, require a valid predecessor, prevent holes and prove that stale
writers cannot recreate retired slots. A mutable tip hint may accelerate discovery but
its loss must not hide a commit. For B, a staged upload alone has no publication authority.
Use generation numbers to distinguish successive states. Neither protocol can rely on
atomic writes across keys or a consistent snapshot spanning LIST pages.

**Stop condition for both prototypes.** Demonstrate bounded lookup of an individual
prepared entry across independent writers, including a retry in a differently composed
batch. Race [a, b] against [b, c], lose the winning response, restart and retry after
pruning. Require one logical b, stable receipts, rejection of conflicting content for
the same identity and no resurrection. Retain existing tickets as a measured fallback
until a replacement proves equivalent. Count all coordination requests. If the outcome
cannot be established, surface UnknownEventOutcome with the original prepared event.

### 3. Prove immediate visibility and choose the protocol

Bind derived indexes to immutable segment identities. Read a committed upper bound,
combine covered postings with the uncovered tail through that bound and deduplicate.
Test get, filtered history, counts and dashboard pagination while indexing is paused,
crashed, stale or rebuilding. Allow any pod to advance coverage conditionally. Bound
the uncovered tail by bytes and segments. At the limit help index or apply backpressure.
Recovery must start from a checkpoint and avoid full bucket scans during routine startup.

Run identical workloads for the baseline, A and B. Reject any candidate that fails a
correctness gate. Among survivors compare sustainable throughput at the same p99 budget,
total requests and bytes per event including index catch-up, recovery cost, contention,
read amplification and lifecycle complexity. Prefer A only if it also proves safe slot
retirement and bounded discovery. Document the decision and raw results before enabling automatic batching.
If neither passes, keep the current writer and publish the findings.

### 4. Add durable batching to the selected prototype

Keep record synchronous. Add awaitable arecord and explicit record_many with individual
outcomes. Start with immediate dispatch at low load and test 0/5/10/50 ms grouping windows.
Bound queued, uploading and retrying work together by both count and bytes. Block with a
deadline or reject explicitly. Distinguish rejection before submission from an uncertain
commit. Never acknowledge RAM admission. Drain on SIGTERM within the shutdown budget.

### 5. Exercise the full lifecycle

Inject failures before and after each storage operation, including lost responses,
pod kills, concurrent replay, endpoint failover and interrupted maintenance. Verify
partial-segment retention, archive-before-prune, seal activation races, sparse restore
and compaction with active readers. Require fresh authorization for every deletion.
A derived index or an orphan listing can never authorize deletion. Verify physical
payload removal under the configured versioning policy separately from logical hiding.
Do not enable the writer until the lifecycle tests pass.

### 6. Expose operational state

Show per-pod ingress, durable acknowledgements, pending bytes and age, saturation,
timeouts, conflicts, batch fill and latency. Show shared index lag and recovery progress
separately. Distinguish missing pod metrics from an empty queue. Keep dashboard reads
bounded and expose aggregation through optional metrics export.

### 7. Validate scale and publish results

- PR CI runs conformance, page boundaries, competing writers and deterministic failures.
  Scheduled and manual runs cover one million events, 1–256 producers, 1/2/4/8 pods,
  256 B–256 KiB payloads, idle periods, bursts, 2x/5x overload and 10–300 s outages.
- Run a 6–24 hour soak with reads, indexing, seals, archival, pruning and restarts.
  Record offered, accepted and committed rates, p50/p95/p99 including queue delay,
  backlog growth and drain time, memory, request breakdown and retry counts.
- Require zero missing acknowledged events outside authorized retention, zero duplicate
  logical events, stable replay, bounded memory and no silent drops. Reconcile receipts
  from an independent reader. Report unsupported scenarios and untested providers.
- Evaluate 1,000 sustained writes/s, p99 below 100 ms and at most 0.25 total requests
  per event as hypotheses under a named workload. Publish measured trade-offs, runner
  specs, provider versions and reproduction commands in the README and benchmark docs.

## Storage references

[AWS consistency model](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel)
· [Conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)
· [Upload checksums](https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html)
