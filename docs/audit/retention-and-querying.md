# Retention & querying

The same `AuditLog` query and retention methods work with `SqlStorage` and `S3Storage`.
SQL examples below use the existing `database_url` shorthand; see [S3 & archives](s3-and-archives.md)
for S3 setup and its derived search index.

## Object timelines

Use `audit.history(related_to=dossier)` for the dossier's own events and events that
explicitly reference it. Each event appears once. Other filters narrow that timeline
before the limit applies. An actor match alone never qualifies. Use `subject=dossier`
for direct changes only. Links reflect the instant of recording. When moving a document,
link the move to both dossiers and subsequent actions to the destination.

Each result includes a `references` list of dictionaries with `type`, `id` and optional
display value `name`. IDs are strings. An object with an ID, a custom
`__firm_audit_ref__()`, a pair or a `Ref` can supply a link. Both type and ID are required.
Keep identifiers unique across tenants sharing a log. Filters do not enforce permissions.

In the dashboard, open an event and click a reference or enter `Dossier:456` in
**Related to**. Both CLI history commands accept `--related-to Dossier:456`.
The first colon separates type from ID. In the dashboard form, encode a colon in
the type as `%3A`. Colons inside IDs need no escaping. See the [scope example](../cookbook.md#related-audit-events).

## Querying with `history()`

```python
audit.history(
    related_to=None,         # subject or explicit reference, requires both type and ID
    subject=None,            # a domain object, ("Type", id), a Ref, or a bare "label" string
    subject_type=None,        # or filter by type alone …
    subject_id=None,           # … or id alone (either, or both, independently)
    actor=None,                  # same shape as subject
    actor_type=None,
    actor_id=None,
    action=None,                    # exact match
    correlation_id=None,
    since=None,                        # datetime — only events at/after this time
    limit=100,
)
```

A reference passed to `subject=`/`actor=` filters on its `(type, id)` — any display name is
ignored. A bare string is a type, so `actor="cron"` is exactly `actor_type="cron"`: it filters by
type only and matches every role-labelled `cron` event regardless of id.

Filters combine with AND. Results are newest-first (by `id`). Every filter hits an indexed
scalar column — `history()` never filters on `data`/`changes`/`context` (see
[Internals](internals.md)). Pass either the paired form (`subject=`) or the split form
(`subject_type=`/`subject_id=`) for a given field, never both — mixing them raises `ValueError`.

```python
audit.history(subject=invoice, limit=10)                  # this invoice's history
audit.history(actor=user, since=last_week)                 # what this user did recently
audit.history(action="invoice.paid", correlation_id=rid)   # one request's payment event
audit.history(subject_type="Invoice")                       # every invoice, any id
audit.history(actor_type="model")                             # everything a model actor did
audit.history(actor="cron")                                    # a role/label actor (type only)
```

The same-transaction `record(conn, ...)` path has no equivalent inline query — open your own
connection and call `audit.history(...)`, or query `firm.audit.schema.audit_events` directly if you
need something `history()` doesn't express.

## Retention

firm-audit keeps events **forever by default** (`max_age=None`) — an audit log that silently
drops history defeats its own purpose, so pruning is opt-in, not automatic.

```python
AuditLog(database_url="postgresql://localhost/myapp", max_age=7776000.0)   # prune after 90 days
```

Unlike `firm.cache`'s eviction, retention is **never triggered by writes** — `record()` never
calls into it, no matter how short `max_age` is. Pruning only happens when you ask for it:

```python
audit.retention.run_once()    # -> number of events deleted
```

or on a timer, if you opt in:

```python
AuditLog(
    database_url="postgresql://localhost/myapp",
    max_age=7776000.0,
    background_retention=True,
    retention_interval=3600.0,
)
```

or from the CLI — see [CLI](cli.md):

```bash
firm-audit prune --database-url sqlite:///audit.db --max-age 7776000
```

> **Note:** with `max_age` unset, the audit log never prunes — it grows until you explicitly set
> a retention policy. For compliance-sensitive deployments, this is the point: nothing deletes
> audit history unless you've configured it to.

### Pruning with tamper-evidence on

Without a configured key, pruning simply deletes rows older than `max_age` in batches. With a key
configured, expired rows are not plain-pruned until a signed activation exists. Once
[tamper-evidence](tamper-evidence.md) has an activation/seal/floor record, pruning **aligns to seal
boundaries and only prunes what verifies**:

- It deletes only rows in ranges **fully covered by independent seals older than the cutoff** —
  never partial ranges and never unsealed rows — then appends a signed `kind="floor"` record saying
  every id through that boundary was legitimately retired.
- Before deleting a range it **re-verifies** it (recomputing each row's `row_mac` and the range's
  `rows_mac`/`row_count` against the seal, plus the seal's own MAC). A range that no longer verifies
  is **refused**: nothing in or beyond it is pruned, the floor does not advance,
  `Retention.last_refused_tampered` records it, and the refusal routes through `on_error`. This
  stops a tampered-then-expired row from being laundered by deletion — the evidence stays in place,
  and a later `firm-audit verify` still reports it as `TAMPERED`.
- When an anchor is configured, retention appends the `FLOOR` line **before** committing the floor
  row and deletions and fsyncs the file. If either anchor sink fails, pruning is refused. The signed
  floor row, event deletion, and retired covering-seal deletion then commit in one SQL write
  transaction; serialization/deadlock failures get a bounded retry. S3 records a durable prune
  intent under its maintenance lease, then finishes the floor, event and seal changes; the next
  lease holder completes an interrupted intent.
- A host missing any current or retired seal key needed by existing records refuses loudly and
  sets `last_refused_no_seal_key`; it never categorizes the evidence as prunable tampering.
- The refusal repeats on every subsequent run until you preserve the database and investigate with
  `firm-audit verify --full`.

The one cost of the guarantee is a read: pre-prune verification re-reads (keyset-paginated) every
row it is about to delete.


### Require archival before pruning

`Archiver(log, archive).enable()` persists an archive-before-prune guard for either storage
(SQL also needs an explicit `stream`). Retention then deletes only expired events whose exact
content belongs to an acknowledged, verified archive batch. An unarchived event holds back its
whole sealed range. `last_blocked_unarchived` counts expired events kept by this guard.

Run the archiver separately on a schedule; configuring `max_age` or `background_retention`
does not start archival. Manual `export_sql`/`export_s3` copies do not satisfy the guard's batch
membership ledger. See [Archive-before-prune](s3-and-archives.md#archive-before-prune) for
activation, recovery and scheduling.
