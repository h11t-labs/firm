"""Command-line entry point for audit inspection, retention, sealing, and verification."""

from __future__ import annotations

from typing import Any

from sqlalchemy import func, select

from .._core.cli import db_option, require_click, require_url
from .._core.database import create_engine_for, dispose_engine, transaction
from . import __version__, schema
from .events import history as query_history
from .log import AuditLog
from .storage_cli import archive, related_filter, s3

click = require_click("audit")

_db_option = db_option("FIRM_AUDIT_DATABASE_URL")


def _url(database_url: str | None) -> str:
    return require_url(database_url, "FIRM_AUDIT_DATABASE_URL")


@click.group(help="firm-audit — append-only, database-backed audit log.")
@click.version_option(__version__, prog_name="firm-audit")
def main() -> None:
    pass


@main.command(help="Show the total number of recorded events.")
@_db_option
def stats(database_url: str | None) -> None:
    engine = create_engine_for(_url(database_url))
    try:
        with transaction(engine) as conn:
            count = conn.execute(select(func.count()).select_from(schema.audit_events)).scalar_one()
    finally:
        dispose_engine(engine)
    click.echo(f"events: {count}")


def _ref_str(kind: str | None, ident: str | None, label: str | None) -> str:
    """Render a reference for the terminal: ``Type:id (name)``, dropping any part that's absent —
    ``Type`` for a label-only ref, ``-`` when nothing was recorded."""
    if kind:
        base: str | None = f"{kind}:{ident}" if ident else kind
    else:
        base = ident
    if label:
        return f"{base} ({label})" if base else label
    return base or "-"


@main.command(help="List recent events, optionally filtered.")
@_db_option
@click.option("--action", default=None, help="Filter by action.")
@click.option("--subject-type", default=None, help="Filter by subject type.")
@click.option("--subject-id", default=None, help="Filter by subject id.")
@click.option("--actor-type", default=None, help="Filter by actor type.")
@click.option("--actor-id", default=None, help="Filter by actor id.")
@click.option("--related-to", callback=related_filter, help="Subject or reference (Type:id).")
@click.option("--correlation-id", default=None, help="Filter by correlation id.")
@click.option("--limit", default=20, show_default=True, help="Max rows to show.")
def history(
    database_url: str | None,
    action: str | None,
    subject_type: str | None,
    subject_id: str | None,
    actor_type: str | None,
    actor_id: str | None,
    related_to: tuple[str, str] | None,
    correlation_id: str | None,
    limit: int,
) -> None:
    engine = create_engine_for(_url(database_url))
    try:
        with transaction(engine) as conn:
            rows = query_history(
                conn,
                action=action,
                subject_type=subject_type,
                subject_id=subject_id,
                actor_type=actor_type,
                actor_id=actor_id,
                related_to=related_to,
                correlation_id=correlation_id,
                limit=limit,
            )
    finally:
        dispose_engine(engine)
    print_history(rows)


def print_history(rows: list[dict[str, Any]]) -> None:
    for row in rows:
        subject_s = _ref_str(row["subject_type"], row["subject_id"], row["subject_label"])
        actor_s = _ref_str(row["actor_type"], row["actor_id"], row["actor_label"])
        click.echo(f"{row['created_at']}  {row['action']}  subject={subject_s}  actor={actor_s}")


@main.command(help="Delete events older than the audit log's max_age. No-op if unset.")
@_db_option
@click.option(
    "--max-age", default=None, type=float, help="Override max_age in seconds for this run."
)
def prune(database_url: str | None, max_age: float | None) -> None:
    engine = create_engine_for(_url(database_url))
    try:
        with AuditLog(engine=engine, create_schema=False) as audit:
            run_prune(audit, max_age)
    finally:
        dispose_engine(engine)


def run_prune(audit: Any, max_age: float | None) -> None:
    """Run one retention pass on any audit log (SQL or S3) and report it."""
    if max_age is not None:
        audit.max_age = max_age
    pruned = audit.retention.run_once()
    click.echo(f"pruned {pruned} events")
    # With sealing active, expired rows past the last seal cannot be pruned (D15).
    if audit.retention.last_skipped_unsealed:
        click.echo(
            f"skipped {audit.retention.last_skipped_unsealed} expired but UNSEALED events "
            "— the sealer must catch up before they can be pruned"
        )
    # A sealed range that no longer verifies is refused, not pruned — retention will not
    # delete tampered evidence (see `firm-audit verify --full`).
    if audit.retention.last_refused_tampered:
        click.echo(
            f"REFUSED to prune {audit.retention.last_refused_tampered} sealed range(s) "
            "that no longer verify — run `firm-audit verify --full` and preserve the DB",
            err=True,
        )
    # A two-key deployment: retention without the seal key cannot sign a floor.
    if audit.retention.last_refused_no_seal_key:
        click.echo(
            "REFUSED to prune: this host has no seal key (FIRM_AUDIT_SEAL_KEY) for the "
            "signed floor — run pruning on a sealer-role host in a two-key deployment",
            err=True,
        )
    if audit.retention.last_refused_no_activation:
        click.echo(
            "REFUSED to prune: a seal key is configured but no signed activation marker "
            "exists — activate sealing before retention",
            err=True,
        )


# Importing these command definitions never imports boto3 or contacts a bucket.
main.add_command(s3)
main.add_command(archive)


@main.command(help="Seal the backlog of committed, past-grace rows (Layer 2). Needs a key.")
@_db_option
def seal(database_url: str | None) -> None:
    engine = create_engine_for(_url(database_url))
    try:
        with AuditLog(engine=engine, create_schema=False) as audit:
            run_seal(audit)
    finally:
        dispose_engine(engine)


@main.command(
    "anchor-compact",
    help="Compact a mutable anchor to one signed coverage/floor CHECKPOINT.",
)
@_db_option
@click.option(
    "--anchor",
    "anchor_path",
    default=None,
    help="Mutable anchor file (defaults to FIRM_AUDIT_ANCHOR_PATH).",
)
def anchor_compact(database_url: str | None, anchor_path: str | None) -> None:
    engine = create_engine_for(_url(database_url))
    try:
        with AuditLog(engine=engine, create_schema=False) as audit:
            run_anchor_compact(audit, anchor_path)
    finally:
        dispose_engine(engine)


@main.command(help="Verify row MACs, independent seals, markers, and anchor.")
@_db_option
@click.option("--anchor", "anchor_path", default=None, help="Anchor file to check (Layer 3).")
@click.option("--full", is_flag=True, help="Recompute every sealed range.")
def verify(database_url: str | None, anchor_path: str | None, full: bool) -> None:
    engine = create_engine_for(_url(database_url))
    try:
        with AuditLog(engine=engine, create_schema=False) as audit:
            report = audit.verify(anchor_path=anchor_path, full=full)
    finally:
        dispose_engine(engine)
    print_verify(report)


def run_seal(audit: Any) -> None:
    click.echo(f"sealed {audit.sealer.run_once()} events")


def run_anchor_compact(audit: Any, anchor_path: str | None) -> None:
    path = anchor_path if anchor_path is not None else audit._anchor_path
    if path is None:
        raise click.ClickException(
            "--anchor or FIRM_AUDIT_ANCHOR_PATH is required for anchor compaction"
        )
    try:
        coverage, floor = audit.sealer.compact_anchor(path)
    except RuntimeError as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(f"compacted anchor: coverage={coverage}, floor={floor}")


def print_verify(report: Any) -> None:
    click.echo(
        f"{report.outcome.upper()}: {report.ok_count} ok, {report.warning_count} warning, "
        f"{report.unprotected_count} unprotected, {report.tampered_count} tampered "
        f"({report.unsealed_tail_count} unsealed)"
    )
    for finding in report.findings:
        marker = {"tampered": "TAMPERED", "warning": "WARNING", "unprotected": "UNPROTECTED"}[
            finding.verdict
        ]
        click.echo(f"  {marker}: {finding.message}")
    raise SystemExit(report.exit_code)


if __name__ == "__main__":  # pragma: no cover
    main()
