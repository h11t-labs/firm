"""Command-line entry point: ``firm-ui`` (no extra dependencies).

Binds to localhost by default — it's an internal ops tool that exposes tracebacks and destructive
actions (retry / discard / pause / clear). Add authentication (``--basic-auth-user``,
``--trust-auth-header``, or a custom ``--authenticator``) before exposing it beyond localhost; the
server refuses a non-loopback ``--host`` without auth unless you pass ``--insecure``. Tabs appear
for whichever parts (queue / cache / channel / audit) have tables in the database(s) you point it
at.
"""

from __future__ import annotations

import argparse
import getpass
import importlib
import ipaddress
import os
from typing import Any

from . import __version__, auth
from .auth import Authenticator
from .context import DashboardConnectionError, build_dashboard
from .server import create_server


def main(argv: list[str] | None = None) -> None:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.hash_password:
        _print_password_hash(parser)
        return

    authenticator, auth_label = _build_authenticator(args, parser)

    if authenticator is None and not _is_loopback(args.host) and not args.insecure:
        parser.error(
            f"refusing to bind {args.host} without authentication. Add --basic-auth-user, "
            "--trust-auth-header, or --authenticator — or pass --insecure to override."
        )

    if not (
        args.database_url
        or args.queue_url
        or args.cache_url
        or args.channel_url
        or args.audit_url
        or args.audit_log
        or args.audit_s3_log
        or args.audit_s3_bucket
        or args.audit_archive_bucket
        or args.queue_s3_bucket
        or args.cache_s3_bucket
        or args.channel_s3_bucket
    ):
        parser.error(
            "No database URL: pass --database-url (or a per-part --queue-url/--cache-url/"
            "--channel-url/--audit-url), or set FIRM_DATABASE_URL (or the per-module "
            "FIRM_<MODULE>_DATABASE_URL variables)."
        )

    for module in args.imports:
        try:
            importlib.import_module(module)
        except ImportError as exc:
            parser.error(f"Cannot import job module {module!r}: {exc}")

    from firm.cache import S3Cache
    from firm.channel import S3Channel
    from firm.queue import S3Queue

    options: dict[str, Any] = {"region": args.s3_region, "endpoint_url": args.s3_endpoint}
    sources: dict[str, Any] = {}
    if args.queue_s3_bucket:
        sources["queue_s3"] = S3Queue(
            args.queue_s3_bucket,
            prefix=args.queue_s3_prefix,
            name=args.queue_s3_name,
            diagnostics=args.queue_s3_diagnostics,
            **options,
        )
    if args.cache_s3_bucket:
        sources["cache_s3"] = S3Cache(
            args.cache_s3_bucket,
            prefix=args.cache_s3_prefix,
            searchable_keys=args.cache_s3_searchable_keys,
            max_age=args.cache_s3_max_age,
            max_size=args.cache_s3_max_size,
            max_entries=args.cache_s3_max_entries,
            **options,
        )
    if args.channel_s3_bucket:
        sources["channel_s3"] = S3Channel(
            args.channel_s3_bucket,
            prefix=args.channel_s3_prefix,
            message_retention=86400
            if args.channel_trim_retention is None
            else args.channel_trim_retention,
            **options,
        )
    audit_logs: dict[str, Any] = {}
    for name, url in _named(parser, args.audit_log, "--audit-log"):
        audit_logs[name] = url
    s3_named = _named(parser, args.audit_s3_log, "--audit-s3-log")
    if s3_named and not args.audit_s3_bucket:
        parser.error("--audit-s3-log needs --audit-s3-bucket")
    audit_s3 = None
    if args.audit_s3_bucket:
        if not (args.audit_s3_log_id or s3_named):
            parser.error("--audit-s3-log-id (or --audit-s3-log) is required for S3 audit")
        from firm.audit import AuditLog, S3Storage

        def s3_log(log_id: str) -> AuditLog:
            return AuditLog(
                storage=S3Storage(
                    args.audit_s3_bucket,
                    log_id=log_id,
                    prefix=args.audit_s3_prefix,
                    region=args.audit_s3_region,
                    endpoint_url=args.audit_s3_endpoint,
                )
            )

        if args.audit_s3_log_id:
            audit_s3 = s3_log(args.audit_s3_log_id)
        for name, log_id in s3_named:
            if name in audit_logs:
                parser.error(f"audit log name {name!r} is used twice")
            audit_logs[name] = s3_log(log_id)
    audit_archive = None
    if args.audit_archive_bucket:
        from firm.audit.archive import Archive
        from firm.audit.object_store import ObjectStore

        audit_archive = Archive(
            ObjectStore(
                args.audit_archive_bucket,
                prefix=args.audit_archive_prefix,
                region=args.audit_s3_region,
                endpoint_url=args.audit_s3_endpoint,
            )
        )
    try:
        dashboard = build_dashboard(
            database_url=args.database_url,
            queue_url=args.queue_url,
            cache_url=args.cache_url,
            channel_url=args.channel_url,
            audit_url=args.audit_url,
            audit_s3=audit_s3,
            audit_archive=audit_archive,
            audit_logs=audit_logs,
            **sources,
        )
    except (DashboardConnectionError, ValueError) as exc:
        parser.error(str(exc))
    if not dashboard.parts:
        parser.error("No firm tables found at the given URL(s); nothing to show.")

    server = create_server(
        dashboard,
        args.host,
        args.port,
        authenticator=authenticator,
        channel_trim_retention=args.channel_trim_retention,
    )
    print(
        f"firm-ui → http://{args.host}:{args.port}  "
        f"tabs: {', '.join(dashboard.parts)}  auth: {auth_label}  (Ctrl-C to stop)"
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        server.server_close()
        dashboard.close()


def _named(
    parser: argparse.ArgumentParser, values: list[str] | None, flag: str
) -> list[tuple[str, str]]:
    """Split repeated ``NAME=VALUE`` options, refusing a missing ``=`` or a repeated name."""
    pairs: list[tuple[str, str]] = []
    for value in values or []:
        name, sep, rest = value.partition("=")
        if not sep or not name or not rest:
            # The value may be a database URL with a password in it, so it is not echoed.
            parser.error(f"{flag} takes NAME=VALUE")
        if name in dict(pairs):
            parser.error(f"audit log name {name!r} is used twice")
        pairs.append((name, rest))
    return pairs


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="firm-ui", description="A small web dashboard for firm.")
    parser.add_argument(
        "--import",
        dest="imports",
        action="append",
        default=[],
        metavar="MODULE",
        help="Import job definitions for concurrency-aware SQL retries (repeatable).",
    )
    parser.add_argument("--version", action="version", version=f"firm-ui, version {__version__}")
    parser.add_argument(
        "--channel-trim-retention",
        type=float,
        default=None,
        metavar="SECONDS",
        help="Cutoff for the dashboard's channel-trim button (default: 1 day). Set it to your "
        "app's Channel(message_retention=...) so a click never deletes messages the app keeps.",
    )
    parser.add_argument(
        "--database-url",
        default=os.environ.get("FIRM_DATABASE_URL"),
        help="Shared SQLAlchemy URL for all parts (or set FIRM_DATABASE_URL).",
    )
    # Per-part overrides fall back to the same env vars the modules' own CLIs use.
    parser.add_argument(
        "--queue-url",
        default=os.environ.get("FIRM_QUEUE_DATABASE_URL"),
        help="Override the URL for the queue tab (or set FIRM_QUEUE_DATABASE_URL).",
    )
    parser.add_argument(
        "--cache-url",
        default=os.environ.get("FIRM_CACHE_DATABASE_URL"),
        help="Override the URL for the cache tab (or set FIRM_CACHE_DATABASE_URL).",
    )
    parser.add_argument(
        "--channel-url",
        default=os.environ.get("FIRM_CHANNEL_DATABASE_URL"),
        help="Override the URL for the channel tab (or set FIRM_CHANNEL_DATABASE_URL).",
    )
    parser.add_argument(
        "--audit-url",
        default=os.environ.get("FIRM_AUDIT_DATABASE_URL"),
        help="Override the URL for the audit tab (or set FIRM_AUDIT_DATABASE_URL).",
    )
    parser.add_argument(
        "--audit-log",
        action="append",
        metavar="NAME=URL",
        help="Add a named audit log from another database; repeat for more. Its pages live "
        "under /audit/log/NAME.",
    )
    parser.add_argument(
        "--audit-archive-bucket",
        default=os.getenv("FIRM_AUDIT_ARCHIVE_BUCKET"),
        help="Bucket holding audit archives; adds the archive view to the audit tab.",
    )
    # Same default as ObjectStore and `firm-audit archive`, so archives written with defaults open.
    parser.add_argument(
        "--audit-archive-prefix", default=os.getenv("FIRM_AUDIT_ARCHIVE_PREFIX", "firm-audit")
    )
    parser.add_argument(
        "--audit-s3-bucket",
        default=os.getenv("FIRM_AUDIT_S3_BUCKET"),
        help="Bucket of an S3 audit log (alpha); adds the S3 view to the audit tab "
        "(needs --audit-s3-log-id).",
    )
    parser.add_argument(
        "--audit-s3-log-id",
        "--audit-s3-stream",
        default=os.getenv("FIRM_AUDIT_S3_LOG_ID") or os.getenv("FIRM_AUDIT_S3_STREAM"),
    )
    parser.add_argument(
        "--audit-s3-log",
        action="append",
        metavar="NAME=LOG_ID",
        help="Add a named S3 audit log from --audit-s3-bucket; repeat for more.",
    )
    parser.add_argument(
        "--audit-s3-prefix", default=os.getenv("FIRM_AUDIT_S3_PREFIX", "firm-audit")
    )
    parser.add_argument("--audit-s3-region", default=os.getenv("AWS_REGION"))
    parser.add_argument(
        "--audit-s3-endpoint",
        default=os.getenv("FIRM_AUDIT_S3_ENDPOINT"),
        help="Endpoint for S3-compatible storage; also used for the archive bucket.",
    )
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default 127.0.0.1).")
    parser.add_argument("--port", type=int, default=8787, help="Bind port (default 8787).")

    grp = parser.add_argument_group("authentication")
    grp.add_argument(
        "--basic-auth-user",
        metavar="USER",
        help="Enable HTTP Basic auth for USER; the password comes from FIRM_UI_PASSWORD or "
        "FIRM_UI_PASSWORD_HASH.",
    )
    grp.add_argument(
        "--trust-auth-header",
        metavar="HEADER",
        help="Trust a username header set by an upstream auth proxy (e.g. X-Forwarded-User).",
    )
    grp.add_argument(
        "--trusted-proxy",
        action="append",
        metavar="IP",
        help="Peer address allowed to set --trust-auth-header (repeatable; default loopback).",
    )
    grp.add_argument(
        "--authenticator",
        metavar="module:object",
        help="Import path to a custom Authenticator (instance or no-arg class).",
    )
    grp.add_argument(
        "--insecure",
        action="store_true",
        help="Allow a non-loopback --host with no authentication (not recommended).",
    )
    grp.add_argument(
        "--hash-password",
        action="store_true",
        help="Prompt for a password, print a hash for FIRM_UI_PASSWORD_HASH, and exit.",
    )
    for module in ("queue", "cache", "channel"):
        parser.add_argument(f"--{module}-s3-bucket", help=f"S3 {module} backend (alpha)")
        parser.add_argument(f"--{module}-s3-prefix", default=f"firm-{module}")
    parser.add_argument("--queue-s3-name", default="default")
    parser.add_argument(
        "--queue-s3-diagnostics",
        action="store_true",
        help="Expose stored arguments, errors and results on job detail pages",
    )
    parser.add_argument(
        "--cache-s3-searchable-keys",
        action="store_true",
        help="Allow viewing and searching opt-in stored cache names",
    )
    parser.add_argument(
        "--cache-s3-max-age",
        type=float,
        default=1209600,
        help="Cache expiry in seconds, match your application.",
    )
    parser.add_argument("--cache-s3-max-size", type=int)
    parser.add_argument("--cache-s3-max-entries", type=int)
    parser.add_argument("--s3-endpoint", help="Endpoint for queue, cache and channel")
    parser.add_argument("--s3-region")
    return parser


def _build_authenticator(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> tuple[Authenticator | None, str]:
    active = [
        name
        for name, value in (
            ("--basic-auth-user", args.basic_auth_user),
            ("--trust-auth-header", args.trust_auth_header),
            ("--authenticator", args.authenticator),
        )
        if value
    ]
    if len(active) > 1:
        parser.error(f"choose at most one of {', '.join(active)}.")

    if args.basic_auth_user:
        password = os.environ.get("FIRM_UI_PASSWORD")
        password_hash = os.environ.get("FIRM_UI_PASSWORD_HASH")
        if not password and not password_hash:
            parser.error(
                "--basic-auth-user needs FIRM_UI_PASSWORD or FIRM_UI_PASSWORD_HASH in the "
                "environment (run with --hash-password to generate a hash)."
            )
        try:
            authn = auth.BasicAuth(
                args.basic_auth_user, password=password, password_hash=password_hash
            )
        except ValueError as exc:
            parser.error(str(exc))
        return authn, "basic"

    if args.trust_auth_header:
        proxies = set(args.trusted_proxy) if args.trusted_proxy else {"127.0.0.1", "::1"}
        return auth.ProxyHeaderAuth(args.trust_auth_header, trusted_proxies=proxies), "proxy-header"

    if args.authenticator:
        try:
            return auth.load_authenticator(args.authenticator), "custom"
        except Exception as exc:  # import / attribute / type errors surface as a clean CLI error
            parser.error(f"--authenticator could not be loaded: {exc}")

    return None, "none"


def _print_password_hash(parser: argparse.ArgumentParser) -> None:
    password = getpass.getpass("Password: ")
    if not password:
        parser.error("empty password.")
    if password != getpass.getpass("Confirm password: "):
        parser.error("passwords do not match.")
    print(auth.hash_password(password))


def _is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


if __name__ == "__main__":  # pragma: no cover
    main()
