"""The dashboard itself — routing, pages, and actions — with no HTTP transport attached.

:class:`UIRequest` in, :class:`UIResponse` out, so a transport is only a translation: the stdlib
server in :mod:`firm.ui.server` and the framework mounts in :mod:`firm.ui.contrib` both build a
request, call :meth:`DashboardApp.handle`, and write the response.

Routes are matched by hand; GETs render pages, POSTs run an action and redirect back. Each route
is guarded by whether that part (queue / cache / channel / audit) is enabled on the dashboard.
"""

from __future__ import annotations

import os
import platform
import re
import sys
import traceback
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from http.cookies import SimpleCookie
from importlib import metadata, resources
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, unquote, urlencode, urlsplit

import sqlalchemy
from sqlalchemy import Engine

from firm._core.clock import now_utc
from firm._core.schema_setup import schema_revision
from firm.audit import queries as audit_queries
from firm.audit import schema as audit_schema
from firm.audit.storage.s3 import queries as s3_queries
from firm.cache import queries as cache_queries
from firm.cache import schema as cache_schema
from firm.channel import queries as channel_queries
from firm.channel import schema as channel_schema
from firm.queue import queries as queue_queries
from firm.queue import schema as queue_schema

from . import actions, render
from .auth import Allow, Authenticator, AuthRequest, BasicAuth, ProxyHeaderAuth
from .context import AuditSource, Dashboard
from .render import Urls

# Auto-refresh preference: one cookie for the whole dashboard, holding a value from
# render.REFRESH_OPTIONS (seconds, or 0 for off). Unset -> every page refreshes every 10 seconds.
_REFRESH_COOKIE = "firm_refresh"
_REFRESH_DEFAULT = 10
_REFRESH_VALID = frozenset(secs for secs, _ in render.REFRESH_OPTIONS)
# Colour theme preference: a single cookie (system / light / dark). Unset -> "system", i.e. follow
# the OS via prefers-color-scheme, so existing behaviour is unchanged until someone picks a theme.
_THEME_VALID = frozenset(value for value, _, _ in render.THEME_OPTIONS)
_PREF_COOKIE_MAX_AGE = 60 * 60 * 24 * 365  # 1 year — refresh + theme preferences persist
# Dashboard POSTs carry at most a tiny settings form; anything bigger is abuse of the buffer.
MAX_BODY_BYTES = 1 << 20
# Whether audit tamper-evidence is configured is read from *this* process's environment — the
# server-context signal that tells "configured but never verified" apart from a plain no-key
# deployment (design D22). A truthy value is enough; the writer validates the key's length.
_AUDIT_KEY_ENV = "FIRM_AUDIT_KEY"

_STATIC_DIR = resources.files("firm.ui").joinpath("static")
# Read once at import time -- the dashboard is a short-lived local process, not a place where
# hot-reloading the stylesheet from disk on every request would buy anything.
_STATIC_CSS = _STATIC_DIR.joinpath("style.css").read_bytes()
_STATIC_PATH = "/static/style.css"


def static_dir() -> Path:
    """The directory holding the dashboard's stylesheet, for a host application that would rather
    publish it through its own static pipeline — then point ``static_url`` at where it lands."""
    return Path(str(_STATIC_DIR))


# -- request / response --------------------------------------------------------------------------

# What may stand unencoded in the mount prefix: RFC 3986's path characters, plus ``%`` so an
# already-encoded prefix is not encoded twice.
_PREFIX_SAFE = "/%-._~!$&'()*+,;=:@"


def _clean_prefix(raw: str) -> str:
    """Make a mount prefix safe to paste into a URL, a ``Location``, or an HTML attribute.

    It arrives from the host's routing, which can carry a URL segment of its own
    (``/tenants/<name>/firm``), so it is not automatically trustworthy: leading slashes collapse
    (``//host`` is protocol-relative — an open redirect on every action) and anything outside the
    path alphabet is percent-encoded, quotes and angle brackets above all.
    """
    prefix = raw.rstrip("/")
    if not prefix:
        return ""
    return quote(f"/{prefix.lstrip('/')}", safe=_PREFIX_SAFE)


class Headers(Mapping[str, str]):
    """Case-insensitive request headers, built from any header collection's ``.items()``. Repeated
    header lines are joined with ``", "``, the separator ``Cookie`` and the other parsers these are
    handed to already accept."""

    __slots__ = ("_items",)

    def __init__(self, pairs: Iterable[tuple[str, str]] = ()) -> None:
        items: dict[str, str] = {}
        for name, value in pairs:
            key = name.lower()
            items[key] = f"{items[key]}, {value}" if key in items else value
        self._items = items

    def __getitem__(self, name: str) -> str:
        return self._items[name.lower()]

    def __iter__(self) -> Iterator[str]:
        return iter(self._items)

    def __len__(self) -> int:
        return len(self._items)


@dataclass(frozen=True)
class UIRequest:
    """One dashboard request, independent of how it arrived.

    ``path`` is mount-relative (``/jobs`` either way) and ``prefix`` is where the dashboard is
    mounted (``""`` or ``/firm``); concatenated they are the URL the client asked for. ``host`` and
    ``scheme`` are what the origin check compares against, so a transport that resolves them itself
    (Django's ``ALLOWED_HOSTS``, a proxy-aware Flask) should pass its own answer.
    """

    method: str
    path: str  # percent-decoded, as every WSGI/ASGI framework hands it over
    query: str = ""
    headers: Headers = field(default_factory=Headers)
    body: bytes = b""
    peer: str = ""
    prefix: str = ""
    host: str = ""
    scheme: str = "http"  # what the client used to reach the dashboard, as the transport sees it

    def __post_init__(self) -> None:
        object.__setattr__(self, "method", self.method.upper())
        path = self.path if self.path.startswith("/") else f"/{self.path}"
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "prefix", _clean_prefix(self.prefix))
        if not self.host:
            object.__setattr__(self, "host", self.headers.get("Host", ""))

    @property
    def params(self) -> dict[str, list[str]]:
        return parse_qs(self.query)

    @property
    def full_path(self) -> str:
        """The path the client asked for, prefix and query included — what links and the ``return``
        field of the settings forms have to point back to."""
        return f"{self.prefix}{self.path}" + (f"?{self.query}" if self.query else "")


@dataclass
class UIResponse:
    """One dashboard response: a status, headers (repeatable, so ``Set-Cookie`` works), and a body.
    ``Content-Length`` is left to the transport, which is the layer that knows about framing."""

    status: int = 200
    headers: list[tuple[str, str]] = field(default_factory=list)
    body: bytes = b""


def _html(body: str, status: int = 200) -> UIResponse:
    return UIResponse(
        status,
        [("Content-Type", "text/html; charset=utf-8")],
        body.encode("utf-8"),
    )


def _redirect(location: str, *, cookie: str | None = None) -> UIResponse:
    headers = [("Location", location)]
    if cookie is not None:
        headers.append(("Set-Cookie", cookie))
    return UIResponse(303, headers)


# -- the application -----------------------------------------------------------------------------


@dataclass(frozen=True)
class DashboardApp:
    """The dashboard as a callable unit: :meth:`handle` turns a request into a response.

    ``authenticator`` runs at the top of every request; ``None`` means something else authenticates
    (the loopback bind of ``firm-ui serve``, or the host application a mount sits behind).
    ``channel_trim_retention`` (seconds) is the trim button's cutoff; ``static_url`` moves the
    stylesheet link off the built-in route; ``started_at`` is when it was made, which the
    overview's *System* section shows.
    """

    dashboard: Dashboard
    authenticator: Authenticator | None = None
    channel_trim_retention: float | None = None
    static_url: str | None = None
    started_at: datetime = field(default_factory=now_utc)

    def handle(
        self, request: UIRequest, *, read_body: Callable[[], bytes] | None = None
    ) -> UIResponse:
        """Route ``request`` and return the response to send.

        ``read_body`` is for a transport that has not buffered the body yet: it is called only once
        a POST has passed authentication and the size limit, so an unauthenticated caller can never
        make the server read a body it announced. Leave it unset if the body is already on hand.
        """
        return _Handler(self, request).run(read_body)


class _Handler:
    """One request's worth of state. Its methods return responses instead of writing them — the
    only structural difference from the socket-bound handler this grew out of."""

    def __init__(self, app: DashboardApp, request: UIRequest) -> None:
        self.app = app
        self.request = request
        self.dash = app.dashboard
        self.urls = Urls(request.prefix, app.static_url)

    # -- responses -----------------------------------------------------------------------------

    def error(self, message: str, status: int) -> UIResponse:
        return _html(
            render.error_page(self.dash.parts, message, theme=self._theme(), urls=self.urls), status
        )

    def _server_error(self, exc: BaseException) -> UIResponse:
        # Full traceback to stderr for the operator; a generic body for the client — the
        # repr leaked query fragments and paths to anyone who could reach the port.
        traceback.print_exception(exc, file=sys.stderr)
        return self.error("Internal error — details are in the server log.", 500)

    def _not_found(self) -> UIResponse:
        return _html(render.not_found(self.dash.parts, theme=self._theme(), urls=self.urls), 404)

    def _static_css(self) -> UIResponse:
        return UIResponse(200, [("Content-Type", "text/css; charset=utf-8")], _STATIC_CSS)

    def _origin_ok(self) -> bool:
        """Basic CSRF guard: a cross-origin browser form POST carries a mismatched ``Origin`` (or
        ``Referer``). Non-browser clients that send neither are allowed — the threat model is the
        operator's own browser being tricked into POSTing to this dashboard.

        A dashboard reached over HTTPS accepts an HTTPS origin only, so a page served over plain
        HTTP on the same host cannot post to it. The reverse stays permissive: a deployment behind
        a TLS-terminating proxy often reports ``http`` to the application, and the browser's origin
        is then ``https`` — rejecting that would break every action on a correct deployment.
        """
        host = self.request.host
        allowed = {f"{self.request.scheme}://{host}", f"https://{host}"}
        origin = self.request.headers.get("Origin", "")
        if origin:
            return origin in allowed
        referer = self.request.headers.get("Referer", "")
        if referer:
            return urlsplit(referer).netloc == host
        return True

    def _check_auth(self) -> UIResponse | None:
        """Run the configured authenticator (if any). Returns the response to send on denial, or
        ``None`` to continue — including when no authenticator is set."""
        authenticator = self.app.authenticator
        if authenticator is None:
            return None
        req = AuthRequest(
            method=self.request.method,
            path=self.request.full_path,
            headers=self.request.headers,
            client_addr=self.request.peer,
        )
        result = authenticator.authenticate(req)
        if isinstance(result, Allow):
            return None
        title = "Forbidden" if result.status == 403 else "Sign in"
        body = render.auth_page(title, result.message, theme=self._theme(), urls=self.urls)
        response = _html(body, result.status)
        response.headers = [*result.headers.items(), *response.headers]
        return response

    def _cookies(self) -> SimpleCookie:
        cookies = SimpleCookie()
        cookies.load(self.request.headers.get("Cookie", ""))
        return cookies

    def _refresh_seconds(self, *, default: int = _REFRESH_DEFAULT) -> int:
        """The visitor's saved auto-refresh interval (0 = off), one setting for every page, from
        its cookie, or the default if unset or the cookie holds an invalid value."""
        morsel = self._cookies().get(_REFRESH_COOKIE)
        if morsel is not None:
            value = _to_int(morsel.value, -1)
            if value in _REFRESH_VALID:
                return value
        return default

    def _theme(self) -> str:
        """The visitor's saved colour theme (system/light/dark) from its cookie, defaulting to
        ``system`` (follow the OS) when unset or holding an unknown value."""
        morsel = self._cookies().get("firm_theme")
        if morsel is not None and morsel.value in _THEME_VALID:
            return morsel.value
        return "system"

    @staticmethod
    def _per_page(raw: str | None, default: int) -> int:
        """Validate a ``per_page`` query param against the shared table-size allowlist, falling
        back to ``default`` when it's missing or not one of the offered choices."""
        value = _to_int(raw or "", default)
        return value if value in render.TABLE_PER_PAGE_OPTIONS else default

    def _pref_cookie(self, name: str, value: str) -> str:
        cookie = SimpleCookie()
        cookie[name] = value
        cookie[name]["path"] = self.urls.path("/")
        cookie[name]["max-age"] = _PREF_COOKIE_MAX_AGE
        return cookie[name].OutputString()

    def _return_to(self, fields: dict[str, list[str]]) -> str:
        """Where a settings POST redirects back to. ``return`` comes from a hidden form field, so it
        is restricted to a same-site relative path — that closes off using it as an open redirect
        (``//host`` and ``/\\host`` are both protocol-relative to a browser)."""
        return_to = fields.get("return", [""])[0]
        # Browsers drop tabs and newlines from a URL, which could turn "/<tab>/host" into "//host".
        unsafe = any(ord(char) < 0x20 for char in return_to)
        if unsafe or not return_to.startswith("/") or return_to[:2] in ("//", "/\\"):
            return self.urls.path("/")
        return return_to

    def _queue_return(self, body: bytes) -> str:
        """Where a pause/resume POST goes back to: the page that sent it when it says so (the
        dashboard overview does), else the queue overview."""
        fields = parse_qs(body.decode("utf-8"))
        if fields.get("return"):
            return self._return_to(fields)
        return self.urls.path("/queue")

    def _jobs_return(self, form: bytes | dict[str, list[str]]) -> str:
        """Where a job action goes back to: the filtered list that sent it when it says so, else
        the failed jobs."""
        fields = parse_qs(form.decode("utf-8")) if isinstance(form, bytes) else form
        if fields.get("return"):
            return self._return_to(fields)
        return self.urls.path("/jobs?state=failed")

    def _set_refresh(self, fields: dict[str, list[str]]) -> UIResponse:
        """Handle a refresh-control POST: validate, set the one cookie every page reads, and
        redirect back to the page the visitor was on."""
        seconds = _to_int(fields.get("seconds", [""])[0], -1)
        if seconds not in _REFRESH_VALID:
            return self._not_found()
        cookie = self._pref_cookie(_REFRESH_COOKIE, str(seconds))
        return _redirect(self._return_to(fields), cookie=cookie)

    def _set_theme(self, fields: dict[str, list[str]]) -> UIResponse:
        """Handle a theme-control POST: validate, set the cookie, and redirect back, mirroring
        :meth:`_set_refresh`."""
        theme = fields.get("theme", [""])[0]
        if theme not in _THEME_VALID:
            return self._not_found()
        return _redirect(self._return_to(fields), cookie=self._pref_cookie("firm_theme", theme))

    # -- routing -------------------------------------------------------------------------------

    def run(self, read_body: Callable[[], bytes] | None = None) -> UIResponse:
        if self.request.method == "GET":
            return self._get()
        if self.request.method == "POST":
            return self._post(read_body)
        return UIResponse(405, [("Allow", "GET, POST")], b"")

    def _get(self) -> UIResponse:
        denied = self._check_auth()
        if denied is not None:
            return denied
        dash = self.dash
        path = self.request.path
        params = self.request.params
        try:
            if path == "/":
                return self._landing()
            if path == "/s3" and dash.s3_sources:
                return _redirect(self.urls.path("/s3/" + next(iter(dash.s3_sources))))
            if (match := re.fullmatch(r"/s3/queue/([1-9][0-9]{0,21})", path)) and dash.queue_s3:
                detail = dash.queue_s3.job_detail(int(match[1]))
                if detail is None:
                    return self._not_found()
                response = _html(
                    render.s3_job_page(
                        detail,
                        parts=dash.parts,
                        theme=self._theme(),
                        urls=self.urls,
                        request_path=self.request.full_path,
                    )
                )
                response.headers.append(("Cache-Control", "private, no-store"))
                return response
            if path.startswith("/s3/"):
                return self._s3(path[4:], params.get("cursor", [""])[0])
            if path == "/queue" and dash.queue is not None:
                return self._overview()
            if path == _STATIC_PATH:
                return self._static_css()
            if path == "/jobs" and dash.queue is not None:
                state = params.get("state", ["ready"])[0]
                page = max(1, _to_int(params.get("page", ["1"])[0], 1))
                return self._jobs(
                    state,
                    page,
                    params.get("per_page", [None])[0],
                    self._job_filters(params, state),
                )
            if (match := re.fullmatch(r"/job/(\d+)", path)) and dash.queue is not None:
                job_id = _parse_id(match.group(1))
                if job_id is None:
                    return self._not_found()
                return self._job(job_id, params.get("queue", [None])[0])
            if path == "/cache" and dash.cache is not None:
                return self._cache(
                    max(1, _to_int(params.get("page", ["1"])[0], 1)),
                    params.get("per_page", [None])[0],
                    params.get("sort", [None])[0],
                    params.get("dir", [None])[0],
                    render.cache_filters(params),
                )
            if path == "/channels" and dash.channel is not None:
                return self._channels(
                    max(1, _to_int(params.get("top_page", ["1"])[0], 1)),
                    params.get("top_per_page", [None])[0],
                    max(1, _to_int(params.get("page", ["1"])[0], 1)),
                    params.get("per_page", [None])[0],
                    params.get("channel", [None])[0],
                    sent=params.get("sent", [None])[0],
                    since=params.get("since", [None])[0],
                    until=params.get("until", [None])[0],
                    q=params.get("q", [None])[0],
                )
            if path == "/audit/archive" and dash.audit_archive is not None:
                return self._archive_view(params)
            if path.startswith("/audit"):
                return self._audit_route(path, params)
            return self._not_found()
        except Exception as exc:  # never crash the server on a bad request
            return self._server_error(exc)

    def _post(self, read_body: Callable[[], bytes] | None) -> UIResponse:
        denied = self._check_auth()
        if denied is not None:
            return denied
        dash = self.dash
        path = self.request.path
        # A Content-Length that is not a plain number is either malformed or two conflicting
        # header lines joined (Headers joins repeats) — the shape request smuggling is built on.
        # Refuse it rather than pick a reading of it: the transport below may pick the other one.
        raw_length = self.request.headers.get("Content-Length", "")
        if raw_length and not re.fullmatch(r"[0-9]+", raw_length):
            return self.error("Malformed Content-Length.", 400)
        # Same reasoning for a body framed two ways at once: RFC 9112 requires that a request
        # carrying both be rejected, precisely because a proxy in front may frame it by the header
        # this side ignores.
        if raw_length and self.request.headers.get("Transfer-Encoding", ""):
            return self.error("Content-Length and Transfer-Encoding cannot both be set.", 400)
        # Both the announced and the actual size, so the limit holds whether the transport hands
        # over a buffered body or a reader (and for a chunked body, which announces no length).
        announced = _to_int(raw_length, 0)
        if announced > MAX_BODY_BYTES or len(self.request.body) > MAX_BODY_BYTES:
            return self.error("Request body too large.", 413)
        body = read_body() if read_body is not None else self.request.body
        if len(body) > MAX_BODY_BYTES:
            return self.error("Request body too large.", 413)
        if not self._origin_ok():
            return self.error("Cross-origin POST rejected (CSRF guard).", 403)
        try:
            if path == "/s3/queue/clear-finished" and dash.queue_s3 is not None:
                dash.queue_s3.clear_finished()
                return _redirect(self.urls.path("/s3/queue"))
            if path == "/s3/queue/refresh-index" and dash.queue_s3 is not None:
                dash.queue_s3.refresh_claim_index()
                return _redirect(self.urls.path("/s3/queue"))
            if (
                m := re.fullmatch(
                    r"/s3/queue/([1-9][0-9]{0,21})/discard-(ready|scheduled|blocked)", path
                )
            ) and dash.queue_s3 is not None:
                if not dash.queue_s3.discard_job(int(m[1]), state=m[2]):
                    return self.error("Job changed or already claimed.", 409)
                return _redirect(self.urls.path("/s3/queue"))
            if path == "/s3/queue/bulk" and dash.queue_s3 is not None:
                form = parse_qs(body.decode("utf-8"))
                ids = form.get("id", [])
                operation = form.get("action", [""])[0]
                if (
                    operation not in ("retry", "discard")
                    or not 1 <= len(ids) <= 100
                    or any(not re.fullmatch("[1-9][0-9]{0,21}", i) for i in ids)
                ):
                    return self.error("Select up to 100 failed jobs.", 400)
                action = dash.queue_s3.retry if operation == "retry" else dash.queue_s3.discard
                for ident in dict.fromkeys(ids):
                    action(int(ident))
                return _redirect(self.urls.path("/s3/queue?state=failed"))
            if path == "/s3/queue/retry-all" and dash.queue_s3 is not None:
                dash.queue_s3.retry_all()
                return _redirect(self.urls.path("/s3/queue"))
            if path == "/s3/queue/clear" and dash.queue_s3 is not None:
                dash.queue_s3.clear()
                return _redirect(self.urls.path("/s3/queue"))
            if path in ("/s3/queue/pause", "/s3/queue/resume") and dash.queue_s3 is not None:
                dash.queue_s3.set_paused(path.endswith("/pause"))
                return _redirect(self.urls.path("/s3/queue"))
            if (
                m := re.fullmatch(r"/s3/queue/([1-9][0-9]{0,18})/forget", path)
            ) and dash.queue_s3 is not None:
                if not dash.queue_s3.forget(int(m[1])):
                    return self.error("No retained result.", 409)
                return _redirect(self.urls.path("/s3/queue"))
            if (
                m := re.fullmatch(r"/s3/queue/([1-9][0-9]{0,18})/(retry|discard)", path)
            ) and dash.queue_s3 is not None:
                action = dash.queue_s3.retry if m[2] == "retry" else dash.queue_s3.discard
                if not action(int(m[1])):
                    return self.error("Job is no longer failed.", 409)
                return _redirect(self.urls.path("/s3/queue"))
            if path in ("/s3/cache/summary", "/s3/channels/summary", "/s3/queue/summary"):
                return self._s3(path.split("/")[2], "", totals=True)
            if path == "/s3/cache/trim" and dash.cache_s3 is not None:
                dash.cache_s3.expiry.run_once()
                return _redirect(self.urls.path("/s3/cache"))
            if path in ("/s3/cache/expire", "/s3/cache/clear") and dash.cache_s3 is not None:
                if path.endswith("/expire"):
                    dash.cache_s3.expire()
                else:
                    dash.cache_s3.clear()
                return _redirect(self.urls.path("/s3/cache"))
            if path == "/s3/channels/trim" and dash.channel_s3 is not None:
                dash.channel_s3.trim()
                return _redirect(self.urls.path("/s3/channels"))
            if path == "/settings/refresh":
                return self._set_refresh(parse_qs(body.decode("utf-8")))
            if path == "/settings/theme":
                return self._set_theme(parse_qs(body.decode("utf-8")))
            if (m := re.fullmatch(r"/queue/(.+)/pause", path)) and dash.queue is not None:
                actions.pause(dash.queue, m.group(1))
                return _redirect(self._queue_return(body))
            if (m := re.fullmatch(r"/queue/(.+)/resume", path)) and dash.queue is not None:
                actions.resume(dash.queue, m.group(1))
                return _redirect(self._queue_return(body))
            if (m := re.fullmatch(r"/job/(\d+)/retry", path)) and dash.queue is not None:
                job_id = _parse_id(m.group(1))
                if job_id is None:
                    return self._not_found()
                if not actions.retry(dash.queue, job_id):
                    with dash.queue.engine.connect() as conn:
                        if queue_queries.job_ids(conn, "failed", among=[job_id]):
                            return self._retry_skipped()
                return _redirect(self._jobs_return(body))
            if (m := re.fullmatch(r"/job/(\d+)/discard", path)) and dash.queue is not None:
                job_id = _parse_id(m.group(1))
                if job_id is None:
                    return self._not_found()
                actions.discard(dash.queue, job_id)
                return _redirect(self._jobs_return(body))
            if path in ("/jobs/retry", "/jobs/discard") and dash.queue is not None:
                return self._bulk_jobs(path.rsplit("/", 1)[1], parse_qs(body.decode("utf-8")))
            if path == "/failed/retry-all" and dash.queue is not None:
                _, skipped = actions.retry_all_report(dash.queue)
                if skipped:
                    return self._retry_skipped()
                return _redirect(self.urls.path("/jobs?state=failed"))
            if path == "/cache/clear" and dash.cache is not None:
                actions.clear_cache(dash.cache)
                return _redirect(self.urls.path("/cache"))
            if path == "/channels/trim" and dash.channel is not None:
                actions.trim_channel(dash.channel, retention=self.app.channel_trim_retention)
                return _redirect(self.urls.path("/channels"))
            return self._not_found()
        except Exception as exc:
            return self._server_error(exc)

    def _integrity(self, conn: Any, queries: Any = audit_queries) -> audit_queries.IntegrityState:
        """Derive the tamper-evidence panel's state from an audit source — a SQL connection with
        :mod:`firm.audit.queries`, or an S3 log with :mod:`firm.audit.s3_queries`, which reads
        the same verifier records. ``key_configured`` comes from this process's
        ``FIRM_AUDIT_KEY``."""
        key_configured = bool(os.environ.get(_AUDIT_KEY_ENV))
        status = queries.verify_status_row(conn)
        config = queries.integrity_config(conn, key_configured=key_configured)
        return queries.integrity_state(status, config, now=now_utc())

    @staticmethod
    def _audit_params(params: dict[str, list[str]]) -> tuple[Any, ...]:
        return (
            params.get("action", [None])[0],
            params.get("subject", [None])[0],
            params.get("actor", [None])[0],
            params.get("related_to", [None])[0],
            params.get("correlation_id", [None])[0],
            params.get("show_archived", ["1"])[0],
            params.get("sort", [None])[0],
            params.get("dir", [None])[0],
            max(1, _to_int(params.get("page", ["1"])[0], 1)),
            params.get("per_page", [None])[0],
            params.get("period", [None])[0],
        )

    def _audit_route(self, path: str, params: dict[str, list[str]]) -> UIResponse:
        """Every audit path but the archive: ``/audit`` is the default SQL log, ``/audit/s3`` the
        default S3 log and ``/audit/log/<name>`` a named one, each with ``/overview`` and
        ``/<id>`` below it. A path whose log is not configured is a 404; the bare ``/audit`` and
        ``/audit/overview`` lead to the first log there is (or the archive) instead."""
        dash = self.dash
        sources = dash.audit_sources()
        by_key = {source.key: source for source in sources}
        match = re.fullmatch(r"/audit(?:/s3|/log/([^/]+))?(/overview|/\d+)?", path)
        if match is None:
            return self._not_found()
        rest = match.group(2) or ""
        if match.group(1) is not None:
            source = dash.audit_source(match.group(1))
        elif path.startswith("/audit/s3"):
            source = by_key.get("s3")
        else:
            source = by_key.get("")
            if source is None and rest in ("", "/overview"):
                # No default SQL log: the tab lands on the first log, carrying any query along.
                if sources:
                    query = f"?{self.request.query}" if self.request.query else ""
                    return _redirect(self.urls.path(sources[0].base + rest) + query)
                if dash.audit_archive is not None:
                    return _redirect(self.urls.path("/audit/archive"))
        if source is None:
            return self._not_found()
        if rest == "":
            return self._audit(*self._audit_params(params), source=source)
        if rest == "/overview":
            return self._audit_overview(source)
        audit_id = _parse_id(rest[1:])
        if audit_id is None:
            return self._not_found()
        return self._audit_detail(audit_id, source)

    @contextmanager
    def _audit_source(
        self, source: AuditSource, *, listing: bool = False
    ) -> Generator[tuple[Any, Any], None, None]:
        """The audit log to read and its query module: SQL tables or an S3 log, one surface."""
        log = source.log
        if isinstance(log, Engine):
            with log.connect() as conn:
                yield conn, audit_queries
        elif listing:
            with s3_queries.dashboard_snapshot(log):
                yield log, s3_queries
        else:
            yield log, s3_queries

    # -- pages ---------------------------------------------------------------------------------

    def _landing(self) -> UIResponse:
        """The root page: the dashboard overview when more than one part is on; with one part,
        that part's own first page (the queue overview is served here as well as at /queue)."""
        dash = self.dash
        if len(dash.parts) > 1:
            return self._home()
        if dash.queue is not None:
            return self._overview()
        if dash.cache is not None:
            return _redirect(self.urls.path("/cache"))
        if dash.channel is not None:
            return _redirect(self.urls.path("/channels"))
        if "audit" in dash.parts:
            return _redirect(self.urls.path("/audit/overview"))
        if dash.s3_sources:
            return _redirect(self.urls.path("/s3/" + next(iter(dash.s3_sources))))
        return _html(render.empty_page(dash.parts, theme=self._theme(), urls=self.urls))

    def _s3(self, kind: str, cursor: str, *, totals: bool = False) -> UIResponse:
        sources = self.dash.s3_sources
        source = sources.get(kind)
        if source is None:
            return self._not_found()
        queue = self.dash.queue_s3 if kind == "queue" else None
        status = self.request.params.get("state", [""])[0] if queue else ""
        if queue and status and status not in queue.states:
            return self.error("Invalid job state.", 400)
        topic = self.request.params.get("topic", [""])[0] if kind == "channels" else ""
        if topic and not re.fullmatch("[a-f0-9]{64}", topic):
            return self.error("Invalid topic.", 400)
        if cursor and not re.fullmatch(
            "[1-9][0-9]{0,21}" if queue or topic else "[a-f0-9]{64}", cursor
        ):
            return self.error("Invalid S3 cursor.", 400)
        filters = (
            {
                k: self.request.params.get(k, [""])[0].strip()
                for k in ("search", "class_name", "exception")
            }
            if queue
            else {}
        )
        if queue and filters["exception"]:
            if status and status != "failed":
                return self.error("Exception filters require failed jobs.", 400)
            status = "failed"
        if queue:
            page = queue.inspect_page(
                cursor,
                status=status,
                search=filters["search"],
                class_name=filters["class_name"],
                exception=filters["exception"],
            )
        elif topic and self.dash.channel_s3:
            filters = {"topic": topic}
            for field in ("since", "until"):
                value = self.request.params.get(field, [""])[0]
                if value:
                    try:
                        datetime.strptime(value, "%Y-%m-%dT%H:%M")
                    except ValueError:
                        return self.error("Invalid UTC date.", 400)
                    filters[field] = value
            page = self.dash.channel_s3.message_page(
                topic, cursor, since=filters.get("since", ""), until=filters.get("until", "")
            )
        elif kind == "cache" and self.dash.cache_s3:
            filters = {
                k: v
                for k, v in render.cache_filters(self.request.params).items()
                if k in ("age", "size")
            }
            filters["pattern"] = self.request.params.get("pattern", [""])[0]
            if filters["pattern"] and not self.dash.cache_s3.searchable_keys:
                return self.error("Cache name search is disabled.", 400)
            filters["hash"] = self.request.params.get("hash", [""])[0]
            if not re.fullmatch("[a-f0-9]{0,64}", filters["hash"]) or (
                cursor and not cursor.startswith(filters["hash"])
            ):
                return self.error("Invalid cache hash prefix or cursor.", 400)
            args = render.cache_query_args(filters, now_utc())
            page = self.dash.cache_s3.inspect_page(
                cursor,
                key_prefix=filters["hash"],
                pattern=filters["pattern"],
                **args["size"],
                **args["scan"],
            )
        else:
            page = source.inspect_page(cursor)
        query = urlencode({k: v for k, v in {**filters, "state": status}.items() if v})
        overview = {}
        if totals:
            if queue:
                overview = queue.overview()
            elif kind == "channels" and self.dash.channel_s3:
                overview = self.dash.channel_s3.overview()
            elif kind == "cache" and self.dash.cache_s3:
                overview = self.dash.cache_s3.overview()
        return _html(
            render.s3_page(
                kind=kind,
                parts=self.dash.parts,
                sources=list(sources),
                location=f"s3://{source.store.bucket}/{source.root}",
                name=getattr(source, "name", ""),
                retention=getattr(source, "max_age", getattr(source, "message_retention", None)),
                summary=overview.get("summary"),
                busiest=overview.get("top", []),
                exceptions=overview.get("exceptions", []),
                recent=overview.get("recent", []),
                limits=(getattr(source, "max_entries", None), getattr(source, "max_size", None)),
                filters=filters,
                filter_query=query,
                page=page,
                searchable_keys=getattr(source, "searchable_keys", False),
                cache_sizes=render.CACHE_SIZE_FILTERS,
                cache_ages=render.CACHE_AGE_FILTERS,
                topic=topic,
                states=queue.states if queue else (),
                selected_state=status,
                workers=queue.workers()
                if queue and (totals or self.request.params.get("workers") == ["1"])
                else None,
                publishers=source.publisher_status(),
                paused=self.dash.queue_s3.paused()
                if kind == "queue" and self.dash.queue_s3
                else False,
                recurring=self.dash.queue_s3.recurring()
                if kind == "queue" and self.dash.queue_s3
                else {},
                cursor=cursor,
                refresh=0 if totals or query else self._refresh_seconds(default=0),
                request_path=self.urls.path(f"/s3/{kind}") if totals else self.request.full_path,
                theme=self._theme(),
                urls=self.urls,
            )
        )

    def _home(self) -> UIResponse:
        dash = self.dash
        now = now_utc()
        parts: dict[str, dict[str, Any] | None] = {}
        unreadable: list[str] = []
        # A part that cannot be read becomes an attention line: this page reports trouble, so it
        # must not be what breaks. The key is the part's page, which the line links to.
        readers: list[tuple[str, bool, Callable[[datetime], dict[str, Any]]]] = [
            ("queue", dash.queue is not None, self._home_queue),
            ("cache", dash.cache is not None, self._home_cache),
            ("channels", dash.channel is not None, self._home_channel),
        ]
        for part, on, read in readers:
            try:
                parts[part] = read(now) if on else None
            except Exception as exc:
                traceback.print_exception(exc, file=sys.stderr)
                parts[part] = None
                unreadable.append(part)
        logs = []
        for source in dash.audit_sources():
            stats = integrity = None
            try:
                with self._audit_source(source) as (conn, queries):
                    stats, integrity = queries.audit_stats(conn), self._integrity(conn, queries)
            except Exception as exc:
                traceback.print_exception(exc, file=sys.stderr)
                stats = integrity = None
            logs.append(
                {
                    "label": source.label,
                    "tag": render.audit_source_tag(source),
                    "base": source.base,
                    "stats": stats,
                    "integrity": integrity,
                }
            )
        storage = {}
        for kind, adapter in dash.s3_sources.items():
            state: dict[str, Any] = {"publishers": adapter.publisher_status()}
            if kind == "queue" and dash.queue_s3 is not None:
                try:
                    state["queue"] = dash.queue_s3.latest_page_status()
                except Exception as exc:
                    traceback.print_exception(exc, file=sys.stderr)
                    state["unknown"] = True
            storage[kind] = state
        body = render.home_page(
            dash.parts,
            queue=parts["queue"],
            cache=parts["cache"],
            channel=parts["channels"],
            audit=logs,
            s3=storage,
            archive=dash.audit_archive is not None,
            unreadable=unreadable,
            system=self._system(),
            refresh=self._refresh_seconds(),
            request_path=self.request.full_path,
            theme=self._theme(),
            urls=self.urls,
        )
        return _html(body)

    def _home_queue(self, now: datetime) -> dict[str, Any]:
        assert self.dash.queue is not None
        engine = self.dash.queue.engine
        with engine.connect() as conn:
            return {
                "counts": queue_queries.state_counts(conn),
                "queue_rows": queue_queries.queue_rows(conn, now),
                "processes": queue_queries.processes(conn, now),
                "backend": render.backend_label(engine.dialect.name),
            }

    def _home_cache(self, now: datetime) -> dict[str, Any]:
        engine = self.dash.cache
        assert engine is not None
        with engine.connect() as conn:
            return {
                **cache_queries.cache_stats(conn),
                "largest": cache_queries.cache_entries(
                    conn, limit=render.CACHE_SPACE_SAMPLE, sort="size"
                ),
                "oldest": cache_queries.cache_oldest_created_at(conn),
                "backend": render.backend_label(engine.dialect.name),
            }

    def _home_channel(self, now: datetime) -> dict[str, Any]:
        engine = self.dash.channel
        assert engine is not None
        with engine.connect() as conn:
            return {
                **channel_queries.channel_stats(conn),
                "last_at": channel_queries.channel_last_message_at(conn),
                "hourly": channel_queries.channel_hourly(conn, now.replace(microsecond=0)),
                "backend": render.backend_label(engine.dialect.name),
            }

    def _system(self) -> dict[str, Any]:
        """How this dashboard and the parts it reads are set up, for the overview's *System*
        section: versions, each database (kind, server version, host and name, never
        credentials) and S3 bucket with the parts on it, each part's schema against its
        migrations, how people sign in, and whether the audit key is set."""
        dash = self.dash
        databases: dict[str, dict[str, Any]] = {}
        schemas: list[dict[str, Any]] = []

        def database(engine: Engine, part: str, package: str, table: str) -> None:
            # Parts that share a database share an entry, though each holds its own engine.
            key = engine.url.render_as_string(hide_password=True)
            revision: dict[str, Any] = {"state": "unreadable", "stamped": None, "head": None}
            try:
                with engine.connect() as conn:  # connecting also lets the dialect read the version
                    revision = vars(
                        schema_revision(
                            conn, migrations_package=f"{package}.migrations", version_table=table
                        )
                    )
            except Exception as exc:
                traceback.print_exception(exc, file=sys.stderr)
            entry = databases.setdefault(
                key,
                {
                    "kind": render.backend_label(engine.dialect.name),
                    "version": _server_version(engine),
                    "host": _database_host(engine),
                    "name": _database_name(engine),
                    "parts": [],
                },
            )
            entry["parts"].append(part)
            module = package.removeprefix("firm.")
            schemas.append({"part": part, "module": module, **revision})

        if dash.queue is not None:
            database(dash.queue.engine, "queue", "firm.queue", queue_schema.VERSION_TABLE)
        if dash.cache is not None:
            database(dash.cache, "cache", "firm.cache", cache_schema.VERSION_TABLE)
        if dash.channel is not None:
            database(dash.channel, "channels", "firm.channel", channel_schema.VERSION_TABLE)
        buckets: dict[str, list[str]] = {}
        sources = dash.audit_sources()
        for source in sources:
            name = f"audit · {source.label}" if len(sources) > 1 else "audit"
            if isinstance(source.log, Engine):
                database(source.log, name, "firm.audit", audit_schema.VERSION_TABLE)
            else:
                buckets.setdefault(_bucket_of(source.log) or "", []).append(name)
        for kind, adapter in dash.s3_sources.items():
            buckets.setdefault(adapter.store.bucket, []).append(f"S3 {kind} (alpha)")
        if dash.audit_archive is not None:
            buckets.setdefault(_bucket_of(dash.audit_archive) or "", []).append("archive")
        request = self.request
        return {
            "versions": _firm_versions(),
            "python": platform.python_version(),
            "sqlalchemy": sqlalchemy.__version__,
            "started_at": self.app.started_at,
            "databases": list(databases.values()),
            "buckets": [{"bucket": b, "parts": parts} for b, parts in buckets.items()],
            "schemas": schemas,
            "sign_in": _sign_in_label(self.app.authenticator),
            "address": (
                f"{request.scheme}://{request.host}{request.prefix}/" if request.host else ""
            ),
            "audit_key": bool(os.environ.get(_AUDIT_KEY_ENV)) if sources else None,
        }

    def _overview(self) -> UIResponse:
        dash = self.dash
        assert dash.queue is not None  # guarded by the route check before this is called
        now = now_utc()
        with dash.queue.engine.connect() as conn:
            body = render.overview_page(
                dash.parts,
                queue_queries.state_counts(conn),
                queue_queries.queue_rows(conn, now),
                queue_queries.processes(conn, now),
                queue_queries.recurring(conn),
                hourly=queue_queries.jobs_per_hour(conn, now),
                backend=render.backend_label(dash.queue.dialect.name),
                refresh=self._refresh_seconds(),
                request_path=self.request.full_path,
                theme=self._theme(),
                urls=self.urls,
            )
        return _html(body)

    @staticmethod
    def _job_filters(params: dict[str, list[str]], state: str) -> dict[str, str | None]:
        """A job list's filters from its query (or a bulk form's fields), keyed as the queue's
        query functions take them; blank values are no filter, and the exception filter only
        exists for failed jobs."""
        filters: dict[str, str | None] = {
            key: (params.get(param, [""])[0].strip() or None) for key, param in render.JOB_FILTERS
        }
        if state != "failed":
            filters["exception"] = None
        return filters

    def _jobs(
        self, state: str, page: int, per_page: str | None, filters: dict[str, str | None]
    ) -> UIResponse:
        dash = self.dash
        assert dash.queue is not None
        if state not in queue_queries.STATES:
            state = "ready"
            filters = {**filters, "exception": None}
        per_page_n = self._per_page(per_page, render.JOBS_DEFAULT_PER_PAGE)
        queue = filters["queue"]
        narrowed = any(value for key, value in filters.items() if key != "queue")
        with dash.queue.engine.connect() as conn:
            # Read before the list, so the mark never covers a failure the page does not count.
            failed_upto = queue_queries.newest_failure(conn) if state == "failed" else None
            # The state sub-nav keeps counting within the queue, as it always has.
            counts = queue_queries.state_counts(conn, queue=queue)
            all_total = counts.get(state, 0)
            if queue is not None:
                all_total = queue_queries.count_jobs(conn, state)
            total = (
                queue_queries.count_jobs(conn, state, **filters)
                if narrowed
                else counts.get(state, 0)
            )
            page = _clamp_page(page, total, per_page_n)
            offset = (page - 1) * per_page_n
            jobs = queue_queries.filtered_jobs(
                conn, state, limit=per_page_n, offset=offset, **filters
            )
            # Each menu counts within the other filters, so a choice shows what it would leave.
            queue_menu = queue_queries.job_groups(
                conn,
                state,
                "queue",
                class_name=filters["class_name"],
                exception=filters["exception"],
                search=filters["search"],
            )
            class_menu = queue_queries.job_groups(
                conn,
                state,
                "class",
                queue=queue,
                exception=filters["exception"],
                search=filters["search"],
                limit=25,
            )
            error_menu = (
                queue_queries.failed_exceptions(
                    conn,
                    queue=filters["queue"],
                    class_name=filters["class_name"],
                    search=filters["search"],
                )
                if state == "failed"
                else None
            )
        return _html(
            render.jobs_page(
                dash.parts,
                state,
                jobs,
                page,
                per_page_n,
                counts,
                filters=filters,
                filtered_total=total,
                all_total=all_total,
                queue_menu=queue_menu,
                class_menu=class_menu,
                error_menu=error_menu,
                failed_upto=failed_upto,
                backend=render.backend_label(dash.queue.dialect.name),
                refresh=self._refresh_seconds(),
                request_path=self.request.full_path,
                theme=self._theme(),
                urls=self.urls,
            )
        )

    def _retry_skipped(self) -> UIResponse:
        return self.error(
            "Some jobs remain failed. Import their concurrency policies with "
            "firm-ui --import MODULE before retrying.",
            409,
        )

    def _bulk_jobs(self, action: str, fields: dict[str, list[str]]) -> UIResponse:
        """Retry or discard failed jobs from a list's bulk form: the ticked rows (``scope``
        ``selected``) or every job the list's filters match (``matching``). Every write goes
        through the queue's own one-job functions; the ids come from the queue's read queries,
        so only jobs that are failed right now are touched. ``matching`` leaves alone what failed
        after the form was drawn (its ``failed_upto`` mark)."""
        runtime = self.dash.queue
        assert runtime is not None
        if fields.get("state", [""])[0] != "failed":
            return self.error("Bulk actions apply to failed jobs only.", 400)
        skipped = False
        act = actions.retry if action == "retry" else actions.discard_failed
        scope = fields.get("scope", ["selected"])[0]
        if scope == "selected":
            selected = {
                job_id
                for raw in fields.get("job", [])
                if re.fullmatch(r"[0-9]+", raw) and (job_id := _parse_id(raw))
            }
            if selected:
                with runtime.engine.connect() as conn:
                    ids = queue_queries.job_ids(conn, "failed", among=selected, limit=len(selected))
                for job_id in ids:
                    if not act(runtime, job_id) and action == "retry":
                        skipped = True
        elif scope == "matching":
            filters = self._job_filters(fields, "failed")
            # Never let a lost filter widen "all matching" into every failed job.
            if not any(filters.values()):
                return self.error("Choose a filter before acting on all matching jobs.", 400)
            # Stop at the newest failure the form was drawn with: what failed since was not seen.
            raw = fields.get("failed_upto", [""])[0]
            upto = _parse_id(raw) if re.fullmatch(r"[0-9]+", raw) else None
            if upto is None:
                with runtime.engine.connect() as conn:
                    upto = queue_queries.newest_failure(conn)
            after = 0
            while True:
                with runtime.engine.connect() as conn:
                    ids = queue_queries.job_ids(
                        conn,
                        "failed",
                        queue=filters["queue"],
                        class_name=filters["class_name"],
                        exception=filters["exception"],
                        search=filters["search"],
                        after=after,
                        failed_upto=upto,
                    )
                if not ids:
                    break
                for job_id in ids:
                    if not act(runtime, job_id) and action == "retry":
                        skipped = True
                after = ids[-1]
        else:
            return self.error("Unknown bulk scope.", 400)
        if skipped:
            return self._retry_skipped()
        return _redirect(self._jobs_return(fields))

    def _job(self, job_id: int, queue: str | None) -> UIResponse:
        dash = self.dash
        assert dash.queue is not None
        with dash.queue.engine.connect() as conn:
            job = queue_queries.job_detail(conn, job_id)
        if job is None:
            return self._not_found()
        return _html(
            render.job_page(
                dash.parts,
                job,
                queue=queue,
                backend=render.backend_label(dash.queue.dialect.name),
                theme=self._theme(),
                request_path=self.request.full_path,
                urls=self.urls,
            )
        )

    def _cache(
        self,
        page: int,
        per_page: str | None,
        sort: str | None,
        direction: str | None,
        filters: dict[str, str],
    ) -> UIResponse:
        dash = self.dash
        assert dash.cache is not None
        per_page_n = self._per_page(per_page, render.CACHE_DEFAULT_PER_PAGE)
        # An unknown sort or direction falls back to the default rather than erroring.
        sort_key = sort if sort in cache_queries.CACHE_SORTS else render.CACHE_DEFAULT_SORT
        descending = direction != "asc"
        args = render.cache_query_args(filters, now_utc())
        view: dict[str, Any] = {"sort": sort_key, "descending": descending, **args["size"]}
        scan: dict[str, Any] | None = None
        with dash.cache.connect() as conn:
            stats = cache_queries.cache_stats(conn)
            if args["needs_scan"]:
                # Key and age filters have no index: search a bounded window of the largest
                # entries (without a size filter, the same window as the space bar) and let the
                # page say so.
                def run_scan(p: int) -> dict[str, Any]:
                    return cache_queries.cache_scan(
                        conn,
                        limit=per_page_n,
                        offset=(p - 1) * per_page_n,
                        window=render.CACHE_SPACE_SAMPLE,
                        **view,
                        **args["scan"],
                    )

                scan = run_scan(page)
                matched = scan["matches"]
                clamped = _clamp_page(page, matched, per_page_n)
                if clamped != page:
                    page, scan = clamped, run_scan(clamped)
                rows = scan["entries"]
            else:
                matched = (
                    cache_queries.cache_count(conn, **args["size"])
                    if args["size"]
                    else stats["entries"]
                )
                page = _clamp_page(page, matched, per_page_n)
                rows = cache_queries.cache_entries(
                    conn, limit=per_page_n, offset=(page - 1) * per_page_n, **view
                )
            body = render.cache_page(
                dash.parts,
                stats,
                _decode_rows(rows, "key"),
                largest=cache_queries.cache_entries(
                    conn, limit=render.CACHE_SPACE_SAMPLE, sort="size"
                ),
                oldest=cache_queries.cache_oldest_created_at(conn),
                sort=sort_key,
                descending=descending,
                filters=filters,
                matched=matched,
                scan=scan,
                backend=render.backend_label(dash.cache.dialect.name),
                page=page,
                per_page=per_page_n,
                refresh=self._refresh_seconds(),
                request_path=self.request.full_path,
                theme=self._theme(),
                urls=self.urls,
            )
        return _html(body)

    def _channels(
        self,
        top_page: int,
        top_per_page: str | None,
        page: int,
        per_page: str | None,
        channel: str | None,
        *,
        sent: str | None = None,
        since: str | None = None,
        until: str | None = None,
        q: str | None = None,
    ) -> UIResponse:
        dash = self.dash
        assert dash.channel is not None
        top_per_page_n = self._per_page(top_per_page, render.CHANNEL_TOP_DEFAULT_PER_PAGE)
        per_page_n = self._per_page(per_page, render.CHANNEL_MSG_DEFAULT_PER_PAGE)
        channel = channel or None
        name = channel.encode() if channel else None
        q = q or None
        # One instant for the whole page, in whole seconds: the hourly chart buckets by it and
        # its column links carry the same edges, so a column's count matches what it opens.
        now = now_utc().replace(microsecond=0)
        # An absolute range (a chart column) wins over a relative "Sent" window; a value that is
        # not a timestamp is ignored rather than failing the page.
        since_at, until_at = render.parse_epoch(since), render.parse_epoch(until)
        if since_at is not None or until_at is not None or sent not in render.CHANNEL_SENT_HOURS:
            sent = None
        window_start = render.sent_window_start(sent, now) if sent else since_at
        filters: dict[str, Any] = {"channel": name, "since": window_start, "until": until_at}
        retention = self.app.channel_trim_retention
        with dash.channel.connect() as conn:
            stats = channel_queries.channel_stats(conn)
            top_page = _clamp_page(top_page, stats["channels"], top_per_page_n)
            top_offset = (top_page - 1) * top_per_page_n
            search = None
            if q is not None:
                # Bounded: the newest CHANNEL_SEARCH_SCAN messages under the other filters. The
                # match count is only known after the scan, so the page is clamped on a re-run
                # only when it overshoots.
                needle = q.encode()
                offset = (page - 1) * per_page_n
                scan = render.CHANNEL_SEARCH_SCAN
                search = channel_queries.channel_search(
                    conn, needle, **filters, scan=scan, limit=per_page_n, offset=offset
                )
                filtered_total = search["matches"]
                clamped = _clamp_page(page, filtered_total, per_page_n)
                if clamped != page:
                    page = clamped
                    search = channel_queries.channel_search(
                        conn,
                        needle,
                        **filters,
                        scan=scan,
                        limit=per_page_n,
                        offset=(page - 1) * per_page_n,
                    )
                messages = search["messages"]
            elif name is not None or window_start is not None or until_at is not None:
                filtered_total = channel_queries.channel_filter_count(conn, **filters)
                page = _clamp_page(page, filtered_total, per_page_n)
                messages = channel_queries.channel_filter_messages(
                    conn, **filters, limit=per_page_n, offset=(page - 1) * per_page_n
                )
            else:
                filtered_total = None
                page = _clamp_page(page, stats["messages"], per_page_n)
                messages = channel_queries.channel_recent(
                    conn, limit=per_page_n, offset=(page - 1) * per_page_n
                )
            body = render.channel_page(
                dash.parts,
                stats,
                _channel_rows(
                    channel_queries.channel_top(conn, limit=top_per_page_n, offset=top_offset)
                ),
                _channel_rows(messages, "payload"),
                hourly=channel_queries.channel_hourly(conn, now, hours=render.CHANNEL_CHART_HOURS),
                last_message=channel_queries.channel_last_message_at(conn),
                channel=channel,
                channel_total=filtered_total,
                sent=sent,
                since=since_at,
                until=until_at,
                q=q,
                search=search,
                now=now,
                trim_after=render.duration_words(86400 if retention is None else retention),
                backend=render.backend_label(dash.channel.dialect.name),
                top_page=top_page,
                top_per_page=top_per_page_n,
                page=page,
                per_page=per_page_n,
                refresh=self._refresh_seconds(),
                request_path=self.request.full_path,
                theme=self._theme(),
                urls=self.urls,
            )
        return _html(body)

    def _audit(
        self,
        action: str | None,
        subject: str | None,
        actor: str | None,
        related_to: str | None,
        correlation_id: str | None,
        show_archived: str,
        sort: str | None,
        dir: str | None,
        page: int,
        per_page: str | None,
        period: str | None = None,
        *,
        source: AuditSource,
    ) -> UIResponse:
        sort = sort if sort in audit_queries.SORT_COLUMNS else render.AUDIT_DEFAULT_SORT
        dir = dir if dir in ("asc", "desc") else render.AUDIT_DEFAULT_DIR
        per_page_n = self._per_page(per_page, render.AUDIT_DEFAULT_PER_PAGE)
        # The "Type:id" strings the form submits are split here; firm-audit filters on the halves.
        # The raw strings stay in the filters dict below, so the form redisplays what was typed.
        # An empty field means "no filter", so it is normalized away before the query sees it.
        subject_type, subject_id = _split_ref(subject)
        actor_type, actor_id = _split_ref(actor)
        action_filter = action or None
        relation = None
        if related_to:
            kind, _, ident = related_to.partition(":")
            kind = unquote(kind)
            if not kind or not ident or max(len(kind), len(ident)) > 255:
                return self.error("Related object requires Type:id.", 400)
            relation = (kind, ident)
        correlation_filter = correlation_id or None
        if show_archived not in ("0", "1"):
            return self.error("Invalid archive filter.", 400)
        archive_filter = False if show_archived == "0" else None
        # One clock reading for the count, the page and the "Today" headings alike.
        now = now_utc()
        since, until = None, None
        if period:
            try:
                since, until = render.audit_period_range(period, now)
            except ValueError:
                return self.error("Invalid time filter.", 400)
        alerts = self._audit_alerts(own=source.key)
        with self._audit_source(source, listing=True) as (conn, queries):
            total = queries.audit_count(
                conn,
                since=since,
                until=until,
                archived=archive_filter,
                action=action_filter,
                subject_type=subject_type,
                subject_id=subject_id,
                actor_type=actor_type,
                actor_id=actor_id,
                related_to=relation,
                correlation_id=correlation_filter,
            )
            page = _clamp_page(page, total, per_page_n)
            offset = (page - 1) * per_page_n
            body = render.audit_page(
                self.dash.parts,
                queries.audit_stats(conn),
                queries.audit_search(
                    conn,
                    include_archive=True,
                    since=since,
                    until=until,
                    archived=archive_filter,
                    action=action_filter,
                    subject_type=subject_type,
                    subject_id=subject_id,
                    actor_type=actor_type,
                    actor_id=actor_id,
                    related_to=relation,
                    correlation_id=correlation_filter,
                    sort=sort,
                    dir=dir,
                    limit=per_page_n,
                    offset=offset,
                ),
                {
                    "period": period or "",
                    "action": action or "",
                    "subject": subject or "",
                    "actor": actor or "",
                    "related_to": related_to or "",
                    "correlation_id": correlation_id or "",
                    "show_archived": "0" if show_archived == "0" else "",
                },
                views=self._audit_views(source.key),
                alerts=alerts,
                base=source.base,
                source=render.s3_source(conn) if source.is_s3 else None,
                backend=self._audit_backend(source),
                integrity=self._integrity(conn, queries),
                row_ctx=queries.row_integrity_context(conn),
                actions=queries.audit_actions(conn, render.AUDIT_ACTION_MENU),
                now=now,
                total=total,
                page=page,
                per_page=per_page_n,
                sort=sort,
                dir=dir,
                refresh=self._refresh_seconds(),
                request_path=self.request.full_path,
                theme=self._theme(),
                urls=self.urls,
            )
        return _html(body)

    def _audit_views(self, active: str, *, overview: bool = False) -> list[dict[str, Any]] | None:
        dash = self.dash
        return render.audit_views(
            self.urls,
            dash.audit_sources(),
            archive=dash.audit_archive is not None,
            active=active,
            overview=overview,
        )

    def _audit_alerts(self, own: str | None = None) -> list[dict[str, Any]]:
        """Every log's integrity alarm, for above the picker; nothing when there is no picker. A
        log that cannot be read becomes an alarm itself instead of failing the open log's page."""
        sources = self.dash.audit_sources()
        if len(sources) + (self.dash.audit_archive is not None) < 2:
            return []
        states: list[tuple[AuditSource, audit_queries.IntegrityState | None]] = []
        for source in sources:
            try:
                with self._audit_source(source) as (conn, queries):
                    states.append((source, self._integrity(conn, queries)))
            except Exception:
                states.append((source, None))
        return render.audit_alerts(self.urls, states, own=own)

    @staticmethod
    def _audit_backend(source: AuditSource) -> str:
        """The title's storage tag; a named log shows its name before it."""
        word = render.audit_source_tag(source)
        return f"{source.label} · {word}" if source.key.startswith("log:") else word

    def _audit_overview(self, source: AuditSource) -> UIResponse:
        alerts = self._audit_alerts(own=source.key)
        with self._audit_source(source, listing=True) as (conn, queries):
            row_ctx = queries.row_integrity_context(conn)
            body = render.audit_overview_page(
                self.dash.parts,
                queries.audit_stats(conn),
                queries.audit_search(conn, limit=render.AUDIT_OVERVIEW_LATEST),
                daily=queries.audit_daily(conn, now_utc(), render.AUDIT_OVERVIEW_DAYS),
                actions=queries.audit_actions(conn, render.AUDIT_OVERVIEW_ACTIONS),
                seal_counts=queries.audit_seal_counts(conn, row_ctx),
                integrity=self._integrity(conn, queries),
                row_ctx=row_ctx,
                # On SQL this reads every confirmed archive member (hashing rows on PostgreSQL and
                # MySQL) on each view; always None on S3 (it would list every event object).
                archive_counts=queries.audit_archive_counts(conn),
                archive_url="/audit/archive" if self.dash.audit_archive is not None else None,
                views=self._audit_views(source.key, overview=True),
                alerts=alerts,
                base=source.base,
                source=render.s3_source(conn) if source.is_s3 else None,
                backend=self._audit_backend(source),
                refresh=self._refresh_seconds(),
                request_path=self.request.full_path,
                theme=self._theme(),
                urls=self.urls,
            )
        return _html(body)

    def _archive_view(self, params: dict[str, list[str]]) -> UIResponse:
        dash = self.dash
        assert dash.audit_archive is not None
        key = params.get("key", [""])[0]
        batches, batches_next = None, None
        continuation = params.get("continuation", [""])[0] or None
        trail = params.get("back", [])[-render.ARCHIVE_TRAIL :]
        page: int | None = 1
        try:
            if continuation is not None:
                raw = params.get("page", [""])[0]
                if raw and not (raw.isascii() and raw.isdigit()):
                    raise ValueError("invalid page number")
                page = max(int(raw), 2) if raw else None  # unknown on a bare continuation link
            if key:
                entries = dash.audit_archive.read(key)
            else:
                entries = []
                batches, batches_next = dash.audit_archive.batches(
                    limit=25, continuation=continuation
                )
        except FileNotFoundError:
            return self._not_found()
        except ValueError as exc:
            return _html(
                render.error_page(dash.parts, str(exc), theme=self._theme(), urls=self.urls), 400
            )
        return _html(
            render.archive_page(
                dash.parts,
                entries,
                key,
                dash.audit_archive,
                batches=batches,
                batches_next=batches_next,
                continuation=continuation,
                trail=trail,
                page=page,
                views=self._audit_views("archive"),
                alerts=self._audit_alerts(),
                theme=self._theme(),
                urls=self.urls,
            )
        )

    def _audit_detail(self, event_id: int, source: AuditSource) -> UIResponse:
        with self._audit_source(source) as (conn, queries):
            event = queries.audit_detail(conn, event_id, include_archive=True)
            row_ctx = queries.row_integrity_context(conn) if event is not None else None
        if event is None:
            return self._not_found()
        return _html(
            render.audit_detail_page(
                self.dash.parts,
                event,
                row_ctx=row_ctx,
                back=source.base,
                views=self._audit_views(source.key),
                alerts=self._audit_alerts(),
                theme=self._theme(),
                request_path=self.request.full_path,
                urls=self.urls,
            )
        )


_MAX_ID = 2**63 - 1  # BIGINT PKs; a longer digit run can't be a row id


def _parse_id(raw: str) -> int | None:
    """Parse a route id; None for values no BIGINT column can hold (-> 404, not a DBAPI
    error surfacing as a 500)."""
    if len(raw) > 40:  # int() itself refuses thousands of digits with a ValueError
        return None
    value = int(raw)
    return value if value <= _MAX_ID else None


def _clamp_page(page: int, total: int, per_page: int) -> int:
    """Clamp to the last real page, so the query offset always matches what the pager shows
    (the pager clamps for display; an unclamped offset rendered an empty table under a pager
    claiming rows exist)."""
    total_pages = max(1, (total + per_page - 1) // per_page)
    return min(max(page, 1), total_pages)


# The distributions whose versions the overview lists, in this order; one that is not installed
# is left out.
_FIRM_DISTRIBUTIONS = (
    "firm-ui",
    "firm-queue",
    "firm-cache",
    "firm-channel",
    "firm-audit",
    "firm-core",
)


def _firm_versions() -> list[tuple[str, str]]:
    found = []
    for name in _FIRM_DISTRIBUTIONS:
        try:
            found.append((name, metadata.version(name)))
        except metadata.PackageNotFoundError:
            continue
    return found


def _server_version(engine: Engine) -> str | None:
    """The database server's version as the dialect read it on connect (SQLite: the library's)."""
    info = getattr(engine.dialect, "server_version_info", None)
    if not info:
        return None
    return ".".join(str(part) for part in info if isinstance(part, int)) or None


def _database_host(engine: Engine) -> str:
    """Where an engine's database lives, for display: ``host:port``, or nothing for a file.
    Never the user name or password."""
    url = engine.url
    return f"{url.host}:{url.port}" if url.host and url.port else (url.host or "")


def _database_name(engine: Engine) -> str:
    """The database's name; for one without a host (a SQLite file), the file's name without its
    directory."""
    database = engine.url.database or ""
    if engine.url.host:
        return database
    return Path(database).name if database and database != ":memory:" else "in memory"


def _bucket_of(source: Any) -> str | None:
    """The bucket an S3 audit log or archive writes to, if it says."""
    storage = getattr(source, "storage", None)
    store = getattr(storage, "store", None) or getattr(source, "store", None)
    return getattr(store, "bucket", None)


def _sign_in_label(authenticator: Authenticator | None) -> str:
    if authenticator is None:
        return "None here"
    if isinstance(authenticator, BasicAuth):
        return "Basic auth"
    if isinstance(authenticator, ProxyHeaderAuth):
        return "Proxy header"
    return type(authenticator).__name__


def _to_int(value: str, default: int) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _split_ref(raw: str | None) -> tuple[str | None, str | None]:
    """Split the ``"Type:id"`` string the audit filter form submits (matching how subjects and
    actors are displayed and linked elsewhere) into the two halves firm-audit filters on. Either
    half may be empty and then filters nothing — ``"cron"`` (no colon) filters by type alone, so
    label-only refs (which have no id) stay filterable."""
    if not raw:
        return None, None
    kind, _, ident = raw.partition(":")
    return kind or None, ident or None


def _channel_rows(rows: list[dict], *fields: str) -> list[dict]:
    """Channel rows decoded for display, each with ``filter``: the name to filter messages by,
    or ``None`` when it is not UTF-8 text and so has no faithful form in a URL."""
    out = []
    for row in _decode_rows(rows, "channel", *fields):
        try:
            name: str | None = bytes(rows[len(out)]["channel"]).decode("utf-8")
        except UnicodeDecodeError:
            name = None
        out.append(row | {"filter": name})
    return out


def _decode_rows(rows: list[dict], *fields: str) -> list[dict]:
    """Decode the named binary columns of query rows for display. Cache keys and channel
    names/payloads are arbitrary bytes in the database and come back as ``bytes``; the dashboard
    is where they become text."""
    return [row | {f: render.decode_bytes(row[f]) for f in fields} for row in rows]
