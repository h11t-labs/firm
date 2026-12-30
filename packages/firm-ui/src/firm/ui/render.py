"""HTML rendering — Jinja2 templates (``templates/``) plus the data/formatting glue that feeds
them, no JS framework.

Actions are ordinary POST forms (so the UI works with JavaScript disabled); auto-refreshing pages
use a ``<meta refresh>`` (the failed jobs list a small script, so ticked rows survive). The stylesheet is a static file (``static/style.css``) and the few icons
are inline SVG, so the dashboard loads no external fonts, scripts, or stylesheets. Templates
autoescape by default; helpers whose output is trusted markup (icons, URLs built from
already-encoded pieces) are wrapped in ``Markup`` so they pass through unescaped.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlencode, urlsplit

from jinja2 import Environment, PackageLoader, select_autoescape
from jinjax import Catalog
from jinjax.jinjax import JinjaX
from markupsafe import Markup, escape

from firm._core.clock import now_utc
from firm.audit.queries import DEFAULT_SORT, IntegrityState, row_status
from firm.queue.queries import STATES, exception_line


@dataclass(frozen=True)
class Urls:
    """Where the dashboard's own links point — the one place that knows about the mount point.

    ``prefix`` is empty when the dashboard owns the root (``firm-ui serve``) and holds the mount
    path (``/firm``, no trailing slash) when it is mounted inside a host application; every link
    and form action is ``prefix`` + the route's path. ``static_url`` overrides the stylesheet link
    so a mounted deployment can serve it through the host's own static pipeline instead.
    """

    prefix: str = ""
    static_url: str | None = None

    def path(self, rest: str = "/") -> str:
        """The dashboard-absolute URL for a route path (which always starts with ``/``)."""
        return f"{self.prefix}{rest}"

    @property
    def static(self) -> str:
        return self.static_url or f"{self.prefix}/static/style.css"


ROOT_URLS = Urls()  # the dashboard at the root of its own origin — the stdlib server's case

_PART_NAV = {
    "s3": ("S3", "/s3"),
    "queue": ("Queue", "/queue"),
    "cache": ("Cache", "/cache"),
    "channel": ("Channels", "/channels"),
    "audit": ("Audit", "/audit/overview"),
}

# Inline SVG icons (stroke = currentColor, so they inherit the surrounding text colour).
_ICONS = {
    "pause": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="6" y="5" width="4" height="14" rx="1"/><rect x="14" y="5" width="4" height="14" rx="1"/></svg>',
    "play": '<svg viewBox="0 0 24 24" fill="currentColor"><path d="M8 5v14l11-7z"/></svg>',
    "retry": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 12a9 9 0 1 1-2.6-6.3"/><path d="M21 3v6h-6"/></svg>',
    "trash": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4 7h16M10 11v6M14 11v6M5 7l1 12a2 2 0 0 0 2 2h8a2 2 0 0 0 2-2l1-12M9 7V4a1 1 0 0 1 1-1h4a1 1 0 0 1 1 1v3"/></svg>',
    "scissors": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="6" cy="6" r="3"/><circle cx="6" cy="18" r="3"/><line x1="8.5" y1="8.5" x2="20" y2="20"/><line x1="8.5" y1="15.5" x2="20" y2="4"/></svg>',
    "rock": '<svg viewBox="0 0 24 24" fill="currentColor"><path d="M3 17l3-8 6-4 6 3 3 8-3 3H7z"/></svg>',
    "left": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="m15 6-6 6 6 6"/></svg>',
    "right": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="m9 6 6 6-6 6"/></svg>',
    "back": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M19 12H5M12 19l-7-7 7-7"/></svg>',
    "x": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M18 6 6 18M6 6l12 12"/></svg>',
    "empty": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M3 14h4l2 3h6l2-3h4"/><path d="M5 14V6a2 2 0 0 1 2-2h10a2 2 0 0 1 2 2v8"/></svg>',
    "chevron": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="m6 9 6 6 6-6"/></svg>',
    "check": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M20 6 9 17l-5-5"/></svg>',
    "filter": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4 5h16l-6 7.5V19l-4 2v-8.5L4 5z"/></svg>',
    "sun": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/></svg>',
    "moon": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8z"/></svg>',
    "monitor": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="4" width="18" height="12" rx="2"/><path d="M8 20h8M12 16v4"/></svg>',
    # Storage marks for the audit source strip (S3 history / archive), tinted like the shields.
    "cloud": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M17.5 19H9a7 7 0 1 1 6.71-9h1.79a4.5 4.5 0 1 1 0 9Z"/></svg>',
    "archive": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="2" y="3" width="20" height="5" rx="1"/><path d="M4 8v11a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8M10 12h4"/></svg>',
    # Shield state marks for the tamper-evidence panel (stroke = currentColor, tinted per state
    # by the .integrity-icon medallion). A crisp icon beats the emoji glyphs that render
    # inconsistently across platforms; the verdict word travels alongside, so meaning never
    # rides on the icon (or colour) alone.
    "shield-check": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3 4 6v5c0 4.4 3.1 7.9 8 9 4.9-1.1 8-4.6 8-9V6l-8-3z"/><path d="m8.8 11.3 2.2 2.2 4.2-4.5"/></svg>',
    "shield-alert": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3 4 6v5c0 4.4 3.1 7.9 8 9 4.9-1.1 8-4.6 8-9V6l-8-3z"/><path d="M12 7.7v3.6"/><path d="M12 14.4h.01"/></svg>',
    "shield-x": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3 4 6v5c0 4.4 3.1 7.9 8 9 4.9-1.1 8-4.6 8-9V6l-8-3z"/><path d="m10 9.4 4 4.4M14 9.4l-4 4.4"/></svg>',
    "shield": '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3 4 6v5c0 4.4 3.1 7.9 8 9 4.9-1.1 8-4.6 8-9V6l-8-3z"/></svg>',
}

# The auto-refresh interval choices, in display order; 0 means off. Shared by the header control
# (render.py) and the cookie-value allowlist the server checks against (server.py).
REFRESH_OPTIONS = [(0, "off"), (5, "5s"), (10, "10s"), (30, "30s"), (60, "1m"), (300, "5m")]

# The colour-theme choices (value, label, icon), in display order. ``system`` follows the OS via
# ``prefers-color-scheme``; ``light``/``dark`` force it. Shared by the header control (render.py)
# and the cookie-value allowlist the server checks against (server.py).
THEME_OPTIONS = [
    ("system", "System", "monitor"),
    ("light", "Light", "sun"),
    ("dark", "Dark", "moon"),
]

# A tiny self-contained firm favicon (data URI) so the page makes no external request — the same
# rock mark used in the header brand.
_FAVICON = "data:image/svg+xml," + quote(
    "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'>"
    "<text x='50' y='72' font-size='72' text-anchor='middle'>\U0001faa8</text>"
    "</svg>"
)


def _confirm(message: str) -> str:
    """An ``onsubmit`` guard for destructive POSTs: it prompts when JavaScript is enabled and
    submits unchanged when it is not, so the no-JS path is unaffected. ``message`` must contain no
    apostrophes or double quotes (it sits inside a single-quoted JS string in an HTML attribute)."""
    return f" onsubmit=\"return confirm('{message}')\""


def _confirm_click(message: str) -> str:
    """Like :func:`_confirm`, for one submit button of a form whose other buttons need no prompt
    (the bulk form on a job list carries retry and discard). Same rule for ``message``."""
    return f" onclick=\"return confirm('{message}')\""


def _num(value: Any) -> str:
    # Plain (unescaped) text -- Jinja autoescapes it at the `{{ }}` call site.
    return f"{value:,}" if isinstance(value, int) else str(value)


def _dt(value: datetime | None) -> str:
    return "—" if value is None else value.strftime("%Y-%m-%d %H:%M:%S")


def _humanize(secs: float) -> str:
    secs = int(secs)
    if secs < 60:
        return f"{secs}s"
    if secs < 3600:
        return f"{secs // 60}m"
    if secs < 86400:
        return f"{secs // 3600}h"
    return f"{secs // 86400}d"


def _reltime(value: datetime | None) -> str:
    """A compact relative time like ``3s ago`` / ``in 5m`` (scheduled jobs sit in the future)."""
    if value is None:
        return "—"
    delta = (now_utc() - value).total_seconds()
    if -1 < delta < 5:
        return "just now"
    return f"in {_humanize(-delta)}" if delta < 0 else f"{_humanize(delta)} ago"


_CRON_WEEKDAYS = ("Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday")

_CRON_NICKNAMES = {
    "@yearly": "Yearly on January 1 at 00:00",
    "@annually": "Yearly on January 1 at 00:00",
    "@monthly": "Monthly on day 1 at 00:00",
    "@weekly": "Weekly on Sunday at 00:00",
    "@daily": "Daily at 00:00",
    "@midnight": "Daily at 00:00",
    "@hourly": "Every hour",
}


def _cron_step(field: str) -> int | None:
    if not field.startswith("*/"):
        return None
    n = field[2:]
    return int(n) if n.isdigit() and int(n) > 0 else None


def _describe_cron(expr: str) -> str | None:
    """Best-effort English description of a standard 5-field cron expression.

    Covers the common shapes only (every-N minutes/hours, daily/weekly/monthly at a fixed
    time); anything else -- ranges, lists, step values on day/month -- returns ``None`` so the
    caller falls back to the raw expression instead of risking a wrong description.
    """
    expr = expr.strip()
    if expr in _CRON_NICKNAMES:
        return _CRON_NICKNAMES[expr]

    parts = expr.split()
    if len(parts) != 5:
        return None
    minute, hour, day, month, weekday = parts
    if month != "*":
        return None

    minute_step = _cron_step(minute)
    if minute_step and hour == day == weekday == "*":
        return "Every minute" if minute_step == 1 else f"Every {minute_step} minutes"
    if not minute.isdigit():
        return None
    m = int(minute)

    hour_step = _cron_step(hour)
    if hour_step and day == weekday == "*":
        suffix = f", at minute {m}" if m else ""
        return f"Every hour{suffix}" if hour_step == 1 else f"Every {hour_step} hours{suffix}"
    if hour == "*":
        return f"Every hour, at minute {m}" if m else "Every hour"
    if not hour.isdigit():
        return None
    time = f"{int(hour):02d}:{m:02d}"

    if day == "*" and weekday == "*":
        return f"Daily at {time}"
    if day == "*" and weekday.isdigit() and 0 <= int(weekday) <= 7:
        return f"Weekly on {_CRON_WEEKDAYS[int(weekday) % 7]} at {time}"
    if weekday == "*" and day.isdigit():
        return f"Monthly on day {int(day)} at {time}"
    return None


def _bytes(n: int | float) -> str:
    size = float(n)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if size < 1024 or unit == "GiB":
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} GiB"


def decode_bytes(raw: Any) -> str:
    """Render a binary column (a cache key, a channel name or payload) as text. Those columns are
    arbitrary bytes and the query layer hands them over as ``bytes``, so anything that isn't UTF-8
    falls back to a ``repr`` rather than raising mid-page."""
    try:
        return bytes(raw).decode("utf-8")
    except (UnicodeDecodeError, TypeError):
        return repr(bytes(raw))


def _json_preview(value: dict[str, Any] | None) -> str:
    if not value:
        return ""
    return json.dumps(value, default=str, ensure_ascii=False, separators=(",", ":"))


def _json_pretty(value: dict[str, Any] | None) -> str:
    if not value:
        return ""
    return json.dumps(value, default=str, ensure_ascii=False, indent=2)


def _jobs_href(urls: Urls, state: str, queue: str | None = None) -> str:
    q = f"&queue={quote(queue, safe='')}" if queue else ""
    return urls.path(f"/jobs?state={state}{q}")


JOBS_DEFAULT_PER_PAGE = 50


# A job list's filters: the keyword each query function takes, and its URL parameter. ``queue``
# keeps the parameter the dashboard has always linked with.
JOB_FILTERS = (("queue", "queue"), ("class_name", "class"), ("exception", "error"), ("search", "q"))


def _jobs_list_href(
    urls: Urls,
    state: str,
    queue: str | None,
    *,
    page: int = 1,
    per_page: int = JOBS_DEFAULT_PER_PAGE,
    filters: dict[str, str | None] | None = None,
) -> str:
    """Like :func:`_jobs_href`, but also carries this list's own page/page-size and filters — kept
    separate since switching state or queue is meant to land back on page 1 at the default size.
    ``filters`` (keyed as in :data:`JOB_FILTERS`) wins over ``queue`` when both are given."""
    params = {"state": state}
    values = {"queue": queue, **(filters or {})}
    for key, param in JOB_FILTERS:
        if value := values.get(key):
            params[param] = value
    if page > 1:
        params["page"] = str(page)
    if per_page != JOBS_DEFAULT_PER_PAGE:
        params["per_page"] = str(per_page)
    return urls.path(f"/jobs?{urlencode(params, quote_via=quote)}")


# Shared "how many rows" choices for every paginated table (jobs list, audit list).
TABLE_PER_PAGE_OPTIONS = (10, 25, 50, 100)


def _markup_fn(fn: Any) -> Any:
    """Wrap a URL-builder so Jinja treats its return value as trusted markup -- these already
    percent-encode their own params (via ``quote``/``urlencode``), and historically were never
    HTML-escaped either (the ``&`` between query params has always been rendered raw)."""

    def wrapped(*args: Any, **kwargs: Any) -> Markup:
        return Markup(fn(*args, **kwargs))

    return wrapped


_ENV = Environment(
    loader=PackageLoader("firm.ui", "templates"),
    autoescape=select_autoescape(["html"]),
    trim_blocks=True,
    lstrip_blocks=True,
)
_ENV.filters.update(
    num=_num,
    dt=_dt,
    humanize=_humanize,
    reltime=_reltime,
    filesize=_bytes,
    json_preview=_json_preview,
    json_pretty=_json_pretty,
    urlquote=lambda s: quote(s, safe=""),
)
_GLOBALS: dict[str, Any] = {
    "icons": {name: Markup(svg) for name, svg in _ICONS.items()},
    "favicon": _FAVICON,
    "confirm": lambda message: Markup(_confirm(message)),
    "confirm_click": lambda message: Markup(_confirm_click(message)),
}
_ENV.globals.update(_GLOBALS)

# The presentation layer is a set of real components under ``templates/components/*.jinja``
# (``<Tag/>``, ``<Pagination/>``, ...), rendered by JinjaX. The catalog copies this module's
# Jinja globals/filters at construction, so components can use ``num``, ``dt``,
# ``icons`` etc.; adding the ``JinjaX`` extension to ``_ENV`` lets the page templates invoke
# components with the ``<Component/>`` tag syntax. Components decide *markup only* -- every value
# and URL they render is computed here in Python and passed in (see the helpers below).
_CATALOG = Catalog(jinja_env=_ENV)
_CATALOG.jinja_env.autoescape = True  # components are .jinja, so escape-by-filename wouldn't fire
_CATALOG.jinja_env.trim_blocks = True
_CATALOG.jinja_env.lstrip_blocks = True
_CATALOG.add_folder(str(Path(__file__).resolve().parent / "templates" / "components"))
_ENV.add_extension(JinjaX)


# -- component data builders -------------------------------------------------------------------
# These turn raw values into the plain dicts/lists the components render. Keeping the branching
# and arithmetic here (instead of inside the templates) is what makes the components "dumb".


def _bar_pct(value: float, max_value: float) -> int:
    """A bar width as an integer 0-100 percent of ``max_value`` (clamped, like the old macro)."""
    return max(0, min(100, int(100 * value / max_value)))


def _latency_tag(secs: float) -> dict[str, str]:
    cls = "ok" if secs < 10 else ("warn" if secs < 60 else "danger")
    text = f"{secs:.1f}s" if secs < 10 else _humanize(secs)
    return {"cls": cls, "text": text}


def _pagination(page: int, per_page: int, total: int, href_for: Any) -> dict[str, Any]:
    """The whole pager as data: the shown range, the clamped current page, and the
    first/prev/next/last URLs (``None`` where that link should not appear)."""
    total_pages = max(1, (total + per_page - 1) // per_page)
    page = min(max(page, 1), total_pages)
    return {
        "start": 0 if total == 0 else (page - 1) * per_page + 1,
        "end": min(page * per_page, total),
        "total": total,
        "page": page,
        "total_pages": total_pages,
        "pages": [
            None if n is None else {"n": n, "url": Markup(href_for(n)), "active": n == page}
            for n in _page_window(page, total_pages)
        ],
        "first": Markup(href_for(1)) if page > 2 else None,
        "prev": Markup(href_for(page - 1)) if page > 1 else None,
        "next": Markup(href_for(page + 1)) if page < total_pages else None,
        "last": Markup(href_for(total_pages)) if page < total_pages - 1 else None,
    }


def _page_window(page: int, total_pages: int) -> list[int | None]:
    """The page numbers a pager shows: the first, the last and the current page with one
    neighbour either side; ``None`` marks a gap. Seven or fewer pages are listed in full."""
    if total_pages <= 7:
        return list(range(1, total_pages + 1))
    shown = sorted(
        {1, total_pages, *(n for n in (page - 1, page, page + 1) if 1 <= n <= total_pages)}
    )
    window: list[int | None] = []
    for prev, n in zip([0, *shown], shown, strict=False):
        if n - prev > 1:
            window.append(None)
        window.append(n)
    return window


# Earlier archive pages Prev can step back through. Each continuation token adds ~220 bytes to
# the URL, so ten keep it well inside common request-line limits; First always works.
ARCHIVE_TRAIL = 10
# Marks the first page in that trail: never a token (those are URL-safe base64), and not blank,
# which query parsing would drop.
_FIRST_PAGE = "~"


def _archive_pager(
    urls: Urls,
    page: int | None,
    continuation: str | None,
    trail: list[str],
    next_token: str | None,
) -> dict[str, Any]:
    """The archive batch list's pager as data. An archive lists forward only, so there is no
    total: Next follows the archive's continuation, and Prev steps back through the tokens of
    the last ``ARCHIVE_TRAIL`` pages, carried in the URL."""
    base = urls.path("/audit/archive")
    trail = trail[-ARCHIVE_TRAIL:]

    def href(token: str, back: list[str], number: int | None) -> Markup:
        if token == _FIRST_PAGE:
            return Markup(base)
        query: dict[str, Any] = {"continuation": token, "back": back}
        if number is not None:
            query["page"] = number
        return Markup(base + "?" + urlencode(query, doseq=True))

    def step(delta: int) -> int | None:
        return None if page is None else page + delta

    return {
        "page": page,
        # Beyond the first page, unless Prev already leads there.
        "first": Markup(base) if continuation and trail[-1:] != [_FIRST_PAGE] else None,
        "prev": href(trail[-1], trail[:-1], step(-1)) if trail else None,
        "next": href(next_token, [*trail, continuation or _FIRST_PAGE][-ARCHIVE_TRAIL:], step(1))
        if next_token
        else None,
    }


def _pagesize_options(current: int, href_for: Any) -> list[dict[str, Any]]:
    return [
        {"n": n, "url": Markup(href_for(n)), "active": n == current} for n in TABLE_PER_PAGE_OPTIONS
    ]


# The queue sub-nav's first entry: the overview, ahead of the per-state job lists.
OVERVIEW = "overview"
# The dashboard overview's "active part", so its header tab lights up.
HOME = "home"

# Display names for the storage backend a page reads, keyed by the dialect seam's ``name``.
_BACKEND_LABELS = {"sqlite": "SQLite", "postgresql": "PostgreSQL", "mysql": "MySQL"}


def backend_label(name: str | None) -> str | None:
    """The storage tag shown beside a page title (``None`` hides it)."""
    return _BACKEND_LABELS.get(name, name) if name else None


def _error_view(error: str | None) -> dict[str, str] | None:
    """A failed job's recorded traceback reduced to what a list row can show: the exception's
    name and message (:func:`firm.queue.queries.exception_line`). When no line looks like one (free text, an unconventional class name) the last line is shown whole as the
    message, with no name — never a stray word dressed up as an exception."""
    lines = [line.rstrip() for line in (error or "").splitlines() if line.strip()]
    if not lines:
        return None
    if (found := exception_line(error)) is not None:
        return {"name": found["name"], "message": found["message"], "title": found["line"]}
    last = lines[-1].strip()
    return {"name": "", "message": last, "title": last}


def home_page(
    parts: list[str],
    *,
    queue: dict[str, Any] | None = None,
    cache: dict[str, Any] | None = None,
    channel: dict[str, Any] | None = None,
    audit: list[dict[str, Any]] | None = None,
    archive: bool = False,
    s3: dict[str, dict[str, Any]] | None = None,
    unreadable: list[str] | None = None,
    system: dict[str, Any] | None = None,
    refresh: int = 10,
    request_path: str = "/",
    theme: str = "system",
    urls: Urls = ROOT_URLS,
) -> str:
    """The dashboard overview: what needs attention across every part that is on, then one block
    per part with its headline figures in that part's own form.

    ``queue`` holds ``counts``, ``queue_rows``, ``processes`` and ``backend``; ``cache`` is
    ``cache_stats`` plus ``largest`` (the biggest entries, for the space bar), ``oldest`` and
    ``backend``; ``channel`` is ``channel_stats`` plus ``last_at``, ``hourly`` and ``backend``;
    ``audit`` has one entry per log with its ``label``, ``tag``, ``base``, ``stats``
    (``audit_stats``) and ``integrity`` state, the last two ``None`` for a log that could not be
    read. An audit log lands under *Needs attention* when its verdict is anything but calm, the
    same rule as its banner on the audit pages. ``unreadable`` names the other parts whose
    database could not be read; they get an attention line and no block. ``system`` is the *System* section's facts (see
    ``DashboardApp``); without it the section is left out."""
    attention: list[dict[str, Any]] = []
    blocks: list[dict[str, Any]] = []
    for part in unreadable or []:
        attention.append(
            {
                "tone": "danger",
                "part": part.capitalize(),
                "title": f"{part.capitalize()} could not be read",
                "detail": "details are in the server log",
                "action": f"Open {part}",
                "href": Markup(urls.path(f"/{part}")),
            }
        )
    if queue is not None:
        counts = queue["counts"]
        for item in _attention(urls, counts, queue["queue_rows"], queue["processes"]):
            if str(item.get("href", "")).startswith("#"):  # an anchor on the queue page
                item["href"] = Markup(urls.path("/queue") + item["href"])
            attention.append(item | {"part": "Queue"})
        failed = counts.get("failed", 0)
        stale = sum(1 for p in queue["processes"] if not p["alive"])
        paused = sum(1 for q in queue["queue_rows"] if q["paused"])
        open_total = sum(counts.get(state, 0) for state in STATES if state != "finished")
        processes = len(queue["processes"])
        blocks.append(
            {
                "kind": "queue",
                "name": "Queue",
                "tag": queue.get("backend"),
                "href": Markup(urls.path("/queue")),
                "open": "Open queue",
                "bar": [
                    {"cls": state, "n": counts.get(state, 0)}
                    for state in STATES
                    if state != "finished" and counts.get(state, 0)
                ],
                "stats": [
                    _stat("open jobs", open_total),
                    _stat("failed", failed, href=_jobs_href(urls, "failed"), alarm=bool(failed)),
                    _stat(
                        "queues",
                        len(queue["queue_rows"]),
                        sub=f"{_num(paused)} paused" if paused else "",
                        warn=bool(paused),
                    ),
                    _stat(
                        "processes",
                        processes,
                        sub=f"{_num(stale)} stale" if stale else "",
                        warn=bool(stale),
                        href=urls.path("/queue") + "#processes",
                    ),
                ],
            }
        )
    if cache is not None:
        entries = cache["entries"]
        blocks.append(
            {
                "kind": "cache",
                "name": "Cache",
                "tag": cache.get("backend"),
                "href": Markup(urls.path("/cache")),
                "open": "Open cache",
                "bar": [
                    {"cls": seg["cls"], "n": seg["bytes"], "label": seg["label"]}
                    for seg in _cache_space(cache.get("largest") or [])
                ],
                "stats": [
                    _stat("entries", entries),
                    _stat("size, about", None, text=_bytes(cache["estimated_size"])),
                    _stat(
                        "oldest entry",
                        None,
                        text=_reltime(cache["oldest"]) if cache.get("oldest") else "—",
                    ),
                ],
            }
        )
    if channel is not None:
        hourly = channel.get("hourly") or []
        blocks.append(
            {
                "kind": "channel",
                "name": "Channels",
                "tag": channel.get("backend"),
                "href": Markup(urls.path("/channels")),
                "open": "Open channels",
                "hours": _hour_columns(hourly) if hourly else None,
                "hours_span": len(hourly),
                "stats": [
                    _stat("channels", channel["channels"]),
                    _stat("messages kept", channel["messages"]),
                    _stat(f"last {len(hourly)}h", sum(hourly)) if hourly else None,
                    _stat(
                        "last message",
                        None,
                        text=_reltime(channel["last_at"]) if channel.get("last_at") else "—",
                    ),
                ],
            }
        )
    logs = audit or []
    rows = []
    for log in logs:
        state = log["integrity"]
        name = log["label"] if len(logs) > 1 else "Audit log"
        label = log["label"] if len(logs) > 1 else None
        alarm = _integrity_alarm(urls, state, label, log["base"])
        if alarm is not None:
            attention.append({"part": "Audit", **alarm})
        tone = state.tone if state is not None else "warn"
        events = log["stats"]["events"] if log["stats"] is not None else None
        rows.append(
            {
                "name": name,
                "tag": log["tag"],
                "href": Markup(urls.path(log["base"] + "/overview")),
                "tone": {"danger": "danger", "warn": "warn", "ok": "ok"}.get(tone, ""),
                "word": _INTEGRITY_WORD[state.state] if state is not None else "Not readable",
                "alarm": tone == "danger",
                "events": f"{_num(events)} {'event' if events == 1 else 'events'}"
                if events is not None
                else "—",
            }
        )
    if logs or archive:
        note = f"{_num(len(logs))} {'log' if len(logs) == 1 else 'logs'}"
        if archive:
            note += " + archive" if logs else "archive only"
        blocks.append(
            {
                "kind": "audit",
                "name": "Audit",
                "tag": None,
                "note": note if (len(logs) > 1 or archive) else "",
                "href": Markup(
                    urls.path(logs[0]["base"] + "/overview" if logs else "/audit/archive")
                ),
                "open": "Open audit",
                "logs": rows,
                "archive": Markup(urls.path("/audit/archive")) if archive else None,
            }
        )
    if s3:
        for kind, state in s3.items():
            alarms = []
            if state.get("unknown"):
                alarms.append(("danger", "Queue status unknown"))
            if snapshot := state.get("queue"):
                failed = snapshot["failed"]
                if failed:
                    alarms.append(
                        (
                            "danger",
                            f"{failed} failed job{'s' if failed != 1 else ''} on latest page",
                        )
                    )
                if snapshot["paused"]:
                    alarms.append(("warn", "Queue paused"))
            if rejected := state["publishers"]["rejected"]:
                alarms.append(("warn", f"Local publisher rejections: {rejected}"))
            for tone, title in alarms:
                attention.append(
                    {
                        "tone": tone,
                        "part": f"S3 {kind.title()}",
                        "title": title,
                        "action": "Open " + kind,
                        "href": urls.path("/s3/" + kind),
                    }
                )
        blocks.append(
            {
                "kind": "s3",
                "name": "Storage",
                "tag": "S3",
                "note": "Alpha",
                "href": urls.path("/s3"),
                "open": "Open S3",
                "sources": [
                    {"label": kind.title(), "href": urls.path("/s3/" + kind), **state}
                    for kind, state in s3.items()
                ],
            }
        )
    attention.sort(key=_alarm_order)
    for block in blocks:
        block["stats"] = [st for st in block.get("stats", []) if st is not None]
    return _render(
        "home.html",
        title="Overview",
        part_count=len(parts),
        parts=parts,
        active_part=HOME,
        refresh=refresh,
        request_path=request_path,
        theme=theme,
        urls=urls,
        attention=attention,
        has_s3=bool(s3),
        blocks=blocks,
        backends=_home_backends(blocks, logs, archive),
        system=_system_view(system) if system is not None else None,
    )


def _stat(
    label: str,
    value: int | None,
    *,
    text: str = "",
    sub: str = "",
    href: str | None = None,
    alarm: bool = False,
    warn: bool = False,
) -> dict[str, Any]:
    """One figure in an overview block: its label, the number (or ``text`` in its place), a
    smaller note after it, an optional link and whether it is an alarm or a warning."""
    return {
        "label": label,
        "value": _num(value) if value is not None else text,
        "sub": sub,
        "href": Markup(href) if href else None,
        "alarm": alarm,
        "warn": warn,
    }


def _home_backends(blocks: list[dict[str, Any]], logs: list[dict[str, Any]], archive: bool) -> str:
    """Where the parts keep their data, for the overview's lede: ``PostgreSQL and S3``."""
    names: list[str] = []
    for tag in [b.get("tag") for b in blocks] + [log["tag"] for log in logs]:
        if tag and tag not in names:
            names.append(tag)
    if archive and "S3" not in names:
        names.append("S3")
    if len(names) <= 1:
        return "".join(names)
    return ", ".join(names[:-1]) + " and " + names[-1]


def _system_view(system: dict[str, Any]) -> dict[str, Any]:
    """The *System* section's four cells (versions, storage, schemas, sign-in), each a label, one
    large value and a line or two under it, plus the uptime note in its heading."""
    versions = dict(system.get("versions") or [])
    packages = [
        f"{name.removeprefix('firm-')} {version}"
        for name, version in versions.items()
        if name != "firm-ui"
    ]
    dbs = system.get("databases") or []
    kinds = {
        " ".join(p for p in (db["kind"] or "Database", db["version"] or "") if p) for db in dbs
    }
    # One line for the databases (their hosts, or SQLite files), one per S3 bucket.
    storage_lines = []
    if dbs:
        places = list(dict.fromkeys(db["host"] or db["name"] for db in dbs))
        shown = ", ".join(places[:2]) + (f" +{len(places) - 2}" if len(places) > 2 else "")
        count = f" · {len(dbs)} databases" if len(dbs) > 1 else ""
        storage_lines.append({"lead": "", "mono": shown, "tail": count})
    for b in system.get("buckets") or []:
        storage_lines.append(
            {"lead": "S3 ", "mono": b["bucket"], "tail": " · " + ", ".join(b["parts"])}
        )
    if len(kinds) == 1:
        storage_value = kinds.pop()
    elif dbs:
        storage_value = f"{len(dbs)} databases"
    else:
        storage_value = "S3"

    schemas = system.get("schemas") or []
    behind = [s for s in schemas if s["state"] == "behind"]
    unknown = [s for s in schemas if s["state"] == "unknown"]
    unstamped = [s for s in schemas if s["state"] == "unstamped"]
    unreadable = [s for s in schemas if s["state"] == "unreadable"]
    current = [s for s in schemas if s["state"] == "current"]
    schema_lines: list[str] = []
    commands: list[str] = []
    for s in (behind + unknown)[:2]:
        schema_lines.append(f"{s['part']} at {s['stamped']}, head is {s['head']}")
    if unreadable:
        schema_lines.append(f"{', '.join(s['part'] for s in unreadable)}: could not be read")
    if unstamped:
        names = ", ".join(s["part"] for s in unstamped)
        schema_lines.append(f"{names}: no version stamp")
    if current and len(current) < len(schemas):
        schema_lines.append(f"the other {len(current)} at head")
    if behind:
        schema = {"value": f"{len(behind)} behind", "tone": "warn"}
        # Each module migrates on its own, so name the command per module, not per part.
        commands = [
            f"alembic -c alembic.{module}.ini upgrade head"
            for module in dict.fromkeys(s["module"] for s in behind)
        ]
    elif unknown:
        schema = {"value": f"{len(unknown)} newer", "tone": "warn"}
        schema_lines.append("migrated by a newer release than this one")
    elif unreadable:
        schema = {"value": f"{len(unreadable)} not readable", "tone": "warn"}
    elif unstamped:
        value = f"{len(unstamped)} not stamped" if current else "Not stamped"
        schema = {"value": value, "tone": ""}
    else:
        schema = {"value": "All at head" if schemas else "—", "tone": ""}
        if schemas and not schema_lines:
            schema_lines.append(", ".join(s["part"] for s in schemas))

    # The key only says what this process has: the writers and the verifier hold their own.
    key = system.get("audit_key")
    key_line = None
    if key is not None:
        key_line = {
            "tone": "ok" if key else "",
            "text": "FIRM_AUDIT_KEY set here" if key else "FIRM_AUDIT_KEY not set here",
        }
    started = system["started_at"]
    return {
        "note": f"up {_humanize((now_utc() - started).total_seconds())} · started "
        f"{started.strftime('%d %b %H:%M')} UTC",
        "ui": versions.get("firm-ui", "—"),
        "runtime": f"Python {system['python']} · SQLAlchemy {system['sqlalchemy']}",
        "packages": packages,
        "storage": storage_value,
        "storage_lines": storage_lines,
        "schema": schema,
        "schema_lines": schema_lines,
        "schema_commands": commands,
        "sign_in": system["sign_in"],
        "key": key_line,
        "address": system.get("address") or "",
    }


def _alarm_order(item: dict[str, Any]) -> int:
    """Proven tampering leads, then the other alarms, then warnings; otherwise as given."""
    return 0 if item.get("first") else {"danger": 1, "warn": 2}.get(item["tone"], 3)


def _integrity_alarm(
    urls: Urls, state: IntegrityState | None, label: str | None, base: str
) -> dict[str, Any] | None:
    """One attention line for an audit log whose verdict asks for action (whatever its own page
    shows as a banner), or that could not be read (``state`` is ``None``); ``None`` when calm."""
    detail = ""
    if state is None:
        word = "could not be read"
    elif state.tone not in ("danger", "warn"):
        return None
    else:
        view = _integrity_view(urls, state, base)
        assert view is not None
        word = view["word"].lower()
        detail = view["headline"] or view["detail"]
        # "1 cause" says nothing here: name the first one instead.
        if state.tone == "warn" and view["findings"]:
            first, *rest = view["findings"]
            detail = " ".join(part for part in (first["ref"], first["why"]) if part)
            if rest:
                detail += f" (+{len(rest)} more)"
    return {
        "tone": "danger" if state is not None and state.tone == "danger" else "warn",
        "first": state is not None and state.state == "tampered",
        "title": f"{label}: integrity {word}" if label else f"Integrity {word}",
        "detail": detail,
        "action": "Open log",
        "href": Markup(urls.path(base + "/overview")),
    }


def _attention(
    urls: Urls,
    counts: dict[str, int],
    queue_rows: list[dict[str, Any]],
    processes: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """What asks for action on the overview, most urgent first: failed jobs, paused queues,
    processes that stopped reporting. Each item carries the action that deals with it."""
    items: list[dict[str, Any]] = []
    if failed := counts.get("failed", 0):
        items.append(
            {
                "tone": "danger",
                "title": f"{_num(failed)} failed {'job' if failed == 1 else 'jobs'}",
                "detail": "",
                "action": "Review failed",
                "href": Markup(_jobs_href(urls, "failed")),
            }
        )
    for q in queue_rows:
        if q["paused"]:
            waiting = (
                f"{_num(q['size'])} {'job' if q['size'] == 1 else 'jobs'} waiting, "
                f"oldest for {_humanize(q['latency'])}"
                if q["size"]
                else "no jobs waiting"
            )
            items.append(
                {
                    "tone": "warn",
                    "title": f"{q['name']} is paused",
                    "detail": waiting,
                    "action": "Resume",
                    "post": urls.path(f"/queue/{quote(q['name'], safe='')}/resume"),
                }
            )
    stale = [p for p in processes if not p["alive"]]
    if len(stale) == 1:
        title = f"{stale[0]['name']} stopped responding"
        detail = (
            f"last heartbeat {_reltime(stale[0]['last_heartbeat_at'])} on {stale[0]['hostname']}"
        )
    elif stale:
        # Several at once is one problem (a host or deploy), so it is one line, not a wall of them.
        title = f"{_num(len(stale))} processes stopped responding"
        latest = max(p["last_heartbeat_at"] for p in stale)
        detail = f"most recent heartbeat {_reltime(latest)}"
    if stale:
        items.append(
            {
                "tone": "warn",
                "title": title,
                "detail": detail,
                "action": "Show processes",
                "href": "#processes",
            }
        )
    return items


def _statenav_items(
    urls: Urls, active_state: str, counts: dict[str, int] | None, queue: str | None
) -> list[dict[str, Any]]:
    overview = {
        "label": "Overview",
        "state": None,
        "url": Markup(urls.path("/queue")),
        "count": None,
        "active": active_state == OVERVIEW,
    }
    return [
        overview,
        *(
            {
                "label": state,
                "state": state,
                "url": Markup(_jobs_href(urls, state, queue)),
                "count": _num(counts.get(state, 0)) if counts is not None else None,
                "active": state == active_state,
            }
            for state in STATES
        ),
    ]


def _header_tabs(urls: Urls, parts: list[str], active_part: str) -> list[dict[str, Any]]:
    """One tab per part, led by the dashboard overview when there is more than one part."""
    tabs = [
        {
            "label": _PART_NAV[part][0],
            "href": urls.path(_PART_NAV[part][1]),
            "active": part == active_part,
        }
        for part in parts
    ]
    if len(parts) > 1:
        tabs.insert(0, {"label": "Overview", "href": urls.path("/"), "active": active_part == HOME})
    return tabs


def _refresh_label(refresh: int) -> str:
    return "auto-refresh off" if not refresh else f"auto-refresh {refresh}s"


def _refresh_choices(refresh: int) -> list[dict[str, Any]]:
    return [
        {"seconds": secs, "label": label, "active": secs == refresh}
        for secs, label in REFRESH_OPTIONS
    ]


def _theme_toggle(theme: str) -> dict[str, str]:
    """The single cycling toggle's data: the current mode's icon/label, plus the next mode in the
    system -> light -> dark -> system cycle that one click advances to. Falls back to system when
    the cookie-provided value is unrecognised."""
    values = [value for value, _, _ in THEME_OPTIONS]
    idx = values.index(theme) if theme in values else 0
    _, label, icon = THEME_OPTIONS[idx]
    next_value, next_label, _ = THEME_OPTIONS[(idx + 1) % len(THEME_OPTIONS)]
    return {"icon": icon, "label": label, "next_value": next_value, "next_label": next_label}


# Detail-page key/value cells hold small pre-rendered fragments; rendering the relevant component
# straight from Python keeps a single source of truth (the ``.jinja`` file) for that markup.
# ``Catalog.render`` is typed as returning ``str``, so re-wrap as ``Markup`` (idempotent) to keep
# the fragment from being re-escaped when the cell is rendered.
def _mono(value: Any) -> Markup:
    return Markup(_CATALOG.render("Mono", value=value))


def _dash() -> Markup:
    return Markup(_CATALOG.render("Dash"))


def _when(value: datetime | None) -> Markup:
    if value is not None and value.tzinfo is not None:
        value = value.astimezone(UTC).replace(tzinfo=None)
    return Markup(_CATALOG.render("When", value=value))


# Context defaults for the layout chrome -- always present so `layout.html` never has to guard
# against an undefined variable; a page-specific kwarg of the same name overrides it.
_LAYOUT_DEFAULTS: dict[str, Any] = {
    "subnav_items": None,
    "substate": None,
    "substate_counts": None,
    "queue": None,
    "refresh": None,
    "request_path": None,
    "theme": "system",
    "urls": ROOT_URLS,
}


def _render(template_name: str, **context: Any) -> str:
    ctx = {**_LAYOUT_DEFAULTS, **context}
    # Build the chrome (header tabs, refresh control, state sub-nav) that layout.html renders on
    # every page, so its components receive ready-made data instead of computing it in-template.
    urls: Urls = ctx["urls"]
    ctx["request_path"] = ctx["request_path"] or urls.path("/")
    ctx["home"] = urls.path("/")
    ctx["refresh_action"] = urls.path("/settings/refresh")
    ctx["theme_action"] = urls.path("/settings/theme")
    # The two URL builders templates call directly are bound to this render's mount point here;
    # as context values they shadow nothing else, and no template can build an unprefixed URL.
    ctx["jobs_href"] = _markup_fn(lambda *a, **kw: _jobs_href(urls, *a, **kw))
    ctx.setdefault("audit_href", _markup_fn(lambda *a, **kw: _audit_href(urls, *a, **kw)))
    ctx["header_tabs"] = _header_tabs(urls, ctx["parts"], ctx["active_part"])
    refresh = ctx["refresh"]
    ctx["refresh_label"] = _refresh_label(refresh) if refresh is not None else ""
    ctx["refresh_choices"] = _refresh_choices(refresh) if refresh is not None else []
    ctx["theme_toggle"] = _theme_toggle(ctx["theme"])
    ctx["statenav_items"] = (
        _statenav_items(urls, ctx["substate"], ctx["substate_counts"], ctx["queue"])
        if ctx["substate"] is not None
        else None
    )
    return _ENV.get_template(template_name).render(**ctx)


# -- queue pages -------------------------------------------------------------------------------


def overview_page(
    parts: list[str],
    counts: dict[str, int],
    queue_rows: list[dict[str, Any]],
    processes: list[dict[str, Any]],
    recurring: list[dict[str, Any]],
    *,
    hourly: list[dict[str, int]] | None = None,
    backend: str | None = None,
    refresh: int = 5,
    request_path: str = "/",
    theme: str = "system",
    urls: Urls = ROOT_URLS,
) -> str:
    """The queue overview. ``hourly`` (``firm.queue.queries.jobs_per_hour``) adds the per-hour
    chart of finished and failed jobs beside the state bar."""
    # Finished jobs are history, not queue contents: the bar shows the open states only.
    segments = [
        {
            "state": state,
            "count": counts.get(state, 0),
            "href": Markup(_jobs_href(urls, state)),
            "alarm": state == "failed" and counts.get(state, 0) > 0,
        }
        for state in STATES
        if state != "finished"
    ]
    processes = sorted(processes, key=lambda p: p["alive"])  # stale first; stable otherwise
    max_size = max((q["size"] for q in queue_rows), default=0) or 1
    for q in queue_rows:
        q["bar_pct"] = _bar_pct(q["size"], max_size)
        q["latency_tag"] = _latency_tag(q["latency"])
    for task in recurring:
        task["schedule_desc"] = _describe_cron(task["schedule"]) or ""
    return _render(
        "overview.html",
        title="Queue",
        parts=parts,
        active_part="queue",
        refresh=refresh,
        request_path=request_path,
        theme=theme,
        urls=urls,
        substate=OVERVIEW,
        substate_counts=counts,
        backend=backend,
        attention=_attention(urls, counts, queue_rows, processes),
        segments=segments,
        open_total=sum(counts.get(state, 0) for state in STATES if state != "finished"),
        alive_count=sum(1 for p in processes if p["alive"]),
        stale_count=sum(1 for p in processes if not p["alive"]),
        counts=counts,
        queue_rows=queue_rows,
        processes=processes,
        recurring=recurring,
        hours=_job_hour_columns(hourly) if hourly else None,
        hours_span=len(hourly or ()),
        hours_finished=sum(h["finished"] for h in hourly or ()),
        hours_failed=sum(h["failed"] for h in hourly or ()),
    )


def _job_hour_columns(hourly: list[dict[str, int]]) -> list[dict[str, Any]]:
    """The overview's per-hour chart as data: each column's finished and failed heights as shares
    of the busiest hour (both together), and the words its tooltip shows."""
    peak = max((h["finished"] + h["failed"] for h in hourly), default=0) or 1
    last = len(hourly) - 1
    columns = []
    for i, h in enumerate(hourly):
        ago = last - i
        when = "the last hour" if ago == 0 else f"{ago}h ago"
        columns.append(
            {
                "ok": round(100 * h["finished"] / peak),
                "fail": round(100 * h["failed"] / peak),
                "failed": h["failed"],
                "title": f"{when}: {_num(h['finished'])} finished, {_num(h['failed'])} failed",
            }
        )
    return columns


# What a job list's timestamp column means in each state.
_WHEN_LABELS = {
    "ready": "Enqueued",
    "scheduled": "Runs",
    "blocked": "Blocked",
    "claimed": "Started",
    "failed": "Failed",
    "finished": "Finished",
}


_FACET_LABELS = {"exception": "Error", "queue": "Queue", "class_name": "Class"}
_CHIP_LABELS = {"queue": "queue", "class_name": "class", "exception": "error", "search": "search"}


def _job_facets(
    href_for: Any,
    filters: dict[str, str | None],
    menus: dict[str, list[dict[str, Any]] | None],
) -> list[dict[str, Any]]:
    """The filter menus above a job list, each a list of links that set that one filter (keeping
    the others) with the count it would leave. The active value always appears, even when its
    group fell outside the menu's top entries."""
    facets = []
    for key in ("exception", "queue", "class_name"):
        groups = menus.get(key)
        if groups is None:
            continue
        active = filters.get(key)
        items = [
            {
                "name": g["name"],
                "count": g["count"],
                "active": g["name"] == active,
                "href": Markup(href_for({**filters, key: g["name"]})),
            }
            for g in groups
        ]
        if active and not any(item["active"] for item in items):
            items.insert(0, {"name": active, "count": None, "active": True, "href": None})
        facets.append(
            {
                "key": key,
                "label": _FACET_LABELS[key],
                "items": items,
                "all_href": Markup(href_for({**filters, key: None})),
                "active": bool(active),
            }
        )
    return facets


def jobs_page(
    parts: list[str],
    state: str,
    jobs: list[dict[str, Any]],
    page: int,
    per_page: int,
    counts: dict[str, int],
    *,
    queue: str | None = None,
    filters: dict[str, str | None] | None = None,
    filtered_total: int | None = None,
    all_total: int | None = None,
    queue_menu: list[dict[str, Any]] | None = None,
    class_menu: list[dict[str, Any]] | None = None,
    error_menu: list[dict[str, Any]] | None = None,
    failed_upto: int | None = None,
    backend: str | None = None,
    refresh: int = 5,
    request_path: str = "/jobs",
    theme: str = "system",
    urls: Urls = ROOT_URLS,
) -> str:
    """One state's job list. ``filters`` (keyed as in :data:`JOB_FILTERS`) narrow it to
    ``filtered_total`` of ``all_total`` jobs; the ``*_menu`` groups (``{"name", "count"}``) fill
    the filter bar's menus. Without them the page falls back to ``counts`` and the queue alone.
    ``failed_upto`` marks the newest failure on record: acting on all matches stops there."""
    filters = {key: None for key, _ in JOB_FILTERS} | {"queue": queue} | (filters or {})
    if state != "failed":
        filters["exception"] = None
    queue = filters["queue"]
    total = counts.get(state, 0) if filtered_total is None else filtered_total
    if all_total is None:
        all_total = total
    filtered = any(filters.values())
    for job in jobs:
        job["error_view"] = _error_view(job.get("error"))

    def href_for(new: dict[str, str | None], page: int = 1) -> str:
        return _jobs_list_href(urls, state, None, page=page, per_page=per_page, filters=new)

    noun = f"{state} {'job' if total == 1 else 'jobs'}"
    summary = f"{_num(all_total)} {state} {'job' if all_total == 1 else 'jobs'}."
    chips = [
        {
            "label": _CHIP_LABELS[key],
            "value": value,
            "href": Markup(href_for({**filters, key: None})),
        }
        for key, _ in JOB_FILTERS
        if (value := filters.get(key))
    ]
    hidden = [
        (param, value) for key, param in JOB_FILTERS if key != "search" and (value := filters[key])
    ]
    if per_page != JOBS_DEFAULT_PER_PAGE:
        hidden.append(("per_page", str(per_page)))
    menus = {
        "queue": queue_menu,
        "class_name": class_menu,
        "exception": error_menu if state == "failed" else None,
    }
    bulk = None
    if state == "failed" and jobs:
        bulk = {
            "retry": urls.path("/jobs/retry"),
            "discard": urls.path("/jobs/discard"),
            "fields": [
                ("state", state),
                *((param, value) for key, param in JOB_FILTERS if (value := filters[key])),
                *([("failed_upto", str(failed_upto))] if failed_upto is not None else []),
                ("return", request_path),
            ],
        }
    return _render(
        "jobs.html",
        title=f"{state} jobs",
        parts=parts,
        active_part="queue",
        substate=state,
        substate_counts=counts,
        queue=queue,
        refresh=refresh,
        request_path=request_path,
        theme=theme,
        urls=urls,
        state=state,
        jobs=jobs,
        counts=counts,
        backend=backend,
        noun=noun,
        summary=summary,
        when_label=_WHEN_LABELS.get(state, "When"),
        per_page=per_page,
        filters=filters,
        filtered=filtered,
        total=total,
        all_total=all_total,
        chips=chips,
        facets=_job_facets(href_for, filters, menus),
        search_action=urls.path("/jobs"),
        search_hidden=[("state", state), *hidden],
        clear_href=Markup(href_for({})),
        bulk=bulk,
        pagination=_pagination(page, per_page, total, lambda n: href_for(filters, page=n)),
        pagesize=_pagesize_options(
            per_page,
            lambda n: _jobs_list_href(urls, state, None, per_page=n, filters=filters),
        ),
    )


def job_page(
    parts: list[str],
    job: dict[str, Any],
    *,
    queue: str | None = None,
    backend: str | None = None,
    theme: str = "system",
    request_path: str = "",
    urls: Urls = ROOT_URLS,
) -> str:
    cells = [
        ("class", _mono(job["class_name"])),
        ("queue", job["queue_name"]),
        ("priority", job["priority"]),
        ("attempts", job["attempts"]),
        ("scheduled", _when(job["scheduled_at"])),
        ("finished", _when(job["finished_at"])),
        ("concurrency key", _mono(job["concurrency_key"]) if job["concurrency_key"] else _dash()),
        ("process", job["process_id"] if job["process_id"] is not None else _dash()),
        ("created", _when(job["created_at"])),
    ]
    return _render(
        "job_detail.html",
        title=f"Job #{job['id']}",
        parts=parts,
        active_part="queue",
        substate=job["state"],
        queue=queue,
        job=job,
        cells=cells,
        error_view=_error_view(job.get("error")),
        backend=backend,
        theme=theme,
        request_path=request_path,
        urls=urls,
    )


# -- cache page --------------------------------------------------------------------------------


CACHE_DEFAULT_PER_PAGE = 25


CACHE_DEFAULT_SORT = "created"
# How many of the largest entries "Where the space goes" reads. A cache key is arbitrary bytes
# with no index on its text, so prefixes are grouped here, over a bounded read. The key and age
# filters read the same window (``firm.cache.queries.cache_scan``), so a prefix's legend count
# and its filtered list come from the same entries.
CACHE_SPACE_SAMPLE = 1000
_CACHE_SPACE_GROUPS = 3
# How many prefixes the Prefix filter menu offers (the space bar shows the top three).
_CACHE_PREFIX_MENU = 8
_KEY_SEGMENT = re.compile(r"[^/:]+[/:]")

# The filter bar's presets. Size buckets map to a ``byte_size`` range (min inclusive, max
# exclusive); ages to a ``created_at`` range relative to now. Unknown values are ignored, like an
# unknown sort. Ranges are written with an en dash (\u2013).
_KIB, _MIB = 1024, 1024 * 1024
CACHE_SIZE_FILTERS: dict[str, tuple[str, int | None, int | None]] = {
    "lt1k": ("under 1 KiB", None, _KIB),
    "1k-10k": ("1\u201310 KiB", _KIB, 10 * _KIB),
    "10k-100k": ("10\u2013100 KiB", 10 * _KIB, 100 * _KIB),
    "100k-1m": ("100 KiB\u20131 MiB", 100 * _KIB, _MIB),
    "gt1m": ("over 1 MiB", _MIB, None),
}
# (label, created within the last ``seconds``) or, with ``older``, created before that.
CACHE_AGE_FILTERS: dict[str, tuple[str, int, bool]] = {
    "1h": ("last hour", 3600, False),
    "24h": ("last 24 hours", 86400, False),
    "7d": ("last 7 days", 7 * 86400, False),
    "gt1d": ("older than 1 day", 86400, True),
    "gt7d": ("older than 7 days", 7 * 86400, True),
}
# The filter params, in the order their chips and URL params appear.
CACHE_FILTER_PARAMS = ("q", "prefix", "size", "age")
_CACHE_FILTER_LABELS = {"q": "search", "prefix": "prefix", "size": "size", "age": "created"}
_CACHE_SEARCH_ICON = Markup(
    '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" '
    'stroke-linecap="round" stroke-linejoin="round"><circle cx="11" cy="11" r="7"/>'
    '<path d="m20 20-3.5-3.5"/></svg>'
)


def cache_filters(params: dict[str, list[str]]) -> dict[str, str]:
    """The active cache filters from a parsed query string: non-empty ``q`` / ``prefix`` text,
    and ``size`` / ``age`` only when they name a preset."""
    filters: dict[str, str] = {}
    for name in CACHE_FILTER_PARAMS:
        value = (params.get(name) or [""])[0]
        if name == "size" and value not in CACHE_SIZE_FILTERS:
            continue
        if name == "age" and value not in CACHE_AGE_FILTERS:
            continue
        if value.strip():
            filters[name] = value
    return filters


def cache_query_args(filters: dict[str, str], now: datetime) -> dict[str, Any]:
    """The ``firm.cache.queries`` keyword arguments for ``filters``. Text filters match the
    key's UTF-8 bytes. ``needs_scan`` is whether any filter falls outside the ``byte_size``
    index, so the listing has to come from the bounded ``cache_scan``."""
    args: dict[str, Any] = {}
    if "size" in filters:
        _, low, high = CACHE_SIZE_FILTERS[filters["size"]]
        args["min_byte_size"], args["max_byte_size"] = low, high
    scan: dict[str, Any] = {}
    if "q" in filters:
        scan["contains"] = filters["q"].encode("utf-8")
    if "prefix" in filters:
        scan["prefix"] = filters["prefix"].encode("utf-8")
    if "age" in filters:
        _, seconds, older = CACHE_AGE_FILTERS[filters["age"]]
        scan["created_before" if older else "created_after"] = now - timedelta(seconds=seconds)
    return {"size": args, "scan": scan, "needs_scan": bool(scan)}


def _cache_href(
    urls: Urls,
    *,
    page: int = 1,
    per_page: int = CACHE_DEFAULT_PER_PAGE,
    sort: str = CACHE_DEFAULT_SORT,
    descending: bool = True,
    filters: dict[str, str] | None = None,
) -> str:
    params = {name: filters[name] for name in CACHE_FILTER_PARAMS if filters and filters.get(name)}
    if sort != CACHE_DEFAULT_SORT:
        params["sort"] = sort
    if not descending:
        params["dir"] = "asc"
    if page > 1:
        params["page"] = str(page)
    if per_page != CACHE_DEFAULT_PER_PAGE:
        params["per_page"] = str(per_page)
    query = f"?{urlencode(params, quote_via=quote)}" if params else ""
    return urls.path(f"/cache{query}")


def key_prefix(key: bytes) -> str | None:
    """The namespace a cache key belongs to, for grouping: its leading ``/``- or ``:``-separated
    segment, plus the second when that names a collection rather than an id (no digits) and more
    follows — ``views/products/17/variants`` is ``views/products/``, ``user:42:profile`` is
    ``user:``. ``None`` for a key that is not UTF-8 text or has no separator."""
    try:
        text = key.decode("utf-8")
    except UnicodeDecodeError:
        return None
    segments = _KEY_SEGMENT.findall(text)
    if not segments:
        return None
    if len(segments) >= 2 and not any(ch.isdigit() for ch in segments[1]):
        return segments[0] + segments[1]
    return segments[0]


def _cache_prefix_ranking(
    largest: list[dict[str, Any]],
) -> tuple[list[tuple[str, int, int]], int, int]:
    """Prefixes by bytes, biggest first, as ``(prefix, bytes, count)``; plus the bytes and count
    of the keys that have no prefix."""
    groups: dict[str, list[int]] = {}
    rest = [0, 0]
    for entry in largest:
        prefix = key_prefix(entry["key"])
        bucket = rest if prefix is None else groups.setdefault(prefix, [0, 0])
        bucket[0] += entry["byte_size"]
        bucket[1] += 1
    ranked = sorted(groups.items(), key=lambda item: (-item[1][0], item[0]))
    return [(prefix, size, count) for prefix, (size, count) in ranked], rest[0], rest[1]


def _cache_space(largest: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Entries grouped by key prefix for the space bar: the biggest prefixes by bytes, then
    everything else (smaller prefixes and keys without one) as the last segment."""
    ranked, rest_size, rest_count = _cache_prefix_ranking(largest)
    for _, size, count in ranked[_CACHE_SPACE_GROUPS:]:
        rest_size += size
        rest_count += count
    segments = [
        {"label": prefix, "cls": f"p{i}", "bytes": size, "count": count, "mono": True}
        for i, (prefix, size, count) in enumerate(ranked[:_CACHE_SPACE_GROUPS], start=1)
    ]
    if rest_count:
        segments.append(
            {
                "label": "everything else",
                "cls": "rest",
                "bytes": rest_size,
                "count": rest_count,
                "mono": False,
            }
        )
    return segments


def _cache_summary(stats: dict[str, int], oldest: datetime | None) -> str:
    count = stats["entries"]
    if not count:
        return "No entries."
    noun = "entry" if count == 1 else "entries"
    text = f"{_num(count)} {noun} using about {_bytes(stats['estimated_size'])}"
    if count > 1:
        text += f", {_bytes(stats['estimated_size'] / count)} on average"
    text += "."
    if oldest is not None:
        text += f" Oldest entry {_reltime(oldest)}."
    return text


def _cache_facets(
    largest: list[dict[str, Any]], filters: dict[str, str], href: Any
) -> list[dict[str, Any]]:
    """The Prefix, Size and Created menus. Each option links to the list with that filter set
    (or, for the option already active, without it)."""

    def option(name: str, value: str, label: str, note: str = "") -> dict[str, Any]:
        active = filters.get(name) == value
        target = {k: v for k, v in filters.items() if k != name}
        if not active:
            target[name] = value
        return {"label": label, "note": note, "active": active, "href": Markup(href(target))}

    ranked, _, _ = _cache_prefix_ranking(largest)
    prefixes = [
        option("prefix", p, p, f"{_num(c)} {'entry' if c == 1 else 'entries'}")
        for p, _, c in ranked[:_CACHE_PREFIX_MENU]
    ]
    current = filters.get("prefix")
    if current is not None and not any(o["active"] for o in prefixes):
        prefixes.insert(0, option("prefix", current, current))
    facets = []
    if prefixes:
        facets.append({"label": "Prefix", "options": prefixes, "mono": True})
    facets.append(
        {
            "label": "Size",
            "options": [option("size", k, v[0]) for k, v in CACHE_SIZE_FILTERS.items()],
            "mono": False,
        }
    )
    facets.append(
        {
            "label": "Created",
            "options": [option("age", k, v[0]) for k, v in CACHE_AGE_FILTERS.items()],
            "mono": False,
        }
    )
    return facets


def _cache_window_note(scanned: int, sized: bool) -> str:
    noun = "entry" if scanned == 1 else "entries"
    return f"searched the {_num(scanned)} largest {noun}" + (" of that size" if sized else "")


def cache_page(
    parts: list[str],
    stats: dict[str, int],
    entries: list[dict[str, Any]],
    *,
    largest: list[dict[str, Any]] | None = None,
    oldest: datetime | None = None,
    sort: str = CACHE_DEFAULT_SORT,
    descending: bool = True,
    filters: dict[str, str] | None = None,
    matched: int | None = None,
    scan: dict[str, Any] | None = None,
    backend: str | None = None,
    page: int = 1,
    per_page: int = CACHE_DEFAULT_PER_PAGE,
    refresh: int = 10,
    request_path: str = "/cache",
    theme: str = "system",
    urls: Urls = ROOT_URLS,
) -> str:
    """The cache tab. ``entries`` is the page being listed (keys already decoded for display);
    ``largest`` is up to ``CACHE_SPACE_SAMPLE`` of the biggest entries with their raw ``bytes``
    keys, which the space-by-prefix bar is built from.

    ``filters`` are the active filters (see :func:`cache_filters`); ``matched`` is how many
    entries they match (the pager's total; all entries when omitted), and ``scan`` the
    ``scanned`` / ``complete`` facts of a bounded ``cache_scan``, so the page can say that only
    the largest entries were searched."""
    max_b = max((e["byte_size"] for e in entries), default=0) or 1
    for e in entries:
        e["bar_pct"] = _bar_pct(e["byte_size"], max_b)
    largest = largest or []
    filters = filters or {}
    total = stats["entries"]
    shown = total if matched is None else matched

    def href(**kw: Any) -> str:
        kw.setdefault("per_page", per_page)
        kw.setdefault("sort", sort)
        kw.setdefault("descending", descending)
        kw.setdefault("filters", filters)
        return _cache_href(urls, **kw)

    def sort_link(column: str) -> dict[str, Any]:
        active = sort == column
        # A second click on the active column flips it; a new column starts descending.
        return {
            # Already URL-encoded, like the pager's links: Markup keeps "&" from being re-escaped.
            "href": Markup(href(sort=column, descending=not descending if active else True)),
            "active": active,
            "arrow": ("↓" if descending else "↑") if active else "",
            "aria": ("descending" if descending else "ascending") if active else "none",
        }

    def chip(name: str) -> dict[str, Any]:
        value = filters[name]
        if name == "size":
            value = CACHE_SIZE_FILTERS[value][0]
        elif name == "age":
            value = CACHE_AGE_FILTERS[value][0]
        rest = {k: v for k, v in filters.items() if k != name}
        return {
            "label": _CACHE_FILTER_LABELS[name],
            "value": value,
            "mono": name in ("q", "prefix"),
            "href": Markup(href(filters=rest)),
        }

    space = _cache_space(largest)
    for s in space:
        # A prefix in the legend opens the entries filtered to it; "everything else" has none.
        s["href"] = (
            Markup(href(filters={**filters, "prefix": s["label"]})) if s["cls"] != "rest" else None
        )
    # The search form resubmits the other filters and the view settings as hidden fields.
    hidden = [(k, v) for k, v in filters.items() if k != "q"]
    if sort != CACHE_DEFAULT_SORT:
        hidden.append(("sort", sort))
    if not descending:
        hidden.append(("dir", "asc"))
    if per_page != CACHE_DEFAULT_PER_PAGE:
        hidden.append(("per_page", str(per_page)))
    window_note = (
        _cache_window_note(scan["scanned"], "size" in filters)
        if scan and not scan.get("complete")
        else None
    )

    return _render(
        "cache.html",
        title="Cache",
        parts=parts,
        active_part="cache",
        refresh=refresh,
        request_path=request_path,
        theme=theme,
        urls=urls,
        backend=backend,
        summary=_cache_summary(stats, oldest),
        space=space,
        # Above the sample the bar covers only the largest entries, and says so.
        space_partial=len(largest) if total > len(largest) else None,
        entries=entries,
        total=total,
        shown=shown,
        filters=filters,
        filtered=bool(filters),
        chips=[chip(name) for name in CACHE_FILTER_PARAMS if name in filters],
        facets=_cache_facets(largest, filters, lambda f: href(filters=f)),
        search_hidden=hidden,
        search_icon=_CACHE_SEARCH_ICON,
        cache_base=urls.path("/cache"),
        clear_href=Markup(href(filters={})),
        window_note=window_note,
        sort_size=sort_link("size"),
        sort_created=sort_link("created"),
        per_page=per_page,
        pagination=_pagination(page, per_page, shown, lambda p: href(page=p)),
        pagesize=_pagesize_options(per_page, lambda p: href(per_page=p)),
    )


# -- channel page ------------------------------------------------------------------------------


# The page opens on the five busiest channels; "All N channels" switches to the paged list.
CHANNEL_TOP_DEFAULT_PER_PAGE = 5
CHANNEL_TOP_ALL_PER_PAGE = 25
CHANNEL_MSG_DEFAULT_PER_PAGE = 25
CHANNEL_CHART_HOURS = 24

# The "Sent" filter's relative windows: URL value, menu label, chip label, hours. Relative, so an
# auto-refreshing page keeps showing the *latest* hour rather than the one it was opened on.
CHANNEL_SENT_OPTIONS = (
    ("1h", "Last hour", "last hour", 1),
    ("6h", "Last 6 hours", "last 6 hours", 6),
    ("24h", "Last 24 hours", "last 24 hours", 24),
)
CHANNEL_SENT_HOURS = {value: hours for value, _, _, hours in CHANNEL_SENT_OPTIONS}
# How many of the newest messages (under the other filters) a payload search reads. Payloads have
# no index a substring can use, so the search is bounded and the page says how far it looked.
CHANNEL_SEARCH_SCAN = 1000

_SEARCH_ICON = Markup(
    '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" '
    'stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">'
    '<circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/></svg>'
)


def epoch_seconds(value: datetime) -> int:
    """A naive-UTC timestamp as whole Unix seconds — the form ``since``/``until`` travel in.
    (``datetime.timestamp()`` on a naive value would read it as *local* time.)"""
    return int(value.replace(tzinfo=UTC).timestamp())


def parse_epoch(raw: str | None) -> datetime | None:
    """A ``since``/``until`` URL value (whole Unix seconds) as naive UTC, or ``None`` when it is
    missing or not a usable timestamp — a bad value drops the filter instead of failing the page."""
    if not raw or not raw.isdigit() or len(raw) > 12:
        return None
    try:
        return datetime.fromtimestamp(int(raw), UTC).replace(tzinfo=None)
    except (ValueError, OverflowError, OSError):
        return None


def sent_window_start(sent: str, now: datetime) -> datetime:
    """Where a relative "Sent" window (a key of :data:`CHANNEL_SENT_HOURS`) starts."""
    return now - timedelta(hours=CHANNEL_SENT_HOURS[sent])


def _channels_params(
    *,
    top_page: int = 1,
    top_per_page: int = CHANNEL_TOP_DEFAULT_PER_PAGE,
    page: int = 1,
    per_page: int = CHANNEL_MSG_DEFAULT_PER_PAGE,
    channel: str | None = None,
    sent: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    q: str | None = None,
) -> dict[str, str]:
    """The ``/channels`` query string as an ordered dict, carrying only non-default values."""
    params = {}
    if channel:
        params["channel"] = channel
    if sent:
        params["sent"] = sent
    if since is not None:
        params["since"] = str(epoch_seconds(since))
    if until is not None:
        params["until"] = str(epoch_seconds(until))
    if q:
        params["q"] = q
    if top_page > 1:
        params["top_page"] = str(top_page)
    if top_per_page != CHANNEL_TOP_DEFAULT_PER_PAGE:
        params["top_per_page"] = str(top_per_page)
    if page > 1:
        params["page"] = str(page)
    if per_page != CHANNEL_MSG_DEFAULT_PER_PAGE:
        params["per_page"] = str(per_page)
    return params


def _channels_href(urls: Urls, **state: Any) -> str:
    """Both lists on this page paginate independently but share one URL, so every link carries
    the *other* list's current page/size (and the message filters) through unchanged — paging
    messages never resets which page of busiest channels you were looking at, and vice versa."""
    params = _channels_params(**state)
    query = f"?{urlencode(params, quote_via=quote)}" if params else ""
    return urls.path(f"/channels{query}")


def duration_words(seconds: float) -> str:
    """A retention period in words for a button label: ``1 day``, ``36 hours``, ``90 seconds``.
    The largest unit that divides it evenly, so the label never rounds what will be deleted."""
    whole = round(seconds)
    for size, unit in ((86400, "day"), (3600, "hour"), (60, "minute")):
        if whole >= size and whole % size == 0:
            n = whole // size
            return f"{_num(n)} {unit}{'' if n == 1 else 's'}"
    return f"{_num(whole)} second{'' if whole == 1 else 's'}"


def _hour_columns(
    hourly: list[int], now: datetime | None = None, href_for: Any = None
) -> list[dict[str, Any]]:
    """The per-hour chart as data: each column's height as a share of the busiest hour, the
    words a tooltip shows for it and, given ``now`` and ``href_for(since, until)``, a link to the
    messages sent in that hour. The edges are the ones ``channel_hourly`` bucketed by; the newest
    hour has no upper edge there, so its link has none either."""
    peak = max(hourly, default=0) or 1
    last = len(hourly) - 1
    columns = []
    for i, n in enumerate(hourly):
        ago = last - i
        when = "the last hour" if ago == 0 else f"{ago}h ago"
        noun = "message" if n == 1 else "messages"
        title = f"{when}: {_num(n)} {noun}"
        column: dict[str, Any] = {"pct": round(100 * n / peak), "title": title, "href": None}
        if now is not None and href_for is not None:
            since = now - timedelta(hours=ago + 1)
            until = None if ago == 0 else now - timedelta(hours=ago)
            column["href"] = Markup(href_for(since, until))
            column["label"] = f"{title}, show them"
        columns.append(column)
    return columns


def _channels_summary(stats: dict[str, int], last_message: datetime | None) -> str:
    total, channels = stats["messages"], stats["channels"]
    if not total:
        return "No buffered messages."
    text = (
        f"{_num(total)} {'message' if total == 1 else 'messages'} buffered on "
        f"{_num(channels)} {'channel' if channels == 1 else 'channels'}."
    )
    if last_message is not None:
        text += f" Last message {_reltime(last_message)}."
    return text


def _utc_moment(value: datetime) -> str:
    return f"{value:%b} {value.day} {value:%H:%M}"


def _sent_range_words(since: datetime | None, until: datetime | None) -> str:
    """A ``since``/``until`` pair as a chip value: ``Dec 20 13:42-14:42 UTC``."""
    if since is not None and until is not None:
        end = f"{until:%H:%M}" if until.date() == since.date() else _utc_moment(until)
        return f"{_utc_moment(since)}-{end} UTC"
    if since is not None:
        return f"since {_utc_moment(since)} UTC"
    assert until is not None
    return f"before {_utc_moment(until)} UTC"


def _search_note(search: dict[str, Any]) -> str:
    """Say what the bounded payload search did and did not look at."""
    scanned = search["scanned"]
    noun = "message" if scanned == 1 else "messages"
    if search["complete"]:
        scope = f"Searched all {_num(scanned)} {noun} matching the other filters."
    else:
        scope = (
            f"Searched only the newest {_num(scanned)} {noun} matching the other filters; "
            "older messages were not searched."
        )
    return f"{scope} Payload matching is exact and case-sensitive."


def channel_page(
    parts: list[str],
    stats: dict[str, int],
    top: list[dict[str, Any]],
    messages: list[dict[str, Any]],
    *,
    hourly: list[int] | None = None,
    last_message: datetime | None = None,
    channel: str | None = None,
    channel_total: int | None = None,
    sent: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    q: str | None = None,
    search: dict[str, Any] | None = None,
    now: datetime | None = None,
    trim_after: str = "1 day",
    backend: str | None = None,
    top_page: int = 1,
    top_per_page: int = CHANNEL_TOP_DEFAULT_PER_PAGE,
    page: int = 1,
    per_page: int = CHANNEL_MSG_DEFAULT_PER_PAGE,
    refresh: int = 10,
    request_path: str = "/channels",
    theme: str = "system",
    urls: Urls = ROOT_URLS,
) -> str:
    """The channels tab. ``top`` and ``messages`` rows carry display text in ``channel`` and
    ``payload``, plus ``filter``: the channel name to filter by, or ``None`` when the name is
    not text and so cannot travel in a URL.

    The message filters are ``channel`` (an exact name), ``sent`` (a relative window, a key of
    :data:`CHANNEL_SENT_HOURS`) or an absolute ``since``/``until`` range (naive UTC), and ``q``
    (a payload search). ``channel_total`` is how many messages they match together, and
    ``search`` (``scanned``/``complete`` from ``channel_search``) says how far the bounded payload
    search looked. ``now`` is the instant the hourly chart was bucketed at; given, each hour
    links to its own messages."""
    hourly = hourly or []
    max_n = max((t["count"] for t in top), default=0) or 1
    sent = sent if sent in CHANNEL_SENT_HOURS and since is None and until is None else None
    q = q or None
    state: dict[str, Any] = {
        "top_page": top_page,
        "top_per_page": top_per_page,
        "page": page,
        "per_page": per_page,
        "channel": channel,
        "sent": sent,
        "since": since,
        "until": until,
        "q": q,
    }

    def href(**changes: Any) -> str:
        return _channels_href(urls, **(state | changes))

    def refilter(**changes: Any) -> Markup:
        # Changing a filter starts the message list over; the busiest-channels list stays put.
        return Markup(href(page=1, **changes))

    def filter_href(name: str | None) -> Markup | None:
        return refilter(channel=name) if name else None

    def hidden(*names: str) -> list[tuple[str, str]]:
        """The current state as hidden form fields, minus ``names`` (what the form itself sets)
        and the page (a new filter starts the list over)."""
        first_page: dict[str, Any] = {**state, "page": 1}
        params = _channels_params(**first_page)
        return [(k, v) for k, v in params.items() if k not in names]

    for t in top:
        t["bar_pct"] = int(100 * t["count"] / max_n)
        t["href"] = filter_href(t.get("filter"))
        t["active"] = channel is not None and t.get("filter") == channel
    for m in messages:
        m["href"] = filter_href(m.get("filter"))

    chips = []
    if channel:
        chips.append({"label": "channel", "value": channel, "href": refilter(channel=None)})
    if sent:
        words = next(chip for value, _, chip, _ in CHANNEL_SENT_OPTIONS if value == sent)
        chips.append({"label": "sent", "value": words, "href": refilter(sent=None)})
    if since is not None or until is not None:
        chips.append(
            {
                "label": "sent",
                "value": _sent_range_words(since, until),
                "href": refilter(since=None, until=None),
            }
        )
    if q:
        chips.append({"label": "payload", "value": q, "href": refilter(q=None)})
    filtered = bool(chips)
    message_total = (channel_total or 0) if filtered else stats["messages"]

    sent_options = [
        {
            "label": label,
            "href": refilter(sent=value, since=None, until=None),
            "active": value == sent,
        }
        for value, label, _, _ in CHANNEL_SENT_OPTIONS
    ]
    channel_options = [
        {"name": t["filter"], "count": t["count"], "href": t["href"], "active": t["active"]}
        for t in top
        if t["href"] is not None
    ]
    top_default = top_per_page == CHANNEL_TOP_DEFAULT_PER_PAGE
    return _render(
        "channels.html",
        title="Channels",
        parts=parts,
        active_part="channel",
        refresh=refresh,
        request_path=request_path,
        theme=theme,
        urls=urls,
        backend=backend,
        summary=_channels_summary(stats, last_message),
        total=stats["messages"],
        trim_after=trim_after,
        hours=_hour_columns(
            hourly,
            now,
            # The chart counts every channel, so an hour opens on every channel too: what the
            # link lists then matches the column's count.
            lambda lo, hi: href(page=1, channel=None, q=None, sent=None, since=lo, until=hi),
        ),
        hours_total=sum(hourly),
        hours_span=len(hourly),
        top=top,
        channel_count=stats["channels"],
        # The compact view links to the full list instead of paging five at a time.
        top_all_href=Markup(href(top_per_page=CHANNEL_TOP_ALL_PER_PAGE, top_page=1))
        if top_default and stats["channels"] > len(top)
        else None,
        top_fewer_href=None
        if top_default
        else Markup(href(top_per_page=CHANNEL_TOP_DEFAULT_PER_PAGE, top_page=1)),
        messages=messages,
        channel=channel,
        q=q,
        chips=chips,
        filtered=filtered,
        message_total=message_total,
        search_note=_search_note(search) if q and search is not None else None,
        search_icon=_SEARCH_ICON,
        channels_action=urls.path("/channels"),
        search_hidden=hidden("q"),
        channel_hidden=hidden("channel"),
        sent_options=sent_options,
        channel_options=channel_options,
        clear_href=refilter(channel=None, sent=None, since=None, until=None, q=None),
        top_per_page=top_per_page,
        per_page=per_page,
        top_pagination=_pagination(
            top_page, top_per_page, stats["channels"], lambda p: href(top_page=p)
        ),
        top_pagesize=_pagesize_options(top_per_page, lambda p: href(top_per_page=p, top_page=1)),
        msg_pagination=_pagination(page, per_page, message_total, lambda p: href(page=p)),
        msg_pagesize=_pagesize_options(per_page, lambda p: href(per_page=p, page=1)),
    )


# -- audit page --------------------------------------------------------------------------------


AUDIT_DEFAULT_PER_PAGE = 25
AUDIT_OVERVIEW_DAYS = 7
AUDIT_OVERVIEW_ACTIONS = 8
AUDIT_OVERVIEW_LATEST = 6
AUDIT_DEFAULT_SORT = DEFAULT_SORT  # the library's default column, so the two can't drift apart
AUDIT_DEFAULT_DIR = "desc"
# label, sort key, default direction when clicked from an unsorted state
_AUDIT_COLUMNS = [
    ("Time", "created_at", "desc"),
    ("Actor", "actor", "asc"),
    ("Action", "action", "asc"),
    ("Subject and change", "subject", "asc"),
    ("Trace", "correlation_id", "asc"),
]
# Each sortable column's share of the fixed-layout table, in the order above.
_AUDIT_WIDTHS = ("11%", "18%", "22%", "35%", "14%")
# Sorts that keep the list in time order, so it can be split under one heading per day.
_AUDIT_DAY_SORTS = ("created_at", "id")
# Removable chips for the active filters, in the order the form lists its fields.
_AUDIT_FILTER_LABELS = (
    ("period", "time"),
    ("action", "action"),
    ("subject", "subject"),
    ("actor", "actor"),
    ("related_to", "related to"),
    ("correlation_id", "trace"),
)


# -- audit: time filter, day names, change summaries -------------------------------------------
# The events page's time filter: a relative window that moves with the clock (so an auto-refreshed
# "last hour" stays the last hour), or one UTC calendar day, as the overview's day columns link.
AUDIT_PERIODS = {
    "1h": ("Last hour", timedelta(hours=1)),
    "24h": ("Last 24 hours", timedelta(hours=24)),
    "7d": ("Last 7 days", timedelta(days=7)),
}
_DAY_PERIOD = re.compile(r"\d{4}-\d{2}-\d{2}")
#: Actions offered in the events page's Action menu; past this the field is free text.
AUDIT_ACTION_MENU = 200


def audit_period_range(value: str, now: datetime) -> tuple[datetime, datetime | None]:
    """The ``[since, until)`` range a ``period`` filter value selects, in naive UTC: a key of
    :data:`AUDIT_PERIODS` (up to ``now``, open-ended) or a ``YYYY-MM-DD`` UTC day. Anything else
    raises ``ValueError``."""
    now = _utc_naive(now)
    if value in AUDIT_PERIODS:
        return now - AUDIT_PERIODS[value][1], None
    if not _DAY_PERIOD.fullmatch(value):
        raise ValueError(f"unknown period {value!r}")
    start = datetime.combine(date.fromisoformat(value), datetime.min.time())
    try:
        return start, start + timedelta(days=1)
    except OverflowError:  # 9999-12-31 has no next day
        raise ValueError(f"unknown period {value!r}") from None


def _period_label(value: str) -> str:
    """How a ``period`` value reads in its chip and menu: "Last hour", or "19 December 2026"."""
    if value in AUDIT_PERIODS:
        return AUDIT_PERIODS[value][0]
    day = date.fromisoformat(value)
    return f"{day.day} {day:%B %Y}"


def _day_name(day: date, today: date) -> str | None:
    """ "Today" or "Yesterday" for those two UTC days, else ``None`` (the date stands alone)."""
    if day == today:
        return "Today"
    if day == today - timedelta(days=1):
        return "Yesterday"
    return None


_CHANGE_VALUE_CHARS = 40
_CHANGE_FIELDS = 3


def _short(value: Any) -> str:
    """One change value as compact text, cut with an ellipsis."""
    text = _text(value)
    return text if len(text) <= _CHANGE_VALUE_CHARS else text[: _CHANGE_VALUE_CHARS - 1] + "…"


def _change_items(changes: Any) -> list[dict[str, Any]]:
    """An event's ``changes`` as rows: a two-item ``[before, after]`` value (the documented
    convention) becomes ``before``/``after``; any other value is shown as it is, under ``value``.
    Values stay data, so the templates escape them."""
    if not isinstance(changes, dict):
        return []
    items = []
    for field, value in changes.items():
        if isinstance(value, list | tuple) and len(value) == 2:
            items.append({"field": str(field), "before": value[0], "after": value[1], "pair": True})
        else:
            items.append({"field": str(field), "value": value, "pair": False})
    for item in items:  # full text for the detail table; a tagged Decimal/datetime reads as str
        for name in ("before", "after", "value"):
            if name in item:
                item[name + "_text"] = _text(item[name])
    return items


def _text(value: Any) -> str:
    """A change value as text: a string as it is, anything else as compact JSON."""
    return value if isinstance(value, str) else json.dumps(value, default=str, ensure_ascii=False)


def _change_summary(changes: Any) -> dict[str, Any] | None:
    """The Subject cell's second line for an event with changes: the first few fields as
    ``field old → new`` (each value cut short), and the whole thing as plain text for a title."""
    items = _change_items(changes)
    if not items:
        return None
    shown = []
    for item in items[:_CHANGE_FIELDS]:
        if item["pair"]:
            shown.append(
                {
                    "field": item["field"],
                    "before": _short(item["before"]),
                    "after": _short(item["after"]),
                }
            )
        else:
            shown.append({"field": item["field"], "after": _short(item["value"])})
    title = "; ".join(
        f"{i['field']}: {_short(i['before'])} → {_short(i['after'])}"
        if i["pair"]
        else f"{i['field']}: {_short(i['value'])}"
        for i in items
    )
    return {"items": shown, "more": len(items) - len(shown), "title": title}


def _archive_facts(counts: dict[str, Any] | None) -> list[dict[str, Any]] | None:
    """The overview's archive facts from :func:`firm.audit.queries.audit_archive_counts`, or
    ``None`` when the log is not archived (or the storage cannot tell cheaply)."""
    if counts is None:
        return None
    facts = []
    if counts["archived"] is not None:
        facts.append(
            {
                "label": "Archived",
                "value": f"{_num(counts['archived'])} of {_num(counts['events'])}",
                "note": "with a copy in an acknowledged batch",
            }
        )
        facts.append(
            {
                "label": "Not yet archived",
                "value": _num(counts["unarchived"]),
                "note": "no archived copy yet",
            }
        )
    n = counts["pending_batches"]
    facts.append(
        {
            "label": "Batches in progress",
            "value": _num(n),
            "note": "reserved, waiting for a receipt" if n else "none waiting",
        }
    )
    return facts


def _audit_href(
    urls: Urls,
    filters: dict[str, str],
    *,
    sort: str = AUDIT_DEFAULT_SORT,
    dir: str = AUDIT_DEFAULT_DIR,
    page: int = 1,
    per_page: int = AUDIT_DEFAULT_PER_PAGE,
    base: str = "/audit",
) -> str:
    """Build an ``/audit`` URL carrying only the params that differ from their defaults, so a
    plain unsorted/unpaginated view still round-trips to the same short ``/audit?...`` links the
    existing filter-by-field links have always produced."""
    params = {k: v for k, v in filters.items() if v}
    if sort != AUDIT_DEFAULT_SORT:
        params["sort"] = sort
    if dir != AUDIT_DEFAULT_DIR:
        params["dir"] = dir
    if page > 1:
        params["page"] = str(page)
    if per_page != AUDIT_DEFAULT_PER_PAGE:
        params["per_page"] = str(per_page)
    query = f"?{urlencode(params, quote_via=quote)}" if params else ""
    return urls.path(f"{base}{query}")


def _ref_display(type_: str | None, id_: str | None, label: str | None) -> str | None:
    """How a subject/actor reference is shown: its human label if it has one, else ``Type:id``,
    else just the bare ``Type``. ``None`` (no type at all) renders as an em dash."""
    if not type_:
        return None
    if label:
        return label
    return f"{type_}:{id_}" if id_ else type_


def _ref_filter(type_: str, id_: str | None) -> str:
    """The ``Type:id`` (or bare ``Type``) value that filters the list to this reference."""
    return f"{type_}:{id_}" if id_ else type_


def _sort_columns(
    urls: Urls, filters: dict[str, str], sort: str, dir_: str, per_page: int, base: str = "/audit"
) -> list[dict[str, Any]]:
    """One entry per column header: its toggled sort URL, whether it is the active sort, and the
    arrow (``↑``/``↓``) to show when active. Clicking the active column flips its direction."""
    columns = []
    for label, key, default_dir in _AUDIT_COLUMNS:
        active = sort == key
        next_dir = ("asc" if dir_ == "desc" else "desc") if active else default_dir
        columns.append(
            {
                "label": label,
                "url": Markup(
                    _audit_href(urls, filters, sort=key, dir=next_dir, per_page=per_page, base=base)
                ),
                "active": active,
                "arrow": ("↑" if dir_ == "asc" else "↓") if active else "",
                "aria": ("ascending" if dir_ == "asc" else "descending") if active else "none",
                "width": _AUDIT_WIDTHS[len(columns)],
            }
        )
    return columns


def _utc_naive(value: datetime) -> datetime:
    return value.astimezone(UTC).replace(tzinfo=None) if value.tzinfo is not None else value


def _audit_summary(stats: dict[str, Any]) -> str:
    events, actions = stats["events"], stats["actions"]
    if not events:
        return "No events recorded."
    text = (
        f"{_num(events)} {'event' if events == 1 else 'events'} across "
        f"{_num(actions)} {'action' if actions == 1 else 'actions'}."
    )
    if stats.get("last_event_at") is not None:
        text += f" Last event {_reltime(stats['last_event_at'])}."
    return text


def _audit_chips(
    urls: Urls, filters: dict[str, str], sort: str, dir_: str, per_page: int, base: str
) -> list[dict[str, Any]]:
    """One removable chip per active filter; its link is the same list without that filter."""

    def without(name: str) -> Markup:
        rest = {k: v for k, v in filters.items() if k != name}
        return Markup(_audit_href(urls, rest, sort=sort, dir=dir_, per_page=per_page, base=base))

    chips = [
        {
            "label": label,
            "value": _period_label(filters[name]) if name == "period" else filters[name],
            "href": without(name),
        }
        for name, label in _AUDIT_FILTER_LABELS
        if filters.get(name)
    ]
    if filters.get("show_archived") == "0":
        chips.append({"label": "archived", "value": "hidden", "href": without("show_archived")})
    return chips


def _audit_tabs(urls: Urls, base: str, active: str, events: int) -> list[dict[str, Any]]:
    """The two views of one audit log: its overview and its event list."""
    return [
        {"label": "Overview", "url": urls.path(f"{base}/overview"), "active": active == "overview"},
        {"label": "Events", "url": urls.path(base), "active": active == "events", "n": events},
    ]


# The three protection classes of firm.audit.queries.audit_seal_counts, as the overview's bar.
# Facts about how rows are stored, never the verdict: that is the <Integrity/> strip's job.
_SEAL_SEGMENTS = (
    ("sealed", "Sealed", "signed and covered by a seal"),
    ("unsealed", "Signed, not yet sealed", "waiting for the next seal"),
    ("unprotected", "Unsigned", "recorded without a signature"),
)


def _seal_segments(counts: dict[str, int] | None) -> list[dict[str, Any]]:
    if not counts or not sum(counts.values()):
        return []
    return [
        {"cls": key, "label": label, "note": note, "count": counts[key]}
        for key, label, note in _SEAL_SEGMENTS
    ]


def _day_columns(
    daily: list[dict[str, Any]], *, urls: Urls = ROOT_URLS, base: str = "/audit"
) -> list[dict[str, Any]]:
    """The per-day chart as data: column height as a share of the busiest day, its axis label
    (weekday and day of month, UTC; "Today" for the last), the words a tooltip and screen reader
    get, and a link to that day's events."""
    peak = max((d["count"] for d in daily), default=0) or 1
    columns = []
    for i, d in enumerate(daily):
        day, n = d["day"], d["count"]
        columns.append(
            {
                "pct": round(100 * n / peak),
                "label": "Today" if i == len(daily) - 1 else f"{day:%a} {day.day}",
                "count": n,
                "title": f"{day.day} {day:%B}: {_num(n)} {'event' if n == 1 else 'events'}",
                "href": Markup(_audit_href(urls, {"period": day.isoformat()}, base=base)),
            }
        )
    return columns


def audit_overview_page(
    parts: list[str],
    stats: dict[str, Any],
    rows: list[dict[str, Any]],
    *,
    daily: list[dict[str, Any]] | None,
    actions: list[dict[str, Any]],
    seal_counts: dict[str, int] | None = None,
    integrity: IntegrityState | None = None,
    row_ctx: dict[str, Any] | None = None,
    archive_counts: dict[str, Any] | None = None,
    archive_url: str | None = None,
    refresh: int = 10,
    request_path: str = "/audit/overview",
    views: list[dict[str, Any]] | None = None,
    alerts: list[dict[str, Any]] | None = None,
    base: str = "/audit",
    source: dict[str, Any] | None = None,
    backend: str | None = None,
    theme: str = "system",
    urls: Urls = ROOT_URLS,
) -> str:
    """One audit log at a glance, SQL or S3: the integrity verdict, how events are protected and
    archived, how much was recorded per day and per action, and the newest events with a link to
    all of them. ``archive_counts`` is :func:`firm.audit.queries.audit_archive_counts`'s answer;
    ``archive_url`` links the archive view when the dashboard has one."""
    integrity_active = bool(row_ctx and row_ctx["active"])
    for r in rows:
        r["subject_display"] = _ref_display(r["subject_type"], r["subject_id"], r["subject_label"])
        r["actor_display"] = _ref_display(r["actor_type"], r["actor_id"], r["actor_label"])
        r["change"] = _change_summary(r.get("changes"))
        if row_ctx is not None and row_ctx["active"]:
            status = row_status(r, row_ctx)
            r["status_icon"] = _row_status_icon(status) if status else Markup("")
    peak = max((a["count"] for a in actions), default=0) or 1
    ranked = [
        {
            **a,
            "bar_pct": round(100 * a["count"] / peak),
            "href": Markup(_audit_href(urls, {"action": a["action"]}, base=base)),
        }
        for a in actions
    ]
    columns = _day_columns(daily, urls=urls, base=base) if daily is not None else None
    integrity_view = _integrity_view(urls, integrity, base)
    seals = _seal_segments(seal_counts)
    verdict_facts = None
    if integrity_view is not None and seals:
        # The protection bar below counts the unsealed events; the note line need not repeat it.
        verdict_facts = [f for f in integrity_view["facts"] if f.get("key") != "unsealed_tail"]
    return _render(
        "audit_overview.html",
        title="Audit",
        parts=parts,
        active_part="audit",
        subnav_items=views,
        subnav_alerts=alerts,
        refresh=refresh,
        request_path=request_path,
        theme=theme,
        urls=urls,
        backend=backend,
        source=source,
        summary=_audit_summary(stats),
        tabs=_audit_tabs(urls, base, "overview", stats["events"]),
        audit_base=urls.path(base),
        integrity_view=integrity_view,
        verdict_facts=verdict_facts,
        integrity_active=integrity_active,
        seals=seals,
        archive_facts=_archive_facts(archive_counts),
        archive_split_hidden=archive_counts is not None and archive_counts["archived"] is None,
        archive_url=urls.path(archive_url) if archive_url else None,
        # Green means "fine"; beside a tamper finding the sealed share is shown without it.
        seals_plain=integrity is not None and integrity.state == "tampered",
        days=columns,
        days_total=sum(d["count"] for d in daily) if daily is not None else 0,
        ranked=ranked,
        action_count=stats["actions"],
        show_last=any(a["last_event_at"] is not None for a in actions),
        rows=rows,
        events=stats["events"],
    )


def _trace_short(correlation_id: str) -> str:
    """A correlation id cut to its tail for the table; the cell's title carries all of it."""
    return correlation_id if len(correlation_id) <= 12 else "…" + correlation_id[-10:]


# -- integrity (tamper-evidence) panel ---------------------------------------------------------
# :func:`firm.audit.queries.integrity_state` decides *which* of the six states applies; this section
# turns that state into the ready-made strings/markup the <Integrity/> component renders (design
# review D22-D25). Every state carries a shield icon + a word, never colour alone, so the verdict
# still reads with images off (the word) and without colour vision (icon shape + word).
_INTEGRITY_ICON = {
    "ok": "shield-check",
    "warning": "shield-alert",
    "error": "shield-alert",
    "tampered": "shield-x",
    "never_ran": "shield-alert",
    "not_configured": "shield",  # plain outline — neutral, no alarm
}
# The status word, e.g. "Integrity  OK"; a banner (tampered, warning, error, never verified) shows
# it upper-case. TAMPERED is upper-case everywhere: it is the one proven alarm.
_INTEGRITY_WORD = {
    "ok": "OK",
    "warning": "Warning",
    "error": "Error",
    "tampered": "TAMPERED",
    "never_ran": "Never verified",
    "not_configured": "Not configured",
}
# One sentence per state saying what the verdict covers, for the audit overview's verdict. Kept
# here beside the words so no template words a verdict of its own. The OK sentence is scoped to
# what a run checks (a non-full run rechecks only some sealed ranges), never "nothing changed";
# the not-configured one says only what the dashboard knows (its own key, the sealing record).
_INTEGRITY_EXPLAIN = {
    "ok": "The last verify run found no mismatch: no event it checked was changed, removed or "
    "inserted after sealing. Only a full run rechecks every sealed range; unsealed events are "
    "checked once sealed.",
    "warning": "The last verify run found no tampering, but the result needs attention before "
    "it can be relied on.",
    "error": "The last verify run did not finish, so the log was not checked. Fix the cause and "
    "run verify again.",
    "tampered": "",  # the banner's own meaning sentence and findings say it
    "never_ran": "Tamper-evidence is set up, but no verify run has been recorded, so nothing has "
    "been checked yet.",
    "not_configured": "No signing key is set for this dashboard and the log has no sealing "
    "record, so there is nothing to check its events against.",
}
# The panel's tone class drives both the background tint and the medallion colour; the neutral
# case (legacy / not-configured) is named explicitly so it reads as "no alarm", not "unstyled".
_INTEGRITY_STRIP = {"ok": "ok", "warn": "warn", "danger": "danger", "neutral": "neutral"}

# The tamper-evidence docs (design/threat model + the "what to do when it's red" runbook).
_TAMPER_DOCS_URL = "https://github.com/h11t-labs/firm/blob/main/docs/audit/tamper-evidence.md"

#: Hard cap on the ``affected_identifiers`` JSON this page will parse (mirrors
#: :data:`firm.audit.queries._MAX_AFFECTED_JSON`). The verifier bounds the column to a handful of
#: small findings, so a larger blob is corrupt or hostile — rejected before ``json.loads`` and paired
#: with a ``RecursionError`` guard so a deeply-nested payload cannot 500 every render (Bug #3).
_MAX_AFFECTED_JSON = 64 * 1024


def _cause_text(
    cause: str, status: dict[str, Any], verify_max_age: float, anchor_max_age: float
) -> dict[str, str]:
    """The finding for one machine cause token: ``ref``, the piece that needs attention (shown as a
    chip), and ``why``, what is wrong with it — distinct prose per cause (design D22)."""
    if cause == "stale":
        return {
            "ref": "verify",
            "why": f"last ran {_reltime(status['ran_at'])} "
            f"(expected within {_humanize(verify_max_age)})",
        }
    if cause == "sealer_stalled":
        return {
            "ref": "sealer",
            "why": f"stalled — oldest unsealed row {_reltime(status['unsealed_tail_oldest_at'])} "
            f"({_num(status['unsealed_tail_count'])} rows)",
        }
    if cause == "anchor_stale":
        return {
            "ref": "anchor",
            "why": f"stale — newest anchor {_reltime(status['newest_anchor_at'])} "
            f"(expected within {_humanize(anchor_max_age)})",
        }
    if cause == "verify_warnings":
        n = status["warning_count"]
        count = f"{_num(n)} warning{'' if n == 1 else 's'}"
        return {"ref": "verify", "why": f"reported {count} — check sealer and anchor liveness"}
    return {"ref": "", "why": cause}


def _affected_cells(urls: Urls, raw: str | None, base: str = "/audit") -> list[dict[str, Any]]:
    """Parse the verifier's ``affected_identifiers`` — a JSON list of
    ``{"kind", "label", "id"?, "message"?, "verdict"?}`` — into render-ready rows. Each row carries a
    ``chip`` (a link into ``/audit/<id>`` when the finding names a specific row id, else the plain
    label) and the finding's human ``message`` (the "what/why" the banner surfaces). Malformed or
    absent data degrades to a single plain chip rather than hiding the finding; oversized or
    deeply-nested data (a DB-write attacker's DoS attempt — this render runs on every request)
    degrades to one neutral chip without echoing the blob or raising (Bug #3)."""
    if not raw:
        return []
    if len(raw) > _MAX_AFFECTED_JSON:
        return [{"kind": "affected", "chip": "integrity findings unavailable", "message": ""}]
    try:
        items = json.loads(raw)
    except RecursionError:
        return [{"kind": "affected", "chip": "integrity findings unavailable", "message": ""}]
    except (ValueError, TypeError):
        return [{"kind": "affected", "chip": raw, "message": ""}]
    if not isinstance(items, list):
        items = [items]
    cells: list[dict[str, Any]] = []
    for item in items:
        if isinstance(item, dict):
            kind = str(item.get("kind", "affected"))
            label = str(item.get("label", ""))
            message = str(item["message"]) if item.get("message") else ""
            id_ = item.get("id")
            chip: Any = (
                Markup(f'<a href="{escape(urls.path(f"{base}/{id_}"))}">{escape(label)}</a>')
                if isinstance(id_, int)
                else label
            )
            cells.append({"kind": kind, "chip": chip, "message": message})
        else:
            cells.append({"kind": "affected", "chip": str(item), "message": ""})
    return cells


def _integrity_view(
    urls: Urls, state: IntegrityState | None, base: str = "/audit"
) -> dict[str, Any] | None:
    """Build the <Integrity/> component's ready-made data from a derived state, or ``None`` when
    there is no audit part to report on. The component stays dumb: every string, link, and colour
    token it renders is decided here."""
    if state is None:
        return None
    s = state.status
    view: dict[str, Any] = {
        "state": state.state,
        "strip_class": _INTEGRITY_STRIP[state.tone],
        "icon": Markup(_ICONS[_INTEGRITY_ICON[state.state]]),
        "word": _INTEGRITY_WORD[state.state],
        "explain": _INTEGRITY_EXPLAIN[state.state],
        "role_alert": state.state == "tampered",
        # What asks for action is a tinted banner, red or amber; the calm states are plain text.
        "layout": "banner" if state.tone in ("danger", "warn") else "plain",
        "when": None,
        "when_label": "",
        "detail": "",
        "facts": [],
        "headline": "",
        "meaning": "",
        "findings": [],
        "next_step": None,
    }

    if state.tone == "warn":
        view["meaning"] = view["explain"]
        view["next_step"] = Markup(
            '<span class="integrity-verify">Check again: <code>firm-audit verify</code></span>'
            f'<a href="{_TAMPER_DOCS_URL}">read the docs</a>'
        )

    if state.state == "not_configured":
        view["detail"] = "set FIRM_AUDIT_KEY to enable tamper-evidence"
        return view

    if state.state == "never_ran":
        since = state.config.sealing_since
        if since is not None:
            view["detail"] = (
                f"key + sealing active {_reltime(since)} — schedule a firm-audit verify cron"
            )
        else:
            view["detail"] = (
                "key configured — enable sealing, then schedule a firm-audit verify cron"
            )
        view["findings"] = [{"ref": "", "why": view["detail"]}]
        return view

    assert s is not None  # ok/warning/error/tampered always carry a status row

    if state.state == "tampered":
        n = s["tampered_count"]
        view["when"] = _when(s["ran_at"])
        view["when_label"] = "first detected"
        view["headline"] = f"{_num(n)} finding{'' if n == 1 else 's'}"
        # What it means, in plain language — the framing sentence, true for every tamper class
        # (modify / delete / insert / invalid seal or marker), kept as the lead so a non-expert
        # reads the category first.
        view["meaning"] = (
            "Sealed audit data no longer matches its signatures — it was modified, deleted, or "
            "inserted after being recorded."
        )
        # One line per finding: the affected record (a chip linking into /audit/<id> when the
        # verifier named a row id) next to its plain-language reason. A single list, so nothing is
        # said twice — no separate pill row echoing the same labels. Absent per-finding data leaves
        # the generic ``meaning`` above to stand alone.
        view["findings"] = [
            {"ref": c["chip"], "why": c["message"]}
            for c in _affected_cells(urls, s["affected_identifiers"], base)
        ]
        # What to do: verify it yourself, and don't disturb the evidence.
        view["next_step"] = Markup(
            '<span class="integrity-verify">Verify it yourself: '
            "<code>firm-audit verify --full</code></span>"
            '<span class="integrity-caution">Keep the database unchanged — it is the evidence.'
            "</span>"
            f'<a href="{_TAMPER_DOCS_URL}">read the runbook</a>'
        )
        return view

    if state.state == "ok":
        # Distinct facts, each with its own label so they don't blur into one grey run-on,
        # ordered by what matters most at a glance: is the check fresh, how complete is its
        # coverage, is the anchor current, how much recent data isn't sealed yet.
        facts: list[dict[str, Any]] = [
            {"key": "verified", "label": "verified", "value": _when(s["ran_at"])}
        ]
        if s["last_full_coverage_at"] is not None:
            cov = _reltime(s["last_full_coverage_at"])
        else:
            cov = "pending"
        facts.append({"key": "coverage", "label": "full coverage", "value": cov})
        if s["anchor_configured"]:
            facts.append(
                {"key": "anchor", "label": "anchor", "value": _reltime(s["newest_anchor_at"])}
            )
        facts.append(
            {
                "key": "unsealed_tail",
                "label": "unsealed tail",
                "value": f"{_num(s['unsealed_tail_count'])} rows",
            }
        )
        view["facts"] = facts
        return view

    view["when"] = _when(s["ran_at"])
    view["when_label"] = "verified"

    # warning / error: itemize the causes; ERROR leads with the failure message itself (D24).
    items: list[dict[str, str]] = []
    if state.state == "error" and s["error_message"]:
        items.append({"ref": "verify", "why": f"failed: {s['error_message']}"})
    items.extend(
        _cause_text(token, s, state.verify_max_age, state.anchor_max_age) for token in state.causes
    )
    view["findings"] = items
    if items:
        view["headline"] = f"{_num(len(items))} cause{'' if len(items) == 1 else 's'}"
    return view


# -- per-row tamper-evidence status ------------------------------------------------------------
# :func:`firm.audit.queries.row_status` decides a row's status token; this maps it to the small tinted
# shield the events table / detail page shows. Icon shape + tooltip word both carry the meaning, so
# it never rides on colour alone. Tone classes reuse the table's --ok/--warn/--danger/--text-3.
_ROW_STATUS = {
    #  token          icon            tone      word
    "sealed": ("shield-check", "ok", "Sealed & verified"),
    "unsealed": ("shield-alert", "warn", "Signed, not yet sealed"),
    "unprotected": ("shield", "muted", "Unprotected — recorded before tamper-evidence"),
    "tampered": ("shield-x", "danger", "Tampered — failed verification"),
    # A sealed row on a run whose tamper findings were truncated: it is within a seal, but the run
    # flagged more tampered rows than it listed ids for, so the table cannot vouch for THIS row
    # (Bug #8). Warn tone + neutral shield — honest "sealed, not individually verified", not green.
    "unverified": (
        "shield-alert",
        "warn",
        "Sealed, but this run couldn't verify it (findings truncated)",
    ),
}
# Shorter words for the detail page's integrity cell, where the icon already sits beside a label.
_ROW_STATUS_WORD = {
    "sealed": "Sealed & verified",
    "unsealed": "Signed, not yet sealed",
    "unprotected": "Unprotected",
    "tampered": "Tampered",
    "unverified": "Sealed, not individually verified",
}


def _row_status_icon(status: str) -> Markup:
    """The bare tinted shield for a table cell — its ``title`` carries the verdict word."""
    icon, tone, tooltip = _ROW_STATUS[status]
    return Markup('<span class="row-status {}" title="{}">{}</span>').format(
        tone, tooltip, Markup(_ICONS[icon])
    )


def _row_status_cell(status: str) -> Markup:
    """The detail page's integrity value: the tinted shield followed by its word."""
    return Markup("{} {}").format(_row_status_icon(status), _ROW_STATUS_WORD[status])


def audit_page(
    parts: list[str],
    stats: dict[str, Any],
    rows: list[dict[str, Any]],
    filters: dict[str, str],
    *,
    integrity: IntegrityState | None = None,
    row_ctx: dict[str, Any] | None = None,
    actions: list[dict[str, Any]] | None = None,
    now: datetime | None = None,
    total: int = 0,
    page: int = 1,
    per_page: int = AUDIT_DEFAULT_PER_PAGE,
    sort: str = AUDIT_DEFAULT_SORT,
    dir: str = AUDIT_DEFAULT_DIR,
    refresh: int = 10,
    request_path: str = "/audit",
    views: list[dict[str, Any]] | None = None,
    alerts: list[dict[str, Any]] | None = None,
    base: str = "/audit",
    source: dict[str, Any] | None = None,
    backend: str | None = None,
    theme: str = "system",
    urls: Urls = ROOT_URLS,
) -> str:
    """The audit events page, for SQL tables (``base="/audit"``) or an S3 log
    (``base="/audit/s3"``, with its ``source`` strip): the same summary, filters, sorting and
    integrity column either way. ``actions`` (from ``audit_actions``) fills the Action menu;
    ``now`` decides which day headings read "Today" and "Yesterday"."""
    # The per-row status column only appears when tamper-evidence is actually in use; a plain
    # audit log adds no column, no icon (firm.audit.queries.row_status returns None when inactive).
    integrity_active = bool(row_ctx and row_ctx["active"])
    for r in rows:
        r["subject_display"] = _ref_display(r["subject_type"], r["subject_id"], r["subject_label"])
        r["subject_filter"] = _ref_filter(r["subject_type"], r["subject_id"])
        r["actor_display"] = _ref_display(r["actor_type"], r["actor_id"], r["actor_label"])
        r["actor_filter"] = _ref_filter(r["actor_type"], r["actor_id"])
        if row_ctx is not None and row_ctx["active"]:
            status = row_status(r, row_ctx)  # never None here (row_ctx active)
            r["status_icon"] = _row_status_icon(status) if status else Markup("")
        r["trace_short"] = _trace_short(r["correlation_id"]) if r["correlation_id"] else None
        r["change"] = _change_summary(r.get("changes"))
    # In time order the list reads as a journal: one heading per (UTC) day, time of day per row.
    # Under any other sort the days interleave, so each row carries its full date instead.
    by_day = sort in _AUDIT_DAY_SORTS
    today = _utc_naive(now or now_utc()).date()
    previous_day = None
    for r in rows:
        created = _utc_naive(r["created_at"])
        r["time"] = created.strftime("%H:%M:%S" if by_day else "%Y-%m-%d %H:%M")
        day = created.date()
        r["day"] = (
            {"name": _day_name(day, today), "date": f"{day.day} {day:%B %Y}"}
            if by_day and day != previous_day
            else None
        )
        previous_day = day
    show_archive = any(r.get("archived") for r in rows)
    filtered = any(filters.values())
    # The Action menu lists the log's actions; past AUDIT_ACTION_MENU it would hide some, so the
    # field stays free text. A filtered action outside the list is kept, so Apply never drops it.
    action_options = [a["action"] for a in actions or []]
    action_menu = actions is not None and len(action_options) >= stats["actions"]
    if filters.get("action") and filters["action"] not in action_options:
        action_options.insert(0, filters["action"])
    period = filters.get("period", "")
    period_options = [{"value": "", "label": "Any time"}] + [
        {"value": key, "label": label} for key, (label, _) in AUDIT_PERIODS.items()
    ]
    if period and period not in AUDIT_PERIODS:
        period_options.append({"value": period, "label": _period_label(period)})
    return _render(
        "audit.html",
        action_menu=action_menu,
        action_options=action_options,
        period_options=period_options,
        backend=backend,
        summary=_audit_summary(stats),
        tabs=_audit_tabs(urls, base, "events", stats["events"]),
        chips=_audit_chips(urls, filters, sort, dir, per_page, base),
        filtered=filtered,
        total=total,
        all_events=stats["events"],
        span=5 + int(integrity_active) + int(show_archive),
        audit_base=urls.path(base),
        audit_href=_markup_fn(lambda *a, **kw: _audit_href(urls, *a, base=base, **kw)),
        source=source,
        subnav_items=views,
        subnav_alerts=alerts,
        title="Audit",
        parts=parts,
        active_part="audit",
        refresh=refresh,
        request_path=request_path,
        theme=theme,
        urls=urls,
        integrity_view=_integrity_view(urls, integrity, base),
        integrity_active=integrity_active,
        show_archive=show_archive,
        rows=rows,
        filters=filters,
        sort=sort,
        dir=dir,
        per_page=per_page,
        columns=_sort_columns(urls, filters, sort, dir, per_page, base),
        pagination=_pagination(
            page,
            per_page,
            total,
            lambda n: _audit_href(
                urls, filters, sort=sort, dir=dir, page=n, per_page=per_page, base=base
            ),
        ),
        pagesize=_pagesize_options(
            per_page,
            lambda n: _audit_href(urls, filters, sort=sort, dir=dir, per_page=n, base=base),
        ),
    )


def audit_detail_page(
    parts: list[str],
    event: dict[str, Any],
    *,
    row_ctx: dict[str, Any] | None = None,
    back: str = "/audit",
    views: list[dict[str, Any]] | None = None,
    alerts: list[dict[str, Any]] | None = None,
    theme: str = "system",
    request_path: str = "",
    urls: Urls = ROOT_URLS,
) -> str:
    """One event: its facts as a flat definition list (subject, actor and trace linking to the
    events they share), its changes as a before/after table, data and context as collapsible
    JSON, and the objects it is related to."""
    subject = _ref_display(event["subject_type"], event["subject_id"], event["subject_label"])
    actor = _ref_display(event["actor_type"], event["actor_id"], event["actor_label"])

    def narrowed(name: str, value: str) -> Markup:
        return Markup(_audit_href(urls, {name: value}, base=back))

    facts: list[dict[str, Any]] = [
        {
            "label": "Action",
            "value": _mono(event["action"]),
            "href": narrowed("action", event["action"]),
        },
        {
            "label": "Subject",
            "value": subject if subject else _dash(),
            "href": narrowed("subject", _ref_filter(event["subject_type"], event["subject_id"]))
            if subject
            else None,
        },
        {
            "label": "Actor",
            "value": actor if actor else _dash(),
            "href": narrowed("actor", _ref_filter(event["actor_type"], event["actor_id"]))
            if actor
            else None,
        },
        {
            "label": "Correlation ID",
            "value": _mono(event["correlation_id"]) if event["correlation_id"] else _dash(),
            "href": narrowed("correlation_id", event["correlation_id"])
            if event["correlation_id"]
            else None,
        },
        {"label": "Recorded", "value": _when(event["created_at"]), "href": None},
    ]
    if event.get("archived"):
        facts.append({"label": "Archive", "value": "Archived", "href": None})
    # The integrity fact only appears when tamper-evidence is in use (same gate as the table).
    if row_ctx is not None and row_ctx["active"]:
        status = row_status(event, row_ctx)
        if status is not None:
            facts.append({"label": "Integrity", "value": _row_status_cell(status), "href": None})
    return _render(
        "audit_detail.html",
        title=f"Event #{event['id']}",
        parts=parts,
        active_part="audit",
        subnav_items=views,
        subnav_alerts=alerts,
        links=[
            (
                Markup(
                    _audit_href(
                        urls, {"related_to": f"{quote(r['type'], safe='')}:{r['id']}"}, base=back
                    )
                ),
                _ref_display(r["type"], r["id"], r["name"]),
            )
            for r in event.get("references", [])
        ],
        back_url=urls.path(back),
        event=event,
        facts=facts,
        lede=" · ".join(
            [event["action"], *([subject] if subject else []), _dt(_utc_naive(event["created_at"]))]
        )
        + " UTC",
        changes=_change_items(event.get("changes")),
        theme=theme,
        request_path=request_path,
        urls=urls,
    )


def audit_views(
    urls: Urls,
    sources: list[Any],
    *,
    archive: bool,
    active: str,
    overview: bool = False,
) -> list[dict[str, Any]] | None:
    """The audit tab's log picker: one pill per configured log (``Dashboard.audit_sources()``)
    plus the archive, or ``None`` when there is only one, so a plain SQL dashboard looks exactly as
    before. ``active`` is the shown log's key, or ``"archive"``. Named logs carry their storage as
    a tag, since their name alone does not say it. From an overview the pills lead to the other
    log's overview, so the view is kept."""
    tail = "/overview" if overview else ""
    views = [
        {
            "label": source.label,
            "url": urls.path(source.base + tail),
            "active": source.key == active,
            "tag": audit_source_tag(source) if source.key.startswith("log:") else None,
        }
        for source in sources
    ]
    if archive:
        views.append(
            {
                "label": "Archive",
                "url": urls.path("/audit/archive"),
                "active": active == "archive",
                "tag": None,
            }
        )
    return views if len(views) > 1 else None


def audit_alerts(
    urls: Urls, states: list[tuple[Any, IntegrityState | None]], *, own: str | None
) -> list[dict[str, Any]]:
    """The integrity alarms above the log picker: every log's, whichever one is open, so a
    tampered log is not hidden behind a healthy one. ``states`` pairs each source with its state,
    ``None`` when the log could not be read. ``own`` is the key of the log whose full verdict is
    on the page; its line needs no link."""
    alerts = []
    for source, state in states:
        item = _integrity_alarm(urls, state, source.label, source.base)
        if item is None:
            continue
        if source.key == own:
            item["href"] = None
        alerts.append(item)
    return sorted(alerts, key=_alarm_order)


def audit_source_tag(source: Any) -> str:
    """The storage word for an audit log: ``S3``, or the SQL database's name."""
    dialect = getattr(source.log, "dialect", None)
    if dialect is None:
        return "S3"
    return backend_label(dialect.name) or "SQL"


def _endpoint_host(endpoint: str) -> str | None:
    """The host[:port] of a custom S3 endpoint, or ``None`` for an injected client."""
    if endpoint == "injected":
        return None
    return urlsplit(endpoint).netloc or endpoint


def _source_view(
    icon: str, word: str, note: str, store: Any, *extra: tuple[str, str], hint: str = ""
) -> dict:
    """The <Source/> strip's data: which storage this audit view reads and where it lives."""
    facts = [{"label": "bucket", "value": store.bucket}, {"label": "prefix", "value": store.prefix}]
    facts += [{"label": label, "value": value} for label, value in extra]
    if host := _endpoint_host(store.endpoint_url):
        facts.append({"label": "endpoint", "value": host})
    return {"icon": Markup(_ICONS[icon]), "word": word, "note": note, "hint": hint, "facts": facts}


def _event_row(item: dict[str, Any]) -> dict[str, Any]:
    """Display fields shared by the S3 history and archive tables (labels, filters, preview)."""
    subject_type, actor_type = item.get("subject_type"), item.get("actor_type")
    return {
        **item,
        "when": _when(item.get("created_at")),
        "subject_display": _ref_display(
            subject_type, item.get("subject_id"), item.get("subject_label")
        ),
        "subject_filter": _ref_filter(subject_type, item.get("subject_id"))
        if subject_type
        else None,
        "actor_display": _ref_display(actor_type, item.get("actor_id"), item.get("actor_label")),
        "actor_filter": _ref_filter(actor_type, item.get("actor_id")) if actor_type else None,
    }


def s3_source(log: Any) -> dict[str, Any]:
    """The source strip over an S3 audit log's page: same log, objects as storage."""
    view = _source_view(
        "cloud",
        "S3",
        "one immutable object per event",
        log.storage.store,
        ("log id", f"…{log.storage.log_id[-4:]}"),
        hint="Batches assign IDs. Sealing, retention and verification "
        "run under one maintenance lease",
    )
    view["publishers"] = log.storage.publisher_status()
    view["batches"] = log.storage.batch_status()
    return view


def archive_page(
    parts: list[str],
    entries: list[dict[str, Any]],
    key: str,
    archive: Any,
    *,
    batches: list[dict[str, Any]] | None = None,
    batches_next: str | None = None,
    continuation: str | None = None,
    trail: list[str] | None = None,
    page: int | None = 1,
    views: list[dict[str, Any]] | None = None,
    alerts: list[dict[str, Any]] | None = None,
    theme: str = "system",
    urls: Urls = ROOT_URLS,
) -> str:
    """One verified batch when ``key`` is set; otherwise a page of the archive's batches (from
    ``Archive.batches``), each linking to its verified view. ``continuation`` is this page's
    token, ``trail`` the earlier pages' tokens and ``page`` its number (``None`` if unknown)."""
    from firm.audit.event_format import read_event

    seen: set[tuple[str, str, str]] = set()
    rows = []
    for entry in entries:
        identity = entry["source"], entry["stream"], entry["identity"]
        if identity not in seen:
            seen.add(identity)
            event = read_event(entry["event"])
            payload = {
                name: event[name] for name in ("data", "changes", "context") if event.get(name)
            }
            # Name the event the way its source does: SQL row #id, or the S3 event UUID's head.
            envelope_id = (entry.get("envelope") or {}).get("id") or entry["identity"]
            original_id = entry.get("original_id")
            rows.append(
                {
                    **_event_row(event),
                    "origin": entry["source"],
                    "identity": entry["identity"],
                    "event_label": f"#{original_id}"
                    if original_id is not None
                    else envelope_id[:8],
                    "signature": _signature(entry),
                    "payload": payload,
                }
            )
    source = _source_view(
        "archive",
        "Archive",
        "each batch is checksum-verified before it is shown",
        archive.store,
    )
    return _render(
        "audit_archive.html",
        title="Audit · Archive",
        parts=parts,
        active_part="audit",
        subnav_items=views,
        subnav_alerts=alerts,
        theme=theme,
        urls=urls,
        source=source,
        rows=rows,
        key=key,
        # The batch id from ".../archives/v1/<batch id>/manifest.json", shortened like the list.
        batch_label=key.rsplit("/", 2)[-2][:8] if key.count("/") >= 2 else key,
        batches=[_batch_row(urls, batch) for batch in batches or []],
        attention=_archive_attention(batches or []),
        pager=_archive_pager(urls, page, continuation, trail or [], batches_next),
    )


def _archive_attention(batches: list[dict[str, Any]]) -> str | None:
    """One line naming this page's batches that need a hand, or ``None`` when all are complete.
    Only this page: the archive lists forward, so there is no count over all batches."""
    pending = sum(1 for b in batches if b["status"] == "pending")
    unreadable = sum(1 for b in batches if b["status"] == "unreadable")
    parts = []
    if pending:
        parts.append(f"{_num(pending)} {'batch is' if pending == 1 else 'batches are'} pending")
    if unreadable:
        parts.append(
            f"{_num(unreadable)} {'batch cannot' if unreadable == 1 else 'batches cannot'} be read"
        )
    if not parts:
        return None
    return " and ".join(parts) + " on this page."


def _signature(entry: dict[str, Any]) -> dict[str, Any]:
    """An archived row's signature as recorded (shown, not re-checked here): the row MAC and
    its key id, or none. SQL and S3 rows carry it the same way."""
    integrity = entry.get("integrity") or {}
    if integrity.get("row_mac"):
        key_id = integrity.get("key_id")
        return {
            "kind": "signed",
            "icon": Markup(_ICONS["shield-check"]),
            "label": f"signed · key {key_id}" if key_id else "signed",
            "title": "Row MAC recorded when the row was written; restore it with the original "
            "key to re-check it",
        }
    return {
        "kind": "unsigned",
        "icon": None,
        "label": "unsigned",
        "title": "Written without FIRM_AUDIT_KEY: no row MAC",
    }


def _batch_signing(batch: dict[str, Any]) -> dict[str, str] | None:
    """The batch list's Signed cell: signed rows out of the batch's events."""
    signed, count = batch.get("signed"), batch.get("count")
    if signed is None or count is None:
        return None  # pending, unreadable, or a manifest written before signing summaries
    cls = "sig-all" if signed == count else ("text-warn" if signed else "muted")
    return {"cls": cls, "text": f"{_num(signed)} / {_num(count)}"}


def _batch_row(urls: Urls, batch: dict[str, Any]) -> dict[str, Any]:
    """A listed archive batch: short id, a link to verify it, and its manifest summary."""
    manifest_key = batch["manifest_key"]

    def when(field: str) -> Markup:
        value = batch.get(field)
        return _when(datetime.fromisoformat(value) if value else None)

    return {
        **batch,
        "short_id": batch["batch_id"][:8],
        "href": urls.path("/audit/archive") + "?" + urlencode({"key": manifest_key})
        if manifest_key
        else None,
        "first": when("min_created_at"),
        "last": when("max_created_at"),
        "signing": _batch_signing(batch),
        # Which storage the batch's events came from, as the manifest summarises it.
        "origin": " + ".join(str(source).upper() for source in batch.get("sources") or []),
    }


# -- misc --------------------------------------------------------------------------------------


def empty_page(parts: list[str], *, theme: str = "system", urls: Urls = ROOT_URLS) -> str:
    return _render("empty.html", title="firm", parts=parts, active_part="", theme=theme, urls=urls)


def not_found(parts: list[str], *, theme: str = "system", urls: Urls = ROOT_URLS) -> str:
    return _render(
        "not_found.html", title="Not found", parts=parts, active_part="", theme=theme, urls=urls
    )


def auth_page(title: str, message: str, *, theme: str = "system", urls: Urls = ROOT_URLS) -> str:
    # No parts/tabs: this renders before authentication, so it must not reveal the configured parts.
    return _render(
        "auth.html",
        title=title,
        parts=[],
        active_part="",
        message=message,
        theme=theme,
        urls=urls,
    )


def error_page(
    parts: list[str], message: str, *, theme: str = "system", urls: Urls = ROOT_URLS
) -> str:
    return _render(
        "error.html",
        title="Error",
        parts=parts,
        active_part="",
        message=message,
        theme=theme,
        urls=urls,
    )


def s3_page(
    *, kind: str, sources: list[str], urls: Urls, page: dict[str, Any], **context: Any
) -> str:
    views = [
        {"label": k.title(), "url": urls.path("/s3/" + k), "active": k == kind} for k in sources
    ]
    return _render(
        "s3.html",
        title="S3 · " + kind.title(),
        active_part="s3",
        views=views,
        kind=kind,
        urls=urls,
        rows=page["rows"],
        following=page["next"],
        **context,
    )


def s3_job_page(detail: dict[str, Any], **context: Any) -> str:
    """Render a single job using the adapter's configured disclosure policy."""
    return _render(
        "s3_job.html",
        title=f"S3 job {detail['id']}",
        active_part="s3",
        detail=detail,
        refresh=None,
        **context,
    )
