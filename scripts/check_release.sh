#!/usr/bin/env bash
# Run from the repository root. Resolve extras in isolation from the uv workspace.
set -euo pipefail
unset PYTHONPATH
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
dist="$tmp/dist"
uv build --all-packages --out-dir "$dist"
stack=("$dist"/firm_stack-*.whl)
# Cap future PyPI versions without forcing transitive upgrades. Old modules must
# be displaced by the requirements of the new meta-package itself.
for wheel in "$dist"/firm_*.whl; do
    name=$(basename "$wheel")
    rest=${name#*-}
    echo "${name%%-*}<=${rest%%-*}"
done > "$tmp/caps"

install_stack() {
    uv pip install --python "$py" --find-links "$dist" -c "$tmp/caps" \
        "firm-stack[$1] @ file://${stack[0]}"
    uv pip check --python "$py"
    "$py" -I - "$dist" "$1" <<'PY'
import sys
from importlib.metadata import version
from pathlib import Path

from firm.audit import S3Storage
from firm.cache import S3Cache
from firm.channel import S3Channel
from firm.queue import S3Queue

for wheel in Path(sys.argv[1]).glob("firm_*.whl"):
    name, expected, *_ = wheel.name.split("-")
    if name != "firm_ui" or sys.argv[2:] == ["all"]:
        assert version(name) == expected, (name, version(name), expected)
PY
}

uv venv "$tmp/upgrade"
py="$tmp/upgrade/bin/python"
uv pip install --python "$py" 'firm-stack[queue,cache,channel,audit]==1.2.0' \
    firm-core==1.0.1 firm-queue==1.1.0 firm-channel==1.1.0 firm-cache==1.2.0 firm-audit==1.1.0
export FIRM_AUDIT_DATABASE_URL="sqlite:///$tmp/audit.db"
"$py" -I - <<'PY'
import os
from firm.audit import AuditLog

with AuditLog(os.environ["FIRM_AUDIT_DATABASE_URL"]) as log:
    log.record("old", subject=("Invoice", 333))
PY
install_stack queue,cache,channel,audit,s3
"$py" -I - <<'PY'
import os
from alembic import command
from alembic.config import Config
from firm.audit import AuditLog

cfg = Config()
cfg.set_main_option("script_location", "firm.audit:migrations")
command.upgrade(cfg, "head")
with AuditLog(os.environ["FIRM_AUDIT_DATABASE_URL"], create_schema=False) as log:
    assert log.count() == 1
    log.record("new", subject=("Invoice", 333))
    assert log.count() == 2
    assert {event["action"] for event in log.history(subject=("Invoice", 333))} == {"old", "new"}
PY
unset FIRM_AUDIT_DATABASE_URL

uv venv "$tmp/clean"
py="$tmp/clean/bin/python"
install_stack all
"$py" -I -c 'from firm.ui import build_dashboard'
if [[ ${1:-} == --browser ]]; then
    uv pip install --python "$py" pytest playwright
    "$py" -m playwright install --with-deps chromium
    "$py" -m pytest -o addopts=--import-mode=importlib -q tests/ui/test_s3_browser.py
fi
