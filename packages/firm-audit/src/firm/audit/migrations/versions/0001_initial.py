"""initial schema (firm_audit_events)

Revision ID: 0001
Revises:
Create Date: 2026-06-30
"""

from __future__ import annotations

from alembic import op

from firm.audit import schema

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Keep revision 0002 usable without the reference index introduced in 0003.
    tables = [schema.audit_events, schema.seals, schema.verify_status]
    schema.metadata.create_all(op.get_bind(), tables=tables)


def downgrade() -> None:
    schema.metadata.drop_all(op.get_bind())
