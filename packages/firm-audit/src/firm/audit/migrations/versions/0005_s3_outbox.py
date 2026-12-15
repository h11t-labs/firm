"""Outbox for S3 audit events staged inside a caller's SQL transaction.

Revision ID: 0005
Revises: 0004
"""

from alembic import context, op
from sqlalchemy import select
from firm.audit import schema

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    schema.s3_outbox.create(op.get_bind(), checkfirst=True)


def downgrade() -> None:
    if context.is_offline_mode():
        raise RuntimeError("Audit downgrade requires an online emptiness check")
    if op.get_bind().execute(select(schema.s3_outbox).limit(1)).first():
        raise RuntimeError("Cannot drop unpublished audit events")
    schema.s3_outbox.drop(op.get_bind(), checkfirst=True)
