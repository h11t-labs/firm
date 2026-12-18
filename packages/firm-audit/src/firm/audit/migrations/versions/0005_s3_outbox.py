"""Outbox for S3 audit events staged inside a caller's SQL transaction.

Revision ID: 0005
Revises: 0004
"""

from alembic import context, op
from sqlalchemy import Column, Index, MetaData, String, Table, select

from firm._core.schema import dt_type, long_text, pk_bigint
from firm.audit import schema

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Keep the original table shape even when installing newer releases.
    table = Table(
        "firm_audit_s3_outbox",
        MetaData(),
        Column("id", pk_bigint(), primary_key=True),
        Column("stream", String(36), nullable=False),
        Column("entry_id", String(26), nullable=False, unique=True),
        Column("body", long_text(), nullable=False),
        Column("created_at", dt_type(), nullable=False),
        Index("firm_audit_s3_outbox_on_stream_id", "stream", "id"),
    )
    table.create(op.get_bind(), checkfirst=not context.is_offline_mode())


def downgrade() -> None:
    if context.is_offline_mode():
        raise RuntimeError("Audit downgrade requires an online emptiness check")
    if op.get_bind().execute(select(schema.s3_outbox.c.id).limit(1)).first():
        raise RuntimeError("Cannot drop unpublished audit events")
    schema.s3_outbox.drop(op.get_bind(), checkfirst=True)
