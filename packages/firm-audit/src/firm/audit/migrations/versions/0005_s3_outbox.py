"""Outbox for S3 audit events staged inside a caller's SQL transaction.

Revision ID: 0005
Revises: 0004
"""

from alembic import op
from firm.audit import schema

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    schema.s3_outbox.create(op.get_bind(), checkfirst=True)


def downgrade() -> None:
    schema.s3_outbox.drop(op.get_bind(), checkfirst=True)
