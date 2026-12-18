"""Bind outbox rows to the S3 destination. Never guess a legacy row's target."""

from alembic import context, op
import sqlalchemy as sa

revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None
_table = "firm_audit_s3_outbox"


def upgrade() -> None:
    # A standalone create_outbox() may already have upgraded the table.
    if context.is_offline_mode() or not any(
        c["name"] == "destination" for c in sa.inspect(op.get_bind()).get_columns(_table)
    ):
        op.add_column(_table, sa.Column("destination", sa.String(64)))


def downgrade() -> None:
    if context.is_offline_mode() or op.get_bind().execute(
        sa.select(sa.literal(1)).select_from(sa.table(_table)).limit(1)
    ).first():
        raise RuntimeError("Cannot remove destination binding from unpublished audit events")
    op.drop_column(_table, "destination")
