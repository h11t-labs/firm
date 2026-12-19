"""Durable audit archive policy, batches, and exact membership.

Revision ID: 0004
Revises: 0003
"""

from alembic import context, op
from sqlalchemy import select
from firm.audit import schema

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for table in (
        schema.archive_policy,
        schema.archive_batches,
        schema.archive_members,
        schema.archive_imports,
    ):
        table.create(op.get_bind(), checkfirst=True)


def downgrade() -> None:
    if context.is_offline_mode():
        raise RuntimeError("Audit downgrade requires an online emptiness check")
    for table in (schema.archive_imports, schema.archive_members, schema.archive_batches):
        if op.get_bind().execute(select(table).limit(1)).first():
            raise RuntimeError("Cannot drop populated archive tables")
    policy = op.get_bind().execute(select(schema.archive_policy)).one()
    if policy.stream or policy.destination:
        raise RuntimeError("Cannot disable an active archive policy")
    for table in (
        schema.archive_imports,
        schema.archive_members,
        schema.archive_batches,
        schema.archive_policy,
    ):
        table.drop(op.get_bind(), checkfirst=True)
