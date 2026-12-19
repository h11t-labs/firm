"""Index unchanged archive members without duplicating audit payloads."""

from alembic import context, op
from sqlalchemy import select

from firm.audit import schema
from firm.audit.storage.sql.archive_index import index_members

revision = "0007"
down_revision = "0006"
branch_labels = None
depends_on = None


def upgrade() -> None:
    conn = op.get_bind()
    schema.archive_index.create(conn, checkfirst=not context.is_offline_mode())
    if context.is_offline_mode():
        return
    stream = conn.scalar(select(schema.archive_policy.c.stream))
    if not stream:
        return
    member, cached = schema.archive_members, schema.archive_index
    after = None
    while True:
        stmt = select(member.c.event_id).outerjoin(
            cached, cached.c.event_id == member.c.event_id
        ).where(cached.c.event_id.is_(None))
        if after is not None:
            stmt = stmt.where(member.c.event_id > after)
        ids = list(conn.scalars(stmt.order_by(member.c.event_id).limit(400)))
        if not ids:
            return
        index_members(conn, stream, ids)
        after = ids[-1]


def downgrade() -> None:
    schema.archive_index.drop(op.get_bind())
