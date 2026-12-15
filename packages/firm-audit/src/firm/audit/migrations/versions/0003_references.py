"""Index related audit events without rewriting existing signed rows."""

from alembic import context, op
from sqlalchemy import Column, inspect, select

from firm.audit.schema import audit_references

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # The auto-create path may already have created this table.
    bind = op.get_bind()
    if context.is_offline_mode():
        audit_references.create(bind, checkfirst=False)
        return
    audit_references.create(bind, checkfirst=True)
    inspector = inspect(bind)
    name = audit_references.name
    columns = {c["name"]: c for c in inspector.get_columns(name)}
    pk = inspector.get_pk_constraint(name)["constrained_columns"]
    indexes = inspector.get_indexes(name)
    foreign_keys = inspector.get_foreign_keys(name)
    if (
        pk != ["event_id", "position"]
        or set(columns) != set(audit_references.c.keys())
        or any(
            columns[c.name]["nullable"]
            or op.get_context().impl.compare_type(Column(c.name, columns[c.name]["type"]), c)
            for c in audit_references.c
        )
        or any(i["unique"] for i in indexes if i["column_names"] != pk)
        or not any(i["column_names"] == ["ref_type", "ref_id", "event_id"] for i in indexes)
        or not any(
            fk["constrained_columns"] == ["event_id"]
            and fk["referred_table"] == "firm_audit_events"
            and fk["referred_columns"] == ["id"]
            and fk.get("options", {}).get("ondelete", "").upper() == "CASCADE"
            for fk in foreign_keys
        )
    ):
        raise RuntimeError("Incompatible firm_audit_references table")


def downgrade() -> None:
    bind = op.get_bind()
    if context.is_offline_mode():
        raise RuntimeError("Reference downgrade requires an online emptiness check")
    if bind.execute(select(audit_references).limit(1)).first() is not None:
        raise RuntimeError("Cannot drop a populated audit reference index")
    audit_references.drop(bind)
