"""scope asset external IDs to workspaces

Revision ID: u077
Revises: u076
Create Date: 2026-08-30
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# FORK: no upstream esta migration e a 077. O fork ja tinha uma 077 propria,
# entao as dez que colidem (075-084) levam o prefixo "u" e entram depois da
# 084 do fork. Da 085 em diante os numeros do upstream valem como vem.
revision: str = "u077"
down_revision: Union[str, None] = "u076"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def _duplicate_external_id(scope_column: str):
    queries = {
        "workspace_id": sa.text(
            """
            SELECT workspace_id AS scope_id, source, external_id, count(*) AS row_count
            FROM assets
            WHERE external_id IS NOT NULL
            GROUP BY workspace_id, source, external_id
            HAVING count(*) > 1
            LIMIT 1
            """
        ),
        "user_id": sa.text(
            """
            SELECT user_id AS scope_id, source, external_id, count(*) AS row_count
            FROM assets
            WHERE external_id IS NOT NULL
            GROUP BY user_id, source, external_id
            HAVING count(*) > 1
            LIMIT 1
            """
        ),
    }
    return (
        op.get_bind()
        .execute(queries[scope_column])
        .mappings()
        .first()
    )


def _require_unique_external_ids(scope_column: str) -> None:
    duplicate = _duplicate_external_id(scope_column)
    if duplicate is None:
        return
    raise RuntimeError(
        "Cannot change the asset external ID index because duplicate records "
        f"exist for {scope_column}={duplicate['scope_id']}, "
        f"source={duplicate['source']!r}, external_id={duplicate['external_id']!r} "
        f"({duplicate['row_count']} rows). Reconcile those assets and rerun the migration."
    )


def upgrade() -> None:
    _require_unique_external_ids("workspace_id")
    op.drop_index("ux_assets_user_source_external", table_name="assets")
    op.create_index(
        "ux_assets_workspace_source_external",
        "assets",
        ["workspace_id", "source", "external_id"],
        unique=True,
        postgresql_where=sa.text("external_id IS NOT NULL"),
    )


def downgrade() -> None:
    _require_unique_external_ids("user_id")
    op.drop_index("ux_assets_workspace_source_external", table_name="assets")
    op.create_index(
        "ux_assets_user_source_external",
        "assets",
        ["user_id", "source", "external_id"],
        unique=True,
        postgresql_where=sa.text("external_id IS NOT NULL"),
    )
