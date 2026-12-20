"""keep selected transactions in balances but out of P/L calculations

Revision ID: 085
Revises: u084
Create Date: 2026-08-24
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "085"
# FORK: a 084 do upstream e a u084 aqui (ver u075-u084).
down_revision: Union[str, None] = "u084"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "transactions",
        sa.Column(
            "exclude_from_pnl",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
    )


def downgrade() -> None:
    op.drop_column("transactions", "exclude_from_pnl")
