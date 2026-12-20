"""Preserve eight decimal places in holding quantities.

Revision ID: 145
Revises: 144

FORK: reescrita. O original (upstream 4ce46f83) também alarga
`asset_transactions.quantity` e cria `asset_transactions.legacy_quantity_precision`.
O ledger do fork não tem `quantity` (a coluna aqui é `qty`), então esse trecho
falharia. Fica só a parte de `assets.units`, que o modelo do upstream declara
como Numeric(17, 8). Alargar a escala não altera nenhum valor gravado.

`asset_transactions.qty` segue em Numeric(15, 6); levá-la a oito casas é uma
mudança à parte, fora deste merge.
"""

import sqlalchemy as sa
from alembic import op

revision = "145"
down_revision = "144"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.alter_column(
        "assets", "units", type_=sa.Numeric(17, 8),
        existing_type=sa.Numeric(15, 6), existing_nullable=True,
    )


def downgrade() -> None:
    op.alter_column(
        "assets", "units", type_=sa.Numeric(15, 6),
        existing_type=sa.Numeric(17, 8), existing_nullable=True,
    )
