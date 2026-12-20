"""let the asset ledger record stock splits (sem efeito no fork)

Revision ID: 115
Revises: 114
Create Date: 2026-10-29

FORK: reescrita. O original (upstream 8e00d07e) acrescenta `old_units` e
`new_units` a `asset_transactions` e uma CHECK constraint que usa a coluna
`kind`. O ledger do fork não tem `kind`: o tipo do lançamento fica em `type`,
com dez valores, e um desdobramento entra como DEPOSIT. A constraint não
compila neste esquema, e as duas colunas não teriam quem as lesse.

A revisão continua existindo, vazia, para a cadeia do upstream seguir sem
renumeração (114 -> 115 -> 116).
"""

from typing import Sequence, Union

revision: str = "115"
down_revision: Union[str, None] = "114"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
