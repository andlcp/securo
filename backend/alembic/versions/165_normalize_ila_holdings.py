"""Add the agorot-import marker to assets (conversão ILA -> ILS fora do fork).

Revision ID: 165
Revises: 164

FORK: reescrita. O original converte para shekels os ativos cotados em agorot
(moeda `ILA`): valores, preços e o ledger. O UPDATE do ledger cita `fee`,
coluna que o fork não tem (aqui é `fees`), e falha na análise do SQL mesmo sem
nenhum ativo em ILA.

O fork nunca teve ativo em ILA (conferido em produção em 20/12/2026: só BRL e
USD). Fica só a coluna `assets.legacy_agorot_imports`, que o modelo do upstream
declara. Se um dia existir ativo em ILA, a migration para em vez de deixá-lo
sem converter.
"""

import sqlalchemy as sa
from alembic import op

revision = "165"
down_revision = "164"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    if bind.execute(sa.text("SELECT 1 FROM assets WHERE currency = 'ILA' LIMIT 1")).first():
        raise RuntimeError(
            "Existe ativo em ILA. A conversão para ILS do upstream foi retirada "
            "desta migration no fork porque usa colunas do ledger deles; ela "
            "precisa ser adaptada ao ledger do fork antes de seguir."
        )
    columns = {c["name"] for c in sa.inspect(bind).get_columns("assets")}
    if "legacy_agorot_imports" not in columns:
        op.add_column(
            "assets",
            sa.Column("legacy_agorot_imports", sa.Boolean(), nullable=False, server_default=sa.false()),
        )


def downgrade() -> None:
    # Como no original: a coluna fica.
    pass
