"""Guardas do fork: o que tem de continuar verdade depois de cada merge do upstream.

O fork mantém um ledger de investimentos e um motor de rentabilidade próprios,
incompatíveis com os do upstream. No merge da v0.14 e no da v0.27 os problemas
não vieram dos conflitos, e sim do que o git mesclou sozinho: código do
upstream que compila, entra sem aviso e só quebra (ou dá número errado) quando
roda. Tudo foi achado rodando a aplicação.

Cada teste aqui prende uma dessas classes de erro. Se um deles falhar depois
de um merge, o merge trouxe de volta algo que o fork tinha decidido não ter:
conserte o merge, não o teste. A lista do que vence em cada arquivo está em
`docs/fork/sincronizacao-upstream.md`.
"""
import ast
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from tests.conftest import TestSessionLocal

APP = Path(__file__).resolve().parent.parent / "app"

# Módulos do upstream que leem o ledger DELES (`AssetTransaction.kind`,
# `.quantity`, `.fee`). Ficam no código para o próximo merge não conflitar,
# mas nenhum módulo do app pode importá-los. O servidor MCP (fora de `app/`)
# é o único que os alcança, e o fork não o roda.
QUARENTENA = {
    "app.services.portfolio_performance_service",
    "app.services.portfolio_invested_service",
    "app.services.price_history_service",
    "app.services.money_weighted_return",
    "app.services.portfolio_risk",
    "app.services.custom_benchmark_service",
    "app.providers.benchmark",
    "app.api.price_history",
}


def _modulo(path: Path) -> str:
    return ".".join(path.relative_to(APP.parent).with_suffix("").parts)


def _importados(path: Path) -> set[str]:
    nomes = set()
    for no in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(no, ast.Import):
            nomes.update(a.name for a in no.names)
        elif isinstance(no, ast.ImportFrom) and no.module:
            nomes.add(no.module)
            nomes.update(f"{no.module}.{a.name}" for a in no.names)
    return nomes


def test_o_ledger_e_o_do_fork():
    """`type`/`qty`/`value`/`fees`, e não `kind`/`quantity`/`fee`."""
    from app.models.asset_transaction import AssetTransaction

    colunas = set(AssetTransaction.__table__.columns.keys())
    assert {"type", "qty", "value", "fees", "user_id"} <= colunas
    assert not colunas & {"kind", "quantity", "fee", "old_units", "new_units",
                          "legacy_quantity_precision"}


def test_nenhum_modulo_do_app_importa_a_quarentena():
    culpados = []
    for path in sorted(APP.rglob("*.py")):
        if _modulo(path) in QUARENTENA:
            continue
        for nome in _importados(path) & QUARENTENA:
            culpados.append(f"{path.relative_to(APP.parent)} importa {nome}")
    assert not culpados, "\n".join(culpados)


def test_rotas_do_ledger_do_upstream_nao_estao_registradas():
    from app.main import app

    caminhos = set(app.openapi()["paths"])
    proibidas = {
        "/api/assets/buy",
        "/api/assets/performance",
        "/api/assets/portfolio-invested",
        "/api/assets/{asset_id}/backfill",
        "/api/assets/transactions/{transaction_id}/",
        "/api/price-history",
    }
    assert not caminhos & proibidas
    assert not [c for c in caminhos if c.startswith("/api/price-history")]
    assert not [c for c in caminhos if "benchmark" in c and "investment-benchmarks" not in c]


def test_rotas_de_investimento_do_fork_estao_registradas():
    from app.main import app

    caminhos = app.openapi()["paths"]
    esperadas = {
        "/api/asset-transactions": {"get"},
        "/api/asset-transactions/sync-dividends": {"post"},
        "/api/assets/{asset_id}/transactions": {"get", "post"},
        "/api/assets/transactions/{transaction_id}": {"delete"},
        "/api/assets/portfolio-trend": {"get"},
        "/api/assets/custodian-summary": {"get"},
        "/api/asset-allocation": {"get"},
        "/api/portfolio/timeseries": {"get"},
        "/api/portfolio/timeseries/by-asset": {"get"},
        "/api/investment-benchmarks/returns": {"get"},
        "/api/fx-rates/current": {"get"},
    }
    for caminho, metodos in esperadas.items():
        assert caminho in caminhos, caminho
        assert metodos <= set(caminhos[caminho]), caminho


def test_sync_de_ativos_das_conexoes_fica_desligado():
    """O sync do upstream grava trades no ledger deles. A interface do upstream
    envia `sync_assets: true` fixo, então o padrão não basta."""
    from app.services.connection_service import _sync_assets_enabled

    assert _sync_assets_enabled(None) is False
    assert _sync_assets_enabled({}) is False
    assert _sync_assets_enabled({"sync_assets": True}) is False


def test_agenda_do_celery_tem_as_tarefas_do_fork():
    from app.worker import celery_app

    agenda = celery_app.conf.beat_schedule
    for entrada in (
        "refresh-market-prices-intraday",
        "refresh-market-prices-close",
        "refresh-market-prices-weekend",
        "sync-dividends-daily",
        "refresh-tesouro-daily",
        "refresh-cdb-daily",
        "sync-fx-rates-daily",
    ):
        assert entrada in agenda, entrada
    # A entrada única do upstream para cotações; o fork a trocou pelas três acima.
    assert "refresh-market-prices-daily" not in agenda


def test_cambio_vem_do_ptax_em_todos_os_caminhos():
    """O upstream instancia o OpenExchangeRates em `sync_rates` e `fetch_rates`.
    No fork os dois usam o PTAX do Banco Central; uma segunda fonte gravando na
    mesma tabela `fx_rates` mudaria a conversão dos ativos em dólar."""
    fonte = (APP / "services" / "fx_rate_service.py").read_text(encoding="utf-8")
    assert "OpenExchangeRatesProvider(" not in fonte
    assert fonte.count("BcbPtaxProvider()") == 2


def test_backup_cobre_ou_exclui_todas_as_tabelas_do_fork():
    """O backup do upstream se recusa a exportar se existir tabela com
    `workspace_id` que ele não conhece. As do fork têm de estar na lista."""
    from app.services.backup_service import uncovered_workspace_tables

    assert uncovered_workspace_tables() == set()


# --- Fumaça das tarefas agendadas do fork -----------------------------------
#
# A tarefa diária de proventos ficou quebrada de 22/05/2026 em diante sem que
# nada acusasse: um merge do upstream mudou o que `_make_session_maker` devolve
# e a tarefa, que engole a exceção, passou a falhar em toda execução. Estes
# testes só rodam o corpo de cada tarefa com o banco vazio, o bastante para
# pegar esse tipo de quebra.

def _fabrica_como_a_real():
    """Mesmo formato do `_make_session_maker` de asset_tasks: (engine, fábrica)."""
    return SimpleNamespace(dispose=AsyncMock()), TestSessionLocal


@pytest.mark.asyncio
async def test_tarefa_de_regras_de_crescimento_roda(clean_db):
    from app.tasks import asset_tasks

    with patch.object(asset_tasks, "_make_session_maker", _fabrica_como_a_real):
        assert await asset_tasks._apply_growth_rules() == 0


@pytest.mark.asyncio
async def test_tarefa_de_cotacoes_roda(clean_db):
    from app.tasks import asset_tasks

    with patch.object(asset_tasks, "_make_session_maker", _fabrica_como_a_real):
        resultado = await asset_tasks._refresh_market_prices()
    assert resultado["refreshed"] == 0


@pytest.mark.xfail(
    strict=True,
    raises=TypeError,
    reason="Defeito conhecido do fork desde 22/05/2026: `_sync_dividends` passa "
           "adiante a tupla (engine, fábrica). O conserto ficou para depois do "
           "merge da v0.27 (decisão D4). Ao consertar, este xfail passa a falhar: "
           "remova a marca.",
)
@pytest.mark.asyncio
async def test_tarefa_de_proventos_roda(clean_db):
    from app.tasks import asset_tasks

    with patch.object(asset_tasks, "_make_session_maker", _fabrica_como_a_real):
        resultado = await asset_tasks._sync_dividends()
    assert resultado["created"] == 0


@pytest.mark.asyncio
async def test_tarefas_de_renda_fixa_rodam(clean_db):
    from app.tasks import rf_tasks

    with patch.object(rf_tasks, "_make_session_maker", lambda: TestSessionLocal), \
            patch.object(rf_tasks, "_fetch_tesouro_pu_today",
                         lambda: {("Tesouro Selic", "2029-03-01"): 15000.0}):
        tesouro = await rf_tasks._refresh_tesouro_assets()
        cdb = await rf_tasks._refresh_cdb_assets()
    assert tesouro["refreshed"] == 0
    assert cdb["refreshed"] == 0
