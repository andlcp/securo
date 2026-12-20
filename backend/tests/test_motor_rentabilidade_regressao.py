"""Regressão do motor de rentabilidade: o motor REAL, sobre uma carteira fixa.

Os outros testes de rentabilidade conferem uma cópia da fórmula ou os
argumentos de uma chamada. Nenhum roda `_compute_timeseries_uncached`. Por
isso uma suíte verde não dizia nada sobre o número que aparece na tela.

Este teste monta uma carteira pequena no banco de teste, congela tudo o que
vem de fora (cotações, CDI, câmbio, a data de hoje) e compara a série diária
inteira com um arquivo de referência gravado em `tests/golden/`.

O arquivo de referência registra o comportamento ATUAL, inclusive o que se
sabe estar errado. O objetivo não é dizer que o número está certo, e sim que
ele não mudou sem alguém decidir. Foi escrito antes do merge do upstream
v0.27: o merge tem de passar aqui sem regravar o arquivo.

Quando uma mudança de número for intencional, regrave e revise o diff:

    ATUALIZAR_GOLDEN=1 pytest tests/test_motor_rentabilidade_regressao.py

O card do ativo (`rent_pct`, `gain_loss`) só é conferido nos ativos a
mercado. Nos demais ele depende do último valor gravado, que `get_assets`
busca com DISTINCT ON, coisa que o SQLite dos testes não tem.
"""
import json
import os
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from app.models.asset import Asset
from app.models.asset_transaction import AssetTransaction
from app.models.asset_value import AssetValue
from app.models.fx_rate import FxRate
from app.services import asset_service
from app.services import portfolio_timeseries_service as motor

GOLDEN = Path(__file__).parent / "golden" / "motor_rentabilidade.json"

# Segunda-feira. A última cotação de fechamento é de sexta, 28/03, e a
# cotação ao vivo dos ativos é de hoje: exercita a borda "hoje usa a
# cotação mais nova".
HOJE = date(2025, 3, 31)
INICIO = date(2025, 1, 2)


class _DataCongeladaMeta(type):
    def __instancecheck__(cls, obj):
        return isinstance(obj, date)


class _DataCongelada(date, metaclass=_DataCongeladaMeta):
    """`date` com `today()` fixo. O motor chama `date.today()` direto."""

    @classmethod
    def today(cls):
        return date(HOJE.year, HOJE.month, HOJE.day)


def _dias_uteis(ate: date) -> list[date]:
    out, d = [], INICIO
    while d <= ate:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


def _serie(base: float, tendencia: float) -> dict[str, float]:
    """Fechamentos determinísticos: tendência linear mais um zigue-zague.
    Só soma e multiplicação, para dar o mesmo resultado em qualquer máquina."""
    return {
        d.isoformat(): round(base * (1 + tendencia * i + 0.01 * ((i * 7) % 5 - 2)), 4)
        for i, d in enumerate(_dias_uteis(date(2025, 3, 28)))
    }


def _serie_com_desdobramento() -> dict[str, float]:
    """Fechamentos como o provedor entrega depois do des-ajuste: o preço
    cai pela metade no dia do desdobramento 2:1 (10/02)."""
    out = {}
    for iso, p in _serie(20.0, 0.001).items():
        out[iso] = p if iso < "2025-02-10" else round(p / 2, 4)
    return out


COTACOES = {
    "ACAO3.SA": _serie(10.0, 0.004),
    "USAC": _serie(100.0, 0.002),
    "DESD3.SA": _serie_com_desdobramento(),
    "VEND3.SA": _serie(25.0, 0.003),
}

CDI_MENSAL = {(2025, 1): 0.0101, (2025, 2): 0.0099, (2025, 3): 0.0096}


async def _cotacoes_falsas(symbol: str, start: date, end: date) -> dict[str, float]:
    return {
        iso: p for iso, p in COTACOES[symbol].items()
        if start.isoformat() <= iso <= end.isoformat()
    }


def _tx(ativo, dia, tipo, qty=None, price=None, value=None, fees="0"):
    return AssetTransaction(
        user_id=ativo.user_id, workspace_id=ativo.workspace_id, asset_id=ativo.id,
        date=dia, type=tipo,
        qty=Decimal(str(qty)) if qty is not None else None,
        price=Decimal(str(price)) if price is not None else None,
        value=Decimal(str(value)) if value is not None else None,
        fees=Decimal(fees),
    )


def _av(ativo, dia, valor):
    return AssetValue(asset_id=ativo.id, workspace_id=ativo.workspace_id,
                      amount=Decimal(str(valor)), date=dia)


async def _montar_carteira(session, user, workspace):
    def ativo(nome, classe, **kw):
        a = Asset(user_id=user.id, workspace_id=workspace.id, name=nome,
                  type=kw.pop("type", "stock"), asset_class=classe,
                  currency=kw.pop("currency", "BRL"), **kw)
        session.add(a)
        return a

    cotado_hoje = datetime(2025, 3, 31, 15, 0, tzinfo=timezone.utc)

    def a_mercado(nome, classe, ticker, units, last_price, **kw):
        return ativo(nome, classe, valuation_method="market_price", ticker=ticker,
                     units=Decimal(str(units)), last_price=Decimal(str(last_price)),
                     last_price_at=cotado_hoje, **kw)

    # Ação com duas compras, venda parcial, dividendo e JCP com imposto.
    acao = a_mercado("ACAO3", "ACOES", "ACAO3.SA", 120, 13.5)
    # Ação em dólar com dividendo e retenção na fonte.
    usac = a_mercado("USAC", "STOCKS_US", "USAC", 10, 110, currency="USD")
    # Ação desdobrada 2:1: as cotas novas entram por DEPOSIT sem valor.
    desd = a_mercado("DESD3", "ACOES", "DESD3.SA", 200, 10.6)
    # Posição encerrada com SELL registrada.
    vend = a_mercado("VEND3", "ACOES", "VEND3.SA", 0, 27,
                     is_archived=True, sell_date=date(2025, 2, 20))
    # Renda fixa com compra e resgate parcial lançados.
    cdb = ativo("CDB Banco Teste 110% CDI", "RENDA_FIXA", type="investment",
                valuation_method="manual", purchase_date=date(2025, 1, 8))
    # Renda fixa SEM lançamentos: o aporte de fevereiro só aparece como
    # salto de valor, e o motor o deduz pela heurística do CDI.
    selic = ativo("Tesouro Selic 2029", "RENDA_FIXA", type="investment",
                  valuation_method="manual")
    # Sem lançamentos e fora do CDI: heurística de tolerância fixa.
    fundo = ativo("Fundo Multimercado", "OUTRO", type="investment",
                  valuation_method="manual")
    # Encerrada sem lançamentos, com o marcador de valor zero pós-venda.
    ipca = ativo("Tesouro IPCA 2026", "RENDA_FIXA", type="investment",
                 valuation_method="manual", is_archived=True,
                 sell_date=date(2025, 2, 12))
    await session.flush()

    session.add_all([
        _tx(acao, date(2025, 1, 6), "BUY", qty=100, price=10, value=1000),
        _tx(acao, date(2025, 2, 3), "BUY", qty=50, price=12, value=600),
        _tx(acao, date(2025, 2, 17), "DIVIDEND", value=45),
        _tx(acao, date(2025, 3, 10), "SELL", qty=30, price=13, value=390),
        _tx(acao, date(2025, 3, 17), "JCP", value=20, fees="3"),

        _tx(usac, date(2025, 1, 15), "BUY", qty=10, price=100, value=1000),
        _tx(usac, date(2025, 3, 3), "DIVIDEND", value=5, fees="1.5"),

        _tx(desd, date(2025, 1, 10), "BUY", qty=100, price=20, value=2000),
        _tx(desd, date(2025, 2, 10), "DEPOSIT", qty=100),

        _tx(vend, date(2025, 1, 7), "BUY", qty=40, price=25, value=1000),
        _tx(vend, date(2025, 2, 20), "SELL", qty=40, price=27, value=1080),

        _tx(cdb, date(2025, 1, 8), "BUY", value=10000),
        _tx(cdb, date(2025, 3, 12), "SELL", value=4000),
    ])
    session.add_all([
        _av(cdb, date(2025, 1, 8), 10000), _av(cdb, date(2025, 1, 31), 10080),
        _av(cdb, date(2025, 2, 28), 10170), _av(cdb, date(2025, 3, 31), 6230),

        _av(selic, date(2025, 1, 2), 5000), _av(selic, date(2025, 1, 31), 5050),
        _av(selic, date(2025, 2, 28), 8100), _av(selic, date(2025, 3, 31), 8180),

        _av(fundo, date(2025, 1, 2), 3000), _av(fundo, date(2025, 2, 14), 3050),
        _av(fundo, date(2025, 3, 14), 3900),

        _av(ipca, date(2025, 1, 2), 2000), _av(ipca, date(2025, 1, 31), 2020),
        _av(ipca, date(2025, 2, 28), 0),
    ])
    # Câmbio USD→BRL só em dia útil, até sexta: sem linha para hoje, como o
    # PTAX do fork.
    session.add_all([
        FxRate(base_currency="USD", quote_currency="BRL", date=d, source="bcb_ptax",
               rate=Decimal(str(round(5.0 + 0.01 * i + 0.02 * ((i * 3) % 4), 4))))
        for i, d in enumerate(_dias_uteis(date(2025, 3, 28)))
    ])
    await session.commit()


def _primeira_diferenca(esperado, atual, caminho=""):
    if isinstance(esperado, dict) and isinstance(atual, dict):
        for k in sorted(set(esperado) | set(atual)):
            if k not in esperado or k not in atual:
                return f"{caminho}/{k}: chave só de um lado"
            dif = _primeira_diferenca(esperado[k], atual[k], f"{caminho}/{k}")
            if dif:
                return dif
        return None
    if isinstance(esperado, list) and isinstance(atual, list):
        if len(esperado) != len(atual):
            return f"{caminho}: {len(esperado)} linhas esperadas, {len(atual)} obtidas"
        for i, (e, a) in enumerate(zip(esperado, atual)):
            dif = _primeira_diferenca(e, a, f"{caminho}[{i}]")
            if dif:
                return dif
        return None
    if esperado != atual:
        return f"{caminho}: esperado {esperado!r}, obtido {atual!r}"
    return None


@pytest.mark.asyncio
async def test_serie_diaria_e_cards_nao_mudam(session, test_user, test_workspace,
                                              monkeypatch):
    monkeypatch.setattr(motor, "date", _DataCongelada)
    monkeypatch.setattr(asset_service, "date", _DataCongelada)
    monkeypatch.setattr(motor, "fetch_yahoo_close_history", _cotacoes_falsas)
    monkeypatch.setattr(motor, "_CDI_MONTHLY", dict(CDI_MENSAL))
    monkeypatch.setattr(motor, "_CDI_FETCHED", True)

    await _montar_carteira(session, test_user, test_workspace)

    async def serie(**filtro):
        return await motor._compute_timeseries_uncached(
            session, test_user, since_start=True, granularity="daily", **filtro)

    consolidado = await serie()

    # Âncoras feitas à mão, para o arquivo de referência não ser a única
    # prova de que o cenário faz o que diz.
    assert consolidado[0]["month_end"] == "2025-01-01"
    assert consolidado[-1]["month_end"] == HOJE.isoformat()
    ultimo = consolidado[-1]["by_class"]
    assert ultimo["RENDA_FIXA"] == 6230 + 8180          # CDB + Selic; IPCA vendido
    assert ultimo["OUTRO"] == 3900
    assert ultimo["ACOES"] == 120 * 13.5 + 200 * 10.6   # cotação ao vivo de hoje

    cards = {
        a.name: {k: getattr(a, k) for k in
                 ("units", "current_value", "invested_total", "gain_loss", "rent_pct")}
        for a in await asset_service.get_assets(
            session, test_workspace.id, include_archived=True)
        if a.valuation_method == "market_price"
    }

    atual = {
        "consolidado": consolidado,
        "por_classe": {c: await serie(asset_classes=[c])
                       for c in ("ACOES", "STOCKS_US", "RENDA_FIXA", "OUTRO")},
        "cards_a_mercado": cards,
    }
    atual = json.loads(json.dumps(atual))  # mesmas conversões do arquivo

    if os.environ.get("ATUALIZAR_GOLDEN") == "1":
        GOLDEN.parent.mkdir(exist_ok=True)
        GOLDEN.write_text(
            json.dumps(atual, indent=1, sort_keys=True, ensure_ascii=False) + "\n",
            encoding="utf-8")
        pytest.skip(f"arquivo de referência regravado em {GOLDEN}")

    esperado = json.loads(GOLDEN.read_text(encoding="utf-8"))
    dif = _primeira_diferenca(esperado, atual)
    assert dif is None, (
        "O motor de rentabilidade mudou de número. Primeira diferença: " + dif
    )
