"""Sync de proventos: a tarefa diária roda, lança, não repete e avisa a série.

A tarefa ficou sete meses falhando em silêncio (22/05 a 20/12/2026): passava
adiante a tupla que `_make_session_maker` devolve, e o wrapper do Celery
engolia o TypeError. Não havia teste que executasse nem a tarefa nem o serviço.
"""
from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import select

from app.models.asset import Asset
from app.models.asset_transaction import AssetTransaction
from app.models.portfolio_daily_snapshot import PortfolioDailySnapshot
from app.services import dividend_sync_service
from app.tasks import asset_tasks
from tests.conftest import TestSessionLocal

PAGAMENTO = date(2025, 3, 5)


async def _carteira(session, user, workspace) -> Asset:
    ativo = Asset(
        user_id=user.id, workspace_id=workspace.id, name="TEST3", type="stock",
        currency="BRL", valuation_method="market_price", ticker="TEST3.SA",
        units=Decimal("100"), purchase_date=date(2025, 1, 2),
    )
    session.add(ativo)
    await session.flush()
    session.add(AssetTransaction(
        user_id=user.id, workspace_id=workspace.id, asset_id=ativo.id,
        date=date(2025, 1, 2), type="BUY", qty=Decimal("100"),
        price=Decimal("10"), value=Decimal("1000"), fees=Decimal("0"),
    ))
    # Série já materializada de 01/03 a 10/03.
    session.add_all([
        PortfolioDailySnapshot(user_id=user.id, workspace_id=workspace.id,
                               date=date(2025, 3, dia), payload={"month_end": f"2025-03-{dia:02d}"})
        for dia in range(1, 11)
    ])
    await session.commit()
    return ativo


def _provedores_falsos():
    """Um dividendo de R$ 0,50 por cota pago em 05/03, sem ir à rede."""
    async def fetch(asset, brapi_token, brapi_enabled):
        return [{"date": PAGAMENTO.isoformat(), "amount": 0.5, "type": "DIVIDEND"}], "yfinance"

    return (
        patch.object(dividend_sync_service, "_fetch_for_asset", fetch),
        patch.object(dividend_sync_service, "_probe_brapi_dividends", AsyncMock(return_value=False)),
    )


async def _proventos(session, ativo) -> list[AssetTransaction]:
    return list((await session.execute(
        select(AssetTransaction).where(
            AssetTransaction.asset_id == ativo.id, AssetTransaction.type == "DIVIDEND")
    )).scalars().all())


@pytest.mark.asyncio
async def test_sync_lanca_o_provento_e_refaz_a_serie_a_partir_do_pagamento(
        session, test_user, test_workspace):
    ativo = await _carteira(session, test_user, test_workspace)
    fetch, probe = _provedores_falsos()
    with fetch, probe:
        resultado = await dividend_sync_service.sync_user_dividends(session, test_user.id)

    assert resultado["created"] == 1
    lancados = await _proventos(session, ativo)
    assert [(t.date, t.value, t.source) for t in lancados] == [
        (PAGAMENTO, Decimal("50.00"), "yfinance")]   # 100 cotas x 0,50

    # A rentabilidade muda do dia do pagamento em diante: essas linhas saem
    # para serem refeitas; as anteriores continuam valendo.
    restantes = sorted((await session.execute(
        select(PortfolioDailySnapshot.date).where(PortfolioDailySnapshot.user_id == test_user.id)
    )).scalars().all())
    assert restantes == [date(2025, 3, dia) for dia in range(1, 5)]


@pytest.mark.asyncio
async def test_sync_repetido_nao_duplica_nem_mexe_na_serie(session, test_user, test_workspace):
    ativo = await _carteira(session, test_user, test_workspace)
    fetch, probe = _provedores_falsos()
    with fetch, probe:
        await dividend_sync_service.sync_user_dividends(session, test_user.id)
        session.add(PortfolioDailySnapshot(
            user_id=test_user.id, workspace_id=test_workspace.id, date=PAGAMENTO, payload={}))
        await session.commit()
        segunda = await dividend_sync_service.sync_user_dividends(session, test_user.id)

    assert segunda["created"] == 0
    assert len(await _proventos(session, ativo)) == 1
    refeita = (await session.execute(
        select(PortfolioDailySnapshot.date).where(PortfolioDailySnapshot.date == PAGAMENTO)
    )).scalars().all()
    assert refeita == [PAGAMENTO]   # nada novo, nada a refazer


@pytest.mark.asyncio
async def test_a_tarefa_agendada_lanca_o_provento(session, test_user, test_workspace):
    """O corpo da tarefa do Celery, com a fábrica de sessões no formato real."""
    ativo = await _carteira(session, test_user, test_workspace)
    engine = SimpleNamespace(dispose=AsyncMock())
    fetch, probe = _provedores_falsos()
    with fetch, probe, patch.object(asset_tasks, "_make_session_maker",
                                    lambda: (engine, TestSessionLocal)):
        resultado = await asset_tasks._sync_dividends()

    assert resultado["created"] == 1 and resultado["failures"] == 0
    engine.dispose.assert_awaited_once()
    assert len(await _proventos(session, ativo)) == 1


@pytest.mark.asyncio
async def test_proventos_vem_so_do_yahoo_mesmo_com_chave_do_brapi(
        session, test_user, test_workspace, monkeypatch):
    """Com as duas fontes misturadas o mesmo pagamento entrava duas vezes
    (data-ex numa, data de pagamento na outra)."""
    ativo = await _carteira(session, test_user, test_workspace)
    monkeypatch.setattr(dividend_sync_service.get_settings(), "brapi_api_key", "chave-de-teste",
                        raising=False)
    brapi = AsyncMock(return_value=[{"date": "2025-03-20", "amount": 0.5, "type": "JCP"}])
    yahoo = AsyncMock(return_value=[{"date": PAGAMENTO.isoformat(), "amount": 0.5}])
    with patch.object(dividend_sync_service, "fetch_brapi_dividends", brapi), \
            patch.object(dividend_sync_service, "fetch_yahoo_dividends", yahoo):
        resultado = await dividend_sync_service.sync_user_dividends(session, test_user.id)

    brapi.assert_not_awaited()
    assert resultado["created"] == 1
    assert [(t.type, t.source) for t in await _proventos(session, ativo)] == [("DIVIDEND", "yfinance")]


@pytest.mark.asyncio
async def test_falha_do_brapi_nao_escreve_o_token_no_log(caplog):
    import httpx

    from app.services import brapi_service

    token = "segredo-que-nao-pode-vazar"

    def recusa(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, request=request)

    real = httpx.AsyncClient
    with patch.object(brapi_service.httpx, "AsyncClient",
                      lambda **kw: real(transport=httpx.MockTransport(recusa), **kw)):
        with caplog.at_level("WARNING"):
            assert await brapi_service.fetch_brapi_dividends("TEST3", token) == []

    assert "HTTP 429" in caplog.text
    assert token not in caplog.text
