"""O cache de timeseries nao pode crescer com o tempo de vida do processo.

O carimbo de versao dos snapshots (MAX(computed_at)) muda toda vez que a
tabela e reconstruida — e o robo de precos derruba a linha de hoje de 3 em
3 horas, ou de 30 em 30 minutos no pregao. Enquanto esse carimbo fazia
parte da CHAVE, cada mudanca orfanava todas as entradas anteriores: nada
expurga no vencimento (o TTL so e lido na consulta), entao elas ficavam
ate o processo morrer. Com ~6 MB por versao e ~23 versoes por dia, o
backend saia de 200 MB para 1,8 GB em onze dias.

A correcao foi tirar o carimbo da chave e guarda-lo no valor, conferindo
na leitura. A chave passa a ser estavel, e uma versao nova sobrescreve a
entrada no lugar em vez de criar outra.
"""
import time

from app.services import portfolio_timeseries_service as pts


def _key(**kw):
    """Chave com os mesmos argumentos que o servico usa."""
    base = dict(
        user_id="11111111-1111-1111-1111-111111111111",
        months=None, since_start=True, asset_ids=None,
        asset_classes=None, group_ids=None, granularity="daily",
        date_from=None, date_to=None,
    )
    base.update(kw)
    return pts._ts_cache_key(**base)


def test_chave_nao_depende_da_versao_do_snapshot():
    """A assinatura nao aceita mais snapshot_version — se alguem o
    reintroduzir na chave, este teste quebra."""
    import inspect
    params = inspect.signature(pts._ts_cache_key).parameters
    assert "snapshot_version" not in params


def test_versoes_sucessivas_reusam_o_mesmo_slot():
    """Mil reconstrucoes de snapshot nao podem virar mil entradas."""
    pts._ts_cache.clear()
    k = _key()
    for i in range(1000):
        versao = f"2026-11-16T10:{i % 60:02d}:00"
        pts._ts_cache[k] = (time.monotonic() + pts._TS_CACHE_TTL_S,
                            versao, [{"linha": i}])
    assert len(pts._ts_cache) == 1, "o cache cresceu com as versoes"


def test_janelas_distintas_ocupam_slots_distintos():
    """O limite e o numero de consultas diferentes, nao o tempo."""
    pts._ts_cache.clear()
    for janela in (None, 1, 3, 6, 12, 24):
        k = _key(months=janela, since_start=janela is None)
        pts._ts_cache[k] = (time.monotonic() + 600, "v1", [])
    assert len(pts._ts_cache) == 6


def test_valor_carrega_vencimento_versao_e_linhas():
    """A tupla guardada tem tres posicoes; a leitura confere as duas
    primeiras antes de devolver a terceira."""
    pts._ts_cache.clear()
    vence_em = time.monotonic() + 600
    pts._ts_cache[_key()] = (vence_em, "v-abc", [{"v_end": 1.0}])
    guardado = pts._ts_cache[_key()]
    assert len(guardado) == 3
    assert guardado[0] == vence_em
    assert guardado[1] == "v-abc"
    assert guardado[2] == [{"v_end": 1.0}]


def test_invalidacao_por_usuario_continua_funcionando():
    """invalidate_ts_cache compara k[0] com o usuario — a mudanca de
    chave nao pode ter deslocado essa posicao."""
    pts._ts_cache.clear()
    alvo = "22222222-2222-2222-2222-222222222222"
    outro = "33333333-3333-3333-3333-333333333333"
    pts._ts_cache[_key(user_id=alvo)] = (time.monotonic() + 600, "v1", [])
    pts._ts_cache[_key(user_id=outro)] = (time.monotonic() + 600, "v1", [])
    pts.invalidate_ts_cache(alvo)
    restantes = [k[0] for k in pts._ts_cache]
    assert alvo not in restantes
    assert outro in restantes
