# Sincronização com o upstream

Este repositório é um fork de `securo-finance/securo`. O fork mantém um ledger de investimentos e um motor de rentabilidade próprios, incompatíveis com os do upstream, e recebe todo o resto do upstream por merge. Este arquivo registra o que vence em cada ponto de atrito, para que o próximo merge não precise redescobrir.

## Estado

| | |
|---|---|
| Último upstream incorporado | tag `v0.27.0` (`ac879f6d`), em 20/12/2026 |
| Base comum anterior | `1a26ae01b` (v0.14.4 + 5 commits) |
| Head das migrations | `171` |

## Regra geral

1. **Arquivos do motor de investimentos: versão do fork inteira.** Nunca resolver bloco a bloco. Intercalar texto dos dois lados produz código que compila e calcula errado.
2. **Todo o resto: versão do upstream**, com os acréscimos do fork marcados com `# FORK:`.
3. **O que no upstream depende do ledger deles fica no código, sem rota.** Não apagar: apagar gera conflito no merge seguinte.
4. **Um merge não muda número.** Melhorias do upstream que alteram rentabilidade ou patrimônio entram depois, uma por vez, cada uma com a sua comparação antes e depois.

## Os dois ledgers

| | Fork | Upstream |
|---|---|---|
| Tipo do lançamento | `type`, dez valores (BUY, SELL, DIVIDEND, JCP, RENDIMENTO, DEPOSIT, WITHDRAWAL, INTEREST, FEE, RESGATE) | `kind`: buy, sell, split |
| Quantidade | `qty` | `quantity` |
| Caixa do lançamento | `value` | não tem |
| Taxa | `fees` | `fee` |
| `assets.purchase_price` | preço por unidade | custo total das cotas em carteira |
| Proventos na rentabilidade | sim | não |

## Política por arquivo

### Versão do fork inteira

- `backend/app/models/asset_transaction.py`
- `backend/app/services/asset_service.py`
- `backend/app/services/asset_transaction_service.py`
- `backend/app/services/asset_import_service.py`
- `backend/app/api/assets.py`
- `backend/app/schemas/asset.py`
- `backend/app/tasks/asset_tasks.py`
- `frontend/src/pages/assets.tsx`
- Testes desses módulos: `backend/tests/test_asset_service.py`, `test_asset_transaction_service.py`, `test_asset_import_service.py`, `test_asset_import_api.py`, `test_asset_transactions_api.py`, `test_assets_api.py`, `test_assets_api_coverage.py`, `test_market_price_assets.py`, `test_tesouro_direto_assets.py`

Dois desses arquivos terminam com uma seção `# FORK: ... portados do upstream`, com funções e classes que módulos do upstream exigem e que não leem o ledger:

- `asset_service.py`: `held_on`, `counts_in_history`, `stamp_primary_values`.
- `schemas/asset.py`: os esquemas da aba Performance e dos benchmarks customizados.

Depois de cada merge, rodar a auditoria de nomes ausentes (seção "Rotina") e portar o que faltar, desde que não leia o ledger.

### Só do fork (o upstream não tem)

`backend/app/services/portfolio_timeseries_service.py`, `portfolio_daily_snapshot_service.py`, `portfolio_snapshot_service.py`, `investment_benchmark_service.py`, `asset_allocation_service.py`, `dividend_sync_service.py`, `cache_warmer.py`, `tesouro_coupon_service.py`; `backend/app/tasks/rf_tasks.py`; `backend/app/providers/bcb_ptax.py`; as rotas `asset_transactions`, `portfolio_snapshots`, `portfolio_timeseries`, `investment_benchmarks`, `asset_allocation`, `asset_prices`; no frontend, `assets-v2.tsx`, `investments.tsx`, `events.tsx`; `docker-compose.server.yml`, `deploy.sh`, `frontend/Dockerfile.prebuilt`; `tools/import-pipeline/`.

### Versão do upstream com acréscimos do fork

| Arquivo | O que é do fork |
|---|---|
| `backend/app/services/fx_rate_service.py` | `BcbPtaxProvider()` em `sync_rates` e `fetch_rates`; `_fetch_closed` (nunca grava a cotação de hoje); `_FX_RATE_CACHE` e `invalidate_fx_cache()` |
| `backend/app/api/fx_rates.py` | `/current`; `refresh` sem a recusa por falta de app id; `status` responde `configured: True` |
| `backend/app/services/asset_group_service.py` | `_bulk_rollup`; `_latest_value_amount` e `_rollup` na versão do fork |
| `backend/app/services/connection_service.py` | `_sync_assets_enabled` devolve sempre falso |
| `backend/app/services/backup_service.py` | as duas tabelas de snapshot do fork em `EXCLUDED_WORKSPACE_TABLES`; guarda em `legacy_quantity_precision` |
| `backend/app/main.py` | roteadores do fork, aquecedor de cache, middleware de tempo; `price_history_router` não é registrado |
| `backend/app/worker.py` | `app.tasks.rf_tasks`; as entradas de agenda do fork |
| `backend/app/models/asset.py`, `asset_value.py` | colunas do fork (`asset_class`, `custodian`, `rf_*`, `logo_*`, `market_amount`) |
| `backend/tests/conftest.py` | a fixture `_no_external_fx_sync` também troca o `BcbPtaxProvider` e limpa o cache de câmbio |
| `frontend/src/lib/api.ts`, `frontend/src/types/index.ts` | funções e tipos de investimento do fork; os do upstream para o ledger deles ficaram em `upstreamAssetLedger` e `UpstreamAssetTransaction` |
| `frontend/src/pages/dashboard.tsx`, `frontend/src/lib/library.ts` | faixa da carteira e os widgets `pending-coupons`, `asset-allocation`, `portfolio-result` |

### Quarentena (no código, sem rota)

Leem `AssetTransaction.kind`, `.quantity` ou `.fee`. Nenhum módulo de `backend/app/` pode importá-los; `tests/test_fork_guards.py` verifica.

- `backend/app/services/portfolio_performance_service.py`, `portfolio_invested_service.py`, `money_weighted_return.py`, `portfolio_risk.py`, `custom_benchmark_service.py`
- `backend/app/providers/benchmark.py`
- `backend/app/services/price_history_service.py` e `backend/app/api/price_history.py` (nem importam: pedem nomes que só existem no `asset_service` do upstream)
- `backend/mcp_server/tools/asset_proposals.py` e o trecho de desempenho de `mcp_server/tools/lifecycle.py`
- O sync de holdings e trades dentro de `connection_service.py`
- No frontend: `portfolio-performance.tsx`, `custom-benchmark-dialog.tsx`, `link-ticker-dialog.tsx`, `lib/asset-profit.ts`, `lib/holding-sort.ts`

### Removidos a cada merge

- `.github/workflows/downloads-badge.yml`, `fast-lane.yml`, `approve-fork-runs.yml`, `stale-queue.yml`: dependem de segredos ou fazem merge e fecham PRs sozinhos.

## Migrations

A cadeia do fork vai de `001` a `084`. O upstream numerou de `001` a `074` em comum (com outros números no fork) e depois seguiu sozinho.

- As dez migrations do upstream `075` a `084` colidiam com números já aplicados no fork. Entraram como `u075` a `u084`, encadeadas na `084` do fork.
- A `085` do upstream aponta para `u084`.
- **Da `086` em diante os números do upstream entram como vêm.** Não renumerar.
- Migrations exclusivas do fork usam a faixa `900+`, encadeadas no head do momento. No merge seguinte, a primeira migration nova do upstream passa a apontar para ela.
- O marcador `alembic_version` da produção nunca é editado à mão.

Reescritas no lugar, porque o original depende de colunas do ledger do upstream:

| Rev. | Blob original | O que ficou |
|---|---|---|
| `115` | `64ca1ce4` | vazia |
| `145` | `4f199844` | só `assets.units` para Numeric(17, 8) |
| `165` | `d92df9f1` | só cria `assets.legacy_agorot_imports`; aborta se houver ativo em `ILA` |

Toda migration nova do upstream que cite `asset_transactions`, `kind`, `quantity` ou `fee` tem de ser lida antes de entrar.

## Testes

- `tests/test_motor_rentabilidade_regressao.py` roda o motor real sobre uma carteira fixa e compara com `tests/golden/motor_rentabilidade.json`. **Um merge tem de passar aqui sem regravar o arquivo.**
- `tests/test_fork_guards.py` prende as classes de erro silencioso: ledger, quarentena, rotas, sync de ativos, agenda do Celery, câmbio, cobertura do backup, e a fumaça de cada tarefa agendada do fork.
- `tests/fork_expected_failures.txt` lista os testes do upstream que falham por decisão (testam o ledger deles, a aba Performance ou o provedor de câmbio deles). O `conftest.py` os marca como falha esperada. Um teste fora da lista que falhe é defeito do merge.
- A suíte roda em SQLite. Ela não pega coluna declarada sem migration nem FK do Postgres; isso é do ensaio.

## Rotina a cada sincronização

1. `git fetch upstream` e escolher uma tag de release, não o `main`.
2. Backup do banco de produção (`pg_dump -Fc`) e cópia fora do servidor.
3. Merge num branch e numa pasta de trabalho próprios: `git merge --no-commit <tag>`.
4. Migrations: rodar `python backend/scripts/check_migration_chain.py`; ler as novas que tocam ativos.
5. Conflitos: aplicar a política por arquivo acima.
6. Nomes ausentes: listar o que outros módulos pedem de `asset_service`, `asset_transaction_service`, `asset_import_service` e `schemas/asset` e que não existe na versão do fork. Portar o que não lê o ledger; o resto vai para a quarentena.
7. Suíte: `test_motor_rentabilidade_regressao.py` e `test_fork_guards.py` primeiro. Depois a suíte inteira; cada falha nova é defeito do merge ou entra em `fork_expected_failures.txt` com o motivo.
8. Ensaio: restaurar o backup em dois bancos, um com o código antigo e outro com `alembic upgrade head` do novo; reconstruir os snapshots nos dois; comparar a rentabilidade acumulada, o patrimônio e os cards.
9. Deploy só depois de a comparação fechar.
10. Atualizar a tabela "Estado" deste arquivo.
