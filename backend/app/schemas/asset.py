import uuid
from datetime import date as _date, datetime
from decimal import Decimal
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict


# Single source of truth for the asset taxonomy. Keep in sync with
# frontend/src/types/index.ts:AssetClass — both lists must drift together
# or the dropdown sends a value the API rejects.
AssetClassLiteral = Literal[
    "RENDA_VARIAVEL_BR",
    "RENDA_FIXA",
    "STOCKS_US",
    "FIIS",
    "FUNDOS",
    "CRIPTO",
    "OUTRO",
]


class AssetCreate(BaseModel):
    name: str
    type: str
    currency: str = "USD"
    units: Optional[Decimal] = None
    valuation_method: str = "manual"
    purchase_date: Optional[_date] = None
    purchase_price: Optional[Decimal] = None
    sell_date: Optional[_date] = None
    sell_price: Optional[Decimal] = None
    current_value: Optional[Decimal] = None  # convenience: creates initial AssetValue
    growth_type: Optional[str] = None
    growth_rate: Optional[Decimal] = None
    growth_frequency: Optional[str] = None
    growth_start_date: Optional[_date] = None
    is_archived: bool = False
    position: int = 0
    group_id: Optional[uuid.UUID] = None
    # Market-priced assets: ticker is enough to create one. The service
    # fetches the live quote on create and seeds the first AssetValue.
    ticker: Optional[str] = None
    ticker_exchange: Optional[str] = None
    # Explicit class — one of RENDA_VARIAVEL_BR, RENDA_FIXA, STOCKS_US,
    # FIIS, CRIPTO, OUTRO. If omitted the backend tries to infer from
    # ticker/name; the frontend Add Asset form sends it explicitly.
    asset_class: Optional[AssetClassLiteral] = None
    maturity_date: Optional[_date] = None
    custodian: Optional[str] = None
    # Renda-Fixa metadata for accurate MtM via the refresh_cdb_assets task.
    # See backend/app/models/asset.py:Asset for semantics.
    rf_indexer: Optional[Literal["PRE", "CDI", "IPCA"]] = None
    rf_rate_pct: Optional[Decimal] = None
    rf_index_offset_pct: Optional[Decimal] = None
    # Marcação na curva (carrego) instead of market PU. None lets the
    # backend pick a sensible default (Tesouro IPCA+ with a contracted
    # rate → on-curve). See Asset.rf_on_curve.
    rf_on_curve: Optional[bool] = None
    # When True (default), the create flow synthesizes a BUY transaction
    # at purchase_date with qty=units and value=purchase_price×units. This
    # is what makes the timeseries treat the asset's entry as a cashflow
    # event rather than a "magic gain" spike on day 1 (where V_end jumps
    # from 0 to cost_basis with cf=0). Form-based creation gets it for
    # free; bulk-import scripts that build their own transaction history
    # set this to False to avoid double-counting.
    seed_purchase_transaction: bool = True
    # Aceito por compatibilidade com o formulário do upstream, que manda o
    # preço unitário neste nome. Aqui quem dirige a compra semeada é
    # `purchase_price`, que já significa preço por unidade.
    unit_price: Optional[Decimal] = None


class AssetUpdate(BaseModel):
    name: Optional[str] = None
    type: Optional[str] = None
    currency: Optional[str] = None
    units: Optional[Decimal] = None
    valuation_method: Optional[str] = None
    purchase_date: Optional[_date] = None
    purchase_price: Optional[Decimal] = None
    sell_date: Optional[_date] = None
    sell_price: Optional[Decimal] = None
    growth_type: Optional[str] = None
    growth_rate: Optional[Decimal] = None
    growth_frequency: Optional[str] = None
    growth_start_date: Optional[_date] = None
    is_archived: Optional[bool] = None
    position: Optional[int] = None
    # Use a sentinel to differentiate "don't change group" (field omitted)
    # from "remove from group" (explicit null). Pydantic's exclude_unset
    # already handles this via model_dump.
    group_id: Optional[uuid.UUID] = None
    ticker: Optional[str] = None
    ticker_exchange: Optional[str] = None
    asset_class: Optional[AssetClassLiteral] = None
    maturity_date: Optional[_date] = None
    custodian: Optional[str] = None
    rf_indexer: Optional[Literal["PRE", "CDI", "IPCA"]] = None
    rf_rate_pct: Optional[Decimal] = None
    rf_index_offset_pct: Optional[Decimal] = None
    rf_on_curve: Optional[bool] = None
    # Editing a manual asset's live value from the Edit dialog: upserts
    # today's AssetValue (source=manual). Only sent by the frontend when
    # the user actually typed a new value — a same-value re-send would
    # still stamp a manual AV that blocks the daily RF refresh for the
    # day, so the form guards against it.
    current_value: Optional[Decimal] = None


class AssetRead(BaseModel):
    id: uuid.UUID
    user_id: uuid.UUID
    name: str
    type: str
    currency: str
    units: Optional[float] = None
    valuation_method: str
    purchase_date: Optional[_date] = None
    purchase_price: Optional[float] = None
    sell_date: Optional[_date] = None
    sell_price: Optional[float] = None
    growth_type: Optional[str] = None
    growth_rate: Optional[float] = None
    growth_frequency: Optional[str] = None
    growth_start_date: Optional[_date] = None
    is_archived: bool
    position: int
    current_value: Optional[float] = None
    current_value_primary: Optional[float] = None
    gain_loss: Optional[float] = None
    gain_loss_primary: Optional[float] = None
    value_count: int = 0
    source: str = "manual"
    connection_id: Optional[uuid.UUID] = None
    isin: Optional[str] = None
    maturity_date: Optional[_date] = None
    group_id: Optional[uuid.UUID] = None
    ticker: Optional[str] = None
    ticker_exchange: Optional[str] = None
    last_price: Optional[float] = None
    last_price_at: Optional[datetime] = None
    logo_url: Optional[str] = None
    asset_class: Optional[str] = None
    custodian: Optional[str] = None
    rf_indexer: Optional[str] = None
    rf_rate_pct: Optional[float] = None
    rf_index_offset_pct: Optional[float] = None
    rf_on_curve: bool = False
    # Money-in basis for the INVESTIDO display: Σ(BUY+DEPOSIT value+fees)
    # when the asset has a transaction ledger, else purchase_price × units.
    invested_total: Optional[float] = None
    # Money-weighted return % (Modified Dietz since inception): gain_loss
    # over the TIME-WEIGHTED capital, so briefly-deployed dollars don't
    # dilute long-held ones. The frontend should render THIS instead of
    # deriving a % from gain/invested — for positions with partial sells
    # the two diverge (see _tw_capital in asset_service).
    rent_pct: Optional[float] = None
    # Ledger-derived fields (issue #235). average_price = weighted-average cost
    # per unit (preço médio); total_invested = cost basis of the held units;
    # realized_gain = cumulative gain/loss from sells; transaction_count lets
    # the UI know whether a holding is ledger-backed.
    average_price: Optional[float] = None
    total_invested: Optional[float] = None
    realized_gain: Optional[float] = None
    transaction_count: int = 0

    model_config = ConfigDict(from_attributes=True)

    # FORK: `is_sold` do AssetRead do upstream (v0.27.0), como propriedade para
    # nao entrar no JSON da API do fork. O first look dos agentes
    # (app/agents/services/first_look_service.py) le `a.is_sold`.
    @property
    def is_sold(self) -> bool:
        from app.core.app_clock import app_today

        return self.sell_date is not None and self.sell_date <= app_today()


# ---------- AssetTransaction schemas ----------

ASSET_TX_TYPES = {
    "BUY", "SELL", "DIVIDEND", "JCP", "RENDIMENTO",
    "DEPOSIT", "WITHDRAWAL", "INTEREST", "FEE", "RESGATE",
}


class AssetTransactionCreate(BaseModel):
    date: _date
    type: str  # one of ASSET_TX_TYPES
    qty: Optional[Decimal] = None
    price: Optional[Decimal] = None
    value: Optional[Decimal] = None
    fees: Decimal = Decimal("0")
    notes: Optional[str] = None
    source: str = "manual"
    external_id: Optional[str] = None


class AssetTransactionRead(BaseModel):
    id: uuid.UUID
    asset_id: uuid.UUID
    date: _date
    type: str
    qty: Optional[float] = None
    price: Optional[float] = None
    value: Optional[float] = None
    fees: float = 0.0
    notes: Optional[str] = None
    source: str = "manual"
    external_id: Optional[str] = None

    model_config = ConfigDict(from_attributes=True)


class MarketSymbolQuote(BaseModel):
    """Live quote for a ticker, used by the add-asset form to preview value."""

    symbol: str
    name: Optional[str] = None
    exchange: Optional[str] = None
    currency: str
    price: float
    quote_type: Optional[str] = None  # EQUITY, ETF, CRYPTOCURRENCY, MUTUALFUND, ...
    # Fully-formed logo URL if the provider can derive one. Caller stores
    # this verbatim on the asset; no further processing required.
    logo_url: Optional[str] = None


class MarketSymbolMatch(BaseModel):
    """A single search result returned by /assets/market/search."""

    symbol: str
    name: Optional[str] = None
    exchange: Optional[str] = None
    quote_type: Optional[str] = None


class AssetValueCreate(BaseModel):
    amount: Decimal
    date: _date


class AssetValueRead(BaseModel):
    id: uuid.UUID
    asset_id: uuid.UUID
    amount: float
    date: _date
    source: str

    model_config = ConfigDict(from_attributes=True)


# ---------------------------------------------------------------------------
# FORK: esquemas portados do schemas/asset.py do upstream (v0.27.0).
#
# Este arquivo e a versao do fork inteira. As classes abaixo sao so formatos de
# dados da aba Performance e dos benchmarks customizados do upstream. Esses
# modulos ficam no codigo sem rota (leem o ledger deles), mas o servidor MCP e
# os testes de contrato os importam; sem estas classes nem carregavam. Nenhuma
# rota do fork as usa.
# ---------------------------------------------------------------------------
from typing import Self  # noqa: E402

from pydantic import Field, field_validator, model_validator  # noqa: E402


class BenchmarkMatch(BaseModel):
    """A searchable comparison index exposed by a benchmark provider."""

    symbol: str
    name: str
    exchange: Optional[str] = None
    provider: str


BenchmarkSourceError = Literal["unavailable", "rate_limited", "no_data", "no_fx_rate"]


class PortfolioRiskRead(BaseModel):
    """Risk statistics for a performance series over the requested period."""

    start_date: _date
    observations: int
    annualized_return: Optional[float] = None
    annualized_volatility: Optional[float] = None
    #: Deepest fall from a running peak, as a negative fraction.
    max_drawdown: Optional[float] = None
    #: Distance from the running peak on the last day, as a negative fraction.
    current_drawdown: Optional[float] = None
    sharpe: Optional[float] = None
    sortino: Optional[float] = None
    calmar: Optional[float] = None


class BenchmarkPerformanceRead(BaseModel):
    """Final metrics for one of the requested comparison indices."""

    key: str
    symbol: str
    provider: str
    #: First date this benchmark is compared from: the portfolio's start, or
    #: the benchmark's first close when its history begins later. None when
    #: it has no usable data. Its return and excess cover this date to the end.
    start_date: Optional[_date] = None
    benchmark_return: Optional[float] = None
    excess_return: Optional[float] = None
    source_error: Optional[BenchmarkSourceError] = None
    risk: Optional[PortfolioRiskRead] = None


class PortfolioPerformancePoint(BaseModel):
    date: _date
    portfolio: float
    #: The first requested benchmark's value; None before its start or when it failed.
    benchmark: Optional[float] = None
    #: Only benchmarks that have started by this date, rebased to 0 on their start.
    benchmarks: dict[str, float] = Field(default_factory=dict)


PerformanceMethod = Literal["twr", "mwr"]


class MoneyWeightedSeriesRead(BaseModel):
    """What a money-weighted return between any two points is solved from.

    Each list is aligned with ``PortfolioPerformanceRead.points``: the value
    held at that point and the money put in and taken out on that date, as a
    pair of positive amounts. Benchmarks are keyed like ``points[].benchmarks`` and hold
    the shadow portfolio that received the same money.
    """

    values: list[float] = Field(default_factory=list)
    flows: list[tuple[float, float]] = Field(default_factory=list)
    benchmark_values: dict[str, list[float]] = Field(default_factory=dict)
    benchmark_flows: dict[str, list[tuple[float, float]]] = Field(default_factory=dict)


class PortfolioPerformanceRead(BaseModel):
    benchmark_symbol: Optional[str] = None
    benchmark_provider: Optional[str] = None
    method: PerformanceMethod = "twr"
    period: str
    start_date: _date
    #: First date on which the holdings introduced by then have an observed
    #: valuation. Earlier chart points can still be a synthetic flat prefix.
    valuation_start_date: Optional[_date] = None
    end_date: _date
    portfolio_return: Optional[float] = None
    benchmark_return: Optional[float] = None
    excess_return: Optional[float] = None
    benchmarks: list[BenchmarkPerformanceRead] = Field(default_factory=list)
    points: list[PortfolioPerformancePoint] = Field(default_factory=list)
    # Only for the money-weighted method, so the client can measure a range.
    money_weighted: Optional[MoneyWeightedSeriesRead] = None
    risk: Optional[PortfolioRiskRead] = None


class CustomBenchmarkComponentInput(BaseModel):
    """One weighted market index inside a custom blended benchmark payload."""

    provider: Literal["yahoo", "b3"]
    symbol: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=160)
    exchange: Optional[str] = Field(default=None, max_length=64)
    weight: Decimal = Field(gt=Decimal("0"), lt=Decimal("100"))

    @field_validator("provider", mode="before")
    @classmethod
    def normalize_provider(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @field_validator("symbol", mode="before")
    @classmethod
    def normalize_symbol(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().upper()
        return value

    @field_validator("name", mode="before")
    @classmethod
    def normalize_name(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip()
        return value

    @field_validator("exchange", mode="before")
    @classmethod
    def normalize_exchange(cls, value: object) -> object:
        if isinstance(value, str):
            stripped = value.strip()
            return stripped or None
        return value

    @field_validator("weight")
    @classmethod
    def validate_weight(cls, value: Decimal) -> Decimal:
        if not value.is_finite():
            raise ValueError("weight must be a finite number")
        if value <= Decimal("0") or value >= Decimal("100"):
            raise ValueError("weight must be greater than 0 and less than 100")
        quantized = value.quantize(Decimal("0.01"))
        if quantized != value:
            raise ValueError("weight must have at most 2 decimal places")
        return quantized


class _CustomBenchmarkPayload(BaseModel):
    name: str = Field(min_length=1, max_length=80)
    components: list[CustomBenchmarkComponentInput] = Field(min_length=2, max_length=6)

    @field_validator("name", mode="before")
    @classmethod
    def normalize_name(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip()
        return value

    @model_validator(mode="after")
    def validate_components(self) -> Self:
        seen: set[tuple[str, str]] = set()
        total = Decimal("0.00")
        for component in self.components:
            key = (component.provider, component.symbol)
            if key in seen:
                raise ValueError(f"Duplicate component: {component.provider}:{component.symbol}")
            seen.add(key)
            total += component.weight
        if total != Decimal("100.00"):
            raise ValueError("Component weights must sum to 100.00")
        return self


class CustomBenchmarkCreate(_CustomBenchmarkPayload):
    """Payload to create a workspace custom benchmark."""


class CustomBenchmarkUpdate(_CustomBenchmarkPayload):
    """Payload to replace a workspace custom benchmark."""
