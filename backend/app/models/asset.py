import uuid
from datetime import date, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Optional

from sqlalchemy import JSON, Boolean, Date, DateTime, ForeignKey, Index, Integer, LargeBinary, Numeric, String, false, text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, deferred, mapped_column, relationship

from app.core.database import Base

if TYPE_CHECKING:
    from app.models.asset_group import AssetGroup
    from app.models.asset_transaction import AssetTransaction
    from app.models.asset_value import AssetValue



# Asset types a loan can be secured against (a mortgage, a car financing).
LOAN_COLLATERAL_TYPES = frozenset({"real_estate", "vehicle"})

# Decimal precision of the asset price fields (last_price, average_price,
# Numeric(18,6)). FX conversions of asset values keep this many decimals so a
# sub-cent market price survives the conversion instead of rounding to 0.00
# (issue #622). Monetary amounts keep two.
ASSET_PRICE_DECIMALS = 6
ASSET_QUANTITY_DECIMALS = 8

# external_metadata key for the date a sync provider says its reported value
# is as of. The sync writes a fresh AssetValue every day, so a balance the
# provider stopped moving still looks current; this date is what exposes it.
PROVIDER_VALUE_DATE_METADATA_KEY = "_securo_provider_value_date"
# Marks a sale date the sync set (a provider withdrawal, or a holding it archived).
PROVIDER_SELL_DATE_METADATA_KEY = "_securo_provider_sell_date"

# external_metadata key for the value the provider last reported for a synced
# holding. A holding priced from a linked ticker shows units x quote instead,
# so unlinking the ticker restores today's point from this figure.
PROVIDER_VALUE_METADATA_KEY = "_securo_provider_value"
# Asset.external_id prefix of a reserve synced as an asset (ADR 0093).
RESERVE_ASSET_EXTERNAL_ID_PREFIX = "reserved:"
# external_metadata key set on a reserve asset the sync archived (the reserve
# went away, the switch was turned off, or its connection was deleted or
# unlinked), so the sync may bring it back (ADR 0093). An archive or restore
# by the user clears it, so the sync never undoes the user's choice.
RESERVE_ARCHIVED_BY_SYNC_METADATA_KEY = "archived_by_sync"
# external_metadata key holding the sale date switch-off took off a reserve
# asset whose reserve had left: off, the reserve does not count; back on,
# the date returns and the past is as it was (ADR 0093). An archive or
# restore by the user drops it.
RESERVE_KEPT_SALE_DATE_METADATA_KEY = "reserve_kept_sale_date"
# external_metadata key holding the first day a complete list left a reserve
# out, cleared when one reports it again. Whether a reserve is there is kept
# apart from who archived its asset, so the sync records each absence once
# (ADR 0093).
RESERVE_MISSING_SINCE_METADATA_KEY = "reserve_missing_since"


class Asset(Base):
    __tablename__ = "assets"
    __table_args__ = (
        Index(
            "ux_assets_workspace_source_external",
            "workspace_id",
            "source",
            "external_id",
            unique=True,
            postgresql_where=text("external_id IS NOT NULL"),
            sqlite_where=text("external_id IS NOT NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), ForeignKey("users.id"))
    workspace_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("workspaces.id", ondelete="CASCADE"), index=True
    )
    name: Mapped[str] = mapped_column(String(255))
    type: Mapped[str] = mapped_column(String(50))  # real_estate, vehicle, valuable, investment, other
    currency: Mapped[str] = mapped_column(String(3), default="USD")
    # Broker files without a currency column used agorot for holdings migrated from ILA.
    legacy_agorot_imports: Mapped[bool] = mapped_column(Boolean, server_default=false())
    units: Mapped[Optional[Decimal]] = mapped_column(Numeric(precision=17, scale=ASSET_QUANTITY_DECIMALS), nullable=True)
    valuation_method: Mapped[str] = mapped_column(String(20), default="manual")  # manual, growth_rule
    purchase_date: Mapped[Optional[date]] = mapped_column(Date, nullable=True)
    purchase_price: Mapped[Optional[Decimal]] = mapped_column(Numeric(precision=15, scale=2), nullable=True)
    sell_date: Mapped[Optional[date]] = mapped_column(Date, nullable=True)
    sell_price: Mapped[Optional[Decimal]] = mapped_column(Numeric(precision=15, scale=2), nullable=True)
    growth_type: Mapped[Optional[str]] = mapped_column(String(20), nullable=True)  # percentage, absolute
    growth_rate: Mapped[Optional[Decimal]] = mapped_column(Numeric(precision=15, scale=6), nullable=True)
    growth_frequency: Mapped[Optional[str]] = mapped_column(String(20), nullable=True)  # daily, weekly, monthly, yearly
    growth_start_date: Mapped[Optional[date]] = mapped_column(Date, nullable=True)
    purchase_price_primary: Mapped[Optional[Decimal]] = mapped_column(Numeric(precision=15, scale=2), nullable=True)
    is_archived: Mapped[bool] = mapped_column(Boolean, default=False)
    position: Mapped[int] = mapped_column(Integer, default=0)

    # Provider-agnostic sync fields. `source` tags where the asset came from
    # ("manual", "pluggy", ...). `external_id` is the source's stable ID for
    # the same logical holding across syncs. `connection_id` links back to the
    # provider connection when the source requires authentication.
    connection_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True), ForeignKey("bank_connections.id", ondelete="SET NULL"), nullable=True
    )
    external_id: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    source: Mapped[str] = mapped_column(String(128), default="manual")
    isin: Mapped[Optional[str]] = mapped_column(String(20), nullable=True)
    maturity_date: Mapped[Optional[date]] = mapped_column(Date, nullable=True)
    external_metadata: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON, nullable=True)

    # Explicit asset class taxonomy used by the investments dashboard for
    # grouping/filtering. One of: RENDA_VARIAVEL_BR, RENDA_FIXA, STOCKS_US,
    # FIIS, CRIPTO, OUTRO. Validated at the schema layer (not the DB).
    asset_class: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)

    # Broker / custodian that holds the position (XP Investimentos,
    # BTG Pactual, Interactive Brokers, ...). Display-only: shown as a column
    # on the Patrimônio list. Free-text — no FK to a brokers table.
    custodian: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)

    # Renda Fixa metadata. Used by refresh_cdb_assets to mark a CDB / LCI /
    # LCA position to market using its actual contracted rate instead of
    # the 105 % CDI heuristic. NULL keeps the heuristic; setting these
    # fields makes the daily task compute MtM precisely.
    #
    # Semantics (depends on rf_indexer):
    #   PRE  -> rf_rate_pct = annual fixed rate (e.g. 15.15)
    #   CDI  -> rf_rate_pct = % of CDI (e.g. 109 = 109 % do CDI)
    #   IPCA -> rf_rate_pct = spread above IPCA in % a.a. (e.g. 7.43)
    rf_indexer: Mapped[Optional[str]] = mapped_column(String(10), nullable=True)
    rf_rate_pct: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(precision=8, scale=4), nullable=True
    )
    # Reserved for hybrid contracts (CDI + X). Unused for the simple
    # PRE / CDI / IPCA cases above; column added now to avoid another
    # migration when we ever support those.
    rf_index_offset_pct: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(precision=8, scale=4), nullable=True
    )
    # "Marcação na curva" toggle. When True, the daily Tesouro refresh
    # values this title by accreting purchase_price at the contracted
    # rate (rf_indexer + rf_rate_pct) instead of pulling the market PU
    # from Tesouro Transparente. For a hold-to-maturity investor this
    # shows the smooth carrego (what you'll realize at maturity) rather
    # than the market-rate swings — and removes the MtM noise from the
    # portfolio rentabilidade. Requires rf_indexer + rf_rate_pct to be
    # set; otherwise the refresh falls back to market PU even when True.
    # CDBs are already valued on-curve by refresh_cdb_assets (retail has
    # no secondary-market price for them), so this flag mainly matters
    # for Tesouro IPCA+ / Prefixado.
    rf_on_curve: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default="0", nullable=False
    )

    # Optional parent group ("wallet"). NULL means ungrouped. Deleting a
    # group nullifies this field rather than removing the asset.
    group_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True), ForeignKey("asset_groups.id", ondelete="SET NULL"), nullable=True
    )

    # Market-priced assets (valuation_method="market_price"). `ticker` is the
    # Yahoo Finance symbol (AAPL, BTC-USD, PETR4.SA). `last_price` is the
    # most recent quote cached on the row so list views don't re-hit yfinance.
    ticker: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    ticker_exchange: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    last_price: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(precision=18, scale=6), nullable=True
    )
    last_price_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    # Weighted-average cost per unit (preço médio), derived from the
    # asset_transactions ledger and cached here for cheap list reads. For
    # ledger-backed holdings `purchase_price` caches the total cost basis of
    # the currently-held units, so `gain_loss = current_value - purchase_price`
    # stays meaningful as the unrealized gain (issue #235).
    average_price: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(precision=18, scale=6), nullable=True
    )
    # Cumulative realized gain/loss from sell transactions, in asset currency.
    realized_gain: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(precision=18, scale=2), nullable=True
    )
    # Fully-formed logo URL — populated at create time for market-priced
    # assets when a logo provider is configured. Null means "no logo, use
    # the type icon". Frontend swaps to the type icon on <img> load error.
    logo_url: Mapped[Optional[str]] = mapped_column(String(500), nullable=True)
    # Locally-cached logo image. When populated, the API returns a
    # `/api/assets/{id}/icon` URL instead of the external `logo_url` so
    # the browser never has to round-trip to t0.gstatic.com or any other
    # third-party favicon endpoint. ~1-3 KB per asset.
    #
    # `deferred()` keeps the bytes off of `SELECT *` — they're only
    # loaded on demand (in the /icon route's narrow SELECT). Without
    # this every /api/assets call would pull a few hundred KB of
    # favicon binaries into the ORM identity map for no reason.
    logo_data: Mapped[Optional[bytes]] = deferred(
        mapped_column(LargeBinary, nullable=True)
    )
    # Doubles as a "do we have a cached blob?" flag. `logo_content_type IS
    # NOT NULL` ⇔ logo_data is non-empty. Cheap to load (60-char string)
    # and the read-path uses it to decide whether to emit /api/assets/<id>
    # /icon or fall back to the external logo_url.
    logo_content_type: Mapped[Optional[str]] = mapped_column(String(60), nullable=True)

    values: Mapped[list["AssetValue"]] = relationship(back_populates="asset", cascade="all, delete-orphan")
    transactions: Mapped[list["AssetTransaction"]] = relationship(
        back_populates="asset", cascade="all, delete-orphan"
    )
    group: Mapped[Optional["AssetGroup"]] = relationship(back_populates="assets")
