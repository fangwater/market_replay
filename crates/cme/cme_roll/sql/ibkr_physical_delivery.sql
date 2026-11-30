-- IBKR physical delivery cutoffs & broker liquidation deadlines (docs/ibkr_delivery.md).
-- Lives in the cme_roll schema of market_metadata; never touches public or cn_futures_reference.
CREATE SCHEMA IF NOT EXISTS cme_roll;

-- Audit log of every scheduled or manual sync from IBKR's public physical delivery feed.
CREATE TABLE IF NOT EXISTS cme_roll.ibkr_delivery_sync_runs (
    run_id                 bigserial   PRIMARY KEY,
    fetched_utc            timestamptz NOT NULL DEFAULT now(),
    source_url             text        NOT NULL,
    source_date_utc        timestamptz,
    raw_sha256             text        NOT NULL,
    raw_path               text        NOT NULL,
    row_count              integer     NOT NULL,
    exchange_count         integer     NOT NULL,
    product_count          integer     NOT NULL,
    inserted_or_changed    integer     NOT NULL,
    unchanged              integer     NOT NULL,
    deactivated            integer     NOT NULL DEFAULT 0,
    cross_check_checked    integer     NOT NULL DEFAULT 0,
    cross_check_mismatches integer     NOT NULL DEFAULT 0,
    status                 text        NOT NULL,
    notes                  text
);

CREATE INDEX IF NOT EXISTS idx_ibkr_delivery_sync_runs_fetched
    ON cme_roll.ibkr_delivery_sync_runs (fetched_utc DESC);

-- Point-in-time versioned history of IBKR physical delivery records.
-- Expired contracts remain with active_in_latest_sync = false; any revision from IBKR
-- produces a new row with its own record_hash and updates is_latest atomically.
CREATE TABLE IF NOT EXISTS cme_roll.ibkr_physical_delivery_versions (
    conid                    text        NOT NULL,
    record_hash              text        NOT NULL,
    exchange                 text        NOT NULL,
    trading_class            text        NOT NULL,
    contract_type            text        NOT NULL,
    contract_month           text        NOT NULL, -- YYYYMM
    description              text        NOT NULL,
    cash_accounts_only       boolean     NOT NULL,
    liquid_time_limit        text        NOT NULL,
    holiday_dates            text,
    long_cutoff_raw          text,
    short_cutoff_raw         text,
    long_liq_raw             text,
    short_liq_raw            text,
    exchange_tz              text,
    long_cutoff_local        timestamp,
    short_cutoff_local       timestamp,
    long_liq_local           timestamp,
    short_liq_local          timestamp,
    long_cutoff_utc          timestamptz,
    short_cutoff_utc         timestamptz,
    long_liq_utc             timestamptz,
    short_liq_utc            timestamptz,
    source_date_utc          timestamptz,
    first_seen_utc           timestamptz NOT NULL,
    last_seen_utc            timestamptz NOT NULL,
    is_latest                boolean     NOT NULL DEFAULT true,
    active_in_latest_sync    boolean     NOT NULL DEFAULT true,
    PRIMARY KEY (conid, record_hash)
);

CREATE INDEX IF NOT EXISTS idx_ibkr_pd_latest_lookup
    ON cme_roll.ibkr_physical_delivery_versions (exchange, trading_class, contract_month)
    WHERE is_latest;

CREATE INDEX IF NOT EXISTS idx_ibkr_pd_active
    ON cme_roll.ibkr_physical_delivery_versions (active_in_latest_sync, exchange, trading_class)
    WHERE is_latest;

-- Normalized Layer-2 account holding deadline table ("三分法").
-- One row per (conid, constraint_kind, direction, source). Designed so additional sources
-- (e.g. cme_rule, cme_refdata_api, hrd_ltd) can coexist without overwriting IBKR rows.
CREATE TABLE IF NOT EXISTS cme_roll.contract_deadlines (
    conid                  text        NOT NULL,
    ibkr_exchange          text        NOT NULL,
    ibkr_trading_class     text        NOT NULL,
    lseg_exchange_dir      text,
    lseg_product           text,
    contract_month         text        NOT NULL, -- YYYY-MM
    description            text        NOT NULL,
    constraint_kind        text        NOT NULL, -- 'exchange_cutoff' | 'broker_liquidation'
    direction              text        NOT NULL, -- 'long' | 'short'
    source                 text        NOT NULL, -- 'ibkr_physicaldelivery'
    deadline_local         timestamp   NOT NULL,
    timezone               text,                 -- IANA tz (NULL if exchange unmapped)
    deadline_utc           timestamptz,
    time_precision         text        NOT NULL DEFAULT 'minute', -- 'minute' | 'date_only'
    cash_accounts_only     boolean     NOT NULL DEFAULT false,
    liquid_time_limit      text,
    source_date_utc        timestamptz,
    fetched_utc            timestamptz NOT NULL,
    active_in_latest_sync  boolean     NOT NULL DEFAULT true,
    PRIMARY KEY (conid, constraint_kind, direction, source)
);

ALTER TABLE cme_roll.contract_deadlines
    ADD COLUMN IF NOT EXISTS time_precision text NOT NULL DEFAULT 'minute';

CREATE INDEX IF NOT EXISTS idx_contract_deadlines_lseg
    ON cme_roll.contract_deadlines (lseg_exchange_dir, lseg_product, contract_month, direction);

CREATE INDEX IF NOT EXISTS idx_contract_deadlines_ibkr
    ON cme_roll.contract_deadlines (ibkr_exchange, ibkr_trading_class, contract_month, direction);

COMMENT ON TABLE cme_roll.ibkr_delivery_sync_runs IS
  'Audit log of daily syncs from https://www.interactivebrokers.com/webrest/futures/physicaldelivery; written by ibkr-delivery-sync (crates/cme/cme_roll).';

COMMENT ON TABLE cme_roll.ibkr_physical_delivery_versions IS
  'Point-in-time versioned IBKR physical delivery & liquidation records; expired contracts retained with active_in_latest_sync = false.';

COMMENT ON TABLE cme_roll.contract_deadlines IS
  'Normalized per-contract, per-constraint, per-direction holding deadlines (local time, IANA timezone, UTC instant, source).';
