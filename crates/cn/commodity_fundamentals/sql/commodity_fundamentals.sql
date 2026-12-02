-- Commodity objective fundamentals (Eastmoney CN warrants, Westmetall LME, FRED, EIA, USDA PSD).
-- Lives in the commodity_fundamentals schema of market_metadata; never touches public,
-- cn_futures_reference, cme_roll, or lseg_open_interest.
CREATE SCHEMA IF NOT EXISTS commodity_fundamentals;

-- Audit log of every scheduled or manual sync per (source, dataset_key).
CREATE TABLE IF NOT EXISTS commodity_fundamentals.sync_runs (
    run_id               bigserial   PRIMARY KEY,
    fetched_utc          timestamptz NOT NULL DEFAULT now(),
    source               text        NOT NULL,
    dataset_key          text        NOT NULL,
    source_url           text        NOT NULL,
    source_modified_utc  timestamptz,
    raw_sha256           text        NOT NULL,
    raw_path             text        NOT NULL,
    row_count            integer     NOT NULL,
    inserted_or_changed  integer     NOT NULL,
    unchanged            integer     NOT NULL,
    status               text        NOT NULL,
    notes                text
);

CREATE INDEX IF NOT EXISTS idx_cf_sync_runs_fetched
    ON commodity_fundamentals.sync_runs (fetched_utc DESC);

CREATE INDEX IF NOT EXISTS idx_cf_sync_runs_source
    ON commodity_fundamentals.sync_runs (source, dataset_key, fetched_utc DESC);

-- Metadata dictionary of all fundamental series & PIT grading.
CREATE TABLE IF NOT EXISTS commodity_fundamentals.series_catalog (
    source               text        NOT NULL,
    series_id            text        NOT NULL,
    metric_kind          text        NOT NULL,
    description          text        NOT NULL,
    unit                 text        NOT NULL,
    frequency            text        NOT NULL,
    mapped_cn_products   text[]      NOT NULL DEFAULT '{}',
    pit_grade            text        NOT NULL, -- 'strict_pit' | 'revised_bulk'
    pit_rule             text        NOT NULL,
    updated_utc          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, series_id)
);

-- Bi-temporal point-in-time versioned fundamental observations.
-- Upstream revisions produce a new row with a new vintage_hash and flip is_latest atomically,
-- preserving historical vintages for leak-free market replay.
CREATE TABLE IF NOT EXISTS commodity_fundamentals.observations (
    source               text             NOT NULL,
    series_id            text             NOT NULL,
    obs_date             date             NOT NULL,
    period_key           text             NOT NULL DEFAULT '',
    vintage_hash         text             NOT NULL,
    value                double precision NOT NULL,
    value_text           text             NOT NULL,
    unit                 text             NOT NULL,
    pit_grade            text             NOT NULL, -- 'strict_pit' | 'revised_bulk'
    release_utc          timestamptz,
    effective_cn_day     date             NOT NULL,
    first_seen_utc       timestamptz      NOT NULL,
    last_seen_utc        timestamptz      NOT NULL,
    is_latest            boolean          NOT NULL DEFAULT true,
    payload              jsonb,
    PRIMARY KEY (source, series_id, obs_date, period_key, vintage_hash)
);

CREATE INDEX IF NOT EXISTS idx_cf_obs_latest_lookup
    ON commodity_fundamentals.observations (source, series_id, obs_date DESC)
    WHERE is_latest;

CREATE INDEX IF NOT EXISTS idx_cf_obs_effective_cn_day
    ON commodity_fundamentals.observations (effective_cn_day, source, series_id)
    WHERE is_latest;

CREATE INDEX IF NOT EXISTS idx_cf_obs_pit_asof
    ON commodity_fundamentals.observations (source, series_id, effective_cn_day, first_seen_utc);

-- Normalized versioned daily registered warrants across domestic commodity exchanges
-- (XSGE / XSIE / XDCE / XZCE / XGFE). Supports multiple sources (eastmoney_warrant,
-- future terminal_backfill or exchange_official) without overwriting each other.
CREATE TABLE IF NOT EXISTS commodity_fundamentals.cn_warrant_daily (
    exchange             text             NOT NULL,
    product              text             NOT NULL,
    raw_security_code    text             NOT NULL,
    trade_date           date             NOT NULL,
    source               text             NOT NULL,
    record_hash          text             NOT NULL,
    warrant_qty          double precision NOT NULL,
    warrant_qty_text     text             NOT NULL,
    daily_change         double precision,
    daily_change_text    text,
    unit                 text             NOT NULL,
    market_code          text,
    effective_cn_day     date             NOT NULL,
    first_seen_utc       timestamptz      NOT NULL,
    last_seen_utc        timestamptz      NOT NULL,
    is_latest            boolean          NOT NULL DEFAULT true,
    PRIMARY KEY (exchange, product, trade_date, source, record_hash)
);

CREATE INDEX IF NOT EXISTS idx_cf_warrant_latest
    ON commodity_fundamentals.cn_warrant_daily (exchange, product, trade_date DESC)
    WHERE is_latest;

CREATE INDEX IF NOT EXISTS idx_cf_warrant_effective
    ON commodity_fundamentals.cn_warrant_daily (effective_cn_day, product)
    WHERE is_latest;

COMMENT ON TABLE commodity_fundamentals.sync_runs IS
  'Audit log of scheduled/manual fundamental feed syncs written by commodity-fundamentals-sync.';

COMMENT ON TABLE commodity_fundamentals.series_catalog IS
  'Catalog of objective commodity fundamental series, units, China futures mappings, and PIT grades.';

COMMENT ON TABLE commodity_fundamentals.observations IS
  'Bi-temporal versioned observations (Westmetall LME, FRED, EIA Petroleum, USDA PSD) for PIT market replay.';

COMMENT ON TABLE commodity_fundamentals.cn_warrant_daily IS
  'Normalized daily registered warrants for XSGE/XSIE/XDCE/XZCE/XGFE with source provenance and PIT effective_cn_day.';
