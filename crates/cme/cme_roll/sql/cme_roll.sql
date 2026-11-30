-- CME roll indicators (docs/cme_roll.md section 1A). Only this schema is written.
CREATE SCHEMA IF NOT EXISTS cme_roll;

CREATE TABLE IF NOT EXISTS cme_roll.daily_indicators (
    product          text             NOT NULL,
    contract_month   text             NOT NULL,  -- YYYY-MM delivery month
    ric              text             NOT NULL,  -- LSEG RIC of the delivered directory
    trade_date       date             NOT NULL,  -- CME Globex session (opens 17:00 CT the day before)
    volume           bigint           NOT NULL,  -- contracts traded in the session (kline.parquet)
    trades           bigint           NOT NULL,
    trading_minutes  integer          NOT NULL,  -- K-line minutes with status TRADING
    l2_seconds       double precision NOT NULL,  -- trading-minute time with a known L2 book
    depth_twa        double precision,           -- time-weighted bid+ask size of levels 1..5
    l2_updates       bigint           NOT NULL,  -- L2 rows (book changes) in trading minutes
    spread_twa       double precision,           -- time-weighted L1 ask - bid
    method           text             NOT NULL,
    computed_utc     timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (product, contract_month, trade_date)
);

COMMENT ON TABLE cme_roll.daily_indicators IS
  'Per contract and CME trade date: volume/trades from delivered kline.parquet, L2 top-5 depth TWA over TRADING minutes from l2_250ms.parquet; written by cme_roll_indicators (crates/cme/cme_roll), see docs/cme_roll.md';
