-- Historical three-layer ("三分法") CME roll output tables in market_metadata.cme_roll.
-- Written by `cme-roll-build` (crates/cme/cme_roll); read-only for data_dashboard /roll-rules.
CREATE SCHEMA IF NOT EXISTS cme_roll;

CREATE TABLE IF NOT EXISTS cme_roll.roll_daily (
    product              text             NOT NULL,
    trading_day          date             NOT NULL,
    -- Layer 1: pure market dominant (v2 three-indicator geometric mean > 1.1x, forward-only, no deadline guard)
    market_contract      text,                      -- YYYY-MM
    market_ric           text,
    market_reason        text             NOT NULL, -- seed | hold | score | expired | blocked
    oi_date              date,
    activity_date        date,
    lag_days             integer,
    -- Underlying causal comparison on day E (current contract BEFORE switch vs best candidate contract)
    from_contract        text,
    from_ric             text,
    cand_contract        text,
    cand_ric             text,
    from_oi              bigint,
    cand_oi              bigint,
    from_volume          bigint,
    cand_volume          bigint,
    from_depth           double precision,
    cand_depth           double precision,
    r_oi                 double precision,
    r_volume             double precision,
    r_depth              double precision,
    combined_score       double precision,
    -- Layer 2 + Layer 3: Long strategy (earliest long deadline - buffer_sessions)
    long_contract        text,
    long_ric             text,
    long_action          text             NOT NULL, -- seed | hold | roll_market | roll_window | roll_deadline | flatten | flat | blocked
    long_deadline_date   date,
    long_deadline_kind   text,
    long_exit_day        date,
    -- Layer 2 + Layer 3: Short strategy (earliest short deadline - buffer_sessions)
    short_contract       text,
    short_ric            text,
    short_action         text             NOT NULL,
    short_deadline_date  date,
    short_deadline_kind  text,
    short_exit_day       date,
    buffer_sessions      integer          NOT NULL DEFAULT 1,
    computed_utc         timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (product, trading_day)
);

CREATE INDEX IF NOT EXISTS idx_roll_daily_prod_day
    ON cme_roll.roll_daily (product, trading_day);

CREATE TABLE IF NOT EXISTS cme_roll.roll_events (
    product              text             NOT NULL,
    track                text             NOT NULL, -- 'market_v2' | 'strategy_long' | 'strategy_short'
    effective_day        date             NOT NULL,
    from_contract        text             NOT NULL,
    from_ric             text             NOT NULL,
    to_contract          text,                      -- NULL when action = flatten
    to_ric               text,
    trigger_reason       text             NOT NULL, -- score | expired | roll_market | roll_window | roll_deadline | flatten | reenter
    combined_score       double precision,
    r_oi                 double precision,
    r_volume             double precision,
    r_depth              double precision,
    from_oi              bigint,
    to_oi                bigint,
    from_volume          bigint,
    to_volume            bigint,
    from_depth           double precision,
    to_depth             double precision,
    deadline_date        date,
    days_before_deadline integer,
    summary_zh           text             NOT NULL,
    computed_utc         timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (product, track, effective_day)
);

CREATE INDEX IF NOT EXISTS idx_roll_events_prod_track
    ON cme_roll.roll_events (product, track, effective_day);

COMMENT ON TABLE cme_roll.roll_daily IS
  'Daily causal three-layer roll time series per CME product (Layer 1 market_v2 + raw OI/Vol/Depth & ratios + Layer 2/3 Long/Short strategy actions).';

COMMENT ON TABLE cme_roll.roll_events IS
  'Per-roll & flatten event ledger with full indicator attribution and deadline distance.';
