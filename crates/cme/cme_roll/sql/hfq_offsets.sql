-- Strictly causal forward-additive HFQ roll offsets derived from the single
-- canonical overlay rule (`cme_roll.roll_daily.long_contract`) and delivered
-- Parquet closing prices (`baseline_data_1min` / `kline.parquet`).
CREATE TABLE IF NOT EXISTS cme_roll.hfq_offsets (
    product          TEXT NOT NULL,
    trading_day      DATE NOT NULL,
    contract         TEXT,
    ric              TEXT,
    segment_id       BIGINT NOT NULL,
    offset_e9        BIGINT NOT NULL,
    roll_event       TEXT,
    ref_day          DATE,
    ref_price_old_e9 BIGINT,
    ref_price_new_e9 BIGINT,
    gap_delta_e9     BIGINT,
    ref_source       TEXT,
    computed_utc     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (product, trading_day)
);
CREATE INDEX IF NOT EXISTS idx_hfq_offsets_prod_day ON cme_roll.hfq_offsets (product, trading_day);
