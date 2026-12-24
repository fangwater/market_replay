//! Parallel Tonglian L2 replay into a year+product RocksDB.
//!
//! Writes simulated trades (`Volume` deltas), the last two-sided five-level
//! book of each local second, `OpenInt` changes, and DCE/GFEX best-price
//! order queues (one source row per record). Python 1s CSV / ClickHouse
//! writers are retired.

pub use cn_futures_core::{baseline_1min, codec, events, session, universe};

pub mod db;
pub mod dominant_table;
pub mod export_1min;
pub mod export_1s;
pub mod export_hfq;
pub mod export_ylabel;
pub mod hfq;
pub mod multipliers;
pub mod size_thresholds;
pub mod source;
pub mod window;
pub mod ylabel_1m;

pub use codec::{
    decode_depth, decode_key, decode_oi, decode_queue, decode_trade, encode_depth, encode_key,
    encode_oi, encode_queue, encode_trade, DepthRecord, OiRecord, QueueRecord, TradeRecord,
    CF_REPLAY_META, KIND_DEPTH, KIND_OI, KIND_QUEUE, KIND_TRADE, STATUS_DONE, STATUS_WRITING,
};
pub use db::{
    open_rocksdb, open_rocksdb_read_only, run_replay, Job, ReplayArgs, DEFAULT_ROCKSDB_DIR,
};
pub use export_1s::{exchange_of, split_depth_segments, ExportArgs, ExportStats};
pub use session::Exchange;
pub use source::{parse_day, DEFAULT_LOOKBACK_DAYS, DEFAULT_OVERLAP_CUT};
