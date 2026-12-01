//! Unified CME dominant-contract rule and three-layer ("三分法") roll/deadline framework.
//! See docs/cme_roll.md and docs/ibkr_delivery.md.
pub mod calendar;
pub mod contract;
pub mod deadline_rules;
pub mod deadlines;
pub mod hfq_offsets;
pub mod ibkr_delivery;
pub mod indicators;
pub mod risk;
pub mod rule;
