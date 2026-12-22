//! Native DataMorph components and optional CPython bindings.

/// Optional AI runtime for Rust hosts.
#[cfg(feature = "ai-gate")]
pub use datamorph_ai_runtime as ai_gate;

pub mod business_days;
pub mod calendar;
pub mod cgroup;
#[doc(hidden)]
pub mod cli_failure;
pub mod column_concat;
pub mod column_split;
pub mod comparison;
pub mod conditional;
pub mod config;
pub mod config_file;
mod contact;
mod country;
pub mod csv;
pub mod csv_output;
pub mod currency;
pub mod date_arithmetic;
pub mod date_text;
mod datetime;
pub mod diagnostics;
pub mod dtypes;
pub mod edifact_native;
pub mod exchange;
pub mod execution;
pub mod file_digest;
pub mod filesystem;
mod gtin;
mod iban;
pub mod issue_masks;
pub mod json_record;
pub mod json_structure;
pub mod mapping;
pub mod math;
pub mod minor_units;
pub mod money;
pub mod native_plugins;
pub mod ndjson;
pub mod nulls;
pub mod numeric_range;
pub mod numeric_text;
pub mod parquet;
#[cfg(unix)]
pub mod path_policy;
pub mod planning;
pub mod plugin_contract;
pub mod projection;
#[cfg(unix)]
pub mod publication;
pub mod reference;
pub mod regional_decimal;
pub mod registry;
pub mod run_budget;
pub mod scalar_text;
mod sku;
pub mod temporal;
pub mod text;
pub mod text_transform;
mod ubl;
mod units;
#[cfg(unix)]
pub mod workspace;

#[cfg(feature = "python")]
mod expression;
#[cfg(feature = "python")]
mod python;

#[cfg(windows)]
pub mod windows_acl;
