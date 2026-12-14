//! Native DataMorph components and optional CPython bindings.

pub mod calendar;
pub mod parquet;

#[cfg(feature = "python")]
mod expression;
#[cfg(feature = "python")]
mod python;
#[cfg(feature = "python")]
mod text;
