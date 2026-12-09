//! Native module for the DataMorph package.

use pyo3::prelude::*;

mod expression;
mod parquet;

#[pymodule]
fn rust(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<parquet::ParquetParts>()
}
