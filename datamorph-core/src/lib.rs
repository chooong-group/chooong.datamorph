//! Native module for the DataMorph package.

use pyo3::prelude::*;

#[pymodule]
fn rust(_module: &Bound<'_, PyModule>) -> PyResult<()> {
    Ok(())
}
