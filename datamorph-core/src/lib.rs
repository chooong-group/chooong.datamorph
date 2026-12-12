//! Native module for the DataMorph package.

use icu_calendar::Date;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;

mod expression;
mod parquet;
mod text;

/// Return Persian New Year boundaries as Polars Date physical values.
#[pyfunction]
fn persian_year_starts(first_year: u16, last_year: u16) -> PyResult<Vec<i32>> {
    if first_year == 0 || first_year > last_year || last_year > 9_377 {
        return Err(PyValueError::new_err("invalid Persian year range"));
    }
    let epoch = Date::try_new_gregorian(1970, 1, 1)
        .map_err(|error| PyRuntimeError::new_err(error.to_string()))?
        .to_rata_die();
    // Include the start of the following year to bound the final supported year.
    (i32::from(first_year)..=i32::from(last_year) + 1)
        .map(|year| {
            let day = Date::try_new_persian(year, 1, 1)
                .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
            i32::try_from(day.to_rata_die() - epoch)
                .map_err(|error| PyRuntimeError::new_err(error.to_string()))
        })
        .collect()
}

#[pymodule]
fn rust(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(persian_year_starts, module)?)?;
    module.add_class::<parquet::ParquetParts>()?;
    module.add_class::<text::FlatTextReader>()
}
