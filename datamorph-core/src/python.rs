//! CPython bindings for the native DataMorph components.

use std::fs::File;
use std::io::BufWriter;
use std::path::PathBuf;

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;

use crate::calendar::{self, PersianYearError};
use crate::parquet::{self, ParquetPartError};
use crate::text::FlatTextReader;

#[pyfunction]
fn persian_year_starts(first_year: u16, last_year: u16) -> PyResult<Vec<i32>> {
    calendar::persian_year_starts(first_year, last_year).map_err(|error| match error {
        PersianYearError::InvalidRange => PyValueError::new_err(error.to_string()),
        _ => PyRuntimeError::new_err(error.to_string()),
    })
}

#[pyclass(module = "chooong.datamorph.rust")]
struct ParquetParts(parquet::ParquetParts<BufWriter<File>>);

impl From<ParquetPartError> for PyErr {
    fn from(error: ParquetPartError) -> Self {
        match error {
            ParquetPartError::Io(error) => error.into(),
            ParquetPartError::InvalidFragment(_) => PyValueError::new_err(error.to_string()),
        }
    }
}

#[pymethods]
impl ParquetParts {
    #[new]
    fn new(path: PathBuf) -> PyResult<Self> {
        Ok(Self(parquet::ParquetParts::new(BufWriter::new(
            File::create(path)?,
        ))?))
    }

    fn append(&mut self, fragment: &[u8]) -> PyResult<()> {
        self.0.append(fragment).map_err(Into::into)
    }

    fn finish(&mut self) -> PyResult<i64> {
        self.0.finish().map_err(Into::into)
    }

    fn close(&mut self) {
        self.0.close();
    }
}

#[pymodule]
fn rust(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(persian_year_starts, module)?)?;
    module.add_class::<ParquetParts>()?;
    module.add_class::<FlatTextReader>()
}
