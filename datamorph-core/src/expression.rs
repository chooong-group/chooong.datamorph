//! Polars expression plugin ABI 0.1. The host checks the Polars runtime version
//! before registering these symbols. Only Arrow C data crosses the boundary.

use std::cell::Cell;
use std::ffi::{CStr, c_char};
use std::panic::catch_unwind;

use polars_arrow::datatypes::{ArrowDataType, Field};
use polars_arrow::ffi::{ArrowSchema, export_field_to_c, import_field_from_c};
use polars_core::prelude::{BooleanChunked, Int64Chunked, IntoSeries, Series};
use polars_ffi::version_0::{CallerContext, SeriesExport, export_series, import_series};

thread_local! {
    static LAST_ERROR: Cell<&'static CStr> = const { Cell::new(c"") };
}

#[unsafe(no_mangle)]
pub extern "C" fn _polars_plugin_get_version() -> u32 {
    let (major, minor) = polars_ffi::get_version();
    (u32::from(major) << 16) | u32::from(minor)
}

#[unsafe(no_mangle)]
pub extern "C" fn _polars_plugin_get_last_error_message() -> *const c_char {
    LAST_ERROR.with(|error| error.get().as_ptr())
}

fn report<T>(result: std::thread::Result<Result<T, &'static CStr>>) -> Option<T> {
    match result {
        Ok(Ok(value)) => Some(value),
        Ok(Err(message)) => {
            LAST_ERROR.set(message);
            None
        }
        Err(_) => {
            LAST_ERROR.set(c"PANIC");
            None
        }
    }
}

// The Polars caller transfers the SeriesExport contents (the caller still
// owns the buffer) and provides an initialized, empty return slot.
unsafe fn evaluate(
    input: *mut SeriesExport,
    count: usize,
    output: *mut SeriesExport,
    transform: fn(&Int64Chunked) -> Series,
) {
    let result = catch_unwind(|| {
        if count != 1 {
            for index in 0..count {
                // SAFETY: consume each transferred export exactly once.
                let _ = unsafe { import_series(input.add(index).read()) };
            }
            return Err(c"DataMorph increment requires exactly one input");
        }
        // SAFETY: the single transferred export is valid and owned by this call.
        let series = unsafe { import_series(input.read()) }
            .map_err(|_| c"DataMorph increment could not import input")?;
        let values = series
            .i64()
            .map_err(|_| c"DataMorph increment requires Int64")?;
        Ok(export_series(&transform(values)))
    });
    if let Some(value) = report(result) {
        // SAFETY: the caller provided an empty return slot for this export.
        unsafe { *output = value };
    }
}

// Schema arguments remain owned by the caller, which provides an empty output slot.
unsafe fn field(
    input: *const ArrowSchema,
    count: usize,
    output: *mut ArrowSchema,
    dtype: ArrowDataType,
) {
    let result = catch_unwind(|| {
        if count != 1 {
            return Err(c"DataMorph increment requires exactly one input field");
        }
        // SAFETY: Polars provides a valid Arrow C schema for each argument.
        let source = unsafe { import_field_from_c(&*input) }
            .map_err(|_| c"DataMorph increment could not import input field")?;
        if source.dtype != ArrowDataType::Int64 {
            return Err(c"DataMorph increment requires Int64");
        }
        Ok(export_field_to_c(&Field::new(source.name, dtype, true)))
    });
    if let Some(value) = report(result) {
        // SAFETY: the caller provided an empty return slot for this schema.
        unsafe { *output = value };
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn _polars_plugin_datamorph_increment(
    input: *mut SeriesExport,
    count: usize,
    _kwargs: *const u8,
    _kwargs_len: usize,
    output: *mut SeriesExport,
    _context: *const CallerContext,
) {
    // SAFETY: Polars supplies the owned exports and the return slot.
    unsafe {
        evaluate(input, count, output, |values| {
            values
                .iter()
                .map(|value| value.and_then(|number| number.checked_add(1)))
                .collect::<Int64Chunked>()
                .with_name(values.name().clone())
                .into_series()
        });
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn _polars_plugin_field_datamorph_increment(
    input: *const ArrowSchema,
    count: usize,
    output: *mut ArrowSchema,
    _kwargs: *const u8,
    _kwargs_len: usize,
) {
    // SAFETY: Polars supplies the fields and the return slot.
    unsafe { field(input, count, output, ArrowDataType::Int64) };
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn _polars_plugin_datamorph_increment_overflow(
    input: *mut SeriesExport,
    count: usize,
    _kwargs: *const u8,
    _kwargs_len: usize,
    output: *mut SeriesExport,
    _context: *const CallerContext,
) {
    // SAFETY: Polars supplies the owned exports and the return slot.
    unsafe {
        evaluate(input, count, output, |values| {
            values
                .iter()
                .map(|value| value == Some(i64::MAX))
                .collect::<BooleanChunked>()
                .with_name(values.name().clone())
                .into_series()
        });
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn _polars_plugin_field_datamorph_increment_overflow(
    input: *const ArrowSchema,
    count: usize,
    output: *mut ArrowSchema,
    _kwargs: *const u8,
    _kwargs_len: usize,
) {
    // SAFETY: Polars supplies the fields and the return slot.
    unsafe { field(input, count, output, ArrowDataType::Boolean) };
}
