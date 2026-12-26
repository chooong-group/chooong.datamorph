//! Stream typed Arrow row groups to Parquet using the pinned Polars encoder.

use std::{
    fmt,
    io::{self, Write},
};

use polars_arrow::{
    array::{Array, StructArray},
    datatypes::{ArrowDataType, ArrowSchema, Field},
};
use polars_error::PolarsError;
use polars_parquet::{
    read::ParquetError,
    write::{
        CompressionOptions, Compressor, DynIter, DynStreamingIterator, FallibleStreamingIterator,
        FileWriter, StatisticsOptions, Version, WriteOptions, array_to_columns, get_dtype_encoding,
        schema_to_metadata_key,
    },
};

#[derive(Debug)]
pub enum ParquetWriteError {
    SchemaChanged,
    RowCount,
    Encode(String),
    Io(io::Error),
}

impl fmt::Display for ParquetWriteError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SchemaChanged => {
                formatter.write_str("Parquet batch schema differs from the writer schema")
            }
            Self::RowCount => formatter.write_str("Parquet row count exceeds UInt64"),
            Self::Encode(error) => formatter.write_str(error),
            Self::Io(error) => fmt::Display::fmt(error, formatter),
        }
    }
}

impl std::error::Error for ParquetWriteError {}

impl From<PolarsError> for ParquetWriteError {
    fn from(error: PolarsError) -> Self {
        match error {
            PolarsError::IO { error, .. } => Self::Io(error.raw_os_error().map_or_else(
                || io::Error::new(error.kind(), error.to_string()),
                io::Error::from_raw_os_error,
            )),
            error => Self::Encode(error.to_string()),
        }
    }
}

pub struct ParquetBatchWriter<W: Write> {
    writer: FileWriter<W>,
    rows: u64,
}

impl<W: Write> ParquetBatchWriter<W> {
    pub fn new(output: W, fields: &[Field]) -> Result<Self, ParquetWriteError> {
        let schema: ArrowSchema = fields
            .iter()
            .map(|field| (field.name.clone(), field.clone()))
            .collect();
        if schema.len() != fields.len() || schema.is_empty() {
            return Err(ParquetWriteError::SchemaChanged);
        }
        let options = WriteOptions {
            statistics: StatisticsOptions::default(),
            compression: CompressionOptions::Zstd(None),
            version: Version::V1,
            data_page_size: None,
        };
        let writer = FileWriter::try_new(output, schema, options)?;
        Ok(Self { writer, rows: 0 })
    }

    pub fn write_group(&mut self, batch: &StructArray) -> Result<(), ParquetWriteError> {
        let schema = self.writer.schema();
        if batch.null_count() != 0 || !schema.iter_values().eq(batch.fields()) {
            return Err(ParquetWriteError::SchemaChanged);
        }
        if batch.is_empty() {
            return Ok(());
        }
        let rows = u64::try_from(batch.len()).map_err(|_| ParquetWriteError::RowCount)?;
        let total = self
            .rows
            .checked_add(rows)
            .ok_or(ParquetWriteError::RowCount)?;
        let options = self.writer.options();
        let mut columns = Vec::new();
        for (array, field) in batch
            .values()
            .iter()
            .zip(self.writer.parquet_schema().fields())
        {
            let encodings = get_dtype_encoding(array.dtype());
            let pages = array_to_columns(array, field.clone(), options, &encodings)?;
            columns.extend(pages.into_iter().map(|pages| {
                let pages = pages.map(|page| {
                    page.map_err(|error| ParquetError::FeatureNotSupported(error.to_string()))
                });
                let compression = Compressor::new_from_vec(pages, options.compression, vec![]);
                Ok(DynStreamingIterator::new(compression.map_err(Into::into)))
            }));
        }
        self.writer.write(rows, DynIter::new(columns.into_iter()))?;
        self.rows = total;
        Ok(())
    }

    pub fn finish(mut self) -> Result<u64, ParquetWriteError> {
        self.writer.end(None)?;
        self.flush()
    }

    /// Keep Arrow views in memory and publish offsets-based Arrow metadata for readers.
    pub(crate) fn finish_interoperable(mut self) -> Result<u64, ParquetWriteError> {
        let schema = self
            .writer
            .schema()
            .iter_values()
            .map(|field| {
                let field = interoperable_field(field.clone());
                (field.name.clone(), field)
            })
            .collect();
        self.writer
            .end(Some(vec![schema_to_metadata_key(&schema)]))?;
        self.flush()
    }

    fn flush(self) -> Result<u64, ParquetWriteError> {
        self.writer
            .into_inner()
            .flush()
            .map_err(ParquetWriteError::Io)?;
        Ok(self.rows)
    }
}

fn interoperable_field(mut field: Field) -> Field {
    use ArrowDataType as Dtype;
    field.dtype = match field.dtype {
        Dtype::Utf8View => Dtype::LargeUtf8,
        Dtype::BinaryView => Dtype::LargeBinary,
        Dtype::List(item) => Dtype::List(Box::new(interoperable_field(*item))),
        Dtype::LargeList(item) => Dtype::LargeList(Box::new(interoperable_field(*item))),
        Dtype::FixedSizeList(item, size) => {
            Dtype::FixedSizeList(Box::new(interoperable_field(*item)), size)
        }
        Dtype::Struct(fields) => {
            Dtype::Struct(fields.into_iter().map(interoperable_field).collect())
        }
        Dtype::Map(item, sorted) => Dtype::Map(Box::new(interoperable_field(*item)), sorted),
        dtype => dtype,
    };
    field
}
