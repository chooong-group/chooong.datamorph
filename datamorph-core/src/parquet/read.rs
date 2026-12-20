//! Read a local checkpoint one Parquet row group at a time.

use std::{
    fmt,
    fs::File,
    io::{self, Cursor, Read, Seek, SeekFrom},
    path::Path,
};

use polars_arrow::{
    array::{Array, StructArray, new_empty_array},
    compute::concatenate::concatenate,
    datatypes::{ArrowDataType, ArrowSchema},
};
use polars_error::PolarsError;
use polars_parquet::read::{
    BasicDecompressor, FileMetadata, PageReader, column_iter_to_arrays, infer_schema, read_metadata,
};

#[derive(Debug)]
pub enum CheckpointReadError {
    Io(io::Error),
    Decode(PolarsError),
    Invalid,
}

impl From<io::Error> for CheckpointReadError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<PolarsError> for CheckpointReadError {
    fn from(error: PolarsError) -> Self {
        Self::Decode(error)
    }
}

impl fmt::Display for CheckpointReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => fmt::Display::fmt(error, formatter),
            Self::Decode(error) => fmt::Display::fmt(error, formatter),
            Self::Invalid => formatter.write_str("invalid Parquet checkpoint layout"),
        }
    }
}

impl std::error::Error for CheckpointReadError {}

pub struct CheckpointReader {
    file: File,
    size: u64,
    metadata: FileMetadata,
    schema: ArrowSchema,
    group: usize,
}

impl CheckpointReader {
    /// Opens a file staged by the engine. Its data pages must use a supported codec.
    pub fn open(path: &Path) -> Result<Self, CheckpointReadError> {
        let mut file = File::open(path)?;
        let size = file.metadata()?.len();
        let metadata = read_metadata(&mut file)?;
        let schema = infer_schema(&metadata)?;
        Ok(Self {
            file,
            size,
            metadata,
            schema,
            group: 0,
        })
    }

    pub fn empty_batch(&self) -> StructArray {
        let fields: Vec<_> = self.schema.iter_values().cloned().collect();
        let arrays = fields
            .iter()
            .map(|field| new_empty_array(field.dtype().clone()))
            .collect();
        StructArray::new(ArrowDataType::Struct(fields), 0, arrays, None)
    }

    pub fn read_group(
        &mut self,
        projection: Option<&[String]>,
    ) -> Result<Option<StructArray>, CheckpointReadError> {
        let Some(group) = self.metadata.row_groups.get(self.group) else {
            return Ok(None);
        };
        let fields = if let Some(projection) = projection {
            projection
                .iter()
                .map(|name| {
                    self.schema
                        .get(name.as_str())
                        .cloned()
                        .ok_or(CheckpointReadError::Invalid)
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            self.schema.iter_values().cloned().collect()
        };
        let mut arrays = Vec::with_capacity(fields.len());
        for field in &fields {
            let columns = group
                .columns_under_root_iter(field.name.as_str())
                .ok_or(CheckpointReadError::Invalid)?;
            let mut types = Vec::with_capacity(columns.len());
            let mut pages = Vec::with_capacity(columns.len());
            for column in columns {
                let range = column.byte_range();
                if range.start < 4 || range.end > self.size || range.end < range.start {
                    return Err(CheckpointReadError::Invalid);
                }
                let length = usize::try_from(range.end - range.start)
                    .map_err(|_| CheckpointReadError::Invalid)?;
                let mut bytes = Vec::new();
                bytes
                    .try_reserve_exact(length)
                    .map_err(|_| CheckpointReadError::Invalid)?;
                self.file.seek(SeekFrom::Start(range.start))?;
                (&mut self.file)
                    .take(length as u64)
                    .read_to_end(&mut bytes)?;
                if bytes.len() != length {
                    return Err(CheckpointReadError::Invalid);
                }
                let reader = PageReader::new(Cursor::new(bytes.into()), column, vec![], usize::MAX);
                pages.push(BasicDecompressor::new(reader, vec![]));
                types.push(&column.descriptor().descriptor.primitive_type);
            }
            let (mut output, _) = column_iter_to_arrays(pages, types, field.clone(), None)?;
            let array = match output.len() {
                0 => new_empty_array(field.dtype().clone()),
                1 => output.pop().expect("one decoded array"),
                _ => concatenate(
                    &output
                        .iter()
                        .map(AsRef::as_ref)
                        .collect::<Vec<&dyn Array>>(),
                )?,
            };
            arrays.push(array);
        }
        let rows = group.num_rows();
        let batch = StructArray::try_new(ArrowDataType::Struct(fields), rows, arrays, None)?;
        self.group += 1;
        Ok(Some(batch))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet::ParquetBatchWriter;
    use polars_arrow::{array::PrimitiveArray, datatypes::Field};

    #[test]
    fn checkpoint_rows_roundtrip_in_native_groups_with_projection() {
        let temporary = tempfile::NamedTempFile::new().unwrap();
        let fields = vec![
            Field::new("source_index".into(), ArrowDataType::UInt64, true),
            Field::new("day".into(), ArrowDataType::Date32, true),
        ];
        let mut writer = ParquetBatchWriter::new(temporary.reopen().unwrap(), &fields).unwrap();
        for index in [10_u64, 18] {
            let group = StructArray::new(
                ArrowDataType::Struct(fields.clone()),
                1,
                vec![
                    PrimitiveArray::from_slice([index]).boxed(),
                    PrimitiveArray::from_slice([1_i32])
                        .to(ArrowDataType::Date32)
                        .boxed(),
                ],
                None,
            );
            writer.write_group(&group).unwrap();
        }
        assert_eq!(writer.finish().unwrap(), 2);
        let mut checkpoint = CheckpointReader::open(temporary.path()).unwrap();
        for index in [10_u64, 18] {
            let batch = checkpoint
                .read_group(Some(&["source_index".into()]))
                .unwrap()
                .unwrap();
            assert_eq!(batch.fields().len(), 1);
            let values = batch.values()[0]
                .as_any()
                .downcast_ref::<PrimitiveArray<u64>>()
                .unwrap();
            assert_eq!(values.values().as_slice(), [index]);
        }
        assert!(checkpoint.read_group(None).unwrap().is_none());
    }
}
