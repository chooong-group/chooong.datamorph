//! Read local Parquet sources and checkpoints one row group at a time.

use std::{
    fmt,
    fs::{File, OpenOptions},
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
use polars_parquet_format::{PageHeader, PageType, thrift::protocol::TCompactInputProtocol};

#[derive(Debug)]
pub enum CheckpointReadError {
    Io(io::Error),
    Decode(PolarsError),
    Invalid,
    UnsupportedType(String, ArrowDataType),
    Limit,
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
            Self::Invalid => formatter.write_str("invalid Parquet file layout"),
            Self::UnsupportedType(name, dtype) => write!(
                formatter,
                "column '{name}': unsupported Parquet type {}",
                crate::dtypes::dtype_name(dtype)
            ),
            Self::Limit => {
                formatter.write_str("Parquet source exceeds its row group, page or metadata budget")
            }
        }
    }
}

impl std::error::Error for CheckpointReadError {}

#[derive(Clone, Copy)]
pub struct ParquetSourceLimits {
    pub max_footer_bytes: usize,
    pub max_group_bytes: usize,
    pub max_group_rows: usize,
}

impl Default for ParquetSourceLimits {
    fn default() -> Self {
        Self {
            max_footer_bytes: 64 * 1024 * 1024,
            max_group_bytes: 256 * 1024 * 1024,
            max_group_rows: 1_048_576,
        }
    }
}

pub struct CheckpointReader {
    file: File,
    size: u64,
    metadata: FileMetadata,
    schema: ArrowSchema,
    group: usize,
    limits: Option<ParquetSourceLimits>,
}

impl CheckpointReader {
    /// Opens a file staged by the engine. Its data pages must use a supported codec.
    pub fn open(path: &Path) -> Result<Self, CheckpointReadError> {
        Self::open_inner(path, None)
    }

    /// Open an external file and enforce limits before allocating group buffers.
    pub fn open_source(
        path: &Path,
        limits: ParquetSourceLimits,
    ) -> Result<Self, CheckpointReadError> {
        Self::open_inner(path, Some(limits))
    }

    pub fn num_rows(&self) -> usize {
        self.metadata.num_rows
    }

    fn open_inner(
        path: &Path,
        limits: Option<ParquetSourceLimits>,
    ) -> Result<Self, CheckpointReadError> {
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        if limits.is_some() {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NONBLOCK);
        }
        let mut file = options.open(path)?;
        let info = file.metadata()?;
        if !info.is_file() {
            return Err(CheckpointReadError::Invalid);
        }
        let mut size = info.len();
        let metadata = if let Some(limits) = limits {
            let mut magic = [0; 4];
            file.read_exact(&mut magic)?;
            if size < 12 || magic != *b"PAR1" {
                return Err(CheckpointReadError::Invalid);
            }
            file.seek(SeekFrom::End(-8))?;
            let mut footer = [0; 8];
            file.read_exact(&mut footer)?;
            if footer[4..] != *b"PAR1" {
                return Err(CheckpointReadError::Invalid);
            }
            let length = u32::from_le_bytes(footer[..4].try_into().expect("four length bytes"));
            if length as usize > limits.max_footer_bytes {
                return Err(CheckpointReadError::Limit);
            }
            size = size
                .checked_sub(u64::from(length) + 8)
                .filter(|&start| start >= 4)
                .ok_or(CheckpointReadError::Invalid)?;
            file.seek(SeekFrom::Start(size))?;
            let mut footer_data = vec![0; length as usize];
            file.read_exact(&mut footer_data)?;
            polars_parquet::parquet::read::deserialize_metadata(footer_data.into())
                .map_err(PolarsError::from)?
        } else {
            read_metadata(&mut file)?
        };
        let schema = infer_schema(&metadata)?;
        if limits.is_some() {
            for field in schema.iter_values() {
                validate_source_type(field.name.as_str(), field.dtype())?;
            }
        }
        Ok(Self {
            file,
            size,
            metadata,
            schema,
            group: 0,
            limits,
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
        if let Some(limits) = self.limits {
            if group.num_rows() > limits.max_group_rows
                || group.total_byte_size() > limits.max_group_bytes
            {
                return Err(CheckpointReadError::Limit);
            }
            let mut compressed = 0_usize;
            let mut uncompressed = 0_usize;
            for column in group.parquet_columns() {
                let length = usize::try_from(column.compressed_size())
                    .map_err(|_| CheckpointReadError::Invalid)?;
                let expanded = usize::try_from(column.uncompressed_size())
                    .map_err(|_| CheckpointReadError::Invalid)?;
                compressed = compressed
                    .checked_add(length)
                    .ok_or(CheckpointReadError::Limit)?;
                uncompressed = uncompressed
                    .checked_add(expanded)
                    .ok_or(CheckpointReadError::Limit)?;
                if compressed.max(uncompressed) > limits.max_group_bytes {
                    return Err(CheckpointReadError::Limit);
                }
            }
        }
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
                let start = u64::try_from(
                    column
                        .dictionary_page_offset()
                        .unwrap_or_else(|| column.data_page_offset()),
                )
                .map_err(|_| CheckpointReadError::Invalid)?;
                let length = u64::try_from(column.compressed_size())
                    .map_err(|_| CheckpointReadError::Invalid)?;
                let end = start
                    .checked_add(length)
                    .ok_or(CheckpointReadError::Invalid)?;
                let range = start..end;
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
                let page_budget = if let Some(limits) = self.limits {
                    let budget = usize::try_from(column.uncompressed_size())
                        .map_err(|_| CheckpointReadError::Invalid)?
                        .min(limits.max_group_bytes);
                    validate_pages(&bytes, budget, limits.max_group_bytes, column.num_values())?;
                    limits.max_group_bytes
                } else {
                    usize::MAX
                };
                let reader =
                    PageReader::new(Cursor::new(bytes.into()), column, vec![], page_budget);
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

fn validate_source_type(name: &str, dtype: &ArrowDataType) -> Result<(), CheckpointReadError> {
    match dtype {
        ArrowDataType::Decimal256(..) => Err(CheckpointReadError::UnsupportedType(
            name.to_owned(),
            dtype.clone(),
        )),
        ArrowDataType::Struct(fields) => {
            for field in fields {
                validate_source_type(&format!("{name}.{}", field.name), field.dtype())?;
            }
            Ok(())
        }
        ArrowDataType::List(field)
        | ArrowDataType::LargeList(field)
        | ArrowDataType::FixedSizeList(field, _) => {
            validate_source_type(&format!("{name}[]"), field.dtype())
        }
        ArrowDataType::Map(field, _) => validate_source_type(name, field.dtype()),
        ArrowDataType::Dictionary(_, values, _) => validate_source_type(name, values),
        ArrowDataType::Union(union) => {
            for field in &union.fields {
                validate_source_type(&format!("{name}.{}", field.name), field.dtype())?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn validate_pages(
    data: &[u8],
    budget: usize,
    max_values: usize,
    expected: i64,
) -> Result<(), CheckpointReadError> {
    let mut reader = Cursor::new(data);
    let mut decoded = 0_usize;
    let mut values = 0_i64;
    let mut dictionary = false;
    while reader.position() < data.len() as u64 {
        let mut protocol = TCompactInputProtocol::new(&mut reader, data.len());
        let header = PageHeader::read_from_in_protocol(&mut protocol)
            .map_err(|_| CheckpointReadError::Invalid)?;
        let uncompressed = usize::try_from(header.uncompressed_page_size)
            .map_err(|_| CheckpointReadError::Invalid)?;
        decoded = decoded
            .checked_add(uncompressed)
            .ok_or(CheckpointReadError::Limit)?;
        if decoded > budget {
            return Err(CheckpointReadError::Limit);
        }
        let n = if header.type_ == PageType::DICTIONARY_PAGE {
            if dictionary || values != 0 {
                return Err(CheckpointReadError::Invalid);
            }
            dictionary = true;
            let info = header
                .dictionary_page_header
                .ok_or(CheckpointReadError::Invalid)?;
            if info.num_values < 0 || info.num_values as usize > max_values {
                return Err(CheckpointReadError::Limit);
            }
            0
        } else if header.type_ == PageType::DATA_PAGE {
            header
                .data_page_header
                .ok_or(CheckpointReadError::Invalid)?
                .num_values
        } else if header.type_ == PageType::DATA_PAGE_V2 {
            header
                .data_page_header_v2
                .ok_or(CheckpointReadError::Invalid)?
                .num_values
        } else {
            return Err(CheckpointReadError::Invalid);
        };
        if n < 0 {
            return Err(CheckpointReadError::Invalid);
        }
        values = values
            .checked_add(i64::from(n))
            .ok_or(CheckpointReadError::Limit)?;
        if values > expected {
            return Err(CheckpointReadError::Invalid);
        }
        if values as u64 > max_values as u64 {
            return Err(CheckpointReadError::Limit);
        }
        let length =
            u64::try_from(header.compressed_page_size).map_err(|_| CheckpointReadError::Invalid)?;
        let next = reader
            .position()
            .checked_add(length)
            .filter(|&p| p <= data.len() as u64)
            .ok_or(CheckpointReadError::Invalid)?;
        reader.set_position(next);
    }
    if values != expected {
        return Err(CheckpointReadError::Invalid);
    }
    Ok(())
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
