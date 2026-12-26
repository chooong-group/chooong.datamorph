//! Assemble a Parquet result from bounded, independently encoded Polars row groups.

use std::fmt;
use std::io::{self, Write};
use std::num::NonZeroUsize;

use polars_parquet_format::thrift::protocol::{TCompactInputProtocol, TCompactOutputProtocol};
use polars_parquet_format::{ColumnChunk, FileMetaData, OffsetIndex};

const MAGIC: &[u8; 4] = b"PAR1";
pub const ROW_GROUP_ROWS: usize = 8192;
pub const ROW_GROUP_BYTES: usize = 16 * 1024 * 1024;

mod read;
mod write;

pub use read::{CheckpointReadError, CheckpointReader, ParquetSourceLimits};
pub use write::{ParquetBatchWriter, ParquetWriteError};

#[derive(Debug, PartialEq, Eq)]
pub struct RowGroupFlush {
    pub before: bool,
    pub after: bool,
}

/// Bound the pending row group by estimated in-memory bytes and by row count.
pub struct RowGroupBudget {
    max_rows: usize,
    max_bytes: usize,
    pending_rows: usize,
    pending_bytes: usize,
}

impl RowGroupBudget {
    pub fn new(max_rows: NonZeroUsize, max_bytes: NonZeroUsize) -> Self {
        Self {
            max_rows: max_rows.get(),
            max_bytes: max_bytes.get(),
            pending_rows: 0,
            pending_bytes: 0,
        }
    }

    pub fn push(&mut self, rows: NonZeroUsize, bytes: usize) -> RowGroupFlush {
        let rows = rows.get();
        let before = self.pending_rows != 0
            && (rows > self.max_rows - self.pending_rows
                || bytes > self.max_bytes - self.pending_bytes);
        if before {
            self.reset();
        }
        self.pending_rows += rows;
        self.pending_bytes += bytes;
        // A single large row still takes its own row group.
        let after = self.pending_rows >= self.max_rows || self.pending_bytes >= self.max_bytes;
        if after {
            self.reset();
        }
        RowGroupFlush { before, after }
    }

    fn reset(&mut self) {
        self.pending_rows = 0;
        self.pending_bytes = 0;
    }
}

#[derive(Debug)]
pub enum ParquetPartError {
    Io(io::Error),
    InvalidFragment(String),
}

impl fmt::Display for ParquetPartError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => fmt::Display::fmt(error, formatter),
            Self::InvalidFragment(message) => {
                write!(formatter, "invalid Parquet fragment: {message}")
            }
        }
    }
}

impl std::error::Error for ParquetPartError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::InvalidFragment(_) => None,
        }
    }
}

impl From<io::Error> for ParquetPartError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

fn invalid(message: impl Into<String>) -> ParquetPartError {
    ParquetPartError::InvalidFragment(message.into())
}

fn shift(offset: i64, base: i64) -> Result<i64, ParquetPartError> {
    offset
        .checked_add(base)
        .filter(|_| offset >= 4)
        .ok_or_else(|| invalid("invalid file offset"))
}

fn shift_optional(offset: &mut Option<i64>, base: i64) -> Result<(), ParquetPartError> {
    *offset = offset.map(|value| shift(value, base)).transpose()?;
    Ok(())
}

/// Assemble a complete file in an empty staged writer at offset zero.
/// Discard the staged output on error.
pub struct ParquetParts<W: Write> {
    output: Option<W>,
    position: i64,
    footer: Option<FileMetaData>,
}

impl<W: Write> ParquetParts<W> {
    pub fn new(mut output: W) -> Result<Self, ParquetPartError> {
        output.write_all(MAGIC)?;
        Ok(Self {
            output: Some(output),
            position: 4,
            footer: None,
        })
    }

    pub fn append(&mut self, fragment: &[u8]) -> Result<(), ParquetPartError> {
        let (body, mut footer) = read_fragment(fragment)?;
        if let Some(current) = &self.footer
            && (current.schema != footer.schema
                || current.key_value_metadata != footer.key_value_metadata
                || current.column_orders != footer.column_orders
                || current.version != footer.version)
        {
            return Err(invalid("schema or file metadata changed"));
        }
        let base = self.position - 4;
        self.write(body)?;
        for group in &mut footer.row_groups {
            shift_optional(&mut group.file_offset, base)?;
            group.ordinal = None; // Optional and limited to 16 bits.
            for column in &mut group.columns {
                self.rebase_column(column, &fragment[..body.len() + 4], base)?;
            }
        }
        if let Some(current) = &mut self.footer {
            current.num_rows = current
                .num_rows
                .checked_add(footer.num_rows)
                .ok_or_else(|| invalid("row count overflow"))?;
            current.row_groups.append(&mut footer.row_groups);
        } else {
            self.footer = Some(footer);
        }
        Ok(())
    }

    pub fn finish(&mut self) -> Result<i64, ParquetPartError> {
        let mut output = self
            .output
            .take()
            .ok_or_else(|| invalid("writer is closed"))?;
        let footer = self
            .footer
            .take()
            .ok_or_else(|| invalid("missing schema"))?;
        let len = footer
            .write_to_out_protocol(&mut TCompactOutputProtocol::new(&mut output))
            .map_err(|error| invalid(error.to_string()))?;
        let len = u32::try_from(len).map_err(|_| invalid("footer exceeds the Parquet limit"))?;
        output.write_all(&len.to_le_bytes())?;
        output.write_all(MAGIC)?;
        output.flush()?;
        Ok(footer.num_rows)
    }

    pub fn close(&mut self) {
        self.output.take();
    }

    fn write(&mut self, data: &[u8]) -> Result<(), ParquetPartError> {
        let output = self
            .output
            .as_mut()
            .ok_or_else(|| invalid("writer is closed"))?;
        let len = i64::try_from(data.len()).map_err(|_| invalid("output size overflow"))?;
        self.position = self
            .position
            .checked_add(len)
            .ok_or_else(|| invalid("output size overflow"))?;
        output.write_all(data)?;
        Ok(())
    }

    fn rebase_column(
        &mut self,
        column: &mut ColumnChunk,
        body: &[u8],
        base: i64,
    ) -> Result<(), ParquetPartError> {
        if column.file_path.is_some()
            || column.crypto_metadata.is_some()
            || column.encrypted_column_metadata.is_some()
        {
            return Err(invalid("expected an unencrypted column in the fragment"));
        }
        // The metadata lives in the footer. The deprecated file_offset is unnecessary.
        column.file_offset = 0;
        let meta = column
            .meta_data
            .as_mut()
            .ok_or_else(|| invalid("missing column metadata"))?;
        meta.data_page_offset = shift(meta.data_page_offset, base)?;
        shift_optional(&mut meta.dictionary_page_offset, base)?;
        shift_optional(&mut meta.index_page_offset, base)?;
        shift_optional(&mut meta.bloom_filter_offset, base)?;
        shift_optional(&mut column.column_index_offset, base)?;

        if let Some(offset) = column.offset_index_offset {
            let start = usize::try_from(offset).map_err(|_| invalid("invalid offset index"))?;
            let len = column
                .offset_index_length
                .and_then(|length| usize::try_from(length).ok())
                .ok_or_else(|| invalid("missing offset index length"))?;
            let raw = body
                .get(start..)
                .and_then(|tail| tail.get(..len))
                .ok_or_else(|| invalid("offset index outside fragment"))?;
            let mut index = OffsetIndex::read_from_in_protocol(&mut reader(raw))
                .map_err(|error| invalid(error.to_string()))?;
            for page in &mut index.page_locations {
                page.offset = shift(page.offset, base)?;
            }
            // Compact Thrift integers can grow when relocated. Append the rewritten index.
            let mut encoded = Vec::new();
            index
                .write_to_out_protocol(&mut TCompactOutputProtocol::new(&mut encoded))
                .map_err(|error| invalid(error.to_string()))?;
            column.offset_index_offset = Some(self.position);
            column.offset_index_length =
                Some(i32::try_from(encoded.len()).map_err(|_| invalid("offset index too large"))?);
            self.write(&encoded)?;
        }
        Ok(())
    }
}

fn reader(bytes: &[u8]) -> TCompactInputProtocol<&[u8]> {
    TCompactInputProtocol::new(bytes, bytes.len().saturating_mul(64))
}

fn read_fragment(fragment: &[u8]) -> Result<(&[u8], FileMetaData), ParquetPartError> {
    if fragment.len() < 12 || !fragment.starts_with(MAGIC) || !fragment.ends_with(MAGIC) {
        return Err(invalid("missing header or footer magic"));
    }
    let footer_end = fragment.len() - 8;
    let length = u32::from_le_bytes(fragment[footer_end..footer_end + 4].try_into().unwrap());
    let footer_start = footer_end
        .checked_sub(length as usize)
        .filter(|start| *start >= 4)
        .ok_or_else(|| invalid("footer outside fragment"))?;
    let footer =
        FileMetaData::read_from_in_protocol(&mut reader(&fragment[footer_start..footer_end]))
            .map_err(|error| invalid(error.to_string()))?;
    if footer.encryption_algorithm.is_some() || footer.footer_signing_key_metadata.is_some() {
        return Err(invalid("expected unencrypted metadata"));
    }
    Ok((&fragment[4..footer_start], footer))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_groups_flush_at_both_limits_and_isolate_oversize_rows() {
        let rows = NonZeroUsize::new(4).unwrap();
        let bytes = NonZeroUsize::new(10).unwrap();
        let mut budget = RowGroupBudget::new(rows, bytes);
        assert_eq!(
            budget.push(NonZeroUsize::new(2).unwrap(), 4),
            RowGroupFlush {
                before: false,
                after: false
            }
        );
        assert_eq!(
            budget.push(NonZeroUsize::new(2).unwrap(), 5),
            RowGroupFlush {
                before: false,
                after: true
            }
        );
        assert_eq!(
            budget.push(NonZeroUsize::new(1).unwrap(), 5),
            RowGroupFlush {
                before: false,
                after: false
            }
        );
        assert_eq!(
            budget.push(NonZeroUsize::new(1).unwrap(), 11),
            RowGroupFlush {
                before: true,
                after: true
            }
        );
        assert_eq!(
            budget.push(NonZeroUsize::new(1).unwrap(), 10),
            RowGroupFlush {
                before: false,
                after: true
            }
        );
    }
    use polars_parquet_format::{KeyValue, RowGroup};

    fn encode_fragment(body: &[u8], footer: &FileMetaData) -> Vec<u8> {
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(body);
        let count = footer
            .write_to_out_protocol(&mut TCompactOutputProtocol::new(&mut bytes))
            .unwrap();
        bytes.extend_from_slice(&u32::try_from(count).unwrap().to_le_bytes());
        bytes.extend_from_slice(MAGIC);
        bytes
    }

    #[test]
    fn decodes_row_groups_and_key_value_metadata_from_footer() {
        let groups = vec![RowGroup::new(vec![], 3, 5, None, Some(4), Some(3), Some(0))];
        let metadata = vec![KeyValue::new("source".into(), Some("fixture".into()))];
        let footer =
            FileMetaData::new(1, vec![], 5, groups, Some(metadata), None, None, None, None);
        let fragment = encode_fragment(b"row", &footer);
        let (body, decoded) = read_fragment(&fragment).unwrap();
        assert_eq!(body, b"row");
        assert_eq!(decoded, footer);
    }

    #[test]
    fn rejects_truncated_footer_and_out_of_bounds_offsets() {
        assert!(read_fragment(b"PAR1").is_err());
        assert!(read_fragment(b"PAR1\xff\xff\xff\xffPAR1").is_err());
        assert!(read_fragment(b"PAR1\x00\x00\x00\x00PAR1").is_err());
        assert!(shift(3, 4).is_err());
        assert!(shift(i64::MAX, 1).is_err());
        assert_eq!(shift(4, 8).unwrap(), 12);
    }

    #[test]
    fn combines_row_groups_and_rebases_offsets_with_original_metadata() {
        let rows = vec![RowGroup::new(vec![], 3, 5, None, Some(4), Some(3), Some(0))];
        let tags = vec![KeyValue::new("source".into(), Some("fixture".into()))];
        let footer = FileMetaData::new(
            1,
            vec![],
            5,
            rows,
            Some(tags.clone()),
            None,
            None,
            None,
            None,
        );
        let fragment = encode_fragment(b"row", &footer);
        let mut result = Vec::new();
        let mut writer = ParquetParts::new(&mut result).unwrap();
        writer.append(&fragment).unwrap();
        writer.append(&fragment).unwrap();
        assert_eq!(writer.finish().unwrap(), 10);
        let (body, merged) = read_fragment(&result).unwrap();
        assert_eq!(body, b"rowrow");
        assert_eq!(merged.num_rows, 10);
        assert_eq!(merged.key_value_metadata, Some(tags));
        assert_eq!(
            merged
                .row_groups
                .iter()
                .map(|row| row.file_offset)
                .collect::<Vec<_>>(),
            [Some(4), Some(7)],
        );
        assert!(merged.row_groups.iter().all(|row| row.ordinal.is_none()));
    }
}
