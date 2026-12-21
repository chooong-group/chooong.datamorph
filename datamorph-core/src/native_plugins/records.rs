use std::collections::{HashMap, HashSet};

use polars_arrow::array::builder::{ShareStrategy, make_builder};
use polars_arrow::bitmap::utils::SlicesIterator;
use serde::Deserialize;

use super::*;

pub(super) const MARK_ID: &str = "dedup.mark";
pub(super) const REMOVE_ID: &str = "records.deduplicate";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MarkParams {
    columns: Vec<String>,
    output: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoveParams {
    columns: Vec<String>,
    #[serde(default)]
    keep: Keep,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Keep {
    #[default]
    First,
    Last,
}

struct Keys(Vec<(usize, ArrowDataType)>);

impl Keys {
    fn bind(columns: Vec<String>, schema: &[Field]) -> Result<Self, NativePluginError> {
        if columns.is_empty() || columns.iter().any(|name| name.trim().is_empty()) {
            return Err(NativePluginError::InvalidParameters);
        }
        if crate::config::first_duplicate(columns.iter()).is_some() {
            return Err(execution("params.columns contains duplicate names"));
        }
        let mut keys = Vec::with_capacity(columns.len());
        for name in columns {
            let (index, field) = schema
                .iter()
                .enumerate()
                .find(|(_, field)| field.name.as_str() == name)
                .ok_or_else(|| NativePluginError::MissingColumn(name.clone()))?;
            use ArrowDataType::*;
            let physical = match field.dtype() {
                Date32 | Time32(_) => Int32,
                Date64 | Timestamp(_, _) | Time64(_) | Duration(_) => Int64,
                Decimal(_, _) => Int128,
                Null | Boolean | Int8 | Int16 | Int32 | Int64 | Int128 | UInt8 | UInt16
                | UInt32 | UInt64 | UInt128 | Float32 | Float64 | Utf8View | BinaryView | Utf8
                | LargeUtf8 | Binary | LargeBinary => field.dtype().clone(),
                _ => return Err(NativePluginError::UnexpectedDtype(name)),
            };
            keys.push((index, physical));
        }
        Ok(Self(keys))
    }

    fn encode(&self, batch: &StructArray) -> Result<polars_row::RowsEncoded, NativePluginError> {
        fn physical<T: polars_arrow::types::NativeType>(
            column: &dyn Array,
            dtype: ArrowDataType,
        ) -> Result<Box<dyn Array>, NativePluginError> {
            column
                .as_any()
                .downcast_ref::<PrimitiveArray<T>>()
                .map(|column| Box::new(column.clone().to(dtype)) as Box<dyn Array>)
                .ok_or(NativePluginError::ChangedSchema)
        }
        let columns = self
            .0
            .iter()
            .map(|(index, encoding)| {
                let column = batch.values()[*index].as_ref();
                if column.dtype() == encoding {
                    return Ok(column.to_boxed());
                }
                match encoding {
                    ArrowDataType::Int32 => physical::<i32>(column, ArrowDataType::Int32),
                    ArrowDataType::Int64 => physical::<i64>(column, ArrowDataType::Int64),
                    ArrowDataType::Int128 => physical::<i128>(column, ArrowDataType::Int128),
                    _ => Err(NativePluginError::ChangedSchema),
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(polars_row::convert_columns_no_order(
            batch.len(),
            &columns,
            &vec![None; columns.len()],
        ))
    }
}

fn select<'a>(
    batch: &StructArray,
    mut keep: impl FnMut(&'a [u8], usize) -> bool,
    rows: &'a polars_row::RowsEncoded,
) -> NativeResult {
    let mask = rows
        .iter()
        .enumerate()
        .map(|(index, row)| keep(row, index))
        .collect();
    let slices = SlicesIterator::new(&mask);
    let mut output = make_builder(batch.dtype());
    output.reserve(slices.slots());
    for (offset, len) in slices {
        output.subslice_extend(batch, offset, len, ShareStrategy::Always);
    }
    NativeResult {
        value: output.freeze_reset(),
        issues: vec![],
    }
}

pub(super) fn register(registry: &mut PluginRegistry<&'static str, Plugin>) {
    register_batch(
        registry,
        MARK_ID,
        PluginKind::Pipeline,
        super::RowContract::PreserveTable,
        |params: MarkParams, schema| {
            if params.output.trim().is_empty() {
                return Err(NativePluginError::InvalidParameters);
            }
            let keys = Keys::bind(params.columns, schema)?;
            let position = schema
                .iter()
                .position(|field| field.name.as_str() == params.output);
            let mut fields = schema.to_vec();
            let marker = Field::new(params.output.as_str().into(), ArrowDataType::Boolean, true);
            if let Some(position) = position {
                fields[position] = marker;
            } else {
                fields.push(marker);
            }
            let dtype = ArrowDataType::Struct(fields);
            Ok(move |batch: &StructArray| {
                let rows = keys.encode(batch)?;
                let mut seen = HashSet::new();
                let mut repeated = HashSet::new();
                for row in rows.iter() {
                    if !seen.insert(row) {
                        repeated.insert(row);
                    }
                }
                let mask = rows.iter().map(|row| repeated.contains(row)).collect();
                let marker = Box::new(BooleanArray::new(ArrowDataType::Boolean, mask, None));
                let mut values = batch.values().to_vec();
                if let Some(position) = position {
                    values[position] = marker;
                } else {
                    values.push(marker);
                }
                Ok(plain_value(StructArray::new(
                    dtype.clone(),
                    batch.len(),
                    values,
                    None,
                )))
            })
        },
    );
    register_batch(
        registry,
        REMOVE_ID,
        PluginKind::Pipeline,
        super::RowContract::FilterTable,
        |params: RemoveParams, schema| {
            let keys = Keys::bind(params.columns, schema)?;
            Ok(move |batch: &StructArray| {
                let rows = keys.encode(batch)?;
                let output = match params.keep {
                    Keep::First => {
                        let mut keys = HashSet::new();
                        select(batch, |row, _| keys.insert(row), &rows)
                    }
                    Keep::Last => {
                        let mut last = HashMap::new();
                        for (index, row) in rows.iter().enumerate() {
                            last.insert(row, index);
                        }
                        select(batch, |row, index| last.get(row) == Some(&index), &rows)
                    }
                };
                Ok(output)
            })
        },
    );
}
