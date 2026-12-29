//! Exact supplier/SKU lookup against a bound catalog.

use std::{collections::HashMap, fmt};

use serde::Deserialize;

pub const SKU_LOOKUP_ID: &str = "commerce.sku.lookup";
pub const SKU_UNKNOWN: (&str, &str) = (
    "SKU_UNKNOWN",
    "Supplier and SKU are absent from the configured catalog",
);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry {
    supplier: String,
    sku: String,
    product: String,
}

pub(crate) struct Catalog(HashMap<String, HashMap<String, String>>);

#[derive(Debug)]
pub(crate) enum CatalogError {
    InvalidVersion,
    InvalidEntryCount,
    InvalidValue,
    DuplicateKey,
}

impl fmt::Display for CatalogError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidVersion => "expected a non-blank catalog version of at most 128 characters",
            Self::InvalidEntryCount => "expected between 1 and 10000 catalog entries",
            Self::InvalidValue => "expected nonempty supplier, SKU and product values of at most 1024 characters without NUL",
            Self::DuplicateKey => "the supplier catalog contains duplicate keys",
        })
    }
}

impl Catalog {
    pub(crate) fn new(version: &str, entries: Vec<Entry>) -> Result<Self, CatalogError> {
        if version.trim().is_empty() || version.chars().take(129).count() > 128 {
            return Err(CatalogError::InvalidVersion);
        }
        if !(1..=10_000).contains(&entries.len()) {
            return Err(CatalogError::InvalidEntryCount);
        }
        let mut suppliers: HashMap<String, HashMap<String, String>> = HashMap::new();
        for entry in entries {
            if [&entry.supplier, &entry.sku, &entry.product]
                .into_iter()
                .any(|value| {
                    value.is_empty()
                        || value.contains('\0')
                        || value.chars().take(1025).count() > 1024
                })
            {
                return Err(CatalogError::InvalidValue);
            }
            if suppliers
                .entry(entry.supplier)
                .or_default()
                .insert(entry.sku, entry.product)
                .is_some()
            {
                return Err(CatalogError::DuplicateKey);
            }
        }
        Ok(Self(suppliers))
    }

    pub(crate) fn product(&self, supplier: &str, sku: &str) -> Option<&str> {
        self.0.get(supplier)?.get(sku).map(String::as_str)
    }
}
