use std::collections::{BTreeMap, btree_map::Entry};
use std::num::NonZeroUsize;

use crate::{MlError, ModelKey};

/// A finite, nonzero vector. Cosine comparison accumulates in f64.
#[derive(Clone)]
pub struct Embedding {
    values: Vec<f32>,
    norm: f64,
    model: Option<ModelKey>,
}

impl Embedding {
    pub fn new(values: Vec<f32>) -> Result<Self, MlError> {
        Self::with_model(values, None)
    }

    pub fn for_model(values: Vec<f32>, model: ModelKey) -> Result<Self, MlError> {
        Self::with_model(values, Some(model))
    }

    fn with_model(values: Vec<f32>, model: Option<ModelKey>) -> Result<Self, MlError> {
        if values.iter().any(|value| !value.is_finite()) {
            return Err(MlError::InvalidInput);
        }
        let norm = values
            .iter()
            .map(|&value| f64::from(value).powi(2))
            .sum::<f64>()
            .sqrt();
        if norm == 0.0 {
            return Err(MlError::InvalidInput);
        }
        Ok(Self {
            values,
            norm,
            model,
        })
    }

    pub fn values(&self) -> &[f32] {
        &self.values
    }

    pub fn cosine(&self, other: &Self) -> Result<f64, MlError> {
        if self.values.len() != other.values.len() || self.model != other.model {
            return Err(MlError::InvalidInput);
        }
        Ok(self.score(other))
    }

    fn score(&self, other: &Self) -> f64 {
        let dot = self
            .values
            .iter()
            .zip(&other.values)
            .map(|(&left, &right)| f64::from(left) * f64::from(right))
            .sum::<f64>();
        (dot / (self.norm * other.norm)).clamp(-1.0, 1.0)
    }
}

/// Text embedding port. Implementations keep input order and report a fixed output dimension.
pub trait EmbeddingProvider {
    fn dimension(&self) -> NonZeroUsize;
    fn embed(&mut self, inputs: &[&str]) -> Result<Vec<Embedding>, MlError>;
}

pub struct Neighbor<'a> {
    pub id: &'a str,
    pub score: f64,
}

/// Exact cosine search over bounded, in-memory vectors of the same model version.
pub struct VectorIndex {
    dimension: NonZeroUsize,
    maximum: NonZeroUsize,
    model: Option<ModelKey>,
    vectors: BTreeMap<String, Embedding>,
}

impl VectorIndex {
    pub fn new(dimension: NonZeroUsize, maximum: NonZeroUsize) -> Self {
        Self {
            dimension,
            maximum,
            model: None,
            vectors: BTreeMap::new(),
        }
    }

    pub fn for_model(dimension: NonZeroUsize, maximum: NonZeroUsize, model: ModelKey) -> Self {
        let mut index = Self::new(dimension, maximum);
        index.model = Some(model);
        index
    }

    pub fn insert(&mut self, id: String, vector: Embedding) -> Result<(), MlError> {
        if id.trim().is_empty()
            || vector.values.len() != self.dimension.get()
            || vector.model != self.model
        {
            return Err(MlError::InvalidInput);
        }
        let full = self.vectors.len() >= self.maximum.get();
        match self.vectors.entry(id) {
            Entry::Occupied(_) => Err(MlError::DuplicateItem),
            Entry::Vacant(_) if full => Err(MlError::LimitExceeded),
            Entry::Vacant(slot) => {
                slot.insert(vector);
                Ok(())
            }
        }
    }

    pub fn search(
        &self,
        query: &Embedding,
        count: NonZeroUsize,
    ) -> Result<Vec<Neighbor<'_>>, MlError> {
        if query.values.len() != self.dimension.get() || query.model != self.model {
            return Err(MlError::InvalidInput);
        }
        // ponytail: exact scan kept for bounded reference data. Add a separate approximate
        // index when measured workloads exceed the local memory/latency budget.
        let mut neighbors: Vec<_> = self
            .vectors
            .iter()
            .map(|(id, vector)| Neighbor {
                id,
                score: query.score(vector),
            })
            .collect();
        let rank = |left: &Neighbor<'_>, right: &Neighbor<'_>| {
            right
                .score
                .total_cmp(&left.score)
                .then_with(|| left.id.cmp(right.id))
        };
        if count.get() < neighbors.len() {
            neighbors.select_nth_unstable_by(count.get(), rank);
            neighbors.truncate(count.get());
        }
        neighbors.sort_unstable_by(rank);
        Ok(neighbors)
    }
}
