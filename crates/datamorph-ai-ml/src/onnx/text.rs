use std::num::NonZeroUsize;

use ort::session::{Session, SessionInputValue};
use ort::value::{TensorElementType, TensorRef};
use tokenizers::Tokenizer;

use crate::{Embedding, EmbeddingProvider, MlError, ModelKey, ModelSpec};

use super::{Execution, InferenceLimits, OnnxRuntime, check_tensor, elements};

const INPUT_IDS: &str = "input_ids";
const MASK: &str = "attention_mask";
const TYPE_IDS: &str = "token_type_ids";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Pooling {
    /// The graph already returns one embedding per input.
    Model,
    /// Average token embeddings over attended positions.
    Mean,
}

pub struct EmbeddingSettings {
    pub sequence_length: NonZeroUsize,
    pub dimension: NonZeroUsize,
    pub max_text_bytes: NonZeroUsize,
    pub max_tokenizer_bytes: NonZeroUsize,
    pub pad_token_id: u32,
    pub output: String,
    pub pooling: Pooling,
}

/// Local text embedding with a verified Hugging Face tokenizer and an ONNX graph.
pub struct OnnxEmbedding {
    tokenizer: Tokenizer,
    session: Session,
    limits: InferenceLimits,
    model: ModelKey,
    settings: EmbeddingSettings,
    uses_mask: bool,
    uses_type_ids: bool,
}

impl OnnxEmbedding {
    pub fn load(
        runtime: &OnnxRuntime,
        spec: &ModelSpec,
        execution: Execution,
        limits: InferenceLimits,
        settings: EmbeddingSettings,
    ) -> Result<Self, MlError> {
        let sequence = settings.sequence_length.get();
        let width = settings.dimension.get();
        elements(limits, limits.max_batch.get(), sequence)?;
        let pooled_width = if settings.pooling == Pooling::Mean {
            width.checked_mul(sequence).ok_or(MlError::LimitExceeded)?
        } else {
            width
        };
        elements(limits, limits.max_batch.get(), pooled_width)?;
        let bytes = spec
            .tokenizer
            .as_ref()
            .ok_or(MlError::InvalidConfiguration)?
            .read_verified(settings.max_tokenizer_bytes)?;
        let mut tokenizer = Tokenizer::from_bytes(bytes).map_err(|_| MlError::InvalidModel)?;
        if tokenizer.id_to_token(settings.pad_token_id).is_none() {
            return Err(MlError::InvalidConfiguration);
        }
        tokenizer
            .with_truncation(None)
            .map_err(|_| MlError::InvalidModel)?;
        tokenizer.with_padding(None);
        let session = runtime.session(spec, execution, limits)?;
        let mut uses_mask = false;
        let mut uses_type_ids = false;
        let mut uses_input_ids = false;
        for input in session.inputs() {
            check_tensor(input, TensorElementType::Int64, &[None, Some(sequence)])?;
            match input.name() {
                INPUT_IDS => uses_input_ids = true,
                MASK => uses_mask = true,
                TYPE_IDS => uses_type_ids = true,
                _ => return Err(MlError::InvalidModel),
            }
        }
        if !uses_input_ids {
            return Err(MlError::InvalidModel);
        }
        let output = session
            .outputs()
            .iter()
            .find(|tensor| tensor.name() == settings.output)
            .ok_or(MlError::InvalidModel)?;
        let model_shape = [None, Some(width)];
        let mean_shape = [None, Some(sequence), Some(width)];
        let dimensions: &[Option<usize>] = match settings.pooling {
            Pooling::Model => &model_shape,
            Pooling::Mean => &mean_shape,
        };
        check_tensor(output, TensorElementType::Float32, dimensions)?;
        Ok(Self {
            tokenizer,
            session,
            limits,
            model: spec.key.clone(),
            settings,
            uses_mask,
            uses_type_ids,
        })
    }

    pub fn model(&self) -> &ModelKey {
        &self.model
    }
}

impl EmbeddingProvider for OnnxEmbedding {
    fn dimension(&self) -> NonZeroUsize {
        self.settings.dimension
    }

    fn embed(&mut self, inputs: &[&str]) -> Result<Vec<Embedding>, MlError> {
        if inputs.is_empty() {
            return Ok(Vec::new());
        }
        let rows = inputs.len();
        let sequence = self.settings.sequence_length.get();
        let size = elements(self.limits, rows, sequence)?;
        let shape = [rows, sequence];
        for input in self.session.inputs() {
            check_tensor(
                input,
                TensorElementType::Int64,
                &[Some(rows), Some(sequence)],
            )
            .map_err(|_| MlError::InvalidInput)?;
        }
        let mut ids = Vec::with_capacity(size);
        let mut mask = Vec::with_capacity(size);
        let mut type_ids = Vec::new();
        if self.uses_type_ids {
            type_ids.reserve(size);
        }
        for input in inputs {
            if input.len() > self.settings.max_text_bytes.get() {
                return Err(MlError::LimitExceeded);
            }
            let tokens = self
                .tokenizer
                .encode(*input, true)
                .map_err(|_| MlError::InvalidInput)?;
            let length = tokens.len();
            if length > sequence {
                return Err(MlError::LimitExceeded);
            }
            if length == 0
                || (!self.uses_mask
                    && (length != sequence || tokens.get_attention_mask().contains(&0)))
            {
                return Err(MlError::InvalidInput);
            }
            let end = ids.len() + sequence;
            ids.extend(tokens.get_ids().iter().map(|&id| i64::from(id)));
            ids.resize(end, i64::from(self.settings.pad_token_id));
            mask.extend(
                tokens
                    .get_attention_mask()
                    .iter()
                    .map(|&item| i64::from(item)),
            );
            mask.resize(end, 0);
            if self.uses_type_ids {
                type_ids.extend(tokens.get_type_ids().iter().map(|&item| i64::from(item)));
                type_ids.resize(end, 0);
            }
        }
        let tensor =
            |values| TensorRef::from_array_view((shape, values)).map_err(|_| MlError::InvalidInput);
        let mut feeds: Vec<(&str, SessionInputValue<'_>)> =
            vec![(INPUT_IDS, tensor(ids.as_slice())?.into())];
        if self.uses_mask {
            feeds.push((MASK, tensor(mask.as_slice())?.into()));
        }
        if self.uses_type_ids {
            feeds.push((TYPE_IDS, tensor(type_ids.as_slice())?.into()));
        }
        let outputs = self.session.run(feeds).map_err(|_| MlError::InvalidInput)?;
        let (actual, values) = outputs
            .get(&self.settings.output)
            .ok_or(MlError::InvalidOutput)?
            .try_extract_tensor::<f32>()
            .map_err(|_| MlError::InvalidOutput)?;
        let width = self.settings.dimension.get();
        let embedding = |row: Vec<f32>| {
            Embedding::for_model(row, self.model.clone()).map_err(|_| MlError::InvalidOutput)
        };
        match self.settings.pooling {
            Pooling::Model
                if **actual == [rows as i64, width as i64] && values.len() == rows * width =>
            {
                values
                    .chunks_exact(width)
                    .map(|row| embedding(row.to_vec()))
                    .collect()
            }
            Pooling::Mean
                if **actual == [rows as i64, sequence as i64, width as i64]
                    && values.len() == rows * sequence * width =>
            {
                values
                    .chunks_exact(sequence * width)
                    .zip(mask.chunks_exact(sequence))
                    .map(|(row, mask)| embedding(average(row, mask, width)?))
                    .collect()
            }
            _ => Err(MlError::InvalidOutput),
        }
    }
}

fn average(row: &[f32], mask: &[i64], width: usize) -> Result<Vec<f32>, MlError> {
    let mut total = vec![0.0_f64; width];
    let mut count = 0;
    for (token, &attended) in row.chunks_exact(width).zip(mask) {
        if attended == 0 {
            continue;
        }
        count += 1;
        for (sum, &value) in total.iter_mut().zip(token) {
            *sum += f64::from(value);
        }
    }
    if count == 0 {
        return Err(MlError::InvalidInput);
    }
    Ok(total
        .into_iter()
        .map(|sum| (sum / f64::from(count)) as f32)
        .collect())
}
