use std::sync::Arc;

use polars_arrow::array::ListArray;
use polars_arrow::bitmap::MutableBitmap;
use polars_arrow::offset::Offsets;
use serde::Deserialize;

use super::*;
use crate::edifact_native::{
    self, EdifactDirectory, EdifactProfile, Failure, FieldRef, WireOutput,
};

const EXTRACT: &str = "industry.edifact.extract";
const TRANSFORM: &str = "industry.edifact.transform";
const MESSAGE: Roles = &[("message", Some(ArrowDataType::Utf8View))];
const LIMIT: usize = 65_536;

const fn max_bytes() -> usize {
    LIMIT
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Extract {
    #[serde(default = "max_bytes")]
    max_message_bytes: usize,
    field: FieldRef,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Replacement {
    field: FieldRef,
    value: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Transform {
    #[serde(default = "max_bytes")]
    max_message_bytes: usize,
    replacements: Vec<Replacement>,
}

struct Directory {
    directory: EdifactDirectory,
    profile: Option<EdifactProfile>,
}

impl Directory {
    fn process<T>(
        &self,
        source: &str,
        limit: usize,
        operation: impl FnOnce(Vec<edifact_native::Interchange<'_>>) -> Result<T, Failure>,
    ) -> Result<T, Failure> {
        if source.len() > limit {
            return Err(Failure::Limit);
        }
        let documents = edifact_native::parse(source)?;
        for document in &documents {
            document.validate(&self.directory, self.profile.as_ref())?;
        }
        operation(documents)
    }

    fn transform(&self, source: &str, params: &Transform) -> Result<String, Failure> {
        self.process(source, params.max_message_bytes, |mut documents| {
            let mut output = WireOutput::new(params.max_message_bytes);
            for document in &mut documents {
                for message in document.messages_mut() {
                    for rule in &params.replacements {
                        rule.field.replace(message, &rule.value);
                    }
                }
                document.encode(&mut output)?;
            }
            let output = output.finish();
            for document in edifact_native::parse(&output)? {
                document.validate(&self.directory, self.profile.as_ref())?;
            }
            Ok(output)
        })
    }
}

struct Masks([(Failure, MutableBooleanArray); 14]);

impl Masks {
    fn new(len: usize) -> Self {
        Self(Failure::ISSUES.map(|code| (code, MutableBooleanArray::with_capacity(len))))
    }

    fn push(&mut self, error: Option<Failure>) -> Result<(), NativePluginError> {
        if error == Some(Failure::Catalog) {
            return Err(execution(Failure::Catalog));
        }
        for (code, mask) in &mut self.0 {
            mask.push_value(error == Some(*code));
        }
        Ok(())
    }

    fn finish(self) -> Vec<NativeIssue> {
        self.0
            .into_iter()
            .map(|(code, mask)| {
                let (code, message) = code.details();
                NativeIssue {
                    mask: mask.into(),
                    code: Cow::Borrowed(code),
                    message: Cow::Borrowed(message),
                    field: None,
                    raw_value_field: None,
                    raw_values: None,
                }
            })
            .collect()
    }
}

pub(super) fn register(
    registry: &mut PluginRegistry<&'static str, Plugin>,
    directory: EdifactDirectory,
    profile: Option<EdifactProfile>,
) -> Result<(), NativePluginError> {
    if registry.get(EXTRACT).is_some() || registry.get(TRANSFORM).is_some() {
        return Err(execution(
            "the EDIFACT directory plugins are already registered",
        ));
    }
    if let Some(profile) = &profile {
        profile.check(&directory).map_err(execution)?;
    }
    let directory = Arc::new(Directory { directory, profile });
    let extraction = Arc::clone(&directory);
    let bind_extract = move |params: Extract| {
        if !params.field.valid() || !(1..=LIMIT).contains(&params.max_message_bytes) {
            return Err(NativePluginError::InvalidParameters);
        }
        let directory = Arc::clone(&extraction);
        Ok(move |inputs: &[Input<'_>]| {
            let source = inputs[0].array::<Utf8ViewArray>()?;
            let mut offsets = Offsets::<i64>::with_capacity(source.len());
            let mut valid = MutableBitmap::with_capacity(source.len());
            let mut values = MutableBinaryViewArray::<str>::new();
            let mut masks = Masks::new(source.len());
            for value in source.iter() {
                let result = value.map(|source| {
                    directory.process(source, params.max_message_bytes, |documents| {
                        let mut count = 0;
                        for document in &documents {
                            for message in document.messages() {
                                for value in params.field.values(message) {
                                    values.push_value(value);
                                    count += 1;
                                }
                            }
                        }
                        Ok(count)
                    })
                });
                masks.push(
                    result
                        .as_ref()
                        .and_then(|result| result.as_ref().err().copied()),
                )?;
                let count = result.and_then(Result::ok);
                valid.push(count.is_some());
                offsets.try_push(count.unwrap_or(0)).map_err(execution)?;
            }
            let dtype = ArrowDataType::LargeList(Box::new(Field::new(
                "item".into(),
                ArrowDataType::Utf8View,
                true,
            )));
            let value = ListArray::<i64>::new(
                dtype,
                offsets.into(),
                Box::new(Utf8ViewArray::from(values)),
                Some(valid.into()),
            );
            Ok(NativeResult {
                value: Box::new(value),
                issues: masks.finish(),
            })
        })
    };
    let bind_transform = move |params: Transform| {
        if !(1..=LIMIT).contains(&params.max_message_bytes)
            || !(1..=32).contains(&params.replacements.len())
            || params
                .replacements
                .iter()
                .any(|rule| !rule.field.valid() || !edifact_native::valid_code(&rule.value))
        {
            return Err(NativePluginError::InvalidParameters);
        }
        let directory = Arc::clone(&directory);
        Ok(move |inputs: &[Input<'_>]| {
            let source = inputs[0].array::<Utf8ViewArray>()?;
            let mut output = MutableBinaryViewArray::<str>::with_capacity(source.len());
            let mut masks = Masks::new(source.len());
            for value in source.iter() {
                let result = value.map(|source| directory.transform(source, &params));
                masks.push(
                    result
                        .as_ref()
                        .and_then(|result| result.as_ref().err().copied()),
                )?;
                output.push(result.and_then(Result::ok));
            }
            Ok(NativeResult {
                value: Box::new(Utf8ViewArray::from(output)),
                issues: masks.finish(),
            })
        })
    };
    super::register(
        registry,
        EXTRACT,
        MESSAGE,
        IssueMode::Declared,
        bind_extract,
    );
    super::register(
        registry,
        TRANSFORM,
        MESSAGE,
        IssueMode::Declared,
        bind_transform,
    );
    Ok(())
}
