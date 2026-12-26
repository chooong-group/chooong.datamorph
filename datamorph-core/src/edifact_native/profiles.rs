use std::collections::{HashMap, HashSet};

use num_bigint::BigInt;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::{EdifactDirectory, Failure, Message, Segment};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FieldRef {
    segment: String,
    #[serde(default = "one")]
    element: usize,
    #[serde(default = "one")]
    component: usize,
    equals: Option<String>,
    qualifier: Option<String>,
    #[serde(default = "one")]
    qualifier_component: usize,
}

const fn one() -> usize {
    1
}

pub(crate) fn code(value: &str) -> bool {
    (1..=512).contains(&value.chars().take(513).count())
}

impl FieldRef {
    pub(crate) fn valid(&self) -> bool {
        self.segment.len() == 3
            && self.segment.bytes().all(|byte| byte.is_ascii_uppercase())
            && [self.element, self.component, self.qualifier_component]
                .into_iter()
                .all(|index| (1..=99).contains(&index))
            && self.equals.as_deref().is_none_or(code)
            && self.qualifier.as_deref().is_none_or(code)
    }

    fn accepts(&self, components: &[super::Component<'_>]) -> bool {
        let value = components
            .get(self.component - 1)
            .map(|part| part.value.as_ref());
        value.is_some_and(|value| {
            !value.is_empty()
                && self
                    .equals
                    .as_deref()
                    .is_none_or(|expected| expected == value)
        }) && self.qualifier.as_deref().is_none_or(|expected| {
            components
                .get(self.qualifier_component - 1)
                .is_some_and(|part| part.value == expected)
        })
    }

    pub(crate) fn values<'a, 'input: 'a>(
        &'a self,
        message: &'a Message<'input>,
    ) -> impl Iterator<Item = &'a str> {
        message
            .body
            .iter()
            .filter(|segment| segment.tag == self.segment)
            .filter_map(|segment| segment.elements.get(self.element - 1))
            .flatten()
            .filter(|components| self.accepts(components))
            .map(|components| components[self.component - 1].value.as_ref())
    }

    pub(crate) fn replace(&self, message: &mut Message<'_>, value: &str) {
        for segment in &mut message.body {
            if segment.tag != self.segment {
                continue;
            }
            if let Some(element) = segment.elements.get_mut(self.element - 1) {
                for components in element {
                    if self.accepts(components) && components[self.component - 1].value != value {
                        components[self.component - 1].value =
                            std::borrow::Cow::Owned(value.to_owned());
                    }
                }
            }
        }
    }

    fn check(&self, directory: &EdifactDirectory, message: &str) -> bool {
        self.valid()
            && directory
                .field_width(message, &self.segment, self.element - 1)
                .is_some_and(|width| width >= self.component.max(self.qualifier_component))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListRef {
    id: String,
    version: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CodeList {
    id: String,
    version: String,
    codes: HashSet<String>,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Rule {
    Occurrences {
        field: FieldRef,
        minimum: usize,
        maximum: Option<usize>,
    },
    Unique {
        field: FieldRef,
    },
    Codes {
        field: FieldRef,
        code_list: ListRef,
    },
    RequiredWith {
        field: FieldRef,
        when: FieldRef,
    },
    Count {
        field: FieldRef,
        items: FieldRef,
    },
    Sum {
        field: FieldRef,
        items: FieldRef,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    id: String,
    version: String,
    directory: String,
    message: String,
    association: Option<String>,
    sender: Option<String>,
    receiver: Option<String>,
    source: String,
    rules: Vec<Rule>,
}

pub struct EdifactProfile {
    spec: Spec,
    lists: HashMap<(String, String), HashSet<String>>,
}

/// One host-provisioned code list and the SHA-256 digest from its configuration.
pub struct CodeListAsset<'a> {
    pub document: &'a [u8],
    pub sha256: &'a [u8; 32],
}

impl EdifactProfile {
    /// Bind declarative profile JSON and verify all configured code-list digests.
    /// The directory and field references are checked at registration.
    pub fn from_json(
        profile: &[u8],
        code_lists: &[CodeListAsset<'_>],
    ) -> Result<Self, crate::native_plugins::NativePluginError> {
        Self::compile(profile, code_lists)
            .map_err(|error| crate::native_plugins::NativePluginError::Execution(error.to_string()))
    }

    fn compile(profile: &[u8], code_lists: &[CodeListAsset<'_>]) -> Result<Self, Failure> {
        const SIZE_LIMIT: usize = 8 * 1024 * 1024;
        fn valid_asset(value: &str) -> bool {
            let value = value.strip_suffix('\n').unwrap_or(value);
            let mut chars = value.bytes();
            value.len() <= 64
                && chars
                    .next()
                    .is_some_and(|byte| byte.is_ascii_alphanumeric())
                && chars
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-'))
        }
        if profile.len() > SIZE_LIMIT {
            return Err(Failure::Profile);
        }
        let spec: Spec = serde_json::from_slice(profile).map_err(|_| Failure::Profile)?;
        if ![&spec.id, &spec.version, &spec.directory]
            .into_iter()
            .all(|value| valid_asset(value))
            || spec
                .association
                .as_deref()
                .is_some_and(|value| !valid_asset(value))
            || [spec.sender.as_deref(), spec.receiver.as_deref()]
                .into_iter()
                .flatten()
                .any(|value| !code(value))
            || !(1..=6).contains(&spec.message.len())
            || !spec.message.bytes().all(|byte| byte.is_ascii_uppercase())
            || !(1..=2048).contains(&spec.source.chars().take(2049).count())
            || !(1..=128).contains(&spec.rules.len())
        {
            return Err(Failure::Profile);
        }
        let mut lists = HashMap::new();
        for asset in code_lists {
            if asset.document.len() > SIZE_LIMIT
                || Sha256::digest(asset.document).as_slice() != asset.sha256
            {
                return Err(Failure::Profile);
            }
            let list: CodeList =
                serde_json::from_slice(asset.document).map_err(|_| Failure::Profile)?;
            if !valid_asset(&list.id)
                || !valid_asset(&list.version)
                || !(1..=100_000).contains(&list.codes.len())
                || list.codes.iter().any(|value| !code(value))
                || lists.insert((list.id, list.version), list.codes).is_some()
            {
                return Err(Failure::Profile);
            }
        }
        for rule in &spec.rules {
            match rule {
                Rule::Occurrences {
                    minimum, maximum, ..
                } if maximum.is_some_and(|limit| limit < *minimum) => return Err(Failure::Profile),
                Rule::Codes { code_list, .. }
                    if !lists.contains_key(&(code_list.id.clone(), code_list.version.clone())) =>
                {
                    return Err(Failure::Profile);
                }
                _ => {}
            }
        }
        Ok(Self { spec, lists })
    }

    pub(crate) fn check(&self, directory: &EdifactDirectory) -> Result<(), Failure> {
        if self.spec.directory != "96A" {
            return Err(Failure::Profile);
        }
        for rule in &self.spec.rules {
            let fields: [Option<&FieldRef>; 2] = match rule {
                Rule::Occurrences { field, .. }
                | Rule::Unique { field }
                | Rule::Codes { field, .. } => [Some(field), None],
                Rule::RequiredWith { field, when } => [Some(field), Some(when)],
                Rule::Count { field, items } | Rule::Sum { field, items } => {
                    [Some(field), Some(items)]
                }
            };
            if !fields
                .into_iter()
                .flatten()
                .all(|field| field.check(directory, &self.spec.message))
            {
                return Err(Failure::Profile);
            }
        }
        Ok(())
    }

    pub(super) fn check_parties(&self, header: &Segment<'_>) -> Result<(), Failure> {
        for (index, expected) in [(1, &self.spec.sender), (2, &self.spec.receiver)] {
            if let Some(expected) = expected
                && header.composite(index)?[0].value != expected.as_str()
            {
                return Err(Failure::Profile);
            }
        }
        Ok(())
    }

    pub(super) fn validate(&self, message: &Message<'_>) -> Result<(), Failure> {
        if self.spec.message != message.kind()
            || self
                .spec
                .association
                .as_ref()
                .is_some_and(|association| message.identifier.get(4) != Some(association))
        {
            return Err(Failure::Profile);
        }
        for rule in &self.spec.rules {
            let accepted = match rule {
                Rule::Occurrences {
                    field,
                    minimum,
                    maximum,
                } => {
                    let count = field.values(message).count();
                    count >= *minimum && maximum.is_none_or(|maximum| count <= maximum)
                }
                Rule::Unique { field } => {
                    let mut unique = HashSet::new();
                    field.values(message).all(|value| unique.insert(value))
                }
                Rule::Codes { field, code_list } => {
                    let codes = &self.lists[&(code_list.id.clone(), code_list.version.clone())];
                    if !field.values(message).all(|value| codes.contains(value)) {
                        return Err(Failure::Code);
                    }
                    true
                }
                Rule::RequiredWith { field, when } => {
                    field.values(message).next().is_some() || when.values(message).next().is_none()
                }
                Rule::Count { field, items } => check_total(field, items, message, false),
                Rule::Sum { field, items } => check_total(field, items, message, true),
            };
            if !accepted {
                return Err(Failure::Rule);
            }
        }
        Ok(())
    }
}

pub(super) fn decimal(value: &str) -> Option<(BigInt, u32)> {
    let (neg, raw) = value
        .strip_prefix('-')
        .map_or((false, value), |value| (true, value));
    let (whole, fraction) = match raw.split_once(['.', ',']) {
        Some((_, "")) => return None,
        Some(parts) => parts,
        None => (raw, ""),
    };
    if whole.is_empty()
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let fraction = fraction.trim_end_matches('0');
    let digits: Vec<_> = whole.bytes().chain(fraction.bytes()).collect();
    let value = BigInt::parse_bytes(&digits, 10)?;
    Some((
        if neg { -value } else { value },
        u32::try_from(fraction.len()).ok()?,
    ))
}

fn check_total(field: &FieldRef, items: &FieldRef, message: &Message<'_>, sum: bool) -> bool {
    let mut actual = field.values(message).peekable();
    if actual.peek().is_none() {
        return true;
    }
    let expected = if sum {
        let mut total = BigInt::from(0);
        let mut scale = 0;
        for item in items.values(message) {
            let Some((number, places)) = decimal(item) else {
                return false;
            };
            let common = scale.max(places);
            total = total * BigInt::from(10).pow(common - scale)
                + number * BigInt::from(10).pow(common - places);
            scale = common;
        }
        (total, scale)
    } else {
        (BigInt::from(items.values(message).count()), 0)
    };
    actual.all(|value| {
        decimal(value).is_some_and(|(number, scale)| {
            let common = scale.max(expected.1);
            number * BigInt::from(10).pow(common - scale)
                == &expected.0 * BigInt::from(10).pow(common - expected.1)
        })
    })
}
