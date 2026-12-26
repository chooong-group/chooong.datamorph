use std::{
    collections::{BTreeSet, HashMap, HashSet},
    io::{Cursor, Read},
    path::Path,
    sync::LazyLock,
};

use regex::{Captures, Regex};
use sha2::{Digest, Sha256};

use super::{Failure, Message, Segment};

const D96A_SIZE: usize = 1_353_622;
const D96A_SHA256: [u8; 32] = [
    0x1f, 0x94, 0xc7, 0x66, 0x3a, 0x48, 0xbb, 0xc9, 0x9d, 0x48, 0xe9, 0x3b, 0xab, 0x16, 0xed, 0x2e,
    0xe1, 0x27, 0xfd, 0xa7, 0x36, 0x82, 0xe6, 0xf4, 0xc8, 0x03, 0x63, 0x25, 0x6c, 0xbc, 0xdc, 0xd2,
];
const MAX_MATCH_OPERATIONS: usize = 1_000_000;
const MAX_MEMBER_BYTES: u64 = 16 * 1024 * 1024;

static TABLE: LazyLock<Regex> = LazyLock::new(|| re(r"\A\s*Pos\s+Tag\s+Name\s+S\s+R\s*\z"));
static ROW: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r"\A[0-9]{4}\s+[+*#|X-]?\s*(?:([A-Z]{3})|[─-]+\s*Segment group\s+([0-9]+))\s+.*?\s+([MC])\s+([0-9]+)([─┐┘│┴ ]*)\z",
    )
});
static SEGMENT: LazyLock<Regex> =
    LazyLock::new(|| re(r"\A\s*(?:[+*#|X-]+\s+)?([A-Z]{3})\s+[A-Z].*\z"));
static COMPOSITE: LazyLock<Regex> =
    LazyLock::new(|| re(r"\A\s*(?:[+*#|X-]+\s+)?([CS][0-9]{3})\s+[A-Z].*\z"));
static ELEMENT: LazyLock<Regex> =
    LazyLock::new(|| re(r"\A\s*(?:[+*#|X-]+\s+)?([0-9]{4})\s{2,}\S.*\z"));
static REPR: LazyLock<Regex> = LazyLock::new(|| re(r"\A\s*Repr:\s*(an|a|n)(\.\.)?([0-9]+)\s*\z"));
static FIELD: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r"\A[0-9]{3}\s+(?:[+*#|X-]+\s+)?([CS][0-9]{3}|[0-9]{4})\s+.*?\s([MC])(?:\s+(an|a|n)(\.\.)?([0-9]+))?\s*\z",
    )
});
static CODE: LazyLock<Regex> =
    LazyLock::new(|| re(r"\A(?:[+*#|X]+ {1,8}| {2,8})([A-Z0-9][A-Z0-9./-]{0,7})\s+\S.*\z"));
static NUMERIC: LazyLock<Regex> = LazyLock::new(|| re(r"\A-?[0-9]+([.,][0-9]+)?\z"));

fn re(value: &str) -> Regex {
    Regex::new(value).expect("valid pinned D.96A table pattern")
}

#[derive(Clone, Copy)]
enum Kind {
    Alpha,
    Alphanumeric,
    Numeric,
}

#[derive(Clone, Copy)]
struct Representation {
    kind: Kind,
    maximum: usize,
    variable: bool,
}

impl Representation {
    fn parse(value: &Captures<'_>, index: usize) -> Option<Self> {
        let kind = match value.get(index)?.as_str() {
            "a" => Kind::Alpha,
            "an" => Kind::Alphanumeric,
            "n" => Kind::Numeric,
            _ => return None,
        };
        let maximum = value.get(index + 2)?.as_str().parse().ok()?;
        Some(Self {
            kind,
            maximum,
            variable: value.get(index + 1).is_some(),
        })
    }

    fn accepts(self, value: &str, decimal: Option<char>) -> bool {
        let length = match self.kind {
            Kind::Alpha if !value.chars().all(char::is_alphabetic) => return false,
            Kind::Numeric => {
                if !NUMERIC.is_match(value)
                    || decimal
                        .is_some_and(|mark| value.contains(if mark == '.' { ',' } else { '.' }))
                {
                    return false;
                }
                value.bytes().filter(u8::is_ascii_digit).count()
            }
            _ => value.chars().count(),
        };
        length != 0 && length <= self.maximum && (self.variable || length == self.maximum)
    }
}

struct FieldDefinition {
    id: String,
    required: bool,
    representation: Option<Representation>,
}

pub(super) struct Part {
    minimum: usize,
    maximum: usize,
    content: PartContent,
}

enum PartContent {
    Segment { tag: String, section: Option<char> },
    Group(Vec<Part>),
}

impl Part {
    fn visit<'a>(&'a self, visit: &mut impl FnMut(&'a str, Option<char>)) {
        match &self.content {
            PartContent::Segment { tag, section } => visit(tag, *section),
            PartContent::Group(children) => children.iter().for_each(|part| part.visit(visit)),
        }
    }

    fn segment(&self, expected: &str) -> bool {
        matches!(&self.content, PartContent::Segment { tag, section: None } if tag == expected)
            && self.minimum == 1
            && self.maximum == 1
    }
}

fn section_lines(document: &str) -> impl Iterator<Item = Vec<&str>> {
    document
        .split_inclusive('\n')
        .map(str::trim_end)
        .collect::<Vec<_>>()
        .split(|line| line.starts_with("──────────"))
        .map(|block| {
            block
                .iter()
                .copied()
                .filter(|line| !line.trim().is_empty())
                .collect::<Vec<_>>()
        })
        .filter(|block| !block.is_empty())
        .collect::<Vec<_>>()
        .into_iter()
}

type Zip = zip::ZipArchive<Cursor<Vec<u8>>>;

fn member(archive: &mut Zip, name: &str) -> Result<Vec<u8>, Failure> {
    let source = archive.by_name(name).map_err(|_| Failure::Catalog)?;
    if source.size() > MAX_MEMBER_BYTES {
        return Err(Failure::Catalog);
    }
    let mut buffer = Vec::new();
    source
        .take(MAX_MEMBER_BYTES + 1)
        .read_to_end(&mut buffer)
        .map_err(|_| Failure::Catalog)?;
    if buffer.len() as u64 > MAX_MEMBER_BYTES {
        return Err(Failure::Catalog);
    }
    Ok(buffer)
}

fn archive(bytes: Vec<u8>) -> Result<Zip, Failure> {
    Zip::new(Cursor::new(bytes)).map_err(|_| Failure::Catalog)
}

fn document(archive: &mut Zip, nested: &str, name: &str) -> Result<String, Failure> {
    let mut nested_archive = self::archive(member(archive, nested)?)?;
    Ok(cp437(&member(&mut nested_archive, name)?))
}

fn cp437(bytes: &[u8]) -> String {
    const CP437: [char; 128] = [
        '\u{c7}', '\u{fc}', '\u{e9}', '\u{e2}', '\u{e4}', '\u{e0}', '\u{e5}', '\u{e7}', '\u{ea}',
        '\u{eb}', '\u{e8}', '\u{ef}', '\u{ee}', '\u{ec}', '\u{c4}', '\u{c5}', '\u{c9}', '\u{e6}',
        '\u{c6}', '\u{f4}', '\u{f6}', '\u{f2}', '\u{fb}', '\u{f9}', '\u{ff}', '\u{d6}', '\u{dc}',
        '\u{a2}', '\u{a3}', '\u{a5}', '\u{20a7}', '\u{192}', '\u{e1}', '\u{ed}', '\u{f3}',
        '\u{fa}', '\u{f1}', '\u{d1}', '\u{aa}', '\u{ba}', '\u{bf}', '\u{2310}', '\u{ac}', '\u{bd}',
        '\u{bc}', '\u{a1}', '\u{ab}', '\u{bb}', '\u{2591}', '\u{2592}', '\u{2593}', '\u{2502}',
        '\u{2524}', '\u{2561}', '\u{2562}', '\u{2556}', '\u{2555}', '\u{2563}', '\u{2551}',
        '\u{2557}', '\u{255d}', '\u{255c}', '\u{255b}', '\u{2510}', '\u{2514}', '\u{2534}',
        '\u{252c}', '\u{251c}', '\u{2500}', '\u{253c}', '\u{255e}', '\u{255f}', '\u{255a}',
        '\u{2554}', '\u{2569}', '\u{2566}', '\u{2560}', '\u{2550}', '\u{256c}', '\u{2567}',
        '\u{2568}', '\u{2564}', '\u{2565}', '\u{2559}', '\u{2558}', '\u{2552}', '\u{2553}',
        '\u{256b}', '\u{256a}', '\u{2518}', '\u{250c}', '\u{2588}', '\u{2584}', '\u{258c}',
        '\u{2590}', '\u{2580}', '\u{3b1}', '\u{df}', '\u{393}', '\u{3c0}', '\u{3a3}', '\u{3c3}',
        '\u{b5}', '\u{3c4}', '\u{3a6}', '\u{398}', '\u{3a9}', '\u{3b4}', '\u{221e}', '\u{3c6}',
        '\u{3b5}', '\u{2229}', '\u{2261}', '\u{b1}', '\u{2265}', '\u{2264}', '\u{2320}',
        '\u{2321}', '\u{f7}', '\u{2248}', '\u{b0}', '\u{2219}', '\u{b7}', '\u{221a}', '\u{207f}',
        '\u{b2}', '\u{25a0}', '\u{a0}',
    ];
    bytes
        .iter()
        .map(|&byte| {
            if byte < 128 {
                char::from(byte)
            } else {
                CP437[usize::from(byte - 128)]
            }
        })
        .collect()
}

fn parse_representations(document: &str) -> Result<HashMap<String, Representation>, Failure> {
    let mut result = HashMap::new();
    for block in section_lines(document) {
        if let Some(header) = ELEMENT.captures(block[0]) {
            let rule = block
                .iter()
                .find_map(|line| REPR.captures(line))
                .and_then(|rule| Representation::parse(&rule, 1))
                .ok_or(Failure::Catalog)?;
            result.insert(header[1].to_owned(), rule);
        }
    }
    Ok(result)
}

fn parse_fields(
    document: &str,
    pattern: &Regex,
) -> Result<HashMap<String, Vec<FieldDefinition>>, Failure> {
    let mut result = HashMap::new();
    for block in section_lines(document) {
        if let Some(header) = pattern.captures(block[0]) {
            let fields: Vec<_> = block
                .iter()
                .skip(1)
                .filter_map(|line| FIELD.captures(line))
                .map(|field| FieldDefinition {
                    id: field[1].to_owned(),
                    required: &field[2] == "M",
                    representation: Representation::parse(&field, 3),
                })
                .collect();
            if fields.is_empty() || result.insert(header[1].to_owned(), fields).is_some() {
                return Err(Failure::Catalog);
            }
        }
    }
    Ok(result)
}

fn parse_code_lists(document: &str) -> HashMap<String, HashSet<String>> {
    let mut result = HashMap::new();
    for block in section_lines(document) {
        if let Some(header) = ELEMENT.captures(block[0]) {
            let codes: HashSet<_> = block
                .iter()
                .skip(1)
                .filter_map(|line| CODE.captures(line))
                .map(|code| code[1].to_owned())
                .collect();
            if !codes.is_empty() {
                result.insert(header[1].to_owned(), codes);
            }
        }
    }
    result
}

fn parse_parts(document: &str) -> Result<Vec<Part>, Failure> {
    let mut rows = document.lines();
    if !rows.any(|line| TABLE.is_match(line)) {
        return Err(Failure::Catalog);
    }
    let mut stack = vec![(1, 1, Vec::<Part>::new())];
    let mut section = None;
    for line in rows {
        match line.trim() {
            "DETAIL SECTION" => section = Some('D'),
            "SUMMARY SECTION" => section = Some('S'),
            _ => {}
        }
        if line
            .get(..4)
            .is_none_or(|word| !word.bytes().all(|byte| byte.is_ascii_digit()))
        {
            continue;
        }
        let row = ROW.captures(line).ok_or(Failure::Catalog)?;
        let minimum = usize::from(&row[3] == "M");
        let maximum = row[4].parse().map_err(|_| Failure::Catalog)?;
        let tag = row.get(1).map(|tag| tag.as_str());
        if let Some(tag) = tag {
            let section = if tag == "UNS" {
                if (minimum, maximum) != (1, 1) || section.is_none() {
                    return Err(Failure::Catalog);
                }
                section
            } else {
                None
            };
            let part = Part {
                minimum,
                maximum,
                content: PartContent::Segment {
                    tag: tag.to_owned(),
                    section,
                },
            };
            stack.last_mut().ok_or(Failure::Catalog)?.2.push(part);
        } else {
            stack.push((minimum, maximum, Vec::new()));
        }
        for _ in row[5].chars().filter(|char| matches!(char, '┘' | '┴')) {
            if stack.len() <= 1 {
                return Err(Failure::Catalog);
            }
            let (minimum, maximum, children) = stack.pop().ok_or(Failure::Catalog)?;
            if !matches!(
                children.first(),
                Some(Part {
                    minimum: 1,
                    maximum: 1,
                    content: PartContent::Segment { .. }
                })
            ) {
                return Err(Failure::Catalog);
            }
            stack.last_mut().ok_or(Failure::Catalog)?.2.push(Part {
                minimum,
                maximum,
                content: PartContent::Group(children),
            });
        }
        if tag == Some("UNT") {
            break;
        }
    }
    let [(_, _, parts)] = <[_; 1]>::try_from(stack).map_err(|_| Failure::Catalog)?;
    if !parts.first().is_some_and(|part| part.segment("UNH"))
        || !parts.last().is_some_and(|part| part.segment("UNT"))
    {
        return Err(Failure::Catalog);
    }
    Ok(parts)
}

struct Matcher<'a> {
    tags: &'a [&'a str],
    operations: usize,
    groups: HashMap<(*const Part, usize), BTreeSet<usize>>,
}

impl Matcher<'_> {
    fn sequence(&mut self, parts: &[Part], start: usize) -> Result<BTreeSet<usize>, Failure> {
        let mut current = BTreeSet::from([start]);
        for part in parts {
            let mut next = BTreeSet::new();
            for position in current {
                self.repeat(part, position, &mut next)?;
            }
            current = next;
            if current.is_empty() {
                break;
            }
        }
        Ok(current)
    }

    fn repeat(
        &mut self,
        part: &Part,
        start: usize,
        choices: &mut BTreeSet<usize>,
    ) -> Result<(), Failure> {
        if part.minimum == 0 {
            choices.insert(start);
        }
        let mut current = BTreeSet::from([start]);
        for _ in 0..part.maximum {
            let mut next = BTreeSet::new();
            for position in current {
                self.operations += 1;
                if self.operations > MAX_MATCH_OPERATIONS {
                    return Err(Failure::ValidationLimit);
                }
                if position == self.tags.len() {
                    continue;
                }
                match &part.content {
                    PartContent::Segment { tag, .. } => {
                        if self.tags[position] == tag {
                            next.insert(position + 1);
                        }
                    }
                    PartContent::Group(children) => {
                        let key = (std::ptr::from_ref(part), position);
                        if !self.groups.contains_key(&key) {
                            let ends = self.sequence(children, position)?;
                            self.groups.insert(key, ends);
                        }
                        next.extend(self.groups[&key].iter().copied());
                    }
                }
            }
            if next.is_empty() {
                break;
            }
            choices.extend(next.iter().copied());
            current = next;
        }
        Ok(())
    }
}

pub struct EdifactDirectory {
    messages: HashMap<String, Vec<Part>>,
    segments: HashMap<String, Vec<FieldDefinition>>,
    composites: HashMap<String, Vec<FieldDefinition>>,
    representations: HashMap<String, Representation>,
    codes: HashMap<String, HashSet<String>>,
}

impl EdifactDirectory {
    /// Open a local D.96A archive without waiting for a writer on a named pipe.
    pub fn open_d96a(path: &Path) -> Result<Self, crate::native_plugins::NativePluginError> {
        use crate::{config_file::ConfigFileError, native_plugins::NativePluginError};
        let file = crate::config_file::open_regular(path).map_err(|error| {
            let message = match error {
                ConfigFileError::NotRegular => "expected a regular EDIFACT archive file".to_owned(),
                error => error.to_string(),
            };
            NativePluginError::Execution(message)
        })?;
        Self::from_d96a(file)
    }

    /// Load the original, integrity-pinned UN/EDIFACT D.96A archive.
    pub fn from_d96a<R: Read>(source: R) -> Result<Self, crate::native_plugins::NativePluginError> {
        Self::load(source).map_err(|_| {
            crate::native_plugins::NativePluginError::Execution("EDI_DIRECTORY_INVALID".into())
        })
    }

    fn load<R: Read>(source: R) -> Result<Self, Failure> {
        let mut content = Vec::with_capacity(D96A_SIZE);
        source
            .take(D96A_SIZE as u64 + 1)
            .read_to_end(&mut content)
            .map_err(|_| Failure::Catalog)?;
        if content.len() != D96A_SIZE || Sha256::digest(&content).as_slice() != D96A_SHA256 {
            return Err(Failure::Catalog);
        }
        let mut archive = archive(content)?;
        let mut message_files = self::archive(member(&mut archive, "TRMD.ZIP")?)?;
        let mut messages = HashMap::new();
        let names: Vec<_> = message_files
            .file_names()
            .filter_map(|name| {
                name.ok()?
                    .strip_suffix("_D.96A")
                    .filter(|prefix| {
                        prefix.len() == 6 && prefix.bytes().all(|byte| byte.is_ascii_uppercase())
                    })
                    .map(str::to_owned)
            })
            .collect();
        for name in names {
            let text = cp437(&member(&mut message_files, &format!("{name}_D.96A"))?);
            messages.insert(name, parse_parts(&text)?);
        }
        if messages.len() != 125 {
            return Err(Failure::Catalog);
        }
        let segments = parse_fields(&document(&mut archive, "TRSD.ZIP", "TRSD.96A")?, &SEGMENT)?;
        let composites =
            parse_fields(&document(&mut archive, "TRCD.ZIP", "TRCD.96A")?, &COMPOSITE)?;
        let representations =
            parse_representations(&document(&mut archive, "TRED.ZIP", "TRED.96A")?)?;
        let mut codes = parse_code_lists(&document(&mut archive, "UNCL.ZIP", "UNCL-1.96A")?);
        codes.extend(parse_code_lists(&document(
            &mut archive,
            "UNCL.ZIP",
            "UNCL-2.96A",
        )?));
        let result = Self {
            messages,
            segments,
            composites,
            representations,
            codes,
        };
        result.check()?;
        Ok(result)
    }

    fn check(&self) -> Result<(), Failure> {
        let mut good = true;
        for parts in self.messages.values() {
            for part in parts {
                part.visit(&mut |tag, _| {
                    good &= matches!(tag, "UNH" | "UNT" | "UNS") || self.segments.contains_key(tag)
                });
            }
        }
        for field in self
            .segments
            .values()
            .chain(self.composites.values())
            .flatten()
        {
            good &= if field.id.starts_with(['C', 'S']) {
                self.composites.contains_key(&field.id)
            } else {
                self.representations.contains_key(&field.id)
            };
        }
        good.then_some(()).ok_or(Failure::Catalog)
    }

    pub(super) fn validate(
        &self,
        message: &Message<'_>,
        decimal: Option<char>,
    ) -> Result<(), Failure> {
        if message.kind() == "CONTRL" {
            return super::semantics::contrl(message);
        }
        if message.identifier[1..4] != ["D", "96A", "UN"] {
            return Err(Failure::Version);
        }
        let parts = self.messages.get(message.kind()).ok_or(Failure::Message)?;
        let tags: Vec<_> = std::iter::once("UNH")
            .chain(message.body.iter().map(|segment| segment.tag.as_ref()))
            .chain(std::iter::once("UNT"))
            .collect();
        let mut matcher = Matcher {
            tags: &tags,
            operations: 0,
            groups: HashMap::new(),
        };
        if !matcher.sequence(parts, 0)?.contains(&tags.len()) {
            return Err(Failure::Structure);
        }
        for segment in &message.body {
            self.validate_segment(segment, decimal)?;
        }
        let mut sections = Vec::new();
        let mut used_tags = HashSet::new();
        for part in parts {
            part.visit(&mut |tag, section| {
                used_tags.insert(tag);
                if let Some(section) = section {
                    sections.push(section);
                }
            });
        }
        let observed_sections: Vec<_> = message
            .body
            .iter()
            .filter(|segment| segment.tag == "UNS")
            .filter_map(|segment| segment.simple(0).ok())
            .filter_map(|value| value.chars().next())
            .collect();
        if !observed_sections.is_empty() && sections != observed_sections {
            return Err(Failure::Field);
        }
        super::semantics::validate(message, &used_tags)
    }

    fn validate_segment(
        &self,
        segment: &Segment<'_>,
        decimal: Option<char>,
    ) -> Result<(), Failure> {
        if segment.tag == "UNS" {
            return (segment.elements.len() == 1 && matches!(segment.simple(0), Ok("D" | "S")))
                .then_some(())
                .ok_or(Failure::Field);
        }
        let fields = self
            .segments
            .get(segment.tag.as_ref())
            .ok_or(Failure::Catalog)?;
        if segment.elements.len() > fields.len() {
            return Err(Failure::Field);
        }
        for (index, field) in fields.iter().enumerate() {
            let occurrences = segment
                .elements
                .get(index)
                .map(Vec::as_slice)
                .unwrap_or_default();
            if occurrences.len() > 1 {
                return Err(Failure::Field);
            }
            let components = occurrences.first().map(Vec::as_slice).unwrap_or_default();
            let definition = self.composites.get(&field.id);
            let max = definition.map_or(1, Vec::len);
            if components.len() > max {
                return Err(Failure::Field);
            }
            if components.iter().all(|part| part.value.is_empty()) {
                if field.required {
                    return Err(Failure::Field);
                }
                continue;
            }
            if let Some(definition) = definition {
                for (index, component) in definition.iter().enumerate() {
                    self.validate_value(
                        component,
                        components
                            .get(index)
                            .map(|p| p.value.as_ref())
                            .unwrap_or(""),
                        decimal,
                    )?;
                }
                if field.id == "C507" && !super::semantics::valid_date_time(components, decimal) {
                    return Err(Failure::Date);
                }
            } else {
                self.validate_value(field, &components[0].value, decimal)?;
            }
        }
        Ok(())
    }

    fn validate_value(
        &self,
        field: &FieldDefinition,
        value: &str,
        decimal: Option<char>,
    ) -> Result<(), Failure> {
        if value.is_empty() && !field.required {
            return Ok(());
        }
        let rule = field
            .representation
            .or_else(|| self.representations.get(&field.id).copied())
            .ok_or(Failure::Catalog)?;
        if !rule.accepts(value, decimal) {
            return Err(Failure::Field);
        }
        if self
            .codes
            .get(&field.id)
            .is_some_and(|codes| !codes.contains(value))
        {
            return Err(Failure::Code);
        }
        Ok(())
    }

    pub(super) fn field_width(&self, message: &str, tag: &str, element: usize) -> Option<usize> {
        let mut found = false;
        for part in self.messages.get(message)? {
            part.visit(&mut |candidate, _| found |= candidate == tag);
        }
        if !found {
            return None;
        }
        let field = self.segments.get(tag)?.get(element)?;
        Some(self.composites.get(&field.id).map_or(1, Vec::len))
    }
}
