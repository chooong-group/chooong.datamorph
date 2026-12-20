//! Native parsing and validation of bounded, decoded EDIFACT interchanges.

mod directory;
mod profiles;
mod semantics;

use std::{borrow::Cow, collections::HashSet, fmt, str::CharIndices};

pub use directory::EdifactDirectory;
pub use profiles::{CodeListAsset, EdifactProfile};

const MAX_SEGMENT_CHARS: usize = 65_536;
const SERVICE_TAGS: &[&str] = &["UNA", "UNB", "UNZ", "UNG", "UNE", "UNH", "UNT"];
const UNOA: &str = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 .-,()/=+:'?!\"%&*;<>";
const CHARSETS: [&str; 10] = [
    "\u{a0}¡¢£¤¥¦§¨©ª«¬\u{ad}®¯°±²³´µ¶·¸¹º»¼½¾¿ÀÁÂÃÄÅÆÇÈÉÊËÌÍÎÏÐÑÒÓÔÕÖ×ØÙÚÛÜÝÞßàáâãäåæçèéêëìíîïðñòóôõö÷øùúûüýþÿ",
    "\u{a0}Ą˘Ł¤ĽŚ§¨ŠŞŤŹ\u{ad}ŽŻ°ą˛ł´ľśˇ¸šşťź˝žżŔÁÂĂÄĹĆÇČÉĘËĚÍÎĎĐŃŇÓÔŐÖ×ŘŮÚŰÜÝŢßŕáâăäĺćçčéęëěíîďđńňóôőö÷řůúűüýţ˙",
    "\u{a0}ЁЂЃЄЅІЇЈЉЊЋЌ\u{ad}ЎЏАБВГДЕЖЗИЙКЛМНОПРСТУФХЦЧШЩЪЫЬЭЮЯабвгдежзийклмнопрстуфхцчшщъыьэюя№ёђѓєѕіїјљњћќ§ўџ",
    "\u{a0}‘’£€₯¦§¨©ͺ«¬\u{ad}―°±²³΄΅Ά·ΈΉΊ»Ό½ΎΏΐΑΒΓΔΕΖΗΘΙΚΛΜΝΞΟΠΡΣΤΥΦΧΨΩΪΫάέήίΰαβγδεζηθικλμνξοπρςστυφχψωϊϋόύώ",
    "\u{a0}Ħ˘£¤Ĥ§¨İŞĞĴ\u{ad}Ż°ħ²³´µĥ·¸ışğĵ½żÀÁÂÄĊĈÇÈÉÊËÌÍÎÏÑÒÓÔĠÖ×ĜÙÚÛÜŬŜßàáâäċĉçèéêëìíîïñòóôġö÷ĝùúûüŭŝ˙",
    "\u{a0}ĄĸŖ¤ĨĻ§¨ŠĒĢŦ\u{ad}Ž¯°ą˛ŗ´ĩļˇ¸šēģŧŊžŋĀÁÂÃÄÅÆĮČÉĘËĖÍÎĪĐŅŌĶÔÕÖ×ØŲÚÛÜŨŪßāáâãäåæįčéęëėíîīđņōķôõö÷øųúûüũū˙",
    "\u{a0}¤،\u{ad}؛؟ءآأؤإئابةتثجحخدذرزسشصضطظعغـفقكلمنهوىيًٌٍَُِّْ",
    "\u{a0}¢£¤¥¦§¨©×«¬\u{ad}®¯°±²³´µ¶·¸¹÷»¼½¾‗אבגדהוזחטיךכלםמןנסעףפץצקרשת\u{200e}\u{200f}",
    "\u{a0}¡¢£¤¥¦§¨©ª«¬\u{ad}®¯°±²³´µ¶·¸¹º»¼½¾¿ÀÁÂÃÄÅÆÇÈÉÊËÌÍÎÏĞÑÒÓÔÕÖ×ØÙÚÛÜİŞßàáâãäåæçèéêëìíîïğñòóôõö÷øùúûüışÿ",
    "\u{a0}¡¢£€¥Š§š©ª«¬\u{ad}®¯°±²³Žµ¶·ž¹º»ŒœŸ¿ÀÁÂÃÄÅÆÇÈÉÊËÌÍÎÏÐÑÒÓÔÕÖ×ØÙÚÛÜÝÞßàáâãäåæçèéêëìíîïðñòóôõö÷øùúûüýþÿ",
];

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Failure {
    Syntax,
    Unsupported,
    Limit,
    Catalog,
    Version,
    Message,
    Structure,
    Field,
    Code,
    Date,
    Total,
    MessageRule,
    Profile,
    Rule,
    ValidationLimit,
}

impl Failure {
    pub(crate) const ISSUES: [Self; 14] = [
        Self::Syntax,
        Self::Unsupported,
        Self::Limit,
        Self::Version,
        Self::Message,
        Self::Structure,
        Self::Field,
        Self::Code,
        Self::Date,
        Self::Total,
        Self::MessageRule,
        Self::Profile,
        Self::Rule,
        Self::ValidationLimit,
    ];

    pub(crate) fn details(self) -> (&'static str, &'static str) {
        match self {
            Self::Syntax => (
                "EDI_SYNTAX_INVALID",
                "EDIFACT message has invalid syntax or envelope",
            ),
            Self::Unsupported => (
                "EDI_PROFILE_UNSUPPORTED",
                "EDIFACT interchange syntax is unsupported",
            ),
            Self::Limit => (
                "EDI_LIMIT_EXCEEDED",
                "EDIFACT interchange exceeds its resource limit",
            ),
            Self::Catalog => (
                "EDI_DIRECTORY_INVALID",
                "EDIFACT directory catalog is invalid",
            ),
            Self::Version => (
                "EDI_DIRECTORY_VERSION_UNSUPPORTED",
                "EDIFACT message uses an unsupported directory",
            ),
            Self::Message => (
                "EDI_DIRECTORY_MESSAGE_UNSUPPORTED",
                "EDIFACT message type is unsupported",
            ),
            Self::Structure => (
                "EDI_DIRECTORY_STRUCTURE_INVALID",
                "EDIFACT message has an invalid segment structure",
            ),
            Self::Field => (
                "EDI_DIRECTORY_FIELD_INVALID",
                "EDIFACT message contains a malformed field",
            ),
            Self::Code => (
                "EDI_DIRECTORY_CODE_UNKNOWN",
                "EDIFACT code is absent from the applicable code list",
            ),
            Self::Date => (
                "EDI_DIRECTORY_DATE_INVALID",
                "EDIFACT message contains an invalid date or time",
            ),
            Self::Total => (
                "EDI_DIRECTORY_TOTAL_MISMATCH",
                "EDIFACT control total disagrees with the message",
            ),
            Self::MessageRule => (
                "EDI_DIRECTORY_MESSAGE_RULE_FAILED",
                "EDIFACT message violates a directory message rule",
            ),
            Self::Profile => (
                "EDI_DIRECTORY_PROFILE_MISMATCH",
                "EDIFACT message does not match the configured profile",
            ),
            Self::Rule => (
                "EDI_DIRECTORY_PROFILE_RULE_FAILED",
                "EDIFACT message violates a profile rule",
            ),
            Self::ValidationLimit => (
                "EDI_DIRECTORY_VALIDATION_LIMIT",
                "EDIFACT message exceeds the directory validation limit",
            ),
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(self.details().0)
    }
}

struct Service {
    component: char,
    element: char,
    decimal: char,
    release: char,
    repetition: Option<char>,
    terminator: char,
}

impl Default for Service {
    fn default() -> Self {
        Self {
            component: ':',
            element: '+',
            decimal: '.',
            release: '?',
            repetition: None,
            terminator: '\'',
        }
    }
}

impl Service {
    fn new(source: &str) -> Result<(Self, &str, Option<&str>), Failure> {
        if source.starts_with("UNA") {
            let (advice, rest) = source.split_at_checked(9).ok_or(Failure::Syntax)?;
            let [
                b'U',
                b'N',
                b'A',
                component,
                element,
                decimal,
                release,
                repetition,
                terminator,
            ] = *advice.as_bytes()
            else {
                return Err(Failure::Syntax);
            };
            let symbols = [component, element, decimal, release, repetition, terminator];
            if !matches!(decimal, b'.' | b',')
                || symbols
                    .iter()
                    .any(|byte| !matches!(byte, b' '..=b'~') || byte.is_ascii_alphanumeric())
                || [component, element, release, terminator].contains(&b' ')
                || crate::config::first_duplicate(symbols.into_iter()).is_some()
            {
                return Err(Failure::Syntax);
            }
            Ok((
                Self {
                    component: component.into(),
                    element: element.into(),
                    decimal: decimal.into(),
                    release: release.into(),
                    repetition: (repetition != b' ').then_some(repetition.into()),
                    terminator: terminator.into(),
                },
                rest,
                Some(advice),
            ))
        } else {
            let service = if source.starts_with("UNB\u{1d}") {
                Self {
                    component: '\u{1f}',
                    element: '\u{1d}',
                    terminator: '\u{1c}',
                    ..Self::default()
                }
            } else {
                Self::default()
            };
            Ok((service, source, None))
        }
    }

    fn delimiter(&self, value: char) -> bool {
        [self.component, self.element, self.terminator].contains(&value)
            || self.repetition == Some(value)
    }

    fn escaped(&self, value: char) -> bool {
        self.delimiter(value) || self.release == value
    }

    fn validate_value(&self, charset: u8, value: &str) -> bool {
        match charset {
            b'A' | b'B' => value.chars().all(|char| {
                UNOA.contains(char)
                    || charset == b'B' && char.is_ascii_lowercase()
                    || self.escaped(char)
                    || char == self.decimal
            }),
            b'C'..=b'L' => value.chars().all(|char| {
                char <= '\u{9f}' || CHARSETS[usize::from(charset - b'C')].contains(char)
            }),
            _ => true,
        }
    }
}

pub(crate) struct Component<'a> {
    pub(crate) value: Cow<'a, str>,
}

pub(crate) struct Segment<'a> {
    tag: Cow<'a, str>,
    elements: Vec<Vec<Vec<Component<'a>>>>,
    before: &'a str,
}

impl<'a> Segment<'a> {
    fn composite(&self, index: usize) -> Result<&[Component<'a>], Failure> {
        let [one] = self.elements.get(index).ok_or(Failure::Syntax)?.as_slice() else {
            return Err(Failure::Syntax);
        };
        Ok(one)
    }

    fn simple(&self, index: usize) -> Result<&str, Failure> {
        let [component] = self.composite(index)? else {
            return Err(Failure::Syntax);
        };
        (!component.value.is_empty())
            .then_some(component.value.as_ref())
            .ok_or(Failure::Syntax)
    }

    fn encode(&self, service: &Service, output: &mut WireOutput) -> Result<(), Failure> {
        output.write(self.before)?;
        output.write(&self.tag)?;
        for element in &self.elements {
            output.push(service.element)?;
            for (index, composite) in element.iter().enumerate() {
                if index != 0 {
                    output.push(service.repetition.ok_or(Failure::Unsupported)?)?;
                }
                for (index, component) in composite.iter().enumerate() {
                    if index != 0 {
                        output.push(service.component)?;
                    }
                    for value in component.value.chars() {
                        if service.escaped(value) {
                            output.push(service.release)?;
                        }
                        output.push(value)?;
                    }
                }
            }
        }
        output.push(service.terminator)
    }
}

pub(crate) struct Message<'a> {
    identifier: Vec<String>,
    header: Segment<'a>,
    pub(crate) body: Vec<Segment<'a>>,
    trailer: Segment<'a>,
}

impl Message<'_> {
    fn kind(&self) -> &str {
        &self.identifier[0]
    }
    fn encode(&self, service: &Service, output: &mut WireOutput) -> Result<(), Failure> {
        self.header.encode(service, output)?;
        for segment in &self.body {
            segment.encode(service, output)?;
        }
        self.trailer.encode(service, output)
    }
}

struct Group<'a> {
    header: Segment<'a>,
    messages: Vec<Message<'a>>,
    trailer: Segment<'a>,
}
enum Entry<'a> {
    Message(Box<Message<'a>>),
    Group(Group<'a>),
}

pub(crate) struct Interchange<'a> {
    service: Service,
    advice: Option<&'a str>,
    before: &'a str,
    after_advice: &'a str,
    after: &'a str,
    header: Segment<'a>,
    entries: Vec<Entry<'a>>,
    trailer: Segment<'a>,
}

impl<'input> Interchange<'input> {
    pub(crate) fn messages(&self) -> impl Iterator<Item = &Message<'input>> {
        self.entries.iter().flat_map(|entry| match entry {
            Entry::Message(message) => std::slice::from_ref(message.as_ref()),
            Entry::Group(group) => &group.messages,
        })
    }

    pub(crate) fn messages_mut(&mut self) -> impl Iterator<Item = &mut Message<'input>> {
        self.entries.iter_mut().flat_map(|entry| match entry {
            Entry::Message(message) => std::slice::from_mut(message.as_mut()),
            Entry::Group(group) => &mut group.messages,
        })
    }

    pub(crate) fn validate(
        &self,
        directory: &EdifactDirectory,
        profile: Option<&EdifactProfile>,
    ) -> Result<(), Failure> {
        if let Some(profile) = profile {
            profile.check_parties(&self.header)?;
        }
        let decimal = self.advice.map(|_| self.service.decimal);
        for message in self.messages() {
            directory.validate(message, decimal)?;
            if let Some(profile) = profile {
                profile.validate(message)?;
            }
        }
        Ok(())
    }

    pub(crate) fn encode(&self, output: &mut WireOutput) -> Result<(), Failure> {
        output.write(self.before)?;
        if let Some(advice) = self.advice {
            output.write(advice)?;
        }
        output.write(self.after_advice)?;
        self.header.encode(&self.service, output)?;
        for entry in &self.entries {
            match entry {
                Entry::Message(message) => message.encode(&self.service, output)?,
                Entry::Group(group) => {
                    group.header.encode(&self.service, output)?;
                    for message in &group.messages {
                        message.encode(&self.service, output)?;
                    }
                    group.trailer.encode(&self.service, output)?;
                }
            }
        }
        self.trailer.encode(&self.service, output)?;
        output.write(self.after)
    }
}

pub(crate) struct WireOutput {
    value: String,
    limit: usize,
}

impl WireOutput {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            value: String::new(),
            limit,
        }
    }
    fn write(&mut self, value: &str) -> Result<(), Failure> {
        if value.len() > self.limit.saturating_sub(self.value.len()) {
            return Err(Failure::Limit);
        }
        self.value.push_str(value);
        Ok(())
    }
    fn push(&mut self, value: char) -> Result<(), Failure> {
        let mut buffer = [0; 4];
        self.write(value.encode_utf8(&mut buffer))
    }
    pub(crate) fn finish(self) -> String {
        self.value
    }
}

fn line_breaks(source: &str) -> (&str, &str) {
    source.split_at(source.len() - source.trim_start_matches(['\r', '\n']).len())
}

struct Reader<'a, 's> {
    rest: &'a str,
    service: &'s Service,
    charset: u8,
    version: u8,
}

fn field_value<'a>(
    input: &'a str,
    start: usize,
    end: usize,
    owned: Option<String>,
) -> Component<'a> {
    Component {
        value: owned.map_or_else(|| Cow::Borrowed(&input[start..end]), Cow::Owned),
    }
}

impl<'a> Reader<'a, '_> {
    fn next(&mut self) -> Result<Segment<'a>, Failure> {
        let (before, input) = line_breaks(self.rest);
        let mut fields = Vec::new();
        let mut repetitions = Vec::new();
        let mut components = Vec::new();
        let mut token = None;
        let mut start = 0;
        let mut length = 0;
        let mut chars: CharIndices<'_> = input.char_indices();
        while let Some((index, value)) = chars.next() {
            length += 1;
            if value == self.service.release {
                let (_, literal) = chars.next().ok_or(Failure::Syntax)?;
                if !self.service.escaped(literal) {
                    return Err(Failure::Syntax);
                }
                token
                    .get_or_insert_with(|| input[start..index].to_owned())
                    .push(literal);
                length += 1;
            } else if self.service.delimiter(value) {
                let part = field_value(input, start, index, token.take());
                if !self.service.validate_value(self.charset, &part.value) {
                    return Err(Failure::Syntax);
                }
                start = index + value.len_utf8();
                components.push(part);
                if value != self.service.component {
                    repetitions.push(std::mem::take(&mut components));
                    if self.service.repetition != Some(value) {
                        fields.push(std::mem::take(&mut repetitions));
                    }
                }
                if value == self.service.terminator {
                    let mut fields = fields.into_iter();
                    let header = fields.next().ok_or(Failure::Syntax)?;
                    let [row] = header.as_slice() else {
                        return Err(Failure::Syntax);
                    };
                    let [tag] = row.as_slice() else {
                        return Err(Failure::Syntax);
                    };
                    if tag.value.len() != 3
                        || !tag.value.bytes().all(|byte| byte.is_ascii_uppercase())
                    {
                        return Err(Failure::Syntax);
                    }
                    self.rest = &input[start..];
                    return Ok(Segment {
                        tag: tag.value.clone(),
                        elements: fields.collect(),
                        before,
                    });
                }
            } else if value >= ' ' && !('\u{7f}'..='\u{9f}').contains(&value) {
                if let Some(token) = &mut token {
                    token.push(value);
                }
            } else {
                return Err(Failure::Syntax);
            }
            if length >= MAX_SEGMENT_CHARS {
                return Err(Failure::Limit);
            }
        }
        Err(Failure::Syntax)
    }

    fn message(&mut self, header: Segment<'a>) -> Result<Message<'a>, Failure> {
        let reference = reference(&header, 0)?;
        let metadata = header.composite(1)?;
        let [name, version, release, agency, ..] = metadata else {
            return Err(Failure::Syntax);
        };
        if !(1..=6).contains(&name.value.len())
            || !name.value.bytes().all(|byte| byte.is_ascii_uppercase())
            || [version, release, agency].into_iter().any(|part| {
                !(1..=3).contains(&part.value.len())
                    || !part
                        .value
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || byte.is_ascii_uppercase())
            })
        {
            return Err(Failure::Syntax);
        }
        let identifier = metadata.iter().map(|part| part.value.to_string()).collect();
        let mut body = Vec::new();
        let trailer = loop {
            let segment = self.next()?;
            if segment.tag == "UNT" {
                break segment;
            }
            if SERVICE_TAGS.contains(&segment.tag.as_ref()) {
                return Err(Failure::Syntax);
            }
            body.push(segment);
        };
        control(&trailer, body.len() + 2, reference)?;
        Ok(Message {
            identifier,
            header,
            body,
            trailer,
        })
    }

    fn group(&mut self, header: Segment<'a>) -> Result<Group<'a>, Failure> {
        let reference = reference(&header, 4)?;
        let name = if self.version < 4 {
            party(&header, 1)?;
            party(&header, 2)?;
            preparation(&header, self.version)?;
            Some(header.simple(0)?)
        } else {
            None
        };
        let mut messages = Vec::new();
        let trailer = loop {
            let segment = self.next()?;
            match segment.tag.as_ref() {
                "UNE" if !messages.is_empty() => break segment,
                "UNH" => {
                    let message = self.message(segment)?;
                    if name.is_some_and(|group| group != message.kind()) {
                        return Err(Failure::Syntax);
                    }
                    messages.push(message);
                }
                _ => return Err(Failure::Syntax),
            }
        };
        control(&trailer, messages.len(), reference)?;
        distinct(messages.iter(), self.version)?;
        Ok(Group {
            header,
            messages,
            trailer,
        })
    }

    fn entries(&mut self, reference: &str) -> Result<(Vec<Entry<'a>>, Segment<'a>), Failure> {
        let mut entries = Vec::new();
        let trailer = loop {
            let segment = self.next()?;
            match segment.tag.as_ref() {
                "UNZ" if !entries.is_empty() => break segment,
                "UNH" if !matches!(entries.first(), Some(Entry::Group(_))) => {
                    entries.push(Entry::Message(Box::new(self.message(segment)?)))
                }
                "UNG" if !matches!(entries.first(), Some(Entry::Message(_))) => {
                    entries.push(Entry::Group(self.group(segment)?))
                }
                _ => return Err(Failure::Syntax),
            }
        };
        control(&trailer, entries.len(), reference)?;
        distinct(
            entries.iter().filter_map(|entry| match entry {
                Entry::Message(message) => Some(message.as_ref()),
                _ => None,
            }),
            self.version,
        )?;
        let mut refs = HashSet::new();
        for entry in &entries {
            if let Entry::Group(group) = entry
                && !refs.insert(group.header.simple(4)?)
            {
                return Err(Failure::Syntax);
            }
        }
        Ok((entries, trailer))
    }
}

fn reference<'a>(segment: &'a Segment<'_>, index: usize) -> Result<&'a str, Failure> {
    let value = segment.simple(index)?;
    if value.chars().count() > 14
        || value.trim_matches(crate::config::is_config_whitespace) != value
    {
        return Err(Failure::Syntax);
    }
    Ok(value)
}

fn party(segment: &Segment<'_>, index: usize) -> Result<(), Failure> {
    let id = segment
        .composite(index)?
        .first()
        .ok_or(Failure::Syntax)?
        .value
        .as_ref();
    if id.is_empty()
        || id.chars().count() > 35
        || id.trim_matches(crate::config::is_config_whitespace) != id
    {
        return Err(Failure::Syntax);
    }
    Ok(())
}

fn preparation(segment: &Segment<'_>, version: u8) -> Result<(), Failure> {
    let [day, clock] = segment.composite(3)? else {
        return Err(Failure::Syntax);
    };
    let (day, clock) = (day.value.as_ref(), clock.value.as_ref());
    let date = if version == 4 { 8 } else { 6 };
    if day.len() != date
        || clock.len() != 4
        || !day
            .bytes()
            .chain(clock.bytes())
            .all(|byte| byte.is_ascii_digit())
    {
        return Err(Failure::Syntax);
    }
    let day = if version == 4 {
        Cow::Borrowed(day)
    } else {
        Cow::Owned(format!("20{day}"))
    };
    let (_, clock) = (
        super::temporal::parse_date(&format!("{}-{}-{}", &day[..4], &day[4..6], &day[6..]))
            .map_err(|_| Failure::Syntax)?,
        format!("{}:{}:00", &clock[..2], &clock[2..]),
    );
    super::temporal::parse_time(&clock).map_err(|_| Failure::Syntax)?;
    Ok(())
}

fn control(segment: &Segment<'_>, count: usize, reference: &str) -> Result<(), Failure> {
    let value = segment.simple(0)?;
    if segment.elements.len() != 2
        || value.len() > 10
        || !value.bytes().all(|byte| byte.is_ascii_digit())
        || value.parse::<usize>().ok() != Some(count)
        || segment.simple(1)? != reference
    {
        return Err(Failure::Syntax);
    }
    Ok(())
}

fn distinct<'a, 'input: 'a>(
    messages: impl Iterator<Item = &'a Message<'input>>,
    version: u8,
) -> Result<(), Failure> {
    let mut keys = HashSet::new();
    for message in messages {
        let kind = if version == 4 {
            message.identifier.as_slice()
        } else {
            &[]
        };
        if !keys.insert((message.header.simple(0)?, kind)) {
            return Err(Failure::Syntax);
        }
    }
    Ok(())
}

pub(crate) fn parse(text: &str) -> Result<Vec<Interchange<'_>>, Failure> {
    let mut documents = Vec::new();
    let mut remaining = text;
    while !remaining.is_empty() {
        let (before, next) = line_breaks(remaining);
        if next.is_empty() {
            break;
        }
        let (mut service, next, advice) = Service::new(next)?;
        let (after_advice, next) = line_breaks(next);
        let prefix: Vec<_> = next.chars().take(10).collect();
        let [
            'U',
            'N',
            'B',
            element,
            'U',
            'N',
            'O',
            charset,
            component,
            version,
        ] = prefix.as_slice()
        else {
            return Err(
                if prefix.len() == 10
                    && prefix[..3] == ['U', 'N', 'B']
                    && prefix[3] == service.element
                    && prefix[8] == service.component
                {
                    Failure::Unsupported
                } else {
                    Failure::Syntax
                },
            );
        };
        if *element != service.element || *component != service.component {
            return Err(Failure::Syntax);
        }
        if !matches!(charset, 'A'..='L' | 'W'..='Y') {
            return Err(Failure::Unsupported);
        }
        let version = match version {
            '1'..='3' if service.repetition.is_none() && !matches!(charset, 'W' | 'X') => {
                *version as u8 - b'0'
            }
            '4' => {
                if advice.is_none() {
                    service.repetition = Some('*');
                }
                if service.repetition.is_none() {
                    return Err(Failure::Unsupported);
                }
                4
            }
            _ => return Err(Failure::Unsupported),
        };
        let mut reader = Reader {
            rest: next,
            service: &service,
            charset: *charset as u8,
            version,
        };
        let header = reader.next()?;
        let syntax = header.composite(0)?;
        let allowed = if version == 4 { 2..=4 } else { 2..=2 };
        if header.tag != "UNB"
            || !allowed.contains(&syntax.len())
            || syntax[0].value != format!("UNO{charset}")
            || syntax[1].value != version.to_string()
        {
            return Err(Failure::Syntax);
        }
        for (index, extra) in syntax.iter().skip(2).enumerate() {
            if extra.value.len() > [6, 3][index]
                || !extra.value.bytes().all(|byte| byte.is_ascii_alphanumeric())
            {
                return Err(Failure::Syntax);
            }
        }
        party(&header, 1)?;
        party(&header, 2)?;
        preparation(&header, version)?;
        let reference = reference(&header, 4)?;
        let (entries, trailer) = reader.entries(reference)?;
        let (after, rest) = line_breaks(reader.rest);
        remaining = rest;
        documents.push(Interchange {
            service,
            advice,
            before,
            after_advice,
            after,
            header,
            entries,
            trailer,
        });
    }
    if documents.is_empty() {
        return Err(Failure::Syntax);
    }
    Ok(documents)
}

pub(crate) use profiles::FieldRef;

pub(crate) use profiles::code as valid_code;
