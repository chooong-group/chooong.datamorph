use std::collections::HashSet;

use polars_arrow::array::{ListArray, MutablePrimitiveArray};
use polars_arrow::bitmap::MutableBitmap;
use polars_arrow::offset::Offsets;
use serde::Deserialize;

use super::*;

const LIMIT_BYTES: usize = 65_536;
const LIMIT_LINES: usize = 500;

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Profile {
    D96aBasic,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    profile: Profile,
    #[serde(default = "max_bytes")]
    max_message_bytes: usize,
    #[serde(default = "max_lines")]
    max_lines: usize,
}

const fn max_bytes() -> usize {
    LIMIT_BYTES
}
const fn max_lines() -> usize {
    LIMIT_LINES
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Issue {
    Syntax,
    Profile,
    Segment,
    Limit,
}

#[derive(Clone, Copy)]
struct Service {
    component: u8,
    element: u8,
    decimal: u8,
    release: u8,
    terminator: u8,
}

impl Default for Service {
    fn default() -> Self {
        Self {
            component: b':',
            element: b'+',
            decimal: b'.',
            release: b'?',
            terminator: b'\'',
        }
    }
}

impl Service {
    fn from_message(message: &[u8]) -> Result<(Self, &[u8]), Issue> {
        if !message.starts_with(b"UNA") {
            return Ok((Self::default(), message));
        }
        let (header, rest) = message.split_at_checked(9).ok_or(Issue::Syntax)?;
        let [
            b'U',
            b'N',
            b'A',
            component,
            element,
            decimal,
            release,
            b' ',
            terminator,
        ] = *header
        else {
            return Err(Issue::Syntax);
        };
        let symbols = [component, element, decimal, release, b' ', terminator];
        if !matches!(decimal, b'.' | b',')
            || symbols
                .iter()
                .any(|byte| !matches!(byte, b' '..=b'~') || byte.is_ascii_alphanumeric())
            || crate::config::first_duplicate(symbols.into_iter()).is_some()
        {
            return Err(Issue::Syntax);
        }
        Ok((
            Self {
                component,
                element,
                decimal,
                release,
                terminator,
            },
            rest,
        ))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tag {
    Header,
    Document,
    Date,
    Line,
    Quantity,
    Summary,
    Count,
    Trailer,
}

impl Tag {
    fn parse(value: &str) -> Result<Self, Issue> {
        if value.len() != 3 || !value.bytes().all(|byte| byte.is_ascii_uppercase()) {
            return Err(Issue::Syntax);
        }
        Ok(match value {
            "UNH" => Self::Header,
            "BGM" => Self::Document,
            "DTM" => Self::Date,
            "LIN" => Self::Line,
            "QTY" => Self::Quantity,
            "UNS" => Self::Summary,
            "CNT" => Self::Count,
            "UNT" => Self::Trailer,
            _ => return Err(Issue::Profile),
        })
    }
}

struct Segment {
    tag: Tag,
    elements: Vec<Vec<String>>,
}

struct Reader<'a> {
    remaining: &'a [u8],
    service: Service,
}

impl Reader<'_> {
    fn next(&mut self) -> Result<Option<Segment>, Issue> {
        let bytes = &mut self.remaining;
        while matches!(bytes.first(), Some(b'\r' | b'\n')) {
            *bytes = &bytes[1..];
        }
        if bytes.is_empty() {
            return Ok(None);
        }
        let mut elements = Vec::new();
        let mut components = Vec::new();
        let mut token = String::new();
        let mut length = 0;
        while let Some((&byte, rest)) = bytes.split_first() {
            *bytes = rest;
            length += 1;
            if byte == self.service.release {
                let (&escaped, rest) = bytes.split_first().ok_or(Issue::Syntax)?;
                *bytes = rest;
                if ![
                    self.service.release,
                    self.service.component,
                    self.service.element,
                    self.service.terminator,
                ]
                .contains(&escaped)
                {
                    return Err(Issue::Syntax);
                }
                token.push(char::from(escaped));
                length += 1;
            } else if [
                self.service.component,
                self.service.element,
                self.service.terminator,
            ]
            .contains(&byte)
            {
                components.push(std::mem::take(&mut token));
                if byte != self.service.component {
                    elements.push(std::mem::take(&mut components));
                }
                if byte == self.service.terminator {
                    let mut elements = elements.into_iter();
                    let tag = elements.next().ok_or(Issue::Syntax)?;
                    let [tag] = tag.as_slice() else {
                        return Err(Issue::Syntax);
                    };
                    return Ok(Some(Segment {
                        tag: Tag::parse(tag)?,
                        elements: elements.collect(),
                    }));
                }
            } else if matches!(byte, b' '..=b'~') {
                token.push(char::from(byte));
            } else {
                return Err(Issue::Syntax);
            }
            if length >= LIMIT_BYTES {
                return Err(Issue::Limit);
            }
        }
        Err(Issue::Syntax)
    }
}

struct OrderLine {
    number: u32,
    item: String,
    qualifier: String,
    quantity: i128,
    unit: Option<String>,
}

struct Order {
    reference: String,
    number: String,
    day: i32,
    lines: Vec<OrderLine>,
}

fn parts(element: &[String]) -> Vec<&str> {
    element.iter().map(String::as_str).collect()
}

fn identifier(element: &[String], limit: usize) -> Result<&str, Issue> {
    match element {
        [value] if !value.is_empty() && value.len() <= limit && value.trim() == value => Ok(value),
        _ => Err(Issue::Segment),
    }
}

fn digits(value: &str, max: usize) -> bool {
    !value.is_empty() && value.len() <= max && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn line(item: &Segment, qty: &Segment, decimal: char) -> Result<OrderLine, Issue> {
    let [number, details, item] = item.elements.as_slice() else {
        return Err(Issue::Segment);
    };
    let number = identifier(number, 6)?;
    let number = digits(number, 6)
        .then(|| number.parse::<u32>().ok())
        .flatten()
        .filter(|&value| value != 0)
        .ok_or(Issue::Segment)?;
    let [code, qualifier] = item.as_slice() else {
        return Err(Issue::Segment);
    };
    if parts(details) != [""]
        || code.is_empty()
        || code.len() > 35
        || code.trim() != code
        || !matches!(qualifier.as_str(), "BP" | "SA" | "EN")
    {
        return Err(Issue::Segment);
    }
    let [quantity] = qty.elements.as_slice() else {
        return Err(Issue::Segment);
    };
    let (amount, unit) = match parts(quantity).as_slice() {
        ["21", amount] => (*amount, None),
        ["21", amount, unit]
            if (1..=3).contains(&unit.len())
                && unit
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit()) =>
        {
            (*amount, Some((*unit).to_owned()))
        }
        _ => return Err(Issue::Segment),
    };
    let dot = amount.split_once(decimal);
    if !digits(dot.map_or(amount, |(whole, _)| whole), 15)
        || dot.is_some_and(|(_, fraction)| !digits(fraction, 3))
    {
        return Err(Issue::Segment);
    }
    let amount = if decimal == '.' {
        Cow::Borrowed(amount)
    } else {
        Cow::Owned(amount.replace(decimal, "."))
    };
    let quantity = crate::numeric_text::FixedPoint::parse(&amount, 18, 3, false)
        .ok()
        .and_then(|amount| amount.coefficient(3))
        .filter(|&value| value > 0)
        .ok_or(Issue::Segment)?;
    Ok(OrderLine {
        number,
        item: code.clone(),
        qualifier: qualifier.clone(),
        quantity,
        unit,
    })
}

fn parse(message: &str, params: &Params) -> Result<Order, Issue> {
    if message.len() > params.max_message_bytes {
        return Err(Issue::Limit);
    }
    if message.is_empty() || !message.is_ascii() {
        return Err(Issue::Syntax);
    }
    let (service, remaining) = Service::from_message(message.as_bytes())?;
    let mut reader = Reader { remaining, service };
    let header = reader
        .next()?
        .filter(|segment| segment.tag == Tag::Header)
        .ok_or(Issue::Segment)?;
    let [reference, profile] = header.elements.as_slice() else {
        return Err(Issue::Segment);
    };
    match params.profile {
        Profile::D96aBasic if parts(profile) == ["ORDERS", "D", "96A", "UN"] => (),
        _ => return Err(Issue::Profile),
    }
    let reference = identifier(reference, 14)?;
    let mut body = Vec::new();
    let trailer = loop {
        let segment = reader.next()?.ok_or(Issue::Syntax)?;
        match segment.tag {
            Tag::Trailer => break segment,
            Tag::Header => return Err(Issue::Syntax),
            _ => body.push(segment),
        }
    };
    if body
        .iter()
        .filter(|segment| segment.tag == Tag::Line)
        .count()
        > params.max_lines
    {
        return Err(Issue::Limit);
    }
    let [beginning, order_day, detail @ ..] = body.as_slice() else {
        return Err(Issue::Segment);
    };
    if beginning.tag != Tag::Document || order_day.tag != Tag::Date {
        return Err(Issue::Segment);
    }
    let (detail, count) = match detail.split_last() {
        Some((last, rest)) if last.tag == Tag::Count => (rest, Some(last)),
        _ => (detail, None),
    };
    let (summary, detail) = detail.split_last().ok_or(Issue::Segment)?;
    if summary.tag != Tag::Summary
        || detail.is_empty()
        || !detail.len().is_multiple_of(2)
        || !detail
            .chunks_exact(2)
            .all(|pair| pair[0].tag == Tag::Line && pair[1].tag == Tag::Quantity)
    {
        return Err(Issue::Segment);
    }
    let [total, trailer_ref] = trailer.elements.as_slice() else {
        return Err(Issue::Syntax);
    };
    let total = identifier(total, 10).map_err(|_| Issue::Syntax)?;
    if !digits(total, 10)
        || total.parse::<usize>().ok() != Some(body.len() + 2)
        || parts(trailer_ref) != [reference]
        || reader.next()?.is_some()
    {
        return Err(Issue::Syntax);
    }
    let [kind, number, function] = beginning.elements.as_slice() else {
        return Err(Issue::Segment);
    };
    if parts(kind) != ["220"] || parts(function) != ["9"] {
        return Err(Issue::Profile);
    }
    let number = identifier(number, 35)?.to_owned();
    let [date] = order_day.elements.as_slice() else {
        return Err(Issue::Segment);
    };
    let date = parts(date);
    let ["137", value, "102"] = date.as_slice() else {
        return Err(Issue::Segment);
    };
    if value.len() != 8 || !digits(value, 8) {
        return Err(Issue::Segment);
    }
    let date = format!("{}-{}-{}", &value[..4], &value[4..6], &value[6..]);
    let day = temporal::parse_date(&date)
        .ok()
        .and_then(|day| i32::try_from(day).ok())
        .ok_or(Issue::Segment)?;
    if let Some(count) = count {
        let [components] = count.elements.as_slice() else {
            return Err(Issue::Segment);
        };
        if parts(components) != ["2", &(detail.len() / 2).to_string()] {
            return Err(Issue::Segment);
        }
    }
    let [section] = summary.elements.as_slice() else {
        return Err(Issue::Segment);
    };
    if parts(section) != ["S"] {
        return Err(Issue::Segment);
    }
    let mut numbers = HashSet::new();
    let mut lines = Vec::with_capacity(detail.len() / 2);
    for pair in detail.chunks_exact(2) {
        let line = line(&pair[0], &pair[1], char::from(service.decimal))?;
        if !numbers.insert(line.number) {
            return Err(Issue::Segment);
        }
        lines.push(line);
    }
    Ok(Order {
        reference: reference.to_owned(),
        number,
        day,
        lines,
    })
}

fn structure(
    names: &[&str],
    arrays: Vec<Box<dyn Array>>,
    len: usize,
    validity: Option<polars_arrow::bitmap::Bitmap>,
) -> StructArray {
    let fields = names
        .iter()
        .zip(&arrays)
        .map(|(name, array)| Field::new((*name).into(), array.dtype().clone(), true))
        .collect();
    StructArray::new(ArrowDataType::Struct(fields), len, arrays, validity)
}

fn apply(inputs: &[Input<'_>], params: &Params) -> Result<NativeResult, NativePluginError> {
    let source = inputs[0].array::<Utf8ViewArray>()?;
    let len = source.len();
    let mut references = MutableBinaryViewArray::<str>::with_capacity(len);
    let mut order_numbers = MutableBinaryViewArray::<str>::with_capacity(len);
    let mut days = MutablePrimitiveArray::<i32>::with_capacity_from(len, ArrowDataType::Date32);
    let mut offsets = Offsets::<i64>::with_capacity(len);
    let mut valid = MutableBitmap::with_capacity(len);
    let mut masks = [Issue::Syntax, Issue::Profile, Issue::Segment, Issue::Limit]
        .map(|code| (code, MutableBooleanArray::with_capacity(len)));
    let mut line_numbers = Vec::new();
    let mut items = MutableBinaryViewArray::<str>::new();
    let mut qualifiers = MutableBinaryViewArray::<str>::new();
    let mut quantities = Vec::new();
    let mut units = MutableBinaryViewArray::<str>::new();
    for message in source.iter() {
        let parsed = message.map(|message| parse(message, params));
        for (code, mask) in &mut masks {
            mask.push_value(
                parsed
                    .as_ref()
                    .is_some_and(|result| result.as_ref().err() == Some(code)),
            );
        }
        let parsed = parsed.and_then(Result::ok);
        valid.push(parsed.is_some());
        references.push(parsed.as_ref().map(|order| order.reference.as_str()));
        order_numbers.push(parsed.as_ref().map(|order| order.number.as_str()));
        days.push(parsed.as_ref().map(|order| order.day));
        let lines = parsed.map_or_else(Vec::new, |order| order.lines);
        offsets.try_push(lines.len()).map_err(execution)?;
        for line in lines {
            line_numbers.push(line.number);
            items.push_value(line.item);
            qualifiers.push_value(line.qualifier);
            quantities.push(line.quantity);
            units.push(line.unit);
        }
    }
    let count = line_numbers.len();
    let lines = structure(
        &[
            "line_number",
            "item_code",
            "item_qualifier",
            "quantity",
            "unit",
        ],
        vec![
            Box::new(PrimitiveArray::from_vec(line_numbers)),
            Box::new(Utf8ViewArray::from(items)),
            Box::new(Utf8ViewArray::from(qualifiers)),
            Box::new(PrimitiveArray::from_vec(quantities).to(ArrowDataType::Decimal(18, 3))),
            Box::new(Utf8ViewArray::from(units)),
        ],
        count,
        None,
    );
    let validity: polars_arrow::bitmap::Bitmap = valid.into();
    let list_type = ArrowDataType::LargeList(Box::new(Field::new(
        "item".into(),
        lines.dtype().clone(),
        true,
    )));
    let lines = ListArray::<i64>::new(
        list_type,
        offsets.into(),
        Box::new(lines),
        Some(validity.clone()),
    );
    let value = structure(
        &["message_reference", "order_number", "order_date", "lines"],
        vec![
            Box::new(Utf8ViewArray::from(references)),
            Box::new(Utf8ViewArray::from(order_numbers)),
            Box::new(PrimitiveArray::from(days)),
            Box::new(lines),
        ],
        len,
        Some(validity),
    );
    let issues = masks
        .into_iter()
        .map(|(code, mask)| {
            let (code, message) = match code {
                Issue::Syntax => (
                    "EDI_SYNTAX_INVALID",
                    "EDIFACT message has invalid syntax or envelope",
                ),
                Issue::Profile => (
                    "EDI_PROFILE_UNSUPPORTED",
                    "EDIFACT message falls outside the configured ORDERS profile",
                ),
                Issue::Segment => (
                    "EDI_SEGMENT_INVALID",
                    "EDIFACT segment is missing, repeated or invalid",
                ),
                Issue::Limit => (
                    "EDI_LIMIT_EXCEEDED",
                    "EDIFACT message exceeds the configured byte or line limit",
                ),
            };
            NativeIssue {
                mask: mask.into(),
                code: Cow::Borrowed(code),
                message: Cow::Borrowed(message),
                field: None,
                raw_value_field: None,
                raw_values: None,
            }
        })
        .collect();
    Ok(NativeResult {
        value: Box::new(value),
        issues,
    })
}

pub(super) fn register(registry: &mut PluginRegistry<&'static str, Plugin>) {
    super::register(
        registry,
        "industry.edifact.orders.parse",
        &[("message", Some(ArrowDataType::Utf8View))],
        super::IssueMode::Declared,
        |params: Params| {
            if !(1..=LIMIT_BYTES).contains(&params.max_message_bytes)
                || !(1..=LIMIT_LINES).contains(&params.max_lines)
            {
                return Err(NativePluginError::InvalidParameters);
            }
            Ok(move |inputs: &[Input<'_>]| apply(inputs, &params))
        },
    );
}
