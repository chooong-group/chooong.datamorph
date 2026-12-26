use std::collections::{HashMap, HashSet};

use chrono::{Datelike, NaiveDate};
use num_bigint::BigInt;

use super::{Component, Failure, Message, Segment, profiles::decimal};

const DOCUMENT_DATES: &[&str] = &[
    "DELFOR", "DELJIT", "DESADV", "INVOIC", "INVRPT", "JAPRES", "JINFDE", "JOBAPP", "JOBCON",
    "JOBMOD", "JOBOFF", "ORDCHG", "ORDERS", "ORDRSP", "PRICAT", "QALITY", "QUOTES", "REMADV",
    "REQOTE", "SAFHAZ", "STATAC", "WKGRDC", "WKGRRE",
];
const DOCUMENT_NUMBERS: &[&str] = &[
    "BANSTA", "CREMUL", "DEBMUL", "DIRDEB", "DOCADV", "DOCAMA", "DOCAMI", "DOCAMR", "DOCAPP",
    "DOCARE", "DOCINF", "FINSTA", "IFTIAG", "INVOIC", "JAPRES", "JINFDE", "JOBAPP", "JOBCON",
    "JOBMOD", "JOBOFF", "ORDCHG", "ORDERS", "ORDRSP", "PAYMUL", "PRICAT", "QUOTES", "REMADV",
    "REQDOC", "REQOTE", "SLSFCT", "SLSRPT", "WKGRDC", "WKGRRE",
];

fn layout(code: &str) -> Option<(&'static str, bool)> {
    match code {
        "2" => Some(("DDMMyy", false)),
        "3" => Some(("MMDDyy", false)),
        "101" => Some(("yyMMDD", false)),
        "102" => Some(("YYYYMMDD", false)),
        "103" => Some(("yyWWE", false)),
        "105" => Some(("yyJJJ", false)),
        "106" => Some(("MMDD", false)),
        "107" => Some(("JJJ", false)),
        "108" => Some(("WW", false)),
        "109" => Some(("MM", false)),
        "110" => Some(("DD", false)),
        "201" => Some(("yyMMDDhhmm", false)),
        "202" => Some(("yyMMDDhhmmss", false)),
        "203" => Some(("YYYYMMDDhhmm", false)),
        "204" => Some(("YYYYMMDDhhmmss", false)),
        "301" => Some(("yyMMDDhhmmTTT", false)),
        "302" => Some(("yyMMDDhhmmssTTT", false)),
        "303" => Some(("YYYYMMDDhhmmTTT", false)),
        "304" => Some(("YYYYMMDDhhmmssTTT", false)),
        "305" => Some(("MMDDhhmm", false)),
        "306" => Some(("DDhhmm", false)),
        "401" => Some(("hhmm", false)),
        "402" => Some(("hhmmss", false)),
        "404" => Some(("hhmmssTTT", false)),
        "405" => Some(("mmmmss", false)),
        "600" => Some(("CC", false)),
        "601" => Some(("yy", false)),
        "602" => Some(("YYYY", false)),
        "603" => Some(("yyS", false)),
        "604" => Some(("YYYYS", false)),
        "608" => Some(("YYYYQ", false)),
        "609" => Some(("yyMM", false)),
        "610" => Some(("YYYYMM", false)),
        "613" => Some(("yyMMA", false)),
        "614" => Some(("YYYYMMA", false)),
        "615" => Some(("yyWW", false)),
        "616" => Some(("YYYYWW", false)),
        "813" => Some(("E", false)),
        "501" => Some(("hhmm", true)),
        "502" => Some(("hhmmss", true)),
        "503" => Some(("hhmmssTTT", true)),
        "701" => Some(("yy", true)),
        "702" => Some(("YYYY", true)),
        "703" => Some(("yyS", true)),
        "704" => Some(("YYYYS", true)),
        "705" => Some(("yyA", true)),
        "706" => Some(("YYYYA", true)),
        "707" => Some(("yyQ", true)),
        "708" => Some(("YYYYQ", true)),
        "709" => Some(("yyMM", true)),
        "710" => Some(("YYYYMM", true)),
        "711" => Some(("YYYYMMDD", true)),
        "713" => Some(("yyMMDDhhmm", true)),
        "715" => Some(("yyWW", true)),
        "716" => Some(("YYYYWW", true)),
        "717" => Some(("yyMMDD", true)),
        "718" => Some(("YYYYMMDD", true)),
        _ => None,
    }
}

fn fields(value: &str, layout: &str) -> Option<HashMap<u8, u32>> {
    if !value.is_ascii() || value.len() != layout.len() {
        return None;
    }
    let mut fields = HashMap::new();
    let mut offset = 0;
    for run in layout.as_bytes().chunk_by(|a, b| a == b) {
        let field = &value[offset..offset + run.len()];
        offset += run.len();
        if run[0] == b'T' {
            if field.len() != 3
                || !field
                    .bytes()
                    .all(|byte| matches!(byte, b'A'..=b'Z' | b'0'..=b'9' | b'+' | b'-'))
            {
                return None;
            }
        } else {
            if !field.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            fields.insert(run[0], field.parse().ok()?);
        }
    }
    let year = fields
        .get(&b'Y')
        .copied()
        .unwrap_or_else(|| 2000 + fields.get(&b'y').copied().unwrap_or(0));
    if year == 0 {
        return None;
    }
    let date = NaiveDate::from_ymd_opt(
        year as i32,
        fields.get(&b'M').copied().unwrap_or(1),
        fields.get(&b'D').copied().unwrap_or(1),
    )?;
    date.and_hms_opt(
        fields.get(&b'h').copied().unwrap_or(0),
        if layout.contains("mmmm") {
            0
        } else {
            fields.get(&b'm').copied().unwrap_or(0)
        },
        fields.get(&b's').copied().unwrap_or(0),
    )?;
    let end = NaiveDate::from_ymd_opt(year as i32, 12, 31)?.ordinal();
    for (symbol, max) in [
        (b'J', end),
        (b'W', 53),
        (b'E', 7),
        (b'S', 2),
        (b'Q', 4),
        (b'A', 3),
    ] {
        if fields
            .get(&symbol)
            .is_some_and(|field| !(1..=max).contains(field))
        {
            return None;
        }
    }
    Some(fields)
}

pub(super) fn valid_date_time(components: &[Component<'_>], decimal_mark: Option<char>) -> bool {
    if components.get(2).is_none_or(|part| part.value.is_empty()) {
        return true;
    }
    let value = components[1].value.as_ref();
    let qualifier = components[2].value.as_ref();
    if matches!(
        qualifier,
        "801"
            | "802"
            | "803"
            | "804"
            | "805"
            | "806"
            | "807"
            | "808"
            | "809"
            | "810"
            | "811"
            | "812"
            | "814"
    ) {
        return !value.starts_with('-')
            && decimal(value).is_some()
            && decimal_mark
                .is_none_or(|mark| !value.contains(if mark == '.' { ',' } else { '.' }));
    }
    let Some((format, period)) = layout(qualifier) else {
        return false;
    };
    if period {
        let Some((start, end)) = value.split_at_checked(format.len()) else {
            return false;
        };
        fields(start, format).is_some()
            && fields(end, format).is_some()
            && (!format.starts_with("YYYY") || start <= end)
    } else {
        fields(value, format).is_some()
    }
}

fn parts<'a>(segment: &'a Segment<'_>, index: usize) -> impl Iterator<Item = &'a str> {
    segment
        .composite(index)
        .unwrap_or_default()
        .iter()
        .map(|component| component.value.as_ref())
}

fn filled(segment: &Segment<'_>, index: usize) -> bool {
    segment
        .elements
        .get(index)
        .is_some_and(|elements| elements.iter().flatten().any(|part| !part.value.is_empty()))
}

fn check_parties(
    message: &Message<'_>,
    boundary: &[&str],
    first: &[&str],
    second: &[&str],
) -> bool {
    [first, second].into_iter().all(|expected| {
        message
            .body
            .iter()
            .take_while(|segment| !boundary.contains(&segment.tag.as_ref()))
            .filter(|segment| {
                segment.tag == "NAD"
                    && segment
                        .simple(0)
                        .ok()
                        .is_some_and(|value| expected.contains(&value))
            })
            .any(|segment| (1..=3).any(|index| filled(segment, index)))
    })
}

fn consistent_currency(message: &Message<'_>) -> bool {
    let header = message
        .body
        .iter()
        .take_while(|segment| !matches!(segment.tag.as_ref(), "DOC" | "UNS"))
        .filter(|segment| segment.tag == "CUX")
        .flat_map(|segment| {
            (0..segment.elements.len().min(2)).filter_map(|index| {
                let mut values = parts(segment, index);
                values.next();
                let currency = values.next()?;
                (!currency.is_empty() && values.next() == Some("11")).then_some(currency)
            })
        });
    let summary = message
        .body
        .iter()
        .skip_while(|segment| segment.tag != "UNS")
        .filter(|segment| segment.tag == "MOA")
        .filter_map(|segment| parts(segment, 0).nth(2))
        .filter(|value| !value.is_empty());
    header.chain(summary).collect::<HashSet<_>>().len() <= 1
}

fn consistent_settlement_dates(message: &Message<'_>) -> bool {
    let mut observed = HashMap::new();
    for segment in message
        .body
        .iter()
        .skip(1)
        .take_while(|segment| segment.tag == "DTM")
    {
        let mut values = parts(segment, 0);
        if values.next() != Some("205") {
            continue;
        }
        let (Some(value), Some(code)) = (values.next(), values.next()) else {
            continue;
        };
        let Some((format, _)) = layout(code) else {
            continue;
        };
        for part in value.as_bytes().chunks(format.len()) {
            let Some(mut calendar) = std::str::from_utf8(part)
                .ok()
                .and_then(|part| fields(part, format))
            else {
                return false;
            };
            calendar.retain(|symbol, _| b"CYyMDJWEQSA".contains(symbol));
            if let Some(year) = calendar.get(&b'Y').copied() {
                calendar.insert(b'y', year % 100);
                calendar.insert(b'C', year / 100);
                if let Some(day) = calendar
                    .get(&b'J')
                    .and_then(|ordinal| NaiveDate::from_yo_opt(year as i32, *ordinal))
                {
                    calendar.insert(b'M', day.month());
                    calendar.insert(b'D', day.day());
                }
                if let Some(day) = calendar
                    .get(&b'M')
                    .zip(calendar.get(&b'D'))
                    .and_then(|(&m, &d)| NaiveDate::from_ymd_opt(year as i32, m, d))
                {
                    calendar.insert(b'J', day.ordinal());
                }
            }
            if calendar.into_iter().any(|(symbol, field)| {
                observed
                    .insert(symbol, field)
                    .is_some_and(|old| old != field)
            }) {
                return false;
            }
        }
    }
    true
}

pub(super) fn validate(message: &Message<'_>, tags: &HashSet<&str>) -> Result<(), Failure> {
    let name = message.kind();
    let Some(beginning) = message.body.first() else {
        return Ok(());
    };
    if DOCUMENT_DATES.contains(&name) {
        let mut header = message.body.iter().skip(1).peekable();
        if name == "SAFHAZ" {
            while header.peek().is_some_and(|segment| segment.tag == "RFF") {
                header.next();
            }
        }
        let date = header
            .take_while(|segment| segment.tag == "DTM")
            .any(|segment| {
                let mut data = parts(segment, 0);
                let qualifier = data.next().unwrap_or("");
                (qualifier == "137"
                    || (name == "INVOIC" && qualifier == "3")
                    || (name == "ORDERS" && qualifier == "4"))
                    && data.next().is_some_and(|value| !value.is_empty())
            });
        if !date {
            return Err(Failure::MessageRule);
        }
    }
    if DOCUMENT_NUMBERS.contains(&name) && !filled(beginning, 1) {
        return Err(Failure::MessageRule);
    }
    let valid = match name {
        "ORDRSP" => check_parties(message, &["LIN", "UNS"], &["BY"], &["SE", "SU"]),
        "PRICAT" => check_parties(message, &["PGI"], &["BY", "MR"], &["MS", "SU"]),
        "REMADV" => {
            consistent_currency(message)
                && (parts(beginning, 0).next() == Some("67")
                    || consistent_settlement_dates(message))
        }
        "IFTIAG" if matches!(beginning.simple(2), Ok("4" | "5")) => message
            .body
            .iter()
            .take_while(|segment| segment.tag != "TDT")
            .filter(|segment| segment.tag == "RFF")
            .any(|segment| {
                let mut data = parts(segment, 0);
                data.next() == Some("ACW") && data.next().is_some_and(|value| !value.is_empty())
            }),
        "INVRPT" => message
            .body
            .iter()
            .take_while(|segment| segment.tag != "LIN")
            .all(|segment| segment.tag != "PAC" || !filled(segment, 0)),
        _ => true,
    };
    if !valid {
        return Err(Failure::MessageRule);
    }
    for segment in &message.body {
        if segment.tag != "CNT" {
            continue;
        }
        for element in &segment.elements[0] {
            let qualifier = element[0].value.as_ref();
            let counted = match (name, qualifier) {
                (_, "2") | ("INVOIC", "4") => "LIN",
                (_, "10") => "CNI",
                ("IFTIAG", "16") => "EQD",
                _ => continue,
            };
            if tags.contains(counted) {
                let count = message
                    .body
                    .iter()
                    .filter(|entry| entry.tag == counted)
                    .count();
                if decimal(&element[1].value) != Some((BigInt::from(count), 0)) {
                    return Err(Failure::Total);
                }
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Spec {
    Text(usize, bool),
    Numeric(usize, bool),
    Composite(&'static [Spec], bool, usize),
}

use Spec::{Composite as C, Numeric as N, Text as A};
const PARTNER: &[Spec] = &[A(35, true), A(4, false), A(35, false), A(35, false)];
const GROUP: &[Spec] = &[A(35, true), A(4, false)];
const IDENT: &[Spec] = &[
    A(6, true),
    A(3, true),
    A(3, true),
    A(3, true),
    A(6, false),
    A(6, false),
    A(6, false),
];
const POSITION: &[Spec] = &[N(3, true), N(3, false), N(6, false)];
const PACKAGE: &[Spec] = &[A(3, true), A(35, true)];
const UCI_SPEC: &[Spec] = &[
    A(14, true),
    C(PARTNER, true, 1),
    C(PARTNER, true, 1),
    A(3, true),
    A(3, false),
    A(3, false),
    C(POSITION, false, 1),
    A(14, false),
    N(6, false),
];
const UCF_SPEC: &[Spec] = &[
    A(14, true),
    C(GROUP, false, 1),
    C(GROUP, false, 1),
    A(3, true),
    A(3, false),
    A(3, false),
    C(POSITION, false, 1),
    A(14, false),
    N(6, false),
];
const UCM_SPEC: &[Spec] = &[
    A(14, false),
    C(IDENT, false, 1),
    A(3, true),
    A(3, false),
    A(3, false),
    C(POSITION, false, 1),
    A(35, false),
    C(PACKAGE, false, 99),
    A(14, false),
    N(6, false),
];
const UCS_SPEC: &[Spec] = &[N(6, true), A(3, false)];
const UCD_SPEC: &[Spec] = &[A(3, true), C(POSITION, true, 1)];

fn validate_spec(components: &[Component<'_>], rules: &[Spec]) -> bool {
    components.len() <= rules.len()
        && rules.iter().enumerate().all(|(index, rule)| {
            let value = components.get(index).map_or("", |part| part.value.as_ref());
            match rule {
                A(max, required) => {
                    (!*required || !value.is_empty()) && value.chars().count() <= *max
                }
                N(max, required) if value.is_empty() => !*required && *max != 0,
                N(max, _) => {
                    decimal(value).is_some()
                        && value.bytes().filter(u8::is_ascii_digit).count() <= *max
                }
                C(_, _, _) => false,
            }
        })
}

fn conformance(segment: &Segment<'_>, specs: &[Spec]) -> bool {
    segment.elements.len() <= specs.len()
        && specs.iter().enumerate().all(|(index, spec)| {
            let rows = segment
                .elements
                .get(index)
                .map(Vec::as_slice)
                .unwrap_or_default();
            match spec {
                C(rules, required, repeats) => {
                    rows.len() <= *repeats
                        && (!*required || !rows.is_empty())
                        && rows.iter().all(|row| {
                            if row.iter().all(|part| part.value.is_empty()) {
                                !*required && row.len() <= rules.len()
                            } else {
                                validate_spec(row, rules)
                            }
                        })
                }
                _ => {
                    rows.len() <= 1
                        && validate_spec(
                            rows.first().map(Vec::as_slice).unwrap_or_default(),
                            &[*spec],
                        )
                }
            }
        })
}

fn error_code(tag: &str, code: Option<&str>) -> Result<(), Failure> {
    let Some(code) = code else {
        return Ok(());
    };
    let common = ["12", "13", "14", "15", "16", "18", "21", "22"].contains(&code);
    let id = ["17", "25", "26", "28", "29", "37", "39", "40", "45"].contains(&code);
    let enabled = common
        || match tag {
            "UCI" => id || ["2", "7", "20", "23", "24", "30", "32", "33", "46"].contains(&code),
            "UCF" => id || ["24", "30", "32", "33", "47"].contains(&code),
            "UCM" => id || ["35", "47"].contains(&code),
            "UCS" => ["35", "36", "45"].contains(&code),
            "UCD" => ["35", "37", "39", "40"].contains(&code),
            _ => false,
        };
    enabled.then_some(()).ok_or(Failure::Code)
}

fn response(segment: &Segment<'_>) -> Result<(), Failure> {
    let tag = segment.tag.as_ref();
    let value = |index: usize| {
        parts(segment, index)
            .next()
            .filter(|value| !value.is_empty())
    };
    let position = match tag {
        "UCI" | "UCF" => Some(6),
        "UCM" => Some(5),
        "UCD" => Some(1),
        _ => None,
    };
    if let Some(position) = position {
        let values: Vec<_> = parts(segment, position).collect();
        if values.iter().any(|value| {
            !value.is_empty()
                && (!value.bytes().all(|byte| byte.is_ascii_digit())
                    || value.parse::<u32>().ok() == Some(0))
        }) || matches!(values.as_slice(), [_, n, m] if !n.is_empty() && !m.is_empty())
        {
            return Err(Failure::Field);
        }
    }
    match tag {
        "UCS" => {
            if segment
                .simple(0)
                .ok()
                .and_then(|value| value.parse::<u32>().ok())
                .is_none_or(|value| value == 0)
            {
                return Err(Failure::Field);
            }
            error_code(tag, value(1))
        }
        "UCD" => error_code(tag, value(0)),
        _ => {
            let action = if tag == "UCM" { 2 } else { 3 };
            let security = if tag == "UCM" { 8 } else { 7 };
            let action_value = value(action);
            let error = value(action + 1);
            let target = value(action + 2);
            if !(matches!(action_value, Some("4" | "7"))
                || tag == "UCI" && action_value == Some("8"))
            {
                return Err(Failure::Code);
            }
            let security_tag = target.is_some_and(|target| {
                ["USA", "USC", "USD", "USH", "USR", "UST", "USU"].contains(&target)
            });
            let local_tags: &[&str] = match tag {
                "UCI" => &["UNA", "UNB", "UNZ"],
                "UCF" => &["UNG", "UNE"],
                _ => &["UNH", "UNT", "UNO", "UNP"],
            };
            if target.is_some_and(|target| {
                error.is_none() || (!security_tag && !local_tags.contains(&target))
            }) || value(action + 3).is_some() && target.is_none()
                || value(security).is_some() != security_tag
                || value(security + 1).is_some() != security_tag
            {
                return Err(Failure::Field);
            }
            if tag == "UCM" {
                let [reference, identifier, pack, pack_ids] =
                    [0, 1, 6, 7].map(|index| value(index).is_some());
                if reference == pack || reference != identifier || pack != pack_ids {
                    return Err(Failure::Field);
                }
            }
            error_code(tag, error)
        }
    }
}

pub(super) fn contrl(message: &Message<'_>) -> Result<(), Failure> {
    if message.identifier[1..4] != ["4", "1", "UN"] {
        return Err(Failure::Version);
    }
    let grouped = message.body.iter().any(|segment| segment.tag == "UCF");
    let [first, reports @ ..] = message.body.as_slice() else {
        return Err(Failure::Structure);
    };
    if first.tag != "UCI" {
        return Err(Failure::Structure);
    }
    let mut message_active = false;
    let mut group_active = !grouped;
    let mut errors = 0;
    let mut fields = 0;
    for segment in reports {
        match segment.tag.as_ref() {
            "UCF" if grouped => {
                group_active = true;
                message_active = false;
                errors = 0;
                fields = 0;
            }
            "UCM" if group_active => {
                message_active = true;
                errors = 0;
                fields = 0;
            }
            "UCS" if message_active && errors < 999 => {
                errors += 1;
                fields = 0;
            }
            "UCD" if errors != 0 && fields < 99 => fields += 1,
            _ => return Err(Failure::Structure),
        }
    }
    for segment in &message.body {
        let specs = match segment.tag.as_ref() {
            "UCI" => UCI_SPEC,
            "UCF" => UCF_SPEC,
            "UCM" => UCM_SPEC,
            "UCS" => UCS_SPEC,
            "UCD" => UCD_SPEC,
            _ => return Err(Failure::Structure),
        };
        if !conformance(segment, specs) {
            return Err(Failure::Field);
        }
    }
    if first.simple(3) == Ok("8")
        && (!reports.is_empty()
            || (4..first.elements.len()).any(|index| {
                parts(first, index)
                    .next()
                    .is_some_and(|value| !value.is_empty())
            }))
    {
        return Err(Failure::Structure);
    }
    for segment in &message.body {
        response(segment)?;
    }
    Ok(())
}
