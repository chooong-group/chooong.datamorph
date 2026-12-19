//! Lossless JSON decoding for one bounded text record or CSV cell.

use std::borrow::Cow;
use std::fmt;

use indexmap::IndexMap;
use memchr::memchr2;

use crate::json_structure::JsonStructureBudget;

const MAX_NATIVE_DEPTH: usize = 128;

#[derive(Debug, PartialEq)]
pub enum JsonValue<'a> {
    Null,
    Boolean(bool),
    String(Cow<'a, str>),
    Number(JsonNumber<'a>),
    Array(Vec<JsonValue<'a>>),
    Object(IndexMap<Cow<'a, str>, JsonValue<'a>>),
}

#[derive(Debug, PartialEq, Eq)]
pub struct JsonNumber<'a> {
    pub text: &'a str,
    pub integer: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum JsonErrorKind {
    Syntax,
    InvalidString,
    DuplicateKey,
    StructureLimit,
    NativeDepth,
}

#[derive(Debug, PartialEq, Eq)]
pub struct JsonDecodeError {
    pub kind: JsonErrorKind,
    pub byte_offset: usize,
}

impl fmt::Display for JsonDecodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            JsonErrorKind::Syntax => write!(formatter, "invalid JSON at byte {}", self.byte_offset),
            JsonErrorKind::InvalidString => write!(
                formatter,
                "invalid JSON string at byte {}",
                self.byte_offset
            ),
            JsonErrorKind::DuplicateKey => formatter.write_str("duplicate key"),
            JsonErrorKind::StructureLimit => {
                formatter.write_str("JSON structure exceeds its depth or node budget")
            }
            JsonErrorKind::NativeDepth => {
                formatter.write_str("JSON exceeds the native decoder's recursion limit")
            }
        }
    }
}

impl std::error::Error for JsonDecodeError {}

pub fn decode(
    data: &str,
    max_depth: usize,
    max_nodes: usize,
) -> Result<JsonValue<'_>, JsonDecodeError> {
    let mut parser = Parser {
        remaining: data,
        length: data.len(),
        budget: JsonStructureBudget::new(max_depth, max_nodes),
    };
    let value = parser.value(0)?;
    if !json_space(parser.remaining).is_empty() {
        parser.remaining = json_space(parser.remaining);
        return Err(parser.error(JsonErrorKind::Syntax));
    }
    Ok(value)
}

pub(crate) fn json_space(data: &str) -> &str {
    data.trim_start_matches([' ', '\t', '\n', '\r'])
}

pub(crate) fn json_string(data: &str) -> Option<(Cow<'_, str>, &str)> {
    let body = data.strip_prefix('"')?;
    let index = memchr2(b'"', b'\\', body.as_bytes())?;
    let (value, tail) = body.split_at(index);
    if let Some(tail) = tail.strip_prefix('"') {
        return (!value.bytes().any(|byte| byte < 0x20)).then_some((Cow::Borrowed(value), tail));
    }
    let mut stream = serde_json::Deserializer::from_str(data).into_iter::<String>();
    let value = stream.next()?.ok()?;
    Some((Cow::Owned(value), &data[stream.byte_offset()..]))
}

struct Parser<'a> {
    remaining: &'a str,
    length: usize,
    budget: JsonStructureBudget,
}

impl<'a> Parser<'a> {
    fn value(&mut self, depth: usize) -> Result<JsonValue<'a>, JsonDecodeError> {
        self.remaining = json_space(self.remaining);
        if !self.budget.visit(depth) {
            return Err(self.error(JsonErrorKind::StructureLimit));
        }
        if depth > MAX_NATIVE_DEPTH {
            return Err(self.error(JsonErrorKind::NativeDepth));
        }
        match self.remaining.as_bytes().first() {
            Some(b'[') => self.array(depth),
            Some(b'{') => self.object(depth),
            Some(b'"') => self.string().map(JsonValue::String),
            Some(b'-' | b'0'..=b'9') => self.number().map(JsonValue::Number),
            Some(b'n') if self.consume("null") => Ok(JsonValue::Null),
            Some(b't') if self.consume("true") => Ok(JsonValue::Boolean(true)),
            Some(b'f') if self.consume("false") => Ok(JsonValue::Boolean(false)),
            _ => Err(self.error(JsonErrorKind::Syntax)),
        }
    }

    fn array(&mut self, depth: usize) -> Result<JsonValue<'a>, JsonDecodeError> {
        self.remaining = &self.remaining[1..];
        let mut values = Vec::new();
        if !self.consume("]") {
            loop {
                values.push(self.value(depth + 1)?);
                if self.consume("]") {
                    break;
                }
                self.require(",")?;
            }
        }
        Ok(JsonValue::Array(values))
    }

    fn object(&mut self, depth: usize) -> Result<JsonValue<'a>, JsonDecodeError> {
        self.remaining = &self.remaining[1..];
        let mut members = IndexMap::new();
        if !self.consume("}") {
            loop {
                let key = self.string()?;
                self.require(":")?;
                let value = self.value(depth + 1)?;
                if members.insert(key, value).is_some() {
                    return Err(self.error(JsonErrorKind::DuplicateKey));
                }
                if self.consume("}") {
                    break;
                }
                self.require(",")?;
            }
        }
        Ok(JsonValue::Object(members))
    }

    fn string(&mut self) -> Result<Cow<'a, str>, JsonDecodeError> {
        self.remaining = json_space(self.remaining);
        match json_string(self.remaining) {
            Some((text, remaining)) => {
                self.remaining = remaining;
                Ok(text)
            }
            None => Err(self.error(JsonErrorKind::InvalidString)),
        }
    }

    fn number(&mut self) -> Result<JsonNumber<'a>, JsonDecodeError> {
        let start = self.remaining;
        if let Some(tail) = self.remaining.strip_prefix('-') {
            self.remaining = tail;
        }
        if let Some(tail) = self.remaining.strip_prefix('0') {
            self.remaining = tail;
        } else {
            self.take_digits()?;
        }
        let mut integer = true;
        if let Some(tail) = self.remaining.strip_prefix('.') {
            integer = false;
            self.remaining = tail;
            self.take_digits()?;
        }
        if let Some(tail) = self.remaining.strip_prefix(['e', 'E']) {
            integer = false;
            self.remaining = tail.strip_prefix(['+', '-']).unwrap_or(tail);
            self.take_digits()?;
        }
        let size = start.len() - self.remaining.len();
        Ok(JsonNumber {
            text: &start[..size],
            integer,
        })
    }

    fn take_digits(&mut self) -> Result<(), JsonDecodeError> {
        let count = self
            .remaining
            .bytes()
            .take_while(u8::is_ascii_digit)
            .count();
        if count == 0 {
            return Err(self.error(JsonErrorKind::Syntax));
        }
        self.remaining = &self.remaining[count..];
        Ok(())
    }

    fn consume(&mut self, token: &str) -> bool {
        self.remaining = json_space(self.remaining);
        let Some(tail) = self.remaining.strip_prefix(token) else {
            return false;
        };
        self.remaining = tail;
        true
    }

    fn require(&mut self, token: &str) -> Result<(), JsonDecodeError> {
        if self.consume(token) {
            return Ok(());
        }
        Err(self.error(JsonErrorKind::Syntax))
    }

    fn error(&self, kind: JsonErrorKind) -> JsonDecodeError {
        JsonDecodeError {
            kind,
            byte_offset: self.length - self.remaining.len(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_object_order_and_raw_number_text() {
        let data = r#"{"large":340282366920938463463374607431768211456,"nested":[null,"\uD83D\uDE00",-1.2300e+4]}"#;
        let JsonValue::Object(object) = decode(data, 2, 6).unwrap() else {
            panic!("expected object");
        };
        assert_eq!(
            object.keys().map(AsRef::as_ref).collect::<Vec<&str>>(),
            ["large", "nested"]
        );
        assert!(matches!(
            object["large"],
            JsonValue::Number(JsonNumber {
                text: "340282366920938463463374607431768211456",
                integer: true
            })
        ));
        assert!(
            matches!(&object["nested"], JsonValue::Array(values) if values == &[JsonValue::Null, JsonValue::String("😀".into()), JsonValue::Number(JsonNumber { text: "-1.2300e+4", integer: false })])
        );
        assert!(matches!(
            decode(data, 1, 6),
            Err(JsonDecodeError {
                kind: JsonErrorKind::StructureLimit,
                ..
            })
        ));
        assert!(decode(r#"{"nested":[]}"#, 1, 2).is_ok());
        assert!(matches!(
            decode(r#"{"x":0,"\u0078":1}"#, 2, 6),
            Err(JsonDecodeError {
                kind: JsonErrorKind::DuplicateKey,
                ..
            })
        ));
    }
}
