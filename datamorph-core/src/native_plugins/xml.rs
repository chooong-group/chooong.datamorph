use std::collections::{HashSet, VecDeque};

use polars_arrow::array::{ListArray, MutablePrimitiveArray};
use polars_arrow::bitmap::{Bitmap, MutableBitmap};
use polars_arrow::offset::Offsets;
use roxmltree::{Document, Node, ParsingOptions};
use serde::Deserialize;

use super::*;
use crate::{
    numeric_text::FixedPoint,
    ubl::{self, CAC, CBC, Catalog, Library, Schema},
};

const MAX_BYTES: usize = 65_536;
const MAX_DEPTH: usize = 32;
const MAX_ELEMENTS: usize = 4096;
const MAX_LINES: usize = 500;
const DOCUMENT: Roles = &[("document", Some(ArrowDataType::Utf8View))];

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Profile {
    #[serde(rename = "ubl_order_2_1")]
    UblOrder2_1,
    #[serde(rename = "ubl_2_1")]
    Ubl2_1,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    profile: Profile,
    #[serde(default = "max_bytes")]
    max_document_bytes: usize,
    #[serde(default = "max_depth")]
    max_depth: usize,
    #[serde(default = "max_elements")]
    max_elements: usize,
    #[serde(default = "max_lines")]
    max_lines: usize,
}

const fn max_bytes() -> usize {
    MAX_BYTES
}
const fn max_depth() -> usize {
    MAX_DEPTH
}
const fn max_elements() -> usize {
    MAX_ELEMENTS
}
const fn max_lines() -> usize {
    MAX_LINES
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Issue {
    Syntax,
    Profile,
    Schema,
    Limit,
    Required,
    Ambiguous,
}

impl Issue {
    fn issue(self, mask: BooleanArray) -> NativeIssue {
        let (code, message) = match self {
            Self::Syntax => (
                "XML_SYNTAX_INVALID",
                "XML document is malformed or contains a forbidden declaration",
            ),
            Self::Profile => (
                "XML_PROFILE_MISMATCH",
                "XML root, namespace or UBL version does not match the profile",
            ),
            Self::Schema => (
                "XML_SCHEMA_INVALID",
                "XML document does not conform to the configured UBL schema",
            ),
            Self::Limit => (
                "XML_LIMIT_EXCEEDED",
                "XML document exceeds a profile size or structure limit",
            ),
            Self::Required => (
                "XML_FIELD_REQUIRED",
                "A required XML extraction field is missing or blank",
            ),
            Self::Ambiguous => (
                "XML_FIELD_AMBIGUOUS",
                "An XML extraction field or order line ID is repeated",
            ),
        };
        NativeIssue {
            mask,
            code: Cow::Borrowed(code),
            message: Cow::Borrowed(message),
            field: None,
            raw_value_field: None,
            raw_values: None,
        }
    }
}

struct Line {
    id: String,
    seller_item: String,
    quantity: i128,
    unit: Option<String>,
}

struct Order {
    id: String,
    date: i32,
    lines: Vec<Line>,
}

fn children<'a, 'input>(
    node: Node<'a, 'input>,
    namespace: &'static str,
    tag: &'static str,
) -> impl Iterator<Item = Node<'a, 'input>> {
    node.children()
        .filter(move |child| child.has_tag_name((namespace, tag)))
}

fn required<'a, 'input>(
    node: Node<'a, 'input>,
    namespace: &'static str,
    tag: &'static str,
) -> Result<Node<'a, 'input>, Issue> {
    let mut matching = children(node, namespace, tag);
    let first = matching.next().ok_or(Issue::Required)?;
    if matching.next().is_some() {
        return Err(Issue::Ambiguous);
    }
    Ok(first)
}

fn node_text(node: Node<'_, '_>) -> String {
    // Match lxml's text before the first child element after comments and
    // processing instructions have been removed.
    node.children()
        .take_while(|child| !child.is_element())
        .filter(|child| child.is_text())
        .filter_map(|child| child.text())
        .collect()
}

fn text(node: Node<'_, '_>) -> Result<String, Issue> {
    let value = node_text(node);
    if value
        .trim_matches(crate::config::is_config_whitespace)
        .is_empty()
    {
        return Err(Issue::Required);
    }
    Ok(value)
}

fn identifier(node: Node<'_, '_>) -> Result<String, Issue> {
    let value = text(node)?;
    if value.chars().take(101).count() > 100
        || value.trim_matches(crate::config::is_config_whitespace) != value
    {
        return Err(Issue::Schema);
    }
    Ok(value)
}

fn line(node: Node<'_, '_>) -> Result<Line, Issue> {
    let item_line = required(node, CAC, "LineItem")?;
    let id = identifier(required(item_line, CBC, "ID")?)?;
    let quantity_node = required(item_line, CBC, "Quantity")?;
    let amount = text(quantity_node)?;
    let (whole, fraction) = amount.split_once('.').unwrap_or((&amount, ""));
    let digits = |part: &str| part.bytes().all(|byte| byte.is_ascii_digit());
    if whole.len() > 15 || !digits(whole) || fraction.len() > 3 || !digits(fraction) {
        return Err(Issue::Schema);
    }
    let quantity = FixedPoint::parse(&amount, 18, 3, false)
        .ok()
        .and_then(|value| value.coefficient(3))
        .filter(|&value| value > 0)
        .ok_or(Issue::Schema)?;
    let unit = quantity_node.attribute("unitCode");
    if unit.is_some_and(|unit| {
        !(1..=3).contains(&unit.len())
            || !unit
                .bytes()
                .all(|byte| byte.is_ascii_digit() || byte.is_ascii_uppercase())
    }) {
        return Err(Issue::Schema);
    }
    let item = required(item_line, CAC, "Item")?;
    let seller = required(item, CAC, "SellersItemIdentification")?;
    let seller_item = identifier(required(seller, CBC, "ID")?)?;
    Ok(Line {
        id,
        seller_item,
        quantity,
        unit: unit.map(str::to_owned),
    })
}

fn order(root: Node<'_, '_>) -> Result<Order, Issue> {
    let id = identifier(required(root, CBC, "ID")?)?;
    let date = text(required(root, CBC, "IssueDate")?)?;
    let date = temporal::parse_date(&date)
        .ok()
        .and_then(|days| i32::try_from(days).ok())
        .ok_or(Issue::Schema)?;
    let lines = children(root, CAC, "OrderLine")
        .map(line)
        .collect::<Result<Vec<_>, _>>()?;
    if lines.is_empty() {
        return Err(Issue::Required);
    }
    let mut ids = HashSet::with_capacity(lines.len());
    if lines.iter().any(|line| !ids.insert(line.id.as_str())) {
        return Err(Issue::Ambiguous);
    }
    Ok(Order { id, date, lines })
}

struct Bound {
    catalog: Catalog,
    library: &'static Library,
    params: Params,
    extract: bool,
}

impl Bound {
    fn new(params: Params, extract: bool) -> Result<Self, NativePluginError> {
        if !(1..=MAX_BYTES).contains(&params.max_document_bytes)
            || !(1..=MAX_DEPTH).contains(&params.max_depth)
            || !(1..=MAX_ELEMENTS).contains(&params.max_elements)
            || !(1..=MAX_LINES).contains(&params.max_lines)
            || extract && matches!(params.profile, Profile::Ubl2_1)
        {
            return Err(NativePluginError::InvalidParameters);
        }
        let library = Library::load().map_err(execution)?;
        let catalog = Catalog::new().map_err(execution)?;
        if matches!(params.profile, Profile::UblOrder2_1) {
            catalog.schema(library, ubl::ORDER).map_err(execution)?;
        }
        Ok(Self {
            catalog,
            library,
            params,
            extract,
        })
    }

    fn process(
        &self,
        document: &str,
        cache: &mut VecDeque<(String, Schema<'static>)>,
    ) -> Result<Result<Option<Order>, Issue>, NativePluginError> {
        if document.len() > self.params.max_document_bytes {
            return Ok(Err(Issue::Limit));
        }
        let options = ParsingOptions {
            allow_dtd: false,
            ..ParsingOptions::default()
        };
        let parsed = match Document::parse_with_options(document, options) {
            Ok(parsed) => parsed,
            Err(_) => return Ok(Err(Issue::Syntax)),
        };
        let root = parsed.root_element();
        if children(root, CBC, "UBLVersionID")
            .next()
            .is_some_and(|version| node_text(version) != "2.1")
        {
            return Ok(Err(Issue::Profile));
        }
        for (index, node) in root.descendants().filter(Node::is_element).enumerate() {
            if index >= self.params.max_elements
                || node.ancestors().take(self.params.max_depth + 2).count()
                    > self.params.max_depth + 1
            {
                return Ok(Err(Issue::Limit));
            }
        }
        if children(root, CAC, "OrderLine")
            .take(self.params.max_lines + 1)
            .count()
            > self.params.max_lines
        {
            return Ok(Err(Issue::Limit));
        }
        let tag = root.tag_name();
        let name = tag.name();
        if !self.catalog.contains(name, tag.namespace())
            || matches!(self.params.profile, Profile::UblOrder2_1) && name != ubl::ORDER
        {
            return Ok(Err(Issue::Profile));
        }
        let result = if self.extract {
            match order(root) {
                Ok(order) => Some(order),
                Err(issue) => return Ok(Err(issue)),
            }
        } else {
            None
        };
        let schema = if let Some(index) = cache.iter().position(|(tag, _)| tag == name) {
            cache.remove(index).expect("schema index is present")
        } else {
            let schema = self.catalog.schema(self.library, name).map_err(execution)?;
            (name.to_owned(), schema)
        };
        let valid = schema.1.valid(document).map_err(execution)?;
        cache.push_front(schema);
        cache.truncate(8);
        Ok(if valid {
            Ok(result)
        } else {
            Err(Issue::Schema)
        })
    }

    fn apply(&self, inputs: &[Input<'_>]) -> Result<NativeResult, NativePluginError> {
        let source = inputs[0].array::<Utf8ViewArray>()?;
        let mut cache = VecDeque::new();
        let mut results = Vec::with_capacity(source.len());
        let mut masks = [
            Issue::Syntax,
            Issue::Profile,
            Issue::Schema,
            Issue::Limit,
            Issue::Required,
            Issue::Ambiguous,
        ]
        .map(|code| (code, MutableBooleanArray::with_capacity(source.len())));
        for document in source.iter() {
            let result = document
                .map(|document| self.process(document, &mut cache))
                .transpose()?;
            for (code, mask) in &mut masks {
                mask.push_value(
                    result
                        .as_ref()
                        .is_some_and(|result| result.as_ref().err() == Some(code)),
                );
            }
            results.push(result.and_then(Result::ok));
        }
        let value = if self.extract {
            Box::new(order_batch(results.into_iter().map(Option::flatten))?) as Box<dyn Array>
        } else {
            let valid = results.iter().map(Option::is_some).collect();
            source.with_validity(Some(valid))
        };
        let issues = masks
            .into_iter()
            .take(if self.extract { 6 } else { 4 })
            .map(|(code, mask)| code.issue(mask.into()))
            .collect();
        Ok(NativeResult { value, issues })
    }
}

fn structure(
    names: &[&str],
    arrays: Vec<Box<dyn Array>>,
    len: usize,
    validity: Option<Bitmap>,
) -> StructArray {
    let fields = names
        .iter()
        .zip(&arrays)
        .map(|(name, array)| Field::new((*name).into(), array.dtype().clone(), true))
        .collect();
    StructArray::new(ArrowDataType::Struct(fields), len, arrays, validity)
}

fn order_batch(
    orders: impl ExactSizeIterator<Item = Option<Order>>,
) -> Result<StructArray, NativePluginError> {
    let len = orders.len();
    let mut ids = MutableBinaryViewArray::<str>::with_capacity(len);
    let mut dates = MutablePrimitiveArray::<i32>::with_capacity_from(len, ArrowDataType::Date32);
    let mut offsets = Offsets::<i64>::with_capacity(len);
    let mut valid = MutableBitmap::with_capacity(len);
    let mut line_ids = MutableBinaryViewArray::<str>::new();
    let mut sellers = MutableBinaryViewArray::<str>::new();
    let mut quantities = Vec::new();
    let mut units = MutableBinaryViewArray::<str>::new();
    for order in orders {
        valid.push(order.is_some());
        ids.push(order.as_ref().map(|order| order.id.as_str()));
        dates.push(order.as_ref().map(|order| order.date));
        let lines = order.map_or_else(Vec::new, |order| order.lines);
        offsets.try_push(lines.len()).map_err(execution)?;
        for line in lines {
            line_ids.push_value(line.id);
            sellers.push_value(line.seller_item);
            quantities.push(line.quantity);
            units.push(line.unit);
        }
    }
    let count = quantities.len();
    let lines = structure(
        &["line_id", "seller_item_id", "quantity", "unit"],
        vec![
            Box::new(Utf8ViewArray::from(line_ids)),
            Box::new(Utf8ViewArray::from(sellers)),
            Box::new(PrimitiveArray::from_vec(quantities).to(ArrowDataType::Decimal(18, 3))),
            Box::new(Utf8ViewArray::from(units)),
        ],
        count,
        None,
    );
    let validity: Bitmap = valid.into();
    let dtype = ArrowDataType::LargeList(Box::new(Field::new(
        "item".into(),
        lines.dtype().clone(),
        true,
    )));
    let lines = ListArray::<i64>::new(
        dtype,
        offsets.into(),
        Box::new(lines),
        Some(validity.clone()),
    );
    Ok(structure(
        &["order_id", "issue_date", "lines"],
        vec![
            Box::new(Utf8ViewArray::from(ids)),
            Box::new(PrimitiveArray::from(dates)),
            Box::new(lines),
        ],
        len,
        Some(validity),
    ))
}

pub(super) fn register(registry: &mut PluginRegistry<&'static str, Plugin>) {
    for (id, extract) in [
        ("industry.xml.validate", false),
        ("industry.xml.extract", true),
    ] {
        super::register(
            registry,
            id,
            DOCUMENT,
            super::IssueMode::Declared,
            move |params: Params| {
                let operation = Bound::new(params, extract)?;
                Ok(move |inputs: &[Input<'_>]| operation.apply(inputs))
            },
        );
    }
}
