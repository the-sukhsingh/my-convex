//! Data-only schema language shared with the TypeScript descriptor format.
use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::{Map, Value};

use crate::{AnalyticsError, model::validate_identifier};

pub(crate) const MAX_SCHEMA_BYTES: usize = 262_144;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    tables: Tables,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tables {
    events: EventTable,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EventTable {
    kind: String,
    events: BTreeMap<String, Value>,
}

pub(crate) struct SchemaDefinition {
    events: BTreeMap<String, Node>,
}

enum Node {
    String,
    Number,
    Boolean,
    Null,
    Timestamp,
    Int64,
    Literal(Value),
    Optional(Box<Node>),
    Array(Box<Node>),
    Object(BTreeMap<String, Node>),
    Union(Vec<Node>),
}

fn invalid() -> AnalyticsError {
    AnalyticsError::InvalidInput("invalid or unsupported schema descriptor".into())
}

impl SchemaDefinition {
    pub(crate) fn parse(value: &Value) -> Result<Self, AnalyticsError> {
        // Check the generic tree before serialization/deserialization/recursive AST
        // parsing, including for trusted callers constructing Value directly.
        let mut pending = vec![(value, 0)];
        let mut values = 0;
        while let Some((value, depth)) = pending.pop() {
            values += 1;
            if depth > 80 || values > 16_384 {
                return Err(invalid());
            }
            match value {
                Value::Array(items) => pending.extend(items.iter().map(|v| (v, depth + 1))),
                Value::Object(fields) => pending.extend(fields.values().map(|v| (v, depth + 1))),
                _ => {}
            }
        }
        if serde_json::to_vec(value)?.len() > MAX_SCHEMA_BYTES {
            return Err(invalid());
        }
        let manifest: Manifest = serde_json::from_value(value.clone()).map_err(|_| invalid())?;
        if manifest.version != 1
            || manifest.tables.events.kind != "immutable-events"
            || manifest.tables.events.events.is_empty()
            || manifest.tables.events.events.len() > 256
        {
            return Err(invalid());
        }
        let mut budget = 4096;
        let mut events = BTreeMap::new();
        for (name, value) in manifest.tables.events.events {
            validate_identifier("schema event name", &name)?;
            let node = Node::parse(&value, 0, &mut budget)?;
            if !matches!(node, Node::Object(_)) {
                return Err(invalid());
            }
            events.insert(name, node);
        }
        Ok(Self { events })
    }

    pub(crate) fn accepts(
        &self,
        event: &str,
        properties: &Value,
        budget: &mut usize,
    ) -> Result<bool, AnalyticsError> {
        match self.events.get(event) {
            Some(node) => node.accepts(Some(properties), budget),
            None => Ok(false),
        }
    }
}

fn fields<'a>(
    value: &'a Value,
    expected: &[&str],
) -> Result<&'a Map<String, Value>, AnalyticsError> {
    let object = value.as_object().ok_or_else(invalid)?;
    if object.len() != expected.len() || expected.iter().any(|key| !object.contains_key(*key)) {
        return Err(invalid());
    }
    Ok(object)
}

impl Node {
    fn parse(value: &Value, depth: usize, budget: &mut usize) -> Result<Self, AnalyticsError> {
        if depth > 32 || *budget == 0 {
            return Err(invalid());
        }
        *budget -= 1;
        let kind = value
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(invalid)?;
        match kind {
            "Unicode string"
            | "finite number"
            | "boolean"
            | "null"
            | "UTC millisecond timestamp"
            | "signed int64 bigint" => {
                fields(value, &["type"])?;
                Ok(match kind {
                    "Unicode string" => Self::String,
                    "finite number" => Self::Number,
                    "boolean" => Self::Boolean,
                    "null" => Self::Null,
                    "UTC millisecond timestamp" => Self::Timestamp,
                    _ => Self::Int64,
                })
            }
            "literal" => {
                let object = fields(value, &["type", "value"])?;
                if object["value"].is_array() || object["value"].is_object() {
                    return Err(invalid());
                }
                Ok(Self::Literal(object["value"].clone()))
            }
            "optional" | "array" => {
                let object = fields(value, &["type", "value"])?;
                let inner = Box::new(Self::parse(&object["value"], depth + 1, budget)?);
                Ok(if kind == "optional" {
                    Self::Optional(inner)
                } else {
                    Self::Array(inner)
                })
            }
            "object" => {
                let object = fields(value, &["type", "fields"])?;
                let shape = object["fields"].as_object().ok_or_else(invalid)?;
                let mut parsed = BTreeMap::new();
                for (name, value) in shape {
                    parsed.insert(name.clone(), Self::parse(value, depth + 1, budget)?);
                }
                Ok(Self::Object(parsed))
            }
            "union" => {
                let object = fields(value, &["type", "values"])?;
                let values = object["values"].as_array().ok_or_else(invalid)?;
                if values.is_empty() {
                    return Err(invalid());
                }
                Ok(Self::Union(
                    values
                        .iter()
                        .map(|value| Self::parse(value, depth + 1, budget))
                        .collect::<Result<_, _>>()?,
                ))
            }
            _ => Err(invalid()),
        }
    }

    fn accepts(&self, value: Option<&Value>, budget: &mut usize) -> Result<bool, AnalyticsError> {
        if *budget == 0 {
            return Err(AnalyticsError::SchemaLimit(
                "schema validation exceeded its work budget".into(),
            ));
        }
        *budget -= 1;
        let Some(value) = value else {
            return match self {
                Self::Optional(_) => Ok(true),
                Self::Union(nodes) => {
                    for node in nodes {
                        if node.accepts(None, budget)? {
                            return Ok(true);
                        }
                    }
                    Ok(false)
                }
                _ => Ok(false),
            };
        };
        Ok(match self {
            Self::String => value.is_string(),
            Self::Number => value.as_f64().is_some_and(f64::is_finite),
            Self::Boolean => value.is_boolean(),
            Self::Null => value.is_null(),
            Self::Timestamp => value
                .as_f64()
                .is_some_and(|n| n.fract() == 0.0 && (0.0..=253_402_300_799_999.0).contains(&n)),
            Self::Int64 => value
                .as_str()
                .is_some_and(|text| text.parse::<i64>().is_ok_and(|n| n.to_string() == text)),
            Self::Literal(expected) => {
                expected == value
                    || (expected.is_number()
                        && value.is_number()
                        && expected.as_f64() == value.as_f64())
            }
            Self::Optional(inner) => inner.accepts(Some(value), budget)?,
            Self::Array(inner) => {
                let Some(values) = value.as_array().filter(|a| a.len() <= 10_000) else {
                    return Ok(false);
                };
                for value in values {
                    if !inner.accepts(Some(value), budget)? {
                        return Ok(false);
                    }
                }
                true
            }
            Self::Object(shape) => {
                let Some(object) = value.as_object() else {
                    return Ok(false);
                };
                if object.keys().any(|name| !shape.contains_key(name)) {
                    return Ok(false);
                }
                for (name, node) in shape {
                    if !node.accepts(object.get(name), budget)? {
                        return Ok(false);
                    }
                }
                true
            }
            Self::Union(nodes) => {
                for node in nodes {
                    if node.accepts(Some(value), budget)? {
                        return Ok(true);
                    }
                }
                false
            }
        })
    }
}
