//! Declarative JSON Schema subset mapped onto [`yacordis::Schema`].

use std::collections::HashSet;

use serde_json::Value;
use yacordis::Schema;

use crate::error::IpcError;

/// Parse a declarative JSON Schema object into a [`yacordis::Schema`].
///
/// Supported keywords: `type` (`any`, `boolean`, `string`, `number`,
/// `integer`, `array`, `object`), `enum`, `minLength`, `maxLength`, `minimum`,
/// `maximum`, `items`, `minItems`, `maxItems`, `properties`, `required`,
/// `default`, and `additionalProperties`.
pub fn parse_schema(doc: &Value) -> Result<Schema, IpcError> {
    let obj = doc
        .as_object()
        .ok_or_else(|| IpcError::Protocol("schema must be a JSON object".to_owned()))?;

    if let Some(enum_val) = obj.get("enum") {
        let values = enum_val
            .as_array()
            .ok_or_else(|| IpcError::Protocol("schema `enum` must be an array".to_owned()))?;
        return Ok(Schema::enum_of(values.iter().cloned()));
    }

    let ty = match obj.get("type") {
        None | Some(Value::Null) => "any",
        Some(Value::String(s)) => s.as_str(),
        Some(_) => {
            return Err(IpcError::Protocol(
                "schema `type` must be a string".to_owned(),
            ));
        }
    };

    match ty {
        "any" => Ok(Schema::any()),
        "boolean" => Ok(Schema::bool_()),
        "string" => {
            let mut schema = Schema::string();
            if let Some(min) = optional_usize(obj.get("minLength"), "minLength")? {
                schema = schema.min(min);
            }
            if let Some(max) = optional_usize(obj.get("maxLength"), "maxLength")? {
                schema = schema.max(max);
            }
            Ok(schema)
        }
        "number" => {
            let mut schema = Schema::number();
            if let Some(min) = optional_f64(obj.get("minimum"), "minimum")? {
                schema = schema.at_least(min);
            }
            if let Some(max) = optional_f64(obj.get("maximum"), "maximum")? {
                schema = schema.at_most(max);
            }
            Ok(schema)
        }
        "integer" => {
            let mut schema = Schema::integer();
            if let Some(min) = optional_f64(obj.get("minimum"), "minimum")? {
                schema = schema.at_least(min);
            }
            if let Some(max) = optional_f64(obj.get("maximum"), "maximum")? {
                schema = schema.at_most(max);
            }
            Ok(schema)
        }
        "array" => {
            let item = match obj.get("items") {
                None | Some(Value::Null) => Schema::any(),
                Some(items_val) => parse_schema(items_val)?,
            };
            let mut schema = Schema::array(item);
            if let Some(min) = optional_usize(obj.get("minItems"), "minItems")? {
                schema = schema.min(min);
            }
            if let Some(max) = optional_usize(obj.get("maxItems"), "maxItems")? {
                schema = schema.max(max);
            }
            Ok(schema)
        }
        "object" => {
            let mut required = HashSet::new();
            if let Some(req_val) = obj.get("required") {
                let arr = req_val.as_array().ok_or_else(|| {
                    IpcError::Protocol("schema `required` must be a string array".to_owned())
                })?;
                for entry in arr {
                    match entry.as_str() {
                        Some(s) => {
                            required.insert(s.to_owned());
                        }
                        None => {
                            return Err(IpcError::Protocol(
                                "schema `required` entries must be strings".to_owned(),
                            ));
                        }
                    }
                }
            }

            let mut builder = Schema::object();
            let mut seen_props = HashSet::new();
            if let Some(props_val) = obj.get("properties") {
                let props = props_val.as_object().ok_or_else(|| {
                    IpcError::Protocol("schema `properties` must be an object".to_owned())
                })?;
                for (key, prop_val) in props {
                    let prop_schema = parse_schema(prop_val)?;
                    seen_props.insert(key.clone());
                    if required.contains(key) {
                        builder = builder.req(key.clone(), prop_schema);
                    } else if let Some(default) = prop_val.get("default") {
                        builder = builder.opt_default(key.clone(), prop_schema, default.clone());
                    } else {
                        builder = builder.opt(key.clone(), prop_schema);
                    }
                }
            }

            for req_key in required {
                if !seen_props.contains(&req_key) {
                    builder = builder.req(req_key, Schema::any());
                }
            }

            if obj.get("additionalProperties") == Some(&Value::Bool(true)) {
                builder = builder.allow_unknown();
            }
            Ok(builder.build())
        }
        other => Err(IpcError::Protocol(format!(
            "unsupported schema type `{other}`"
        ))),
    }
}

fn optional_usize(value: Option<&Value>, field: &str) -> Result<Option<usize>, IpcError> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .map(Some)
            .ok_or_else(|| {
                IpcError::Protocol(format!("schema `{field}` must be a non-negative integer"))
            }),
    }
}

fn optional_f64(value: Option<&Value>, field: &str) -> Result<Option<f64>, IpcError> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_f64()
            .map(Some)
            .ok_or_else(|| IpcError::Protocol(format!("schema `{field}` must be a number"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_schema_supports_all_types_and_rejects_invalid_definitions() {
        assert!(parse_schema(&json!({ "type": "any" })).is_ok());
        assert!(parse_schema(&json!({ "type": "boolean" })).is_ok());
        let s = parse_schema(&json!({ "type": "string", "minLength": 2, "maxLength": 5 })).unwrap();
        assert!(s.validate(&json!("abc")).is_empty());
        assert!(!s.validate(&json!("a")).is_empty());

        let n = parse_schema(&json!({ "type": "number", "minimum": 1.0, "maximum": 3.5 })).unwrap();
        assert!(n.validate(&json!(2.5)).is_empty());
        assert!(!n.validate(&json!(4.0)).is_empty());

        let i = parse_schema(&json!({ "type": "integer", "minimum": 1, "maximum": 10 })).unwrap();
        assert!(i.validate(&json!(5)).is_empty());
        assert!(!i.validate(&json!(5.5)).is_empty());

        let a = parse_schema(&json!({
            "type": "array",
            "items": { "type": "string" },
            "minItems": 1,
            "maxItems": 2
        }))
        .unwrap();
        assert!(a.validate(&json!(["ok"])).is_empty());
        assert!(!a.validate(&json!([])).is_empty());

        let e = parse_schema(&json!({ "enum": ["a", "b"] })).unwrap();
        assert!(e.validate(&json!("a")).is_empty());
        assert!(!e.validate(&json!("c")).is_empty());

        let o = parse_schema(&json!({
            "type": "object",
            "properties": {
                "host": { "type": "string" },
                "port": { "type": "integer", "default": 8080 }
            },
            "required": ["host", "extra"],
            "additionalProperties": true
        }))
        .unwrap();
        assert!(
            o.validate(&json!({ "host": "x", "extra": 1, "unknown": true }))
                .is_empty()
        );
        assert!(!o.validate(&json!({ "host": "x" })).is_empty());

        assert!(parse_schema(&json!("not-obj")).is_err());
        assert!(parse_schema(&json!({ "type": "bogus" })).is_err());
        assert!(parse_schema(&json!({ "enum": "bad" })).is_err());
        assert!(parse_schema(&json!({ "type": 123 })).is_err());
        assert!(parse_schema(&json!({ "type": "string", "minLength": -1 })).is_err());
        assert!(parse_schema(&json!({ "type": "number", "minimum": "x" })).is_err());
        assert!(parse_schema(&json!({ "type": "object", "required": [1] })).is_err());
        assert!(parse_schema(&json!({ "type": "object", "properties": [] })).is_err());
    }
}
