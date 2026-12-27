use std::io::Cursor;

use serde_json::json;
use yacordis_ipc::{
    MAX_FRAME_BYTES, constant_time_eq, generate_token, inject_of, parse_inject, parse_manifest,
    parse_schema, read_frame, write_frame,
};

#[test]
fn frame_round_trip_with_json_and_binary() {
    let mut wire = Vec::new();
    let header = json!({ "type": "host_call", "req_id": 7, "op": "blob_write" });
    let binary = b"\x00\x01\x02hello\xff";
    write_frame(&mut wire, &header, binary).expect("write frame");

    let mut cursor = Cursor::new(wire);
    let frame = read_frame(&mut cursor, MAX_FRAME_BYTES)
        .expect("read frame")
        .expect("frame present");
    assert_eq!(frame.header, header);
    assert_eq!(frame.binary, binary);

    assert!(
        read_frame(&mut cursor, MAX_FRAME_BYTES)
            .expect("clean eof")
            .is_none()
    );
}

#[test]
fn frame_rejects_oversized_and_inconsistent_lengths() {
    let mut wire = Vec::new();
    write_frame(&mut wire, &json!({ "ok": true }), b"payload").expect("write");
    let err = read_frame(&mut Cursor::new(&wire), 4).expect_err("exceeds limit");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);

    // json_len > total_len
    let mut bad = Vec::new();
    bad.extend_from_slice(&4u32.to_be_bytes());
    bad.extend_from_slice(&8u32.to_be_bytes());
    let err = read_frame(&mut Cursor::new(&bad), MAX_FRAME_BYTES).expect_err("bad json_len");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn token_generation_and_constant_time_eq() {
    let a = generate_token().expect("token a");
    let b = generate_token().expect("token b");
    assert_eq!(a.len(), 64);
    assert_eq!(b.len(), 64);
    assert!(constant_time_eq(&a, &a));
    assert!(!constant_time_eq(&a, &b));
    assert!(!constant_time_eq(&a, "short"));
}

#[test]
fn parse_manifest_accepts_array_and_structured_inject() {
    let arr = parse_manifest(&json!({
        "name": "demo",
        "inject": ["db", "cache"],
        "provides": ["greeter"]
    }))
    .expect("parse array inject");
    assert_eq!(arr.name.as_deref(), Some("demo"));
    assert_eq!(arr.required, vec!["db", "cache"]);
    assert!(arr.optional.is_empty());
    assert_eq!(arr.provides, vec!["greeter"]);
    assert!(!inject_of(&arr).is_empty());

    let structured = parse_manifest(&json!({
        "name": "structured",
        "inject": { "required": ["db"], "optional": ["metrics"] }
    }))
    .expect("parse structured inject");
    assert_eq!(structured.required, vec!["db"]);
    assert_eq!(structured.optional, vec!["metrics"]);

    assert!(parse_manifest(&json!("not-an-object")).is_err());
    assert!(parse_manifest(&json!({ "inject": 42 })).is_err());
    assert!(parse_manifest(&json!({ "provides": [123] })).is_err());
}

#[test]
fn parse_inject_supports_null_array_and_object() {
    let (req, opt) = parse_inject(&json!(null)).expect("null");
    assert!(req.is_empty() && opt.is_empty());

    let (req, opt) = parse_inject(&json!(["a", "b"])).expect("array");
    assert_eq!(req, vec!["a", "b"]);
    assert!(opt.is_empty());

    let (req, opt) =
        parse_inject(&json!({ "required": ["db"], "optional": ["cache"] })).expect("object");
    assert_eq!(req, vec!["db"]);
    assert_eq!(opt, vec!["cache"]);

    assert!(parse_inject(&json!(123)).is_err());
    assert!(parse_inject(&json!({ "required": "db" })).is_err());
}

#[test]
fn parse_schema_covers_supported_types_bounds_defaults_and_errors() {
    let schema = parse_schema(&json!({
        "type": "object",
        "required": ["name", "extra_req"],
        "properties": {
            "name": { "type": "string", "minLength": 2, "maxLength": 10 },
            "port": { "type": "integer", "minimum": 1, "maximum": 65535, "default": 8080 },
            "ratio": { "type": "number", "minimum": 0.0, "maximum": 1.0 },
            "flag": { "type": "boolean" },
            "mode": { "enum": ["fast", "safe"] },
            "tags": { "type": "array", "items": { "type": "string" }, "minItems": 1, "maxItems": 3 }
        }
    }))
    .expect("parse full schema");

    let resolved = schema
        .resolve(&json!({
            "name": "ok",
            "extra_req": 123,
            "ratio": 0.5,
            "flag": true,
            "mode": "fast",
            "tags": ["a"]
        }))
        .expect("valid config");
    assert_eq!(resolved["port"], json!(8080));

    // Reject unknown field by default.
    assert!(
        !schema
            .validate(&json!({ "name": "ok", "extra_req": 1, "unknown": true }))
            .is_empty()
    );
    // Reject string too short, out-of-range integer, bad enum, bad array length.
    assert!(
        !schema
            .validate(&json!({ "name": "x", "extra_req": 1, "port": 0, "mode": "bad", "tags": [] }))
            .is_empty()
    );

    // additionalProperties: true allows unknown fields.
    let open = parse_schema(&json!({ "type": "object", "additionalProperties": true }))
        .expect("open schema");
    assert!(open.validate(&json!({ "anything": 1 })).is_empty());

    // Error paths.
    assert!(parse_schema(&json!("bad")).is_err());
    assert!(parse_schema(&json!({ "type": "unknown" })).is_err());
    assert!(parse_schema(&json!({ "enum": "not-array" })).is_err());
    assert!(parse_schema(&json!({ "type": "string", "minLength": -1 })).is_err());
    assert!(parse_schema(&json!({ "type": "object", "required": [1] })).is_err());
}
