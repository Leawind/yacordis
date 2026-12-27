use std::io::Cursor;

use serde_json::json;
use yacordis_ipc::{
    MAX_FRAME_BYTES, constant_time_eq, generate_token, inject_of, parse_manifest, read_frame,
    write_frame,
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
