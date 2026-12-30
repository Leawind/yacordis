//! Binary-safe length-prefixed framing and manifest helpers for the
//! yacordis IPC protocol.
//!
//! Frame layout (big-endian):
//! - `u32 total_len` (= `json_len + binary_len`)
//! - `u32 json_len` (`<= total_len`)
//! - `json_bytes[json_len]` (UTF-8 JSON header)
//! - `binary_bytes[total_len - json_len]` (optional raw binary payload)

use std::io::{self, Read, Write};

use serde_json::Value;
use yacordis::Inject;
use yacordis_loader::ComponentManifest;

use crate::error::IpcError;

/// Current version of the yacordis IPC wire protocol.
pub const PROTOCOL_VERSION: u32 = 2;

/// Default upper bound on a single frame's payload (`json_len + binary_len`).
pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// Environment variable carrying the listener endpoint (`tcp://` or `unix://`).
pub const ENV_ENDPOINT: &str = "YACORDIS_IPC_ENDPOINT";
/// Environment variable carrying the per-session hex auth token.
pub const ENV_TOKEN: &str = "YACORDIS_IPC_TOKEN";
/// Environment variable carrying the protocol version string.
pub const ENV_PROTOCOL: &str = "YACORDIS_IPC_PROTOCOL";

/// One framed message on the wire.
#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
    /// Decoded JSON control header.
    pub header: Value,
    /// Optional raw binary attachment (used for `$blob` payloads).
    pub binary: Vec<u8>,
}

const INLINE_BINARY_LIMIT: usize = 64 * 1024;

/// Write a single frame with an optional binary payload.
pub fn write_frame(writer: &mut impl Write, header: &Value, binary: &[u8]) -> io::Result<()> {
    let mut buf = Vec::with_capacity(8 + 128 + binary.len().min(INLINE_BINARY_LIMIT));
    buf.extend_from_slice(&[0u8; 8]);
    serde_json::to_writer(&mut buf, header)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    let json_len = buf.len() - 8;
    let total_len = json_len
        .checked_add(binary.len())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "frame size overflow"))?;
    let total_u32 = u32::try_from(total_len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "frame exceeds u32 max"))?;
    let json_u32 = u32::try_from(json_len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "header exceeds u32 max"))?;

    buf[0..4].copy_from_slice(&total_u32.to_be_bytes());
    buf[4..8].copy_from_slice(&json_u32.to_be_bytes());
    if !binary.is_empty() && binary.len() <= INLINE_BINARY_LIMIT {
        buf.extend_from_slice(binary);
        writer.write_all(&buf)?;
    } else {
        writer.write_all(&buf)?;
        if !binary.is_empty() {
            writer.write_all(binary)?;
        }
    }
    writer.flush()
}

/// Read one frame from `reader`.
///
/// Returns `Ok(None)` on a clean EOF before the 8-byte frame prefix.
pub fn read_frame(reader: &mut impl Read, max_bytes: usize) -> io::Result<Option<Frame>> {
    let mut prefix = [0u8; 8];
    if !read_exact_or_eof(reader, &mut prefix)? {
        return Ok(None);
    }
    let total_len = u32::from_be_bytes([prefix[0], prefix[1], prefix[2], prefix[3]]) as usize;
    let json_len = u32::from_be_bytes([prefix[4], prefix[5], prefix[6], prefix[7]]) as usize;

    if total_len > max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("frame length {total_len} exceeds limit {max_bytes}"),
        ));
    }
    if json_len > total_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("frame json length {json_len} exceeds total length {total_len}"),
        ));
    }

    let mut json_bytes = vec![0u8; json_len];
    reader.read_exact(&mut json_bytes)?;
    let header: Value = serde_json::from_slice(&json_bytes)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;

    let bin_len = total_len - json_len;
    let mut binary = vec![0u8; bin_len];
    if bin_len > 0 {
        reader.read_exact(&mut binary)?;
    }
    Ok(Some(Frame { header, binary }))
}

fn read_exact_or_eof(reader: &mut impl Read, buf: &mut [u8]) -> io::Result<bool> {
    let mut offset = 0;
    while offset < buf.len() {
        match reader.read(&mut buf[offset..]) {
            Ok(0) => {
                if offset == 0 {
                    return Ok(false);
                }
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated frame prefix",
                ));
            }
            Ok(n) => offset += n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(true)
}

/// Generate a fresh 32-byte random token encoded as 64 lowercase hex characters.
pub fn generate_token() -> Result<String, IpcError> {
    let mut bytes = [0u8; 32];
    getrandom::getrandom(&mut bytes).map_err(|err| {
        IpcError::Transport(io::Error::other(format!("random token failed: {err}")))
    })?;
    Ok(hex_encode(&bytes))
}

/// Constant-time equality comparison for ASCII auth tokens.
pub fn constant_time_eq(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    if ab.len() != bb.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in ab.iter().zip(bb.iter()) {
        diff |= x ^ y;
    }
    std::hint::black_box(diff) == 0
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Parse an `inject` declaration into `(required, optional)` service name lists.
///
/// Accepts `null`, `string[]` (all required), or `{ "required": string[], "optional": string[] }`.
pub fn parse_inject(value: &Value) -> Result<(Vec<String>, Vec<String>), IpcError> {
    match value {
        Value::Null => Ok((Vec::new(), Vec::new())),
        Value::Array(arr) => Ok((parse_string_array(arr, "inject")?, Vec::new())),
        Value::Object(map) => {
            let req = match map.get("required") {
                None | Some(Value::Null) => Vec::new(),
                Some(Value::Array(arr)) => parse_string_array(arr, "inject.required")?,
                Some(_) => {
                    return Err(IpcError::Manifest(
                        "manifest `inject.required` must be a string array".to_owned(),
                    ));
                }
            };
            let opt = match map.get("optional") {
                None | Some(Value::Null) => Vec::new(),
                Some(Value::Array(arr)) => parse_string_array(arr, "inject.optional")?,
                Some(_) => {
                    return Err(IpcError::Manifest(
                        "manifest `inject.optional` must be a string array".to_owned(),
                    ));
                }
            };
            Ok((req, opt))
        }
        _ => Err(IpcError::Manifest(
            "manifest `inject` must be an array or { required, optional } object".to_owned(),
        )),
    }
}

/// Parse a component manifest JSON value.
///
/// Each service written with `set` must appear in this component's `provides`.
/// The host reserves the whole list before invoking the guest.
///
/// Accepts `inject` as:
/// - omitted / `null`
/// - `string[]` (all required)
/// - `{ "required": string[], "optional": string[] }`
pub fn parse_manifest(doc: &Value) -> Result<ComponentManifest, IpcError> {
    let obj = doc
        .as_object()
        .ok_or_else(|| IpcError::Manifest("manifest must be a JSON object".to_owned()))?;
    let name = match obj.get("name") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => {
            return Err(IpcError::Manifest(
                "manifest `name` must be a string".to_owned(),
            ));
        }
    };

    let (required, optional) = match obj.get("inject") {
        None => (Vec::new(), Vec::new()),
        Some(inject_val) => parse_inject(inject_val)?,
    };

    let provides = match obj.get("provides") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(arr)) => parse_string_array(arr, "provides")?,
        Some(_) => {
            return Err(IpcError::Manifest(
                "manifest `provides` must be a string array".to_owned(),
            ));
        }
    };

    Ok(ComponentManifest {
        name,
        required,
        optional,
        provides,
    })
}

fn parse_string_array(arr: &[Value], field: &str) -> Result<Vec<String>, IpcError> {
    let mut out = Vec::with_capacity(arr.len());
    for entry in arr {
        match entry.as_str() {
            Some(s) => out.push(s.to_owned()),
            None => {
                return Err(IpcError::Manifest(format!(
                    "manifest `{field}` entries must be strings"
                )));
            }
        }
    }
    Ok(out)
}

/// Build a [`yacordis::Inject`] from a parsed [`ComponentManifest`].
pub fn inject_of(manifest: &ComponentManifest) -> Inject {
    let mut inject = Inject::none();
    for name in &manifest.required {
        inject = inject.req(name.clone());
    }
    for name in &manifest.optional {
        inject = inject.opt(name.clone());
    }
    inject
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_time_eq_compares_bytes_accurately() {
        assert!(constant_time_eq("", ""));
        assert!(constant_time_eq("abc123", "abc123"));
        assert!(!constant_time_eq("abc123", "abc124"));
        assert!(!constant_time_eq("abc", "abcd"));
    }
}
