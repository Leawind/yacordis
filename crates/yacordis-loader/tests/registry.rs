mod common;

use std::path::PathBuf;

use serde_json::json;
use yacordis_loader::{
    Constraint, RegistryError, RegistryIndex, Repository, Sha256Verifier, Version, sha256_hex,
};

#[test]
fn sha256_matches_nist_vectors() {
    assert_eq!(
        sha256_hex(b""),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert_eq!(
        sha256_hex(b"abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    // Exactly 56 bytes: exercises the multi-block + long-padding path.
    assert_eq!(
        sha256_hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
        "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
    );
}

#[test]
fn version_constraints_match_and_gate() {
    let caret = Constraint::parse("^1.2").expect("caret");
    assert!(caret.matches(Version::parse("1.2.0").unwrap()));
    assert!(caret.matches(Version::parse("1.9.3").unwrap()));
    assert!(!caret.matches(Version::parse("2.0.0").unwrap()));
    assert!(!caret.matches(Version::parse("1.1.9").unwrap()));

    let tilde = Constraint::parse("~1.2.3").expect("tilde");
    assert!(tilde.matches(Version::parse("1.2.9").unwrap()));
    assert!(!tilde.matches(Version::parse("1.3.0").unwrap()));

    let range = Constraint::parse(">=1.0, <2.0").expect("range");
    assert!(range.matches(Version::parse("1.5.0").unwrap()));
    assert!(!range.matches(Version::parse("2.0.0").unwrap()));

    let exact = Constraint::parse("1.2.3").expect("exact");
    assert!(exact.matches(Version::parse("1.2.3").unwrap()));
    assert!(!exact.matches(Version::parse("1.2.4").unwrap()));

    let any = Constraint::parse("*").expect("wildcard");
    assert!(any.matches(Version::parse("0.0.1").unwrap()));

    assert!(matches!(
        Constraint::parse("^not-a-version"),
        Err(RegistryError::Version(_))
    ));
}

#[test]
fn resolve_picks_the_highest_matching_version() {
    let index = RegistryIndex::from_json(&json!({
        "components": {
            "greeter": [
                { "version": "1.0.0", "artifact": "a.cdylib", "sha256": "x",
                  "abi": yacordis_loader::abi::ABI_VERSION },
                { "version": "1.4.2", "artifact": "b.cdylib", "sha256": "y",
                  "abi": yacordis_loader::abi::ABI_VERSION },
                { "version": "2.0.0", "artifact": "c.cdylib", "sha256": "z",
                  "abi": yacordis_loader::abi::ABI_VERSION }
            ]
        }
    }))
    .expect("index");

    let entry = index
        .resolve("greeter", &Constraint::parse("^1.0").expect("constraint"))
        .expect("resolved");
    assert_eq!(entry.version, Version::parse("1.4.2").unwrap());

    assert!(
        index
            .resolve("greeter", &Constraint::parse("^3.0").expect("constraint"))
            .is_err()
    );
    assert!(
        index
            .resolve("missing", &Constraint::parse("*").expect("constraint"))
            .is_err()
    );
}

#[test]
fn install_verifies_checksum_and_abi_then_loads() {
    let fixture_cdylib = build_fixture();
    let bytes = std::fs::read(&fixture_cdylib).expect("artifact bytes");
    let digest = sha256_hex(&bytes);

    let index = RegistryIndex::from_json(&json!({
        "components": {
            "demo-greeter": [
                { "version": "1.0.0", "artifact": fixture_cdylib.to_str().unwrap(),
                  "sha256": digest, "abi": yacordis_loader::abi::ABI_VERSION }
            ]
        }
    }))
    .expect("index");

    let repo = Repository::new("https://registry.invalid/v1", temp_cache_dir("registry-ok"));
    let component = repo
        .install(
            &index,
            "demo-greeter",
            &Constraint::parse("^1").expect("constraint"),
            &Sha256Verifier,
        )
        .expect("install");
    assert_eq!(component.manifest.name.as_deref(), Some("demo-greeter"));
    assert_eq!(
        component.digest(),
        Some(digest.as_str()),
        "Repository::install should reuse Loader::load_bytes so digest metadata is preserved"
    );

    let bad_index = RegistryIndex::from_json(&json!({
        "components": {
            "demo-greeter": [
                { "version": "1.0.0", "artifact": fixture_cdylib.to_str().unwrap(),
                  "sha256": "0".repeat(64), "abi": yacordis_loader::abi::ABI_VERSION }
            ]
        }
    }))
    .expect("bad index");
    let error = repo
        .install(
            &bad_index,
            "demo-greeter",
            &Constraint::parse("*").expect("constraint"),
            &Sha256Verifier,
        )
        .err()
        .expect("checksum mismatch");
    assert!(matches!(error, RegistryError::Checksum { .. }), "{error}");

    let abi_index = RegistryIndex::from_json(&json!({
        "components": {
            "demo-greeter": [
                { "version": "1.0.0", "artifact": fixture_cdylib.to_str().unwrap(),
                  "sha256": digest, "abi": 999 }
            ]
        }
    }))
    .expect("abi index");
    let error = repo
        .install(
            &abi_index,
            "demo-greeter",
            &Constraint::parse("*").expect("constraint"),
            &Sha256Verifier,
        )
        .err()
        .expect("abi mismatch");
    assert!(matches!(error, RegistryError::Abi { .. }), "{error}");
}

fn build_fixture() -> PathBuf {
    common::prebuilt_fixture("demo-component")
}

fn temp_cache_dir(name: &str) -> PathBuf {
    let dir = common::scratch_dir("registry", name);
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn caret_constraints_respect_zero_major_semver_rules() {
    let c020 = Constraint::parse("^0.2.0").expect("^0.2.0");
    assert!(c020.matches(Version::parse("0.2.0").unwrap()));
    assert!(c020.matches(Version::parse("0.2.5").unwrap()));
    assert!(!c020.matches(Version::parse("0.3.0").unwrap()));
    assert!(!c020.matches(Version::parse("0.1.9").unwrap()));
    assert!(!c020.matches(Version::parse("1.0.0").unwrap()));

    let c003 = Constraint::parse("^0.0.3").expect("^0.0.3");
    assert!(c003.matches(Version::parse("0.0.3").unwrap()));
    assert!(!c003.matches(Version::parse("0.0.4").unwrap()));
    assert!(!c003.matches(Version::parse("0.0.2").unwrap()));
    assert!(!c003.matches(Version::parse("0.1.0").unwrap()));

    let c00 = Constraint::parse("^0.0").expect("^0.0");
    assert!(c00.matches(Version::parse("0.0.0").unwrap()));
    assert!(c00.matches(Version::parse("0.0.9").unwrap()));
    assert!(!c00.matches(Version::parse("0.1.0").unwrap()));

    let c0 = Constraint::parse("^0").expect("^0");
    assert!(c0.matches(Version::parse("0.0.0").unwrap()));
    assert!(c0.matches(Version::parse("0.9.0").unwrap()));
    assert!(!c0.matches(Version::parse("1.0.0").unwrap()));
}

#[test]
fn registry_edge_cases_tilde_whitespace_digits_abi_and_error_source() {
    use std::error::Error;

    let t1 = Constraint::parse("~1").expect("~1");
    assert!(t1.matches(Version::parse("1.0.0").unwrap()));
    assert!(t1.matches(Version::parse("1.5.2").unwrap()));
    assert!(!t1.matches(Version::parse("2.0.0").unwrap()));

    let spaced = Constraint::parse(">= 1.0.0, < 2.0.0").expect("spaced range");
    assert!(spaced.matches(Version::parse("1.0.0").unwrap()));
    assert!(!spaced.matches(Version::parse("2.0.0").unwrap()));

    assert!(matches!(
        Version::parse("+1.+2.+3"),
        Err(RegistryError::Version(_))
    ));
    assert!(matches!(
        Constraint::parse("^1.+2"),
        Err(RegistryError::Version(_))
    ));

    let bad_abi = RegistryIndex::from_json(&json!({
        "components": {
            "x": [{ "version": "1.0.0", "artifact": "x.dll", "sha256": "0", "abi": u64::MAX }]
        }
    }));
    assert!(matches!(bad_abi, Err(RegistryError::Format(_))));

    let default_abi = RegistryIndex::from_json(&json!({
        "components": {
            "x": [{ "version": "1.0.0", "artifact": "x.dll", "sha256": "0" }]
        }
    }))
    .expect("missing abi defaults to host abi");
    assert_eq!(
        default_abi
            .resolve("x", &Constraint::parse("*").unwrap())
            .unwrap()
            .abi,
        yacordis_loader::abi::ABI_VERSION
    );

    let err = RegistryError::Load(yacordis_loader::LoadError::Manifest("bad".into()));
    assert!(err.source().is_some());
}
