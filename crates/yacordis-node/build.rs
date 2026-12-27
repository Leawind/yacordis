use std::path::PathBuf;
use std::process::ExitCode;

const REQUIRED_RUNTIME_FILES: &[&str] = &[
    "sdk/dist/protocol.mjs",
    "sdk/dist/sdk.mjs",
    "sdk/dist/runner.mjs",
];

fn main() -> ExitCode {
    println!("cargo:rerun-if-changed=build.rs");

    let manifest_dir = PathBuf::from(
        std::env::var_os("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR must be set by Cargo"),
    );

    let mut missing = Vec::new();
    for rel in REQUIRED_RUNTIME_FILES {
        println!("cargo:rerun-if-changed={rel}");
        if !manifest_dir.join(rel).is_file() {
            missing.push(*rel);
        }
    }

    if !missing.is_empty() {
        eprintln!(
            "error: missing built @yacordis/sdk runtime artifacts in {}:",
            manifest_dir.display()
        );
        for rel in &missing {
            eprintln!("  - {rel}");
        }
        eprintln!(
            "hint: run `cargo xtask build-sdk` (or `npm --prefix crates/yacordis-node/sdk run build`) first."
        );
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}
