#![allow(dead_code)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use yacordis::Context;
use yacordis_loader::{BuildOptions, Loader};

pub fn provide_database(ctx: &Context, uri: &'static str) {
    ctx.provide(&["database"], move |c| {
        c.set("database", Arc::new(serde_json::json!({ "uri": uri })))?;
        Ok(())
    })
    .expect("install database provider");
}

pub fn workspace_target_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target")
}

pub fn fixture_dir(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

pub fn shared_fixture_target_dir() -> PathBuf {
    workspace_target_dir().join("loader-fixtures")
}

pub fn rebuild_target_dir() -> PathBuf {
    workspace_target_dir().join("loader-fixtures-rebuild")
}

pub fn fixture_build_options() -> BuildOptions {
    BuildOptions {
        offline: true,
        lint: false,
        target_dir: Some(shared_fixture_target_dir()),
    }
}

pub fn prebuilt_fixture(name: &str) -> PathBuf {
    static CACHE: OnceLock<Mutex<HashMap<String, PathBuf>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let mut map = cache.lock().unwrap();
    if let Some(path) = map.get(name) {
        return path.clone();
    }
    let artifact =
        Loader::build(fixture_dir(name), &fixture_build_options()).expect("build fixture cdylib");
    map.insert(name.to_owned(), artifact.clone());
    artifact
}

pub fn scratch_dir(suite: &str, test: &str) -> PathBuf {
    let dir = workspace_target_dir()
        .join("loader-scratch")
        .join(suite)
        .join(test);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

pub fn unique_fixture_copy(suite: &str, test: &str, fixture: &str) -> PathBuf {
    let artifact = prebuilt_fixture(fixture);
    let dir = scratch_dir(suite, test);
    let unique = dir.join(format!("{fixture}.{}", std::env::consts::DLL_EXTENSION));
    std::fs::copy(&artifact, &unique).expect("copy fixture artifact");
    unique
}

pub fn file_is_writable(path: &Path) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if std::fs::OpenOptions::new().write(true).open(path).is_ok() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}
