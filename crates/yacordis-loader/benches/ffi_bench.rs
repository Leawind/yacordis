use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use serde_json::{Value, json};
use yacordis::prelude::*;
use yacordis_loader::blobs::{self, HostBlob};
use yacordis_loader::{BuildOptions, ComponentLibrary, Loader};

fn fixture_dir(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

fn cache_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/loader-bench-cache")
}

fn build_and_map(fixture: &str, target_subdir: &str) -> ComponentLibrary {
    let options = BuildOptions {
        offline: true,
        lint: false,
        target_dir: Some(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../target")
                .join(target_subdir),
        ),
    };
    let artifact = Loader::build(fixture_dir(fixture), &options).expect("build fixture cdylib");
    let cache = cache_dir();
    std::fs::create_dir_all(&cache).expect("create bench cache dir");
    Loader::load_materialized_ephemeral(&artifact, &cache).expect("map ephemeral fixture")
}

fn demo_context() -> Context {
    let ctx = Context::new();
    ctx.provide(&["database"], |ctx| {
        ctx.set("database", Arc::new(json!({ "uri": "pg://host/bench" })))?;
        Ok(())
    })
    .expect("install database provider");
    ctx
}

fn bench_demo_ffi(c: &mut Criterion) {
    let mut group = c.benchmark_group("ffi_demo");
    group.sample_size(30);
    group.warm_up_time(Duration::from_millis(500));
    group.measurement_time(Duration::from_secs(2));

    let lib = build_and_map("demo-component", "loader-fixtures");

    {
        let ctx = demo_context();
        let handle = lib
            .install(&ctx, json!({ "greeting": "hi" }))
            .expect("install demo component");
        let args = json!({ "who": "bench" });
        group.bench_function("ffi_bail_greet", |b| {
            b.iter(|| black_box(ctx.bail("greet", black_box(&args)).expect("greet reply")));
        });
        handle.dispose();
        ctx.dispose_all();
    }

    {
        let ctx = demo_context();
        ctx.provide(&["cfg"], |ctx| {
            ctx.set("cfg", Arc::new(json!({ "host": "localhost", "port": 80 })))?;
            Ok(())
        })
        .expect("install cfg provider");
        let handle = lib
            .install(
                &ctx,
                json!({
                    "greeting": "hi",
                    "intercept": { "cfg": { "port": 8080 } },
                }),
            )
            .expect("install demo component");
        group.bench_function("ffi_intercept_read", |b| {
            b.iter(|| {
                black_box(
                    ctx.bail("intercept/read", black_box(&Value::Null))
                        .expect("intercept reply"),
                )
            });
        });
        handle.dispose();
        ctx.dispose_all();
    }

    {
        let ctx = demo_context();
        group.bench_function("ffi_install_dispose", |b| {
            b.iter(|| {
                let handle = lib
                    .install(&ctx, json!({ "greeting": "hi" }))
                    .expect("install demo component");
                black_box(handle.dispose());
            });
        });
        ctx.dispose_all();
    }

    lib.unload().expect("unload demo component");
    group.finish();
}

fn bench_blob_ffi(c: &mut Criterion) {
    let mut group = c.benchmark_group("ffi_blob");
    group.sample_size(30);
    group.warm_up_time(Duration::from_millis(500));
    group.measurement_time(Duration::from_secs(2));

    let lib = build_and_map("blob-component", "loader-fixtures");

    let ctx = Context::new();
    ctx.provide(&["blob-dep"], |ctx| {
        ctx.set("blob-dep", Arc::new(json!({ "ready": true })))?;
        Ok(())
    })
    .expect("install blob dependency");
    let handle = lib
        .install(&ctx, json!(null))
        .expect("install blob component");

    for size in [4096usize, 65536, 1_048_576] {
        let host_blob = HostBlob::new(&ctx, vec![1u8; size]).expect("create host blob");
        let args = json!({ "pixels": host_blob.reference() });
        group.throughput(Throughput::Bytes(size as u64));
        group.bench_with_input(
            BenchmarkId::new("ffi_blob_open_read", size),
            &size,
            |b, _| {
                b.iter(|| {
                    black_box(
                        ctx.bail("blob/read-only", black_box(&args))
                            .expect("blob read reply"),
                    )
                });
            },
        );
        drop(host_blob);
    }

    for size in [4096usize, 65536] {
        let req = json!({ "len": size, "fill": 0x42 });
        group.throughput(Throughput::Bytes(size as u64));
        group.bench_with_input(
            BenchmarkId::new("ffi_blob_make_take", size),
            &size,
            |b, _| {
                b.iter(|| {
                    let reply = ctx
                        .bail("blob/make", black_box(&req))
                        .expect("blob make reply");
                    let data = blobs::take(&reply["pixels"]).expect("take blob");
                    black_box(data.len())
                });
            },
        );
    }

    handle.dispose();
    ctx.dispose_all();
    lib.unload().expect("unload blob component");
    group.finish();
}

criterion_group!(benches, bench_demo_ffi, bench_blob_ffi);
criterion_main!(benches);
