use std::hint::black_box;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::time::Duration;

use criterion::{
    BatchSize, BenchmarkGroup, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main,
    measurement::WallTime,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use yacordis::prelude::*;

struct DummyService(u64);

#[derive(Clone, Serialize, Deserialize)]
struct BenchPayload {
    id: u64,
    tag: String,
    score: f64,
}

struct BenchEvent;

impl Event for BenchEvent {
    const NAME: &'static str = "bench/event";
    type Args = BenchPayload;
    type Ret = u64;
}

struct ChainNode {
    inject: Inject,
    intercept_cfg: Option<Value>,
    slot: Arc<Mutex<Option<Context>>>,
}

impl Component for ChainNode {
    fn inject(&self) -> Inject {
        self.inject.clone()
    }

    fn apply(&self, ctx: &Context, _config: &Value) -> ComponentResult {
        if let Some(cfg) = &self.intercept_cfg {
            ctx.intercept("cfg", cfg.clone())
                .map_err(ComponentError::new)?;
        }
        *self.slot.lock().unwrap() = Some(ctx.clone());
        Ok(())
    }
}

fn build_chain(
    root: &Context,
    depth: usize,
    leaf_inject: Inject,
    intercept_layers: usize,
) -> (Context, Vec<FiberHandle>) {
    let mut current = root.clone();
    let mut handles = Vec::with_capacity(depth);
    for i in 0..depth {
        let slot = Arc::new(Mutex::new(None));
        let inject = if i + 1 == depth {
            leaf_inject.clone()
        } else {
            Inject::none()
        };
        let intercept_cfg = (i < intercept_layers).then(|| json!({ "port": 8080 + i }));
        let handle = current
            .component(
                ChainNode {
                    inject,
                    intercept_cfg,
                    slot: slot.clone(),
                },
                json!(null),
            )
            .expect("install chain node");
        let next = slot.lock().unwrap().clone().expect("chain node body ran");
        handles.push(handle);
        current = next;
    }
    (current, handles)
}

fn sample_payload() -> BenchPayload {
    BenchPayload {
        id: 42,
        tag: "benchmark".to_owned(),
        score: 3.25,
    }
}

fn bench_service_get(c: &mut Criterion) {
    let mut group = c.benchmark_group("service_get");
    group.warm_up_time(Duration::from_millis(500));
    group.measurement_time(Duration::from_secs(2));

    for depth in [0usize, 1, 4, 8] {
        let root = Context::new();
        root.provide(&["svc"], |c| {
            c.set("svc", Arc::new(DummyService(42)))?;
            Ok(())
        })
        .expect("provide svc");
        let (leaf_ctx, _handles) = build_chain(&root, depth, Inject::none(), 0);
        group.bench_with_input(BenchmarkId::new("typed_depth", depth), &depth, |b, _| {
            b.iter(|| {
                let svc = leaf_ctx.get::<DummyService>(black_box("svc")).unwrap();
                black_box(svc.0)
            });
        });
    }

    for depth in [1usize, 4, 8] {
        let root = Context::new();
        root.provide(&["svc"], |c| {
            c.set("svc", Arc::new(DummyService(42)))?;
            Ok(())
        })
        .expect("provide svc");
        let (leaf_ctx, _handles) = build_chain(&root, depth, Inject::required(&["svc"]), 0);
        group.bench_with_input(
            BenchmarkId::new("committed_required_depth", depth),
            &depth,
            |b, _| {
                b.iter(|| {
                    let svc = leaf_ctx.get::<DummyService>(black_box("svc")).unwrap();
                    black_box(svc.0)
                });
            },
        );
    }

    for layers in [0usize, 1, 4] {
        let root = Context::new();
        root.provide(&["cfg"], |c| {
            c.set(
                "cfg",
                Arc::new(json!({ "host": "localhost", "port": 80, "tls": false })),
            )?;
            Ok(())
        })
        .expect("provide cfg");
        let (leaf_ctx, _handles) = build_chain(&root, 4, Inject::none(), layers);
        group.bench_with_input(
            BenchmarkId::new("json_intercept_depth4", layers),
            &layers,
            |b, _| {
                b.iter(|| {
                    let cfg = leaf_ctx.get::<Value>(black_box("cfg")).unwrap();
                    black_box(cfg)
                });
            },
        );
    }

    let iters_per_thread = 256usize;
    for threads in [1usize, 4] {
        let root = Context::new();
        root.provide(&["svc"], |c| {
            c.set("svc", Arc::new(DummyService(42)))?;
            Ok(())
        })
        .expect("provide svc");
        let (leaf_ctx, _handles) = build_chain(&root, 4, Inject::none(), 0);
        group.throughput(Throughput::Elements((threads * iters_per_thread) as u64));
        group.bench_with_input(
            BenchmarkId::new("typed_contended_depth4", threads),
            &threads,
            |b, &threads| {
                let start = Barrier::new(threads + 1);
                let done = Barrier::new(threads + 1);
                let stop = AtomicBool::new(false);
                std::thread::scope(|scope| {
                    for _ in 0..threads {
                        let ctx = leaf_ctx.clone();
                        let start = &start;
                        let done = &done;
                        let stop = &stop;
                        scope.spawn(move || {
                            loop {
                                start.wait();
                                if stop.load(Ordering::Acquire) {
                                    break;
                                }
                                let mut acc = 0u64;
                                for _ in 0..iters_per_thread {
                                    let svc = ctx.get::<DummyService>(black_box("svc")).unwrap();
                                    acc = acc.wrapping_add(svc.0);
                                }
                                black_box(acc);
                                done.wait();
                            }
                        });
                    }
                    b.iter(|| {
                        start.wait();
                        done.wait();
                    });
                    stop.store(true, Ordering::Release);
                    start.wait();
                });
            },
        );
    }

    group.finish();
}

fn bench_events_dispatch(c: &mut Criterion) {
    let mut group = c.benchmark_group("events_dispatch");
    group.warm_up_time(Duration::from_millis(500));
    group.measurement_time(Duration::from_secs(2));

    let payload = sample_payload();
    let json_payload = serde_json::to_value(&payload).expect("serialize payload");

    for count in [0usize, 1, 10] {
        let ctx = Context::new();
        for _ in 0..count {
            ctx.on_event::<BenchEvent>(|_, args| {
                black_box(args.id);
                None
            })
            .expect("register typed listener");
        }
        group.bench_with_input(BenchmarkId::new("emit_typed", count), &count, |b, _| {
            b.iter(|| {
                ctx.emit_event::<BenchEvent>(black_box(&payload));
            });
        });
    }

    for count in [1usize, 10] {
        let ctx = Context::new();
        for _ in 0..count {
            ctx.on(BenchEvent::NAME, |_, args| {
                black_box(args);
                None
            })
            .expect("register raw listener");
        }
        group.bench_with_input(
            BenchmarkId::new("emit_typed_to_raw", count),
            &count,
            |b, _| {
                b.iter(|| {
                    ctx.emit_event::<BenchEvent>(black_box(&payload));
                });
            },
        );
    }

    for count in [0usize, 1, 10] {
        let ctx = Context::new();
        for _ in 0..count {
            ctx.on("bench/raw", |_, args| {
                black_box(args);
                None
            })
            .expect("register raw listener");
        }
        group.bench_with_input(BenchmarkId::new("emit_raw_json", count), &count, |b, _| {
            b.iter(|| {
                ctx.emit("bench/raw", black_box(&json_payload));
            });
        });
    }

    for count in [1usize, 10] {
        let ctx = Context::new();
        for i in 0..count {
            let answer = (i + 1 == count).then_some(true);
            ctx.on_event::<BenchEvent>(move |_, args| answer.map(|_| args.id))
                .expect("register bail listener");
        }
        group.bench_with_input(BenchmarkId::new("bail_typed", count), &count, |b, _| {
            b.iter(|| black_box(ctx.bail_event::<BenchEvent>(black_box(&payload))));
        });
    }

    for depth in [0usize, 1, 4, 8] {
        let ctx = Context::new();
        for _ in 0..depth {
            ctx.middleware("bench/wf", |_, v, next| next.call(v))
                .expect("register middleware");
        }
        group.bench_with_input(BenchmarkId::new("waterfall", depth), &depth, |b, _| {
            b.iter_batched(
                || json_payload.clone(),
                |v| black_box(ctx.waterfall("bench/wf", v, |x| x).unwrap()),
                BatchSize::SmallInput,
            );
        });
    }

    let threads = 4usize;
    let iters_per_thread = 256usize;
    let ctx = Context::new();
    for _ in 0..4 {
        ctx.on_event::<BenchEvent>(|_, args| {
            black_box(args.id);
            None
        })
        .expect("register typed listener");
    }
    group.throughput(Throughput::Elements((threads * iters_per_thread) as u64));
    group.bench_function("emit_typed_contended_4t", |b| {
        let start = Barrier::new(threads + 1);
        let done = Barrier::new(threads + 1);
        let stop = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..threads {
                let ctx = ctx.clone();
                let payload = payload.clone();
                let start = &start;
                let done = &done;
                let stop = &stop;
                scope.spawn(move || {
                    loop {
                        start.wait();
                        if stop.load(Ordering::Acquire) {
                            break;
                        }
                        for _ in 0..iters_per_thread {
                            ctx.emit_event::<BenchEvent>(black_box(&payload));
                        }
                        done.wait();
                    }
                });
            }
            b.iter(|| {
                start.wait();
                done.wait();
            });
            stop.store(true, Ordering::Release);
            start.wait();
        });
    });

    group.finish();
}

struct PlainComponent;

impl Component for PlainComponent {
    fn apply(&self, _ctx: &Context, _config: &Value) -> ComponentResult {
        Ok(())
    }
}

struct ProviderComponent;

impl Component for ProviderComponent {
    fn name(&self) -> Option<&str> {
        Some("provider")
    }

    fn provides(&self) -> Vec<String> {
        vec!["svc".to_owned()]
    }

    fn apply(&self, ctx: &Context, _config: &Value) -> ComponentResult {
        ctx.set("svc", Arc::new(DummyService(1)))
            .map_err(ComponentError::new)
    }
}

struct ConsumerComponent;

impl Component for ConsumerComponent {
    fn name(&self) -> Option<&str> {
        Some("consumer")
    }

    fn inject(&self) -> Inject {
        Inject::required(&["svc"])
    }

    fn apply(&self, _ctx: &Context, _config: &Value) -> ComponentResult {
        Ok(())
    }
}

fn bench_lifecycle(c: &mut Criterion) {
    let mut group = c.benchmark_group("lifecycle");
    group.warm_up_time(Duration::from_millis(500));
    group.measurement_time(Duration::from_secs(2));

    {
        let ctx = Context::new();
        group.bench_function("install_dispose_single", |b| {
            b.iter(|| {
                let handle = ctx.component(PlainComponent, json!(null)).expect("install");
                black_box(handle.dispose());
            });
        });
    }

    group.sample_size(20);

    for count in [10usize, 50, 200] {
        group.bench_with_input(
            BenchmarkId::new("install_batch_plain", count),
            &count,
            |b, &count| {
                b.iter_batched(
                    Context::new,
                    |ctx| {
                        for _ in 0..count {
                            ctx.component(PlainComponent, json!(null)).expect("install");
                        }
                        ctx
                    },
                    BatchSize::SmallInput,
                );
            },
        );
    }

    for count in [10usize, 50, 200] {
        group.bench_with_input(
            BenchmarkId::new("install_batch_wired", count),
            &count,
            |b, &count| {
                b.iter_batched(
                    Context::new,
                    |ctx| {
                        ctx.component(ProviderComponent, json!(null))
                            .expect("install provider");
                        for _ in 1..count {
                            ctx.component(ConsumerComponent, json!(null))
                                .expect("install consumer");
                        }
                        ctx.dispose_all();
                    },
                    BatchSize::SmallInput,
                );
            },
        );
    }

    for existing in [0usize, 100] {
        let root = Context::new();
        let slot = Arc::new(Mutex::new(None));
        let slot_body = slot.clone();
        let _fiber = root
            .component(
                move |ctx: &Context, _: &Value| -> ComponentResult {
                    for _ in 0..existing {
                        ctx.on("bench/keep", |_, _| None)
                            .map_err(ComponentError::new)?;
                    }
                    *slot_body.lock().unwrap() = Some(ctx.clone());
                    Ok(())
                },
                json!(null),
            )
            .expect("install fiber");
        let fiber_ctx = slot.lock().unwrap().clone().expect("fiber ctx");
        group.bench_with_input(
            BenchmarkId::new("effect_register_dispose", existing),
            &existing,
            |b, _| {
                b.iter(|| {
                    let handle = fiber_ctx
                        .on("bench/tmp", |_, _| None)
                        .expect("register listener");
                    handle.dispose();
                });
            },
        );
    }

    // Keep the matching fan-out constant while growing the number of
    // unrelated isolation groups subscribing to exactly the same name.
    for siblings in [0usize, 128, 2048] {
        let root = Context::new();
        root.component(ProviderComponent, Value::Null).unwrap();
        root.component(ConsumerComponent, Value::Null).unwrap();
        for _ in 0..siblings {
            root.isolate("svc")
                .component(ConsumerComponent, Value::Null)
                .unwrap();
        }
        group.bench_with_input(
            BenchmarkId::new("notify_unrelated_isolates", siblings),
            &siblings,
            |b, _| b.iter(|| root.notify_service(black_box("svc"))),
        );
    }

    for consumers in [1usize, 20, 100] {
        let root = Context::new();
        for _ in 0..consumers {
            root.component(ConsumerComponent, json!(null))
                .expect("install consumer");
        }
        group.bench_with_input(
            BenchmarkId::new("provide_withdraw_cascade", consumers),
            &consumers,
            |b, _| {
                b.iter(|| {
                    let provider = root
                        .component(ProviderComponent, json!(null))
                        .expect("install provider");
                    provider.dispose();
                });
            },
        );
    }

    group.finish();
}

struct NamedProvider {
    inject: Inject,
    names: Vec<String>,
}

impl Component for NamedProvider {
    fn inject(&self) -> Inject {
        self.inject.clone()
    }

    fn provides(&self) -> Vec<String> {
        self.names.clone()
    }

    fn apply(&self, ctx: &Context, _: &Value) -> ComponentResult {
        for name in &self.names {
            ctx.set(name, Arc::new(DummyService(1)))?;
        }
        Ok(())
    }
}

/// Keep the graph installed between iterations. Verify both ends of the
/// cascade before measuring so an inactive graph cannot look fast.
fn bench_publication(
    group: &mut BenchmarkGroup<'_, WallTime>,
    id: BenchmarkId,
    ctx: &Context,
    provider: Arc<dyn Component>,
    leaf: &FiberHandle,
) {
    let publish = || ctx.component_dyn(provider.clone(), Value::Null).unwrap();
    let handle = publish();
    assert!(handle.is_active() && leaf.is_active());
    assert!(handle.dispose());
    assert_eq!(leaf.state(), FiberState::Pending);
    group.bench_function(id, |b| b.iter(|| black_box(publish().dispose())));
    assert_eq!(leaf.state(), FiberState::Pending);
}

fn bench_dependency_scaling(c: &mut Criterion) {
    let mut group = c.benchmark_group("dependency_scaling");
    group.sample_size(12);
    group.warm_up_time(Duration::from_millis(300));
    group.measurement_time(Duration::from_secs(1));

    // Same-label fan-out. Compare refreshing already committed bindings
    // with replacing their provider and rerunning every consumer.
    for consumers in [1usize, 32, 128] {
        let ctx = Context::new().isolate("svc");
        let mut current: Arc<dyn Component> = Arc::new(ProviderComponent);
        let mut next: Arc<dyn Component> = Arc::new(ProviderComponent);
        let provider = ctx.component_dyn(current.clone(), Value::Null).unwrap();
        let handles: Vec<_> = (0..consumers)
            .map(|_| ctx.component(ConsumerComponent, Value::Null).unwrap())
            .collect();
        assert!(handles.iter().all(FiberHandle::is_active));
        group.bench_function(BenchmarkId::new("notify_fanout", consumers), |b| {
            b.iter(|| ctx.notify_service(black_box("svc")));
        });
        group.bench_function(BenchmarkId::new("hot_replace", consumers), |b| {
            b.iter(|| {
                black_box(
                    ctx.replace_component(current.clone(), next.clone())
                        .unwrap(),
                );
                std::mem::swap(&mut current, &mut next);
            });
        });
        assert!(provider.is_active() && handles.iter().all(FiberHandle::is_active));
    }

    // Replacing a plain value invalidates observers without visiting every
    // injector. Measure the empty and observed paths on the same graph.
    for consumers in [1usize, 128] {
        let ctx = Context::new().isolate("svc");
        let (tx, rx) = mpsc::channel();
        let owner = ctx
            .provide(&["svc"], move |writer| {
                writer.set("svc", Arc::new(json!({"n": 1})))?;
                tx.send(writer.clone()).unwrap();
                Ok(())
            })
            .unwrap();
        let writer = rx.try_recv().unwrap();
        let handles: Vec<_> = (0..consumers)
            .map(|_| ctx.component(ConsumerComponent, Value::Null).unwrap())
            .collect();
        let signal = handles[0].signal();
        let value = Arc::new(json!({"n": 2}));
        let rewrite = || writer.set("svc", value.clone()).unwrap();
        group.bench_function(BenchmarkId::new("rewrite", consumers), |b| b.iter(rewrite));
        let observer = ctx
            .service_events()
            .on("publication", |ctx, args| {
                black_box(ctx.bind_service(args[0].as_str().unwrap()).unwrap());
                None
            })
            .unwrap();
        group.bench_function(BenchmarkId::new("observed_rewrite", consumers), |b| {
            b.iter(rewrite)
        });
        assert!(!signal.is_cancelled() && handles.iter().all(FiberHandle::is_active));
        observer.dispose();
        owner.dispose();
    }

    // A single execution publishes a batch. One consumer requires all keys,
    // exercising the grouping of touched bindings by subscriber.
    for count in [2usize, 8, 32] {
        let ctx = Context::new();
        let names: Vec<_> = (0..count).map(|n| format!("batch/{n}")).collect();
        let dependencies = names
            .iter()
            .fold(Inject::none(), |deps, name| deps.req(name));
        let leaf = ctx.inject(dependencies, |_| Ok(())).unwrap();
        let provider = Arc::new(NamedProvider {
            inject: Inject::none(),
            names,
        });
        bench_publication(
            &mut group,
            BenchmarkId::new("batch_provide_withdraw", count),
            &ctx,
            provider,
            &leaf,
        );
    }

    // Every intermediate component reserves its own service while pending.
    // Publishing the head must activate the complete chain in one cascade.
    for depth in [4usize, 16, 32] {
        let ctx = Context::new();
        let mut previous = "svc".to_owned();
        for n in 0..depth {
            let name = format!("chain/{n}");
            ctx.component(
                NamedProvider {
                    inject: Inject::none().req(previous),
                    names: vec![name.clone()],
                },
                Value::Null,
            )
            .unwrap();
            previous = name;
        }
        let leaf = ctx
            .inject(Inject::none().req(previous), |_| Ok(()))
            .unwrap();
        bench_publication(
            &mut group,
            BenchmarkId::new("declared_chain", depth),
            &ctx,
            Arc::new(ProviderComponent),
            &leaf,
        );
    }

    group.finish();
}

fn bench_work(c: &mut Criterion) {
    let mut group = c.benchmark_group("work");
    group.sample_size(20);
    group.warm_up_time(Duration::from_millis(500));
    group.measurement_time(Duration::from_secs(2));

    {
        let ctx = Context::new();
        group.bench_function("run_blocking_noop", |b| {
            b.iter(|| {
                let (tx, rx) = mpsc::channel();
                let _handle = ctx
                    .run_blocking(
                        "bench",
                        |_| Ok(Value::Null),
                        move |_, _| {
                            let _ = tx.send(());
                        },
                    )
                    .expect("run_blocking");
                rx.recv().expect("work done");
            });
        });
    }

    {
        let ctx = Context::new();
        group.bench_function("spawn_future_ready", |b| {
            b.iter(|| {
                let (tx, rx) = mpsc::channel();
                let _handle = ctx
                    .spawn_future("bench", async { Ok(Value::Null) }, move |_, _| {
                        let _ = tx.send(());
                    })
                    .expect("spawn_future");
                rx.recv().expect("future done");
            });
        });
    }

    {
        let ctx = Context::new();
        let parked = ctx
            .component(
                |child_ctx: &Context, _: &Value| -> ComponentResult {
                    for _ in 0..100 {
                        child_ctx
                            .spawn_future(
                                "parked",
                                std::future::pending::<Result<Value, ComponentError>>(),
                                |_, _| {},
                            )
                            .map_err(ComponentError::new)?;
                    }
                    Ok(())
                },
                json!(null),
            )
            .expect("install parked holder");
        group.bench_function("spawn_future_with_100_parked", |b| {
            b.iter(|| {
                let (tx, rx) = mpsc::channel();
                let _handle = ctx
                    .spawn_future("bench", async { Ok(Value::Null) }, move |_, _| {
                        let _ = tx.send(());
                    })
                    .expect("spawn_future");
                rx.recv().expect("future done");
            });
        });
        parked.dispose();
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_service_get,
    bench_events_dispatch,
    bench_lifecycle,
    bench_dependency_scaling,
    bench_work
);
criterion_main!(benches);
