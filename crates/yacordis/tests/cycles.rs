//! Counterpart of cordis TS issue #66 (a declared-provides loop pends
//! forever, silently). A group is reported only when every edge points
//! at a *missing* dependency; a pending fiber behind a healthy provider
//! is never part of a report.

use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use yacordis::prelude::*;

#[derive(Default, Clone)]
struct Capture(Arc<Mutex<Vec<String>>>);

impl Capture {
    fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

struct Declared {
    name: &'static str,
    inject: Inject,
    provides: Vec<&'static str>,
}

impl Component for Declared {
    fn name(&self) -> Option<&str> {
        Some(self.name)
    }
    fn inject(&self) -> Inject {
        self.inject.clone()
    }
    fn provides(&self) -> Vec<String> {
        self.provides.iter().map(|s| (*s).to_owned()).collect()
    }
    fn apply(&self, _ctx: &Context, _config: &Value) -> ComponentResult {
        Ok(())
    }
}

#[test]
fn declared_cycle_is_reported_once_and_clears_when_broken() {
    let ctx = Context::new();
    let capture = Capture::default();
    let capture_for_errors = capture.clone();
    ctx.on_component_error(move |_, _, error| {
        capture_for_errors.0.lock().unwrap().push(error.to_owned());
    })
    .expect("subscribe to errors");

    let a = ctx
        .component(
            Declared {
                name: "A",
                inject: Inject::required(&["b"]),
                provides: vec!["a"],
            },
            json!(null),
        )
        .expect("install A");
    let b = ctx
        .component(
            Declared {
                name: "B",
                inject: Inject::required(&["c"]),
                provides: vec!["b"],
            },
            json!(null),
        )
        .expect("install B");
    let c = ctx
        .component(
            Declared {
                name: "C",
                inject: Inject::required(&["a"]),
                provides: vec!["c"],
            },
            json!(null),
        )
        .expect("install C");
    assert_eq!(a.state(), FiberState::Pending);
    assert_eq!(b.state(), FiberState::Pending);
    assert_eq!(c.state(), FiberState::Pending);

    let mut cycles = ctx.dependency_cycles();
    assert_eq!(cycles.len(), 1, "{cycles:?}");
    let group = cycles.pop().expect("one group");
    assert_eq!(group.len(), 3, "{group:?}");
    for prefix in ["A#", "B#", "C#"] {
        assert!(
            group.iter().any(|label| label.starts_with(prefix)),
            "{prefix} missing from {group:?}"
        );
    }

    // Reported exactly once (deduped by shape).
    let warnings = |capture: &Capture| {
        capture
            .lines()
            .iter()
            .filter(|line| line.contains("dependency cycle"))
            .count()
    };
    assert_eq!(warnings(&capture), 1);

    // B stays pending behind C's disappearance — missing is not a cycle.
    c.dispose();
    assert!(
        ctx.dependency_cycles().is_empty(),
        "{:?}",
        ctx.dependency_cycles()
    );
    assert_eq!(warnings(&capture), 1);

    // B's active declaration now admits A even though B has not assigned a value.
    ctx.provide(&["c"], |c| {
        c.set("c", Arc::new(json!({})))?;
        Ok(())
    })
    .expect("provide c");
    assert!(b.wait_for(FiberState::Active, std::time::Duration::from_secs(5)));
    assert_eq!(a.state(), FiberState::Active);
    assert!(!ctx.has("b"));
    assert!(ctx.dependency_cycles().is_empty());
    assert_eq!(warnings(&capture), 1);

    let d = ctx
        .component(
            Declared {
                name: "D",
                inject: Inject::required(&["a"]),
                provides: vec!["b"],
            },
            json!(null),
        )
        .expect("install D");
    assert_eq!(d.state(), FiberState::Pending);
    assert_eq!(d.snapshot().conflicts, ["b"]);
    assert!(ctx.dependency_cycles().is_empty(), "D does not own b yet");
    assert_eq!(warnings(&capture), 1);
    b.dispose();
    assert!(d.snapshot().conflicts.is_empty());
    let cycles = ctx.dependency_cycles();
    assert_eq!(cycles.len(), 1, "{cycles:?}");
    assert_eq!(cycles[0].len(), 2, "{:?}", cycles[0]);
    assert_eq!(warnings(&capture), 2, "a new cycle shape is reported again");
}

#[test]
fn publication_reports_only_cycles_that_survive_the_batch() {
    for resolve in [true, false] {
        let root = Context::new();
        let reports = Capture::default();
        let errors = reports.clone();
        root.on_component_error(move |_, _, error| {
            errors.0.lock().unwrap().push(error.to_owned());
        })
        .unwrap();
        let host = root.clone();
        root.inject(Inject::required(&["start"]), move |_| {
            let a = host.component(
                Declared {
                    name: "A",
                    inject: Inject::required(&["b"]),
                    provides: vec!["a"],
                },
                Value::Null,
            )?;
            host.component(
                Declared {
                    name: "B",
                    inject: Inject::required(&["a"]),
                    provides: vec!["b"],
                },
                Value::Null,
            )?;
            if resolve {
                a.set_inject(Inject::none())?;
            }
            Ok(())
        })
        .unwrap();

        root.provide(&["start"], |_| Ok(())).unwrap();
        let expected = usize::from(!resolve);
        assert_eq!(root.dependency_cycles().len(), expected);
        assert_eq!(reports.lines().len(), expected);
        root.dispose_all();
    }
}

#[test]
fn cycle_membership_follows_required_flags_and_replacement() {
    let ctx = Context::new();
    let a = Arc::new(Declared {
        name: "A",
        inject: Inject::optional(&["b"]),
        provides: vec!["a"],
    });
    let b = Arc::new(Declared {
        name: "B",
        inject: Inject::required(&["a"]),
        provides: vec!["b"],
    });
    let leaf = Arc::new(Declared {
        name: "leaf",
        inject: Inject::required(&["a"]),
        provides: vec![],
    });
    let handle = ctx.component_dyn(a, Value::Null).unwrap();
    ctx.component_dyn(b.clone(), Value::Null).unwrap();
    assert!(ctx.dependency_cycles().is_empty());
    handle.set_inject(Inject::required(&["b"])).unwrap();
    assert_eq!(ctx.dependency_cycles().len(), 1);
    ctx.replace_component(b.clone(), leaf.clone()).unwrap();
    assert!(ctx.dependency_cycles().is_empty());
    ctx.replace_component(leaf, b).unwrap();
    assert_eq!(ctx.dependency_cycles().len(), 1);
    handle.set_inject(Inject::optional(&["b"])).unwrap();
    assert!(ctx.dependency_cycles().is_empty());
}

#[test]
fn self_claim_is_rejected_before_installation() {
    let ctx = Context::new();
    let solo = ctx
        .component(
            Declared {
                name: "solo",
                inject: Inject::required(&["x"]),
                provides: vec!["x"],
            },
            json!(null),
        )
        .expect_err("overlapping injection and provision");
    assert!(solo.to_string().contains("`x`"));
    assert!(ctx.installed_components().is_empty());
    assert!(ctx.dependency_cycles().is_empty());
}

#[test]
fn healthy_and_merely_missing_dependencies_are_not_cycles() {
    let ctx = Context::new();

    let provider = ctx
        .provide(&["b"], |ctx| {
            ctx.set("b", Arc::new(json!({})))?;
            Ok(())
        })
        .expect("install provider");
    let consumer = ctx
        .component(
            Declared {
                name: "A",
                inject: Inject::required(&["b"]),
                provides: vec!["a"],
            },
            json!(null),
        )
        .expect("install consumer");
    assert_eq!(consumer.state(), FiberState::Active);
    assert!(ctx.dependency_cycles().is_empty());

    let waiting = ctx
        .component(
            Declared {
                name: "wait",
                inject: Inject::required(&["zz"]),
                provides: vec![],
            },
            json!(null),
        )
        .expect("install waiting");
    assert_eq!(waiting.state(), FiberState::Pending);
    assert!(ctx.dependency_cycles().is_empty());

    let third = ctx
        .component(
            Declared {
                name: "third",
                inject: Inject::required(&["a"]),
                provides: vec![],
            },
            json!(null),
        )
        .expect("install third");
    assert_eq!(third.state(), FiberState::Active);
    assert!(!ctx.has("a"));
    assert!(ctx.dependency_cycles().is_empty());
    provider.dispose();
    assert_eq!(third.state(), FiberState::Pending);
    assert!(ctx.dependency_cycles().is_empty());
}

#[test]
fn isolated_services_do_not_form_cross_group_cycles() {
    let ctx = Context::new();
    let iso_a = ctx.isolate("a");
    let a = iso_a
        .component(
            Declared {
                name: "A",
                inject: Inject::required(&["a"]),
                provides: vec!["b"],
            },
            json!(null),
        )
        .expect("install A in isolated group");
    let b = ctx
        .component(
            Declared {
                name: "B",
                inject: Inject::required(&["b"]),
                provides: vec!["a"],
            },
            json!(null),
        )
        .expect("install B in default group");
    assert_eq!(a.state(), FiberState::Pending);
    assert_eq!(b.state(), FiberState::Pending);
    assert!(
        ctx.dependency_cycles().is_empty(),
        "isolated `a` and default `a` must not form a cycle: {:?}",
        ctx.dependency_cycles()
    );

    a.dispose();
    b.dispose();

    // Within the same isolation group, the cycle IS reported.
    let same_iso = ctx.isolate("a");
    let _a2 = same_iso
        .component(
            Declared {
                name: "A2",
                inject: Inject::required(&["a"]),
                provides: vec!["b"],
            },
            json!(null),
        )
        .expect("install A2");
    let _b2 = same_iso
        .component(
            Declared {
                name: "B2",
                inject: Inject::required(&["b"]),
                provides: vec!["a"],
            },
            json!(null),
        )
        .expect("install B2");
    let cycles = ctx.dependency_cycles();
    assert_eq!(cycles.len(), 1, "{cycles:?}");
    assert_eq!(cycles[0].len(), 2, "{cycles:?}");
}
