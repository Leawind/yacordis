//! Event sources must not keep their runtime alive through a reference
//! cycle: listener hooks and an emitter stored as a service both live
//! inside the runtime's own ownership graph.

use std::sync::Arc;

use yacordis::prelude::*;

#[test]
fn event_sources_do_not_keep_their_runtime_alive() {
    for _ in 0..10 {
        let ctx = Context::new();
        let emitter = EventEmitter::new(&ctx);
        emitter.on("tick", |_, _| None).expect("register listener");
        ctx.provide(&["emitter"], move |c| {
            c.set("emitter", Arc::new(emitter.clone()))?;
            Ok(())
        })
        .expect("provide standalone emitter");
    }

    let baseline = yacordis::test_support::live_objects();
    for _ in 0..100 {
        let ctx = Context::new();
        let attributed = ctx.with_caller(ctx.isolate("caller"));
        let standalone = EventEmitter::new(&attributed);
        standalone
            .on("tick", |_, _| None)
            .expect("register listener");
        standalone
            .once("once", |_, _| None)
            .expect("register one-shot");
        standalone
            .middleware("pipe", |_, value, next| next.call(value))
            .expect("register middleware");
        let shared = attributed.events();
        shared
            .on("shared", |_, _| None)
            .expect("register shared listener");
        let bound = standalone.bind(&attributed).unwrap();
        ctx.provide(&["emitter", "bus", "bound"], move |c| {
            c.set("emitter", Arc::new(standalone.clone()))?;
            c.set("bus", Arc::new(shared.clone()))?;
            c.set("bound", Arc::new(bound.clone()))?;
            Ok(())
        })
        .expect("provide both emitters");
    }
    assert_eq!(
        yacordis::test_support::live_objects(),
        baseline,
        "event hooks and service-held emitters must not cycle the runtime"
    );
}
