//! Exhaust every labelled DAG. Vertex numbers are installation order, so a
//! requirement may refer to a provider that has not yet been installed.

use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;
use yacordis::prelude::*;

const NAMES: [&str; 5] = ["a", "b", "c", "d", "e"];
type Edges = [u8; NAMES.len()];

// Each unordered pair has three possibilities: absent, forward, or backward.
fn graph(size: usize, mut code: usize) -> Option<(Edges, Edges)> {
    let mut deps = [0; NAMES.len()];
    for i in 0..size {
        for j in 0..i {
            match code % 3 {
                1 => deps[i] |= 1 << j,
                2 => deps[j] |= 1 << i,
                _ => {}
            }
            code /= 3;
        }
    }
    let mut ancestors = deps;
    for k in 0..size {
        for i in 0..size {
            if ancestors[i] & (1 << k) != 0 {
                ancestors[i] |= ancestors[k];
            }
        }
    }
    (0..size)
        .all(|i| ancestors[i] & (1 << i) == 0)
        .then_some((deps, ancestors))
}

fn exercise(deps: &[u8], ancestors: &Edges, target: usize) {
    let root = Context::new();
    let log = Arc::new(Mutex::new(Vec::new()));
    let install = |i: usize| {
        let names = (0..deps.len())
            .filter(|j| deps[i] & (1 << j) != 0)
            .map(|j| NAMES[j])
            .collect::<Vec<_>>();
        let log = log.clone();
        root.inject_provide(Inject::required(&names), &[NAMES[i]], move |ctx| {
            ctx.set(NAMES[i], Arc::new(i))?;
            let log = log.clone();
            ctx.effect("close", move |_| {
                Ok(Box::new(move || log.lock().unwrap().push(i)) as Disposer)
            })?;
            Ok(())
        })
        .unwrap()
    };
    let mut fibers: Vec<_> = (0..deps.len()).map(install).collect();
    assert!(fibers.iter().all(FiberHandle::is_active), "{deps:?}");
    let original: Vec<_> = fibers.iter().map(FiberHandle::signal).collect();
    assert!(fibers[target].dispose(), "{deps:?}, target {target}");

    let affected = |i: usize| i == target || ancestors[i] & (1 << target) != 0;
    let closed = log.lock().unwrap().clone();
    let case = || format!("dependencies {deps:?}, target {target}, cleanup {closed:?}");
    let mut seen = 0u8;
    for &i in &closed {
        assert!(affected(i) && seen & (1 << i) == 0, "{}", case());
        // No dependency of this consumer may have closed yet.
        assert_eq!(seen & deps[i], 0, "{}", case());
        seen |= 1 << i;
    }
    for (i, fiber) in fibers.iter().enumerate() {
        let expected = if i == target {
            FiberState::Disposed
        } else if affected(i) {
            FiberState::Pending
        } else {
            FiberState::Active
        };
        assert_eq!(fiber.state(), expected, "{}", case());
        assert_eq!(seen & (1 << i) != 0, affected(i), "{}", case());
        assert_eq!(root.has(NAMES[i]), !affected(i), "{}", case());
    }
    fibers[target] = install(target);
    for (i, fiber) in fibers.iter().enumerate() {
        assert!(fiber.is_active(), "{}", case());
        assert_eq!(
            root.get::<usize>(NAMES[i]).as_deref(),
            Some(&i),
            "{}",
            case()
        );
        assert_eq!(original[i].is_cancelled(), affected(i), "{}", case());
    }
    assert_eq!(*log.lock().unwrap(), closed, "{}", case());
    root.dispose_all();
}

fn exhaust(size: usize) -> (usize, usize) {
    let count = 3usize.pow((size * (size - 1) / 2) as u32);
    let workers = thread::available_parallelism()
        .map_or(1, usize::from)
        .min(6);
    let (send, recv) = mpsc::channel();
    let mut threads = Vec::new();
    for worker in 0..workers {
        let send = send.clone();
        threads.push(thread::spawn(move || {
            for code in (worker..count).step_by(workers) {
                let Some((deps, ancestors)) = graph(size, code) else {
                    continue;
                };
                send.send((worker, deps, None)).unwrap();
                for target in 0..size {
                    if deps.iter().any(|d| d & (1 << target) != 0) {
                        send.send((worker, deps, Some(target))).unwrap();
                        exercise(&deps[..size], &ancestors, target);
                    }
                }
            }
        }));
    }
    drop(send);
    let mut last = vec![None; workers];
    let mut totals = (0, 0);
    loop {
        match recv.recv_timeout(Duration::from_secs(10)) {
            Ok((worker, deps, target)) => {
                last[worker] = Some((deps, target));
                if target.is_some() {
                    totals.1 += 1
                } else {
                    totals.0 += 1
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => panic!("stalled DAG workers: {last:?}"),
        }
    }
    for worker in threads {
        worker.join().unwrap();
    }
    totals
}

#[test]
fn every_two_to_four_vertex_dag() {
    assert_eq!(exhaust(2), (3, 2));
    assert_eq!(exhaust(3), (25, 39));
    assert_eq!(exhaust(4), (543, 1372));
}

#[test]
#[ignore = "slow: exercises 102965 provider withdrawals and reinstalls"]
fn every_five_vertex_dag() {
    assert_eq!(exhaust(5), (29281, 102965));
}
