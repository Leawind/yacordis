//! Compare the public lifecycle API against a finite reference machine.
//! Each distinct model state gets a shortest witness. Replay every outgoing
//! operation from that witness on a fresh runtime, checking every prefix.
//! This covers transitions, not all possible histories leading to each state.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, Ordering};

use serde_json::{Value, json};
use yacordis::prelude::*;
use yacordis::{ComponentOwner, OwnedFiber};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Kind {
    A,
    Twin, // Different adapter in the same guest.
    Gated,
    Broken,
}

impl Kind {
    fn host(self) -> usize {
        match self {
            Self::A | Self::Twin => 0,
            Self::Gated | Self::Broken => 1,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::A => "a",
            Self::Twin => "twin",
            Self::Gated => "gated",
            Self::Broken => "broken",
        }
    }
}

const KINDS: [Kind; 4] = [Kind::A, Kind::Twin, Kind::Gated, Kind::Broken];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
enum Host {
    #[default]
    Open,
    Sealed {
        captured: bool,
    },
    Drained,
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Load(Kind),
    Update,
    Restart,
    Dependency,
    Dispose,
    TryClose(usize),
    Disconnect(usize),
    Sweep(usize),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct Model {
    plugin: Option<Kind>,
    config: bool,
    dependency: bool,
    hosts: [Host; 2],
}

impl Model {
    fn state(self) -> FiberState {
        match self.plugin {
            None => FiberState::Disposed,
            Some(Kind::Broken) => FiberState::Failed,
            Some(Kind::Gated) if !self.dependency => FiberState::Pending,
            Some(_) => FiberState::Active,
        }
    }

    fn operations(self) -> Vec<Op> {
        let mut ops: Vec<_> = KINDS.map(Op::Load).into();
        ops.push(Op::Dependency);
        if self.plugin.is_some() {
            ops.extend([Op::Update, Op::Restart, Op::Dispose]);
        }
        for (i, host) in self.hosts.into_iter().enumerate() {
            match host {
                Host::Open => ops.extend([Op::TryClose(i), Op::Disconnect(i)]),
                Host::Sealed { .. } => ops.push(Op::Sweep(i)),
                Host::Drained => {}
            }
        }
        ops
    }

    // A failed body commits the new binding. A refused admission does not.
    // Sealing takes a snapshot, and sweeping revokes only bindings still owned.
    fn step(&mut self, op: Op) -> bool {
        match op {
            Op::Load(kind) => {
                if self.hosts[kind.host()] != Host::Open {
                    return false;
                }
                let install = self.plugin.replace(kind).is_none();
                return install || kind != Kind::Broken;
            }
            Op::Update | Op::Restart => {
                if matches!(op, Op::Update) {
                    self.config = !self.config;
                }
                return self.plugin != Some(Kind::Broken);
            }
            Op::Dependency => self.dependency = !self.dependency,
            Op::Dispose => self.plugin = None,
            Op::TryClose(i) => {
                if self.plugin.map(Kind::host) == Some(i) {
                    return false;
                }
                self.hosts[i] = Host::Drained;
            }
            Op::Disconnect(i) => {
                self.hosts[i] = Host::Sealed {
                    captured: self.plugin.map(Kind::host) == Some(i),
                }
            }
            Op::Sweep(i) => {
                if self.plugin.map(Kind::host) == Some(i) {
                    self.plugin = None;
                }
                self.hosts[i] = Host::Drained;
            }
        }
        if self.plugin.is_none() {
            self.config = false;
        }
        true
    }
}

struct Adapter {
    kind: Kind,
    owner: ComponentOwner,
    live: Arc<AtomicIsize>,
}

impl Component for Adapter {
    fn name(&self) -> Option<&str> {
        Some(self.kind.name())
    }
    fn fiber_owner(&self) -> Option<ComponentOwner> {
        Some(self.owner.clone())
    }
    fn inject(&self) -> Inject {
        if self.kind == Kind::Gated {
            Inject::required(&["dependency"])
        } else {
            Inject::none()
        }
    }
    fn provides(&self) -> Vec<String> {
        vec!["service".into()]
    }
    fn apply(&self, ctx: &Context, config: &Value) -> ComponentResult {
        let live = self.live.clone();
        ctx.effect("resource", move |_| {
            live.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(move || {
                live.fetch_sub(1, Ordering::SeqCst);
            }) as Disposer)
        })?;
        ctx.set("service", Arc::new(json!([self.kind.name(), config])))?;
        if self.kind == Kind::Broken {
            return Err(ComponentError::new("rollback after publication"));
        }
        Ok(())
    }
}

fn replay(trace: &[Op]) {
    let root = Context::new();
    root.on_component_error(|_, _, _| {}).unwrap();
    let other = root.isolate("service");
    let peer = other
        .provide(&["service"], |ctx| {
            ctx.set("service", Arc::new(json!("independent")))?;
            Ok(())
        })
        .unwrap();
    let peer_value = other.bind_service("service").unwrap();
    let consumer = root
        .inject(Inject::required(&["service"]), |ctx| {
            let value = ctx.get::<Value>("service").unwrap();
            ctx.on("observed", move |_, _| Some((*value).clone()))?;
            Ok(())
        })
        .unwrap();
    let live = Arc::new(AtomicIsize::new(0));
    let owners: [ComponentOwner; 2] = Default::default();
    let mut snapshots: [Vec<OwnedFiber>; 2] = Default::default();
    let adapters = KINDS.map(|kind| {
        Arc::new(Adapter {
            kind,
            owner: owners[kind.host()].clone(),
            live: live.clone(),
        })
    });
    let mut model = Model::default();
    let mut current: Option<FiberHandle> = None;
    let mut stale = Vec::new();
    let mut dependency: Option<FiberHandle> = None;
    for (index, &op) in trace.iter().enumerate() {
        let path = &trace[..=index];
        let before = model;
        let token = current.as_ref().map(FiberHandle::signal);
        let publication = root.bind_service("service");
        let previous = before
            .plugin
            .map(|kind| owners[kind.host()].snapshot().pop().unwrap());
        let expected = model.step(op);
        let actual = match op {
            Op::Load(kind) => {
                let target = adapters[kind as usize].clone();
                if let Some(old) = before.plugin {
                    root.replace_component_and_wait(adapters[old as usize].clone(), target)
                        .is_ok()
                } else {
                    current = root.component_dyn(target, json!(false)).ok();
                    current.is_some()
                }
            }
            Op::Update => current
                .as_ref()
                .unwrap()
                .update(json!(model.config))
                .is_ok(),
            Op::Restart => current.as_ref().unwrap().restart().is_ok(),
            Op::Dependency => {
                if let Some(provider) = dependency.take() {
                    assert!(provider.dispose(), "{path:?}");
                } else {
                    dependency = Some(
                        root.provide(&["dependency"], |ctx| {
                            ctx.set("dependency", Arc::new(true))?;
                            Ok(())
                        })
                        .unwrap(),
                    );
                }
                true
            }
            Op::Dispose => current.as_ref().unwrap().dispose(),
            Op::TryClose(i) => owners[i].seal_if_empty(),
            Op::Disconnect(i) => {
                owners[i].seal();
                snapshots[i] = owners[i].snapshot();
                true
            }
            Op::Sweep(i) => {
                let Host::Sealed { captured } = before.hosts[i] else {
                    unreachable!()
                };
                assert_eq!(snapshots[i].len(), usize::from(captured), "{path:?}");
                for binding in snapshots[i].drain(..) {
                    assert_eq!(
                        binding.dispose(),
                        before.plugin.map(Kind::host) == Some(i),
                        "{path:?}"
                    );
                }
                true
            }
        };
        root.quiesce();
        assert_eq!(actual, expected, "operation result at {path:?}");
        let replaced = matches!(op, Op::Load(k) if before.hosts[k.host()] == Host::Open);
        let retired = replaced || model.plugin.is_none();
        if let Some(binding) = previous {
            if retired {
                stale.push(binding);
            } else {
                assert!(binding.inspect().is_some(), "lost owner at {path:?}");
            }
        }
        for old in &stale {
            assert!(
                !old.dispose(),
                "stale cleanup claimed a successor at {path:?}"
            );
        }

        if let Some(value) = publication {
            let survives = !retired
                && model.state() == FiberState::Active
                && !matches!(op, Op::Restart | Op::Update);
            assert_eq!(value.is_current(), survives, "publication at {path:?}");
            assert_eq!(
                token.unwrap().is_cancelled(),
                !survives,
                "execution at {path:?}"
            );
        }

        let state = current
            .as_ref()
            .map_or(FiberState::Disposed, FiberHandle::state);
        assert_eq!(state, model.state(), "fiber state at {path:?}");
        if model.plugin.is_none() {
            current = None;
        }
        let active = state == FiberState::Active;
        let value = active.then(|| json!([model.plugin.unwrap().name(), model.config]));
        assert_eq!(
            root.get::<Value>("service").as_deref(),
            value.as_ref(),
            "service at {path:?}"
        );
        assert_eq!(
            root.bail("observed", &Value::Null),
            value,
            "consumer at {path:?}"
        );
        assert_eq!(consumer.is_active(), active, "dependency at {path:?}");
        assert_eq!(
            live.load(Ordering::SeqCst),
            isize::from(active),
            "resource count at {path:?}"
        );
        assert!(peer_value.is_current(), "isolation at {path:?}");

        for (i, owner) in owners.iter().enumerate() {
            assert_eq!(owner.is_sealed(), model.hosts[i] != Host::Open, "{path:?}");
            let bindings = owner.snapshot();
            let belongs = model.plugin.map(Kind::host) == Some(i);
            assert_eq!(bindings.len(), usize::from(belongs), "owner at {path:?}");
            if let Some(binding) = bindings.first() {
                assert_eq!(
                    Some(binding.id()),
                    current.as_ref().unwrap().id(),
                    "{path:?}"
                );
                assert_eq!(
                    binding.inspect(),
                    Some((model.plugin.unwrap().name().into(), state)),
                    "{path:?}"
                );
            }
        }
        let mut actual: Vec<_> = root
            .installed_components()
            .into_iter()
            .flat_map(|entry| entry.fibers)
            .map(|f| f.id)
            .collect();
        let mut expected: Vec<_> = [
            Some(&peer),
            Some(&consumer),
            current.as_ref(),
            dependency.as_ref(),
        ]
        .into_iter()
        .flatten()
        .filter_map(FiberHandle::id)
        .collect();
        actual.sort_unstable();
        expected.sort_unstable();
        assert_eq!(actual, expected, "registry at {path:?}");
    }
    for handle in [current, dependency, Some(consumer), Some(peer)]
        .into_iter()
        .flatten()
    {
        handle.dispose();
    }
    root.quiesce();
    assert!(
        root.installed_components().is_empty(),
        "registry after {trace:?}"
    );
    assert!(
        root.provided_services().is_empty(),
        "reservations after {trace:?}"
    );
    assert_eq!(live.load(Ordering::SeqCst), 0, "resources after {trace:?}");
    assert!(
        owners.iter().all(|owner| owner.snapshot().is_empty()),
        "bindings after {trace:?}"
    );
}

fn explore(pairs: bool) -> (usize, usize) {
    let start = Model::default();
    let mut visited = HashSet::from([start]);
    let mut queue = VecDeque::from([(start, Vec::new())]);
    let mut transitions = 0;
    while let Some((state, prefix)) = queue.pop_front() {
        for op in state.operations() {
            let mut path = prefix.clone();
            path.push(op);
            let mut next = state;
            next.step(op);
            if pairs {
                for following in next.operations() {
                    path.push(following);
                    replay(&path);
                    transitions += 1;
                    path.pop();
                }
            } else {
                replay(&path);
                transitions += 1;
            }
            if visited.insert(next) {
                queue.push_back((next, path));
            }
        }
    }
    (visited.len(), transitions)
}

#[test]
fn every_reachable_state_and_outgoing_transition() {
    assert_eq!(explore(false), (160, 1568));
}

#[test]
#[ignore = "slow: replay every pair of successive operations from each reachable state"]
fn every_transition_pair_including_returns_to_the_same_adapter() {
    assert_eq!(explore(true), (160, 14960));
}
