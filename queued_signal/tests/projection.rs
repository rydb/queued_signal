//! Tests for zero-copy projection of tracked read guards.

use queued_signal::state::{ProjectedReadGuard, SharedGuard, WriterDriver};

#[derive(Clone, Debug)]
struct Resource {
    name: String,
    count: i32,
}

#[derive(Clone, Debug, PartialEq)]
struct Snapshot {
    count: i32,
}

#[test]
fn projection_ignores_unrelated_changes() {
    let mut driver = WriterDriver::new(Resource {
        name: "first".to_owned(),
        count: 1,
    });
    let state = driver.queued_state.clone();
    assert_eq!(state.read().name, "first");

    let first = state.read().project(|resource| &resource.count);
    assert_eq!(*first, 1);

    driver.publish_value(Resource {
        name: "second".to_owned(),
        count: 1,
    });
    let second = state.read().project(|resource| &resource.count);
    assert_eq!(first, second);

    driver.publish_value(Resource {
        name: "second".to_owned(),
        count: 2,
    });
    let third = state.read().project(|resource| &resource.count);
    assert_ne!(second, third);
}

#[test]
fn self_projection_compares_resource_values() {
    let driver = WriterDriver::new(Snapshot { count: 1 });
    let state = driver.queued_state.clone();

    let guard = state.read().project(|snapshot| snapshot);
    guard.heartbeat();

    assert_eq!(*guard, Snapshot { count: 1 });
    assert_eq!(guard.as_ref(), &Snapshot { count: 1 });
}

#[test]
fn tracked_guard_keeps_snapshot_equality() {
    let mut driver = WriterDriver::new(Snapshot { count: 1 });
    let state = driver.queued_state.clone();

    let first = state.read();
    let second = state.read();
    assert!(first == second);

    driver.publish_value(Snapshot { count: 1 });
    let third = state.read();
    assert!(first != third);
}

#[test]
fn owned_guard_compares_with_pinned_guard() {
    let driver = WriterDriver::new(Snapshot { count: 1 });
    let state = driver.queued_state.clone();

    let pinned = state.read().project(|snapshot| snapshot);
    let owned = ProjectedReadGuard::from_owned(Snapshot { count: 1 });

    owned.heartbeat();
    assert_eq!(*owned, Snapshot { count: 1 });
    assert_eq!(pinned, owned);
}

#[test]
fn optional_projection_keeps_the_pin_on_some() {
    let driver = WriterDriver::new(Resource {
        name: "first".to_owned(),
        count: 1,
    });
    let state = driver.queued_state.clone();

    let guard = state.read().project(|resource| resource);
    let projected = guard
        .try_project_opt(|resource| (resource.count % 2 == 1).then_some(&resource.count))
        .expect("count is odd");

    assert_eq!(*projected, 1);
}

#[test]
fn optional_projection_returns_none_on_none() {
    let driver = WriterDriver::new(Resource {
        name: "first".to_owned(),
        count: 2,
    });
    let state = driver.queued_state.clone();

    let guard = state.read().project(|resource| resource);
    let projected =
        guard.try_project_opt(|resource| (resource.count % 2 == 1).then_some(&resource.count));

    assert!(projected.is_none());
}

#[test]
fn rebind_keeps_the_pin_and_moves_the_address() {
    let driver = WriterDriver::new(Resource {
        name: "first".to_owned(),
        count: 7,
    });
    let state = driver.queued_state.clone();

    let guard = state.read().project(|resource| resource);
    let address: *const i32 = &guard.count;
    // SAFETY: the address points inside the value pinned by guard.
    let rebound = unsafe { guard.rebind(address) }.expect("pinned guard");

    assert_eq!(*rebound, 7);
}

#[test]
fn shared_guard_survives_a_publish() {
    let mut driver = WriterDriver::new(Resource {
        name: "first".to_owned(),
        count: 1,
    });
    let state = driver.queued_state.clone();

    let shared = state.read().project(|resource| resource).into_shared();
    // SAFETY: count points inside the retained value.
    let count = unsafe { shared.project(&shared.count) };

    driver.publish_value(Resource {
        name: "second".to_owned(),
        count: 2,
    });

    assert_eq!(*count, 1);
    assert_eq!(shared.name, "first");

    let next = state.read().project(|resource| resource).into_shared();
    assert_ne!(*count, next.count);
}

#[test]
fn shared_guard_can_wrap_an_owned_value() {
    let guard = SharedGuard::from_owned(Snapshot { count: 5 });
    // SAFETY: count points inside the retained owned value.
    let count = unsafe { guard.project(&guard.count) };
    let clone = guard.clone();

    assert_eq!(*count, 5);
    assert_eq!(clone.count, 5);
}

#[test]
fn owned_guards_cannot_be_reprojected() {
    let owned = ProjectedReadGuard::from_owned(Resource {
        name: "owned".to_owned(),
        count: 3,
    });
    assert!(
        owned
            .try_project_opt(|resource| Some(&resource.count))
            .is_none()
    );

    let owned = ProjectedReadGuard::from_owned(Resource {
        name: "owned".to_owned(),
        count: 3,
    });
    let address: *const i32 = &owned.count;
    // SAFETY: the call returns None for owned guards and never reads the address.
    let rebound = unsafe { owned.rebind(address) };

    assert!(rebound.is_none());
}
