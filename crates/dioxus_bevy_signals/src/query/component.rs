//! Mirror signal for one mirrored component.

use std::fmt::{self, Display};

use dioxus_core::{IntoAttributeValue, IntoDynNode};
use dioxus_hooks::{use_memo, use_signal};
use dioxus_signals::{Memo, ReadableExt, Signal};
use queued_signal::state::{HealthStatus, ProjectedReadGuard, TrackedReadGuard};
use trait_set::trait_set;

use crate::Projection;
use crate::macros::*;

use super::{ComponentMirrorHandle, DioxusComponentSync, QueryNoneState};

#[cfg(feature = "asset")]
use crate::asset::{AssetMaybeMirrorSignal, AssetNoneState, DioxusAssetSync, use_bevy_asset};
#[cfg(feature = "asset")]
use bevy_asset::Handle;

trait_set! {
    /// Bounds required to project an attribute within a component.
    pub trait ProjectionBounds = Send + Sync + 'static;
}

/// Read signal for mirrored component.
pub struct ComponentMirrorSignal<T, U>
where
    T: DioxusComponentSync,
    U: ProjectionBounds,
{
    /// Resolution of the mirrored component handle.
    handle: Signal<Result<ComponentMirrorHandle<T>, QueryNoneState>>,
    /// Projection applied on each read.
    map_fn: Projection<T, U>,
    /// Error state for display.
    display: Memo<Result<(), QueryNoneState>>,
}

impl<T, U> Clone for ComponentMirrorSignal<T, U>
where
    T: DioxusComponentSync,
    U: ProjectionBounds,
{
    fn clone(&self) -> Self {
        *self
    }
}

impl<T, U> Copy for ComponentMirrorSignal<T, U>
where
    T: DioxusComponentSync,
    U: ProjectionBounds,
{
}

impl<T, U> PartialEq for ComponentMirrorSignal<T, U>
where
    T: DioxusComponentSync,
    U: ProjectionBounds,
{
    /// Mirrors compare by handle identity and projection.
    fn eq(&self, other: &Self) -> bool {
        self.handle == other.handle && std::ptr::fn_addr_eq(self.map_fn, other.map_fn)
    }
}

impl<T, U> Display for ComponentMirrorSignal<T, U>
where
    T: DioxusComponentSync,
    U: ProjectionBounds + Display,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Reading the memo subscribes this scope to resolution changes.
        let display = self.display.read();
        if let Err(err) = display.as_ref() {
            return write!(f, "{err}");
        }
        let handle = self.handle.read();
        let Ok(handle) = &*handle else {
            return Ok(());
        };
        // A tracked read joins the slot array, so a publish marks this scope directly while the
        // guard stays transient and drops before the render returns.
        let value = handle.value.read().project(self.map_fn);
        write!(f, "{}", *value)
    }
}

impl<T, U> IntoDynNode for ComponentMirrorSignal<T, U>
where
    T: DioxusComponentSync,
    U: ProjectionBounds + Display,
{
    fn into_dyn_node(self) -> dioxus_core::DynamicNode {
        self.to_string().into_dyn_node()
    }
}

impl<T, U> IntoAttributeValue for ComponentMirrorSignal<T, U>
where
    T: DioxusComponentSync,
    U: ProjectionBounds + Display,
{
    fn into_value(self) -> dioxus_core::AttributeValue {
        self.to_string().into_value()
    }
}

impl<T, U> ComponentMirrorSignal<T, U>
where
    T: DioxusComponentSync,
    U: ProjectionBounds,
{
    /// Builds a mirror over a fallible handle signal.
    pub(crate) fn from_resolved(
        handle: Signal<Result<ComponentMirrorHandle<T>, QueryNoneState>>,
        map_fn: Projection<T, U>,
    ) -> Self {
        let display = use_memo(move || {
            let resolved = handle.read();
            match &*resolved {
                Ok(_) => Ok(()),
                Err(err) => Err(err.clone()),
            }
        });
        Self {
            handle,
            map_fn,
            display,
        }
    }

    /// Enqueues a relative mutation.
    pub fn mutate<F>(&self, f: F)
    where
        F: Fn(&mut T) + Send + Sync + 'static,
    {
        match &*self.handle.peek() {
            Ok(handle) => handle.value.mutate(f),
            Err(_err) => {
                warn!("ComponentMirrorSignal::mutate dropped: component not resolved")
            }
        }
    }

    /// Enqueues an authoritative mutation.
    pub fn mutate_set<F>(&self, f: F)
    where
        F: Fn(&mut T) + Send + Sync + 'static,
    {
        match &*self.handle.peek() {
            Ok(handle) => handle.value.mutate_set(f),
            Err(_err) => {
                warn!("ComponentMirrorSignal::mutate_set dropped: component not resolved")
            }
        }
    }

    /// Enqueues a full value replacement.
    pub fn set_value(&self, value: T) {
        match &*self.handle.peek() {
            Ok(handle) => handle.value.set_value(value),
            Err(_err) => {
                warn!("ComponentMirrorSignal::set_value dropped: component not resolved")
            }
        }
    }

    /// Current health of the underlying signal.
    pub fn health(&self) -> HealthStatus {
        match &*self.handle.peek() {
            Ok(handle) => handle.value.health(),
            Err(_err) => HealthStatus::Healthy,
        }
    }

    /// Reads the component value projection,
    pub fn read(&self) -> Result<ProjectedReadGuard<U>, QueryNoneState> {
        let handle = self.handle.read();
        match &*handle {
            Ok(handle) => Ok(handle.value.read().project(self.map_fn)),
            Err(err) => Err(err.clone()),
        }
    }

    /// Reads the component.
    pub fn read_source(&self) -> Result<TrackedReadGuard<T>, QueryNoneState> {
        let handle = self.handle.read();
        match &*handle {
            Ok(handle) => Ok(handle.value.read()),
            Err(err) => Err(err.clone()),
        }
    }

    /// Maps the projected value or returns the error while unresolved.
    pub fn read_ok<O>(&self, f: impl FnOnce(&U) -> O) -> Result<O, QueryNoneState> {
        let handle = self.handle.read();
        match &*handle {
            Ok(handle) => Ok(f(&handle.value.read().project(self.map_fn))),
            Err(err) => Err(err.clone()),
        }
    }

    /// Reads the projected value or its default while unresolved.
    pub fn read_or_default(&self) -> ProjectedReadGuard<U>
    where
        U: Default,
    {
        // Preserve the scope subscription even when the component is missing.
        let handle = self.handle.read();
        match &*handle {
            Ok(handle) => handle.value.read().project(self.map_fn),
            Err(_err) => ProjectedReadGuard::from_owned(U::default()),
        }
    }

    /// Creates a memoized display string for the projected value.
    pub fn use_display(&self, f: impl Fn(&U) -> String + 'static) -> Memo<String> {
        let this = *self;
        use_memo(move || match this.read_ok(|value| f(value)) {
            Ok(value) => value,
            Err(err) => format!("{err}"),
        })
    }
}

#[cfg(feature = "asset")]
impl<T, U, A> ComponentMirrorSignal<T, U>
where
    T: DioxusComponentSync + std::ops::Deref<Target = Handle<A>>,
    U: ProjectionBounds,
    A: DioxusAssetSync,
{
    /// Converts a handle bearing component into an asset mirror.
    pub fn use_asset(&self) -> AssetMaybeMirrorSignal<A> {
        let this = *self;
        // Only an unresolved component withholds the id. The asset mirror keeps reporting its own
        // loading and error state for every id it receives.
        let id_memo = use_memo(move || match this.read_source() {
            Ok(component) => Ok(component.id()),
            Err(_err) => Err(AssetNoneState::Fetching),
        });
        use_bevy_asset(id_memo)
    }
}

impl<T: DioxusComponentSync> ComponentMirrorHandle<T> {
    /// Converts a resolved handle into a mirror signal.
    pub fn use_signal<U>(self, map_fn: Projection<T, U>) -> ComponentMirrorSignal<T, U>
    where
        U: ProjectionBounds,
    {
        let handle: Signal<Result<ComponentMirrorHandle<T>, QueryNoneState>> =
            use_signal(|| Ok(self));
        ComponentMirrorSignal::from_resolved(handle, map_fn)
    }

    /// Publication version of the mirrored value, read without a pin.
    pub fn stamp(&self) -> u64 {
        self.value.state.atomics.version()
    }
}
