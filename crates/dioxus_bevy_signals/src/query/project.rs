//! Projected read handles over collection items.

use std::marker::PhantomData;
use std::ops::Deref;

use bevy_ecs::entity::Entity;
use dioxus_core::use_hook;
use dioxus_hooks::{use_effect, use_signal};
use dioxus_signals::{CopyValue, ReadableExt, Signal, WritableExt};
use queued_signal::state::SharedGuard;

use super::collection::CollectionSource;

/// Context for a borrowed field projection.
struct ProjectContext<S, V, P>
where
    S: CollectionSource + 'static,
    V: Send + Sync + 'static,
{
    source: S,
    entity: Entity,
    project: P,
    version: Option<u64>,
    address: Option<*const V>,
    _marker: PhantomData<fn() -> V>,
}

/// Context for an owned derived projection.
struct MappedContext<S, T, W, P, M>
where
    S: CollectionSource + 'static,
    T: Send + Sync + 'static,
{
    source: S,
    entity: Entity,
    extract: P,
    map: M,
    version: Option<u64>,
    address: Option<*const T>,
    _marker: PhantomData<fn() -> W>,
}

/// Context for a collection fold.
struct FoldContext<S, I, F>
where
    S: CollectionSource + 'static,
{
    source: S,
    init: I,
    fold: F,
    stamps: Option<(u64, u64)>,
}

/// Context for a projection over another project.
struct FieldContext<U, V, P>
where
    U: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    parent: Project<U>,
    project: P,
    generation: u64,
    _marker: PhantomData<fn() -> V>,
}

/// Shared, always populated project state.
struct ProjectInner<V: Send + Sync + 'static> {
    value: SharedGuard<V>,
    fallback: Option<SharedGuard<V>>,
    present: bool,
    /// Counter bumped whenever the cached value changed.
    generation: u64,
    context: *mut (),
    refresh: unsafe fn(&mut ProjectInner<V>) -> bool,
    drop_context: unsafe fn(*mut ()),
}

impl<V: Send + Sync + 'static> Drop for ProjectInner<V> {
    fn drop(&mut self) {
        // SAFETY: context was produced by Box::into_raw for this project.
        unsafe { (self.drop_context)(self.context) }
    }
}

/// Scope bound projected read handle.
pub struct Project<V: Send + Sync + 'static> {
    inner: CopyValue<ProjectInner<V>>,
    version: Signal<u64>,
}

impl<V: Send + Sync + 'static> Copy for Project<V> {}

impl<V: Send + Sync + 'static> Clone for Project<V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<V: Send + Sync + 'static> PartialEq for Project<V> {
    fn eq(&self, other: &Self) -> bool {
        self.version == other.version
    }
}

/// Borrow of the current project value.
pub struct ProjectReadGuard<'a, V: Send + Sync + 'static> {
    value: SharedGuard<V>,
    _scope: PhantomData<&'a ()>,
}

impl<V: Send + Sync + 'static> Deref for ProjectReadGuard<'_, V> {
    type Target = V;

    fn deref(&self) -> &V {
        self.value.deref()
    }
}

impl<V: Send + Sync + 'static> Project<V> {
    /// Reads the current value and subscribes to its source.
    pub fn read(&self) -> ProjectReadGuard<'_, V> {
        let _ = self.version.read();
        let _ = refresh_project(&self.inner);
        let value = self.inner.read().value.clone();
        ProjectReadGuard {
            value,
            _scope: PhantomData,
        }
    }

    /// Reads the current value if the item and field are present.
    pub fn read_opt(&self) -> Option<ProjectReadGuard<'_, V>> {
        let _ = self.version.read();
        let _ = refresh_project(&self.inner);
        let (present, value) = {
            let inner = self.inner.read();
            (inner.present, inner.value.clone())
        };
        present.then_some(ProjectReadGuard {
            value,
            _scope: PhantomData,
        })
    }

    /// Whether the item and projected field are present.
    pub fn is_present(&self) -> bool {
        let _ = self.version.read();
        let _ = refresh_project(&self.inner);
        self.inner.read().present
    }

    /// Publication version of the project, bumped only when the value changes.
    pub fn version(&self) -> u64 {
        *self.version.read()
    }

    /// Returns a shared, refcounted view of the current value.
    pub fn share(&self) -> SharedGuard<V> {
        let _ = refresh_project(&self.inner);
        self.inner.read().value.clone()
    }

    /// Runs the stored refresh and reports whether the read result changed.
    pub(crate) fn refresh(&self) -> bool {
        refresh_project(&self.inner)
    }

    /// Counter bumped whenever the cached value changed.
    pub(crate) fn generation(&self) -> u64 {
        self.inner.read().generation
    }

    /// Creates a project over an owned value that never changes.
    ///
    /// Test support: render probes use it without a mirrored source.
    #[doc(hidden)]
    pub fn from_value(value: V) -> Self {
        let inner = use_hook(|| {
            CopyValue::new(ProjectInner {
                value: SharedGuard::from_owned(value),
                fallback: None,
                present: true,
                generation: 0,
                context: std::ptr::null_mut(),
                refresh: refresh_fixed::<V>,
                drop_context: drop_fixed_context,
            })
        });
        let version = use_hook(|| Signal::new(0u64));
        Self { inner, version }
    }
}

/// Reports that a fixed value never changes.
unsafe fn refresh_fixed<V: Send + Sync + 'static>(_: &mut ProjectInner<V>) -> bool {
    false
}

/// Drops nothing for a project with no owned context.
unsafe fn drop_fixed_context(_: *mut ()) {}

/// Records a shared value and reports whether the read result changed.
fn apply_shared<V: PartialEq + Send + Sync + 'static>(
    inner: &mut ProjectInner<V>,
    next: SharedGuard<V>,
) -> bool {
    let changed = inner.value.deref() != next.deref();
    inner.value = next;
    let was_present = inner.present;
    inner.present = true;
    changed || !was_present
}

/// Restores the fallback or last value and reports whether the result changed.
fn apply_absent<V: PartialEq + Send + Sync + 'static>(inner: &mut ProjectInner<V>) -> bool {
    let next = match &inner.fallback {
        Some(fallback) => fallback.clone(),
        None => inner.value.clone(),
    };
    let changed = inner.value.deref() != next.deref() || inner.present;
    inner.value = next;
    inner.present = false;
    changed
}

/// Refreshes a borrowed project and reports whether the read result changed.
unsafe fn refresh_impl<S, V, P>(inner: &mut ProjectInner<V>) -> bool
where
    S: CollectionSource + 'static,
    V: Send + Sync + PartialEq + 'static,
    P: for<'a> Fn(&'a S::Item) -> Option<&'a V> + 'static,
{
    let context = inner.context;
    // SAFETY: context points at a live ProjectContext created for this project.
    let ctx = unsafe { &mut *(context as *mut ProjectContext<S, V, P>) };

    let Some(guard) = ctx.source.pin_item(ctx.entity) else {
        // Without a pin there is no item signal to subscribe to, so the source
        // version keeps the reader waking when the item appears.
        let _ = ctx.source.publish_version().read();
        let _ = ctx.source.membership_version().read();
        ctx.version = None;
        ctx.address = None;
        return apply_absent(inner);
    };
    let version = guard.pinned_version();

    if let Some(version) = version {
        if ctx.version == Some(version) {
            return false;
        }
    }

    let next = guard.try_project_opt(|item| (ctx.project)(item));
    match next {
        Some(next) => {
            ctx.version = next.pinned_version();
            ctx.address = next.address();
            apply_shared(inner, next.into_shared())
        }
        None => {
            ctx.version = version;
            ctx.address = None;
            apply_absent(inner)
        }
    }
}

/// Refreshes a mapped project and reports whether the output changed.
unsafe fn refresh_map_impl<S, T, W, P, M>(inner: &mut ProjectInner<W>) -> bool
where
    S: CollectionSource + 'static,
    T: PartialEq + Send + Sync + 'static,
    W: Send + Sync + PartialEq + 'static,
    P: for<'a> Fn(&'a S::Item) -> Option<&'a T> + 'static,
    M: Fn(&T) -> W + 'static,
{
    let context = inner.context;
    // SAFETY: context points at a live MappedContext created for this project.
    let ctx = unsafe { &mut *(context as *mut MappedContext<S, T, W, P, M>) };

    let Some(guard) = ctx.source.pin_item(ctx.entity) else {
        // Without a pin there is no item signal to subscribe to, so the source
        // version keeps the reader waking when the item appears.
        let _ = ctx.source.publish_version().read();
        let _ = ctx.source.membership_version().read();
        ctx.version = None;
        ctx.address = None;
        return apply_absent(inner);
    };
    let version = guard.pinned_version();

    if let (Some(version), Some(address)) = (version, ctx.address) {
        if ctx.version == Some(version) {
            // SAFETY: the pinned version proves address lies in this generation.
            if unsafe { guard.rebind::<T>(address) }.is_some() {
                // The source is unchanged, so the mapped output is unchanged.
                return false;
            }
            return false;
        }
    }

    let next = guard.try_project_opt(|item| (ctx.extract)(item));
    match next {
        Some(next) => {
            ctx.version = next.pinned_version();
            ctx.address = next.address();
            let output = (ctx.map)(&next);
            apply_shared(inner, SharedGuard::from_owned(output))
        }
        None => {
            ctx.version = version;
            ctx.address = None;
            apply_absent(inner)
        }
    }
}

/// Refreshes a fold and reports whether the output changed.
unsafe fn refresh_fold_impl<S, W, I, F>(inner: &mut ProjectInner<W>) -> bool
where
    S: CollectionSource + 'static,
    W: PartialEq + Send + Sync + 'static,
    I: Fn() -> W + 'static,
    F: Fn(&mut W, &S::Item) + 'static,
{
    let context = inner.context;
    // SAFETY: context points at a live FoldContext created for this project.
    let ctx = unsafe { &mut *(context as *mut FoldContext<S, I, F>) };
    let publish = *ctx.source.publish_version().read();
    let membership = *ctx.source.membership_version().read();
    if ctx.stamps == Some((publish, membership)) {
        return false;
    }
    ctx.stamps = Some((publish, membership));
    let mut acc = (ctx.init)();
    for entity in ctx.source.entities() {
        let Some(guard) = ctx.source.pin_item(entity) else {
            continue;
        };
        (ctx.fold)(&mut acc, &guard);
    }
    apply_shared(inner, SharedGuard::from_owned(acc))
}

/// Refreshes a field projection and reports whether the value changed.
unsafe fn refresh_field_impl<U, V, P>(inner: &mut ProjectInner<V>) -> bool
where
    U: Send + Sync + 'static,
    V: Send + Sync + PartialEq + 'static,
    P: for<'a> Fn(&'a U) -> &'a V + 'static,
{
    let context = inner.context;
    // SAFETY: context points at a live FieldContext created for this project.
    let ctx = unsafe { &mut *(context as *mut FieldContext<U, V, P>) };
    let parent = ctx.parent.share();
    let generation = ctx.parent.generation();
    if ctx.generation == generation {
        return false;
    }
    ctx.generation = generation;
    let ptr: *const V = (ctx.project)(&parent);
    // SAFETY: ptr points inside the generation retained by parent.
    let next = unsafe { parent.project(ptr) };
    apply_shared(inner, next)
}

unsafe fn drop_context<S, V, P>(context: *mut ())
where
    S: CollectionSource + 'static,
    V: Send + Sync + 'static,
{
    // SAFETY: context was produced by Box::into_raw with this exact type.
    drop(unsafe { Box::from_raw(context as *mut ProjectContext<S, V, P>) });
}

unsafe fn drop_map_context<S, T, W, P, M>(context: *mut ())
where
    S: CollectionSource + 'static,
    T: Send + Sync + 'static,
{
    // SAFETY: context was produced by Box::into_raw with this exact type.
    drop(unsafe { Box::from_raw(context as *mut MappedContext<S, T, W, P, M>) });
}

unsafe fn drop_fold_context<S, I, F>(context: *mut ())
where
    S: CollectionSource + 'static,
{
    // SAFETY: context was produced by Box::into_raw with this exact type.
    drop(unsafe { Box::from_raw(context as *mut FoldContext<S, I, F>) });
}

unsafe fn drop_field_context<U, V, P>(context: *mut ())
where
    U: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    // SAFETY: context was produced by Box::into_raw with this exact type.
    drop(unsafe { Box::from_raw(context as *mut FieldContext<U, V, P>) });
}

/// Runs the stored refresh for one project.
fn refresh_project<V: Send + Sync + 'static>(inner: &CopyValue<ProjectInner<V>>) -> bool {
    let mut guard = inner.write_unchecked();
    let inner = &mut *guard;
    let refresh = inner.refresh;
    // SAFETY: the trampoline matches the context stored beside it.
    let changed = unsafe { refresh(inner) };
    if changed {
        inner.generation += 1;
    }
    changed
}

/// Builds a strict project when a value is currently present.
fn build_strict<S, V, P>(
    entity: Entity,
    source: S,
    pending: &CopyValue<Option<P>>,
    version: Signal<u64>,
) -> Option<Project<V>>
where
    S: CollectionSource + 'static,
    V: Send + Sync + PartialEq + 'static,
    P: for<'a> Fn(&'a S::Item) -> Option<&'a V> + 'static,
{
    if pending.read().is_none() {
        return None;
    }
    let guard = source.pin_item(entity)?;
    let next = {
        let pending_read = pending.read();
        let project = pending_read.as_ref()?;
        guard.try_project_opt(|item| project(item))?
    };
    let mut pending = pending.write_unchecked();
    let project = pending.take()?;
    let context = Box::into_raw(Box::new(ProjectContext::<S, V, P> {
        source,
        entity,
        project,
        version: next.pinned_version(),
        address: next.address(),
        _marker: PhantomData,
    }));
    let inner = CopyValue::new(ProjectInner {
        value: next.into_shared(),
        fallback: None,
        present: true,
        generation: 0,
        context: context as *mut (),
        refresh: refresh_impl::<S, V, P>,
        drop_context: drop_context::<S, V, P>,
    });
    Some(Project { inner, version })
}

fn use_default_inner<S, V, P>(entity: Entity, source: S, project: P, fallback: V) -> Project<V>
where
    S: CollectionSource + 'static,
    V: Send + Sync + PartialEq + 'static,
    P: for<'a> Fn(&'a S::Item) -> Option<&'a V> + 'static,
{
    let version = use_signal(|| 0u64);
    let inner = use_hook(|| {
        let context = Box::into_raw(Box::new(ProjectContext::<S, V, P> {
            source,
            entity,
            project,
            version: None,
            address: None,
            _marker: PhantomData,
        }));
        let fallback = SharedGuard::from_owned(fallback);
        CopyValue::new(ProjectInner {
            value: fallback.clone(),
            fallback: Some(fallback),
            present: false,
            generation: 0,
            context: context as *mut (),
            refresh: refresh_impl::<S, V, P>,
            drop_context: drop_context::<S, V, P>,
        })
    });

    Project { inner, version }
}

fn use_mapped_inner<S, T, W, P, M>(
    entity: Entity,
    source: S,
    extract: P,
    map: M,
    fallback: W,
) -> Project<W>
where
    S: CollectionSource + 'static,
    T: PartialEq + Send + Sync + 'static,
    W: Send + Sync + PartialEq + 'static,
    P: for<'a> Fn(&'a S::Item) -> Option<&'a T> + 'static,
    M: Fn(&T) -> W + 'static,
{
    let version = use_signal(|| 0u64);
    let inner = use_hook(|| {
        let context = Box::into_raw(Box::new(MappedContext::<S, T, W, P, M> {
            source,
            entity,
            extract,
            map,
            version: None,
            address: None,
            _marker: PhantomData,
        }));
        let fallback = SharedGuard::from_owned(fallback);
        CopyValue::new(ProjectInner {
            value: fallback.clone(),
            fallback: Some(fallback),
            present: false,
            generation: 0,
            context: context as *mut (),
            refresh: refresh_map_impl::<S, T, W, P, M>,
            drop_context: drop_map_context::<S, T, W, P, M>,
        })
    });

    Project { inner, version }
}

fn use_fold_inner<S, W, I, F>(source: S, init: I, fold: F) -> Project<W>
where
    S: CollectionSource + 'static,
    W: PartialEq + Send + Sync + 'static,
    I: Fn() -> W + 'static,
    F: Fn(&mut W, &S::Item) + 'static,
{
    let version = use_signal(|| 0u64);
    let inner = use_hook(|| {
        let fallback = SharedGuard::from_owned(init());
        let context = Box::into_raw(Box::new(FoldContext::<S, I, F> {
            source,
            init,
            fold,
            stamps: None,
        }));
        CopyValue::new(ProjectInner {
            value: fallback.clone(),
            fallback: Some(fallback),
            present: false,
            generation: 0,
            context: context as *mut (),
            refresh: refresh_fold_impl::<S, W, I, F>,
            drop_context: drop_fold_context::<S, I, F>,
        })
    });

    Project { inner, version }
}

/// Creates a projected read handle over one field of a collection item.
///
/// Returns None while the item or field is absent. A returned project always
/// holds a value, and held copies keep their last known value.
pub fn use_project<S, V, P>((entity, source): (Entity, S), project: P) -> Option<Project<V>>
where
    S: CollectionSource + 'static,
    V: Send + Sync + PartialEq + 'static,
    P: for<'a> Fn(&'a S::Item) -> Option<&'a V> + 'static,
{
    let publish = source.publish_version();
    let membership = source.membership_version();
    let mut version = use_signal(|| 0u64);
    let pending: CopyValue<Option<P>> = use_hook(|| CopyValue::new(Some(project)));
    let slot: CopyValue<Option<Project<V>>> = use_hook(|| CopyValue::new(None));
    let mut created = use_signal(|| 0u64);

    let _ = use_hook(|| {
        if let Some(project) = build_strict(entity, source, &pending, version) {
            *slot.write_unchecked() = Some(project);
        }
    });

    use_effect(move || {
        let _ = publish.read();
        let _ = membership.read();
        if slot.read().is_none() {
            if let Some(project) = build_strict(entity, source, &pending, version) {
                *slot.write_unchecked() = Some(project);
                created += 1;
            }
        }
        if let Some(project) = *slot.read() {
            if project.refresh() {
                version += 1;
            }
        }
    });

    let _ = created.read();
    let project = *slot.read();
    project.filter(|project| project.is_present())
}

/// Creates a projected read handle that reads a fallback while absent.
pub fn use_project_or_default<S, V, P>(
    (entity, source): (Entity, S),
    project: P,
    fallback: V,
) -> Project<V>
where
    S: CollectionSource + 'static,
    V: Send + Sync + PartialEq + 'static,
    P: for<'a> Fn(&'a S::Item) -> Option<&'a V> + 'static,
{
    use_default_inner(entity, source, project, fallback)
}

/// Creates a derived read handle over one field of a collection item.
///
/// The source is compared by value, so the map runs only when it changed.
pub fn use_project_map_or_default<S, T, W, P, M>(
    (entity, source): (Entity, S),
    extract: P,
    map: M,
    fallback: W,
) -> Project<W>
where
    S: CollectionSource + 'static,
    T: PartialEq + Send + Sync + 'static,
    W: Send + Sync + PartialEq + 'static,
    P: for<'a> Fn(&'a S::Item) -> Option<&'a T> + 'static,
    M: Fn(&T) -> W + 'static,
{
    use_mapped_inner(entity, source, extract, map, fallback)
}

/// Creates a single accumulated value over all items of a collection.
///
/// The initializer runs once per refresh and the fold consumes every item.
pub fn use_project_fold<S, W, I, F>(source: S, init: I, fold: F) -> Project<W>
where
    S: CollectionSource + 'static,
    W: PartialEq + Send + Sync + 'static,
    I: Fn() -> W + 'static,
    F: Fn(&mut W, &S::Item) + 'static,
{
    use_fold_inner(source, init, fold)
}

/// Creates an infallible field projection over an existing project.
///
/// The parent always holds a value, so the child always holds one.
pub fn use_project_field<U, V, P>(parent: Project<U>, project: P) -> Project<V>
where
    U: Send + Sync + 'static,
    V: Send + Sync + PartialEq + 'static,
    P: for<'a> Fn(&'a U) -> &'a V + 'static,
{
    let version = use_signal(|| 0u64);
    let inner = use_hook(|| {
        let parent_guard = parent.share();
        let ptr: *const V = (project)(&parent_guard);
        // SAFETY: ptr points inside the generation retained by parent_guard.
        let value = unsafe { parent_guard.project(ptr) };
        let present = parent.is_present();
        let context = Box::into_raw(Box::new(FieldContext::<U, V, P> {
            parent,
            project,
            generation: 0,
            _marker: PhantomData,
        }));
        CopyValue::new(ProjectInner {
            value,
            fallback: None,
            present,
            generation: 0,
            context: context as *mut (),
            refresh: refresh_field_impl::<U, V, P>,
            drop_context: drop_field_context::<U, V, P>,
        })
    });

    Project { inner, version }
}

/// Context for an optional projection over another project.
struct FieldOptContext<U, V, P>
where
    U: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    parent: Project<U>,
    project: P,
    generation: u64,
    _marker: PhantomData<fn() -> V>,
}

/// Refreshes an optional field projection.
unsafe fn refresh_field_opt_impl<U, V, P>(inner: &mut ProjectInner<V>) -> bool
where
    U: Send + Sync + 'static,
    V: Send + Sync + PartialEq + 'static,
    P: for<'a> Fn(&'a U) -> Option<&'a V> + 'static,
{
    let context = inner.context;
    // SAFETY: context points at a live FieldOptContext created for this project.
    let ctx = unsafe { &mut *(context as *mut FieldOptContext<U, V, P>) };
    let parent = ctx.parent.share();
    let generation = ctx.parent.generation();
    if ctx.generation == generation {
        return false;
    }
    ctx.generation = generation;
    match (ctx.project)(&parent) {
        Some(ptr) => {
            // SAFETY: ptr points inside the generation retained by parent.
            let next = unsafe { parent.project(ptr) };
            apply_shared(inner, next)
        }
        None => apply_absent(inner),
    }
}

unsafe fn drop_field_opt_context<U, V, P>(context: *mut ())
where
    U: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    // SAFETY: context was produced by Box::into_raw with this exact type.
    drop(unsafe { Box::from_raw(context as *mut FieldOptContext<U, V, P>) });
}

/// Builds an optional field project when the projection is available.
fn build_field_opt<U, V, P>(
    parent: Project<U>,
    pending: &CopyValue<Option<P>>,
    version: Signal<u64>,
) -> Option<Project<V>>
where
    U: Send + Sync + 'static,
    V: Send + Sync + PartialEq + 'static,
    P: for<'a> Fn(&'a U) -> Option<&'a V> + 'static,
{
    if pending.read().is_none() {
        return None;
    }
    let parent_guard = parent.share();
    let ptr = {
        let pending_read = pending.read();
        let project = pending_read.as_ref()?;
        project(&parent_guard)?
    };
    // SAFETY: ptr points inside the generation retained by parent_guard.
    let value = unsafe { parent_guard.project(ptr) };
    let mut pending = pending.write_unchecked();
    let project = pending.take()?;
    let present = parent.is_present();
    let context = Box::into_raw(Box::new(FieldOptContext::<U, V, P> {
        parent,
        project,
        generation: 0,
        _marker: PhantomData,
    }));
    let inner = CopyValue::new(ProjectInner {
        value,
        fallback: None,
        present,
        generation: 0,
        context: context as *mut (),
        refresh: refresh_field_opt_impl::<U, V, P>,
        drop_context: drop_field_opt_context::<U, V, P>,
    });
    Some(Project { inner, version })
}

/// Creates an optional field projection over an existing project.
///
/// Returns None while the projected field is absent.
pub fn use_project_field_opt<U, V, P>(parent: Project<U>, project: P) -> Option<Project<V>>
where
    U: Send + Sync + 'static,
    V: Send + Sync + PartialEq + 'static,
    P: for<'a> Fn(&'a U) -> Option<&'a V> + 'static,
{
    let mut version = use_signal(|| 0u64);
    let pending: CopyValue<Option<P>> = use_hook(|| CopyValue::new(Some(project)));
    let slot: CopyValue<Option<Project<V>>> = use_hook(|| CopyValue::new(None));
    let mut created = use_signal(|| 0u64);

    let _ = use_hook(|| {
        if let Some(project) = build_field_opt(parent, &pending, version) {
            *slot.write_unchecked() = Some(project);
        }
    });

    use_effect(move || {
        let _ = parent.read();
        if slot.read().is_none() {
            if let Some(project) = build_field_opt(parent, &pending, version) {
                *slot.write_unchecked() = Some(project);
                created += 1;
            }
        }
        if let Some(project) = *slot.read() {
            if project.refresh() {
                version += 1;
            }
        }
    });

    let _ = created.read();
    let project = *slot.read();
    project.filter(|project| project.is_present())
}
