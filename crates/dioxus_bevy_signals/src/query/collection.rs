//! Collection level projections over mirrored query items.

use std::collections::{HashMap, HashSet};
use std::marker::PhantomData;

use bevy_ecs::entity::Entity;
use bevy_ecs::query::QueryFilter;
use dioxus_core::use_hook;
use dioxus_hooks::{use_effect, use_signal};
use dioxus_signals::{CopyValue, ReadableExt, Signal, WritableExt};
use queued_signal::state::ProjectedReadGuard;

use super::projection::{FilterInner, make_filter};
use super::{
    ComponentMirrorHandle, DioxusComponentSync, DioxusQuerySync, MirrorQueryData,
    MirrorQuerySignalHandle, SharedQueryData, use_bevy_query_handle,
};

/// Readable source of accepted query items.
pub trait CollectionSource: Copy + PartialEq {
    /// Accepted value of one item.
    type Item: Send + Sync + 'static;
    /// Exact change marker for one item.
    type Stamp: Copy + Eq + 'static;

    /// Pins the accepted value for one entity.
    fn pin_item(&self, entity: Entity) -> Option<ProjectedReadGuard<Self::Item>>;
    /// Accepted entities in stable order.
    fn entities(&self) -> Vec<Entity>;
    /// Change marker for one entity, read without a pin.
    fn item_stamp(&self, entity: Entity) -> Option<Self::Stamp>;
    /// Signal bumped when an item value may have changed.
    fn publish_version(&self) -> Signal<u64>;
    /// Signal bumped when accepted membership changes.
    fn membership_version(&self) -> Signal<u64>;
    /// Mirrored component handle for one component of an item.
    fn component_handle<T: DioxusComponentSync>(
        &self,
        _entity: Entity,
    ) -> Option<ComponentMirrorHandle<T>> {
        None
    }
}

/// Accepted entities in stable order.
#[derive(Clone, Debug, Default, PartialEq)]
struct AcceptSet {
    order: Vec<Entity>,
}

impl AcceptSet {
    /// Replaces the order and reports whether membership changed.
    fn replace(&mut self, order: Vec<Entity>) -> bool {
        if self.order == order {
            return false;
        }
        self.order = order;
        true
    }
}

/// Cached acceptance of one root item.
struct RootEntry<Stamp> {
    stamp: Stamp,
    accepted: bool,
}

/// Cached projection of one derived item.
struct DerivedEntry<Stamp, V> {
    stamp: Stamp,
    version: Option<u64>,
    address: *const V,
}

/// Erased projection call into one stored link.
type LinkCall<V> = unsafe fn(*const (), *const ()) -> Option<*const V>;

/// Owned, type erased projection link.
struct Link<V> {
    state: *const (),
    call: LinkCall<V>,
    drop: unsafe fn(*mut ()),
}

impl<V> Drop for Link<V> {
    fn drop(&mut self) {
        // SAFETY: state was produced by Box::into_raw for this link.
        unsafe { (self.drop)(self.state as *mut ()) }
    }
}

unsafe fn call_link<V, U, P>(state: *const (), item: *const ()) -> Option<*const V>
where
    P: for<'a> Fn(&'a U) -> Option<&'a V>,
{
    // SAFETY: state points at the closure boxed by make_link for this type.
    let project = unsafe { &*(state as *const P) };
    // SAFETY: item points at the value pinned by the caller.
    let item = unsafe { &*(item as *const U) };
    project(item).map(|value| value as *const V)
}

unsafe fn drop_link<P>(state: *mut ()) {
    // SAFETY: state was produced by Box::into_raw with this exact type.
    drop(unsafe { Box::from_raw(state as *mut P) });
}

fn make_link<V, U, P>(project: P) -> Link<V>
where
    V: 'static,
    U: 'static,
    P: for<'a> Fn(&'a U) -> Option<&'a V> + 'static,
{
    Link {
        state: Box::into_raw(Box::new(project)) as *const (),
        call: call_link::<V, U, P>,
        drop: drop_link::<P>,
    }
}

/// Root collection over a mirrored query.
pub struct RootCollection<Q, F, U>
where
    Q: DioxusQuerySync + SharedQueryData + 'static,
    F: QueryFilter + 'static,
    U: Send + Sync + 'static,
{
    handle: MirrorQuerySignalHandle<Q, F>,
    filter: CopyValue<FilterInner<Q, U>>,
    accepted: CopyValue<AcceptSet>,
    membership: Signal<u64>,
}

impl<Q, F, U> Copy for RootCollection<Q, F, U>
where
    Q: DioxusQuerySync + SharedQueryData + 'static,
    F: QueryFilter + 'static,
    U: Send + Sync + 'static,
{
}

impl<Q, F, U> Clone for RootCollection<Q, F, U>
where
    Q: DioxusQuerySync + SharedQueryData + 'static,
    F: QueryFilter + 'static,
    U: Send + Sync + 'static,
{
    fn clone(&self) -> Self {
        *self
    }
}

impl<Q, F, U> PartialEq for RootCollection<Q, F, U>
where
    Q: DioxusQuerySync + SharedQueryData + 'static,
    F: QueryFilter + 'static,
    U: Send + Sync + 'static,
{
    fn eq(&self, other: &Self) -> bool {
        self.membership == other.membership
    }
}

impl<Q, F, U> RootCollection<Q, F, U>
where
    Q: DioxusQuerySync + SharedQueryData + 'static,
    F: QueryFilter + 'static,
    U: Send + Sync + 'static,
{
    /// Signal bumped when the accepted entity list changes.
    pub fn membership_version(&self) -> Signal<u64> {
        self.membership
    }

    /// Mirrored component handle for one component of an item.
    pub fn component_handle<T: DioxusComponentSync>(
        &self,
        entity: Entity,
    ) -> Option<ComponentMirrorHandle<T>> {
        let handles = self.handle.get(entity)?;
        Q::handle_of::<T>(&handles).cloned()
    }

    /// Iterates the mirrored handles of every accepted entity.
    pub fn iter(&self) -> RootCollectionIter<Q, F> {
        let _ = self.membership.read();
        RootCollectionIter {
            entities: self.accepted.read().order.clone().into_iter(),
            handle: self.handle,
        }
    }
}

impl<Q, F, U> IntoIterator for RootCollection<Q, F, U>
where
    Q: DioxusQuerySync + SharedQueryData + 'static,
    F: QueryFilter + 'static,
    U: Send + Sync + 'static,
{
    type Item = Q::MirrorItemHandles;
    type IntoIter = RootCollectionIter<Q, F>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a, Q, F, U> IntoIterator for &'a RootCollection<Q, F, U>
where
    Q: DioxusQuerySync + SharedQueryData + 'static,
    F: QueryFilter + 'static,
    U: Send + Sync + 'static,
{
    type Item = Q::MirrorItemHandles;
    type IntoIter = RootCollectionIter<Q, F>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Iterator over the accepted mirrored handles of a root collection.
pub struct RootCollectionIter<Q, F>
where
    Q: MirrorQueryData + 'static,
    F: QueryFilter + 'static,
{
    entities: std::vec::IntoIter<Entity>,
    handle: MirrorQuerySignalHandle<Q, F>,
}

impl<Q, F> Iterator for RootCollectionIter<Q, F>
where
    Q: MirrorQueryData + 'static,
    F: QueryFilter + 'static,
{
    type Item = Q::MirrorItemHandles;

    fn next(&mut self) -> Option<Self::Item> {
        for entity in self.entities.by_ref() {
            if let Some(item) = self.handle.get(entity) {
                return Some(item);
            }
        }
        None
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, Some(self.entities.len()))
    }
}

impl<Q, F, U> CollectionSource for RootCollection<Q, F, U>
where
    Q: DioxusQuerySync + SharedQueryData + 'static,
    F: QueryFilter + 'static,
    U: Send + Sync + 'static,
{
    type Item = U;
    type Stamp = Q::Stamp;

    fn pin_item(&self, entity: Entity) -> Option<ProjectedReadGuard<U>> {
        let handles = self.handle.get(entity)?;
        let filter = self.filter.read();
        Q::project_with::<U>(&handles, |shared| {
            Some((filter.call)(filter.state, shared, PhantomData)? as *const U)
        })
    }

    fn entities(&self) -> Vec<Entity> {
        self.accepted.read().order.clone()
    }

    fn item_stamp(&self, entity: Entity) -> Option<Q::Stamp> {
        let handles = self.handle.get(entity)?;
        Some(Q::stamp(&handles))
    }

    fn publish_version(&self) -> Signal<u64> {
        self.handle.version
    }

    fn membership_version(&self) -> Signal<u64> {
        self.membership
    }

    fn component_handle<T: DioxusComponentSync>(
        &self,
        entity: Entity,
    ) -> Option<ComponentMirrorHandle<T>> {
        let handles = self.handle.get(entity)?;
        Q::handle_of::<T>(&handles).cloned()
    }
}

/// Narrowed collection derived from a parent collection.
pub struct QueryProject<S, V>
where
    S: CollectionSource + 'static,
    V: Send + Sync + 'static,
{
    source: S,
    link: CopyValue<Link<V>>,
    accepted: CopyValue<AcceptSet>,
    cache: CopyValue<HashMap<Entity, DerivedEntry<S::Stamp, V>>>,
    membership: Signal<u64>,
}

impl<S, V> Copy for QueryProject<S, V>
where
    S: CollectionSource + 'static,
    V: Send + Sync + 'static,
{
}

impl<S, V> Clone for QueryProject<S, V>
where
    S: CollectionSource + 'static,
    V: Send + Sync + 'static,
{
    fn clone(&self) -> Self {
        *self
    }
}

impl<S, V> PartialEq for QueryProject<S, V>
where
    S: CollectionSource + 'static,
    V: Send + Sync + 'static,
{
    fn eq(&self, other: &Self) -> bool {
        self.membership == other.membership
    }
}

impl<S, V> QueryProject<S, V>
where
    S: CollectionSource + 'static,
    V: Send + Sync + 'static,
{
    /// Signal bumped when the accepted entity list changes.
    pub fn membership_version(&self) -> Signal<u64> {
        self.membership
    }

    /// Iterates the accepted entities and their pinned values.
    pub fn iter(&self) -> impl Iterator<Item = (Entity, ProjectedReadGuard<V>)> + '_ {
        let _ = self.membership.read();
        let entities = self.accepted.read().order.clone();
        entities
            .into_iter()
            .filter_map(move |entity| self.pin_item(entity).map(|value| (entity, value)))
    }
}

impl<S, V> CollectionSource for QueryProject<S, V>
where
    S: CollectionSource + 'static,
    V: Send + Sync + 'static,
{
    type Item = V;
    type Stamp = S::Stamp;

    fn pin_item(&self, entity: Entity) -> Option<ProjectedReadGuard<V>> {
        let guard = self.source.pin_item(entity)?;
        let version = guard.pinned_version();
        let cached = self
            .cache
            .read()
            .get(&entity)
            .map(|entry| (entry.version, entry.address));
        let address = match cached {
            Some((cached_version, address))
                if cached_version.is_some() && cached_version == version =>
            {
                address
            }
            _ => {
                let link = self.link.read();
                let item = (&*guard) as *const S::Item as *const ();
                // SAFETY: item points at the value pinned by guard.
                let address = unsafe { (link.call)(link.state, item) }?;
                let stamp = self.source.item_stamp(entity)?;
                self.cache.write_unchecked().insert(
                    entity,
                    DerivedEntry {
                        stamp,
                        version,
                        address,
                    },
                );
                address
            }
        };
        // SAFETY: the pinned version proves address lies in the pinned generation.
        unsafe { guard.rebind(address) }
    }

    fn entities(&self) -> Vec<Entity> {
        self.accepted.read().order.clone()
    }

    fn item_stamp(&self, entity: Entity) -> Option<S::Stamp> {
        self.source.item_stamp(entity)
    }

    fn publish_version(&self) -> Signal<u64> {
        self.source.publish_version()
    }

    fn membership_version(&self) -> Signal<u64> {
        self.membership
    }

    fn component_handle<T: DioxusComponentSync>(
        &self,
        entity: Entity,
    ) -> Option<ComponentMirrorHandle<T>> {
        self.source.component_handle::<T>(entity)
    }
}

fn refresh_root<Q, F, U>(
    handle: &MirrorQuerySignalHandle<Q, F>,
    filter: &CopyValue<FilterInner<Q, U>>,
    cache: &CopyValue<HashMap<Entity, RootEntry<Q::Stamp>>>,
    accepted: &CopyValue<AcceptSet>,
) -> bool
where
    Q: DioxusQuerySync + SharedQueryData + 'static,
    F: QueryFilter + 'static,
    U: Send + Sync + 'static,
{
    let mut order = Vec::new();
    let mut present = HashSet::new();
    {
        let mut cache = cache.write_unchecked();
        let filter = filter.read();
        for item in handle.iter() {
            let entity = Q::handles_entity(&item);
            let stamp = Q::stamp(&item);
            let is_accepted = match cache.get(&entity) {
                Some(entry) if entry.stamp == stamp => entry.accepted,
                _ => {
                    let is_accepted = Q::project_with::<U>(&item, |shared| {
                        Some((filter.call)(filter.state, shared, PhantomData)? as *const U)
                    })
                    .is_some();
                    cache.insert(
                        entity,
                        RootEntry {
                            stamp,
                            accepted: is_accepted,
                        },
                    );
                    is_accepted
                }
            };
            if is_accepted {
                present.insert(entity);
                order.push(entity);
            }
        }
        cache.retain(|entity, _| present.contains(entity));
    }
    accepted.write_unchecked().replace(order)
}

fn refresh_collection<S, V>(
    source: &S,
    link: &CopyValue<Link<V>>,
    cache: &CopyValue<HashMap<Entity, DerivedEntry<S::Stamp, V>>>,
    accepted: &CopyValue<AcceptSet>,
) -> bool
where
    S: CollectionSource + 'static,
    V: Send + Sync + 'static,
{
    let mut order = Vec::new();
    let mut present = HashSet::new();
    {
        let mut cache = cache.write_unchecked();
        for entity in source.entities() {
            let Some(stamp) = source.item_stamp(entity) else {
                continue;
            };
            if let Some(entry) = cache.get(&entity) {
                if entry.stamp == stamp {
                    present.insert(entity);
                    order.push(entity);
                    continue;
                }
            }
            let Some(guard) = source.pin_item(entity) else {
                continue;
            };
            let version = guard.pinned_version();
            let link = link.read();
            let item = (&*guard) as *const S::Item as *const ();
            // SAFETY: item points at the value pinned by guard.
            let Some(address) = (unsafe { (link.call)(link.state, item) }) else {
                continue;
            };
            cache.insert(
                entity,
                DerivedEntry {
                    stamp,
                    version,
                    address,
                },
            );
            present.insert(entity);
            order.push(entity);
        }
        cache.retain(|entity, _| present.contains(entity));
    }
    accepted.write_unchecked().replace(order)
}

/// Creates the root collection over a mirrored query.
///
/// The root filter runs once per item, then only for items whose component
/// versions changed. The output value `U` is inferred from the filter.
pub fn use_bevy_query<Q, F, U>(
    filter: impl for<'a> Fn(Q::Shared<'a>, PhantomData<&'a ()>) -> Option<&'a U> + 'static,
) -> RootCollection<Q, F, U>
where
    Q: DioxusQuerySync + SharedQueryData + 'static,
    F: QueryFilter + 'static,
    U: Send + Sync + 'static,
{
    let handle = use_bevy_query_handle::<Q, F>();
    let filter = use_hook(|| CopyValue::new(make_filter::<Q, U, _>(filter)));
    let accepted = use_hook(|| CopyValue::new(AcceptSet::default()));
    let cache: CopyValue<HashMap<Entity, RootEntry<Q::Stamp>>> =
        use_hook(|| CopyValue::new(HashMap::new()));
    let mut membership = use_signal(|| 0u64);

    // Populate the accepted set during the first render.
    let _ = use_hook(|| refresh_root(&handle, &filter, &cache, &accepted));

    use_effect(move || {
        let _ = handle.version.read();
        if refresh_root(&handle, &filter, &cache, &accepted) {
            membership += 1;
        }
    });

    RootCollection {
        handle,
        filter,
        accepted,
        membership,
    }
}

/// Derives a narrower collection from a parent collection.
///
/// The link runs once per item, then only for items whose change marker moved.
/// The output value `V` is inferred from the link.
pub fn use_project_query<S, V, P>(source: S, project: P) -> QueryProject<S, V>
where
    S: CollectionSource + 'static,
    V: Send + Sync + 'static,
    P: for<'a> Fn(&'a S::Item) -> Option<&'a V> + 'static,
{
    let link = use_hook(|| CopyValue::new(make_link::<V, S::Item, P>(project)));
    let accepted = use_hook(|| CopyValue::new(AcceptSet::default()));
    let cache: CopyValue<HashMap<Entity, DerivedEntry<S::Stamp, V>>> =
        use_hook(|| CopyValue::new(HashMap::new()));
    let mut membership = use_signal(|| 0u64);

    let _ = use_hook(|| refresh_collection(&source, &link, &cache, &accepted));

    use_effect(move || {
        let _ = source.publish_version().read();
        let _ = source.membership_version().read();
        if refresh_collection(&source, &link, &cache, &accepted) {
            membership += 1;
        }
    });

    QueryProject {
        source,
        link,
        accepted,
        cache,
        membership,
    }
}
