//! Bevy query mirroring via QueuedSignals.
//!
//! Provides [`use_bevy_query`] and [`use_bevy_single`] to create dioxus-side
//! signal mirrors of bevy queries, with automatic bidirectional synchronization.

use std::{
    any::{Any, TypeId},
    collections::{HashMap, HashSet},
    fmt::Debug,
    marker::PhantomData,
    ptr::NonNull,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

pub mod collection;
pub mod component;
mod macros;
pub mod project;
pub mod projection;
pub mod single;

pub use collection::{
    CollectionSource, QueryProject, RootCollection, use_bevy_query, use_project_query,
};
pub use project::{
    Project, ProjectReadGuard, use_project, use_project_field, use_project_field_opt,
    use_project_fold, use_project_map_or_default, use_project_or_default,
};
pub use projection::{FilterFn, SharedQueryData};

use crate::macros::*;

use crate::schedules::{DioxusSyncLast, DioxusSyncPostUpdate};
use bevy_ecs::{
    component::Mutable,
    prelude::*,
    query::{IterQueryData, QueryData, QueryFilter},
    world::CommandQueue,
};
use dioxus_core::use_drop;
use dioxus_hooks::{use_context, use_effect, use_future, use_memo, use_signal};
use dioxus_signals::{Memo, ReadableExt, Signal, WritableExt};
use queued_signal::state::{
    HealthStatus, QueuedSignal, SharedWriterDriver, SignalReadGuard, TrackedReadGuard,
    WriterDriver,
};
use tokio::sync::oneshot;
use trait_set::trait_set;

use crate::{CommandQueueSender, add_systems_through_world};

trait_set! {
    /// Component that can be synced with dioxus.
    pub trait DioxusComponentSync = Component<Mutability = Mutable> + Clone + 'static;
    /// Mirror query data that is Send + Sync.
    pub trait DioxusQuerySync = MirrorQueryData + Send + Sync;
}

/// Error state for a query that does not resolve to a single value.
#[derive(Clone, Debug, PartialEq)]
pub enum QueryNoneState {
    // GENERAL QUERY ERRORS
    /// Query not yet initialized down stream
    NotInitialized,

    // Single<...> QUERY ERRORS
    /// The query matched zero entities.
    NoMatchingEntity,
    /// The query matched more than one entity. Contains all matching [`Entity`] IDs.
    MoreThanOneEntity(Vec<Entity>),
}

impl From<QueryNoneState> for String {
    fn from(value: QueryNoneState) -> Self {
        match value {
            QueryNoneState::NotInitialized => "Not initialized".into(),
            QueryNoneState::NoMatchingEntity => "No matching entities".into(),
            QueryNoneState::MoreThanOneEntity(entities) => {
                format!("more than one matching entity: {:#?}", entities)
            }
        }
    }
}

impl std::fmt::Display for QueryNoneState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            QueryNoneState::NotInitialized => write!(f, "Not initialized"),
            QueryNoneState::NoMatchingEntity => write!(f, "No matching entities"),
            QueryNoneState::MoreThanOneEntity(entities) => {
                write!(f, "more than one matching entity: {:#?}", entities)
            }
        }
    }
}

/// Tick the writer driver for each component mirror.
fn drive_component_signals<T: DioxusComponentSync>(mut components: Query<&mut DioxusMirror<T>>) {
    for mut component in &mut components {
        let old_version = component.version.load(std::sync::atomic::Ordering::Relaxed);
        component.driver.tick(Duration::ZERO);
        let new_version = component.version.load(std::sync::atomic::Ordering::Relaxed);
        // Only mark as changed if the signal published,
        // avoiding unnecessary change detection on idle ticks.
        if new_version != old_version {
            component.set_changed();
        }
    }
}

fn drive_query_signal<Q: DioxusQuerySync + 'static, F: QueryFilter + 'static>(
    driver: ResMut<MirrorQueryWriteDriver<Q, F>>,
) {
    driver.0.tick(Duration::ZERO);
}

/// Mirrored version of a bevy component with query infrastructure.
#[derive(Component)]
pub struct DioxusMirror<T: DioxusComponentSync> {
    /// The queued signal holding the component's value.
    pub value: QueuedSignal<T>,

    /// Driver for ticking the signal associated with this component.
    pub(crate) driver: Arc<SharedWriterDriver<T>>,

    /// Atomic version counter for change detection.
    pub version: Arc<AtomicU64>,
}

/// Tracking component counting active query references.
#[derive(Component)]
pub struct DioxusTrackingQueries<T: DioxusComponentSync> {
    /// Per-query-type tracking reference counts.
    pub tracking_counts: HashMap<(TypeId, TypeId), i32>,
    _component: PhantomData<T>,
}

impl<T: DioxusComponentSync + Debug> Debug for DioxusMirror<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DioxusMirror")
            .field("value", &self.value)
            .field("driver", &self.driver)
            .finish()
    }
}

impl<T: DioxusComponentSync> DioxusMirror<T> {
    /// Obtain a lightweight handle to this component mirror.
    pub fn handle(&self) -> ComponentMirrorHandle<T> {
        ComponentMirrorHandle {
            value: self.value.clone(),
        }
    }
}

/// Dioxus handle for a bevy-side mirrored component.
#[derive(Clone)]
pub struct ComponentMirrorHandle<T: DioxusComponentSync> {
    /// The signal handle for the mirrored value.
    pub value: QueuedSignal<T>,
}

/// Total number of active dioxus components using this query.
#[derive(Resource)]
pub struct MirrorQueryHandleCount<Q: MirrorQueryData, F: QueryFilter> {
    /// Current count of active handles.
    pub count: i32,
    _phantom: fn() -> PhantomData<(Q, F)>,
}

impl<Q: MirrorQueryData, F: QueryFilter> Default for MirrorQueryHandleCount<Q, F> {
    fn default() -> Self {
        Self {
            count: Default::default(),
            _phantom: || Default::default(),
        }
    }
}

/// Whether any dioxus component currently needs this query.
#[derive(Resource)]
pub struct MirrorQueryActive<Q: MirrorQueryData, F: QueryFilter> {
    /// Whether any dioxus component currently needs this query.
    pub active: bool,
    _phantom: fn() -> PhantomData<(Q, F)>,
}

impl<Q: MirrorQueryData, F: QueryFilter> PartialEq for MirrorQueryActive<Q, F> {
    fn eq(&self, other: &Self) -> bool {
        self.active == other.active
    }
}

impl<Q: MirrorQueryData, F: QueryFilter> Default for MirrorQueryActive<Q, F> {
    fn default() -> Self {
        Self {
            active: Default::default(),
            _phantom: || Default::default(),
        }
    }
}

impl<T: DioxusComponentSync> std::ops::Deref for ComponentMirrorHandle<T> {
    type Target = QueuedSignal<T>;

    fn deref(&self) -> &Self::Target {
        &self.value
    }
}

/// Compares the mirrored values behind two handles.
impl<T: DioxusComponentSync + PartialEq> PartialEq for ComponentMirrorHandle<T> {
    fn eq(&self, other: &Self) -> bool {
        *self.value.read() == *other.value.read()
    }
}

fn query_to_tracking_id<Q: DioxusQuerySync, F: QueryFilter + 'static>() -> (TypeId, TypeId) {
    (TypeId::of::<Q::MirrorItem>(), TypeId::of::<F>())
}

impl<T: DioxusComponentSync> DioxusMirror<T> {
    /// initialize DioxusMirror and decompose it into its other dependent components (for impl Bundle)
    pub fn init_and_decompose<Q: DioxusQuerySync, F: QueryFilter + 'static>(
        value: T,
    ) -> (Self, DioxusTrackingQueries<T>) {
        let mut driver = WriterDriver::new(value.clone());

        let version = Arc::new(AtomicU64::new(0));
        driver.set_publish_counter(version.clone());

        let driver = SharedWriterDriver::from_driver(driver);
        let op_tx = driver.op_tx().clone();
        let queued_state = driver.queued_state().clone();

        let driver_arc = Arc::new(driver);

        let mut map = HashMap::new();
        map.insert(query_to_tracking_id::<Q, F>(), 0);
        (
            Self {
                value: QueuedSignal::from_parts(queued_state, Some(driver_arc.clone()), op_tx),
                driver: driver_arc,
                version,
            },
            DioxusTrackingQueries {
                tracking_counts: map,
                _component: PhantomData,
            },
        )
    }
}

/// Entities whose component was just written from a dioxus mirror.
#[derive(Resource)]
struct RecentlySyncedToComponent<T: DioxusComponentSync> {
    entities: HashSet<Entity>,
    _marker: PhantomData<T>,
}

impl<T: DioxusComponentSync> Default for RecentlySyncedToComponent<T> {
    fn default() -> Self {
        Self {
            entities: HashSet::new(),
            _marker: PhantomData,
        }
    }
}

/// Copies a dioxus-side signal value back into the bevy component.
#[allow(clippy::type_complexity)]
fn sync_component_to_mirror<T: DioxusComponentSync>(
    components: Query<(Entity, &mut DioxusMirror<T>, &mut T), Changed<DioxusMirror<T>>>,
    mut last_versions: Local<HashMap<Entity, u64>>,
    mut recently_written: ResMut<RecentlySyncedToComponent<T>>,
) {
    for (entity, mut mirror, mut value) in components {
        let current_version = mirror.version.load(Ordering::Acquire);
        // First time seeing this entity: always sync so that no
        // dioxus-side mutation is silently dropped.
        let is_changed = match last_versions.get(&entity) {
            Some(last) => &current_version != last,
            None => true,
        };
        if is_changed {
            *value = mirror.value.read().clone();
            recently_written.entities.insert(entity);
            mirror.set_changed();
            last_versions.insert(entity, current_version);
        }
    }
}

fn delete_unused_mirrors<T: DioxusComponentSync>(
    mut commands: Commands,
    trackers: Query<(Entity, &DioxusTrackingQueries<T>), Changed<DioxusTrackingQueries<T>>>,
) {
    for (entity, tracker) in &trackers {
        if tracker.tracking_counts.is_empty() {
            commands
                .entity(entity)
                .remove::<DioxusMirror<T>>()
                .remove::<DioxusTrackingQueries<T>>();
        }
    }
}

/// Sync bevy components to their changed mirrors.
#[allow(clippy::type_complexity)]
fn sync_mirror_to_component<T: DioxusComponentSync>(
    mut components: Query<
        (Entity, &T, &DioxusMirror<T>),
        (With<DioxusTrackingQueries<T>>, Changed<T>),
    >,
    mut recently_written: ResMut<RecentlySyncedToComponent<T>>,
) {
    for (entity, value, mirror) in &mut components {
        if recently_written.entities.remove(&entity) {
            continue;
        }
        mirror.value.set_value(value.clone());
    }
}

/// Accumulates tracking delta requests for batch processing.
#[derive(Resource)]
struct PendingQueryTrackingDeltas<Q: MirrorQueryData, F: QueryFilter> {
    /// Cumulative tracking delta.
    pending: i32,
    _querydata: fn() -> PhantomData<Q>,
    _filter: fn() -> PhantomData<F>,
}

impl<Q: MirrorQueryData, F: QueryFilter> Default for PendingQueryTrackingDeltas<Q, F> {
    fn default() -> Self {
        Self {
            pending: Default::default(),
            _querydata: || Default::default(),
            _filter: || Default::default(),
        }
    }
}

/// Command updating tracking reference counts for a query.
pub struct UpdateTrackingQueries<Q: DioxusQuerySync, F: QueryFilter> {
    /// The tracking delta (+1 for mount, -1 for unmount).
    pub delta: i32,
    pub(crate) _phantom: fn() -> PhantomData<(Q, F)>,
}

impl<Q: DioxusQuerySync + 'static, F: QueryFilter + 'static> Command
    for UpdateTrackingQueries<Q, F>
{
    type Out = ();

    fn apply(self, world: &mut World) {
        let mut pending_delta = world.get_resource_or_init::<PendingQueryTrackingDeltas<Q, F>>();
        pending_delta.pending += self.delta;
    }
}

/// Apply tracking query deltas to relevant mirrored components.
fn apply_tracking_queries_delta<Q: DioxusQuerySync + 'static, F: QueryFilter + 'static>(
    mirror_components: Query<Q::TrackingQueriesQuerydataMut, F>,
    mut pending_tracking_delta: ResMut<PendingQueryTrackingDeltas<Q, F>>,
    mut handle_count: ResMut<MirrorQueryHandleCount<Q, F>>,
    mut active: ResMut<MirrorQueryActive<Q, F>>,
) {
    let delta = pending_tracking_delta.bypass_change_detection().pending;
    if delta != 0 {
        debug!("applying delta {}", delta);
        for item in mirror_components {
            Q::apply_tracking_delta::<F>(item, delta);
        }
        handle_count.bypass_change_detection().count += delta;
        active.bypass_change_detection().active = handle_count.bypass_change_detection().count > 0;
        pending_tracking_delta.bypass_change_detection().pending = 0;
    }
}

#[derive(Resource)]
/// Marker indicating a query's mirror systems have been registered and initialized.
pub struct QueryMirrorInitialized<Q: QueryData, F: QueryFilter> {
    initialized: bool,
    _querydata: fn() -> PhantomData<Q>,
    _filter: fn() -> PhantomData<F>,
}

/// Synchronize a bevy query's results into the dioxus signal mirror.
pub fn sync_query_mirror_to_signal<T: DioxusQuerySync + 'static, F: QueryFilter + 'static>(
    components_without_signals: Query<T, (F, T::MirrorSignalsWithoutFilter)>,
    changed_mirrors: Query<T::MirrorSignalsQueryDataImMut, (F, T::MirrorSignalsChangedFilter)>,
    mirror_components: Query<T::MirrorSignalsQueryDataImMut, F>,
    mirror_signal: ResMut<MirrorQuerySignal<T, F>>,
    mut commands: Commands,
    mut init_status: ResMut<QueryMirrorInitialized<T, F>>,
    // Track known entities to detect insertions and removals.
    mut known_entities: Local<HashSet<Entity>>,
) {
    // Pre-init: spawn mirrors and wait for all entities to be ready.
    if !init_status.initialized {
        // Expensive Without+Or filter is only paid on pre-init ticks.
        // Once init completes, this block is skipped.
        if components_without_signals.count() == 0 {
            let current_map = mirror_components
                .iter()
                .map(|item| (T::get_mirror_entity(&item), T::clone_dioxus_signals(&item)))
                .collect::<HashMap<_, _>>();
            let reflect = mirror_signal.0.read().reflect.clone();
            mirror_signal.0.set_value(MirrorQuery {
                value: current_map,
                reflect,
                _marker: PhantomData,
            });
            init_status.initialized = true;

            *known_entities = mirror_components
                .iter()
                .map(|item| T::get_mirror_entity(&item))
                .collect();
            trace!(
                "finished initializing component mirror to: {}",
                known_entities.len()
            );
        } else {
            // Pre-init: spawn mirrors for entities that need them
            for item in components_without_signals {
                trace!("component without signal found");
                let entity = T::get_query_entity(&item);
                let bundle = T::get_mirror_bundle::<F>(item);
                commands.entity(entity).insert_if_new(bundle);
            }
        }
        return;
    }

    // Post-init: detect new entities needing mirrors.
    for item in components_without_signals {
        trace!("component without signal found");
        let entity = T::get_query_entity(&item);
        let bundle = T::get_mirror_bundle::<F>(item);
        commands.entity(entity).insert_if_new(bundle);
    }

    // Remove entities that left the mirror set since the last tick.
    let mut removed_entities: Vec<Entity> = Vec::new();
    known_entities.retain(|e| {
        if mirror_components.contains(*e) {
            true
        } else {
            removed_entities.push(*e);
            false
        }
    });

    // Collect entities whose mirrors published changes this tick.
    // Changed also matches newly added mirrors, covering insertions.
    let mut changed_entities: Vec<(Entity, T::MirrorItemHandles)> = Vec::new();
    for item in changed_mirrors.iter() {
        let entity = T::get_mirror_entity(&item);
        known_entities.insert(entity);
        changed_entities.push((entity, T::clone_dioxus_signals(&item)));
    }

    // Reconcile when the entity count disagrees with the tracked set.
    // This catches entities that started matching the filter without
    // publishing any change.
    if mirror_components.count() != known_entities.len() {
        for item in mirror_components.iter() {
            let entity = T::get_mirror_entity(&item);
            if known_entities.insert(entity) && !changed_entities.iter().any(|(e, _)| *e == entity)
            {
                changed_entities.push((entity, T::clone_dioxus_signals(&item)));
            }
        }
    }

    // Apply insertions and removals directly into the signal map.
    if !changed_entities.is_empty() || !removed_entities.is_empty() {
        mirror_signal.0.mutate_set(move |n| {
            let map = &mut n.value;

            for entity in &removed_entities {
                map.remove(entity);
            }
            for (entity, handles) in &changed_entities {
                map.insert(*entity, handles.clone());
            }
        });
    }
}

#[derive(Resource, Default)]
/// Set of component types that have registered mirror sync systems.
pub struct MirroredComponents(HashSet<TypeId>);

/// Command requesting mirror sync systems for a component type.
pub struct RequestComponentsMirror<T: DioxusComponentSync> {
    _marker: PhantomData<T>,
}

impl<T: DioxusComponentSync> Default for RequestComponentsMirror<T> {
    fn default() -> Self {
        Self {
            _marker: Default::default(),
        }
    }
}

impl<T: DioxusComponentSync> Command for RequestComponentsMirror<T> {
    type Out = ();

    fn apply(self, world: &mut World) {
        let mut mirrored_components =
            world.get_resource_or_insert_with(MirroredComponents::default);
        if !mirrored_components.0.contains(&TypeId::of::<T>()) {
            // Mark T as mirrored before adding systems so subsequent
            // requests for the same component type are no-ops.
            mirrored_components.0.insert(TypeId::of::<T>());
            world.init_resource::<RecentlySyncedToComponent<T>>();

            add_systems_through_world(
                world,
                DioxusSyncPostUpdate,
                (
                    sync_mirror_to_component::<T>,
                    drive_component_signals::<T>,
                    sync_component_to_mirror::<T>,
                    delete_unused_mirrors::<T>,
                )
                    .chain(),
            );
        }
    }
}
/// Command requesting a mirror for a specific query type.
pub struct RequestQueryMirror<T: DioxusQuerySync + 'static, F: QueryFilter + 'static> {
    pub(crate) response_tx: oneshot::Sender<QueuedSignal<MirrorQuery<T, F>>>,
}

impl<T: DioxusQuerySync + 'static, F: QueryFilter + 'static> Command for RequestQueryMirror<T, F> {
    type Out = ();

    fn apply(self, world: &mut World) {
        let signal_to_send: QueuedSignal<MirrorQuery<T, F>> =
            match world.get_resource::<MirrorQuerySignal<T, F>>() {
                Some(signal) => signal.0.clone(),
                None => {
                    T::register_mirror_sync_systems::<F>(world);

                    let reflect = component_reflect_from_ptrs::<T>(world);
                    let query_driver = WriterDriver::new(MirrorQuery {
                        value: HashMap::new(),
                        reflect,
                        _marker: PhantomData,
                    });
                    // sync must run before drive: sync sends mutations to the
                    // flume, then drive ticks the writer and publishes them.
                    // .chain() guarantees this order.
                    add_systems_through_world(
                        world,
                        DioxusSyncLast,
                        (
                            sync_query_mirror_to_signal::<T, F>.run_if(resource_equals(
                                MirrorQueryActive::<T, F> {
                                    active: true,
                                    _phantom: || PhantomData,
                                },
                            )),
                            drive_query_signal::<T, F>,
                        )
                            .chain(),
                    );
                    add_systems_through_world(
                        world,
                        DioxusSyncPostUpdate,
                        apply_tracking_queries_delta::<T, F>
                            .run_if(resource_changed::<PendingQueryTrackingDeltas<T, F>>),
                    );

                    let query_driver = SharedWriterDriver::from_driver(query_driver);
                    let op_tx = query_driver.op_tx().clone();
                    let queued_state = query_driver.queued_state().clone();

                    let driver_arc = Arc::new(query_driver);

                    let signal =
                        QueuedSignal::from_parts(queued_state, Some(driver_arc.clone()), op_tx);

                    world.insert_resource(MirrorQueryWriteDriver(driver_arc));
                    world.insert_resource(MirrorQuerySignal(signal.clone()));
                    #[cfg(feature = "reflect")]
                    crate::reflect::query::register_typed_query_spawner_runtime::<T, F>(world);
                    #[cfg(feature = "reflect")]
                    crate::reflect::query::notify_typed_query_mirror::<T, F>(world);
                    world.insert_resource(QueryMirrorInitialized::<T, F> {
                        initialized: false,
                        _querydata: || PhantomData,
                        _filter: || PhantomData,
                    });
                    world.insert_resource(MirrorQueryActive::<T, F> {
                        active: false,
                        _phantom: || PhantomData,
                    });
                    world.insert_resource(MirrorQueryHandleCount::<T, F> {
                        count: 0,
                        _phantom: || PhantomData,
                    });
                    world.init_resource::<PendingQueryTrackingDeltas<T, F>>();
                    signal
                }
            };

        let _ = self.response_tx.send(signal_to_send);
    }
}

/// Query data trait for mirroring bevy queries to dioxus signals.
/// query that corresponds to the mirorred signals that correspond to the underlying bevy value,
/// ```text
/// let signal = MirrorQuery<(Entity, &mut A, &mut B)> -> Query<(Entity, &mut DioxusMirror<A>, &mut DioxusMirror<B>)> -> HashMap<Entity, (Entity, DioxusMirror<A>, DioxusMirror<B>)> -> QueuedQuerySignal
/// ```
/// A type-erased read guard over one component value.
pub struct ErasedTypedReadGuard {
    /// Keeps the typed read guard alive.
    pub owner: Box<dyn Any>,
    /// Raw pointer to the component value.
    pub ptr: NonNull<u8>,
}

/// Query data whose items are mirrored into dioxus signals.
pub trait MirrorQueryData: QueryData + IterQueryData {
    /// Mirrored query item type.
    ///
    /// E.G;
    type MirrorItem: Send + Sync + 'static;

    /// Handle type for the mirrored query item results.
    ///
    /// E.G; if `MirrorItem` is
    /// ```text
    /// (Entity, DioxusMirror<A>, DioxusMirror<A>)
    /// ```
    /// this would be
    /// ```text
    /// (Entity, ComponentMirrorHandle<A>, ComponentMirrorHandle<B>)
    /// ```
    type MirrorItemHandles: Clone + Send + Sync + 'static;

    /// Query data type for reading the mirrored signals.
    ///
    /// E.G; if MirrorQueryData is
    ///
    /// ```text
    /// Query<(Entity, &mut A, &mut B)>
    /// ```
    ///
    /// This would be:
    ///
    /// ```text
    /// Query<(Entity, &mut DioxusMirror<A>, &mut DioxusMirror<B>)>
    /// ```
    type MirrorSignalsQueryDataImMut: QueryData + IterQueryData;

    /// Filter for components that are missing their mirrors.
    type MirrorSignalsWithoutFilter: QueryFilter;

    /// Filter for entities with changed mirrored components.
    type MirrorSignalsChangedFilter: QueryFilter;

    /// Query type for tracking reference counts per component.
    ///
    /// E.G; if the query is:
    ///
    /// ```text
    /// Query<(Entity, &mut A, &mut B)>
    /// ```
    ///
    /// this will be
    /// ```text
    /// Query<(Entity, &mut DioxusTrackingQueries<A>, &mut DioxusTrackingQueries<B>)>
    /// ```
    type TrackingQueriesQuerydataMut: QueryData + IterQueryData;

    /// Register the sync systems for this mirror query.
    fn register_mirror_sync_systems<F: QueryFilter>(world: &mut World);

    /// Get the entity from a mirrored query item.
    ///
    /// E.G, for:
    ///
    /// Query<(Entity, &mut DioxusMirror<A>, &mut DioxusMirror<B>)>
    fn get_mirror_entity<'w, 's>(
        item: &<<Self::MirrorSignalsQueryDataImMut as QueryData>::ReadOnly as QueryData>::Item<
            'w,
            's,
        >,
    ) -> Entity;
    /// Get the entity from the original bevy query item.
    ///
    /// E.G, for:
    /// QueryMirror<(Entity, &mut A, &mut B)>
    fn get_query_entity<'w, 's>(item: &Self::Item<'w, 's>) -> Entity;

    /// Create an insertable bundle of mirror components.
    fn get_mirror_bundle<'w, 's, F: QueryFilter + 'static>(item: Self::Item<'w, 's>)
    -> impl Bundle;

    /// Adjust the tracking reference count per mirror item.
    fn apply_tracking_delta<'w, 's, F: QueryFilter + 'static>(
        item: <Self::TrackingQueriesQuerydataMut as QueryData>::Item<'w, 's>,
        delta: i32,
    );

    /// Clone a borrowed mirror query item into owned handles.
    fn clone_dioxus_signals<'w, 's>(
        item: &<<Self::MirrorSignalsQueryDataImMut as QueryData>::ReadOnly as QueryData>::Item<
            'w,
            's,
        >,
    ) -> Self::MirrorItemHandles;

    /// Component type ids in query order.
    fn component_type_ids() -> Vec<TypeId>;

    /// The entity of a mirror item handle tuple.
    fn handles_entity(handles: &Self::MirrorItemHandles) -> Entity;

    /// Looks up the handle for a component type in an item.
    fn handle_of<T: DioxusComponentSync>(
        _handles: &Self::MirrorItemHandles,
    ) -> Option<&ComponentMirrorHandle<T>> {
        None
    }

    /// Read one component as a type-erased pointer and owner.
    fn read_component_erased(
        handles: &Self::MirrorItemHandles,
        idx: usize,
    ) -> Option<ErasedTypedReadGuard>;

    /// Run a callback with a mutable pointer to one component value.
    fn with_component_mut(
        handles: &Self::MirrorItemHandles,
        idx: usize,
        f: Box<dyn Fn(NonNull<u8>) + Send + Sync>,
    );
}

impl<A: DioxusComponentSync, B: DioxusComponentSync> MirrorQueryData for (Entity, &mut A, &mut B) {
    type MirrorItem = (Entity, DioxusMirror<A>, DioxusMirror<B>);

    type MirrorSignalsQueryDataImMut = (Entity, &'static DioxusMirror<A>, &'static DioxusMirror<B>);

    type MirrorSignalsWithoutFilter = Or<(Without<DioxusMirror<A>>, Without<DioxusMirror<B>>)>;

    type MirrorItemHandles = (Entity, ComponentMirrorHandle<A>, ComponentMirrorHandle<B>);

    type MirrorSignalsChangedFilter = Or<(Changed<DioxusMirror<A>>, Changed<DioxusMirror<B>>)>;

    type TrackingQueriesQuerydataMut = (
        Entity,
        &'static mut DioxusTrackingQueries<A>,
        &'static mut DioxusTrackingQueries<B>,
    );

    fn register_mirror_sync_systems<F: QueryFilter>(world: &mut World) {
        world
            .commands()
            .queue(RequestComponentsMirror::<A>::default());
        world
            .commands()
            .queue(RequestComponentsMirror::<B>::default());
        #[cfg(feature = "reflect")]
        crate::reflect::query::register_typed_query_active(
            world,
            vec![TypeId::of::<A>(), TypeId::of::<B>()],
        );
    }

    fn component_type_ids() -> Vec<TypeId> {
        vec![TypeId::of::<A>(), TypeId::of::<B>()]
    }

    fn handles_entity(handles: &Self::MirrorItemHandles) -> Entity {
        handles.0
    }

    fn handle_of<T: DioxusComponentSync>(
        handles: &Self::MirrorItemHandles,
    ) -> Option<&ComponentMirrorHandle<T>> {
        let first: &dyn Any = &handles.1;
        if let Some(handle) = first.downcast_ref::<ComponentMirrorHandle<T>>() {
            return Some(handle);
        }
        let second: &dyn Any = &handles.2;
        second.downcast_ref::<ComponentMirrorHandle<T>>()
    }

    fn read_component_erased(
        handles: &Self::MirrorItemHandles,
        idx: usize,
    ) -> Option<ErasedTypedReadGuard> {
        match idx {
            0 => {
                let guard = handles.1.read();
                let ptr = NonNull::from(&*guard).cast::<u8>();
                Some(ErasedTypedReadGuard {
                    owner: Box::new(guard),
                    ptr,
                })
            }
            1 => {
                let guard = handles.2.read();
                let ptr = NonNull::from(&*guard).cast::<u8>();
                Some(ErasedTypedReadGuard {
                    owner: Box::new(guard),
                    ptr,
                })
            }
            _ => None,
        }
    }

    fn with_component_mut(
        handles: &Self::MirrorItemHandles,
        idx: usize,
        f: Box<dyn Fn(NonNull<u8>) + Send + Sync>,
    ) {
        match idx {
            0 => handles
                .1
                .mutate(move |a: &mut A| f(NonNull::from(&mut *a).cast::<u8>())),
            1 => handles
                .2
                .mutate(move |b: &mut B| f(NonNull::from(&mut *b).cast::<u8>())),
            _ => {}
        }
    }

    fn get_mirror_entity<'w, 's>(
        item: &<<Self::MirrorSignalsQueryDataImMut as QueryData>::ReadOnly as QueryData>::Item<
            'w,
            's,
        >,
    ) -> Entity {
        item.0
    }

    fn get_mirror_bundle<'w, 's, F: QueryFilter + 'static>(
        item: Self::Item<'w, 's>,
    ) -> impl Bundle {
        (
            DioxusMirror::init_and_decompose::<Self, F>(item.1.clone()),
            DioxusMirror::init_and_decompose::<Self, F>(item.2.clone()),
        )
    }

    fn clone_dioxus_signals<'w, 's>(
        item: &<<Self::MirrorSignalsQueryDataImMut as QueryData>::ReadOnly as QueryData>::Item<
            'w,
            's,
        >,
    ) -> Self::MirrorItemHandles {
        (item.0, item.1.handle(), item.2.handle())
    }

    fn get_query_entity<'w, 's>(item: &Self::Item<'w, 's>) -> Entity {
        item.0
    }

    fn apply_tracking_delta<'w, 's, F: QueryFilter + 'static>(
        mut item: <Self::TrackingQueriesQuerydataMut as QueryData>::Item<'w, 's>,
        delta: i32,
    ) {
        let id = query_to_tracking_id::<Self, F>();

        let current_delta = item.1.tracking_counts.entry(id).or_insert(0);
        *current_delta += delta;
        if *current_delta <= 0 {
            item.1.tracking_counts.remove(&id);
        }

        let current_delta = item.2.tracking_counts.entry(id).or_insert(0);
        *current_delta += delta;
        if *current_delta <= 0 {
            item.2.tracking_counts.remove(&id);
        }
    }
}

impl<A: DioxusComponentSync, B: DioxusComponentSync> crate::query::single::SingleQueryParts
    for (Entity, &mut A, &mut B)
{
    type Output = (
        Memo<Result<Entity, QueryNoneState>>,
        crate::query::component::ComponentMirrorSignal<A, A>,
        crate::query::component::ComponentMirrorSignal<B, B>,
    );

    fn create_parts<F: QueryFilter + 'static>(
        resolved: Signal<Result<Self::MirrorItemHandles, QueryNoneState>>,
    ) -> Self::Output {
        let entity = use_memo(move || match resolved.read().as_ref() {
            Ok(handles) => Ok(Self::handles_entity(handles)),
            Err(err) => Err(err.clone()),
        });

        let mut a_signal: Signal<Result<ComponentMirrorHandle<A>, QueryNoneState>> =
            use_signal(|| Err(QueryNoneState::NotInitialized));
        let mut b_signal: Signal<Result<ComponentMirrorHandle<B>, QueryNoneState>> =
            use_signal(|| Err(QueryNoneState::NotInitialized));

        use_memo(move || match resolved.read().as_ref() {
            Ok(handles) => {
                let handles = handles.clone();
                #[allow(non_snake_case)]
                let (_, A, B) = handles;
                a_signal.set(Ok(A));
                b_signal.set(Ok(B));
            }
            Err(err) => {
                a_signal.set(Err(err.clone()));
                b_signal.set(Err(err.clone()));
            }
        });

        (
            entity,
            crate::query::component::ComponentMirrorSignal::from_resolved(
                a_signal,
                |component: &A| component,
            ),
            crate::query::component::ComponentMirrorSignal::from_resolved(
                b_signal,
                |component: &B| component,
            ),
        )
    }
}

/// A mirrored bevy query result: maps entities to their dioxus signal handles.
pub struct MirrorQuery<Q: MirrorQueryData, F: QueryFilter> {
    value: HashMap<Entity, Q::MirrorItemHandles>,
    /// Per-component runtime reflect access, in query order.
    pub(crate) reflect: Vec<Option<Arc<dyn Any + Send + Sync>>>,
    _marker: PhantomData<fn() -> F>,
}

impl<Q: MirrorQueryData, F: QueryFilter> Clone for MirrorQuery<Q, F> {
    fn clone(&self) -> Self {
        Self {
            value: self.value.clone(),
            reflect: self.reflect.clone(),
            _marker: self._marker,
        }
    }
}

impl<'a, Q, F> IntoIterator for &'a MirrorQuery<Q, F>
where
    Q: MirrorQueryData,
    F: QueryFilter,
{
    type Item = &'a Q::MirrorItemHandles;
    type IntoIter = std::collections::hash_map::Values<'a, Entity, Q::MirrorItemHandles>;

    /// Yields shared references to each mirror item.
    fn into_iter(self) -> Self::IntoIter {
        self.value.values()
    }
}

impl<'a, Q, F> IntoIterator for &'a mut MirrorQuery<Q, F>
where
    Q: MirrorQueryData,
    F: QueryFilter,
{
    type Item = &'a mut Q::MirrorItemHandles;
    type IntoIter = std::collections::hash_map::ValuesMut<'a, Entity, Q::MirrorItemHandles>;

    fn into_iter(self) -> Self::IntoIter {
        self.value.values_mut()
    }
}

impl<T: MirrorQueryData, F: QueryFilter> Default for MirrorQuery<T, F> {
    fn default() -> Self {
        Self {
            value: Default::default(),
            reflect: Default::default(),
            _marker: Default::default(),
        }
    }
}

impl<Q: MirrorQueryData, F: QueryFilter> MirrorQuery<Q, F> {
    /// Returns the mirrored handles for an entity.
    pub fn get(&self, entity: Entity) -> Option<&Q::MirrorItemHandles> {
        self.value.get(&entity)
    }
}

/// Collects per-component runtime reflect access for a query's component types.
#[cfg(feature = "reflect")]
fn component_reflect_from_ptrs<T: MirrorQueryData>(
    world: &World,
) -> Vec<Option<Arc<dyn Any + Send + Sync>>> {
    use bevy_ecs::reflect::AppTypeRegistry;
    use bevy_reflect::ReflectFromPtr;

    let Some(registry) = world.get_resource::<AppTypeRegistry>() else {
        return vec![None; T::component_type_ids().len()];
    };
    let registry = registry.read();
    T::component_type_ids()
        .into_iter()
        .map(|type_id| {
            registry
                .get(type_id)
                .and_then(|registration| registration.data::<ReflectFromPtr>())
                .cloned()
                .map(|ptr| Arc::new(ptr) as Arc<dyn Any + Send + Sync>)
        })
        .collect()
}

/// Collects per-component reflect access when the reflect feature is disabled.
#[cfg(not(feature = "reflect"))]
fn component_reflect_from_ptrs<T: MirrorQueryData>(
    _world: &World,
) -> Vec<Option<Arc<dyn Any + Send + Sync>>> {
    vec![None; T::component_type_ids().len()]
}
/// A mirrored bevy query holding signals for matching components.
#[derive(Resource)]
pub struct MirrorQuerySignal<Q: MirrorQueryData + 'static, F: QueryFilter + 'static>(
    QueuedSignal<MirrorQuery<Q, F>>,
);

impl<Q: MirrorQueryData + 'static, F: QueryFilter + 'static> MirrorQuerySignal<Q, F> {
    /// The underlying query signal.
    pub fn signal(&self) -> &QueuedSignal<MirrorQuery<Q, F>> {
        &self.0
    }

    /// A clone of the underlying query signal.
    pub fn signal_cloned(&self) -> QueuedSignal<MirrorQuery<Q, F>> {
        self.0.clone()
    }
}

/// Write driver for ticking query signal updates.
#[derive(Resource)]
pub struct MirrorQueryWriteDriver<Q: DioxusQuerySync + 'static, F: QueryFilter + 'static>(
    Arc<SharedWriterDriver<MirrorQuery<Q, F>>>,
);

/// Handle to a mirrored bevy query, usable from dioxus.
pub struct MirrorQuerySignalHandle<Q: MirrorQueryData + 'static, F: QueryFilter + 'static> {
    version: Signal<u64>,
    /// Health status of the underlying signal.
    pub health: Signal<HealthStatus>,
    /// None until the bevy round-trip completes.
    pub writer: Signal<Option<QueuedSignal<MirrorQuery<Q, F>>>>,
    _filter: PhantomData<F>,
}

impl<Q: MirrorQueryData + 'static, F: QueryFilter + 'static> Clone
    for MirrorQuerySignalHandle<Q, F>
{
    fn clone(&self) -> Self {
        *self
    }
}

impl<Q: MirrorQueryData + 'static, F: QueryFilter + 'static> Copy
    for MirrorQuerySignalHandle<Q, F>
{
}

/// Iterator over mirrored query results.
pub struct MirrorQueryIter<Q: MirrorQueryData, F: QueryFilter> {
    items: std::vec::IntoIter<Q::MirrorItemHandles>,
    _filter: PhantomData<F>,
}

impl<Q: MirrorQueryData, F: QueryFilter> Iterator for MirrorQueryIter<Q, F> {
    type Item = Q::MirrorItemHandles;

    fn next(&mut self) -> Option<Self::Item> {
        self.items.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.items.size_hint()
    }
}

impl<Q: MirrorQueryData + 'static, F: QueryFilter + 'static> MirrorQuerySignalHandle<Q, F> {
    /// Read the current query map, subscribing to version updates.
    pub fn read(&self) -> Result<TrackedReadGuard<MirrorQuery<Q, F>>, QueryNoneState> {
        let _ = self.version.read();
        let writer = self.writer.read();
        match writer.as_ref() {
            Some(signal) => Ok(signal.read()),
            None => Err(QueryNoneState::NotInitialized),
        }
    }

    /// Returns the mirrored handles for an entity, if the query matches it.
    pub fn get(&self, entity: Entity) -> Option<Q::MirrorItemHandles> {
        let _ = self.version.read();
        let writer = self.writer.read();
        let signal = writer.as_ref()?;
        let guard = signal.read();
        guard.get(entity).cloned()
    }

    /// Iterate over all mirrored query items.
    pub fn iter(&self) -> MirrorQueryIter<Q, F> {
        let _ = self.version.read();
        let writer = self.writer.read();
        let items = match writer.as_ref() {
            Some(signal) => {
                let guard = signal.read();
                guard.value.values().cloned().collect::<Vec<_>>()
            }
            None => Vec::new(),
        };

        MirrorQueryIter {
            items: items.into_iter(),
            _filter: PhantomData,
        }
    }
}

/// Create or fetch the unfiltered mirrored query handle.
pub fn use_bevy_query_handle<Q: DioxusQuerySync + 'static, F: QueryFilter + 'static>()
-> MirrorQuerySignalHandle<Q, F> {
    let ctx = use_context::<CommandQueueSender>();

    // Increment tracking when the component mounts
    let r = ctx.clone();
    use_effect(move || {
        trace!("query signal mounted, sending increment command");
        let mut queue = CommandQueue::default();
        queue.push(UpdateTrackingQueries::<Q, F> {
            delta: 1,
            _phantom: || PhantomData,
        });
        let _ = r.tx.send(queue);
    });

    // Cleanup: decrement when component unmounts.
    let r = ctx.clone();
    use_drop(move || {
        trace!("query signal dropped, sending decrement command");
        let mut queue = CommandQueue::default();
        queue.push(UpdateTrackingQueries::<Q, F> {
            delta: -1,
            _phantom: || PhantomData,
        });
        let _ = r.tx.send(queue);
    });

    let version: Signal<u64> = use_signal(|| 0);
    let health_signal = use_signal(|| HealthStatus::Healthy);
    let mut writer: Signal<Option<QueuedSignal<MirrorQuery<Q, F>>>> = use_signal(|| None);

    let ctx2 = ctx.clone();
    use_future(move || {
        let ctx = ctx2.clone();
        async move {
            match ctx
                .send_command_async(|tx| {
                    let mut q = CommandQueue::default();
                    q.push(RequestQueryMirror::<Q, F> { response_tx: tx });
                    q
                })
                .await
            {
                Ok(signal) => {
                    signal.state.forward_to(version, health_signal);
                    writer.set(Some(signal));
                }
                Err(_err) => warn!("use_bevy_query_handle: {}", _err),
            }
        }
    });

    MirrorQuerySignalHandle {
        version,
        health: health_signal,
        writer,
        _filter: PhantomData,
    }
}
