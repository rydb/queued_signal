//! Shared query item views and filter erasure.

use std::marker::PhantomData;

use bevy_ecs::entity::Entity;
use queued_signal::state::ProjectedReadGuard;

use super::DioxusComponentSync;
use super::MirrorQueryData;

/// Shared, read only view of one mirrored query item.
pub trait SharedQueryData: MirrorQueryData {
    /// Shared refs to the item components.
    type Shared<'a>
    where
        Self: 'a;

    /// Exact change marker for one item.
    type Stamp: Copy + Eq + 'static;

    /// Publication versions of the item components.
    fn stamp(handles: &Self::MirrorItemHandles) -> Self::Stamp;

    /// Pins the value behind the pointer returned by `f`.
    ///
    /// The pointer must point inside one of the item component values.
    fn project_with<V: Send + Sync + 'static>(
        handles: &Self::MirrorItemHandles,
        f: impl for<'a> FnOnce(Self::Shared<'a>) -> Option<*const V>,
    ) -> Option<ProjectedReadGuard<V>>;
}

impl<A> SharedQueryData for (Entity, &mut A)
where
    A: DioxusComponentSync + Send + Sync,
{
    type Shared<'a>
        = (&'a A,)
    where
        Self: 'a;

    type Stamp = (u64, u64);

    fn stamp(handles: &Self::MirrorItemHandles) -> Self::Stamp {
        (handles.1.stamp(), 0)
    }

    fn project_with<V: Send + Sync + 'static>(
        handles: &Self::MirrorItemHandles,
        f: impl for<'a> FnOnce((&'a A,)) -> Option<*const V>,
    ) -> Option<ProjectedReadGuard<V>> {
        let guard = handles.1.read();
        let ptr = f((&*guard,))?;
        // SAFETY: the pointer derives from the pinned value and is range checked.
        unsafe { ProjectedReadGuard::from_guard_ptr_checked(guard, ptr) }
    }
}

impl<A, B> SharedQueryData for (Entity, &mut A, &mut B)
where
    A: DioxusComponentSync + Send + Sync,
    B: DioxusComponentSync + Send + Sync,
{
    type Shared<'a>
        = (&'a A, &'a B)
    where
        Self: 'a;

    type Stamp = (u64, u64);

    fn stamp(handles: &Self::MirrorItemHandles) -> Self::Stamp {
        (handles.1.stamp(), handles.2.stamp())
    }

    fn project_with<V: Send + Sync + 'static>(
        handles: &Self::MirrorItemHandles,
        f: impl for<'a> FnOnce((&'a A, &'a B)) -> Option<*const V>,
    ) -> Option<ProjectedReadGuard<V>> {
        let first = handles.1.read();
        let second = handles.2.read();
        let ptr = f((&*first, &*second))?;
        // SAFETY: the pointer derives from one of the pinned values and is range checked.
        if let Some(guard) = unsafe { ProjectedReadGuard::from_guard_ptr_checked(first, ptr) } {
            return Some(guard);
        }
        // SAFETY: the first owner did not contain the pointer, so the second must.
        unsafe { ProjectedReadGuard::from_guard_ptr_checked(second, ptr) }
    }
}

/// Filter over one mirrored query item.
///
/// The trailing lifetime marker keeps the higher ranked signature well formed
/// when the shared view is reached through an associated type.
pub type FilterFn<Q, U> =
    for<'a> fn(<Q as SharedQueryData>::Shared<'a>, PhantomData<&'a ()>) -> Option<&'a U>;

/// Type erased call into a stored filter.
type FilterCall<Q, U> =
    for<'a> fn(*const (), <Q as SharedQueryData>::Shared<'a>, PhantomData<&'a ()>) -> Option<&'a U>;

/// Owned, type erased filter.
pub(crate) struct FilterInner<Q, U>
where
    Q: SharedQueryData + 'static,
    U: Send + Sync + 'static,
{
    pub(crate) state: *const (),
    pub(crate) call: FilterCall<Q, U>,
    drop: fn(*mut ()),
    _marker: PhantomData<fn() -> Q>,
}

impl<Q, U> Drop for FilterInner<Q, U>
where
    Q: SharedQueryData + 'static,
    U: Send + Sync + 'static,
{
    fn drop(&mut self) {
        // SAFETY: state was produced by Box::into_raw for this filter.
        (self.drop)(self.state as *mut ());
    }
}

fn call_filter<'a, Q, U, P>(
    state: *const (),
    shared: <Q as SharedQueryData>::Shared<'a>,
    _marker: PhantomData<&'a ()>,
) -> Option<&'a U>
where
    Q: SharedQueryData,
    P: for<'b> Fn(<Q as SharedQueryData>::Shared<'b>, PhantomData<&'b ()>) -> Option<&'b U>,
{
    // SAFETY: state points at the filter boxed by make_filter for this type.
    let filter = unsafe { &*(state as *const P) };
    filter(shared, PhantomData)
}

fn drop_filter<P>(state: *mut ()) {
    // SAFETY: state was produced by Box::into_raw with this exact type.
    drop(unsafe { Box::from_raw(state as *mut P) });
}

/// Boxes one filter behind an erased call and drop pair.
pub(crate) fn make_filter<Q, U, P>(filter: P) -> FilterInner<Q, U>
where
    Q: SharedQueryData + 'static,
    U: Send + Sync + 'static,
    P: for<'a> Fn(<Q as SharedQueryData>::Shared<'a>, PhantomData<&'a ()>) -> Option<&'a U>
        + 'static,
{
    let state = Box::into_raw(Box::new(filter)) as *const ();
    FilterInner {
        state,
        call: call_filter::<Q, U, P>,
        drop: drop_filter::<P>,
        _marker: PhantomData,
    }
}
