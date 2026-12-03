//! Compile checks for the projection hook syntax.

use bevy_ecs::prelude::*;
use dioxus_bevy_signals::query::{
    CollectionSource, Project, use_bevy_query, use_project, use_project_field,
    use_project_field_opt, use_project_fold, use_project_map_or_default, use_project_or_default,
    use_project_query,
};

#[derive(Component, Clone, Default, PartialEq)]
struct TestUi {
    layout: Layout,
    count: i32,
}

#[allow(dead_code)]
#[derive(Clone, Default, PartialEq)]
enum Layout {
    #[default]
    Empty,
    Slots(LayoutData),
}

#[derive(Clone, Default, PartialEq)]
struct LayoutData {
    width: f32,
    theme: Theme,
}

#[derive(Clone, Copy, Default, PartialEq)]
struct Theme {
    dark: bool,
}

#[derive(Component, Clone, Default, PartialEq)]
struct TestName;

#[allow(dead_code)]
fn projected_fields() {
    // U is inferred from the root filter return.
    let ui = use_bevy_query::<(Entity, &mut TestUi, &mut TestName), (), _>(|(ui, _), _| Some(ui));

    // V is inferred from the link return.
    let slots = use_project_query(ui, |ui: &TestUi| match &ui.layout {
        Layout::Slots(slots) => Some(slots),
        Layout::Empty => None,
    });

    // The strict form reports absence with None.
    let _width: Option<Project<f32>> =
        use_project((Entity::PLACEHOLDER, slots), |slots: &LayoutData| {
            Some(&slots.width)
        });

    // The total forms always return a project.
    let _width: Project<f32> = use_project_or_default(
        (Entity::PLACEHOLDER, slots),
        |slots: &LayoutData| Some(&slots.width),
        f32::default(),
    );

    let _wide: Project<bool> = use_project_map_or_default(
        (Entity::PLACEHOLDER, slots),
        |slots: &LayoutData| Some(&slots.width),
        |width| *width > 0.0,
        false,
    );

    // The fold condenses every item into one accumulated value.
    let _count: Project<usize> =
        use_project_fold(slots, || 0usize, |count, _: &LayoutData| *count += 1);

    let _dark: Project<usize> = use_project_fold(
        slots,
        || 0usize,
        |count, slots: &LayoutData| {
            if slots.theme.dark {
                *count += 1;
            }
        },
    );

    let _total_width: Project<f32> = use_project_fold(
        slots,
        || 0.0f32,
        |total, slots: &LayoutData| *total += slots.width,
    );

    // A field projection takes a project and returns a project, infallibly.
    let ui_project: Project<TestUi> = use_project_or_default(
        (Entity::PLACEHOLDER, ui),
        |ui: &TestUi| Some(ui),
        TestUi::default(),
    );
    let _count: Project<i32> = use_project_field(ui_project, |ui: &TestUi| &ui.count);
    let _slots_opt: Option<Project<LayoutData>> =
        use_project_field_opt(ui_project, |ui: &TestUi| match &ui.layout {
            Layout::Slots(slots) => Some(slots),
            Layout::Empty => None,
        });

    // Collections stay total and list their accepted entities.
    let _slot_entities: Vec<Entity> = slots.entities();
    let _ui_entities: Vec<Entity> = ui.entities();
}
