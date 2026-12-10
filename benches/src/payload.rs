//! Payload shared by every boundary row.
//!
//! The type mirrors one scene node, so a serialized value carries the fields a bridge would
//! actually copy. Owned strings let both codecs decode a fresh value per surface.

use bevy_ecs::prelude::Component;
use serde::{Deserialize, Serialize};

/// Label length of the small variant.
const SMALL_LABEL: usize = 16;
/// Tag length of the small variant.
const SMALL_TAG: usize = 4;
/// Label length of the large variant.
const LARGE_LABEL: usize = 512;
/// Tag length of the large variant.
const LARGE_TAG: usize = 64;

/// One scene node crossing the engine and UI boundary.
#[derive(Clone, Debug, Component, Serialize, Deserialize)]
pub struct Payload {
    /// Frame sequence.
    pub seq: u64,
    /// Submission time on the row clock.
    pub submitted_ns: u64,
    /// Human readable node name.
    pub label: String,
    /// Position and rotation summary.
    pub pose: [f32; 4],
    /// Node scale.
    pub scale: [f32; 3],
    /// Visibility flag.
    pub visible: bool,
    /// Render layer.
    pub layer: u64,
    /// Search and grouping tags.
    pub tags: [String; 3],
}

/// One scene node mirrored for a UI surface.
#[derive(Debug)]
pub struct Mirror {
    /// Frame sequence.
    pub seq: u64,
    /// Submission time on the row clock.
    pub submitted_ns: u64,
    /// Human readable node name.
    pub label: String,
    /// Position and rotation summary.
    pub pose: [f32; 4],
    /// Node scale.
    pub scale: [f32; 3],
    /// Visibility flag.
    pub visible: bool,
    /// Render layer.
    pub layer: u64,
    /// Search and grouping tags.
    pub tags: [String; 3],
}

/// Copies every field of one payload into a mirror.
pub fn materialize(source: &Payload) -> Mirror {
    Mirror {
        seq: source.seq,
        submitted_ns: source.submitted_ns,
        label: source.label.clone(),
        pose: source.pose,
        scale: source.scale,
        visible: source.visible,
        layer: source.layer,
        tags: source.tags.clone(),
    }
}

impl Payload {
    /// Builds the small variant.
    pub fn small(seq: u64) -> Self {
        Self::build(seq, SMALL_LABEL, SMALL_TAG)
    }

    /// Builds the large variant.
    pub fn large(seq: u64) -> Self {
        Self::build(seq, LARGE_LABEL, LARGE_TAG)
    }

    /// Builds a payload whose strings have the stated lengths.
    fn build(seq: u64, label_len: usize, tag_len: usize) -> Self {
        Self {
            seq,
            submitted_ns: 0,
            label: "n".repeat(label_len),
            pose: [1.0, 2.0, 3.0, 4.0],
            scale: [1.0, 1.0, 1.0],
            visible: true,
            layer: 7,
            tags: [
                "t".repeat(tag_len),
                "u".repeat(tag_len),
                "v".repeat(tag_len),
            ],
        }
    }

    /// Owned bytes held by one value, including string capacity.
    pub fn bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.label.capacity()
            + self.tags.iter().map(|tag| tag.capacity()).sum::<usize>()
    }
}
