//! E9, the boundary comparison.
//!
//! Three routes carry one value from an engine side owner to N UI surfaces in one frame. The
//! exclusive row models the world access a bridge takes, the two clone rows model serialization
//! across that boundary, and the queued row publishes once and lets every surface read a snapshot.
//! Each row reports the frame critical path, the copies it makes, and the payload bytes it holds.

use std::cell::RefCell;
use std::hint::black_box;
use std::time::Instant;

use dioxus::prelude::*;
use dioxus_core::VirtualDom;
use queued_signal::state::{QueuedState, WriterDriver};
use queued_signal_benches::csv::{Record, RunSink, Unit};
use queued_signal_benches::isolation::{self, Args};
use queued_signal_benches::manifest;
use queued_signal_benches::payload::Payload;
use queued_signal_benches::pin::PinMap;
use queued_signal_benches::settle;
use queued_signal_benches::stats;

/// Designs in the sweep.
const CANDIDATES: [&str; 4] = ["b9", "b10j", "b10b", "b7"];
/// Surface counts in the sweep.
const SURFACES: [usize; 5] = [1, 2, 4, 8, 16];
/// Payload variants, carried in the workload column.
const WORKLOADS: [&str; 2] = ["small", "large"];
/// Frames in one repetition.
const FRAMES: usize = 20;
/// Repetitions per row.
const REPS: u32 = 30;

thread_local! {
    /// State the queued panels read while the row occupies its slots.
    static QUEUED_STATE: RefCell<Option<QueuedState<Payload>>> = const { RefCell::new(None) };
    /// Read samples from the panels of the current frame.
    static READ_NS: RefCell<Vec<f64>> = const { RefCell::new(Vec::new()) };
}

/// Root of the queued row, which mounts one panel per surface.
#[component]
fn QueuedRoot(surfaces: usize) -> Element {
    rsx! {
        for _ in 0..surfaces {
            QueuedPanel {}
        }
    }
}

/// One queued panel, which reads the state during render so it claims a slot.
#[component]
fn QueuedPanel() -> Element {
    let shown = QUEUED_STATE.with(|slot| {
        let state = slot.borrow();
        let state = state.as_ref().expect("the row set the state");
        let begin = Instant::now();
        let seq = state.read().seq;
        READ_NS.with(|samples| samples.borrow_mut().push(begin.elapsed().as_nanos() as f64));
        black_box(seq)
    });
    rsx! { "{shown}" }
}

/// One unit of work.
struct Row {
    candidate: &'static str,
    workload: &'static str,
    surfaces: usize,
}

impl Row {
    /// Payload for this row, built once before any timing.
    fn payload(&self) -> Payload {
        match self.workload {
            "small" => Payload::small(0),
            _ => Payload::large(0),
        }
    }
}

/// Serialization format used by a clone row.
#[derive(Clone, Copy)]
enum Codec {
    /// Human readable JSON.
    Json,
    /// Compact binary format.
    Binary,
}

impl Codec {
    /// Encodes one payload.
    fn encode(self, payload: &Payload) -> Vec<u8> {
        match self {
            Codec::Json => serde_json::to_vec(payload).expect("encode"),
            Codec::Binary => postcard::to_allocvec(payload).expect("encode"),
        }
    }

    /// Decodes one payload.
    fn decode(self, bytes: &[u8]) -> Payload {
        match self {
            Codec::Json => serde_json::from_slice(bytes).expect("decode"),
            Codec::Binary => postcard::from_bytes(bytes).expect("decode"),
        }
    }
}

/// Result of one repetition.
#[derive(Default)]
struct RepOut {
    frame_ns: Vec<f64>,
    encode_ns: Vec<f64>,
    decode_ns: Vec<f64>,
    publish_ns: Vec<f64>,
    read_ns: Vec<f64>,
    access_ns: Vec<f64>,
    render_ns: Vec<f64>,
    copies: Vec<f64>,
    frame_bytes: Vec<f64>,
    retained: Vec<f64>,
}

fn main() {
    let args = Args::parse();
    let rows = build_rows(args.smoke);

    if !isolation::owns_rows(&args) {
        let sink = RunSink::open("e9", args.run_id.as_deref()).expect("results directory");
        let pin_map = PinMap::plan();
        // The parent leaves its affinity alone, because a child inherits it and would only see
        // one core. Each row pins the threads it owns.
        manifest::write(&sink, &pin_map).expect("manifest");
        let ok = isolation::spawn_rows(&args, rows.len(), sink.run_id());
        isolation::finish_parent(ok);
    }

    if !args.smoke
        && let Err(message) = manifest::require_release()
    {
        eprintln!("[e9] {message}");
        std::process::exit(isolation::FAILURE);
    }

    let sink = RunSink::open("e9", args.run_id.as_deref()).expect("results directory");

    for index in args.selected(rows.len()) {
        let row = &rows[index];
        eprintln!(
            "[e9] {} {} payload, {} surfaces",
            row.candidate, row.workload, row.surfaces
        );
        let records = run_row(row, &args);
        sink.write(&records).expect("csv");
    }
}

/// Builds the row list, which fixes the `--row` index order.
fn build_rows(smoke: bool) -> Vec<Row> {
    let surfaces: &[usize] = if smoke { &SURFACES[..2] } else { &SURFACES };
    let mut rows = Vec::new();
    for candidate in CANDIDATES {
        for workload in WORKLOADS {
            for &surfaces in surfaces {
                rows.push(Row {
                    candidate,
                    workload,
                    surfaces,
                });
            }
        }
    }
    rows
}

/// Runs every repetition of one row.
fn run_row(row: &Row, args: &Args) -> Vec<Record> {
    let reps = if args.smoke { 1 } else { args.reps(REPS) };
    let frames = if args.smoke { 2 } else { FRAMES };
    let mut records = Vec::new();
    for rep in 0..reps {
        let out = run_rep(row, frames);
        push_records(&mut records, row, rep, out);
    }
    records
}

/// Runs one repetition through the route that names the row.
fn run_rep(row: &Row, frames: usize) -> RepOut {
    let payload = row.payload();
    match row.candidate {
        "b9" => run_exclusive(row.surfaces, frames, payload),
        "b10j" => run_serialize(row.surfaces, frames, payload, Codec::Json),
        "b10b" => run_serialize(row.surfaces, frames, payload, Codec::Binary),
        "b7" => run_queued(row.surfaces, frames, payload),
        _ => panic!("no candidate named {}", row.candidate),
    }
}

/// B9, exclusive access on one thread with no lock.
fn run_exclusive(surfaces: usize, frames: usize, mut value: Payload) -> RepOut {
    let bytes = value.bytes() as f64;
    let mut frame_ns = Vec::with_capacity(frames);
    let mut access_ns = Vec::with_capacity(frames * surfaces);

    for _ in 0..frames {
        let frame_start = Instant::now();
        for _ in 0..surfaces {
            let begin = Instant::now();
            let node = &mut value;
            node.submitted_ns = node.submitted_ns.wrapping_add(1);
            black_box(&*node);
            access_ns.push(begin.elapsed().as_nanos() as f64);
        }
        frame_ns.push(frame_start.elapsed().as_nanos() as f64);
    }

    RepOut {
        frame_ns,
        access_ns,
        copies: vec![1.0; frames],
        frame_bytes: vec![bytes; frames],
        ..RepOut::default()
    }
}

/// B10, one encode and a decode per surface.
fn run_serialize(surfaces: usize, frames: usize, payload: Payload, codec: Codec) -> RepOut {
    let bytes = payload.bytes() as f64;
    let mut frame_ns = Vec::with_capacity(frames);
    let mut encode_ns = Vec::with_capacity(frames);
    let mut decode_ns = Vec::with_capacity(frames * surfaces);

    for _ in 0..frames {
        let frame_start = Instant::now();
        let begin = Instant::now();
        let encoded = codec.encode(&payload);
        encode_ns.push(begin.elapsed().as_nanos() as f64);
        for _ in 0..surfaces {
            let begin = Instant::now();
            let decoded = codec.decode(&encoded);
            black_box(decoded);
            decode_ns.push(begin.elapsed().as_nanos() as f64);
        }
        frame_ns.push(frame_start.elapsed().as_nanos() as f64);
    }

    RepOut {
        frame_ns,
        encode_ns,
        decode_ns,
        copies: vec![surfaces as f64; frames],
        frame_bytes: vec![bytes * surfaces as f64; frames],
        ..RepOut::default()
    }
}

/// B7, one publish and a tracked read per surface inside the render.
fn run_queued(surfaces: usize, frames: usize, payload: Payload) -> RepOut {
    let bytes = payload.bytes() as f64;
    let mut driver = WriterDriver::<Payload>::new(payload.clone());
    let state = driver.queued_state.clone();
    QUEUED_STATE.with(|slot| *slot.borrow_mut() = Some(state.clone()));

    let mut dom = VirtualDom::new_with_props(QueuedRoot, QueuedRootProps { surfaces });
    dom.rebuild_in_place();

    let mut frame_ns = Vec::with_capacity(frames);
    let mut publish_ns = Vec::with_capacity(frames);
    let mut read_ns = Vec::with_capacity(frames * surfaces);
    let mut render_ns = Vec::with_capacity(frames);
    let mut retained = Vec::with_capacity(frames);
    let mut frame_bytes = Vec::with_capacity(frames);

    for frame in 0..frames {
        let mut next = payload.clone();
        next.seq = frame as u64 + 1;
        READ_NS.with(|samples| samples.borrow_mut().clear());

        let begin = Instant::now();
        let _ = driver.publish_value_counted(next);
        let publish = begin.elapsed().as_nanos() as f64;
        publish_ns.push(publish);

        let begin = Instant::now();
        black_box(dom.render_immediate_to_vec());
        render_ns.push(begin.elapsed().as_nanos() as f64);

        let reads: Vec<f64> = READ_NS.with(|samples| std::mem::take(&mut *samples.borrow_mut()));
        let read_total: f64 = reads.iter().sum();
        read_ns.extend_from_slice(&reads);
        frame_ns.push(publish + read_total);

        let held = state.cell.reclaim_health().retained();
        retained.push(held as f64);
        frame_bytes.push(bytes * (held + 1) as f64);
    }

    QUEUED_STATE.with(|slot| *slot.borrow_mut() = None);
    let _ = settle::settle_default(|| state.cell.reclaim_health().retained());

    RepOut {
        frame_ns,
        publish_ns,
        read_ns,
        render_ns,
        copies: vec![1.0; frames],
        frame_bytes,
        retained,
        ..RepOut::default()
    }
}

/// Turns one repetition into CSV records.
fn push_records(records: &mut Vec<Record>, row: &Row, rep: u32, out: RepOut) {
    let metrics = [
        ("encode", Unit::Nanoseconds, out.encode_ns),
        ("decode", Unit::Nanoseconds, out.decode_ns),
        ("publish", Unit::Nanoseconds, out.publish_ns),
        ("read", Unit::Nanoseconds, out.read_ns),
        ("access", Unit::Nanoseconds, out.access_ns),
        ("render", Unit::Nanoseconds, out.render_ns),
        ("frame", Unit::Nanoseconds, out.frame_ns),
        ("frame_bytes", Unit::Bytes, out.frame_bytes),
        ("copies", Unit::Count, out.copies),
        ("retained", Unit::Count, out.retained),
    ];

    for (metric, unit, samples) in metrics {
        if samples.is_empty() {
            continue;
        }
        records.push(Record {
            candidate: row.candidate,
            workload: row.workload,
            param: "surfaces",
            param_value: row.surfaces as f64,
            metric,
            unit,
            stats: stats::summarize(samples),
            rep,
        });
    }
}
