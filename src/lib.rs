#![deny(missing_docs)]

//! Celery-style distributed task queue: in-memory broker, worker loop with
//! retries and ETA, result backend and the canvas primitives.

/// In-memory broker and task envelopes.
pub mod broker;
/// Canvas primitives: chains, groups and chords.
pub mod canvas;
/// Worker loop with retries and ETA scheduling.
pub mod worker;

pub use broker::{Broker, TaskEnvelope, TaskState};
pub use canvas::{Canvas, Plan};
pub use worker::{Handler, RetryPolicy, Worker, result_value};
