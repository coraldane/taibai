//! Durable tail ("spilled memtable") storage, split by concern from the
//! former 3,326-line single file: wire format, group committer,
//! generation arbitration, sidecars/guards, flush intents, recovery,
//! replication bridge, and the public API. All `durable_tail::…` paths are
//! preserved via glob re-exports.

mod api;
mod committer;
mod flush_intent;
mod format;
mod generations;
mod recovery;
mod replication;
mod sidecar;

pub use api::*;
// committer has no `pub` items; its pub(crate) types still need the
// `durable_tail::` path for the batch writer, so re-export explicitly.
pub(crate) use api::{clear_local, plan_statement_tail_append};
pub(crate) use committer::{alloc_tail_lsn, PreparedTailAppend, TailCommitTicket, TailCommitter};
pub use flush_intent::*;
pub use format::*;
pub use recovery::*;
pub use replication::*;
pub(crate) use replication::{
    apply_replicated_tail_clear, apply_replicated_tail_replace, publish_replication_events,
    publish_replication_events_root, record_replication_gap, record_replication_gap_root,
};
pub use sidecar::*;

#[cfg(test)]
#[path = "../durable_tail_test.rs"]
mod tests;
