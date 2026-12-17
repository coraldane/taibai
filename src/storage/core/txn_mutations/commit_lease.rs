//! A frozen plan retains all resource pins through publication and recovery.
//! Dropping a lease after physical changes is deliberately fail-closed.
//! No registry mutex is held across table locks or durable I/O.

use super::{TxnMutationRegistry, TxnMutations};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CommitPhase {
    Preparing,
    Applying,
    InDoubt,
    RollingBack,
    RollbackPending,
}

pub(super) struct FrozenPlan {
    pub(super) plan: Arc<TxnMutations>,
    pub(super) phase: CommitPhase,
}

#[must_use = "finish a durable commit or preserve its recovery state"]
pub(crate) struct CommitLease {
    registry: Arc<TxnMutationRegistry>,
    txn_id: u64,
    plan: Arc<TxnMutations>,
    finished: bool,
}

impl CommitLease {
    pub(crate) fn plan(&self) -> &TxnMutations {
        &self.plan
    }

    /// Must precede the first potentially irreversible operation, even if
    /// that operation itself subsequently reports an I/O error.
    pub(crate) fn begin_apply(&mut self) -> Result<(), &'static str> {
        let mut inner = self.registry.inner.lock().unwrap();
        let frozen = inner.get_mut(&self.txn_id)
            .and_then(|entry| entry.frozen.as_mut())
            .ok_or("missing frozen transaction")?;
        if !Arc::ptr_eq(&frozen.plan, &self.plan) {
            return Err("commit lease no longer owns this transaction");
        }
        if frozen.phase != CommitPhase::Preparing {
            return Err("transaction is not in preparation");
        }
        frozen.phase = CommitPhase::Applying;
        Ok(())
    }

    /// Consume only after durable publication and finalization.
    pub(crate) fn finish(mut self) {
        let mut inner = self.registry.inner.lock().unwrap();
        let entry = inner.get(&self.txn_id).expect("missing commit lease");
        let frozen = entry.frozen.as_ref().expect("unfrozen commit lease");
        assert!(Arc::ptr_eq(&frozen.plan, &self.plan));
        assert_eq!(frozen.phase, CommitPhase::Applying);
        inner.remove(&self.txn_id);
        self.finished = true;
    }
}

impl Drop for CommitLease {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let mut inner = self.registry.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = inner.get_mut(&self.txn_id) else {
            return;
        };
        let Some(frozen) = entry.frozen.as_mut() else {
            return;
        };
        if !Arc::ptr_eq(&frozen.plan, &self.plan) {
            return;
        }
        if frozen.phase != CommitPhase::Preparing {
            // Never replay physical positions against a modified memtable.
            // The retained plan also prevents compaction and background flush.
            frozen.phase = CommitPhase::InDoubt;
            return;
        }
        // Preparation is read-only. Restore ownership atomically, without
        // exposing a momentary gap to any pin lookup.
        drop(entry.frozen.take());
        let plan = std::mem::take(&mut self.plan);
        match Arc::try_unwrap(plan) {
            Ok(plan) => *entry = plan,
            Err(plan) => {
                entry.frozen = Some(FrozenPlan {
                    plan,
                    phase: CommitPhase::InDoubt,
                });
            }
        }
    }
}

impl TxnMutationRegistry {
    pub(crate) fn begin_commit(
        self: &Arc<Self>,
        txn_id: u64,
    ) -> Result<Option<CommitLease>, &'static str> {
        let mut inner = self.inner.lock().unwrap();
        let Some(entry) = inner.get_mut(&txn_id) else {
            return Ok(None);
        };
        if let Some(frozen) = &entry.frozen {
            return Err(match frozen.phase {
                CommitPhase::RollingBack | CommitPhase::RollbackPending => "transaction is rolling back",
                CommitPhase::InDoubt => "transaction outcome unknown; recovery required",
                _ => "transaction is already committing",
            });
        }
        let plan = Arc::new(std::mem::take(entry));
        entry.frozen = Some(FrozenPlan {
            plan: Arc::clone(&plan),
            phase: CommitPhase::Preparing,
        });
        Ok(Some(CommitLease {
            registry: Arc::clone(self),
            txn_id,
            plan,
            finished: false,
        }))
    }
}

/// A rollback owns the plan until storage and index cleanup have completed.
/// A failed rollback may be retried, but may never turn into a commit.
#[must_use]
pub(crate) struct RollbackLease {
    registry: Arc<TxnMutationRegistry>,
    txn_id: u64,
    plan: Arc<TxnMutations>,
    finished: bool,
}

impl TxnMutationRegistry {
    pub(crate) fn begin_rollback(
        self: &Arc<Self>,
        txn_id: u64,
    ) -> Result<RollbackLease, &'static str> {
        let mut inner = self.inner.lock().unwrap();
        // Reserve even an empty transaction so a competing commit cannot
        // mistake an ongoing rollback for an absent mutation plan.
        let entry = inner.entry(txn_id).or_default();
        let plan = if let Some(frozen) = entry.frozen.as_mut() {
            match frozen.phase {
                CommitPhase::RollbackPending => {
                    frozen.phase = CommitPhase::RollingBack;
                    Arc::clone(&frozen.plan)
                }
                CommitPhase::RollingBack => return Err("rollback already in progress"),
                CommitPhase::InDoubt => return Err("commit outcome unknown; recovery required"),
                CommitPhase::Preparing | CommitPhase::Applying => {
                    return Err("commit already in progress");
                }
            }
        } else {
            let plan = Arc::new(std::mem::take(entry));
            entry.frozen = Some(FrozenPlan {
                plan: Arc::clone(&plan),
                phase: CommitPhase::RollingBack,
            });
            plan
        };
        Ok(RollbackLease { registry: Arc::clone(self), txn_id, plan, finished: false })
    }
}

impl RollbackLease {
    pub(crate) fn inserted_rows(&self) -> impl Iterator<Item = (&str, &str, u64)> + '_ {
        self.plan.tables.iter().filter(|t| t.inserted_rows > 0)
            .map(|t| (t.db.as_str(), t.table.as_str(), t.inserted_rows))
    }

    pub(crate) fn finish(mut self) -> u64 {
        let mut inner = self.registry.inner.lock().unwrap();
        let frozen = inner.get(&self.txn_id).and_then(|t| t.frozen.as_ref())
            .expect("missing rollback lease");
        assert!(Arc::ptr_eq(&frozen.plan, &self.plan));
        assert_eq!(frozen.phase, CommitPhase::RollingBack);
        inner.remove(&self.txn_id);
        self.finished = true;
        self.plan.tables.iter().map(|t| t.deleted_rows).sum()
    }
}

impl Drop for RollbackLease {
    fn drop(&mut self) {
        if self.finished { return; }
        let mut inner = self.registry.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(frozen) = inner.get_mut(&self.txn_id).and_then(|t| t.frozen.as_mut()) {
            if Arc::ptr_eq(&frozen.plan, &self.plan) && frozen.phase == CommitPhase::RollingBack {
                frozen.phase = CommitPhase::RollbackPending;
            }
        }
    }
}
