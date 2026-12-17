//! Cross-table transaction commit protocol.
//! A durable decision is irreversible. Publication and recovery must never
//! re-execute SQL or allocate new append offsets for an existing decision.

use super::{Result, TaibaiError};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommitPhase {
    Preparing,
    Prepared,
    Deciding,
    Durable,
    Materialized,
    Published,
    #[cfg(test)]
    Aborted,
}

#[derive(Debug)]
pub(crate) struct TransactionCommit {
    decision_id: Uuid,
    phase: CommitPhase,
}

impl TransactionCommit {
    pub(crate) fn new() -> Self {
        Self {
            decision_id: Uuid::new_v4(),
            phase: CommitPhase::Preparing,
        }
    }

    pub(crate) fn decision_id(&self) -> Uuid {
        self.decision_id
    }

    #[cfg(test)]
    pub(crate) fn phase(&self) -> CommitPhase {
        self.phase
    }

    fn transition(&mut self, expected: CommitPhase, next: CommitPhase) -> Result<()> {
        if self.phase != expected {
            return Err(TaibaiError::Internal(format!(
                "transaction {}: invalid commit transition {:?} -> {:?}, expected {:?}",
                self.decision_id, self.phase, next, expected
            )));
        }
        self.phase = next;
        Ok(())
    }

    pub(crate) fn prepared(&mut self) -> Result<()> {
        self.transition(CommitPhase::Preparing, CommitPhase::Prepared)
    }

    /// Enter before the first operation that can expose a commit decision.
    /// An I/O error after this point does not prove that the write was lost.
    pub(crate) fn decide<F>(&mut self, persist: F) -> Result<()>
    where
        F: FnOnce(Uuid) -> Result<()>,
    {
        self.transition(CommitPhase::Prepared, CommitPhase::Deciding)?;
        persist(self.decision_id)
            .map_err(|cause| TaibaiError::CommitOutcomeUnknown(Box::new(cause)))?;
        self.phase = CommitPhase::Durable;
        Ok(())
    }

    /// Replay only the immutable operations recorded by the decision.
    pub(crate) fn materialize<F>(&mut self, apply: F) -> Result<()>
    where
        F: FnOnce(Uuid) -> Result<()>,
    {
        if self.phase != CommitPhase::Durable {
            return Err(TaibaiError::Internal(format!(
                "transaction {}: materialization in phase {:?}",
                self.decision_id, self.phase
            )));
        }
        apply(self.decision_id)
            .map_err(|cause| TaibaiError::CommittedPendingRecovery(Box::new(cause)))?;
        self.phase = CommitPhase::Materialized;
        Ok(())
    }

    /// The caller must prepare all fallible work before entering this closure.
    /// The closure must publish all participants through one visibility gate.
    pub(crate) fn publish<F>(&mut self, publish: F) -> Result<()>
    where
        F: FnOnce(),
    {
        if self.phase != CommitPhase::Materialized {
            return Err(TaibaiError::Internal(format!(
                "transaction {}: publication in phase {:?}",
                self.decision_id, self.phase
            )));
        }
        publish();
        self.phase = CommitPhase::Published;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn abort(&mut self) -> Result<()> {
        match self.phase {
            CommitPhase::Preparing | CommitPhase::Prepared => {
                self.phase = CommitPhase::Aborted;
                Ok(())
            }
            CommitPhase::Aborted => Ok(()),
            _ => Err(TaibaiError::Internal(format!(
                "transaction {}: rollback forbidden in phase {:?}",
                self.decision_id, self.phase
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cannot_publish_before_durable_materialization() {
        let mut txn = TransactionCommit::new();
        assert!(txn.publish(|| panic!("premature publication")).is_err());
        txn.prepared().unwrap();
        assert!(txn.materialize(|_| panic!("premature apply")).is_err());
        txn.decide(|_| Ok(())).unwrap();
        assert!(txn.publish(|| panic!("premature publication")).is_err());
        assert!(txn.abort().is_err());
        txn.materialize(|_| Ok(())).unwrap();
        txn.publish(|| {}).unwrap();
        assert_eq!(txn.phase(), CommitPhase::Published);
        assert!(txn.publish(|| panic!("duplicate publication")).is_err());
    }

    #[test]
    fn uncertain_decision_forbids_rollback_and_resubmission() {
        let mut txn = TransactionCommit::new();
        txn.prepared().unwrap();
        let result = txn.decide(|_| Err(TaibaiError::Storage("sync failed".into())));
        assert!(matches!(result, Err(TaibaiError::CommitOutcomeUnknown(_))));
        assert_eq!(txn.phase(), CommitPhase::Deciding);
        assert!(txn.abort().is_err());
        assert!(txn.decide(|_| panic!("duplicate decision")).is_err());
    }

    #[test]
    fn materialization_failure_preserves_decision_identity() {
        let mut txn = TransactionCommit::new();
        let id = txn.decision_id();
        txn.prepared().unwrap();
        txn.decide(|_| Ok(())).unwrap();
        let result = txn.materialize(|_| Err(TaibaiError::Storage("apply failed".into())));
        assert!(matches!(result, Err(TaibaiError::CommittedPendingRecovery(_))));
        assert_eq!(txn.phase(), CommitPhase::Durable);
        assert!(txn.abort().is_err());
        txn.materialize(|replay_id| {
            assert_eq!(id, replay_id);
            Ok(())
        }).unwrap();
        assert_eq!(txn.phase(), CommitPhase::Materialized);
    }

    #[test]
    fn abort_is_terminal_before_decision() {
        let mut txn = TransactionCommit::new();
        txn.prepared().unwrap();
        txn.abort().unwrap();
        txn.abort().unwrap();
        assert!(txn.decide(|_| panic!("aborted transaction")).is_err());
    }
}

mod decision;

mod journal;

/// Run after all legacy statement logs, before any component is loaded.
pub(crate) fn recover_pending(root: &std::path::Path) -> Result<()> {
    journal::recover_pending(root)
}

pub(crate) fn ensure_no_pending_decision(path: &std::path::Path) -> Result<()> {
    journal::ensure_no_pending_decision(path)
}

/// Commit an immutable set of operations under the caller's finalize lock.
/// Offset allocation, decision publication and retirement must be serialized.
/// Publication must not perform I/O or any other fallible work.
pub(super) fn commit_operations_locked(
    root: &std::path::Path,
    ops: &[super::recovery::Operation],
    publish: impl FnOnce(),
) -> Result<()> {
    if ops.is_empty() {
        return Err(TaibaiError::Internal(
            "transaction decision requires at least one operation".into(),
        ));
    }
    let mut txn = TransactionCommit::new();
    let prepared = journal::PreparedDecision::prepare(root, txn.decision_id(), ops)?;
    txn.prepared()?;
    #[cfg(test)]
    if crate::common::fault_injection::should_fail(
        crate::common::fault_injection::FaultPoint::UpdateBeforeDecision,
    ) {
        return Err(TaibaiError::Internal(
            "injected UPDATE failure before durable decision".into(),
        ));
    }
    txn.decide(|_| prepared.publish())?;
    txn.materialize(|id| journal::materialize_decision_locked(root, id))?;
    txn.publish(publish)
}

#[cfg(test)]
mod commit_operations_tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn publishes_once_after_both_tables_are_materialized() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let a = root.join("db/a/memtable_tail/a.tail");
        let b = root.join("db/b/deletions/b.log");
        let ops = vec![(a.clone(), 0, vec![1, 2]), (b.clone(), 0, vec![3, 4])];
        let calls = Cell::new(0);
        {
            let _guard = super::super::finalize_lock().lock().unwrap_or_else(|e| e.into_inner());
            commit_operations_locked(root, &ops, || {
                assert_eq!(std::fs::read(&a).unwrap(), vec![1, 2]);
                assert_eq!(std::fs::read(&b).unwrap(), vec![3, 4]);
                calls.set(calls.get() + 1);
            }).unwrap();
        }
        assert_eq!(calls.get(), 1);
        recover_pending(root).unwrap();
        assert_eq!(std::fs::read(a).unwrap(), vec![1, 2]);
        assert_eq!(std::fs::read(b).unwrap(), vec![3, 4]);
    }

    #[test]
    fn pending_decision_fences_runtime_writes_until_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let table_dir = root.join("db").join("t");
        std::fs::create_dir_all(&table_dir).unwrap();
        let target = table_dir.join("deletions").join("dv.log");
        let ops: Vec<super::super::recovery::Operation> =
            vec![(target.clone(), 0, vec![1, 2])];
        journal::PreparedDecision::prepare(root, Uuid::new_v4(), &ops)
            .unwrap()
            .publish()
            .unwrap();

        assert!(super::super::append_file_bytes(&target, Some(b"DEL1"), b"x", true).is_err());
        assert!(!target.exists(), "fenced direct append must not create its target");
        let scope = super::super::begin(&table_dir);
        super::super::append_file_bytes(&target, Some(b"DEL1"), b"x", true).unwrap();
        assert!(scope.commit().is_err(), "fenced scope commit must be rejected");
        assert!(!target.exists(), "fenced statement commit must not materialize");
        assert!(super::super::barrier_table(&table_dir).is_err());

        recover_pending(root).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), vec![1, 2]);
        super::super::append_file_bytes(&target, None, b"z", true).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), vec![1, 2, b'z']);
        super::super::barrier_table(&table_dir).unwrap();
    }

    #[test]
    fn conflicting_target_blocks_publication_and_preserves_decision() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let a = root.join("db/a/memtable_tail/a.tail");
        let b = root.join("db/b/deletions/b.log");
        std::fs::create_dir_all(b.parent().unwrap()).unwrap();
        std::fs::write(&b, [9, 9]).unwrap();
        let ops = vec![(a.clone(), 0, vec![1, 2]), (b.clone(), 0, vec![3, 4])];
        let error = {
            let _guard = super::super::finalize_lock().lock().unwrap_or_else(|e| e.into_inner());
            commit_operations_locked(root, &ops, || panic!("published failed transaction")).unwrap_err()
        };
        assert!(matches!(error, TaibaiError::CommittedPendingRecovery(_)));
        assert!(!a.try_exists().unwrap());
        assert_eq!(std::fs::read(&b).unwrap(), vec![9, 9]);
        assert!(recover_pending(root).is_err());
        std::fs::remove_file(&b).unwrap();
        recover_pending(root).unwrap();
        assert_eq!(std::fs::read(a).unwrap(), vec![1, 2]);
        assert_eq!(std::fs::read(b).unwrap(), vec![3, 4]);
    }
}
