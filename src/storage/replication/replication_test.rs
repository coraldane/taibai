use super::*;

fn tail_event(table: &str) -> ReplicationEvent {
    ReplicationEvent::TailAppend {
        db: "main".into(),
        table: table.into(),
        partition: "2026".into(),
        memtable_id: Uuid::new_v4(),
        first_lsn: 1,
        last_lsn: 2,
        frames: vec![1, 2, 3, 4],
    }
}

#[test]
fn event_codec_round_trips() {
    for event in [
        tail_event("t"),
        ReplicationEvent::TailMutation {
            db: "main".into(),
            table: "t".into(),
            memtable_id: Uuid::new_v4(),
            is_update: false,
            sequence: 42,
            payload: vec![0x52, 0x47, 0x42, 0x54, 1, 2, 3],
        },
        ReplicationEvent::TailMutation {
            db: "main".into(),
            table: "t".into(),
            memtable_id: Uuid::new_v4(),
            is_update: true,
            sequence: 43,
            payload: Vec::new(),
        },
        ReplicationEvent::SegmentUpdate {
            db: "main".into(),
            table: "t".into(),
            segment: "seg_00001.dat".into(),
            kind: SegmentUpdateKind::Prefix,
        },
        ReplicationEvent::SegmentUpdate {
            db: "main".into(),
            table: "t".into(),
            segment: "p2026_0001.dat".into(),
            kind: SegmentUpdateKind::Final,
        },
        ReplicationEvent::ManifestCommit {
            db: "main".into(),
            table: "t".into(),
            record: crate::storage::manifest::ManifestRecord::Commit {
                version: 7,
                added: vec![crate::storage::manifest::SegmentAddition {
                    entry: crate::storage::manifest::SegmentEntry {
                        id: Uuid::new_v4(),
                        path: std::path::PathBuf::from("seg_00007.dat"),
                        partition: "p2026".into(),
                        rows: 100,
                        deleted: 3,
                    },
                }],
                retired: vec![Uuid::new_v4()],
                deleted: vec![crate::storage::manifest::SegmentDeletion {
                    id: Uuid::new_v4(),
                    deleted: 9,
                }],
            },
            bitmaps: vec![ManifestCommitBitmap {
                segment: "seg_00007.dat".into(),
                bitmap: vec![0b1010_0001, 0, 0],
                deleted: 3,
            }],
            retired_memtables: vec![ManifestCommitRetirement {
                memtable_id: Uuid::new_v4(),
                segment: "seg_00007.dat".into(),
            }],
            retired_segments: vec!["seg_00001.dat".into()],
        },
        ReplicationEvent::ManifestCommit {
            db: "main".into(),
            table: "t".into(),
            record: crate::storage::manifest::ManifestRecord::Commit {
                version: 8,
                added: Vec::new(),
                retired: Vec::new(),
                deleted: Vec::new(),
            },
            bitmaps: vec![ManifestCommitBitmap {
                segment: "seg_00007.dat".into(),
                bitmap: vec![0xff],
                deleted: 8,
            }],
            retired_memtables: Vec::new(),
            retired_segments: Vec::new(),
        },
    ] {
        let decoded = ReplicationEvent::decode(&event.encode()).unwrap();
        assert_eq!(decoded, event);
    }
}

#[test]
fn event_decode_rejects_truncated_and_unknown() {
    let event = tail_event("t");
    let bytes = event.encode();
    assert!(ReplicationEvent::decode(&bytes[..bytes.len() - 1]).is_err());
    let mut unknown = bytes.clone();
    unknown[0..2].copy_from_slice(&999u16.to_le_bytes());
    assert!(ReplicationEvent::decode(&unknown).is_err());
    assert!(ReplicationEvent::decode(&[]).is_err());
}

#[test]
fn rep_log_sequences_ring_and_fans_out() {
    let dir = tempfile::tempdir().unwrap();
    // Capacity is floored at 16, so push past that to exercise eviction.
    let log = RepLog::new(16, u64::MAX, dir.path()).with_persist_every(1 << 20);
    let (tx, rx) = crossbeam_channel::bounded(64);
    log.register_session(&tx);

    let mut seqs = Vec::new();
    for i in 0..20 {
        seqs.push(log.try_publish(tail_event(&format!("t{i}"))).expect("replication publication failed"));
    }
    assert_eq!(
        seqs,
        (1..=20).collect::<Vec<_>>(),
        "seqs are dense and monotonic"
    );
    // Ring capacity 16: only seqs 5..=20 remain.
    assert_eq!(log.events_after(4).unwrap().len(), 16);

    // Resume inside the ring window works; beyond it errors.
    assert_eq!(log.events_after(4).unwrap()[0].0, 5);
    assert!(log.events_after(0).is_err(), "gap older than ring");

    // Session removal, then close the channel: `rx.iter()` blocks until
    // every sender is gone.
    log.remove_session(&tx);
    assert_eq!(log.session_count(), 0);
    drop(tx);
    let received: Vec<u64> = rx.iter().map(|(seq, _)| seq).collect();
    assert_eq!(received, seqs);
}

#[test]
fn applied_seq_state_persists_and_advances_monotonically() {
    let dir = tempfile::tempdir().unwrap();
    {
        let state = AppliedSeqState::load(dir.path());
        assert_eq!(state.applied(), 0);
        assert!(state.persist(1).is_err(), "missing prepared event must fail");
        state.prepare(1, 11, b"first").unwrap();
        assert!(state.persist(2).is_err(), "mismatched sequence must fail");
        state.persist(1).unwrap();
        assert_eq!(state.applied(), 1);
        state.prepare(2, 12, b"second").unwrap();
        state.persist(2).unwrap();
        assert_eq!(state.applied(), 2);
    }
    let reloaded = AppliedSeqState::load(dir.path());
    assert_eq!(reloaded.applied(), 2);
}

#[test]
fn rep_log_resumes_after_persisted_seq() {
    let dir = tempfile::tempdir().unwrap();
    {
        let log = RepLog::new(64, u64::MAX, dir.path()).with_persist_every(1);
        log.try_publish(tail_event("t")).expect("replication publication failed");
        log.try_publish(tail_event("t")).expect("replication publication failed");
        assert_eq!(log.persisted_seq(), 2);
        log.flush_seq();
    }
    let reopened = RepLog::new(64, u64::MAX, dir.path()).with_persist_every(1 << 20);
    assert_eq!(reopened.current_seq(), 2, "seq resumes after restart");
    assert_eq!(reopened.persisted_seq(), 2);
    assert_eq!(reopened.try_publish(tail_event("t")).expect("replication publication failed"), 3);
}
/// P0: a primary that restarts on a stale seq file (the file lags by up
/// to `persist_every` events) stamps fresh events with seqs a standby
/// already applied. A reconnecting standby's watermark must re-stamp the
/// ring above itself, or every resume filter silently drops the new
/// events and the pair diverges without any error.
#[test]
fn standby_watermark_re_stamps_a_lagging_ring() {
    let temp = tempfile::tempdir().unwrap();
    let log = RepLog::new(64, u64::MAX, temp.path());
    // Simulate a crash + restart on a stale file: the file says 0 (only
    // persisted every 256), a standby out there applied seq 3.
    let reused = log.try_publish(tail_event("t")).expect("replication publication failed"); // stamped with a reused seq
    assert_eq!(reused, 1, "control: seq resumed from the stale file");
    log.note_standby_applied(3);
    let history = log.events_after(3).unwrap();
    assert_eq!(
        history.len(),
        1,
        "the causally-new event must survive the resume filter"
    );
    assert_eq!(history[0].0, 4, "re-stamped above the standby watermark");
    assert_eq!(log.current_seq(), 4);
    // Subsequent publishes continue above the watermark.
    assert_eq!(log.try_publish(tail_event("t")).expect("replication publication failed"), 5);
    // A normal resume (watermark at or below current) re-stamps nothing.
    log.note_standby_applied(2);
    assert_eq!(log.current_seq(), 5);
}
#[test]
fn has_session_turns_false_after_removal_or_slow_consumer_drop() {
    let dir = tempfile::tempdir().unwrap();
    let log = RepLog::new(16, u64::MAX, dir.path()).with_persist_every(1 << 20);

    let (tx, _rx) = crossbeam_channel::bounded(64);
    log.register_session(&tx);
    assert!(log.has_session(&tx));
    log.remove_session(&tx);
    assert!(!log.has_session(&tx));

    // A consumer that never drains its 1-slot queue gets dropped by the
    // fan-out; the push thread relies on has_session to notice and exit.
    let (slow_tx, _slow_rx) = crossbeam_channel::bounded(1);
    log.register_session(&slow_tx);
    assert!(log.has_session(&slow_tx));
    log.try_publish(tail_event("a")).expect("replication publication failed");
    log.try_publish(tail_event("b")).expect("replication publication failed");
    assert!(
        !log.has_session(&slow_tx),
        "slow consumer should be dropped"
    );
    assert_eq!(log.session_count(), 0);
}

#[test]
fn ring_stats_tracks_bytes_and_capacity_eviction() {
    let dir = tempfile::TempDir::new().unwrap();
    let log = RepLog::new(16, u64::MAX, dir.path()).with_persist_every(1 << 20);

    let big = ReplicationEvent::TailAppend {
        db: "main".into(),
        table: "t".into(),
        partition: "2026".into(),
        memtable_id: Uuid::new_v4(),
        first_lsn: 1,
        last_lsn: 2,
        frames: vec![0u8; 4096],
    };
    log.try_publish(big).expect("replication publication failed");
    let (len, bytes) = log.ring_stats();
    assert_eq!(len, 1);
    assert!(bytes >= 4096, "ring bytes must cover the frame payload");

    for _ in 0..64 {
        log.try_publish(tail_event("t")).expect("replication publication failed");
    }
    let (len, _) = log.ring_stats();
    assert_eq!(len, 16, "ring must stay entry-bounded at capacity");
}

#[test]
fn ring_respects_byte_budget_in_addition_to_entry_cap() {
    let dir = tempfile::TempDir::new().unwrap();
    // 1.5 MiB budget; each event carries a ~600 KiB frame payload.
    let budget = 1536 * 1024;
    let log = RepLog::new(64, budget, dir.path()).with_persist_every(1 << 20);

    let frame_event = |n: usize| ReplicationEvent::TailAppend {
        db: "main".into(),
        table: "t".into(),
        partition: "2026".into(),
        memtable_id: Uuid::new_v4(),
        first_lsn: 1,
        last_lsn: 2,
        frames: vec![0u8; n],
    };
    for _ in 0..8 {
        log.try_publish(frame_event(600 * 1024)).expect("replication publication failed");
    }
    let (len, bytes) = log.ring_stats();
    assert!(
        bytes <= budget,
        "ring bytes {bytes} must stay under {budget}"
    );
    assert!(
        len < 8,
        "oldest events must be evicted past the byte budget"
    );
}

#[test]
fn ring_keeps_the_newest_event_even_when_it_alone_exceeds_the_budget() {
    let dir = tempfile::TempDir::new().unwrap();
    let log = RepLog::new(64, 1024 * 1024, dir.path()).with_persist_every(1 << 20);

    let frame_event = |n: usize| ReplicationEvent::TailAppend {
        db: "main".into(),
        table: "t".into(),
        partition: "2026".into(),
        memtable_id: Uuid::new_v4(),
        first_lsn: 1,
        last_lsn: 2,
        frames: vec![0u8; n],
    };
    log.try_publish(frame_event(2 * 1024 * 1024)).expect("replication publication failed");
    let (len, bytes) = log.ring_stats();
    assert_eq!(len, 1);
    assert!(
        bytes > 1024 * 1024,
        "oversized newest event must be retained"
    );

    // The next publish evicts the oversized predecessor, never the newest.
    log.try_publish(frame_event(64)).expect("replication publication failed");
    let (len, _) = log.ring_stats();
    assert_eq!(len, 1);
}

#[test]
fn rep_log_full_session_reconnect_preserves_committed_events() {
    let dir = tempfile::tempdir().unwrap();
    let log = RepLog::new(64, u64::MAX, dir.path()).with_persist_every(1);
    let (tx, rx) = crossbeam_channel::bounded(1);
    log.register_session(&tx);
    let first = tail_event("first");
    let second = tail_event("second");
    log.try_publish(first).expect("replication publication failed");
    assert_eq!(rx.len(), 1);
    let applied = log.current_seq();
    log.try_publish(second.clone()).expect("replication publication failed");
    let committed = log.current_seq();
    assert_eq!(committed, applied + 1);
    drop(rx);
    drop(tx);
    let history = log.events_after(applied).expect("full session must not lose retained history");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].0, committed);
    assert_eq!(history[0].1.encode(), second.encode());
    drop(history);
    drop(log);
    let reopened = RepLog::new(64, u64::MAX, dir.path());
    assert!(reopened.current_seq() >= committed);
    match reopened.events_after(applied) {
        Ok(history) => {
            assert_eq!(history.len(), 1, "never report a missing committed event as caught up");
            assert_eq!(history[0].0, committed);
            assert_eq!(history[0].1.encode(), second.encode());
        }
        Err(_) => {} // Missing history must explicitly require resynchronization.
    }
}

#[test]
fn primary_rejects_corrupt_sequence_file() {
    for raw in ["", "broken", "-1", "18446744073709551616"] {
        let dir = tempfile::tempdir().unwrap();
        let wal = dir.path().join("wal");
        std::fs::create_dir_all(&wal).unwrap();
        let path = wal.join("replication_seq");
        std::fs::write(&path, raw).unwrap();
        assert!(RepLog::new_primary(64, u64::MAX, dir.path()).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), raw);
    }
}

#[test]
fn primary_rejects_unwritable_sequence_reservation() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    std::fs::create_dir_all(&wal).unwrap();
    let path = wal.join("replication_seq");
    std::fs::write(&path, "42").unwrap();
    std::fs::create_dir(path.with_extension("seq.tmp")).unwrap();
    assert!(RepLog::new_primary(64, u64::MAX, dir.path()).is_err());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "42");
}

#[test]
fn primary_rejects_exhausted_sequence_space() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    std::fs::create_dir_all(&wal).unwrap();
    let path = wal.join("replication_seq");
    for seq in [u64::MAX, u64::MAX - DEFAULT_PERSIST_EVERY] {
        std::fs::write(&path, seq.to_string()).unwrap();
        assert!(RepLog::new_primary(64, u64::MAX, dir.path()).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), seq.to_string());
    }
}

#[test]
fn primary_repeated_restart_reserves_durable_sequence_windows() {
    let dir = tempfile::tempdir().unwrap();
    let mut previous = 0;
    for _ in 0..3 {
        let log = RepLog::new_primary(64, u64::MAX, dir.path()).unwrap();
        let reserved = log.current_seq();
        assert!(reserved > previous);
        assert_eq!(log.persisted_seq(), reserved);
        assert_eq!(durable_replication_seq(dir.path()), reserved);
        assert!(log.events_after(previous).is_err());
        previous = log.try_publish(tail_event("t")).expect("replication publication failed");
        assert_eq!(previous, reserved + 1);
        drop(log);
    }
}

#[test]
fn primary_runtime_reservation_failure_blocks_publication() {
    let dir = tempfile::tempdir().unwrap();
    let log = RepLog::new_primary(64, u64::MAX, dir.path()).unwrap();
    let before = log.current_seq();
    let durable = log.persisted_seq();
    let (tx, rx) = crossbeam_channel::bounded(8);
    log.register_session(&tx);
    let path = dir.path().join("wal").join("replication_seq");
    std::fs::create_dir(path.with_extension("seq.tmp")).unwrap();
    assert!(log.try_publish(tail_event("reservation_failure")).is_err());
    assert_eq!(log.current_seq(), before, "failed reservation advanced sequence");
    assert_eq!(log.persisted_seq(), durable);
    assert_eq!(durable_replication_seq(dir.path()), durable);
    assert_eq!(log.ring_stats().0, 0, "failed event entered replay history");
    assert!(rx.try_recv().is_err(), "failed event reached a standby");
}

#[test]
fn primary_window_rollover_failure_preserves_published_history() {
    let dir = tempfile::tempdir().unwrap();
    let log = RepLog::new_primary(512, u64::MAX, dir.path()).unwrap();
    let start = log.current_seq();
    for offset in 1..=DEFAULT_PERSIST_EVERY {
        assert_eq!(log.try_publish(tail_event("before_rollover")).expect("replication publication failed"), start + offset);
    }
    let before = log.current_seq();
    let durable = log.persisted_seq();
    assert!(durable >= before);
    let history_len = log.ring_stats().0;
    let (tx, rx) = crossbeam_channel::bounded(8);
    log.register_session(&tx);
    let path = dir.path().join("wal").join("replication_seq");
    std::fs::create_dir(path.with_extension("seq.tmp")).unwrap();
    assert!(log.try_publish(tail_event("rollover_failure")).is_err());
    assert_eq!(log.current_seq(), before);
    assert_eq!(log.persisted_seq(), durable);
    assert_eq!(durable_replication_seq(dir.path()), durable);
    assert_eq!(log.ring_stats().0, history_len);
    assert!(rx.try_recv().is_err());
}

#[test]
fn failed_publication_forces_bootstrap_and_drops_live_sessions() {
    let dir = tempfile::tempdir().unwrap();
    let log = RepLog::new_primary(64, u64::MAX, dir.path()).unwrap();
    let start = log.current_seq();
    let (tx, _rx) = crossbeam_channel::bounded(8);
    log.register_session(&tx);
    assert_eq!(log.session_count(), 1);

    let tmp = dir.path().join("wal").join("replication_seq.seq.tmp");
    std::fs::create_dir(&tmp).unwrap();
    assert!(log.try_publish(tail_event("lost")).is_err());
    assert_eq!(log.current_seq(), start, "failed publish must not advance the cursor");
    assert_eq!(log.session_count(), 0, "live standby would miss the durable local mutation");
    let error = log.events_after(start).unwrap_err().to_string();
    assert!(error.contains("publication failed"), "unexpected error: {error}");
    std::fs::remove_dir(&tmp).unwrap();

    // The next publish reuses the sequence number; a standby still behind
    // the gap must bootstrap rather than receive only the newer event.
    assert_eq!(log.try_publish(tail_event("next")).unwrap(), start + 1);
    assert!(log.events_after(start).is_err());

    // A bootstrap cut at the current seq-1 snapshot includes the mutation whose
    // event was lost, so it clears the gap and allows resuming.
    log.note_bootstrap_applied(start);
    assert_eq!(log.events_after(start).unwrap().len(), 1);
    assert_eq!(log.events_after(log.current_seq()).unwrap().len(), 0);
}

#[test]
fn dropped_enqueue_marks_publication_gap() {
    let dir = tempfile::tempdir().unwrap();
    let log = RepLog::new(64, u64::MAX, dir.path()).with_persist_every(1 << 20);
    let (tx, _rx) = crossbeam_channel::bounded(8);
    log.register_session(&tx);
    log.try_publish(tail_event("before")).unwrap();
    assert_eq!(log.current_seq(), 1);

    // No commit thread wired: the structural event cannot be queued and the
    // stream must be treated as broken instead of silently dropping it.
    log.enqueue(ReplicationEvent::SegmentUpdate {
        db: "main".into(),
        table: "t".into(),
        segment: "seg.dat".into(),
        kind: SegmentUpdateKind::Final,
    });
    assert_eq!(log.session_count(), 0);
    assert!(log.events_after(1).is_err());
}
