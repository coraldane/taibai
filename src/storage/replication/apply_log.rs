use super::AppliedSeqState;
use crate::common::error::{Result, TaibaiError};
use crate::storage::segment::meta::{atomic_replace, sync_parent_dir};
use std::{fs, io::Write, path::Path};

pub(super) fn replace(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension("repl_tmp");
    let mut file = fs::File::create(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    atomic_replace(&tmp, path)?;
    sync_parent_dir(path)
}

pub(super) fn remove(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => (),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    sync_parent_dir(path)
}

fn invalid() -> TaibaiError {
    TaibaiError::Storage("inconsistent replication journal; re-bootstrap required".into())
}

pub(super) fn save(path: &Path, body: &[u8]) -> Result<()> {
    let mut buf = b"RPL1".to_vec();
    buf.extend_from_slice(&crc32fast::hash(body).to_le_bytes());
    buf.extend_from_slice(body);
    replace(path, &buf)
}

pub(super) fn read(path: &Path) -> Result<Option<Vec<u8>>> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    if bytes.len() < 8
        || &bytes[..4] != b"RPL1"
        || bytes[4..8] != crc32fast::hash(&bytes[8..]).to_le_bytes()
    {
        return Err(invalid());
    }
    Ok(Some(bytes[8..].to_vec()))
}

impl AppliedSeqState {
    pub(super) fn open(root: &Path) -> Result<Self> {
        let wal = root.join("wal");
        fs::create_dir_all(&wal)?;
        sync_parent_dir(&wal)?;
        let path = wal.join("replication_applied");
        let seq = match fs::read_to_string(&path) {
            Ok(raw) => raw.trim().parse::<u64>().map_err(|_| invalid())?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e.into()),
        };
        sync_parent_dir(&path)?;
        Ok(Self::from_seq(path, seq))
    }
}

pub(super) fn prepare(state: &AppliedSeqState, seq: u64, digest: u32, event: &[u8]) -> Result<()> {
    let path = state.path.with_file_name("replication_inflight");
    let base = state.applied();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    if base.checked_add(1) != Some(seq) {
        return Err(invalid());
    }
    let mut intent = base.to_le_bytes().to_vec();
    intent.extend_from_slice(&seq.to_le_bytes());
    intent.extend_from_slice(&digest.to_le_bytes());
    intent.extend_from_slice(&(event.len() as u32).to_le_bytes());
    intent.extend_from_slice(event);
    if let Some(previous) = read(&path)? {
        if previous.len() < 24 {
            return Err(invalid());
        }
        let previous_base = u64::from_le_bytes(previous[0..8].try_into().unwrap());
        let target = u64::from_le_bytes(previous[8..16].try_into().unwrap());
        let event_len = u32::from_le_bytes(previous[20..24].try_into().unwrap()) as usize;
        if previous.len() != 24 + event_len {
            return Err(invalid());
        }
        if target > base && (previous_base != base || target != seq || previous != intent) {
            return Err(invalid());
        }
    }
    save(&path, &intent)
}

pub(super) fn inflight(state: &AppliedSeqState) -> Result<Option<(u64, u32, Vec<u8>)>> {
    let path = state.path.with_file_name("replication_inflight");
    let Some(body) = read(&path)? else {
        return Ok(None);
    };
    if body.len() < 24 {
        return Err(invalid());
    }
    let seq = u64::from_le_bytes(body[8..16].try_into().unwrap());
    let digest = u32::from_le_bytes(body[16..20].try_into().unwrap());
    let len = u32::from_le_bytes(body[20..24].try_into().unwrap()) as usize;
    if body.len() != 24 + len {
        return Err(invalid());
    }
    if seq <= state.applied() {
        remove(&path)?;
        return Ok(None);
    }
    Ok(Some((seq, digest, body[24..].to_vec())))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn interrupted_commit_requires_identical_replay() {
        let dir = tempfile::tempdir().unwrap();
        let open = || AppliedSeqState::open(dir.path()).unwrap();
        open().prepare(1, 123, b"event-1").unwrap();
        assert!(open().prepare(1, 124, b"event-2").is_err());
        assert!(open().prepare(2, 123, b"event-2").is_err());
        let state = open();
        state.prepare(1, 123, b"event-1").unwrap();
        let tmp = state.path.with_extension("repl_tmp");
        fs::create_dir(&tmp).unwrap();
        assert!(state.persist(1).is_err());
        assert_eq!(open().applied(), 0);
        assert_eq!(state.applied(), 0);
        fs::remove_dir(tmp).unwrap();
        open().persist(1).unwrap();
        open().prepare(2, 124, b"event-2").unwrap();
        fs::write(state.path.with_file_name("replication_inflight"), b"broken").unwrap();
        assert!(open().prepare(2, 124, b"event-2").is_err());
        fs::write(state.path, b"broken").unwrap();
        assert!(AppliedSeqState::open(dir.path()).is_err());
    }

    #[test]
    fn prepare_rejects_sequence_gap_before_persisting_intent() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppliedSeqState::open(dir.path()).unwrap();
        assert!(state.prepare(2, 22, b"event-2").is_err());
        assert!(!state.path.with_file_name("replication_inflight").exists());
        state.prepare(1, 11, b"event-1").unwrap();
        state.persist(1).unwrap();
        assert!(state.prepare(3, 33, b"event-3").is_err());
    }

    #[test]
    fn stale_inflight_after_durable_watermark_is_discarded() {
        let dir = tempfile::tempdir().unwrap();
        let open = || AppliedSeqState::open(dir.path()).unwrap();
        let state = open();
        state.prepare(1, 11, b"event-1").unwrap();
        // Crash window: `replication_applied` renamed to 1, inflight not yet removed.
        fs::write(&state.path, b"1").unwrap();
        let reopened = open();
        assert_eq!(reopened.applied(), 1);
        assert!(reopened.inflight().unwrap().is_none());
        assert!(!state.path.with_file_name("replication_inflight").exists());
        reopened.prepare(2, 22, b"event-2").unwrap();
        reopened.persist(2).unwrap();
        assert_eq!(open().applied(), 2);

        // A stale inflight left over before `prepare` must not block the next event.
        let dir2 = tempfile::tempdir().unwrap();
        let state = AppliedSeqState::open(dir2.path()).unwrap();
        state.prepare(1, 11, b"event-1").unwrap();
        fs::write(&state.path, b"1").unwrap();
        let state = AppliedSeqState::open(dir2.path()).unwrap();
        state.prepare(2, 22, b"event-2").unwrap();
        state.persist(2).unwrap();
        assert_eq!(AppliedSeqState::open(dir2.path()).unwrap().applied(), 2);
    }
}
