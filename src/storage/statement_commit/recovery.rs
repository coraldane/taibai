//! Read-only validation of the legacy TBSCOM01 statement log.
//! Only the caller holding the finalize lock may act on a validated prefix.
use super::{
    decode_record, log_path, Hasher, Result, TaibaiError, COMMIT_MAGIC, FRAME_HEADER,
    MAX_RECORD_BYTES,
};
use std::fs::File;
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};

pub(super) type Operation = (PathBuf, u64, Vec<u8>);

#[derive(Debug)]
pub(super) enum Scan {
    Missing,
    Complete(Vec<Operation>),
    TornTail { valid_len: u64, ops: Vec<Operation> },
}

pub(super) fn scan(table: &Path) -> Result<Scan> {
    let path = log_path(table);
    let mut file = match File::open(&path) {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Scan::Missing),
        Err(e) => return Err(e.into()),
    };
    let len = file.metadata()?.len();
    let result = scan_reader(table, &mut file, len)?;
    if file.metadata()?.len() != len {
        return Err(TaibaiError::Storage(format!(
            "statement log changed during recovery: {}",
            path.display()
        )));
    }
    Ok(result)
}

fn scan_reader(table: &Path, mut input: impl Read, len: u64) -> Result<Scan> {
    let mut ops = Vec::new();
    if len == 0 {
        return Ok(Scan::Complete(ops));
    }
    let mut magic = [0u8; COMMIT_MAGIC.len()];
    let n = len.min(magic.len() as u64) as usize;
    input.read_exact(&mut magic[..n])?;
    if magic[..n] != COMMIT_MAGIC[..n] {
        return Err(TaibaiError::Storage(format!(
            "invalid statement log magic at {}",
            log_path(table).display()
        )));
    }
    if n < magic.len() {
        return Ok(Scan::TornTail { valid_len: 0, ops });
    }
    let mut pos = n as u64;
    while pos < len {
        let remaining = len - pos;
        if remaining < FRAME_HEADER as u64 {
            let mut partial = [0u8; FRAME_HEADER];
            input.read_exact(&mut partial[..remaining as usize])?;
            return Ok(Scan::TornTail {
                valid_len: pos,
                ops,
            });
        }
        let mut header = [0u8; FRAME_HEADER];
        input.read_exact(&mut header)?;
        let size = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        if size > MAX_RECORD_BYTES {
            return Err(TaibaiError::Storage(format!(
                "statement commit record length out of range at offset {pos}"
            )));
        }
        let frame_len = FRAME_HEADER as u64 + size as u64;
        if frame_len > remaining {
            // V1 authenticates only the payload. A damaged length can hide
            // subsequent committed frames, so never checkpoint this prefix.
            return Err(TaibaiError::Storage(format!(
                "ambiguous V1 statement log frame in {} at offset {pos}: \
                 declared {frame_len} bytes, only {remaining} available; log preserved",
                log_path(table).display()
            )));
        }
        let mut payload = vec![0u8; size];
        input.read_exact(&mut payload)?;
        let expected = u32::from_le_bytes(header[4..8].try_into().unwrap());
        let mut hasher = Hasher::new();
        hasher.update(&payload);
        if hasher.finalize() != expected {
            return Err(TaibaiError::Storage(format!(
                "statement commit record failed its CRC at offset {pos}"
            )));
        }
        ops.extend(decode_record(table, &payload)?);
        pos += frame_len;
    }
    Ok(Scan::Complete(ops))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn missing_log_is_distinct_from_empty_log() {
        let dir = tempfile::tempdir().unwrap();
        let table = dir.path();
        assert!(matches!(scan(table).unwrap(), Scan::Missing));
        let path = log_path(table);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, b"").unwrap();
        assert!(matches!(scan(table).unwrap(), Scan::Complete(ops) if ops.is_empty()));
    }

    #[test]
    fn wrong_magic_is_never_a_torn_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let path = log_path(dir.path());
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        for bytes in [b"BAD".as_slice(), b"TBSCOM02", b"TBSCOM00remaining records"] {
            fs::write(&path, bytes).unwrap();
            assert!(scan(dir.path()).is_err());
            assert_eq!(fs::read(&path).unwrap(), bytes);
        }
    }

    #[test]
    fn actual_short_read_is_not_a_repairable_tail() {
        let table = Path::new("test");
        let claimed = (COMMIT_MAGIC.len() + FRAME_HEADER) as u64;
        assert!(scan_reader(table, &COMMIT_MAGIC[..], claimed).is_err());
    }

    #[test]
    fn every_valid_short_magic_prefix_is_recognized() {
        for n in 1..COMMIT_MAGIC.len() {
            let result = scan_reader(Path::new("test"), &COMMIT_MAGIC[..n], n as u64).unwrap();
            assert!(matches!(result, Scan::TornTail { valid_len: 0, ops } if ops.is_empty()));
        }
    }

    #[test]
    fn ambiguous_length_preserves_log_and_does_not_replay_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let table = dir.path();
        let target = table.join("deletions/dv.log");
        for bytes in [b"first".as_slice(), b"second", b"third"] {
            let scope = super::super::begin(table);
            super::super::append_file_bytes(&target, None, bytes, true).unwrap();
            scope.commit().unwrap();
        }
        let path = log_path(table);
        let mut log = fs::read(&path).unwrap();
        let start = COMMIT_MAGIC.len();
        let first_len = u32::from_le_bytes(log[start..start + 4].try_into().unwrap()) as usize;
        let second = start + FRAME_HEADER + first_len;
        let bad_len = u32::try_from(log.len() - second).unwrap();
        log[second..second + 4].copy_from_slice(&bad_len.to_le_bytes());
        fs::write(&path, &log).unwrap();
        fs::remove_file(&target).unwrap();
        for _ in 0..2 {
            assert!(super::super::recover_table(table).is_err());
            assert_eq!(fs::read(&path).unwrap(), log);
            assert!(!target.exists());
        }
    }

    #[test]
    fn failed_materialization_keeps_log_for_retry() {
        let dir = tempfile::tempdir().unwrap();
        let table = dir.path();
        let target = table.join("deletions/dv.log");
        let scope = super::super::begin(table);
        super::super::append_file_bytes(&target, None, b"rows", true).unwrap();
        scope.commit().unwrap();
        let path = log_path(table);
        let log = fs::read(&path).unwrap();
        fs::remove_file(&target).unwrap();
        fs::create_dir(&target).unwrap();
        assert!(super::super::recover_table(table).is_err());
        assert_eq!(fs::read(&path).unwrap(), log);
        fs::remove_dir(&target).unwrap();
        super::super::recover_table(table).unwrap();
        super::super::recover_table(table).unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"rows");
        assert_eq!(fs::read(&path).unwrap(), COMMIT_MAGIC);
    }
}
