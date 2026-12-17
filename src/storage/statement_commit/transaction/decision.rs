//! One immutable redo record per transaction. No partial decision is valid.
//! The outer checksum covers the identity, payload length and all operations.

use super::super::{decode_record, encode_record, recovery::Operation, MAX_RECORD_BYTES};
use super::{Result, TaibaiError, Uuid};
use std::path::{Component, Path};

const MAGIC: &[u8; 8] = b"TBTXCM01";
const HEADER: usize = 8 + 16 + 4;
const CHECKSUM: usize = 4;

fn invalid(reason: &str) -> TaibaiError {
    TaibaiError::Storage(format!("invalid transaction decision: {reason}"))
}

fn validate(root: &Path, ops: &[Operation]) -> Result<()> {
    if ops.is_empty() {
        return Err(invalid("empty operation list"));
    }
    let mut ends = std::collections::HashMap::new();
    let mut size = 5usize;
    for (path, offset, bytes) in ops {
        let rel = path.strip_prefix(root).map_err(|_| invalid("target outside data root"))?;
        let name = rel.to_str().ok_or_else(|| invalid("non-UTF8 target"))?;
        let mut parts = rel.components();
        let db = match parts.next() {
            Some(Component::Normal(db)) => db.to_str().ok_or_else(|| invalid("database name"))?,
            _ => return Err(invalid("missing database")),
        };
        if db.starts_with('.') || matches!(db, "meta" | "wal") {
            return Err(invalid("reserved database"));
        }
        if !matches!(parts.next(), Some(Component::Normal(_))) {
            return Err(invalid("missing table"));
        }
        let component = match parts.next() {
            Some(Component::Normal(part)) => part.to_str(),
            _ => None,
        };
        if !matches!(component, Some("indexes" | "deletions" | "memtable_tail"))
            || parts.clone().next().is_none()
            || !parts.all(|part| matches!(part, Component::Normal(_)))
        {
            return Err(invalid("unexpected component target"));
        }
        let end = offset.checked_add(bytes.len() as u64).ok_or_else(|| invalid("offset overflow"))?;
        if let Some(previous) = ends.insert(path, end) {
            if previous != *offset {
                return Err(invalid("non-contiguous appends"));
            }
        }
        size = size.checked_add(16)
            .and_then(|n| n.checked_add(name.len()))
            .and_then(|n| n.checked_add(bytes.len()))
            .ok_or_else(|| invalid("size overflow"))?;
        if size > MAX_RECORD_BYTES {
            return Err(invalid("record exceeds size limit"));
        }
    }
    Ok(())
}

pub(super) fn encode(root: &Path, id: Uuid, ops: &[Operation]) -> Result<Vec<u8>> {
    validate(root, ops)?;
    let payload = encode_record(root, ops)?;
    let mut out = Vec::with_capacity(HEADER + payload.len() + CHECKSUM);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(id.as_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&payload);
    let crc = crc32fast::hash(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
}

pub(super) fn decode(root: &Path, expected: Uuid, record: &[u8]) -> Result<Vec<Operation>> {
    if record.len() < HEADER + CHECKSUM || &record[..8] != MAGIC {
        return Err(invalid("missing header or unsupported format"));
    }
    let size = u32::from_le_bytes(record[24..HEADER].try_into().unwrap()) as usize;
    if !(5..=MAX_RECORD_BYTES).contains(&size) || record.len() != HEADER + size + CHECKSUM {
        return Err(invalid("length mismatch"));
    }
    let end = HEADER + size;
    let stored = u32::from_le_bytes(record[end..].try_into().unwrap());
    if crc32fast::hash(&record[..end]) != stored {
        return Err(invalid("checksum mismatch"));
    }
    if &record[8..24] != expected.as_bytes() {
        return Err(invalid("decision identity mismatch"));
    }
    let payload = &record[HEADER..end];
    let count = u32::from_le_bytes(payload[1..5].try_into().unwrap()) as usize;
    if count > (size - 5) / 16 {
        return Err(invalid("impossible operation count"));
    }
    let ops = decode_record(root, payload)?;
    validate(root, &ops)?;
    Ok(ops)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cross_table_record_preserves_identity_offsets_and_bytes() {
        let root = Path::new("data");
        let id = Uuid::new_v4();
        let ops = vec![
            (root.join("db/a/deletions/a.log"), 10, vec![1, 2]),
            (root.join("db/b/memtable_tail/b.tail"), 0, vec![3]),
            (root.join("db/a/deletions/a.log"), 12, vec![4]),
        ];
        let frame = encode(root, id, &ops).unwrap();
        assert_eq!(decode(root, id, &frame).unwrap(), ops);
        assert!(decode(root, Uuid::new_v4(), &frame).is_err());
    }

    #[test]
    fn rejects_every_truncation_and_single_byte_corruption() {
        let root = Path::new("data");
        let id = Uuid::new_v4();
        let ops = vec![(root.join("db/t/indexes/a.delta"), 2, vec![3, 4])];
        let mut frame = encode(root, id, &ops).unwrap();
        for i in 0..frame.len() {
            assert!(decode(root, id, &frame[..i]).is_err());
            frame[i] ^= 1;
            assert!(decode(root, id, &frame).is_err());
            frame[i] ^= 1;
        }
    }

    #[test]
    fn rejects_discontinuous_or_overflowing_offsets() {
        let root = Path::new("data");
        let path = root.join("db/t/indexes/a.delta");
        let id = Uuid::new_v4();
        let ops = vec![(path.clone(), 0, vec![1]), (path.clone(), 2, vec![2])];
        assert!(encode(root, id, &ops).is_err());
        assert!(encode(root, id, &[(path, u64::MAX, vec![1])]).is_err());
    }
}
