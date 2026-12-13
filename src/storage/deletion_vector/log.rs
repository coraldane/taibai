//! 删除向量日志的记录编解码与文件读写。
//!
//! 文件 = `LOG_MAGIC` + 记录序列。每条记录是一帧：`载荷长度 u32 | 载荷 CRC32 u32 |
//! 载荷`。记录整帧写出后才 fsync、之后才改内存，所以崩溃只可能撕坏文件末尾那一帧：
//! 长度越过文件尾的按撕裂处理并截掉；长度完整但 CRC 不符的是已发布记录损坏，直接报错。

use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use crc32fast::Hasher;
use uuid::Uuid;

use crate::common::error::{Result, TaibaiError};
use crate::storage::deletion_vector::ImageDurabilityCheck;

use super::vector::Run;

pub(crate) const LOG_MAGIC: &[u8; 8] = b"TBDELV01";

/// 每张表的删除向量日志放在表目录下的这个子目录里。
pub(crate) const DIR_NAME: &str = "deletions";
pub(crate) const LOG_FILE: &str = "dv.log";

const FRAME_HEADER: usize = 8;

const TAG_STATEMENT: u8 = 1;
const TAG_COMMIT: u8 = 2;
const TAG_SNAPSHOT: u8 = 3;

/// 单条记录的上限，用来在长度字段损坏时立刻报错而不是预分配。
const MAX_RECORD_BYTES: usize = 256 * 1024 * 1024;

/// 一条语句在一个段上的净变化。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SegmentChange {
    pub id: Uuid,
    pub delete: Vec<Run>,
    pub revive: Vec<Run>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Record {
    /// 一条语句在一批段上的删除发布，整条记录一次落盘、全部段一起生效。`checks`
    /// 是多腿语句里其它腿的持久化水位：带它的记录在定稿之前可能整条撤销；不带
    /// 的是单腿语句，落盘即最终态。
    Statement {
        stmt: u64,
        checks: Option<Vec<ImageDurabilityCheck>>,
        changes: Vec<SegmentChange>,
    },
    /// 多腿语句的其它腿已落盘，它的 `Statement` 记录从此是最终态。
    Commit { stmt: u64 },
    /// 某段当前有效状态的检查点，取代它之前的全部记录；空区间表示该段已无删除。
    Snapshot { id: Uuid, runs: Vec<Run> },
}

/// `checks` 字段的有无：`Some` 是多腿语句，`None` 是单腿语句。
const CHECKS_PRESENT: u8 = 1;

struct Encoder {
    buf: Vec<u8>,
}

impl Encoder {
    fn u8(&mut self, value: u8) {
        self.buf.push(value);
    }

    fn u32(&mut self, value: u32) {
        self.buf.extend_from_slice(&value.to_le_bytes());
    }

    fn u64(&mut self, value: u64) {
        self.buf.extend_from_slice(&value.to_le_bytes());
    }

    fn uuid(&mut self, value: &Uuid) {
        self.buf.extend_from_slice(value.as_bytes());
    }

    fn text(&mut self, value: &str) {
        self.u32(value.len() as u32);
        self.buf.extend_from_slice(value.as_bytes());
    }

    fn runs(&mut self, runs: &[Run]) {
        self.u32(runs.len() as u32);
        for run in runs {
            self.u64(run.start);
            self.u64(run.len);
        }
    }
}

struct Decoder<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Decoder<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| corrupt("record overflows"))?;
        let slice = self
            .buf
            .get(self.pos..end)
            .ok_or_else(|| corrupt("record truncated"))?;
        self.pos = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn uuid(&mut self) -> Result<Uuid> {
        Ok(Uuid::from_bytes(self.take(16)?.try_into().unwrap()))
    }

    fn text(&mut self) -> Result<String> {
        let len = self.u32()? as usize;
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| corrupt("record text is not UTF-8"))
    }

    fn runs(&mut self) -> Result<Vec<Run>> {
        let len = self.u32()? as usize;
        let mut runs = Vec::with_capacity(len.min(1 << 20));
        for _ in 0..len {
            runs.push(Run {
                start: self.u64()?,
                len: self.u64()?,
            });
        }
        Ok(runs)
    }

    fn count(&mut self) -> Result<usize> {
        Ok(self.u32()? as usize)
    }
}

fn corrupt(reason: &str) -> TaibaiError {
    TaibaiError::Storage(format!("deletion vector log corrupt: {reason}"))
}

fn encode_checks(encoder: &mut Encoder, checks: &[ImageDurabilityCheck]) {
    encoder.u32(checks.len() as u32);
    for check in checks {
        encoder.uuid(&check.memtable_id);
        encoder.text(&check.partition);
        encoder.u64(check.expected_rows);
    }
}

fn decode_checks(decoder: &mut Decoder<'_>) -> Result<Vec<ImageDurabilityCheck>> {
    let len = decoder.count()?;
    let mut checks = Vec::with_capacity(len.min(1 << 16));
    for _ in 0..len {
        checks.push(ImageDurabilityCheck {
            memtable_id: decoder.uuid()?,
            partition: decoder.text()?,
            expected_rows: decoder.u64()?,
        });
    }
    Ok(checks)
}

fn encode_changes(encoder: &mut Encoder, changes: &[SegmentChange]) {
    encoder.u32(changes.len() as u32);
    for change in changes {
        encoder.uuid(&change.id);
        encoder.runs(&change.delete);
        encoder.runs(&change.revive);
    }
}

fn decode_changes(decoder: &mut Decoder<'_>) -> Result<Vec<SegmentChange>> {
    let len = decoder.count()?;
    let mut changes = Vec::with_capacity(len.min(1 << 16));
    for _ in 0..len {
        changes.push(SegmentChange {
            id: decoder.uuid()?,
            delete: decoder.runs()?,
            revive: decoder.runs()?,
        });
    }
    Ok(changes)
}

pub(crate) fn encode(record: &Record) -> Vec<u8> {
    let mut encoder = Encoder { buf: Vec::new() };
    match record {
        Record::Statement {
            stmt,
            checks,
            changes,
        } => {
            encoder.u8(TAG_STATEMENT);
            encoder.u64(*stmt);
            match checks {
                Some(checks) => {
                    encoder.u8(CHECKS_PRESENT);
                    encode_checks(&mut encoder, checks);
                }
                None => encoder.u8(0),
            }
            encode_changes(&mut encoder, changes);
        }
        Record::Commit { stmt } => {
            encoder.u8(TAG_COMMIT);
            encoder.u64(*stmt);
        }
        Record::Snapshot { id, runs } => {
            encoder.u8(TAG_SNAPSHOT);
            encoder.uuid(id);
            encoder.runs(runs);
        }
    }
    encoder.buf
}

fn decode(payload: &[u8]) -> Result<Record> {
    let mut decoder = Decoder {
        buf: payload,
        pos: 0,
    };
    let record = match decoder.u8()? {
        TAG_STATEMENT => {
            let stmt = decoder.u64()?;
            let checks = match decoder.u8()? {
                CHECKS_PRESENT => Some(decode_checks(&mut decoder)?),
                0 => None,
                other => return Err(corrupt(&format!("bad checks marker {other}"))),
            };
            Record::Statement {
                stmt,
                checks,
                changes: decode_changes(&mut decoder)?,
            }
        }
        TAG_COMMIT => Record::Commit {
            stmt: decoder.u64()?,
        },
        TAG_SNAPSHOT => Record::Snapshot {
            id: decoder.uuid()?,
            runs: decoder.runs()?,
        },
        other => return Err(corrupt(&format!("unknown record tag {other}"))),
    };
    if decoder.pos != payload.len() {
        return Err(corrupt("record has trailing bytes"));
    }
    Ok(record)
}

/// 读满缓冲区，返回实际读到的字节数（文件尾不足时小于缓冲区长度）。
fn read_up_to(file: &mut File, buf: &mut [u8]) -> Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match file.read(&mut buf[filled..])? {
            0 => break,
            read => filled += read,
        }
    }
    Ok(filled)
}

/// 追加一条记录。`durable` 为真时 fsync 后才返回。
pub(crate) fn append(file: &mut File, record: &Record, durable: bool) -> Result<u64> {
    let payload = encode(record);
    let mut frame = Vec::with_capacity(FRAME_HEADER + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    let crc = {
        let mut hasher = Hasher::new();
        hasher.update(&payload);
        hasher.finalize()
    };
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&payload);
    file.seek(SeekFrom::End(0))?;
    file.write_all(&frame)?;
    if durable {
        file.sync_data()?;
    }
    Ok(frame.len() as u64)
}

/// 一次打开、连续追加多条记录，返回写入的总字节数。不 fsync：只用于重放时按
/// 水位也能确认的定稿记录。
pub(crate) fn append_batch(path: &Path, records: &[Record]) -> Result<u64> {
    if records.is_empty() {
        return Ok(0);
    }
    let mut file = std::fs::OpenOptions::new().append(true).open(path)?;
    let mut written = 0u64;
    for record in records {
        written += append(&mut file, record, false)?;
    }
    Ok(written)
}

/// 顺序读出全部记录；文件末尾被撕坏的那一帧会被截掉。
pub(crate) fn read_all(path: &Path) -> Result<Vec<Record>> {
    Ok(read(path, true)?.0)
}

/// 顺序读出全部记录。`repair` 为真时把末尾被撕坏的那一帧截掉（启动重放）；为假时
/// 只读不写（离线检查）。返回 (记录, 残缺尾巴的字节数)。
pub(crate) fn read(path: &Path, repair: bool) -> Result<(Vec<Record>, u64)> {
    let mut file = File::open(path)?;
    let mut magic = [0u8; 8];
    let read = read_up_to(&mut file, &mut magic)?;
    if read < magic.len() {
        return Err(corrupt("log shorter than its magic"));
    }
    if magic != *LOG_MAGIC {
        return Err(corrupt("bad log magic"));
    }

    let file_len = file.metadata()?.len();
    let mut records = Vec::new();
    loop {
        let frame_start = file.stream_position()?;
        let mut header = [0u8; FRAME_HEADER];
        let read = read_up_to(&mut file, &mut header)?;
        if read == 0 {
            break;
        }
        let len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        if len > MAX_RECORD_BYTES {
            return Err(corrupt("record length out of range"));
        }
        let frame_len = FRAME_HEADER + len;
        if read < FRAME_HEADER || frame_start + frame_len as u64 > file_len {
            // 只有最后一帧可能被撕：它从未 fsync，也没改过内存，截掉即可。
            drop(file);
            if repair {
                truncate(path, frame_start)?;
            }
            return Ok((records, file_len - frame_start));
        }
        let mut frame = vec![0u8; frame_len];
        frame[..FRAME_HEADER].copy_from_slice(&header);
        read_up_to(&mut file, &mut frame[FRAME_HEADER..])?;
        let expected = u32::from_le_bytes(frame[4..8].try_into().unwrap());
        let payload = &frame[FRAME_HEADER..];
        let mut hasher = Hasher::new();
        hasher.update(payload);
        if hasher.finalize() != expected {
            return Err(corrupt("published record failed its CRC"));
        }
        records.push(decode(payload)?);
    }
    Ok((records, 0))
}

fn truncate(path: &Path, len: u64) -> Result<()> {
    let file = std::fs::OpenOptions::new().write(true).open(path)?;
    file.set_len(len)?;
    file.sync_data()?;
    Ok(())
}

/// 用给定记录整体重写日志（检查点）：写临时文件、fsync、原子改名。
pub(crate) fn write_checkpoint(path: &Path, records: &[Record]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    let result = (|| -> Result<()> {
        let mut file = File::create(&tmp)?;
        file.write_all(LOG_MAGIC)?;
        for record in records {
            append(&mut file, record, false)?;
        }
        file.sync_all()?;
        std::fs::rename(&tmp, path)?;
        Ok(())
    })();
    if let Err(error) = result {
        let _ = std::fs::remove_file(&tmp);
        return Err(error);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::OpenOptions;

    fn check(partition: &str, rows: u64) -> ImageDurabilityCheck {
        ImageDurabilityCheck {
            memtable_id: Uuid::new_v4(),
            partition: partition.to_string(),
            expected_rows: rows,
        }
    }

    #[test]
    fn records_round_trip() {
        let id = Uuid::new_v4();
        let records = vec![
            Record::Statement {
                stmt: 7,
                checks: Some(vec![check("p2026", 42), check("", 3)]),
                changes: vec![SegmentChange {
                    id,
                    delete: vec![Run { start: 10, len: 4 }, Run { start: 100, len: 1 }],
                    revive: vec![Run { start: 3, len: 2 }],
                }],
            },
            Record::Statement {
                stmt: 8,
                // 水位为空的多腿语句：没有可证明的东西，重放时一律撤销。
                checks: Some(Vec::new()),
                changes: vec![SegmentChange {
                    id,
                    delete: Vec::new(),
                    revive: vec![Run { start: 10, len: 4 }],
                }],
            },
            Record::Statement {
                stmt: 9,
                checks: None,
                changes: vec![SegmentChange {
                    id,
                    delete: vec![Run { start: 5, len: 1 }],
                    revive: Vec::new(),
                }],
            },
            Record::Commit { stmt: 7 },
            Record::Snapshot {
                id,
                runs: vec![Run { start: 0, len: 9 }],
            },
        ];
        for record in &records {
            let payload = encode(record);
            assert_eq!(decode(&payload).unwrap(), *record);
        }
    }

    fn temp_log() -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(LOG_FILE);
        let mut file = File::create(&path).unwrap();
        file.write_all(LOG_MAGIC).unwrap();
        (dir, path)
    }

    #[test]
    fn appended_records_read_back_in_order() {
        let (_dir, path) = temp_log();
        {
            let mut file = OpenOptions::new().append(true).open(&path).unwrap();
            append(&mut file, &Record::Commit { stmt: 1 }, true).unwrap();
            append(
                &mut file,
                &Record::Snapshot {
                    id: Uuid::new_v4(),
                    runs: vec![],
                },
                false,
            )
            .unwrap();
        }
        let records = read_all(&path).unwrap();
        assert_eq!(records.len(), 2);
        assert!(matches!(records[0], Record::Commit { stmt: 1 }));
    }

    #[test]
    fn torn_tail_is_cut_off_and_complete_records_survive() {
        let (_dir, path) = temp_log();
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        append(&mut file, &Record::Commit { stmt: 1 }, true).unwrap();
        // 一帧只写了一半：模拟 fsync 之前进程被杀。
        file.write_all(&[40u8, 0, 0, 0, 1, 2, 3, 4, 9, 9]).unwrap();
        drop(file);
        let records = read_all(&path).unwrap();
        assert_eq!(records.len(), 1);
        // 撕坏的部分已截掉，之后的追加仍然可用。
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        append(&mut file, &Record::Commit { stmt: 2 }, true).unwrap();
        drop(file);
        let records = read_all(&path).unwrap();
        assert_eq!(records.len(), 2);
        assert!(matches!(records[1], Record::Commit { stmt: 2 }));
    }

    #[test]
    fn complete_record_with_bad_crc_fails_loudly() {
        let (_dir, path) = temp_log();
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        append(&mut file, &Record::Commit { stmt: 1 }, true).unwrap();
        drop(file);
        // 翻转已发布记录里的一个字节。
        let mut bytes = std::fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        std::fs::write(&path, bytes).unwrap();
        let error = read_all(&path).unwrap_err();
        assert!(error.to_string().contains("CRC"), "{error}");
    }

    #[test]
    fn checkpoint_replaces_everything_before_it() {
        let (_dir, path) = temp_log();
        let id = Uuid::new_v4();
        write_checkpoint(
            &path,
            &[Record::Snapshot {
                id,
                runs: vec![Run { start: 5, len: 2 }],
            }],
        )
        .unwrap();
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        append(&mut file, &Record::Commit { stmt: 9 }, true).unwrap();
        drop(file);
        let records = read_all(&path).unwrap();
        assert_eq!(
            records,
            vec![
                Record::Snapshot {
                    id,
                    runs: vec![Run { start: 5, len: 2 }]
                },
                Record::Commit { stmt: 9 },
            ]
        );
        assert!(!path.with_extension("tmp").exists());
    }

    #[test]
    fn frame_is_length_then_crc_then_payload() {
        let (_dir, path) = temp_log();
        let record = Record::Commit { stmt: 1 };
        {
            let mut file = OpenOptions::new().append(true).open(&path).unwrap();
            append(&mut file, &record, true).unwrap();
        }
        let payload = encode(&record);
        let bytes = std::fs::read(&path).unwrap();
        let start = LOG_MAGIC.len();
        assert_eq!(bytes.len(), start + FRAME_HEADER + payload.len());
        assert_eq!(
            &bytes[start..start + 4],
            &(payload.len() as u32).to_le_bytes()
        );
        let mut hasher = Hasher::new();
        hasher.update(&payload);
        assert_eq!(
            &bytes[start + 4..start + FRAME_HEADER],
            &hasher.finalize().to_le_bytes()
        );
        assert_eq!(&bytes[start + FRAME_HEADER..], &payload[..]);
    }
}
