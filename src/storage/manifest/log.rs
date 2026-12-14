//! 表清单提交日志的编解码与文件读写。
//!
//! 帧格式与删除向量日志一致：`载荷长度 u32 | 载荷 CRC32 u32 | 载荷`，文件以
//! `LOG_MAGIC` 开头。记录整帧写出后才 fsync，所以崩溃只可能撕坏文件末尾那一
//! 帧：长度越过文件尾的按撕裂处理并截掉；长度完整但 CRC 不符的是已发布记录
//! 损坏，直接报错。检查点用「临时文件 + fsync + 原子改名」整体重写。

use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crc32fast::Hasher;
use uuid::Uuid;

use crate::common::error::{Result, TaibaiError};

use super::types::{ManifestRecord, SegmentAddition, SegmentDeletion, SegmentEntry};

pub(crate) const LOG_MAGIC: &[u8; 8] = b"TBMANI01";

/// 清单日志放在表目录下的这个子目录里。
pub(crate) const DIR_NAME: &str = "manifest";
pub(crate) const LOG_FILE: &str = "commit.log";
/// 持久标记：存在即表示这份日志从此刻起的提交都已 fsync。重启时可以只重放
/// 日志决定可见段集合，不再先扫目录。
pub(crate) const DURABLE_FILE: &str = "durable";

const FRAME_HEADER: usize = 8;

const TAG_COMMIT: u8 = 1;
const TAG_SNAPSHOT: u8 = 2;

/// 单条记录的上限，用来在长度字段损坏时立刻报错而不是预分配。
const MAX_RECORD_BYTES: usize = 256 * 1024 * 1024;

/// 表清单日志的路径：`<table_dir>/manifest/commit.log`。
pub fn log_path(table_dir: &Path) -> PathBuf {
    table_dir.join(DIR_NAME).join(LOG_FILE)
}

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

    fn entry(&mut self, entry: &SegmentEntry) {
        self.uuid(&entry.id);
        self.text(&entry.path.to_string_lossy());
        self.text(&entry.partition);
        self.u64(entry.rows);
        self.u64(entry.deleted);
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

    fn count(&mut self) -> Result<usize> {
        Ok(self.u32()? as usize)
    }

    fn entry(&mut self) -> Result<SegmentEntry> {
        Ok(SegmentEntry {
            id: self.uuid()?,
            path: PathBuf::from(self.text()?),
            partition: self.text()?,
            rows: self.u64()?,
            deleted: self.u64()?,
        })
    }
}

fn corrupt(reason: &str) -> TaibaiError {
    TaibaiError::Storage(format!("manifest log corrupt: {reason}"))
}

pub(crate) fn encode(record: &ManifestRecord) -> Vec<u8> {
    let mut encoder = Encoder { buf: Vec::new() };
    match record {
        ManifestRecord::Commit {
            version,
            added,
            retired,
            deleted,
        } => {
            encoder.u8(TAG_COMMIT);
            encoder.u64(*version);
            encoder.u32(added.len() as u32);
            for addition in added {
                encoder.entry(&addition.entry);
            }
            encoder.u32(retired.len() as u32);
            for id in retired {
                encoder.uuid(id);
            }
            encoder.u32(deleted.len() as u32);
            for change in deleted {
                encoder.uuid(&change.id);
                encoder.u64(change.deleted);
            }
        }
        ManifestRecord::Snapshot { version, segments } => {
            encoder.u8(TAG_SNAPSHOT);
            encoder.u64(*version);
            encoder.u32(segments.len() as u32);
            for entry in segments {
                encoder.entry(entry);
            }
        }
    }
    encoder.buf
}

/// 把记录编码进现有缓冲区（复制事件的载荷）。
pub(crate) fn encode_into(buf: &mut Vec<u8>, record: &ManifestRecord) {
    buf.extend_from_slice(&encode(record));
}

/// 从字节流读一条记录，要求正好消耗到末尾（复制事件的载荷）。
pub(crate) fn decode_from(payload: &[u8]) -> Result<ManifestRecord> {
    decode(payload)
}

/// 记录编码后的字节数（复制环形缓冲的内存核算）。
pub(crate) fn encoded_len(record: &ManifestRecord) -> u64 {
    encode(record).len() as u64
}

fn decode(payload: &[u8]) -> Result<ManifestRecord> {
    let mut decoder = Decoder {
        buf: payload,
        pos: 0,
    };
    let record = match decoder.u8()? {
        TAG_COMMIT => {
            let version = decoder.u64()?;
            let added_len = decoder.count()?;
            let mut added = Vec::with_capacity(added_len.min(1 << 20));
            for _ in 0..added_len {
                added.push(SegmentAddition {
                    entry: decoder.entry()?,
                });
            }
            let retired_len = decoder.count()?;
            let mut retired = Vec::with_capacity(retired_len.min(1 << 20));
            for _ in 0..retired_len {
                retired.push(decoder.uuid()?);
            }
            let deleted_len = decoder.count()?;
            let mut deleted = Vec::with_capacity(deleted_len.min(1 << 20));
            for _ in 0..deleted_len {
                deleted.push(SegmentDeletion {
                    id: decoder.uuid()?,
                    deleted: decoder.u64()?,
                });
            }
            ManifestRecord::Commit {
                version,
                added,
                retired,
                deleted,
            }
        }
        TAG_SNAPSHOT => {
            let version = decoder.u64()?;
            let len = decoder.count()?;
            let mut segments = Vec::with_capacity(len.min(1 << 20));
            for _ in 0..len {
                segments.push(decoder.entry()?);
            }
            ManifestRecord::Snapshot { version, segments }
        }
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
pub(crate) fn append(file: &mut File, record: &ManifestRecord, durable: bool) -> Result<u64> {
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

/// 打开（必要时创建）日志并追加一条记录，`durable` 为真时 fsync 后返回。
pub fn append_record(table_dir: &Path, record: &ManifestRecord, durable: bool) -> Result<u64> {
    if durable {
        mark_durable(table_dir)?;
    }
    let path = log_path(table_dir);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = open_for_append(&path)?;
    append(&mut file, record, durable)
}

/// 持久标记的路径。
pub fn durable_marker_path(table_dir: &Path) -> PathBuf {
    table_dir.join(DIR_NAME).join(DURABLE_FILE)
}

/// 标记这份日志进入持久模式。标记本身先 fsync 再写日志：崩溃丢掉的那条提交
/// 也还没有发布给读者，重放时信任更早的记录仍然正确。
pub(crate) fn mark_durable(table_dir: &Path) -> Result<()> {
    let path = durable_marker_path(table_dir);
    if path.exists() {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = File::create(&path)?;
    file.write_all(b"durable\n")?;
    file.sync_all()?;
    Ok(())
}

/// 这份日志是否已整体进入持久模式。
pub fn durable_marker_exists(table_dir: &Path) -> bool {
    durable_marker_path(table_dir).exists()
}

fn open_for_append(path: &Path) -> Result<File> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .append(true)
        .create(true)
        .open(path)?;
    if file.metadata()?.len() == 0 {
        write_magic(&file)?;
    }
    Ok(file)
}

fn write_magic(file: &File) -> Result<()> {
    let mut handle = file;
    handle.write_all(LOG_MAGIC)?;
    handle.sync_data()?;
    Ok(())
}

/// 顺序读出全部记录；文件末尾被撕坏的那一帧会被截掉。
pub fn read_all(table_dir: &Path) -> Result<Vec<ManifestRecord>> {
    Ok(read(log_path(table_dir).as_path(), true)?.0)
}

/// 顺序读出全部记录。`repair` 为真时把末尾被撕坏的那一帧截掉（启动重放）；
/// 为假时只读不写（离线检查）。文件不存在时视为空清单。返回 (记录, 残缺尾巴
/// 的字节数)。
pub(crate) fn read(path: &Path, repair: bool) -> Result<(Vec<ManifestRecord>, u64)> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok((Vec::new(), 0));
        }
        Err(error) => return Err(error.into()),
    };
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
pub fn write_checkpoint(table_dir: &Path, records: &[ManifestRecord]) -> Result<()> {
    let path = log_path(table_dir);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("tmp");
    let result = (|| -> Result<()> {
        let mut file = File::create(&tmp)?;
        file.write_all(LOG_MAGIC)?;
        for record in records {
            append(&mut file, record, false)?;
        }
        file.sync_all()?;
        std::fs::rename(&tmp, &path)?;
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

    fn entry(id: Uuid, name: &str, rows: u64, deleted: u64) -> SegmentEntry {
        SegmentEntry {
            id,
            path: PathBuf::from(name),
            partition: "p2026".to_string(),
            rows,
            deleted,
        }
    }

    #[test]
    fn records_round_trip() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let records = vec![
            ManifestRecord::Commit {
                version: 3,
                added: vec![
                    SegmentAddition {
                        entry: entry(a, "seg_00001.dat", 100, 0),
                    },
                    SegmentAddition {
                        entry: entry(b, "p2026_0002.dat", 40, 5),
                    },
                ],
                retired: vec![b],
                deleted: vec![SegmentDeletion { id: a, deleted: 7 }],
            },
            ManifestRecord::Snapshot {
                version: 9,
                segments: vec![entry(a, "seg_00009.dat", 13, 2)],
            },
        ];
        for record in &records {
            let payload = encode(record);
            assert_eq!(decode(&payload).unwrap(), *record);
        }
    }

    fn temp_dir() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    #[test]
    fn appended_records_read_back_in_order() {
        let dir = temp_dir();
        let a = Uuid::new_v4();
        append_record(
            dir.path(),
            &ManifestRecord::Commit {
                version: 1,
                added: vec![SegmentAddition {
                    entry: entry(a, "seg_00001.dat", 5, 0),
                }],
                retired: vec![],
                deleted: vec![],
            },
            true,
        )
        .unwrap();
        append_record(
            dir.path(),
            &ManifestRecord::Snapshot {
                version: 2,
                segments: vec![entry(a, "seg_00001.dat", 5, 1)],
            },
            true,
        )
        .unwrap();
        let records = read_all(dir.path()).unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].version(), 2);
    }

    #[test]
    fn missing_log_reads_as_empty_manifest() {
        let dir = temp_dir();
        assert!(read_all(dir.path()).unwrap().is_empty());
    }

    #[test]
    fn torn_tail_is_cut_off_and_complete_records_survive() {
        let dir = temp_dir();
        let a = Uuid::new_v4();
        append_record(
            dir.path(),
            &ManifestRecord::Commit {
                version: 1,
                added: vec![SegmentAddition {
                    entry: entry(a, "seg_00001.dat", 5, 0),
                }],
                retired: vec![],
                deleted: vec![],
            },
            true,
        )
        .unwrap();
        let path = log_path(dir.path());
        {
            let mut file = std::fs::OpenOptions::new().append(true).open(&path).unwrap();
            // 一帧只写了一半：模拟 fsync 之前进程被杀。
            file.write_all(&[40u8, 0, 0, 0, 1, 2, 3, 4, 9, 9]).unwrap();
        }
        let records = read_all(dir.path()).unwrap();
        assert_eq!(records.len(), 1);
        // 撕坏的部分已截掉，之后的追加仍然可用。
        append_record(
            dir.path(),
            &ManifestRecord::Commit {
                version: 2,
                added: vec![],
                retired: vec![a],
                deleted: vec![],
            },
            true,
        )
        .unwrap();
        assert_eq!(read_all(dir.path()).unwrap().len(), 2);
    }

    #[test]
    fn published_record_with_bad_crc_fails_loudly() {
        let dir = temp_dir();
        append_record(
            dir.path(),
            &ManifestRecord::Commit {
                version: 1,
                added: vec![],
                retired: vec![],
                deleted: vec![],
            },
            true,
        )
        .unwrap();
        let path = log_path(dir.path());
        let mut bytes = std::fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        std::fs::write(&path, bytes).unwrap();
        let error = read_all(dir.path()).unwrap_err();
        assert!(error.to_string().contains("CRC"), "{error}");
    }

    #[test]
    fn checkpoint_supersedes_earlier_records() {
        let dir = temp_dir();
        let a = Uuid::new_v4();
        append_record(
            dir.path(),
            &ManifestRecord::Commit {
                version: 1,
                added: vec![SegmentAddition {
                    entry: entry(a, "seg_00001.dat", 5, 0),
                }],
                retired: vec![],
                deleted: vec![],
            },
            true,
        )
        .unwrap();
        write_checkpoint(
            dir.path(),
            &[ManifestRecord::Snapshot {
                version: 2,
                segments: vec![entry(a, "seg_00001.dat", 5, 2)],
            }],
        )
        .unwrap();
        append_record(
            dir.path(),
            &ManifestRecord::Commit {
                version: 3,
                added: vec![],
                retired: vec![a],
                deleted: vec![],
            },
            true,
        )
        .unwrap();
        let records = read_all(dir.path()).unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].version(), 2);
        assert!(!log_path(dir.path()).with_extension("tmp").exists());

        let manifest = super::super::types::TableManifest::replay(&records);
        assert_eq!(manifest.version(), 3);
        assert!(manifest.is_empty());
    }

    #[test]
    fn durable_appends_leave_a_marker_and_shadow_appends_do_not() {
        let dir = temp_dir();
        let id = Uuid::new_v4();
        let commit = |version| ManifestRecord::Commit {
            version,
            added: vec![SegmentAddition {
                entry: entry(id, "seg_00001.dat", 5, 0),
            }],
            retired: vec![],
            deleted: vec![],
        };
        assert!(!durable_marker_exists(dir.path()));
        append_record(dir.path(), &commit(1), false).unwrap();
        assert!(!durable_marker_exists(dir.path()), "shadow commits stay non-durable");
        append_record(dir.path(), &commit(2), true).unwrap();
        assert!(durable_marker_exists(dir.path()));
        // 重放只认日志内容，标记只是「可以信任」的额外证据。
        assert_eq!(read_all(dir.path()).unwrap().len(), 2);
    }
}
