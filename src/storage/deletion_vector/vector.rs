//! 一段内「已逻辑删除的行号」集合。
//!
//! 删除稀疏时是有序行号数组；行号超过 1024 条或密度超过 1/32 后转成稠密位图，
//! 之后每个查询都是一次位运算。两种表示都按段内绝对行号寻址，段追加行组不会
//! 移动已有行的行号，所以向量在段的整个生命周期内都有效。
//!
//! 修改与合成一律按「连续行号区间」和 64 位整字进行：整表 DELETE、整段撤销、
//! 与 footer 合成，开销都与「行数 / 64」成正比，不会把区间展开成一行一行——
//! 一个两亿行的段整段删除只是一个区间。

/// 稀疏表示的行号条数上限。
const SPARSE_MAX: usize = 1024;

use std::sync::atomic::{AtomicU64, Ordering};

/// 稀疏表示的密度上限（分母）：行号条数超过「最大行号 / 32」即转稠密。
const SPARSE_DENSITY: u64 = 32;

#[derive(Debug, Default)]
pub struct DeletionVector {
    /// 有序去重的行号；转稠密后清空。
    sparse: Vec<u64>,
    /// 稠密位图，按小端 `u64` 字存放。
    dense: Option<Box<[u64]>>,
    /// 稠密位图覆盖的行数上限（`dense` 的字数 × 64）。
    dense_rows: u64,
    len: u64,
    /// [`Self::encoded_bytes`] 的缓存，0 表示还没算过。向量发布之后不再修改，
    /// 所以算一次就一直有效。
    encoded: AtomicU64,
}

/// 连续行号区间：`[start, start + len)`。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Run {
    pub start: u64,
    pub len: u64,
}

/// 把有序行号折叠成连续区间。
pub(crate) fn runs_of(sorted_rows: impl IntoIterator<Item = u64>) -> Vec<Run> {
    let mut runs: Vec<Run> = Vec::new();
    for row in sorted_rows {
        match runs.last_mut() {
            Some(last) if last.start + last.len == row => last.len += 1,
            _ => runs.push(Run { start: row, len: 1 }),
        }
    }
    runs
}

/// 按位读取字节位图里的一行；越界视为未置位。
fn bit_at(bitmap: &[u8], row: u64) -> bool {
    bitmap
        .get((row / 8) as usize)
        .is_some_and(|byte| byte & (1u8 << (row % 8)) != 0)
}

/// 往字节位图里置一位；越界返回 `false`。
fn set_bit(bitmap: &mut [u8], row: u64) -> bool {
    match bitmap.get_mut((row / 8) as usize) {
        Some(byte) => {
            *byte |= 1u8 << (row % 8);
            true
        }
        None => false,
    }
}

/// 字节位图的第 `index` 个 64 位字，不够 8 字节的部分补零。
fn word_at(bitmap: &[u8], index: usize) -> u64 {
    let start = index * 8;
    let mut word = [0u8; 8];
    if start < bitmap.len() {
        let end = (start + 8).min(bitmap.len());
        word[..end - start].copy_from_slice(&bitmap[start..end]);
    }
    u64::from_le_bytes(word)
}

/// 一个字里第 `[lo, hi)` 位的掩码。
fn word_mask(lo: u32, hi: u32) -> u64 {
    if hi - lo == 64 {
        !0u64
    } else {
        ((1u64 << (hi - lo)) - 1) << lo
    }
}

/// 第 `row` 行所在字的序号。
fn word_index(row: u64) -> usize {
    (row / 64) as usize
}

impl Clone for DeletionVector {
    fn clone(&self) -> Self {
        Self {
            sparse: self.sparse.clone(),
            dense: self.dense.clone(),
            dense_rows: self.dense_rows,
            len: self.len,
            encoded: AtomicU64::new(self.encoded.load(Ordering::Relaxed)),
        }
    }
}

/// 两个向量相等当且仅当它们记着同一批行，与用哪种表示无关。
impl PartialEq for DeletionVector {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && self.rows() == other.rows()
    }
}

impl Eq for DeletionVector {}

impl DeletionVector {
    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// 从一组行号构造（无需有序，重复自动合并）。
    pub fn from_rows(rows: impl IntoIterator<Item = u64>) -> Self {
        let mut sorted: Vec<u64> = rows.into_iter().collect();
        sorted.sort_unstable();
        sorted.dedup();
        Self::from_runs(&runs_of(sorted))
    }

    /// 从连续区间构造。
    pub(crate) fn from_runs(runs: &[Run]) -> Self {
        let mut vector = Self::default();
        for run in runs {
            vector.insert_range(run.start, run.start + run.len);
        }
        vector
    }

    pub fn contains(&self, row: u64) -> bool {
        match &self.dense {
            Some(words) => {
                row < self.dense_rows && words[word_index(row)] & (1u64 << (row % 64)) != 0
            }
            None => self.sparse.binary_search(&row).is_ok(),
        }
    }

    /// 标记一行已删除；该行原本就在集合里时返回 `false`。
    pub fn insert(&mut self, row: u64) -> bool {
        let before = self.len;
        self.insert_range(row, row + 1);
        self.len != before
    }

    /// 撤销一行的删除（语句回滚）；该行不在集合里时返回 `false`。
    pub fn remove(&mut self, row: u64) -> bool {
        let before = self.len;
        self.remove_range(row, row + 1);
        self.len != before
    }

    /// 一次性应用一条语句的净变化：`delete` 全部标记、`revive` 全部撤销。
    pub(crate) fn apply(&mut self, delete: &[Run], revive: &[Run]) {
        for run in delete {
            self.insert_range(run.start, run.start + run.len);
        }
        for run in revive {
            self.remove_range(run.start, run.start + run.len);
        }
    }

    /// 标记区间 `[start, end)` 为已删除。
    fn insert_range(&mut self, start: u64, end: u64) {
        if start >= end {
            return;
        }
        self.encoded.store(0, Ordering::Relaxed);
        if self.dense.is_some() && !self.should_stay_dense(end) {
            // 位图只为几个行拉到很远的地方不值当：退回稀疏数组。
            self.sparse = self.dense_rows_sorted();
            self.dense = None;
            self.dense_rows = 0;
        }
        if let Some(words) = &mut self.dense {
            self.len += set_range(words, &mut self.dense_rows, start, end);
            return;
        }
        let (low, high) = self.sparse_span(start, end);
        let added = (end - start) - (high - low) as u64;
        let count = self.sparse.len() as u64 + added;
        let last = self.sparse.last().map_or(0, |&row| row).max(end - 1);
        if count > SPARSE_MAX as u64 || count * SPARSE_DENSITY > last {
            self.promote(end);
            let words = self.dense.as_mut().expect("just promoted");
            self.len += set_range(words, &mut self.dense_rows, start, end);
            return;
        }
        let mut merged = Vec::with_capacity(self.sparse.len() + added as usize);
        merged.extend_from_slice(&self.sparse[..low]);
        let mut row = start;
        for &existing in &self.sparse[low..high] {
            while row < existing {
                merged.push(row);
                row += 1;
            }
            merged.push(existing);
            row += 1;
        }
        merged.extend(row..end);
        merged.extend_from_slice(&self.sparse[high..]);
        self.sparse = merged;
        self.len += added;
    }

    /// 撤销区间 `[start, end)` 的删除。
    fn remove_range(&mut self, start: u64, end: u64) {
        if start >= end {
            return;
        }
        self.encoded.store(0, Ordering::Relaxed);
        if let Some(words) = &mut self.dense {
            self.len -= clear_range(words, start, end);
            return;
        }
        let (low, high) = self.sparse_span(start, end);
        self.len -= (high - low) as u64;
        self.sparse.drain(low..high);
    }

    /// 稀疏数组里落在 `[start, end)` 内的那一段的下标范围。
    fn sparse_span(&self, start: u64, end: u64) -> (usize, usize) {
        (
            self.sparse.partition_point(|row| *row < start),
            self.sparse.partition_point(|row| *row < end),
        )
    }

    /// 再往位图里写到 `end` 这一行，稠密表示是不是还划算：删除的行多到稀疏数组放不下
    /// 才值得为它把位图拉长。
    fn should_stay_dense(&self, end: u64) -> bool {
        end <= self.dense_rows || self.len > SPARSE_MAX as u64
    }

    /// 稀疏转稠密，位图至少覆盖到 `cover_end`。
    fn promote(&mut self, cover_end: u64) {
        let last = self.sparse.last().map_or(0, |&row| row + 1);
        let dense_rows = cover_end.max(last).div_ceil(64) * 64;
        let mut words = vec![0u64; (dense_rows / 64) as usize];
        for &row in &self.sparse {
            words[word_index(row)] |= 1u64 << (row % 64);
        }
        self.dense = Some(words.into_boxed_slice());
        self.dense_rows = dense_rows;
        self.sparse = Vec::new();
    }

    /// 稠密位图里的行号，升序。
    fn dense_rows_sorted(&self) -> Vec<u64> {
        self.dense
            .as_ref()
            .map(|words| rows_from_words(words.iter().copied()))
            .unwrap_or_default()
    }

    /// 升序行号。
    pub fn rows(&self) -> Vec<u64> {
        match &self.dense {
            Some(words) => rows_from_words(words.iter().copied()),
            None => self.sparse.clone(),
        }
    }

    /// 升序连续区间。
    pub(crate) fn runs(&self) -> Vec<Run> {
        match &self.dense {
            Some(words) => {
                runs_from_words(words.iter().enumerate().map(|(index, &word)| (index, word)))
            }
            None => runs_of(self.sparse.iter().copied()),
        }
    }

    /// `bitmap` 里标了、而这个向量里还没有的行（只看 `row_count` 范围内），折叠成区间。
    pub(crate) fn absent_runs(&self, bitmap: &[u8], row_count: u64) -> Vec<Run> {
        match &self.dense {
            Some(mine) => runs_from_words((0..word_count(row_count)).map(|index| {
                (
                    index,
                    word_at(bitmap, index)
                        & within_mask(row_count, index)
                        & !mine.get(index).copied().unwrap_or(0),
                )
            })),
            None => {
                let kept = bitmap.len().min(row_count.div_ceil(8) as usize);
                let mut cleared = bitmap[..kept].to_vec();
                for &row in &self.sparse {
                    if let Some(byte) = cleared.get_mut((row / 8) as usize) {
                        *byte &= !(1u8 << (row % 8));
                    }
                }
                runs_from_words((0..word_count(row_count)).map(|index| {
                    (
                        index,
                        word_at(&cleared, index) & within_mask(row_count, index),
                    )
                }))
            }
        }
    }

    /// 向量里有、`target` 里却是活的的行（只看 `row_count` 范围内），折叠成区间：
    /// 把目标发出去之后要复活的行。`target` 没有覆盖到的行算活着：段里一个删除都没有
    /// 时 reader 报的就是空位图，回滚时把这样一份位图发出去，含义是撤销全部删除。
    pub(crate) fn revivable_runs(&self, target: &[u8], row_count: u64) -> Vec<Run> {
        match &self.dense {
            Some(words) => {
                let limit = word_count(row_count).min(words.len());
                runs_from_words((0..limit).map(|index| {
                    (
                        index,
                        words[index] & within_mask(row_count, index) & !word_at(target, index),
                    )
                }))
            }
            None => runs_of(
                self.sparse
                    .iter()
                    .copied()
                    .filter(|&row| row < row_count && !bit_at(target, row)),
            ),
        }
    }

    /// 与 footer 合成该段完整的可见性位图。footer 里的位是物理检查点，向量只补充
    /// footer 之后新增的删除；返回 `(合成位图, 向量新贡献的行数)`，向量对这 `row_count`
    /// 行没有任何新贡献时返回 `None`。
    pub fn compose(&self, footer: &[u8], row_count: u64) -> Option<(Vec<u8>, u64)> {
        let needed = row_count.div_ceil(8) as usize;
        if self.len == 0 || needed == 0 {
            return None;
        }
        let mut composed = vec![0u8; needed];
        let copied = footer.len().min(needed);
        composed[..copied].copy_from_slice(&footer[..copied]);
        let added = self.or_into(&mut composed, row_count);
        (added != 0).then_some((composed, added))
    }

    /// 与 [`Self::compose`] 同样的合成，但不管向量有没有新贡献都返回完整位图——
    /// 发布回执里这个段的绝对状态。`footer_deleted` 是 footer 自己记的删除行数。
    pub(crate) fn compose_full(
        &self,
        footer: &[u8],
        footer_deleted: u64,
        row_count: u64,
    ) -> (Vec<u8>, u64) {
        let needed = row_count.div_ceil(8) as usize;
        let mut composed = vec![0u8; needed];
        let copied = footer.len().min(needed);
        composed[..copied].copy_from_slice(&footer[..copied]);
        let added = self.or_into(&mut composed, row_count);
        (composed, footer_deleted + added)
    }

    /// 向量里 footer 还没有的行数，只数 `row_count` 范围内的。段元数据和活动段的
    /// 存活行数用它把删除向量叠进删除行数，不用真的合成位图。
    pub(crate) fn count_beyond(&self, footer: &[u8], row_count: u64) -> u64 {
        match &self.dense {
            Some(words) => (0..word_count(row_count).min(words.len()))
                .map(|index| {
                    let within = within_mask(row_count, index);
                    (words[index] & within & !word_at(footer, index)).count_ones() as u64
                })
                .sum(),
            None => self
                .sparse
                .iter()
                .take_while(|&&row| row < row_count)
                .filter(|&&row| !bit_at(footer, row))
                .count() as u64,
        }
    }

    /// 把 `row_count` 范围内的行标进 `bitmap`，返回其中原本没标、这次新标的行数。
    fn or_into(&self, bitmap: &mut [u8], row_count: u64) -> u64 {
        match &self.dense {
            Some(words) => {
                let mut added = 0u64;
                let limit = word_count(row_count).min(words.len());
                for index in 0..limit {
                    let word = words[index] & within_mask(row_count, index);
                    if word == 0 {
                        continue;
                    }
                    let start = index * 8;
                    let end = (start + 8).min(bitmap.len());
                    let mut current = [0u8; 8];
                    current[..end - start].copy_from_slice(&bitmap[start..end]);
                    let before = u64::from_le_bytes(current);
                    let merged = before | word;
                    bitmap[start..end].copy_from_slice(&merged.to_le_bytes()[..end - start]);
                    added += (merged.count_ones() - before.count_ones()) as u64;
                }
                added
            }
            None => {
                let mut added = 0u64;
                for &row in self.sparse.iter().take_while(|&&row| row < row_count) {
                    if !bit_at(bitmap, row) {
                        set_bit(bitmap, row);
                        added += 1;
                    }
                }
                added
            }
        }
    }

    /// 序列化成日志记录后的大致字节数（检查点触发的依据）。
    pub(crate) fn encoded_bytes(&self) -> u64 {
        let cached = self.encoded.load(Ordering::Relaxed);
        if cached != 0 {
            return cached;
        }
        // 每个区间 16 字节，每段记录另有段 ID 与计数。
        let entries = match &self.dense {
            Some(_) => self.runs().len(),
            None => self.sparse.len(),
        };
        let bytes = entries as u64 * 16 + 48;
        self.encoded.store(bytes, Ordering::Relaxed);
        bytes
    }
}

/// 覆盖 `row_count` 行需要多少个 64 位字。
fn word_count(row_count: u64) -> usize {
    (row_count / 64) as usize + usize::from(row_count % 64 != 0)
}

/// 第 `index` 个字里落在 `row_count` 范围内的位。
fn within_mask(row_count: u64, index: usize) -> u64 {
    let base = index as u64 * 64;
    if row_count - base >= 64 {
        !0u64
    } else {
        (1u64 << (row_count - base)) - 1
    }
}

/// 在稠密位图里置起 `[start, end)`，位图不够长就拉长（翻倍增长）；返回新置上的位数。
fn set_range(words: &mut Box<[u64]>, dense_rows: &mut u64, start: u64, end: u64) -> u64 {
    let needed = word_index(end - 1) + 1;
    if needed > words.len() {
        let grown = needed.max(words.len().saturating_mul(2)).max(16);
        let mut resized = vec![0u64; grown];
        resized[..words.len()].copy_from_slice(words);
        *words = resized.into_boxed_slice();
        *dense_rows = grown as u64 * 64;
    }
    let mut added = 0u64;
    for index in word_index(start)..needed {
        let base = index as u64 * 64;
        let mask = word_mask(
            start.saturating_sub(base) as u32,
            (end - base).min(64) as u32,
        );
        let word = &mut words[index];
        added += (mask & !*word).count_ones() as u64;
        *word |= mask;
    }
    added
}

/// 清掉稠密位图里 `[start, end)` 的位；返回清掉的位数。
fn clear_range(words: &mut [u64], start: u64, end: u64) -> u64 {
    if words.is_empty() {
        return 0;
    }
    let last = word_index(end - 1).min(words.len() - 1);
    let mut cleared = 0u64;
    for index in word_index(start)..=last {
        let base = index as u64 * 64;
        let mask = word_mask(
            start.saturating_sub(base) as u32,
            (end - base).min(64) as u32,
        );
        let word = &mut words[index];
        cleared += (mask & *word).count_ones() as u64;
        *word &= !mask;
    }
    cleared
}

/// 把一串 64 位字（连同各自的序号）里置位的行折叠成连续区间。整字全置的走捷径，
/// 所以一个整段删除的位图只花「字数」那么点时间。
fn runs_from_words(words: impl Iterator<Item = (usize, u64)>) -> Vec<Run> {
    let mut runs: Vec<Run> = Vec::new();
    for (index, word) in words {
        if word == 0 {
            continue;
        }
        let base = index as u64 * 64;
        if word == u64::MAX {
            match runs.last_mut() {
                Some(last) if last.start + last.len == base => last.len += 64,
                _ => runs.push(Run {
                    start: base,
                    len: 64,
                }),
            }
            continue;
        }
        let mut remaining = word;
        while remaining != 0 {
            let row = base + remaining.trailing_zeros() as u64;
            remaining &= remaining - 1;
            match runs.last_mut() {
                Some(last) if last.start + last.len == row => last.len += 1,
                _ => runs.push(Run { start: row, len: 1 }),
            }
        }
    }
    runs
}

/// 一串 64 位字里置位的行，升序。
fn rows_from_words(words: impl Iterator<Item = u64>) -> Vec<u64> {
    let mut rows = Vec::new();
    for (index, word) in words.enumerate() {
        let base = index as u64 * 64;
        let mut remaining = word;
        while remaining != 0 {
            rows.push(base + remaining.trailing_zeros() as u64);
            remaining &= remaining - 1;
        }
    }
    rows
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_keeps_rows_sorted_and_deduplicated() {
        let mut vector = DeletionVector::default();
        assert!(vector.insert(9));
        assert!(vector.insert(3));
        assert!(vector.insert(7));
        assert!(!vector.insert(3));
        assert_eq!(vector.rows(), vec![3, 7, 9]);
        assert_eq!(
            vector.runs(),
            vec![
                Run { start: 3, len: 1 },
                Run { start: 7, len: 1 },
                Run { start: 9, len: 1 }
            ]
        );
        assert_eq!(vector.len(), 3);
    }

    #[test]
    fn removes_only_rows_that_are_present() {
        let mut vector = DeletionVector::from_rows([5, 6, 7, 100]);
        assert!(vector.remove(6));
        assert!(!vector.remove(6));
        assert!(!vector.remove(8));
        assert_eq!(vector.rows(), vec![5, 7, 100]);
        assert_eq!(vector.len(), 3);
    }

    #[test]
    fn folds_into_dense_once_dense_enough_and_matches_sparse_semantics() {
        // 4000 行里删 200 行：密度 1/20 超过门槛，转稠密。
        let rows: Vec<u64> = (0..4000).step_by(20).map(|row| row as u64).collect();
        let dense = DeletionVector::from_rows(rows.clone());
        assert!(dense.dense.is_some());
        let mut reference = DeletionVector::default();
        for &row in &rows {
            reference.insert(row);
        }
        assert!(reference.dense.is_some());
        assert_eq!(dense.rows(), rows);
        assert_eq!(dense.runs(), reference.runs());
        for row in 0..4000u64 {
            assert_eq!(dense.contains(row), row % 20 == 0);
        }
    }

    #[test]
    fn dense_grows_past_its_initial_capacity() {
        let rows: Vec<u64> = (0..600u64).map(|row| row * 4).collect();
        let mut vector = DeletionVector::from_rows(rows);
        assert!(vector.insert(100_000));
        assert!(vector.contains(100_000));
        assert!(!vector.contains(100_001));
        assert_eq!(vector.len(), 601);
    }

    #[test]
    fn a_few_rows_far_apart_do_not_pay_for_a_long_bitmap() {
        let mut vector = DeletionVector::from_rows([0, 1, 2]);
        assert!(vector.dense.is_some(), "adjacent low rows start out dense");
        // 离得很远的一行会把位图拉到几十万个字；行数这么少，退回稀疏数组。
        vector.insert(50_000_000);
        assert!(vector.dense.is_none(), "sparse again");
        assert_eq!(vector.len(), 4);
        assert_eq!(vector.rows(), vec![0, 1, 2, 50_000_000]);
        assert_eq!(
            vector.runs(),
            vec![
                Run { start: 0, len: 3 },
                Run {
                    start: 50_000_000,
                    len: 1
                }
            ]
        );
        // 再删满一个区间，又值得用位图。
        vector.apply(
            &[Run {
                start: 10,
                len: 2000,
            }],
            &[],
        );
        assert!(vector.dense.is_some());
        assert_eq!(vector.len(), 2004);
    }

    #[test]
    fn a_whole_segment_delete_is_one_range_operation() {
        // 两千万行的段整段删除：时间与「行数 / 64」成正比，内存只有位图本身。
        let rows = 20_000_000u64;
        let vector = DeletionVector::from_runs(&[Run {
            start: 0,
            len: rows,
        }]);
        assert_eq!(vector.len(), rows);
        assert_eq!(
            vector.runs(),
            vec![Run {
                start: 0,
                len: rows
            }]
        );
        let (composed, added) = vector.compose(&[], rows).unwrap();
        assert_eq!(added, rows);
        assert_eq!(composed.len(), (rows / 8) as usize);
        assert_eq!(vector.count_beyond(&[], rows), rows);
        // 目标把后半段放回来：要复活的是一个区间，不是一千万行。
        let alive: Vec<u8> = composed[..(rows / 16) as usize].to_vec();
        assert_eq!(
            vector.revivable_runs(&alive, rows),
            vec![Run {
                start: rows / 2,
                len: rows / 2
            }]
        );
        // 半段撤销之后仍是整字的位运算。
        let mut revived = vector.clone();
        revived.apply(
            &[],
            &[Run {
                start: rows / 2,
                len: rows / 2,
            }],
        );
        assert_eq!(revived.len(), rows / 2);
        assert_eq!(
            revived.absent_runs(&composed, rows),
            vec![Run {
                start: rows / 2,
                len: rows / 2
            }]
        );
    }

    #[test]
    fn apply_takes_the_net_effect_of_a_statement() {
        let mut vector = DeletionVector::from_rows([1, 2, 3, 10]);
        vector.apply(&[Run { start: 20, len: 3 }], &[Run { start: 2, len: 2 }]);
        assert_eq!(vector.rows(), vec![1, 10, 20, 21, 22]);
        // 只撤销集合里有的那部分。
        vector.apply(&[], &[Run { start: 19, len: 5 }]);
        assert_eq!(vector.rows(), vec![1, 10]);
    }

    #[test]
    fn runs_round_trip_through_rows() {
        let runs = vec![Run { start: 3, len: 5 }, Run { start: 100, len: 1 }];
        assert_eq!(
            DeletionVector::from_runs(&runs).rows(),
            vec![3, 4, 5, 6, 7, 100]
        );
        assert_eq!(runs_of([3, 4, 5, 6, 7, 100]), runs);
    }

    #[test]
    fn rows_a_target_does_not_cover_count_as_alive() {
        // 一百万行的段；目标位图只覆盖到第 4000 行：之外的行按活着算，照样复活。
        let rows = 1_000_000u64;
        let mut sparse = DeletionVector::from_rows([100, 2000, 7000]);
        assert!(sparse.dense.is_none());
        assert_eq!(
            sparse.revivable_runs(&footer(&[100], 4000), rows),
            vec![
                Run {
                    start: 2000,
                    len: 1
                },
                Run {
                    start: 7000,
                    len: 1
                }
            ]
        );
        // 段里没有任何删除时 reader 报的是空位图：把它发出去等于撤销全部删除。
        assert_eq!(
            sparse.revivable_runs(&[], rows),
            vec![
                Run { start: 100, len: 1 },
                Run {
                    start: 2000,
                    len: 1
                },
                Run {
                    start: 7000,
                    len: 1
                }
            ]
        );
        sparse.apply(
            &[Run {
                start: 0,
                len: 1025,
            }],
            &[],
        );
        assert!(sparse.dense.is_some());
        assert_eq!(
            sparse.revivable_runs(&footer(&[], 4000), rows),
            vec![
                Run {
                    start: 0,
                    len: 1025
                },
                Run {
                    start: 2000,
                    len: 1
                },
                Run {
                    start: 7000,
                    len: 1
                }
            ]
        );
    }

    #[test]
    fn compose_adds_only_what_the_footer_does_not_already_carry() {
        // footer 里第 0、3 行已删；向量里 3（重复）、5、8。
        let footer = [0b0000_1001u8];
        let vector = DeletionVector::from_rows([3, 5, 8]);
        let (composed, added) = vector.compose(&footer, 10).unwrap();
        assert_eq!(added, 2);
        assert_eq!(composed[0], 0b0010_1001);
        assert_eq!(composed[1], 0b0000_0001);
        for row in 0..10u64 {
            assert_eq!(bit_at(&composed, row), matches!(row, 0 | 3 | 5 | 8));
        }
        assert_eq!(vector.count_beyond(&footer, 10), 2);
    }

    #[test]
    fn compose_ignores_rows_past_the_segment_end_and_reports_no_change_when_empty() {
        assert!(DeletionVector::from_rows([40])
            .compose(&[0u8; 8], 8)
            .is_none());
        let vector = DeletionVector::from_rows([4, 40]);
        let (composed, added) = vector.compose(&[], 50).unwrap();
        assert_eq!(added, 2);
        assert_eq!(composed.len(), 7);
        assert!(DeletionVector::default().compose(&[], 100).is_none());
    }

    /// `rows` 行、其中 `deleted` 已删的位图。
    fn footer(deleted: &[u64], rows: u64) -> Vec<u8> {
        let mut bitmap = vec![0u8; rows.div_ceil(8) as usize];
        for &row in deleted {
            set_bit(&mut bitmap, row);
        }
        bitmap
    }

    #[test]
    fn compose_masks_dense_rows_past_the_segment_end() {
        // 稠密向量每 10 行删一行；段只有 105 行，最后一字只取得到第 104 行。
        let vector = DeletionVector::from_rows((0..2000u64).step_by(10));
        assert!(vector.dense.is_some());
        let (composed, deleted) = vector.compose_full(&[], 0, 105);
        assert_eq!(deleted, 11);
        assert_eq!(composed.len(), 14);
        for row in 0..112u64 {
            let expected = row < 105 && row % 10 == 0;
            assert_eq!(bit_at(&composed, row), expected, "row {row}");
        }
        assert_eq!(vector.count_beyond(&[], 105), 11);
        // 目标里第 104 行也要删，而向量里还没有它：这就是要新删的行。
        let mut wanted = vec![0u8; 14];
        for row in [0u64, 10, 50, 104] {
            set_bit(&mut wanted, row);
        }
        assert_eq!(
            vector.absent_runs(&wanted, 105),
            vec![Run { start: 104, len: 1 }]
        );
        // footer 里已删的行只算一次。
        let vector = DeletionVector::from_rows([0, 1]);
        let (composed, deleted) = vector.compose_full(&[0b0000_0101, 0], 2, 9);
        assert_eq!(deleted, 3);
        assert_eq!(composed, vec![0b0000_0111, 0]);
        // 稀疏向量越过段尾的行同样被挡在外面。
        let vector = DeletionVector::from_rows([7, 8, 90]);
        let (composed, added) = vector.compose(&[0u8; 1], 8).unwrap();
        assert_eq!(added, 1);
        assert_eq!(composed, vec![0b1000_0000]);
    }
}
