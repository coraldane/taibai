use crate::common::error::Result;
use crate::types::batch::RecordBatch;
use crate::types::scalar::ScalarValue;

/// Manages sorted-order checks for sort key columns.
pub struct SortKeyInserter {
    /// Column indices that form the sort key (in priority order).
    pub key_indices: Vec<usize>,
    /// Sort direction for each key column (true = descending).
    pub desc: Vec<bool>,
}

impl SortKeyInserter {
    /// Create a new inserter for the given key column indices.
    pub fn new(key_indices: Vec<usize>, desc: Vec<bool>) -> Self {
        Self { key_indices, desc }
    }

    /// Check if the batch is sorted according to the sort key.
    pub fn is_sorted(&self, batch: &RecordBatch) -> bool {
        if batch.num_rows() <= 1 {
            return true;
        }

        for i in 1..batch.num_rows() {
            for (ki, &col_idx) in self.key_indices.iter().enumerate() {
                let Some(column) = batch.column(col_idx) else {
                    return false;
                };
                let cmp = column.compare_at(i - 1, i);
                let cmp = if self.desc.get(ki).copied().unwrap_or(false) {
                    cmp.reverse()
                } else {
                    cmp
                };
                match cmp {
                    std::cmp::Ordering::Less => break, // This column is fine, check next row
                    std::cmp::Ordering::Greater => return false,
                    std::cmp::Ordering::Equal => continue, // Check next key column
                }
            }
        }
        true
    }
}

/// Compare two scalar values for sorting purposes.
/// Nulls are sorted last (greater than all non-null values).
/// Delegates to `ScalarValue::compare_ordered`; NULLs-last is the ascending
/// ORDER BY / zone-map convention.
pub fn compare_scalars_for_sort(a: &ScalarValue, b: &ScalarValue) -> std::cmp::Ordering {
    a.compare_ordered(b, std::cmp::Ordering::Greater)
}

pub fn scalar_lt(a: &ScalarValue, b: &ScalarValue) -> bool {
    if a.is_null() || b.is_null() {
        return false;
    }
    compare_scalars_for_sort(a, b) == std::cmp::Ordering::Less
}

/// Stable cluster-key sort over row indices: equal keys keep their original
/// relative order, which keeps the physical "later row shadows earlier row"
/// duplicate-resolution order intact. Shared by the INSERT path and the
/// memtable flush (which sorts a merged multi-memtable batch).
pub fn sort_batch_by_key(batch: &RecordBatch, inserter: &SortKeyInserter) -> Result<RecordBatch> {
    let num_rows = batch.num_rows();
    if num_rows <= 1 {
        return Ok(batch.clone());
    }
    let mut rows = (0..num_rows as u32).collect::<Vec<_>>();
    rows.sort_by(|left, right| {
        for (ki, &col_idx) in inserter.key_indices.iter().enumerate() {
            let cmp = batch.columns[col_idx].compare_at(*left as usize, *right as usize);
            let cmp = if inserter.desc.get(ki).copied().unwrap_or(false) {
                cmp.reverse()
            } else {
                cmp
            };
            if cmp != std::cmp::Ordering::Equal {
                return cmp;
            }
        }
        std::cmp::Ordering::Equal
    });
    let columns = batch
        .columns
        .iter()
        .map(|column| column.take(&rows))
        .collect();
    RecordBatch::try_new(batch.schema.clone(), columns)
}

#[cfg(test)]
#[path = "sort_key_test.rs"]
mod tests;
