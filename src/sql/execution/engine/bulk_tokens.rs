//! Idempotent replay for tokenized columnar bulk requests.
//!
//! Clients that retry a bulk request after a lost reply attach a token. The
//! server remembers `(db, token) -> (payload fingerprint, row count)` for a
//! bounded window, so a retry returns the original row count without writing
//! the same batch twice. A token reused with different bytes is a client bug
//! and must not be answered with the old row count.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

/// How long a token stays replayable after its first execution.
const TOKEN_TTL: Duration = Duration::from_secs(600);
/// Upper bound on remembered tokens; the oldest entry is evicted first.
const TOKEN_CAPACITY: usize = 4096;

pub(crate) enum TokenLookup {
    Replay { rows: u64 },
    Conflict,
    New,
}

struct BulkTokenEntry {
    fingerprint: u64,
    rows: u64,
    stored_at: Instant,
}

pub(crate) struct BulkTokenCache {
    entries: HashMap<(String, u64), BulkTokenEntry>,
    order: VecDeque<(String, u64)>,
}

impl Default for BulkTokenCache {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }
}

impl BulkTokenCache {
    pub(crate) fn lookup(&mut self, db: &str, token: u64, fingerprint: u64) -> TokenLookup {
        self.expire(Instant::now());
        match self.entries.get(&(db.to_string(), token)) {
            Some(entry) if entry.fingerprint == fingerprint => TokenLookup::Replay { rows: entry.rows },
            Some(_) => TokenLookup::Conflict,
            None => TokenLookup::New,
        }
    }

    pub(crate) fn record(&mut self, db: &str, token: u64, fingerprint: u64, rows: u64) {
        let now = Instant::now();
        self.expire(now);
        let key = (db.to_string(), token);
        if self
            .entries
            .insert(
                key.clone(),
                BulkTokenEntry {
                    fingerprint,
                    rows,
                    stored_at: now,
                },
            )
            .is_none()
        {
            self.order.push_back(key);
        }
        while self.entries.len() > TOKEN_CAPACITY {
            match self.order.pop_front() {
                Some(oldest) => {
                    self.entries.remove(&oldest);
                }
                None => break,
            }
        }
    }

    fn expire(&mut self, now: Instant) {
        while let Some(front) = self.order.front() {
            let expired = match self.entries.get(front) {
                Some(entry) => now.duration_since(entry.stored_at) > TOKEN_TTL,
                None => true,
            };
            if !expired {
                break;
            }
            let key = self.order.pop_front().expect("front checked above");
            self.entries.remove(&key);
        }
    }
}

/// Payload identity for replay checks. Two retries of one request carry the
/// same bytes; a same-token request with a different payload is treated as a
/// conflict instead of being answered with the stored row count.
pub(crate) fn payload_fingerprint(payload: &[u8]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    payload.hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_returns_recorded_rows() {
        let mut cache = BulkTokenCache::default();
        assert!(matches!(cache.lookup("main", 7, 42), TokenLookup::New));
        cache.record("main", 7, 42, 100);
        assert!(matches!(
            cache.lookup("main", 7, 42),
            TokenLookup::Replay { rows: 100 }
        ));
    }

    #[test]
    fn same_token_with_different_payload_conflicts() {
        let mut cache = BulkTokenCache::default();
        cache.record("main", 7, 42, 100);
        assert!(matches!(cache.lookup("main", 7, 43), TokenLookup::Conflict));
    }

    #[test]
    fn tokens_are_scoped_per_database() {
        let mut cache = BulkTokenCache::default();
        cache.record("main", 7, 42, 100);
        assert!(matches!(cache.lookup("other", 7, 42), TokenLookup::New));
    }

    #[test]
    fn capacity_evicts_oldest_token() {
        let mut cache = BulkTokenCache::default();
        for token in 0..(TOKEN_CAPACITY as u64 + 10) {
            cache.record("main", token, 1, 1);
        }
        assert!(matches!(cache.lookup("main", 0, 1), TokenLookup::New));
        assert!(matches!(
            cache.lookup("main", TOKEN_CAPACITY as u64 + 9, 1),
            TokenLookup::Replay { rows: 1 }
        ));
    }
}
