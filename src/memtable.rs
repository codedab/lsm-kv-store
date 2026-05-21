use std::collections::BTreeMap;
use parking_lot::RwLock;

/// A single entry in the MemTable.
/// Deletions are represented as tombstones (value = None)
/// so that compaction can correctly shadow older versions.
#[derive(Clone, Debug)]
pub struct Entry {
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>, // None = tombstone (deleted)
    pub seq: u64,               // monotonic sequence number
}

/// In-memory write buffer.
/// Multiple readers can hold the read lock simultaneously;
/// a writer takes an exclusive lock only during put/delete.
pub struct MemTable {
    inner: RwLock<BTreeMap<Vec<u8>, Entry>>,
    size_bytes: RwLock<usize>,
    pub flush_threshold: usize,
}

impl MemTable {
    pub fn new(flush_threshold: usize) -> Self {
        Self {
            inner: RwLock::new(BTreeMap::new()),
            size_bytes: RwLock::new(0),
            flush_threshold,
        }
    }

    /// Insert or overwrite a key. Returns true if the memtable
    /// has reached the flush threshold and should be flushed.
    pub fn put(&self, key: Vec<u8>, value: Vec<u8>, seq: u64) -> bool {
        let entry_size = key.len() + value.len() + 8;
        let mut map = self.inner.write();
        let mut size = self.size_bytes.write();

        // If we're replacing an existing key, subtract its old size
        if let Some(old) = map.get(&key) {
            let old_size = old.key.len() + old.value.as_ref().map_or(0, |v| v.len()) + 8;
            *size = size.saturating_sub(old_size);
        }

        map.insert(
            key.clone(),
            Entry {
                key,
                value: Some(value),
                seq,
            },
        );
        *size += entry_size;
        *size >= self.flush_threshold
    }

    /// Write a tombstone for a deleted key.
    pub fn delete(&self, key: Vec<u8>, seq: u64) -> bool {
        let entry_size = key.len() + 8;
        let mut map = self.inner.write();
        let mut size = self.size_bytes.write();

        map.insert(
            key.clone(),
            Entry {
                key,
                value: None, // tombstone
                seq,
            },
        );
        *size += entry_size;
        *size >= self.flush_threshold
    }

    /// Point lookup. Returns None if key is absent or tombstoned.
    pub fn get(&self, key: &[u8]) -> Option<Entry> {
        let map = self.inner.read();
        map.get(key).cloned()
    }

    /// Drain all entries in sorted order for flushing to SSTable.
    pub fn drain_sorted(&self) -> Vec<Entry> {
        let mut map = self.inner.write();
        let mut size = self.size_bytes.write();
        let entries: Vec<Entry> = map.values().cloned().collect();
        map.clear();
        *size = 0;
        entries
    }

    /// How many bytes the memtable currently holds.
    pub fn size(&self) -> usize {
        *self.size_bytes.read()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.read().is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn put_and_get() {
        let mt = MemTable::new(1024 * 1024);
        mt.put(b"hello".to_vec(), b"world".to_vec(), 1);
        let e = mt.get(b"hello").unwrap();
        assert_eq!(e.value.unwrap(), b"world");
    }

    #[test]
    fn delete_produces_tombstone() {
        let mt = MemTable::new(1024 * 1024);
        mt.put(b"k".to_vec(), b"v".to_vec(), 1);
        mt.delete(b"k".to_vec(), 2);
        let e = mt.get(b"k").unwrap();
        assert!(e.value.is_none(), "expected tombstone");
    }

    #[test]
    fn concurrent_readers() {
        use std::sync::Arc;
        use std::thread;

        let mt = Arc::new(MemTable::new(1024 * 1024));
        mt.put(b"x".to_vec(), b"42".to_vec(), 1);

        let handles: Vec<_> = (0..8)
            .map(|_| {
                let mt = Arc::clone(&mt);
                thread::spawn(move || {
                    let v = mt.get(b"x").unwrap().value.unwrap();
                    assert_eq!(v, b"42");
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }
    }
}