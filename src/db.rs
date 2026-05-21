/// DB — the public-facing database handle
///
/// Thread-safety model:
///   - MemTable uses an internal RwLock → many concurrent readers, one writer
///   - WAL writes are serialised via a Mutex<WAL>
///   - SSTable list is protected by a RwLock<Vec<SSTableReader>>
///   - DB itself is Send + Sync and can be wrapped in Arc for sharing
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;
use parking_lot::RwLock;

use crate::compaction::{compact, needs_compaction};
use crate::error::{KVError, Result};
use crate::memtable::MemTable;
use crate::sstable::{SSTableReader, SSTableWriter};
use crate::wal::WAL;

const MEMTABLE_FLUSH_THRESHOLD: usize = 4 * 1024 * 1024; // 4 MB
const COMPACTION_THRESHOLD: usize = 8; // compact when > 8 SSTable files

pub struct DB {
    dir: PathBuf,
    memtable: Arc<MemTable>,
    wal: Mutex<WAL>,
    sstables: RwLock<Vec<SSTableReader>>,
    seq: AtomicU64,
    closed: AtomicBool,
}

impl DB {
    /// Open or create a database at `dir`.
    /// Replays the WAL to recover in-flight writes after a crash.
    pub fn open(dir: impl AsRef<Path>) -> Result<Arc<Self>> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;

        let memtable = Arc::new(MemTable::new(MEMTABLE_FLUSH_THRESHOLD));
        let wal_path = dir.join("wal.log");

        // Crash recovery: replay WAL → rebuild memtable
        let max_seq = WAL::recover(&wal_path, &memtable)?;

        let wal = WAL::open(&wal_path)?;

        // Load existing SSTable files (sorted by name = chronological order)
        let mut sstables = Vec::new();
        let mut sst_paths: Vec<PathBuf> = std::fs::read_dir(&dir)?
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("sst"))
            .collect();
        sst_paths.sort();

        for path in sst_paths {
            sstables.push(SSTableReader::open(path)?);
        }

        Ok(Arc::new(Self {
            dir,
            memtable,
            wal: Mutex::new(wal),
            sstables: RwLock::new(sstables),
            seq: AtomicU64::new(max_seq + 1),
            closed: AtomicBool::new(false),
        }))
    }

    fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::SeqCst)
    }

    fn check_open(&self) -> Result<()> {
        if self.closed.load(Ordering::SeqCst) {
            Err(KVError::Closed)
        } else {
            Ok(())
        }
    }

    /// Write a key-value pair.
    pub fn put(&self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Result<()> {
        self.check_open()?;
        let key = key.as_ref();
        let value = value.as_ref();
        let seq = self.next_seq();

        // 1. Write to WAL first (durability guarantee)
        self.wal.lock().append_put(seq, key, value)?;

        // 2. Apply to MemTable
        let should_flush = self.memtable.put(key.to_vec(), value.to_vec(), seq);

        // 3. Flush if over threshold
        if should_flush {
            self.flush()?;
        }
        Ok(())
    }

    /// Delete a key. Writes a tombstone.
    pub fn delete(&self, key: impl AsRef<[u8]>) -> Result<()> {
        self.check_open()?;
        let key = key.as_ref();
        let seq = self.next_seq();

        self.wal.lock().append_delete(seq, key)?;
        let should_flush = self.memtable.delete(key.to_vec(), seq);
        if should_flush {
            self.flush()?;
        }
        Ok(())
    }

    /// Read a value by key.
    /// Search order: MemTable → SSTables (newest first) → KeyNotFound
    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Vec<u8>> {
        self.check_open()?;
        let key = key.as_ref();

        // 1. Check MemTable
        if let Some(entry) = self.memtable.get(key) {
            return match entry.value {
                Some(v) => Ok(v),
                None => Err(KVError::KeyNotFound), // tombstone
            };
        }

        // 2. Search SSTables newest → oldest
        let sstables = self.sstables.read();
        for sst in sstables.iter().rev() {
            if let Some(entry) = sst.get(key)? {
                return match entry.value {
                    Some(v) => Ok(v),
                    None => Err(KVError::KeyNotFound), // tombstone
                };
            }
        }

        Err(KVError::KeyNotFound)
    }

    /// Force flush the MemTable to a new SSTable file.
    pub fn flush(&self) -> Result<()> {
        if self.memtable.is_empty() {
            return Ok(());
        }

        let entries = self.memtable.drain_sorted();
        let sst_name = format!("{:020}.sst", self.seq.load(Ordering::SeqCst));
        let sst_path = self.dir.join(&sst_name);

        let mut writer = SSTableWriter::new(&sst_path)?;
        for entry in &entries {
            writer.write_entry(entry)?;
        }
        writer.finish()?;

        // Truncate WAL — data is now safe in the SSTable
        self.wal.lock().truncate()?;

        let reader = SSTableReader::open(&sst_path)?;
        let mut sstables = self.sstables.write();
        sstables.push(reader);

        // Trigger compaction if too many files
        let paths: Vec<PathBuf> = sstables.iter().map(|s| s.path.clone()).collect();
        if needs_compaction(&paths, COMPACTION_THRESHOLD) {
            drop(sstables); // release write lock before compacting
            self.compact()?;
        }

        Ok(())
    }

    /// Merge all SSTable files into one.
    pub fn compact(&self) -> Result<()> {
        let mut sstables = self.sstables.write();
        if sstables.len() < 2 {
            return Ok(());
        }

        let out_name = format!("{:020}.sst", self.seq.load(Ordering::SeqCst));
        let out_path = self.dir.join(&out_name);

        compact(&sstables, &out_path, false)?;

        // Delete old SSTable files
        let old_paths: Vec<PathBuf> = sstables.iter().map(|s| s.path.clone()).collect();
        let new_reader = SSTableReader::open(&out_path)?;
        *sstables = vec![new_reader];

        for path in old_paths {
            let _ = std::fs::remove_file(path);
        }

        Ok(())
    }

    /// Close the database, flushing any remaining in-memory data.
    pub fn close(&self) -> Result<()> {
        self.closed.store(true, Ordering::SeqCst);
        self.closed.store(false, Ordering::SeqCst); // re-open temporarily
        self.flush()?;
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn basic_put_get() {
        let dir = tempdir().unwrap();
        let db = DB::open(dir.path()).unwrap();
        db.put("hello", "world").unwrap();
        assert_eq!(db.get("hello").unwrap(), b"world");
    }

    #[test]
    fn delete_returns_not_found() {
        let dir = tempdir().unwrap();
        let db = DB::open(dir.path()).unwrap();
        db.put("k", "v").unwrap();
        db.delete("k").unwrap();
        assert!(matches!(db.get("k"), Err(KVError::KeyNotFound)));
    }

    #[test]
    fn overwrite_returns_latest_value() {
        let dir = tempdir().unwrap();
        let db = DB::open(dir.path()).unwrap();
        db.put("k", "v1").unwrap();
        db.put("k", "v2").unwrap();
        assert_eq!(db.get("k").unwrap(), b"v2");
    }

    #[test]
    fn crash_recovery_via_wal() {
        let dir = tempdir().unwrap();

        // Write data then drop without flushing to SSTable
        {
            let db = DB::open(dir.path()).unwrap();
            db.put("survivor", "yes").unwrap();
            // DB dropped here — WAL not truncated
        }

        // Re-open: should replay WAL and find the key
        let db2 = DB::open(dir.path()).unwrap();
        assert_eq!(db2.get("survivor").unwrap(), b"yes");
    }

    #[test]
    fn data_survives_flush_to_sstable() {
        let dir = tempdir().unwrap();
        {
            let db = DB::open(dir.path()).unwrap();
            db.put("flushed", "value").unwrap();
            db.flush().unwrap();
        }
        let db2 = DB::open(dir.path()).unwrap();
        assert_eq!(db2.get("flushed").unwrap(), b"value");
    }

    #[test]
    fn concurrent_reads_while_writing() {
        use std::sync::Arc;
        use std::thread;

        let dir = tempdir().unwrap();
        let db = DB::open(dir.path()).unwrap();
        db.put("shared", "data").unwrap();

        let readers: Vec<_> = (0..16)
            .map(|_| {
                let db = Arc::clone(&db);
                thread::spawn(move || {
                    assert_eq!(db.get("shared").unwrap(), b"data");
                })
            })
            .collect();

        // Write while readers are active
        db.put("new", "entry").unwrap();

        for r in readers {
            r.join().unwrap();
        }
    }
}