// lsm_kv — Embedded LSM-Tree Key-Value Store
//
// Architecture:
//   MemTable  (in-memory sorted BTreeMap, protected by RwLock)
//       |
//       | flush when full
//       v
//   WAL (Write-Ahead Log on disk — guarantees durability before ack)
//       |
//       v
//   SSTable files (immutable sorted files on disk)
//       |
//       | compaction merges overlapping SSTables
//       v
//   Compacted SSTables (fewer, larger, non-overlapping files)

pub mod error;
pub mod memtable;
pub mod wal;
pub mod sstable;
pub mod compaction;
pub mod db;

pub use db::DB;
pub use error::KVError;