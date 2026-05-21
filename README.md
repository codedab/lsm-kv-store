# LSM-Tree Key-Value Store

An embedded, high-performance key-value database built from scratch in Rust.

## Architecture

```
Write path:
  put(key, value)
      │
      ├─► WAL (fsync) ──── durability guarantee before ack
      │
      └─► MemTable (RwLock<BTreeMap>) ──── in-memory sorted buffer
               │
               │ threshold reached (default: 4 MB)
               ▼
          SSTable file ──── immutable sorted file on disk
               │
               │ too many files (default: > 8)
               ▼
          Compaction ──── merge N SSTables into 1, deduplicate by seq

Read path:
  get(key)
      │
      ├─► MemTable  (O(log n) BTreeMap lookup)
      │
      └─► SSTables  (newest → oldest, index-assisted O(log n) per file)
```

## Features

- **LSM-Tree storage engine** — write-optimised; batches random writes into sequential I/O
- **Write-Ahead Log (WAL)** — every write is fsynced to the WAL before ack; survives crashes
- **Crash recovery** — on open, replays the WAL to rebuild the MemTable
- **Immutable SSTables** — sorted, index-bearing files with a binary footer
- **Compaction** — merges overlapping SSTables; deduplicates by sequence number; preserves tombstones
- **Concurrent readers** — `RwLock` on MemTable; multiple threads read simultaneously
- **Tombstone deletes** — deletes write a tombstone record; compaction discards shadowed tombstones

## Running

```bash
# Build
cargo build --release

# Interactive CLI (stores data in ./data)
cargo run --release

# Or specify a directory
cargo run --release -- /tmp/mydb

# Run tests
cargo test
```

### CLI Commands

| Command | Example |
|---|---|
| `PUT <key> <value>` | `PUT name Carolina` |
| `GET <key>` | `GET name` |
| `DELETE <key>` | `DELETE name` |
| `FLUSH` | force flush MemTable → SSTable |
| `COMPACT` | merge all SSTables |
| `EXIT` | flush and close |

## File Layout

```
<data_dir>/
├── wal.log                          # Write-Ahead Log
├── 00000000000000000042.sst         # SSTable (named by seq)
└── 00000000000000000091.sst
```

## What It Proves

- Memory-safe concurrent access with Rust's ownership model (no GC, no data races)
- Manual disk I/O with explicit fsync for durability
- Correct crash recovery without an external framework
- Understanding of LSM-tree compaction and tombstone semantics