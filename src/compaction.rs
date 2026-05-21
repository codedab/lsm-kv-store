/// Compaction
///
/// When too many SSTable files accumulate, reads become expensive
/// (we'd need to search every file). Compaction merges N SSTables
/// into one, discarding tombstones for keys that have no newer version,
/// and deduplicating by keeping the entry with the highest seq number.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::error::Result;
use crate::memtable::Entry;
use crate::sstable::{SSTableReader, SSTableWriter};

/// Merge `inputs` into a single SSTable written to `output_path`.
/// Tombstones are preserved unless `drop_tombstones` is true
/// (only safe to set true when compacting all levels, so older data
///  can't be shadowed by a surviving copy).
pub fn compact(
    inputs: &[SSTableReader],
    output_path: impl AsRef<Path>,
    drop_tombstones: bool,
) -> Result<PathBuf> {
    // Merge-sort all input iterators; resolve conflicts by highest seq
    let mut merged: BTreeMap<Vec<u8>, Entry> = BTreeMap::new();

    for reader in inputs {
        let entries = reader.iter()?;
        for entry in entries {
            let existing = merged.get(&entry.key);
            let keep = match existing {
                None => true,
                Some(e) => entry.seq > e.seq,
            };
            if keep {
                merged.insert(entry.key.clone(), entry);
            }
        }
    }

    let mut writer = SSTableWriter::new(&output_path)?;
    for (_key, entry) in &merged {
        if drop_tombstones && entry.value.is_none() {
            continue; // safe to drop tombstone — no older level exists
        }
        writer.write_entry(entry)?;
    }
    writer.finish()?;

    Ok(output_path.as_ref().to_path_buf())
}

/// Decide which SSTables should be compacted.
/// Simple policy: compact when there are more than `threshold` files.
pub fn needs_compaction(files: &[PathBuf], threshold: usize) -> bool {
    files.len() > threshold
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sstable::SSTableWriter;
    use crate::memtable::Entry;
    use tempfile::tempdir;

    fn make_sstable(dir: &Path, name: &str, entries: Vec<(&[u8], Option<&[u8]>, u64)>) -> SSTableReader {
        let path = dir.join(name);
        let mut w = SSTableWriter::new(&path).unwrap();
        for (k, v, seq) in entries {
            w.write_entry(&Entry {
                key: k.to_vec(),
                value: v.map(|v| v.to_vec()),
                seq,
            })
            .unwrap();
        }
        w.finish().unwrap();
        SSTableReader::open(path).unwrap()
    }

    #[test]
    fn compact_deduplicates_by_seq() {
        let dir = tempdir().unwrap();
        let r1 = make_sstable(dir.path(), "l1.sst", vec![
            (b"a", Some(b"old"), 1),
            (b"b", Some(b"v2"), 2),
        ]);
        let r2 = make_sstable(dir.path(), "l2.sst", vec![
            (b"a", Some(b"new"), 5), // higher seq — should win
        ]);

        let out = dir.path().join("merged.sst");
        compact(&[r1, r2], &out, false).unwrap();

        let reader = SSTableReader::open(&out).unwrap();
        let a = reader.get(b"a").unwrap().unwrap();
        assert_eq!(a.value.unwrap(), b"new");
        assert_eq!(a.seq, 5);
    }

    #[test]
    fn compact_drops_tombstones_when_requested() {
        let dir = tempdir().unwrap();
        let r1 = make_sstable(dir.path(), "t1.sst", vec![
            (b"gone", None, 3), // tombstone
            (b"keep", Some(b"yes"), 2),
        ]);

        let out = dir.path().join("no_tombs.sst");
        compact(&[r1], &out, true).unwrap();

        let reader = SSTableReader::open(&out).unwrap();
        assert!(reader.get(b"gone").unwrap().is_none());
        assert!(reader.get(b"keep").unwrap().is_some());
    }
}