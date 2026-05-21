/// SSTable — Sorted String Table
///
/// An immutable, sorted file written when the MemTable is flushed.
/// File format:
///   [data block: repeated records]
///   [index block: key → data offset]
///   [footer: index_offset(u64) + record_count(u64) + magic(8 bytes)]
///
/// Data record:
///   [key_len: u32][val_len: u32][is_tombstone: u8][seq: u64][key][value]
///
/// Index entry:
///   [key_len: u32][key][offset: u64]
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::error::{KVError, Result};
use crate::memtable::Entry;

const MAGIC: &[u8; 8] = b"LSMKV001";

pub struct SSTableWriter {
    path: PathBuf,
    writer: BufWriter<File>,
    index: BTreeMap<Vec<u8>, u64>, // key → byte offset in data block
    offset: u64,
    count: u64,
}

impl SSTableWriter {
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let file = OpenOptions::new().create(true).write(true).truncate(true).open(&path)?;
        Ok(Self {
            path,
            writer: BufWriter::new(file),
            index: BTreeMap::new(),
            offset: 0,
            count: 0,
        })
    }

    /// Write one entry. Entries MUST be written in sorted key order.
    pub fn write_entry(&mut self, entry: &Entry) -> Result<()> {
        let key = &entry.key;
        let (value, is_tombstone) = match &entry.value {
            Some(v) => (v.as_slice(), 0u8),
            None => (&[] as &[u8], 1u8),
        };

        self.index.insert(key.clone(), self.offset);

        let key_len = key.len() as u32;
        let val_len = value.len() as u32;

        self.writer.write_all(&key_len.to_le_bytes())?;
        self.writer.write_all(&val_len.to_le_bytes())?;
        self.writer.write_all(&[is_tombstone])?;
        self.writer.write_all(&entry.seq.to_le_bytes())?;
        self.writer.write_all(key)?;
        self.writer.write_all(value)?;

        self.offset += 4 + 4 + 1 + 8 + key_len as u64 + val_len as u64;
        self.count += 1;
        Ok(())
    }

    /// Finish writing: append index block and footer, then fsync.
    pub fn finish(mut self) -> Result<PathBuf> {
        let index_offset = self.offset;

        // Write index block
        for (key, data_offset) in &self.index {
            let key_len = key.len() as u32;
            self.writer.write_all(&key_len.to_le_bytes())?;
            self.writer.write_all(key)?;
            self.writer.write_all(&data_offset.to_le_bytes())?;
        }

        // Write footer
        self.writer.write_all(&index_offset.to_le_bytes())?;
        self.writer.write_all(&self.count.to_le_bytes())?;
        self.writer.write_all(MAGIC)?;

        self.writer.flush()?;
        self.writer.get_ref().sync_all()?;
        Ok(self.path)
    }
}

/// A readable, seekable SSTable.
pub struct SSTableReader {
    pub path: PathBuf,
    index: BTreeMap<Vec<u8>, u64>,
    pub count: u64,
}

impl SSTableReader {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut file = File::open(&path)?;

        // Read footer (last 24 bytes: index_offset(8) + count(8) + magic(8))
        let file_len = file.metadata()?.len();
        if file_len < 24 {
            return Err(KVError::CorruptSSTable {
                reason: "file too small".into(),
            });
        }

        file.seek(SeekFrom::End(-24))?;
        let mut footer = [0u8; 24];
        file.read_exact(&mut footer)?;

        if &footer[16..24] != MAGIC {
            return Err(KVError::CorruptSSTable {
                reason: "bad magic bytes".into(),
            });
        }

        let index_offset = u64::from_le_bytes(footer[0..8].try_into().unwrap());
        let count = u64::from_le_bytes(footer[8..16].try_into().unwrap());

        // Read index block (from index_offset to file_len - 24)
        file.seek(SeekFrom::Start(index_offset))?;
        let index_size = (file_len - 24 - index_offset) as usize;
        let mut index_bytes = vec![0u8; index_size];
        file.read_exact(&mut index_bytes)?;

        let mut index = BTreeMap::new();
        let mut pos = 0;
        while pos + 4 <= index_bytes.len() {
            let key_len =
                u32::from_le_bytes(index_bytes[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if pos + key_len + 8 > index_bytes.len() {
                break;
            }
            let key = index_bytes[pos..pos + key_len].to_vec();
            pos += key_len;
            let offset =
                u64::from_le_bytes(index_bytes[pos..pos + 8].try_into().unwrap());
            pos += 8;
            index.insert(key, offset);
        }

        Ok(Self { path, index, count })
    }

    /// Point lookup. Returns None if key not present.
    pub fn get(&self, key: &[u8]) -> Result<Option<Entry>> {
        let offset = match self.index.get(key) {
            Some(o) => *o,
            None => return Ok(None),
        };

        let mut file = File::open(&self.path)?;
        file.seek(SeekFrom::Start(offset))?;

        let entry = read_entry_at(&mut file)?;
        Ok(Some(entry))
    }

    /// Iterate all entries in sorted order (for compaction/merging).
    pub fn iter(&self) -> Result<Vec<Entry>> {
        let file = File::open(&self.path)?;
        let mut reader = BufReader::new(file);
        let mut entries = Vec::with_capacity(self.count as usize);

        // Read data block only (up to index_offset)
        // We re-open and read sequentially
        let mut pos = 0u64;
        let index_end = match self.index.values().max() {
            Some(&last_offset) => {
                // find the length of the last record
                let mut f = File::open(&self.path)?;
                f.seek(SeekFrom::Start(last_offset))?;
                let e = read_entry_at(&mut f)?;
                let val_len = e.value.as_ref().map_or(0, |v| v.len());
                last_offset + 4 + 4 + 1 + 8 + e.key.len() as u64 + val_len as u64
            }
            None => return Ok(vec![]),
        };

        while pos < index_end {
            let e = read_entry_at(&mut reader)?;
            pos += 4 + 4 + 1 + 8 + e.key.len() as u64 + e.value.as_ref().map_or(0, |v| v.len() as u64);
            entries.push(e);
        }

        Ok(entries)
    }

    pub fn smallest_key(&self) -> Option<&Vec<u8>> {
        self.index.keys().next()
    }

    pub fn largest_key(&self) -> Option<&Vec<u8>> {
        self.index.keys().next_back()
    }
}

fn read_entry_at<R: Read>(reader: &mut R) -> Result<Entry> {
    let mut buf4 = [0u8; 4];
    let mut buf8 = [0u8; 8];

    reader.read_exact(&mut buf4)?;
    let key_len = u32::from_le_bytes(buf4) as usize;

    reader.read_exact(&mut buf4)?;
    let val_len = u32::from_le_bytes(buf4) as usize;

    let mut tombstone_buf = [0u8; 1];
    reader.read_exact(&mut tombstone_buf)?;
    let is_tombstone = tombstone_buf[0] == 1;

    reader.read_exact(&mut buf8)?;
    let seq = u64::from_le_bytes(buf8);

    let mut key = vec![0u8; key_len];
    reader.read_exact(&mut key)?;

    let value = if is_tombstone || val_len == 0 {
        if val_len > 0 {
            // skip padding bytes
            let mut skip = vec![0u8; val_len];
            reader.read_exact(&mut skip)?;
        }
        None
    } else {
        let mut v = vec![0u8; val_len];
        reader.read_exact(&mut v)?;
        Some(v)
    };

    Ok(Entry { key, value, seq })
}