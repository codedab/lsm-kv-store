/// Write-Ahead Log (WAL)
///
/// Every write is appended here BEFORE being applied to the MemTable.
/// On crash, we replay the WAL to reconstruct the MemTable contents.
///
/// Record format (binary, little-endian):
///   [type: u8][seq: u64][key_len: u32][val_len: u32][key][value][crc32: u32]
///
/// type: 1 = Put, 2 = Delete
/// crc32 covers everything before it in the record.
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crc32fast::Hasher;

use crate::error::{KVError, Result};
use crate::memtable::MemTable;

const RECORD_PUT: u8 = 1;
const RECORD_DELETE: u8 = 2;

pub struct WAL {
    path: PathBuf,
    writer: BufWriter<File>,
    offset: u64,
}

impl WAL {
    /// Open (or create) the WAL file at `path`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        let offset = file.metadata()?.len();
        Ok(Self {
            path,
            writer: BufWriter::new(file),
            offset,
        })
    }

    /// Append a PUT record and fsync.
    pub fn append_put(&mut self, seq: u64, key: &[u8], value: &[u8]) -> Result<()> {
        self.write_record(RECORD_PUT, seq, key, Some(value))
    }

    /// Append a DELETE (tombstone) record and fsync.
    pub fn append_delete(&mut self, seq: u64, key: &[u8]) -> Result<()> {
        self.write_record(RECORD_DELETE, seq, key, None)
    }

    fn write_record(
        &mut self,
        record_type: u8,
        seq: u64,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<()> {
        let val_len = value.map_or(0u32, |v| v.len() as u32);
        let key_len = key.len() as u32;

        // Build the payload so we can checksum it
        let mut payload: Vec<u8> = Vec::with_capacity(1 + 8 + 4 + 4 + key.len() + val_len as usize);
        payload.push(record_type);
        payload.extend_from_slice(&seq.to_le_bytes());
        payload.extend_from_slice(&key_len.to_le_bytes());
        payload.extend_from_slice(&val_len.to_le_bytes());
        payload.extend_from_slice(key);
        if let Some(v) = value {
            payload.extend_from_slice(v);
        }

        let mut h = Hasher::new();
        h.update(&payload);
        let crc = h.finalize();

        self.writer.write_all(&payload)?;
        self.writer.write_all(&crc.to_le_bytes())?;
        // fsync — guarantees the record is on disk before we ack the write
        self.writer.flush()?;
        self.writer.get_ref().sync_all()?;

        self.offset += payload.len() as u64 + 4;
        Ok(())
    }

    /// Replay the WAL into `memtable`. Returns the highest sequence number seen.
    /// Stops at the first corrupt record (partial write from a crash).
    pub fn recover(path: impl AsRef<Path>, memtable: &MemTable) -> Result<u64> {
        let path = path.as_ref();
        if !path.exists() {
            return Ok(0);
        }

        let file = File::open(path)?;
        let mut reader = BufReader::new(file);
        let mut offset: u64 = 0;
        let mut max_seq: u64 = 0;

        loop {
            // Read type byte
            let mut type_buf = [0u8; 1];
            match reader.read_exact(&mut type_buf) {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(e.into()),
            }

            let mut header = [0u8; 16]; // seq(8) + key_len(4) + val_len(4)
            if reader.read_exact(&mut header).is_err() {
                break; // partial record from crash — stop here
            }

            let seq = u64::from_le_bytes(header[0..8].try_into().unwrap());
            let key_len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
            let val_len = u32::from_le_bytes(header[12..16].try_into().unwrap()) as usize;

            let mut key = vec![0u8; key_len];
            let mut value = vec![0u8; val_len];

            if reader.read_exact(&mut key).is_err() {
                break;
            }
            if val_len > 0 && reader.read_exact(&mut value).is_err() {
                break;
            }

            let mut crc_buf = [0u8; 4];
            if reader.read_exact(&mut crc_buf).is_err() {
                break;
            }
            let stored_crc = u32::from_le_bytes(crc_buf);

            // Recompute checksum
            let mut payload: Vec<u8> =
                Vec::with_capacity(1 + 8 + 4 + 4 + key_len + val_len);
            payload.push(type_buf[0]);
            payload.extend_from_slice(&seq.to_le_bytes());
            payload.extend_from_slice(&(key_len as u32).to_le_bytes());
            payload.extend_from_slice(&(val_len as u32).to_le_bytes());
            payload.extend_from_slice(&key);
            if val_len > 0 {
                payload.extend_from_slice(&value);
            }

            let mut h = Hasher::new();
            h.update(&payload);
            let computed_crc = h.finalize();

            if computed_crc != stored_crc {
                return Err(KVError::CorruptWAL { offset });
            }

            // Apply to memtable
            match type_buf[0] {
                RECORD_PUT => {
                    memtable.put(key, value, seq);
                }
                RECORD_DELETE => {
                    memtable.delete(key, seq);
                }
                _ => break,
            }

            if seq > max_seq {
                max_seq = seq;
            }
            offset += 1 + 16 + key_len as u64 + val_len as u64 + 4;
        }

        Ok(max_seq)
    }

    /// Delete the WAL file after a successful memtable flush to SSTable.
    pub fn truncate(&mut self) -> Result<()> {
        self.writer.flush()?;
        std::fs::remove_file(&self.path)?;
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        self.writer = BufWriter::new(file);
        self.offset = 0;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}