use thiserror::Error;

#[derive(Debug, Error)]
pub enum KVError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Key not found")]
    KeyNotFound,

    #[error("Corrupt WAL record: checksum mismatch at offset {offset}")]
    CorruptWAL { offset: u64 },

    #[error("Corrupt SSTable: {reason}")]
    CorruptSSTable { reason: String },

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Database is closed")]
    Closed,
}

pub type Result<T> = std::result::Result<T, KVError>;