//! Validated, unit-bearing partition sizes. SI units use 1000 and IEC units use 1024.
use std::{fmt, str::FromStr};

/// Peak decoded allocation budget for one Parquet shard whose rows are in memory one by one.
pub const MAX_DECODED_PARTITION_BYTES: usize = 64 * 1024 * 1024;
/// Object transport ceiling shared with the HTTP storage adapter.
pub const MAX_ENCODED_PARTITION_BYTES: usize = 160 * 1024 * 1024;
/// Rows of one file, at most.
pub const MAX_PARTITION_ROWS: usize = 16 * 1024 * 1024;
/// The values of a file and the names of their columns in every row.
pub const MAX_PAYLOAD_BYTES: u64 = 8 << 30;
/// Existing storage and transport callers use this name for the object limit.
pub const MAX_PARTITION_BYTES: usize = MAX_ENCODED_PARTITION_BYTES;

/// A soft encoded-object target no greater than [`MAX_PARTITION_BYTES`].
/// The private byte count keeps programmatic configuration within the same bounds as CLI input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionSize {
    bytes: usize,
}

impl PartitionSize {
    pub fn bytes(self) -> usize {
        self.bytes
    }
}

impl Default for PartitionSize {
    fn default() -> Self {
        Self {
            bytes: 128 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionSizeError;

impl fmt::Display for PartitionSizeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "partition size must be a positive integer with unit B, KB, MB, KiB or MiB, at most {MAX_PARTITION_BYTES} B (160 MiB)",
        )
    }
}

impl std::error::Error for PartitionSizeError {}

impl FromStr for PartitionSize {
    type Err = PartitionSizeError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let input = input.trim();
        let digits = input.bytes().take_while(u8::is_ascii_digit).count();
        let quantity = input[..digits]
            .parse::<usize>()
            .map_err(|_| PartitionSizeError)?;
        let multiplier = match input[digits..].trim_start().to_ascii_lowercase().as_str() {
            "b" => 1,
            "kb" => 1_000,
            "mb" => 1_000_000,
            "kib" => 1_024,
            "mib" => 1_048_576,
            _ => return Err(PartitionSizeError),
        };
        let bytes = quantity
            .checked_mul(multiplier)
            .filter(|&bytes| bytes > 0 && bytes <= MAX_PARTITION_BYTES)
            .ok_or(PartitionSizeError)?;
        Ok(Self { bytes })
    }
}

impl fmt::Display for PartitionSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} B", self.bytes)
    }
}

impl serde::Serialize for PartitionSize {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.to_string())
    }
}
impl<'de> serde::Deserialize<'de> for PartitionSize {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = <String as serde::Deserialize>::deserialize(d)?;
        value.parse().map_err(serde::de::Error::custom)
    }
}
