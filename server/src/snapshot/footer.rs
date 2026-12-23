//! Allocation-free compact-Thrift preflight for this codec's schema.
//! Full metadata semantics remain the pinned Parquet reader's responsibility.
use super::{ProtocolError, limit, stored};

const MAX_DEPTH: usize = 32;

#[derive(Debug)]
pub(super) struct Shape {
    /// Columns of plain values, with each field of a record counted.
    pub(super) columns: usize,
    pub(super) groups: usize,
}

pub(super) fn validate(bytes: &[u8], max_columns: usize) -> Result<Shape, ProtocolError> {
    let mut scan = Scanner { bytes };
    let mut last = 0;
    let mut columns = None;
    let mut groups = 0;
    while let Some((id, ty)) = scan.field(&mut last)? {
        if id == 2 {
            if ty != 9 {
                return Err(stored());
            }
            let (element, count) = scan.list()?;
            if element != 12 || count < 2 {
                return Err(stored());
            }
            let mut leaves = 0;
            // Elements that groups have announced and that haven't come yet. Each group comes right
            // before what is in it, so the tree is whole when none are left at the end.
            let mut open = 1usize;
            for i in 0..count {
                let children = scan.schema_element(i == 0)?;
                open = open
                    .checked_sub(1)
                    .and_then(|open| open.checked_add(children.unwrap_or(0)))
                    .ok_or_else(stored)?;
                leaves += usize::from(children.is_none());
                if open == 0 && i + 1 != count {
                    return Err(stored());
                }
            }
            if open != 0 || leaves == 0 || leaves > max_columns {
                return Err(stored());
            }
            columns = Some(leaves);
        } else if id == 4 {
            if ty != 9 {
                return Err(stored());
            }
            let (element, count) = scan.list()?;
            if element != 12 {
                return Err(stored());
            }
            groups = count;
            for _ in 0..count {
                scan.skip(12, 0, false)?;
            }
        } else {
            // Known top-level fields must have their actual wire types. In
            // particular, the dependency reads version without checking type.
            let expected = match id {
                1 => 5,
                3 => 6,
                5 | 7 => 9,
                6 | 9 => 8,
                8 => 12,
                _ => ty,
            };
            if ty != expected {
                return Err(stored());
            }
            scan.skip(ty, 0, true)?;
        }
    }
    if !scan.bytes.is_empty() {
        return Err(stored());
    }
    Ok(Shape {
        columns: columns.ok_or_else(stored)?,
        groups,
    })
}

/// Read a V1 PLAIN data page header without asking Parquet to allocate.
/// Compression and dictionary modes are excluded by the storage profile.
/// The lengths are still checked against the actual immutable chunk bytes.
pub(super) fn data_page(chunk: &[u8]) -> Result<(usize, &[u8], &[u8]), ProtocolError> {
    let mut scan = Scanner {
        bytes: &chunk[..chunk.len().min(256)],
    };
    let (mut uncompressed, mut compressed, mut rows) = (None, None, None);
    let mut last = 0;
    let mut data = false;
    while let Some((id, ty)) = scan.field(&mut last)? {
        match (id, ty) {
            (1, 5) if scan.i32()? == 0 => data = true,
            (2, 5) => uncompressed = Some(usize::try_from(scan.i32()?).map_err(|_| stored())?),
            (3, 5) => compressed = Some(usize::try_from(scan.i32()?).map_err(|_| stored())?),
            (4, 5) => {
                scan.i32()?;
            }
            (5, 12) => rows = Some(scan.data_page_rows()?),
            _ => return Err(stored()),
        }
    }
    let compressed = compressed.ok_or_else(stored)?;
    let uncompressed = uncompressed.ok_or_else(stored)?;
    if uncompressed > super::MAX_DECODED_PARTITION_BYTES {
        return Err(limit());
    }
    if !data || uncompressed != compressed {
        return Err(stored());
    }
    let header = chunk.len().min(256) - scan.bytes.len();
    let (page, rest) = chunk[header..]
        .split_at_checked(compressed)
        .ok_or_else(stored)?;
    Ok((rows.ok_or_else(stored)?, page, rest))
}

struct Scanner<'a> {
    bytes: &'a [u8],
}
impl Scanner<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8], ProtocolError> {
        let value = self.bytes.get(..n).ok_or_else(stored)?;
        self.bytes = &self.bytes[n..];
        Ok(value)
    }
    fn byte(&mut self) -> Result<u8, ProtocolError> {
        Ok(self.take(1)?[0])
    }
    fn varint(&mut self) -> Result<u64, ProtocolError> {
        let mut value = 0;
        for shift in (0..70).step_by(7) {
            let b = self.byte()?;
            if shift == 63 && b > 1 {
                return Err(stored());
            }
            value |= u64::from(b & 127) << shift;
            if b & 128 == 0 {
                return Ok(value);
            }
        }
        Err(stored())
    }
    fn integer(&mut self) -> Result<i64, ProtocolError> {
        let n = self.varint()?;
        Ok((n >> 1) as i64 ^ -((n & 1) as i64))
    }
    fn i32(&mut self) -> Result<i32, ProtocolError> {
        i32::try_from(self.integer()?).map_err(|_| stored())
    }
    fn field(&mut self, last: &mut i16) -> Result<Option<(i16, u8)>, ProtocolError> {
        let b = self.byte()?;
        if b == 0 {
            return Ok(None);
        }
        let ty = b & 15;
        if !(1..=12).contains(&ty) {
            return Err(stored());
        }
        let delta = i16::from(b >> 4);
        let id = if delta == 0 {
            i16::try_from(self.integer()?).map_err(|_| stored())?
        } else {
            last.checked_add(delta).ok_or_else(stored)?
        };
        // This writer emits ordered unique fields. Reject duplicates to avoid
        // validating one schema while the reader uses a later declaration.
        if id <= *last {
            return Err(stored());
        }
        *last = id;
        Ok(Some((id, ty)))
    }
    fn count(&self, n: u64) -> Result<usize, ProtocolError> {
        let n = usize::try_from(n).map_err(|_| stored())?;
        if n > self.bytes.len() || n > i32::MAX as usize {
            return Err(stored());
        }
        Ok(n)
    }
    fn list(&mut self) -> Result<(u8, usize), ProtocolError> {
        let b = self.byte()?;
        let count = if b >> 4 == 15 {
            self.varint()?
        } else {
            u64::from(b >> 4)
        };
        let n = self.count(count)?;
        let ty = b & 15;
        if !(1..=12).contains(&ty) && !(ty == 0 && n == 0) {
            return Err(stored());
        }
        Ok((ty, n))
    }
    fn data_page_rows(&mut self) -> Result<usize, ProtocolError> {
        let mut last = 0;
        let mut rows = None;
        let mut encodings = 0;
        while let Some((id, ty)) = self.field(&mut last)? {
            match (id, ty) {
                (1, 5) => rows = Some(usize::try_from(self.i32()?).map_err(|_| stored())?),
                (2, 5) if self.i32()? == 0 => encodings += 1, // PLAIN values
                (3 | 4, 5) if self.i32()? == 3 => encodings += 1, // RLE levels
                _ => return Err(stored()),
            }
        }
        if encodings != 3 {
            return Err(stored());
        }
        rows.ok_or_else(stored)
    }

    /// How many elements a group holds, and None for a column of values.
    fn schema_element(&mut self, root: bool) -> Result<Option<usize>, ProtocolError> {
        let mut last = 0;
        let (mut physical, mut repetition, mut children, mut name) = (None, None, None, false);
        while let Some((id, ty)) = self.field(&mut last)? {
            match id {
                1 | 3 | 5 => {
                    if ty != 5 {
                        return Err(stored());
                    }
                    let n = self.i32()?;
                    match id {
                        1 => physical = Some(n),
                        3 => repetition = Some(n),
                        _ => children = Some(n),
                    }
                }
                4 => {
                    if ty != 8 {
                        return Err(stored());
                    }
                    self.skip(ty, 0, true)?;
                    name = true;
                }
                _ => {
                    if (matches!(id, 2 | 6..=9) && ty != 5) || (id == 10 && ty != 12) {
                        return Err(stored());
                    }
                    self.skip(ty, 0, true)?;
                }
            }
        }
        let known = root || matches!(repetition, Some(0..=2));
        if !name || !known {
            return Err(stored());
        }
        match (physical, children) {
            (Some(0..=2 | 4..=7), None | Some(0)) if !root => Ok(None),
            (None, Some(children @ 1..)) => Ok(Some(children as usize)),
            _ => Err(stored()),
        }
    }
    fn skip(&mut self, ty: u8, depth: usize, field: bool) -> Result<(), ProtocolError> {
        if depth > MAX_DEPTH {
            return Err(limit());
        }
        match ty {
            1 | 2 => {
                if !field {
                    // Parquet 60.1.0's generic skip consumes no bytes for
                    // collection booleans. Reject them so both parsers reach
                    // the same later fields, including schema child counts.
                    return Err(stored());
                }
            }
            3 => {
                self.take(1)?;
            }
            4 => {
                i16::try_from(self.integer()?).map_err(|_| stored())?;
            }
            5 => {
                self.i32()?;
            }
            6 => {
                self.integer()?;
            }
            7 => {
                self.take(8)?;
            }
            8 => {
                let n = self.varint()?;
                let n = self.count(n)?;
                self.take(n)?;
            }
            9 | 10 => {
                let (element, count) = self.list()?;
                for _ in 0..count {
                    self.skip(element, depth + 1, false)?;
                }
            }
            11 => {
                let n = self.varint()?;
                let count = self.count(n)?;
                if count > 0 {
                    let types = self.byte()?;
                    if count > self.bytes.len() / 2 {
                        return Err(stored());
                    }
                    for _ in 0..count {
                        self.skip(types >> 4, depth + 1, false)?;
                        self.skip(types & 15, depth + 1, false)?;
                    }
                }
            }
            12 => {
                let mut last = 0;
                while let Some((_, ty)) = self.field(&mut last)? {
                    self.skip(ty, depth + 1, true)?;
                }
            }
            _ => return Err(stored()),
        }
        Ok(())
    }
}
