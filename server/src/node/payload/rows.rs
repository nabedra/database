use crate::{
    engine::{compare_rows, matches_filter},
    node::{
        job::{
            JobEnvelope, JobError, JobResult, MAX_INTERNAL_ROW_BYTES, ResultEnvelope, Task,
            row_payload_bound, validate_get_rows,
        },
        spool::{SpoolOperation, SpoolPayload, SpoolWriter},
    },
    protocol::{self, ColumnType, ErrorCode, Row, RowMode, Scalar, TableDescriptor},
    snapshot,
};
use serde::{
    Deserialize, Deserializer,
    de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor},
};
use std::{
    fmt,
    io::{self, BufRead, BufReader, BufWriter, Write},
};

const NUMERIC_BYTES: usize = 128;
fn invalid() -> JobError {
    JobError {
        code: ErrorCode::ValidationError,
        message: "invalid row payload".into(),
    }
}
fn check(ok: bool) -> Result<(), JobError> {
    if ok { Ok(()) } else { Err(invalid()) }
}

// Validate constructed envelopes before any schema indexing or row comparison.
fn bounds(result: &ResultEnvelope, job: &JobEnvelope) -> Result<(usize, usize), JobError> {
    result.validate_for(job).map_err(|_| invalid())?;
    match (&job.task, &result.result) {
        (
            Task::Get { .. },
            JobResult::Get {
                found,
                source_payload_bytes,
                ..
            },
        ) => {
            let count = usize::from(*found);
            Ok((count, row_payload_bound(job, count, *source_payload_bytes)))
        }
        (
            Task::Collect { .. },
            JobResult::Collect {
                matched_rows,
                source_payload_bytes,
                ..
            },
        ) => {
            let count = *matched_rows as usize;
            Ok((count, row_payload_bound(job, count, *source_payload_bytes)))
        }
        _ => Err(invalid()),
    }
}
pub(crate) fn validate(
    rows: &[Row],
    result: &ResultEnvelope,
    job: &JobEnvelope,
) -> Result<(), JobError> {
    let (count, bytes) = bounds(result, job)?;
    let table = job.retained_rows_table();
    validate_decoded(rows, result, job, &table, count, bytes)
}

fn validate_decoded(
    rows: &[Row],
    result: &ResultEnvelope,
    job: &JobEnvelope,
    table: &TableDescriptor,
    count: usize,
    bytes: usize,
) -> Result<(), JobError> {
    check(rows.len() == count)?;
    let payload = snapshot::validate_rows(table, rows).map_err(|_| invalid())?;
    check(payload <= bytes)?;
    match &job.task {
        Task::Get { .. } => {
            validate_get_rows(result, job, rows).map_err(|_| invalid())?;
        }
        Task::Collect { query, .. } => {
            // The worker filters full rows before projection. Recheck
            // the predicate when all its columns survived projection.
            if query
                .filter
                .as_ref()
                .is_some_and(|filter| filter.validate(&table.schema).is_ok())
            {
                check(rows.iter().all(|r| matches_filter(query, r)))?;
            }
            check(
                rows.windows(2)
                    .all(|pair| compare_rows(table, query, &pair[0], &pair[1]).is_le()),
            )?;
        }
        _ => return Err(invalid()),
    }
    Ok(())
}

/// Decode a borrowed immutable spool for a matching validated Get/Collect.
/// Get returns a complete row. Collect returns bounded ordered candidates
/// with the key and sort columns needed to finish reduction.
pub fn decode_rows(
    payload: &SpoolPayload,
    result: &ResultEnvelope,
    job: &JobEnvelope,
) -> Result<Vec<Row>, JobError> {
    let (count, bytes) = bounds(result, job)?;
    let table = job.retained_rows_table();
    check(payload.len() <= MAX_INTERNAL_ROW_BYTES as u64)?;
    guard(
        BufReader::new(payload.open().map_err(|_| invalid())?),
        &table,
        count,
        bytes,
    )?;
    let mut decoder = serde_json::Deserializer::from_reader(BufReader::new(
        payload.open().map_err(|_| invalid())?,
    ));
    let rows = RowsSeed {
        table: &table,
        count,
    }
    .deserialize(&mut decoder)
    .map_err(|_| invalid())?;
    decoder.end().map_err(|_| invalid())?;
    validate_decoded(&rows, result, job, &table, count, bytes)?;
    Ok(rows)
}

/// Validate first, then serialize directly into a capped spool. The operation's
/// scratch quotas may reject capacity; they do not change the wire-size bound.
pub fn encode_rows(
    operation: &SpoolOperation,
    rows: &[Row],
    result: &ResultEnvelope,
    job: &JobEnvelope,
) -> Result<SpoolPayload, JobError> {
    validate(rows, result, job)?;
    let mut sink = BufWriter::with_capacity(
        64 * 1024,
        Sink(
            operation
                .writer(MAX_INTERNAL_ROW_BYTES as u64)
                .map_err(|_| invalid())?,
        ),
    );
    serde_json::to_writer(&mut sink, rows).map_err(|_| invalid())?;
    sink.into_inner()
        .map_err(|_| invalid())?
        .0
        .finish()
        .map_err(|_| invalid())
}
pub(super) struct Sink(pub(super) SpoolWriter);
impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        for chunk in bytes.chunks(64 * 1024) {
            self.0
                .append(chunk)
                .map_err(|_| io::Error::other("row payload write failed"))?;
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct RowsSeed<'a> {
    table: &'a TableDescriptor,
    count: usize,
}
impl<'de> DeserializeSeed<'de> for RowsSeed<'_> {
    type Value = Vec<Row>;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_seq(self)
    }
}
impl<'de> Visitor<'de> for RowsSeed<'_> {
    type Value = Vec<Row>;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("row array")
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut rows = Vec::new();
        // RowSeed checks admission before constructing the next map.
        while let Some(row) = seq.next_element_seed(RowSeed {
            table: self.table,
            admitted: rows.len() < self.count,
        })? {
            rows.push(row);
        }
        if rows.len() != self.count {
            return Err(de::Error::custom("row count"));
        }
        Ok(rows)
    }
}
struct RowSeed<'a> {
    table: &'a TableDescriptor,
    admitted: bool,
}
impl<'de> DeserializeSeed<'de> for RowSeed<'_> {
    type Value = Row;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Row, D::Error> {
        if !self.admitted {
            return Err(de::Error::custom("surplus row"));
        }
        d.deserialize_map(self)
    }
}
impl<'de> Visitor<'de> for RowSeed<'_> {
    type Value = Row;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("complete row object")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Row, A::Error> {
        let mut row = Row::new();
        while let Some(key) = map.next_key::<String>()? {
            let ty = self
                .table
                .schema
                .get(&key)
                .ok_or_else(|| de::Error::custom("unknown field"))?;
            if row.contains_key(&key) {
                return Err(de::Error::custom("duplicate field"));
            }
            let value = map.next_value_seed(ScalarSeed {
                ty,
                nullable: self.table.nullable_columns.contains(&key),
            })?;
            row.insert(key, value);
        }
        protocol::validate_row(&row, self.table, RowMode::Complete)
            .map_err(|_| de::Error::custom("invalid row"))?;
        Ok(row)
    }
}
struct ScalarSeed<'a> {
    ty: &'a ColumnType,
    nullable: bool,
}
impl<'de> DeserializeSeed<'de> for ScalarSeed<'_> {
    type Value = Scalar;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Scalar, D::Error> {
        if *self.ty == ColumnType::Utf8 {
            return match Option::<String>::deserialize(d)? {
                Some(value) => Ok(Scalar::Utf8(value)),
                None if self.nullable => Ok(Scalar::Null),
                None => Err(de::Error::custom("required scalar")),
            };
        }
        // Guard has already excluded strings/containers and bounded every number.
        let value = Scalar::deserialize(d)?;
        if self.nullable && matches!(value, Scalar::Null) {
            return Ok(value);
        }
        // JSON has no number for these, and a row has.
        if let (ColumnType::Float64 | ColumnType::Float32, Scalar::Utf8(word)) = (self.ty, &value)
            && let Some(float) = nabedra_protocol::values::parse_float_word(word)
        {
            return Ok(Scalar::Float64(float));
        }
        protocol::validate_scalar(&value, self.ty).map_err(|_| de::Error::custom("scalar type"))?;
        Ok(value)
    }
}

// Fixed shallow grammar resource scan, not a general JSON parser. Serde remains
// syntax/Unicode authority. No value strings, raw scalar copies or tree survive.
struct Guard<R> {
    reader: R,
    used: usize,
    budget: usize,
}
impl<R: BufRead> Guard<R> {
    fn peek(&mut self) -> Result<Option<u8>, JobError> {
        Ok(self
            .reader
            .fill_buf()
            .map_err(|_| invalid())?
            .first()
            .copied())
    }
    fn byte(&mut self) -> Result<u8, JobError> {
        let b = self.peek()?.ok_or_else(invalid)?;
        self.reader.consume(1);
        Ok(b)
    }
    fn ws(&mut self) -> Result<(), JobError> {
        while self
            .peek()?
            .is_some_and(|b| matches!(b, b' ' | b'\n' | b'\r' | b'\t'))
        {
            self.byte()?;
        }
        Ok(())
    }
    fn expect(&mut self, b: u8) -> Result<(), JobError> {
        self.ws()?;
        check(self.byte()? == b)
    }
    fn charge(&mut self, n: usize) -> Result<(), JobError> {
        self.used = self.used.checked_add(n).ok_or_else(invalid)?;
        check(self.used <= self.budget)
    }
    fn hex(&mut self) -> Result<u16, JobError> {
        let mut n = 0;
        for _ in 0..4 {
            let b = self.byte()?;
            let v = match b {
                b'0'..=b'9' => b - b'0',
                b'a'..=b'f' => b - b'a' + 10,
                b'A'..=b'F' => b - b'A' + 10,
                _ => return Err(invalid()),
            };
            n = n * 16 + u16::from(v);
        }
        Ok(n)
    }
    /// A list or a record, whose syntax and types are checked when its text is read.
    fn container(&mut self) -> Result<(), JobError> {
        let mut depth = 0;
        loop {
            if self.peek()? == Some(b'"') {
                let (mut used, budget) = (self.used, self.budget);
                self.string(|_| {
                    used += 1;
                    check(used <= budget)
                })?;
                self.used = used;
                continue;
            }
            self.charge(1)?;
            match self.byte()? {
                b'[' | b'{' => {
                    depth += 1;
                    check(depth <= 2 * nabedra_protocol::types::MAX_TYPE_DEPTH)?;
                }
                b']' | b'}' => depth -= 1,
                _ => {}
            }
            if depth == 0 {
                return Ok(());
            }
        }
    }
    // Emits decoded bytes as they arrive. Key matching uses bounded schema
    // candidate flags rather than retaining any spelling of the key token.
    fn string(&mut self, mut emit: impl FnMut(u8) -> Result<(), JobError>) -> Result<(), JobError> {
        check(self.byte()? == b'"')?;
        loop {
            match self.byte()? {
                b'"' => return Ok(()),
                b'\\' => match self.byte()? {
                    b'u' => {
                        let first = self.hex()?;
                        let cp = if (0xd800..=0xdbff).contains(&first) {
                            check(self.byte()? == b'\\' && self.byte()? == b'u')?;
                            let low = self.hex()?;
                            check((0xdc00..=0xdfff).contains(&low))?;
                            0x10000
                                + ((u32::from(first) - 0xd800) << 10)
                                + (u32::from(low) - 0xdc00)
                        } else {
                            u32::from(first)
                        };
                        let c = char::from_u32(cp).ok_or_else(invalid)?;
                        let mut buf = [0; 4];
                        for b in c.encode_utf8(&mut buf).bytes() {
                            emit(b)?;
                        }
                    }
                    b'"' => emit(b'"')?,
                    b'\\' => emit(b'\\')?,
                    b'/' => emit(b'/')?,
                    b'b' => emit(8)?,
                    b'f' => emit(12)?,
                    b'n' => emit(10)?,
                    b'r' => emit(13)?,
                    b't' => emit(9)?,
                    _ => return Err(invalid()),
                },
                0..=31 => return Err(invalid()),
                b => emit(b)?,
            }
        }
    }
}
fn guard<R: BufRead>(
    reader: R,
    table: &TableDescriptor,
    count: usize,
    budget: usize,
) -> Result<(), JobError> {
    // The budget counts values as a file keeps them. Most of the newer types are longer as text, and a
    // record repeats its names.
    let nested = |ty: &ColumnType| matches!(ty, ColumnType::List(_) | ColumnType::Record(_));
    let budget = if table.schema.values().any(nested) {
        MAX_INTERNAL_ROW_BYTES
    } else if table.schema.values().any(|ty| ty.legacy_name().is_none()) {
        budget.saturating_mul(16)
    } else {
        budget
    };
    let mut g = Guard {
        reader,
        used: 0,
        budget,
    };
    g.expect(b'[')?;
    g.ws()?;
    let overhead = 8 + table.schema.keys().map(|k| 8 + k.len()).sum::<usize>();
    let mut rows = 0;
    if g.peek()? != Some(b']') {
        loop {
            check(rows < count)?;
            rows += 1;
            g.charge(overhead)?;
            g.expect(b'{')?;
            g.ws()?;
            let mut fields = 0;
            if g.peek()? != Some(b'}') {
                loop {
                    check(fields < table.schema.len())?;
                    fields += 1;
                    g.ws()?;
                    let mut candidates = vec![true; table.schema.len()];
                    let mut pos = 0;
                    g.string(|b| {
                        check(pos < 64)?;
                        for ((name, _), candidate) in table.schema.iter().zip(&mut candidates) {
                            *candidate &= name.as_bytes().get(pos) == Some(&b);
                        }
                        pos += 1;
                        Ok(())
                    })?;
                    let (name, ty) = table
                        .schema
                        .iter()
                        .zip(candidates)
                        .find(|((name, _), yes)| *yes && name.len() == pos)
                        .map(|(column, _)| column)
                        .ok_or_else(invalid)?;
                    g.expect(b':')?;
                    g.ws()?;
                    match g.peek()?.ok_or_else(invalid)? {
                        b'"' => {
                            check(!matches!(ty, ColumnType::Int64 | ColumnType::Bool))?;
                            let mut used = g.used;
                            let cap = g.budget;
                            g.string(|_| {
                                used = used.checked_add(1).ok_or_else(invalid)?;
                                check(used <= cap)
                            })?;
                            g.used = used;
                        }
                        b'n' => {
                            check(table.nullable_columns.contains(name))?;
                            for byte in b"null" {
                                check(g.byte()? == *byte)?;
                            }
                        }
                        b't' | b'f' => {
                            g.charge(1)?;
                            let word: &[u8] = if g.peek()? == Some(b't') {
                                b"true"
                            } else {
                                b"false"
                            };
                            for b in word {
                                check(g.byte()? == *b)?;
                            }
                        }
                        b'-' | b'0'..=b'9' => {
                            g.charge(8)?;
                            let mut n = 0;
                            while g.peek()?.is_some_and(|b| {
                                matches!(b, b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
                            }) {
                                check(n < NUMERIC_BYTES)?;
                                g.byte()?;
                                n += 1;
                            }
                        }
                        b'[' | b'{' if nested(ty) => g.container()?,
                        _ => return Err(invalid()),
                    }
                    g.ws()?;
                    if g.peek()? != Some(b',') {
                        break;
                    }
                    g.byte()?;
                }
            }
            g.expect(b'}')?;
            g.ws()?;
            if g.peek()? != Some(b',') {
                break;
            }
            g.byte()?;
        }
    }
    g.expect(b']')?;
    g.ws()?;
    check(g.peek()?.is_none() && rows == count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn nullable_transport_accepts_null_and_rejects_a_null_primary_key() {
        let table: TableDescriptor = serde_json::from_str(
            r#"{
            "id":"00000000-0000-0000-0000-000000000006","name":"items",
            "schema":{"id":"int64","score":"int64","text":"utf8"},"key":"id",
            "format":"parquet","nullable_columns":["score","text"]
        }"#,
        )
        .unwrap();
        let body = br#"[{"id":1,"score":null,"text":null},{"id":2}]"#;
        assert!(guard(Cursor::new(body), &table, 2, 1024).is_ok());
        let mut decoder = serde_json::Deserializer::from_slice(body);
        let rows = RowsSeed {
            table: &table,
            count: 2,
        }
        .deserialize(&mut decoder)
        .unwrap();
        assert_eq!(rows[0]["text"], Scalar::Null);
        assert_eq!(rows[0]["score"], Scalar::Null);
        assert!(!rows[1].contains_key("text"));
        assert!(guard(Cursor::new(br#"[{"id":null}]"#), &table, 1, 1024).is_err());
    }

}
