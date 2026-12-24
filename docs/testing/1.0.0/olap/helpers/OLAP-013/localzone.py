#!/usr/bin/env python3
"""The negative control of OLAP-013, made in a copy of the server: localzone.py COPY/server.

A file's timestamp that names no zone (Spark's INT96 and TIMESTAMP_NTZ, pandas without tz, DuckDB
TIMESTAMP) is the time in UTC. The changed server takes it as the time in the zone of the machine.
"""
import pathlib
import sys

path = pathlib.Path(sys.argv[1]) / "src/columns/files.rs"
text = path.read_text()


def replace(old, new):
    global text
    assert text.count(old) == 1, (old, text.count(old))
    text = text.replace(old, new)


replace("(DataType::Timestamp(unit, _), _) => Some(timestamps(array, *unit, column)?),",
        """(DataType::Timestamp(unit, zone), _) => {
            let read = timestamps(array, *unit, column)?;
            Some(if zone.is_none() { as_local(&read) } else { read })
        }""")
text += """
fn as_local(array: &ArrayRef) -> ArrayRef {
    let array = array
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("microseconds");
    let shifted: TimestampMicrosecondArray = array.unary(|value| {
        let seconds = value.div_euclid(1_000_000) as libc::time_t;
        // SAFETY: both point to values that live through the call.
        let mut parts: libc::tm = unsafe { std::mem::zeroed() };
        unsafe { libc::localtime_r(&seconds, &mut parts) };
        value - (parts.tm_gmtoff as i64) * 1_000_000
    });
    Arc::new(shifted.with_data_type(data_type(&ColumnType::Timestamp)))
}
"""
path.write_text(text)
