//! Parquet files that DuckDB, pandas and Spark wrote, read into the contract's types and written as a
//! result, in JSON and in Arrow. `scripts/testing/realenv/olap_types.py foreign` makes the files, each
//! with the answer it must give. `NABEDRA_PARQUET_FILES` adds a directory of larger ones.
use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use nabedra_database_server::{
    columns::{files::FileReader, result},
    protocol::ProtocolError,
};
use nabedra_protocol::check::Column;
use serde_json::Value;
use std::{fs, path::Path, path::PathBuf};

const LIMIT: usize = 1 << 30;

fn read(path: &Path) -> Result<(Vec<Column>, Vec<RecordBatch>), ProtocolError> {
    let reader = FileReader::open(fs::read(path).unwrap().into(), 1000, LIMIT)?;
    let columns = reader.columns().to_vec();
    Ok((columns, reader.collect::<Result<_, _>>()?))
}

/// Equal with floats by their bits: -0.0 isn't 0.0, and 1 is 1.0.
fn same(got: &Value, expected: &Value) -> bool {
    match (got, expected) {
        (Value::Number(got), Value::Number(expected)) if expected.is_f64() => {
            got.as_f64().map(f64::to_bits) == expected.as_f64().map(f64::to_bits)
        }
        (Value::Array(got), Value::Array(expected)) => {
            got.len() == expected.len() && got.iter().zip(expected).all(|(a, b)| same(a, b))
        }
        (Value::Object(got), Value::Object(expected)) => {
            got.len() == expected.len()
                && got
                    .iter()
                    .all(|(name, value)| expected.get(name).is_some_and(|other| same(value, other)))
        }
        _ => got == expected,
    }
}

fn files() -> Vec<PathBuf> {
    let mut places = vec![PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/data/parquet"
    ))];
    places.extend(std::env::var_os("NABEDRA_PARQUET_FILES").map(PathBuf::from));
    let mut found: Vec<_> = places
        .iter()
        .flat_map(|place| fs::read_dir(place).unwrap())
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|kind| kind == "parquet"))
        .collect();
    found.sort();
    found
}

fn name(path: &Path) -> &str {
    path.file_stem().unwrap().to_str().unwrap()
}

#[test]
fn files_of_duckdb_pandas_and_spark_give_the_values_they_were_given() {
    let mut read_files = 0;
    let mut wrong = Vec::new();
    for path in files() {
        if name(&path).starts_with("refused_") {
            continue;
        }
        let expected: Value =
            serde_json::from_slice(&fs::read(path.with_extension("json")).unwrap()).unwrap();
        let (columns, batches) = match read(&path) {
            Ok(found) => found,
            Err(error) => {
                wrong.push(format!("{}: {}", path.display(), error.message));
                continue;
            }
        };
        let answer = result::json(&columns, &batches, None, LIMIT).unwrap();
        let answer: Value = serde_json::from_slice(&answer).unwrap();
        if answer["columns"] != expected["columns"] {
            wrong.push(format!(
                "{}: {}\n    not {}",
                path.display(),
                answer["columns"],
                expected["columns"]
            ));
            continue;
        }
        for (index, column) in columns.iter().enumerate() {
            let (got, expected) = (&answer["values"][index], &expected["values"][index]);
            let (got, expected) = (got.as_array().unwrap(), expected.as_array().unwrap());
            assert_eq!(got.len(), expected.len(), "{}", path.display());
            if let Some(row) = (0..got.len()).find(|row| !same(&got[*row], &expected[*row])) {
                wrong.push(format!(
                    "{}: {} in row {row} is {}, not {}",
                    path.display(),
                    column.name,
                    got[row],
                    expected[row]
                ));
            }
        }
        let stream = result::arrow(&columns, &batches, LIMIT).unwrap();
        let again: Vec<_> = StreamReader::try_new(stream.as_slice(), None)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let again = result::json(&columns, &again, None, LIMIT).unwrap();
        assert!(
            same(&serde_json::from_slice(&again).unwrap(), &answer),
            "{}: Arrow and JSON differ",
            path.display()
        );
        read_files += 1;
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    assert!(read_files >= 9, "only {read_files} files");
}

#[test]
fn what_the_contract_has_no_type_for_is_refused_with_the_columns_name() {
    let mut refused = 0;
    for path in files() {
        let Some(kind) = name(&path).strip_prefix("refused_") else {
            continue;
        };
        let message = read(&path).expect_err(kind).message;
        let words: &[&str] = match kind {
            "zstd" => &["ZSTD", "snappy"],
            _ => &["\"odd\""],
        };
        for word in words {
            assert!(
                message.to_lowercase().contains(&word.to_lowercase()),
                "{kind}: {message}"
            );
        }
        refused += 1;
    }
    assert!(refused >= 6, "only {refused} files");
}

#[test]
fn a_result_stops_at_its_limit() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/data/parquet/duckdb.parquet"
    );
    let (columns, batches) = read(Path::new(path)).unwrap();
    for failure in [
        result::json(&columns, &batches, None, 500).unwrap_err(),
        result::arrow(&columns, &batches, 500).unwrap_err(),
    ] {
        assert!(failure.message.contains("500 bytes"), "{}", failure.message);
    }
    let error = FileReader::open(fs::read(path).unwrap().into(), 1000, 500)
        .err()
        .expect("a file larger than the limit");
    assert!(!error.message.is_empty());
}
