use nabedra_database_server::{
    columns::{files::FileReader, unpack},
    engine::count_text,
    protocol::{MAX_BODY_BYTES, parse_request},
    storage::{ClusterCatalog, StorageError},
};
use nabedra_protocol::plan_query::PlanText;
use std::{io::Read, panic, sync::Once};

/// Returns `accept` or `reject`.
pub fn fuzz_olap_operation(data: &[u8]) -> String {
    let Ok(request) = parse_request(data) else {
        return "reject".to_owned();
    };
    let encoded = serde_json::to_vec(&request).expect("decoded operation serializes");
    // Canonical UUIDs or numbers can make the encoding larger than the input.
    if encoded.len() <= MAX_BODY_BYTES {
        let round_trip = parse_request(&encoded).expect("encoded operation decodes");
        assert_eq!(round_trip, request);
    }
    "accept".to_owned()
}

/// Returns `accept` or `reject`.
pub fn fuzz_olap_plan(data: &[u8]) -> String {
    let Some(plan) = std::str::from_utf8(data)
        .ok()
        .and_then(|text| PlanText::parse(text).ok())
    else {
        return "reject".to_owned();
    };
    let _ = plan.plan().check_oltp();
    let passed_on = serde_json::to_string(&plan).expect("a plan is its own text");
    let again = PlanText::parse(&passed_on).expect("the text of a plan is a plan");
    // As text, because a NaN in a plan is not equal to itself.
    assert_eq!(format!("{:?}", again.plan()), format!("{:?}", plan.plan()));
    "accept".to_owned()
}

/// Returns `accept`, `accept, too large to re-encode` or `reject`.
pub fn fuzz_olap_catalog(data: &[u8]) -> String {
    let Ok(catalog) = ClusterCatalog::decode(data) else {
        return "reject".to_owned();
    };
    match catalog.encode() {
        Ok(encoded) => {
            assert_eq!(
                ClusterCatalog::decode(&encoded).expect("encoded catalog decodes"),
                catalog,
            );
            "accept".to_owned()
        }
        // The canonical representation can be larger than the input.
        Err(StorageError::LimitExceeded) => "accept, too large to re-encode".to_owned(),
        Err(error) => panic!("decoded catalog failed validation on encode: {error:?}"),
    }
}

/// What a compressed file is read to at most.
const UNPACKED_BYTES: usize = 4 << 20;

/// A page of a known size and a file that is read piece by piece have the same bytes.
fn unpacked(whole: Option<Vec<u8>>, pieces: impl Read) -> String {
    let mut bytes = Vec::new();
    let ended = pieces.take(UNPACKED_BYTES as u64).read_to_end(&mut bytes);
    if bytes.len() == UNPACKED_BYTES {
        return "larger than what is read here".to_owned();
    }
    match ended {
        Ok(_) => {
            assert!(whole.is_some_and(|whole| whole == bytes));
            format!("{} bytes", bytes.len())
        }
        Err(_) => "reject".to_owned(),
    }
}

fn length(pieces: impl Read) -> usize {
    let mut bytes = Vec::new();
    let _ = pieces.take(UNPACKED_BYTES as u64).read_to_end(&mut bytes);
    bytes.len()
}

/// Returns the number of bytes or `reject`.
pub fn fuzz_olap_gzip(data: &[u8]) -> String {
    let expected = length(unpack::gzip_stream(data));
    let short = expected
        .checked_sub(1)
        .and_then(|less| unpack::gzip(data, less));
    assert!(short.is_none(), "it holds more than it was asked for");
    unpacked(unpack::gzip(data, expected), unpack::gzip_stream(data))
}

/// Returns the number of bytes or `reject`.
pub fn fuzz_olap_zstd(data: &[u8]) -> String {
    let expected = length(unpack::zstd_stream(data));
    let short = expected
        .checked_sub(1)
        .and_then(|less| unpack::zstd(data, less));
    assert!(short.is_none(), "it holds more than it was asked for");
    unpacked(unpack::zstd(data, expected), unpack::zstd_stream(data))
}

/// Returns `accept` or `reject`. The first two bytes are the size that the page says it has.
pub fn fuzz_olap_snappy(data: &[u8]) -> String {
    let Some((size, data)) = data.split_first_chunk::<2>() else {
        return "reject".to_owned();
    };
    let expected = usize::from(u16::from_le_bytes(*size));
    match unpack::snappy(data, expected) {
        Some(bytes) => {
            assert_eq!(bytes.len(), expected);
            "accept".to_owned()
        }
        None => "reject".to_owned(),
    }
}

/// The Parquet crate panics at some damaged files, which the reader gives as an error. libFuzzer would
/// stop at the panic itself.
fn let_the_reader_catch_panics() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let before = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            let of_a_crate = |at: &panic::Location| at.file().contains("/registry/src/");
            if !info.location().is_some_and(of_a_crate) {
                before(info);
            }
        }));
    });
}

/// Returns the number of rows and columns, or `reject`.
pub fn fuzz_olap_parquet(data: &[u8]) -> String {
    let_the_reader_catch_panics();
    let Ok(reader) = FileReader::open(data.to_vec().into(), 1024) else {
        return "reject".to_owned();
    };
    let (columns, mut rows) = (reader.columns().len(), 0);
    for batch in reader {
        let Ok(batch) = batch else {
            return "reject".to_owned();
        };
        assert_eq!(batch.num_columns(), columns);
        rows += batch.num_rows();
        // A page can say that it has very many rows with the same value.
        if rows > 1 << 20 {
            return "more rows than are read here".to_owned();
        }
    }
    format!("{rows} rows, {columns} columns")
}

fn text(data: &[u8], json: bool) -> String {
    let Ok(Some((rows, bad))) = count_text(data, json, 1) else {
        return "reject".to_owned();
    };
    // Parts of a file have the same rows, or it is noticed that rows don't start where they do.
    for parts in [2, 5] {
        if let Ok(Some(found)) = count_text(data, json, parts) {
            assert_eq!(found, (rows, bad), "in {parts} parts");
        }
    }
    format!("{rows} rows, {bad} bad")
}

/// Returns the number of rows, or `reject`.
pub fn fuzz_olap_csv(data: &[u8]) -> String {
    text(data, false)
}

/// Returns the number of rows, or `reject`.
pub fn fuzz_olap_json(data: &[u8]) -> String {
    text(data, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reaches_olap_decoders() {
        assert!(parse_request(include_bytes!("../corpus/olap_operation/list.json")).is_ok());
        assert!(
            parse_request(include_bytes!(
                "../corpus/olap_operation/duplicate-field.json"
            ))
            .is_err()
        );

        let plan = |bytes: &[u8]| PlanText::parse(std::str::from_utf8(bytes).unwrap());
        assert!(plan(include_bytes!("../corpus/olap_plan/comparison.json")).is_ok());
        assert!(plan(include_bytes!("../corpus/olap_plan/too-deep.json")).is_err());

        // Format 6 is the only catalog format; older roots are refused.
        let catalog =
            ClusterCatalog::decode(include_bytes!("../corpus/olap_catalog/v6-empty.json")).unwrap();
        assert_eq!(catalog.format_version, 6);
        assert!(
            ClusterCatalog::decode(include_bytes!(
                "../corpus/olap_catalog/v6-partitioned-table.json"
            ))
            .is_ok()
        );
        assert!(
            ClusterCatalog::decode(include_bytes!(
                "../corpus/olap_catalog/v6-indexed-head.json"
            ))
            .is_ok()
        );
        assert_eq!(
            ClusterCatalog::decode(include_bytes!("../corpus/olap_catalog/v3-empty.json")),
            Err(StorageError::UnsupportedCatalog)
        );
        assert_eq!(
            ClusterCatalog::decode(include_bytes!("../corpus/olap_catalog/v5-owned.json")),
            Err(StorageError::UnsupportedCatalog)
        );
        assert!(
            ClusterCatalog::decode(include_bytes!("../corpus/olap_catalog/absent-head.json"))
                .is_err()
        );
        assert!(
            ClusterCatalog::decode(include_bytes!("../corpus/olap_catalog/partition-gap.json"))
                .is_err()
        );
    }
}
