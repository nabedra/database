use nabedra_database_server::{
    protocol::{MAX_BODY_BYTES, parse_request},
    storage::{ClusterCatalog, StorageError},
};
use nabedra_protocol::plan_query::PlanText;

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
