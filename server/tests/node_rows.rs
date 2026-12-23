#![allow(clippy::disallowed_methods)] // integration tests drive real processes and real time; the phase 7 seam covers server/src
use nabedra_database_server::{
    node::{
        job::{JobEnvelope, ResultEnvelope},
        payload::{decode_rows, encode_rows},
        spool::{Spool, SpoolLimits, SpoolOperation, SpoolPayload},
    },
    protocol::{Row, Scalar},
};
use serde_json::json;
struct Scratch {
    parent: std::path::PathBuf,
    spool: Option<Spool>,
}
impl Scratch {
    fn new() -> Self {
        let parent = std::env::temp_dir().join(format!("nabedra-rows-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&parent).unwrap();
        let spool = Spool::new(&parent, SpoolLimits::new(100 * 1024 * 1024, 8).unwrap()).unwrap();
        Self {
            parent,
            spool: Some(spool),
        }
    }
    fn op(&self) -> SpoolOperation {
        self.spool
            .as_ref()
            .unwrap()
            .operation(SpoolLimits::new(100 * 1024 * 1024, 8).unwrap())
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        drop(self.spool.take());
        std::fs::remove_dir(&self.parent).unwrap();
    }
}
fn controls(count: u64, bytes: u64) -> (JobEnvelope, ResultEnvelope) {
    let file = json!({"kind":"legacy","payload":{"object":"tables/00000000-0000-0000-0000-000000000006/00000000-0000-0000-0000-000000000007.parquet","row_count":count.max(1)}});
    let task = json!({"kind":"get","payload":{"file":file,"key":1}});
    let j = json!({"version":1,"cluster_id":"00000000-0000-0000-0000-000000000001","operation_id":"00000000-0000-0000-0000-000000000002","job_id":"00000000-0000-0000-0000-000000000003","attempt_id":"00000000-0000-0000-0000-000000000004","request_digest":"a".repeat(64),"snapshot":{"catalog_revision":2,"catalog_commit_id":"00000000-0000-0000-0000-000000000005","catalog_etag":"token"},"ordinal":0,"table":{"id":"00000000-0000-0000-0000-000000000006","name":"items","columns":[["id", "int"], ["score", "float"], ["text", "text"], ["ok", "bool"]],"key":"id","format":"parquet"},"task":task});
    let mut r = j.clone();
    r.as_object_mut().unwrap().remove("table");
    r.as_object_mut().unwrap().remove("task");
    r["result"] = json!({"kind":"get","payload":{"source_rows":1,"source_payload_bytes":bytes,"found":count!=0}});
    (
        serde_json::from_value(j).unwrap(),
        serde_json::from_value(r).unwrap(),
    )
}
fn raw(op: &SpoolOperation, text: &str) -> SpoolPayload {
    let mut w = op.writer(50 * 1024 * 1024).unwrap();
    for c in text.as_bytes().chunks(65536) {
        w.append(c).unwrap();
    }
    w.finish().unwrap()
}
#[test]
fn a_row_or_none_comes_back_the_same() {
    let s = Scratch::new();
    let op = s.op();
    let (j, r) = controls(1, 1024);
    let p = raw(
        &op,
        r#"[{"id":1,"score":-0.0,"text":"a\u0000\ud83d\ude00","ok":true}]"#,
    );
    let rows = decode_rows(&p, &r, &j).unwrap();
    assert_eq!(rows.len(), 1);
    assert!(matches!(rows[0]["score"],Scalar::Float64(v) if v.to_bits()==(-0.0f64).to_bits()));
    let out = encode_rows(&op, &rows, &r, &j).unwrap();
    assert_eq!(decode_rows(&out, &r, &j).unwrap(), rows);
    let (j, r) = controls(0, 1024);
    assert!(decode_rows(&raw(&op, "[]"), &r, &j).unwrap().is_empty());
}
#[test]
fn malformed_and_semantically_invalid_rows_fail() {
    let s = Scratch::new();
    let op = s.op();
    let (j, r) = controls(1, 1024);
    for text in [
        r#"[{"id":1,"id":1,"score":0.0,"text":"","ok":true}]"#,
        r#"[{"id":1,"score":0.0,"text":"","ok":true,"extra":0}]"#,
        r#"[{"id":1}]"#,
        r#"[{"id":1,"score":{},"text":"","ok":true}]"#,
        r#"[{"id":1,"score":0,"text":"","ok":true}]"#,
        r#"[{"id":1.0,"score":0.0,"text":"","ok":true}]"#,
        r#"[{"id":9223372036854775808,"score":0.0,"text":"","ok":true}]"#,
        r#"[{"id":1,"score":1e999,"text":"","ok":true}]"#,
        r#"[{"id":2,"score":0.0,"text":"","ok":true}]"#,
        r#"[{"id":1,"score":[],"text":"","ok":true}]"#,
        r#"[{"id":1,"score":{"$serde_json::private::Number":"0.0"},"text":"","ok":true}]"#,
        r#"[{"id":1,"score":1e+,"text":"","ok":true}]"#,
        r#"[{"id":1,"score":0.0,"text":"\ud800","ok":true}]"#,
        r#"[{"id":1,"score":0.0,"text":"","ok":1}]"#,
        r#"[{"id":1,"score":0.0,"text":"","ok":true}] null"#,
        r#"[{"id":1,"score":0.0,"text":"","ok":true}]x"#,
        "[] null",
        "[",
        "[null]",
        r#"[{"id":1,"score":null,"text":"","ok":true}]"#,
    ] {
        let error = decode_rows(&raw(&op, text), &r, &j).unwrap_err();
        assert_eq!(error.message, "invalid row payload");
    }
    let row: Row = serde_json::from_str(r#"{"id":1,"score":0.0,"text":"","ok":true}"#).unwrap();
    let (j, r) = controls(1, 8);
    assert!(encode_rows(&op, &[row], &r, &j).is_err());
}
#[test]
fn numeric_token_bound_and_large_escaped_get() {
    let s = Scratch::new();
    let op = s.op();
    let (j, r) = controls(1, 4 * 1024 * 1024);
    for (n, ok) in [(128, true), (129, false)] {
        let token = format!("0.{}", "0".repeat(n - 2));
        let text = format!(r#"[{{"id":1,"score":{token},"text":"","ok":true}}]"#);
        assert_eq!(decode_rows(&raw(&op, &text), &r, &j).is_ok(), ok);
    }
    let rows = vec![
        [
            ("id".into(), Scalar::Int64(1)),
            ("score".into(), Scalar::Float64(0.0)),
            ("text".into(), Scalar::Utf8("\0".repeat(3 * 1024 * 1024))),
            ("ok".into(), Scalar::Bool(true)),
        ]
        .into_iter()
        .collect(),
    ];
    let p = encode_rows(&op, &rows, &r, &j).unwrap();
    assert!(p.len() > 16 * 1024 * 1024);
    assert_eq!(decode_rows(&p, &r, &j).unwrap(), rows);
}

#[test]
fn the_controls_of_a_row_are_checked() {
    let s = Scratch::new();
    let op = s.op();
    // Exact logical accounting is 8 + four cell names/headers + values.
    let exact = 8 + (8 + 2 + 8) + (8 + 5 + 8) + (8 + 4) + (8 + 2 + 1);
    let (get, mut result) = controls(1, exact);
    let text = r#"[{"ok":true,"text":"","score":-0.0,"\u0069d":1}]"#;
    assert!(decode_rows(&raw(&op, text), &result, &get).is_ok());
    if let nabedra_database_server::node::job::JobResult::Get {
        source_payload_bytes,
        ..
    } = &mut result.result
    {
        *source_payload_bytes -= 1;
    }
    assert!(decode_rows(&raw(&op, text), &result, &get).is_err());
}
