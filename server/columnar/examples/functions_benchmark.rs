//! Times the filter and the multiplication that `scripts/testing/columnar_functions_speed.py`
//! compares with DuckDB on one thread.
//!
//! `functions_benchmark rows.arrow` reads an Arrow file with the columns `a` (int), `b` (text),
//! `price` (decimal(10,2)) and `quantity` (int), and evaluates it 8,192 rows at a time.

// It measures the time of this process.
#![allow(clippy::disallowed_methods)]

use std::fs::File;
use std::hint::black_box;
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_ipc::reader::FileReader;
use nabedra_columnar::functions::{Expr, Literal};

type Failure = Box<dyn std::error::Error>;

fn call(function: &str, args: Vec<Expr>) -> Expr {
    Expr::Call {
        function: function.into(),
        args,
    }
}

fn main() -> Result<(), Failure> {
    let path = std::env::args()
        .nth(1)
        .ok_or("usage: functions_benchmark rows.arrow")?;
    let mut batches: Vec<RecordBatch> = Vec::new();
    for batch in FileReader::try_new(File::open(path)?, None)? {
        let batch = batch?;
        for start in (0..batch.num_rows()).step_by(8192) {
            batches.push(batch.slice(start, 8192.min(batch.num_rows() - start)));
        }
    }
    let schema = batches.first().ok_or("no rows")?.schema();
    let filter = call(
        "and",
        vec![
            call(
                "gt",
                vec![Expr::Column(0), Expr::Literal(Literal::Int(500_000))],
            ),
            call(
                "eq",
                vec![Expr::Column(1), Expr::Literal(Literal::Text("y".into()))],
            ),
        ],
    )
    .bind(&schema)?;
    let product = call("mul", vec![Expr::Column(2), Expr::Column(3)]).bind(&schema)?;

    for _ in 0..7 {
        let start = Instant::now();
        let mut kept = 0;
        for batch in &batches {
            kept += black_box(filter.matches(batch)?).count_set_bits();
        }
        println!("filter\t{}\t{kept}", start.elapsed().as_secs_f64());
        let start = Instant::now();
        for batch in &batches {
            black_box(product.evaluate(batch)?);
        }
        println!("product\t{}\t0", start.elapsed().as_secs_f64());
    }
    Ok(())
}
