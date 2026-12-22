//! Evaluates expressions over a file of rows, for
//! `scripts/testing/columnar_functions_against_pyspark.py`.
//!
//! `functions_compare rows.arrow cases.json results.arrow` reads an Arrow file with one batch and a
//! JSON list of expressions as the plan writes them. For case 3 it writes the columns `3`, the
//! result, and `3 error`, the message of each row that fails. For each case it prints the type of
//! the result, or the message that refused it. With `--nulls-as-zero` the empty numbers of the
//! input become 0, which the comparison has to notice. With `--names` it only lists the functions.

use std::fs::File;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Float64Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringArray,
    new_null_array,
};
use arrow_ipc::{reader::FileReader, writer::FileWriter};
use arrow_schema::{DataType, Field, Schema};
use nabedra_columnar::functions::{Expr, Literal, names, types};
use serde_json::Value;

type Failure = Box<dyn std::error::Error>;

fn main() -> Result<(), Failure> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--names") {
        names().for_each(|name| println!("{name}"));
        return Ok(());
    }
    let as_zero = args.iter().any(|arg| arg == "--nulls-as-zero");
    args.retain(|arg| !arg.starts_with("--"));
    let [rows, cases, results] = args.as_slice() else {
        return Err("usage: functions_compare rows.arrow cases.json results.arrow".into());
    };
    let mut batch = FileReader::try_new(File::open(rows)?, None)?
        .next()
        .ok_or("the file has no batch")??;
    if as_zero {
        batch = zeros_for_nulls(&batch)?;
    }
    let cases: Vec<Value> = serde_json::from_reader(File::open(cases)?)?;

    let mut fields = Vec::new();
    let mut columns = Vec::new();
    for (number, case) in cases.iter().enumerate() {
        let bound = match expression(case)?.bind(&batch.schema()) {
            Ok(bound) => bound,
            Err(error) => {
                println!("refused\t{error}");
                continue;
            }
        };
        let (values, errors) = evaluate(&bound, &batch)?;
        if values.data_type() != bound.data_type() {
            return Err(format!("case {number} promised another type").into());
        }
        let failed = errors.iter().any(|error| error.is_some());
        if !bound.is_nullable() && !failed && values.logical_null_count() > 0 {
            return Err(format!("case {number} has empty values and promised none").into());
        }
        println!("{}", types::type_name(bound.data_type()));
        fields.push(Field::new(
            format!("{number}"),
            bound.data_type().clone(),
            true,
        ));
        columns.push(values);
        fields.push(Field::new(format!("{number} error"), DataType::Utf8, true));
        columns.push(Arc::new(errors) as ArrayRef);
    }
    let out = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
    let mut writer = FileWriter::try_new(File::create(results)?, &out.schema())?;
    writer.write(&out)?;
    writer.finish()?;
    Ok(())
}

/// The whole batch at once, checked against parts of it that start in the middle of a byte of
/// null bits. When a row fails, every row by itself.
fn evaluate(
    bound: &nabedra_columnar::functions::Bound,
    batch: &RecordBatch,
) -> Result<(ArrayRef, StringArray), Failure> {
    let rows = batch.num_rows();
    if let Ok(whole) = bound.evaluate(batch) {
        let parts = [(0, 331), (331, 5), (336, rows - 336)];
        let mut pieces = Vec::new();
        for (start, count) in parts {
            pieces.push(bound.evaluate(&batch.slice(start, count))?);
        }
        let pieces: Vec<&dyn Array> = pieces.iter().map(|piece| &**piece).collect();
        let joined = arrow_select::concat::concat(&pieces)?;
        // Compared as text, because a float that isn't a number differs from itself.
        if format!("{:?}", joined.slice(300, 100)) != format!("{:?}", whole.slice(300, 100)) {
            return Err(format!("{bound:?} differs when the batch is cut").into());
        }
        return Ok((whole, StringArray::from(vec![None::<&str>; rows])));
    }
    let mut pieces = Vec::with_capacity(rows);
    let mut errors = Vec::with_capacity(rows);
    for row in 0..rows {
        match bound.evaluate(&batch.slice(row, 1)) {
            Ok(value) => {
                pieces.push(value);
                errors.push(None);
            }
            Err(error) => {
                pieces.push(new_null_array(bound.data_type(), 1));
                errors.push(Some(error.to_string()));
            }
        }
    }
    if errors.iter().all(Option::is_none) {
        return Err(format!("{bound:?} fails for the batch and for none of its rows").into());
    }
    let pieces: Vec<&dyn Array> = pieces.iter().map(|piece| &**piece).collect();
    let values = arrow_select::concat::concat(&pieces)?;
    Ok((values, StringArray::from(errors)))
}

fn zeros_for_nulls(batch: &RecordBatch) -> Result<RecordBatch, Failure> {
    let columns = batch.columns().iter().map(|column| -> ArrayRef {
        match column.data_type() {
            DataType::Int64 => {
                let values = column.as_primitive::<Int64Type>().iter();
                Arc::new(Int64Array::from_iter_values(
                    values.map(Option::unwrap_or_default),
                ))
            }
            DataType::Float64 => {
                let values = column.as_primitive::<Float64Type>().iter();
                Arc::new(Float64Array::from_iter_values(
                    values.map(Option::unwrap_or_default),
                ))
            }
            DataType::Decimal128(..) => {
                let values = column.as_primitive::<Decimal128Type>().iter();
                let values =
                    Decimal128Array::from_iter_values(values.map(Option::unwrap_or_default));
                Arc::new(values.with_data_type(column.data_type().clone()))
            }
            _ => column.clone(),
        }
    });
    Ok(RecordBatch::try_new(batch.schema(), columns.collect())?)
}

/// Reads an expression of `orm/contract/olap/PLAN.md`. Dates and timestamps are given as numbers
/// here: the days, or the microseconds, since 1970.
fn expression(json: &Value) -> Result<Expr, Failure> {
    let parts = match json {
        Value::String(text) => return Ok(Expr::Literal(Literal::Text(text.clone()))),
        Value::Number(number) => {
            let number = number.as_i64().ok_or("an option is a whole number")?;
            return Ok(Expr::Literal(Literal::Int(number)));
        }
        Value::Null => return Ok(Expr::Literal(Literal::Null(DataType::Null))),
        Value::Array(parts) => parts,
        _ => return Err(format!("{json} isn't an expression").into()),
    };
    let head = parts.first().and_then(Value::as_str).ok_or("no function")?;
    let text = || parts[1].as_str().ok_or("a literal is a text");
    let literal = match head {
        "col" => return Ok(Expr::Column(parts[1].as_u64().ok_or("a position")? as usize)),
        "text" => Literal::Text(text()?.into()),
        "int" => Literal::Int(text()?.parse()?),
        "float" => Literal::Float(match &parts[1] {
            Value::String(text) => text.parse()?,
            number => number.as_f64().ok_or("a float")?,
        }),
        "decimal" => {
            let text = text()?;
            let number = text.trim_start_matches('-');
            let scale = number.split_once('.').map_or(0, |(_, rest)| rest.len());
            let digits = number.replace('.', "").trim_start_matches('0').len();
            Literal::Decimal {
                value: text.replace('.', "").parse()?,
                digits: digits.max(scale).max(1) as u8,
                scale: scale as i8,
            }
        }
        "bool" => Literal::Bool(parts[1].as_bool().ok_or("a bool")?),
        "date" => Literal::Date(parts[1].as_i64().ok_or("days")? as i32),
        "timestamp" => Literal::Timestamp(parts[1].as_i64().ok_or("microseconds")?),
        "null" => Literal::Null(match text()? {
            "text" => DataType::Utf8,
            "int" => DataType::Int64,
            "float" => DataType::Float64,
            "bool" => DataType::Boolean,
            "date" => DataType::Date32,
            "timestamp" => types::timestamp(),
            other => return Err(format!("no empty {other} here").into()),
        }),
        function => {
            return Ok(Expr::Call {
                function: function.into(),
                args: parts[1..]
                    .iter()
                    .map(expression)
                    .collect::<Result<_, _>>()?,
            });
        }
    };
    Ok(Expr::Literal(literal))
}
