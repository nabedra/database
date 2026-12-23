//! Tables and rows on the wire, as `orm/contract/olap/PLAN.md` describes them: ordered `columns` with
//! their types, and values by column.
use crate::{
    protocol::{
        AddColumnPayload, BatchPayload, ColumnId, CreatePayload, MAX_BATCH_ROWS,
        MAX_SCHEMA_COLUMNS, ProtocolError, Row, Scalar, TableDescriptor, TableFormat, invalid,
        limit,
    },
    schema::Schema,
    types::Typed,
    values::JsonCursor,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

/// Ordered names and types, as in `[["id", "text"], ["price", "decimal(10,2)?"]]`.
type Columns = Vec<(String, String)>;

fn columns_from(columns: Columns) -> Result<(Schema, BTreeSet<String>), ProtocolError> {
    if columns.len() > MAX_SCHEMA_COLUMNS {
        return Err(invalid(format!(
            "a table has {MAX_SCHEMA_COLUMNS} columns at most, and this one has {}",
            columns.len()
        )));
    }
    let mut schema = Schema::default();
    let mut nullable_columns = BTreeSet::new();
    for (name, ty) in columns {
        let column = column_type(&name, &ty)?;
        if column.nullable {
            nullable_columns.insert(name.clone());
        }
        if schema.insert(name.clone(), column.ty).is_some() {
            return Err(invalid(format!("the table has two columns \"{name}\"")));
        }
    }
    Ok((schema, nullable_columns))
}

fn column_type(name: &str, ty: &str) -> Result<Typed, ProtocolError> {
    Typed::parse(ty).map_err(|error| {
        invalid(format!(
            "column \"{}\": {error}",
            crate::types::shorten(name)
        ))
    })
}

fn columns_of(schema: &Schema, nullable: &BTreeSet<String>) -> Vec<(String, Typed)> {
    schema
        .iter()
        .map(|(name, ty)| (name.clone(), ty.clone().with(nullable.contains(name))))
        .collect()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateWire {
    name: String,
    columns: Columns,
    key: String,
    format: TableFormat,
}
impl TryFrom<CreateWire> for CreatePayload {
    type Error = ProtocolError;
    fn try_from(wire: CreateWire) -> Result<Self, ProtocolError> {
        let (schema, nullable_columns) = columns_from(wire.columns)?;
        Ok(Self {
            name: wire.name,
            schema,
            key: wire.key,
            format: wire.format,
            nullable_columns,
        })
    }
}
impl<'de> Deserialize<'de> for CreatePayload {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        CreateWire::deserialize(d)?
            .try_into()
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Serialize)]
struct Described<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<Uuid>,
    name: &'a str,
    columns: Vec<(String, Typed)>,
    /// Nothing for a table without one.
    key: Option<&'a str>,
    format: TableFormat,
    #[serde(skip_serializing_if = "Option::is_none")]
    column_ids: Option<&'a BTreeMap<String, ColumnId>>,
}

impl Serialize for CreatePayload {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        Described {
            id: None,
            name: &self.name,
            columns: columns_of(&self.schema, &self.nullable_columns),
            key: Some(&self.key),
            format: self.format,
            column_ids: None,
        }
        .serialize(s)
    }
}

impl Serialize for TableDescriptor {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        Described {
            id: Some(self.id),
            name: &self.name,
            columns: columns_of(&self.schema, &self.nullable_columns),
            key: (!self.key.is_empty()).then_some(&*self.key),
            format: self.format,
            column_ids: (!self.column_ids.is_empty()).then_some(&self.column_ids),
        }
        .serialize(s)
    }
}
impl<'de> Deserialize<'de> for TableDescriptor {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            id: Uuid,
            name: String,
            columns: Columns,
            key: Option<String>,
            format: TableFormat,
            #[serde(default)]
            column_ids: BTreeMap<String, ColumnId>,
        }
        let wire = Wire::deserialize(d)?;
        let (schema, nullable_columns) =
            columns_from(wire.columns).map_err(serde::de::Error::custom)?;
        Ok(Self {
            id: wire.id,
            name: wire.name,
            schema,
            key: wire.key.unwrap_or_default(),
            format: wire.format,
            nullable_columns,
            column_ids: wire.column_ids,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AddColumnWire {
    table_id: Uuid,
    column: (String, String),
}
impl TryFrom<AddColumnWire> for AddColumnPayload {
    type Error = ProtocolError;
    fn try_from(wire: AddColumnWire) -> Result<Self, ProtocolError> {
        let (name, ty) = wire.column;
        let typed = column_type(&name, &ty)?;
        if !typed.nullable {
            return Err(invalid(format!(
                "column \"{name}\": the rows that are there have no value for it, so its type ends \
                 with ?, as in {}?",
                typed.ty
            )));
        }
        Ok(Self {
            table_id: wire.table_id,
            column: name,
            column_type: typed.ty,
        })
    }
}
impl<'de> Deserialize<'de> for AddColumnPayload {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        AddColumnWire::deserialize(d)?
            .try_into()
            .map_err(serde::de::Error::custom)
    }
}
impl Serialize for AddColumnPayload {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Wire<'a> {
            table_id: Uuid,
            column: (&'a str, Typed),
        }
        Wire {
            table_id: self.table_id,
            column: (&self.column, self.column_type.clone().with(true)),
        }
        .serialize(s)
    }
}

/// `table.insert_many`. The values stay the text they arrived as until an array takes them.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnsPayload {
    pub table_id: Uuid,
    pub columns: Vec<String>,
    pub values: Vec<Box<RawValue>>,
}
impl PartialEq for ColumnsPayload {
    fn eq(&self, other: &Self) -> bool {
        self.table_id == other.table_id
            && self.columns == other.columns
            && self.values.len() == other.values.len()
            && self
                .values
                .iter()
                .zip(&other.values)
                .all(|(a, b)| a.get() == b.get())
    }
}

/// The message for a value that a column doesn't take. Rows count from 0, as in the request.
pub fn value_error(column: &str, row: usize, error: &str) -> ProtocolError {
    invalid(format!("column \"{column}\", row {row}: {error}"))
}

pub fn too_many_rows() -> ProtocolError {
    limit("batch exceeds 10000 rows")
}

pub fn uneven_columns(column: &str, rows: usize, expected: usize) -> ProtocolError {
    invalid(format!(
        "column \"{column}\" has {rows} values and the one before it {expected}"
    ))
}

impl ColumnsPayload {
    /// What can be said without a table: every name once, and values for each.
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if self.columns.is_empty() || self.columns.len() != self.values.len() {
            return Err(invalid(format!(
                "\"values\" has one list for each of \"columns\", and there are {} and {}",
                self.values.len(),
                self.columns.len()
            )));
        }
        let mut names = BTreeSet::new();
        for (name, values) in self.columns.iter().zip(&self.values) {
            if !names.insert(name) {
                return Err(invalid(format!(
                    "\"columns\" has \"{}\" twice",
                    crate::types::shorten(name)
                )));
            }
            if !values.get().starts_with('[') {
                return Err(invalid(format!(
                    "the values of column \"{}\" are a list",
                    crate::types::shorten(name)
                )));
            }
        }
        Ok(())
    }

    /// The names against the table. The values are read once, into arrays.
    pub fn validate_for_table(&self, table: &TableDescriptor) -> Result<(), ProtocolError> {
        self.validate()?;
        for name in &self.columns {
            if !table.schema.contains_key(name) {
                return Err(invalid(format!(
                    "the table has no column \"{}\"",
                    crate::types::shorten(name)
                )));
            }
        }
        for name in table.schema.keys() {
            if !table.nullable_columns.contains(name) && !self.columns.contains(name) {
                return Err(invalid(format!(
                    "column \"{name}\" is missing, and its type {} can't be empty",
                    table.schema[name]
                )));
            }
        }
        Ok(())
    }

    /// Rows of the four types an OLTP table has. That engine keeps rows, not columns.
    pub(crate) fn into_rows(self) -> Result<BatchPayload, ProtocolError> {
        self.validate()?;
        let mut rows: Vec<Row> = Vec::new();
        for (index, (name, values)) in self.columns.iter().zip(&self.values).enumerate() {
            let mut cursor = JsonCursor::new(values);
            let mut row = 0;
            let mut full = false;
            let read = cursor.items(|cursor| {
                let value = scalar(cursor)?;
                if index == 0 {
                    full = rows.len() == MAX_BATCH_ROWS;
                    if full {
                        return Err(String::new());
                    }
                    rows.push(Row::new());
                }
                if let Some(target) = rows.get_mut(row) {
                    target.insert(name.clone(), value);
                }
                row += 1;
                Ok(())
            });
            if full {
                return Err(too_many_rows());
            }
            read.map_err(|error| value_error(name, row, &error))?;
            if row != rows.len() {
                return Err(uneven_columns(name, row, rows.len()));
            }
        }
        Ok(BatchPayload {
            table_id: self.table_id,
            rows,
        })
    }
}

fn scalar(cursor: &mut JsonCursor<'_>) -> Result<Scalar, String> {
    Ok(match cursor.peek() {
        b'n' => {
            cursor.null();
            Scalar::Null
        }
        b't' | b'f' => Scalar::Bool(cursor.boolean()?),
        b'"' => Scalar::Utf8(cursor.string()?.into_owned()),
        b'[' | b'{' => return Err(cursor.unexpected("text, a number or a bool")),
        _ => {
            let mut ahead = *cursor;
            if ahead.number()?.contains(['.', 'e', 'E']) {
                Scalar::Float64(cursor.float()?)
            } else {
                Scalar::Int64(cursor.integer(i64::MIN, i64::MAX)?)
            }
        }
    })
}
