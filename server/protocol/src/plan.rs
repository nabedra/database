//! Version 2 of the query a client sends, as `orm/contract/olap/PLAN.md` describes it.
//!
//! [`Plan::parse`] reads the JSON strictly: an unknown field, a wrong shape, an unknown function or a
//! plan beyond the limits is refused. It knows no tables. [`Plan::tables`] says which ones the query
//! reads, and [`Plan::check`] gives every step its columns, or says what would be right.
use crate::{
    check::{Schemas, TypedPlan},
    functions::Function,
    protocol::{MAX_SCHEMA_COLUMNS, TableDescriptor},
    types::{ColumnType, Typed, shorten},
    values,
};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{MapAccess, SeqAccess, Visitor},
};
use std::{
    collections::BTreeSet,
    fmt::{self, Display},
};
use uuid::Uuid;

pub const PLAN_VERSION: u64 = 2;
/// Steps of one source, and of the sources it joins, in all.
pub const MAX_PLAN_STEPS: usize = 256;
pub const MAX_PLAN_COLUMNS: usize = 1024;
/// Functions, columns and values in one plan.
pub const MAX_PLAN_EXPRESSIONS: usize = 100_000;
pub const MAX_EXPRESSION_DEPTH: usize = 64;
/// Bytes that reading a plan takes at most for each byte of its text. A number of one digit is the
/// worst: 2 bytes with its comma, and a node with a text of its own once it is read.
pub const PLAN_READ_FACTOR: usize = 40;
/// A join or a union inside the other side of a join or a union.
pub const MAX_SOURCE_DEPTH: usize = 8;
const MAX_NAME_BYTES: usize = 256;

/// Where a plan is wrong, and what would be right.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanError {
    /// The number and the kind of each step on the way, from 1. Two when the step is in the other
    /// side of a join.
    pub steps: Vec<(usize, &'static str)>,
    pub message: String,
}

pub(crate) type Result<T> = std::result::Result<T, PlanError>;

impl PlanError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            steps: Vec::new(),
            message: message.into(),
        }
    }

    pub(crate) fn in_step(mut self, index: usize, kind: &'static str) -> Self {
        self.steps.insert(0, (index + 1, kind));
        self
    }
}

impl Display for PlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, (number, kind)) in self.steps.iter().enumerate() {
            let own = if index == 0 { "" } else { "its " };
            write!(f, "{own}step {number} ({kind}): ")?;
        }
        f.write_str(&self.message)
    }
}
impl std::error::Error for PlanError {}
impl From<PlanError> for crate::protocol::ProtocolError {
    fn from(error: PlanError) -> Self {
        Self::new(
            crate::protocol::ErrorCode::ValidationError,
            error.to_string(),
            crate::protocol::Outcome::NotApplied,
        )
    }
}

fn wrong<T>(message: impl Into<String>) -> Result<T> {
    Err(PlanError::new(message))
}

/// Rows from somewhere, and what is done to them. A plan is one of these, and so is the other side
/// of a join or a union.
#[derive(Debug, Clone, PartialEq)]
pub struct Plan {
    pub from: Source,
    pub steps: Vec<Step>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Source {
    Table(KnownTable),
    Files(Files),
}

/// A table with the columns that the program knows, in the program's order. Positions in the plan count
/// in this list, so what others add to the table, drop from it or move in it changes no position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KnownTable {
    pub id: Uuid,
    pub columns: Vec<String>,
}

impl KnownTable {
    /// Where each column is in the table as it is now.
    pub fn places(&self, table: &TableDescriptor) -> Result<Vec<usize>> {
        let place = |name: &String| {
            table.schema.position(name).ok_or_else(|| {
                PlanError::new(format!(
                    "the table \"{}\" has no column \"{}\", which the program that asks knows. Take \
                     it out of its model, or open the table again if it has none",
                    shorten(&table.name),
                    shorten(name)
                ))
            })
        };
        self.columns.iter().map(place).collect()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Files {
    pub path: String,
    pub format: FileFormat,
    pub columns: Vec<(String, Typed)>,
    pub bad_rows: BadRows,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileFormat {
    Parquet,
    Csv,
    Json,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BadRows {
    #[default]
    Stop,
    Skip,
    Keep,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
    Semi,
    Anti,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    Where(Vec<Expression>),
    Select(Vec<(String, Expression)>),
    Join {
        with: Box<Plan>,
        on: Expression,
        how: JoinKind,
    },
    Sort(Vec<Order>),
    Limit {
        rows: u64,
        skip: u64,
        per: Vec<Expression>,
    },
    Distinct,
    Union(Box<Plan>),
    Explode(usize),
}

impl Step {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Where(_) => "where",
            Self::Select(_) => "select",
            Self::Join { .. } => "join",
            Self::Sort(_) => "sort",
            Self::Limit { .. } => "limit",
            Self::Distinct => "distinct",
            Self::Union(_) => "union",
            Self::Explode(_) => "explode",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Order {
    pub by: Expression,
    pub descending: bool,
    pub empty_first: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Expression {
    Column(usize),
    Value(Value),
    Call {
        function: Function,
        arguments: Vec<Expression>,
        options: Options,
    },
    Over(Box<Over>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Over {
    pub total: Expression,
    pub per: Vec<Expression>,
    pub order: Vec<Order>,
    pub last: Option<Last>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Last {
    Rows(u64),
    Seconds(u64),
}

/// A value written in the query, already exact.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Value {
    Text(String),
    Int(i64),
    Float(f64),
    Decimal { value: i128, digits: u8, scale: u8 },
    Bool(bool),
    Date(i32),
    Timestamp(i64),
    Bytes(Vec<u8>),
    Null(ColumnType),
}

/// Two are the same when they are written the same. Unlike in a query, `NaN` is itself, or an expression
/// that holds it would never be found again, and -0.0 isn't 0.0.
impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Text(a), Self::Text(b)) => a == b,
            (Self::Int(a), Self::Int(b)) => a == b,
            (Self::Float(a), Self::Float(b)) => a.to_bits() == b.to_bits(),
            (
                Self::Decimal {
                    value: a,
                    digits: p1,
                    scale: s1,
                },
                Self::Decimal {
                    value: b,
                    digits: p2,
                    scale: s2,
                },
            ) => (a, p1, s1) == (b, p2, s2),
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Date(a), Self::Date(b)) => a == b,
            (Self::Timestamp(a), Self::Timestamp(b)) => a == b,
            (Self::Bytes(a), Self::Bytes(b)) => a == b,
            (Self::Null(a), Self::Null(b)) => a == b,
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Unit {
    Year,
    Quarter,
    Month,
    Week,
    Day,
    Hour,
    Minute,
    Second,
}

/// What a function takes besides expressions.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Options {
    pub unit: Option<Unit>,
    /// A regular expression, or the form of a date.
    pub pattern: Option<String>,
    /// What `replace_matches` puts where the pattern matches.
    pub replacement: Option<String>,
    pub zone: Option<String>,
    /// `errors: "null"`: an empty value instead of an error.
    pub empty_on_error: bool,
    pub digits: Option<u8>,
    pub scale: Option<u8>,
    /// The field of a record.
    pub name: Option<String>,
    /// Where a percentile is, from 0 to 1.
    pub at: Option<f64>,
    /// How far from the exact answer is good enough.
    pub error: Option<f64>,
    /// Digits to round to, the group of a pattern, how many buckets, or how many rows away.
    pub number: Option<i64>,
}

impl Plan {
    pub fn parse(json: &[u8]) -> Result<Self> {
        if json.len() > crate::protocol::MAX_BODY_BYTES {
            return wrong("the plan is larger than 8 MiB");
        }
        let tree: Json = serde_json::from_slice(json).map_err(|error| {
            PlanError::new(format!("the plan isn't JSON that can be read: {error}"))
        })?;
        let mut reader = Reader {
            steps: 0,
            expressions: 0,
        };
        let mut object = Fields::new(tree, "the plan")?;
        match object.required("version")? {
            Json::Number(version) if version == PLAN_VERSION.to_string() => {}
            other => {
                return wrong(format!(
                    "this server reads version {PLAN_VERSION} of the plan, not {other}"
                ));
            }
        }
        reader.source(object, 1)
    }

    /// Every table the query reads, so they can be opened at one moment.
    pub fn tables(&self) -> BTreeSet<Uuid> {
        let mut found = BTreeSet::new();
        self.visit(&mut |source| {
            if let Source::Table(table) = source {
                found.insert(table.id);
            }
        });
        found
    }

    fn visit(&self, each: &mut impl FnMut(&Source)) {
        each(&self.from);
        for step in &self.steps {
            if let Step::Join { with, .. } | Step::Union(with) = step {
                with.visit(each);
            }
        }
    }

    /// An OLTP table answers conditions on its columns, plain columns, an order and a limit. The rest
    /// is refused by name before [`Self::check`].
    pub fn check_oltp(&self) -> Result<()> {
        if !matches!(self.from, Source::Table(_)) {
            return wrong("files need an OLAP database");
        }
        for (index, step) in self.steps.iter().enumerate() {
            let plain = |expression: &Expression, what: &str| match expression {
                Expression::Column(_) => Ok(()),
                _ => wrong(format!(
                    "{what} needs an OLAP table. An OLTP one takes plain columns here"
                )),
            };
            match step {
                Step::Where(all) => all.iter().try_for_each(oltp_condition),
                Step::Select(columns) => columns.iter().try_for_each(|(name, expression)| {
                    plain(
                        expression,
                        &format!("the calculation of \"{}\"", shorten(name)),
                    )
                }),
                Step::Sort(by) => by
                    .iter()
                    .try_for_each(|order| plain(&order.by, "sorting by a calculation")),
                Step::Limit { per, .. } if per.is_empty() => Ok(()),
                Step::Limit { .. } => wrong("a limit for each value needs an OLAP table"),
                _ => wrong("this step needs an OLAP table"),
            }
            .map_err(|error| error.in_step(index, step.kind()))?;
        }
        Ok(())
    }

    /// Find the columns of every step and the type of every expression.
    pub fn check(&self, tables: &impl Schemas) -> Result<TypedPlan> {
        crate::check::check(self, tables)
    }
}

fn oltp_condition(expression: &Expression) -> Result<()> {
    use Function::*;
    match expression {
        Expression::Column(_) | Expression::Value(_) => Ok(()),
        Expression::Call {
            function: Eq | Ne | Lt | Le | Gt | Ge | Between | IsIn | IsNull | And | Or | Not,
            arguments,
            ..
        } => arguments.iter().try_for_each(oltp_condition),
        Expression::Call { function, .. } => {
            wrong(format!("\"{}\" needs an OLAP table", function.name()))
        }
        Expression::Over(_) => wrong("\"over\" needs an OLAP table"),
    }
}

/// JSON with its fields in order and none of them twice. Numbers keep the digits they came with.
enum Json {
    Null,
    Bool(bool),
    Number(String),
    Text(String),
    List(Vec<Json>),
    Object(Vec<(String, Json)>),
}

impl Display for Json {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("null"),
            Self::Bool(value) => write!(f, "{value}"),
            Self::Number(value) => f.write_str(&shorten(value)),
            Self::Text(value) => write!(f, "\"{}\"", shorten(value)),
            Self::List(_) => f.write_str("a list"),
            Self::Object(_) => f.write_str("an object"),
        }
    }
}

// serde_json gives a number to a visitor as a map with this one key, to keep all its digits.
const NUMBER_KEY: &str = "$serde_json::private::Number";

impl<'de> Deserialize<'de> for Json {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct Tree;
        impl<'de> Visitor<'de> for Tree {
            type Value = Json;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("JSON")
            }
            fn visit_unit<E>(self) -> std::result::Result<Json, E> {
                Ok(Json::Null)
            }
            fn visit_bool<E>(self, value: bool) -> std::result::Result<Json, E> {
                Ok(Json::Bool(value))
            }
            fn visit_u64<E>(self, value: u64) -> std::result::Result<Json, E> {
                Ok(Json::Number(value.to_string()))
            }
            fn visit_i64<E>(self, value: i64) -> std::result::Result<Json, E> {
                Ok(Json::Number(value.to_string()))
            }
            fn visit_f64<E>(self, value: f64) -> std::result::Result<Json, E> {
                Ok(Json::Number(value.to_string()))
            }
            fn visit_str<E>(self, value: &str) -> std::result::Result<Json, E> {
                Ok(Json::Text(value.into()))
            }
            fn visit_string<E>(self, value: String) -> std::result::Result<Json, E> {
                Ok(Json::Text(value))
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut items: A,
            ) -> std::result::Result<Json, A::Error> {
                let mut list = Vec::new();
                while let Some(item) = items.next_element()? {
                    list.push(item);
                }
                Ok(Json::List(list))
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Json, A::Error> {
                let mut fields: Vec<(String, Json)> = Vec::new();
                let mut names = BTreeSet::new();
                while let Some(name) = map.next_key::<String>()? {
                    if fields.is_empty() && name == NUMBER_KEY {
                        let number: String = map.next_value()?;
                        number
                            .parse::<f64>()
                            .map_err(|_| serde::de::Error::custom("invalid number"))?;
                        return Ok(Json::Number(number));
                    }
                    if !names.insert(name.clone()) {
                        return Err(serde::de::Error::custom(format_args!(
                            "\"{}\" is there twice",
                            shorten(&name)
                        )));
                    }
                    fields.push((name, map.next_value()?));
                }
                Ok(Json::Object(fields))
            }
        }
        d.deserialize_any(Tree)
    }
}

/// The fields of one object. Whatever nobody asked for is an error.
struct Fields {
    of: &'static str,
    fields: Vec<(String, Json)>,
}

impl Fields {
    fn new(json: Json, of: &'static str) -> Result<Self> {
        match json {
            Json::Object(fields) => Ok(Self { of, fields }),
            other => wrong(format!("{of} is an object, not {other}")),
        }
    }

    fn optional(&mut self, name: &str) -> Option<Json> {
        let index = self.fields.iter().position(|(field, _)| field == name)?;
        Some(self.fields.remove(index).1)
    }

    fn required(&mut self, name: &str) -> Result<Json> {
        self.optional(name)
            .ok_or_else(|| PlanError::new(format!("{} lacks \"{name}\"", self.of)))
    }

    fn end(self) -> Result<()> {
        match self.fields.first() {
            None => Ok(()),
            Some((name, _)) => wrong(format!("{} has no field \"{}\"", self.of, shorten(name))),
        }
    }
}

impl Json {
    fn list(self, what: &str) -> Result<Vec<Json>> {
        match self {
            Self::List(items) => Ok(items),
            other => wrong(format!("{what} is a list, not {other}")),
        }
    }

    fn text(self, what: &str) -> Result<String> {
        match self {
            Self::Text(text) => Ok(text),
            other => wrong(format!("{what} is text, not {other}")),
        }
    }

    fn whole(&self, what: &str) -> Result<i64> {
        if let Self::Number(number) = self
            && let Ok(number) = number.parse()
        {
            return Ok(number);
        }
        wrong(format!("{what} is a whole number, not {self}"))
    }

    fn count(&self, what: &str) -> Result<u64> {
        // More than there can be is as good as the most.
        if let Self::Number(number) = self
            && number.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Ok(number.parse::<i64>().unwrap_or(i64::MAX) as u64);
        }
        let number = self.whole(what)?;
        u64::try_from(number)
            .map_err(|_| PlanError::new(format!("{what} can't be negative, and it is {number}")))
    }

    fn index(&self) -> Result<usize> {
        match self {
            Self::Number(number) => number.parse().ok(),
            _ => None,
        }
        .ok_or_else(|| PlanError::new(format!("a column is its position, from 0, and not {self}")))
    }
}

fn choose<T: Copy>(json: Json, what: &str, choices: &[(&str, T)]) -> Result<T> {
    if let Json::Text(text) = &json
        && let Some((_, choice)) = choices.iter().find(|(name, _)| name == text)
    {
        return Ok(*choice);
    }
    let names: Vec<_> = choices
        .iter()
        .map(|(name, _)| format!("\"{name}\""))
        .collect();
    wrong(format!("{what} is one of {}, not {json}", names.join(", ")))
}

/// The names of the columns that a program knows of a table.
fn known_columns(json: Json) -> Result<Vec<String>> {
    let names = json
        .list("\"columns\"")?
        .into_iter()
        .map(|name| name.text("the name of a column"))
        .collect::<Result<Vec<_>>>()?;
    if names.is_empty() || names.len() > MAX_SCHEMA_COLUMNS {
        return wrong(format!(
            "\"columns\" has the 1 to {MAX_SCHEMA_COLUMNS} columns that the program knows"
        ));
    }
    let mut seen = BTreeSet::new();
    match names.iter().find(|name| !seen.insert(*name)) {
        Some(name) => wrong(format!("\"columns\" has \"{}\" twice", shorten(name))),
        None => Ok(names),
    }
}

struct Reader {
    steps: usize,
    expressions: usize,
}

impl Reader {
    fn source(&mut self, mut object: Fields, depth: usize) -> Result<Plan> {
        if depth > MAX_SOURCE_DEPTH {
            return wrong(format!(
                "joins and unions can be {MAX_SOURCE_DEPTH} deep at most"
            ));
        }
        let from = Self::from(object.required("from")?)?;
        let steps = object.required("steps")?.list("\"steps\"")?;
        object.end()?;
        self.steps += steps.len();
        if self.steps > MAX_PLAN_STEPS {
            return wrong(format!("a plan has {MAX_PLAN_STEPS} steps at most"));
        }
        let steps = steps
            .into_iter()
            .enumerate()
            .map(|(index, step)| self.step(index, step, depth))
            .collect::<Result<_>>()?;
        Ok(Plan { from, steps })
    }

    fn from(json: Json) -> Result<Source> {
        let mut object = Fields::new(json, "\"from\"")?;
        if let Some(table) = object.optional("table") {
            let columns = object.required("columns")?;
            object.end()?;
            let text = table.text("\"table\"")?;
            let id = Uuid::parse_str(&text)
                .ok()
                .filter(|_| text.len() == 36)
                .ok_or_else(|| {
                    PlanError::new(format!("\"{}\" isn't the ID of a table", shorten(&text)))
                })?;
            let columns = known_columns(columns)?;
            return Ok(Source::Table(KnownTable { id, columns }));
        }
        let Some(path) = object.optional("files") else {
            return wrong(
                "\"from\" is {\"table\": id, \"columns\": [name...]} or {\"files\": path, ...}",
            );
        };
        let path = path.text("\"files\"")?;
        if path.is_empty() {
            return wrong("\"files\" lacks a path");
        }
        let format = choose(
            object.required("format")?,
            "\"format\"",
            &[
                ("parquet", FileFormat::Parquet),
                ("csv", FileFormat::Csv),
                ("json", FileFormat::Json),
            ],
        )?;
        let bad_rows = match object.optional("bad_rows") {
            None => BadRows::Stop,
            Some(json) => choose(
                json,
                "\"bad_rows\"",
                &[
                    ("stop", BadRows::Stop),
                    ("skip", BadRows::Skip),
                    ("keep", BadRows::Keep),
                ],
            )?,
        };
        let columns = Fields::new(object.required("columns")?, "\"columns\"")?.fields;
        object.end()?;
        if columns.is_empty() || columns.len() > MAX_PLAN_COLUMNS {
            return wrong(format!("files have 1 to {MAX_PLAN_COLUMNS} columns"));
        }
        let columns: Vec<(String, Typed)> = columns
            .into_iter()
            .map(|(name, ty)| {
                let ty = Typed::parse(&ty.text("the type of a column")?)
                    .map_err(|error| PlanError::new(format!("column \"{name}\": {error}")))?;
                Ok((name, ty))
            })
            .collect::<Result<_>>()?;
        if bad_rows == BadRows::Keep
            && let Some((name, ty)) = columns.iter().find(|(_, ty)| !ty.nullable)
        {
            return wrong(format!(
                "column \"{name}\": every column is empty in a bad row that is kept, so its type is {ty}?"
            ));
        }
        Ok(Source::Files(Files {
            path,
            format,
            columns,
            bad_rows,
        }))
    }

    fn step(&mut self, index: usize, json: Json, depth: usize) -> Result<Step> {
        const KINDS: &[(&str, &str)] = &[
            ("where", "where"),
            ("select", "select"),
            ("join", "join"),
            ("sort", "sort"),
            ("limit", "limit"),
            ("distinct", "distinct"),
            ("union", "union"),
            ("explode", "explode"),
        ];
        let read = || -> Result<(Fields, &'static str)> {
            let mut object = Fields::new(json, "a step")?;
            let kind = choose(object.required("do")?, "\"do\"", KINDS)?;
            object.of = kind;
            Ok((object, kind))
        };
        let (object, kind) = read().map_err(|error| error.in_step(index, "?"))?;
        self.step_of(object, kind, depth)
            .map_err(|error| error.in_step(index, kind))
    }

    fn step_of(&mut self, mut object: Fields, kind: &str, depth: usize) -> Result<Step> {
        let step = match kind {
            "where" => {
                let all = object.required("all")?.list("\"all\"")?;
                if all.is_empty() {
                    return wrong("\"all\" needs a condition");
                }
                Step::Where(self.expressions(all)?)
            }
            "select" => {
                let columns = object.required("columns")?.list("\"columns\"")?;
                if columns.is_empty() || columns.len() > MAX_PLAN_COLUMNS {
                    return wrong(format!("it takes 1 to {MAX_PLAN_COLUMNS} columns"));
                }
                Step::Select(
                    columns
                        .into_iter()
                        .map(|column| self.named(column))
                        .collect::<Result<_>>()?,
                )
            }
            "join" => {
                let with = self.other_side(object.required("with")?, depth)?;
                let on = self.expression(object.required("on")?, 1)?;
                let how = choose(
                    object.required("how")?,
                    "\"how\"",
                    &[
                        ("inner", JoinKind::Inner),
                        ("left", JoinKind::Left),
                        ("right", JoinKind::Right),
                        ("full", JoinKind::Full),
                        ("semi", JoinKind::Semi),
                        ("anti", JoinKind::Anti),
                    ],
                )?;
                Step::Join { with, on, how }
            }
            "sort" => {
                let by = self.orders(object.required("by")?, "\"by\"")?;
                if by.is_empty() {
                    return wrong("\"by\" needs a column");
                }
                Step::Sort(by)
            }
            "limit" => {
                let rows = object.required("rows")?.count("\"rows\"")?;
                let skip = match object.optional("skip") {
                    Some(skip) => skip.count("\"skip\"")?,
                    None => 0,
                };
                let per = match object.optional("per") {
                    Some(per) => self.expressions(per.list("\"per\"")?)?,
                    None => Vec::new(),
                };
                Step::Limit { rows, skip, per }
            }
            "distinct" => Step::Distinct,
            "union" => Step::Union(self.other_side(object.required("with")?, depth)?),
            _ => Step::Explode(object.required("column")?.index()?),
        };
        object.end()?;
        Ok(step)
    }

    fn other_side(&mut self, json: Json, depth: usize) -> Result<Box<Plan>> {
        let object = Fields::new(json, "\"with\"")?;
        self.source(object, depth + 1).map(Box::new)
    }

    fn named(&mut self, json: Json) -> Result<(String, Expression)> {
        let column = json.list("a column of select")?;
        let Ok([name, expression]) = <[Json; 2]>::try_from(column) else {
            return wrong("a column of select is [name, expression]");
        };
        let name = name.text("the name of a column")?;
        if name.is_empty() || name.len() > MAX_NAME_BYTES {
            return wrong(format!(
                "the name of a column has 1 to {MAX_NAME_BYTES} bytes"
            ));
        }
        let expression = self
            .expression(expression, 1)
            .map_err(|error| in_column(&name, error))?;
        Ok((name, expression))
    }

    fn expressions(&mut self, items: Vec<Json>) -> Result<Vec<Expression>> {
        items
            .into_iter()
            .map(|item| self.expression(item, 1))
            .collect()
    }

    fn orders(&mut self, json: Json, what: &str) -> Result<Vec<Order>> {
        let mut order = |item: Json| {
            let mut parts = item.list("an order")?.into_iter();
            let (Some(direction), Some(by)) = (parts.next(), parts.next()) else {
                return wrong("an order is [\"asc\" or \"desc\", expression, \"first\"?]");
            };
            let descending = choose(direction, "an order", &[("asc", false), ("desc", true)])?;
            let by = self.expression(by, 1)?;
            let empty_first = match parts.next() {
                None => false,
                Some(word) => choose(word, "the place of empty values", &[("first", true)])?,
            };
            if parts.next().is_some() {
                return wrong("an order is [\"asc\" or \"desc\", expression, \"first\"?]");
            }
            Ok(Order {
                by,
                descending,
                empty_first,
            })
        };
        json.list(what)?.into_iter().map(&mut order).collect()
    }

    fn expression(&mut self, json: Json, depth: usize) -> Result<Expression> {
        if depth > MAX_EXPRESSION_DEPTH {
            return wrong(format!(
                "an expression can be {MAX_EXPRESSION_DEPTH} deep at most"
            ));
        }
        self.expressions += 1;
        if self.expressions > MAX_PLAN_EXPRESSIONS {
            return wrong(format!(
                "a plan has {MAX_PLAN_EXPRESSIONS} functions, columns and values at most"
            ));
        }
        let mut parts = json.list("an expression")?.into_iter();
        let head = match parts.next() {
            Some(Json::Text(head)) => head,
            _ => return wrong("an expression starts with a name, as in [\"col\", 0]"),
        };
        if head == "over" {
            return self.over(parts.collect(), depth);
        }
        if let Some(value) = value(&head, &mut parts)? {
            return match parts.next() {
                None => Ok(value),
                Some(_) => wrong(format!("[\"{head}\", ...] takes one value")),
            };
        }
        let Some(function) = Function::parse(&head) else {
            return wrong(format!("there is no function \"{}\"", shorten(&head)));
        };
        self.call(function, parts.collect(), depth)
    }

    fn over(&mut self, parts: Vec<Json>, depth: usize) -> Result<Expression> {
        let mut parts = parts.into_iter();
        let (Some(total), Some(options), None) = (parts.next(), parts.next(), parts.next()) else {
            return wrong("over is [\"over\", total, {\"per\", \"order\", \"last\"}]");
        };
        let total = self.expression(total, depth + 1)?;
        let mut options = Fields::new(options, "the third part of over")?;
        let per = match options.optional("per") {
            Some(per) => self.expressions(per.list("\"per\"")?)?,
            None => Vec::new(),
        };
        let order = match options.optional("order") {
            Some(order) => self.orders(order, "\"order\"")?,
            None => Vec::new(),
        };
        let last = match options.optional("last") {
            Some(last) => {
                let mut last = Fields::new(last, "\"last\"")?;
                let found = match (last.optional("rows"), last.optional("seconds")) {
                    (Some(rows), None) => Last::Rows(rows.count("\"rows\"")?),
                    (None, Some(seconds)) => Last::Seconds(seconds.count("\"seconds\"")?),
                    _ => return wrong("\"last\" is {\"rows\": n} or {\"seconds\": n}"),
                };
                last.end()?;
                if found == Last::Rows(0) {
                    return wrong("\"last\" counts this row too, so it is 1 row or more");
                }
                Some(found)
            }
            None => None,
        };
        options.end()?;
        Ok(Expression::Over(Box::new(Over {
            total,
            per,
            order,
            last,
        })))
    }

    /// Give each argument to the word of the signature at its place.
    fn call(&mut self, function: Function, parts: Vec<Json>, depth: usize) -> Result<Expression> {
        let name = function.name();
        let shape = || {
            let parameters = function.parameters();
            PlanError::new(if parameters.is_empty() {
                format!("\"{name}\" takes no arguments")
            } else {
                format!("\"{name}\" takes: {parameters}")
            })
        };
        let mut options = Options::default();
        let mut arguments = Vec::new();
        let mut parts = parts.into_iter().peekable();
        if function == Function::When {
            // Pairs of a condition and a value, and perhaps a last value.
            for part in parts {
                arguments.push(self.expression(part, depth + 1)?);
            }
            return if arguments.len() < 2 {
                Err(shape())
            } else {
                Ok(Expression::Call {
                    function,
                    arguments,
                    options,
                })
            };
        }
        let mut named = Vec::new();
        for word in function.parameters().split_whitespace() {
            if let Some(field) = option_field(function, word) {
                named.push(field);
                continue;
            }
            let repeats = word.ends_with('*');
            let optional = repeats || word.ends_with('?');
            let word = word.trim_end_matches(['*', '?']);
            loop {
                let part = match parts.next_if(|part| !matches!(part, Json::Object(_))) {
                    Some(part) => part,
                    None if optional => break,
                    None => return Err(shape()),
                };
                if !read_option(function, word, &part, &mut options)
                    .map_err(|error| PlanError::new(format!("\"{name}\": {}", error.message)))?
                {
                    arguments.push(self.expression(part, depth + 1)?);
                }
                if !repeats {
                    break;
                }
            }
        }
        if let Some(last) =
            parts.next_if(|part| matches!(part, Json::Object(_)) && !named.is_empty())
        {
            let mut object = Fields::new(last, "")?;
            if object.fields.is_empty() {
                return wrong(format!(
                    "\"{name}\" has an empty object at the end. Leave it out"
                ));
            }
            for (field, word) in &named {
                let Some(value) = object.optional(field) else {
                    continue;
                };
                if *word == "same" {
                    arguments.push(self.expression(value, depth + 1)?);
                } else {
                    read_option(function, word, &value, &mut options).map_err(|error| {
                        PlanError::new(format!("\"{name}\": {}", error.message))
                    })?;
                }
            }
            if let Some((field, _)) = object.fields.first() {
                let known: Vec<_> = named
                    .iter()
                    .map(|(field, _)| format!("\"{field}\""))
                    .collect();
                return wrong(format!(
                    "\"{name}\" has no option \"{}\". It has {}",
                    shorten(field),
                    known.join(", ")
                ));
            }
        }
        if parts.next().is_some() {
            return Err(shape());
        }
        Ok(Expression::Call {
            function,
            arguments,
            options,
        })
    }
}

pub(crate) fn in_column(name: &str, mut error: PlanError) -> PlanError {
    error.message = format!("column \"{}\": {}", shorten(name), error.message);
    error
}

/// `["int", "24"]` and the other forms that hold a value or a column.
fn value(head: &str, parts: &mut impl Iterator<Item = Json>) -> Result<Option<Expression>> {
    if !matches!(
        head,
        "col"
            | "text"
            | "int"
            | "float"
            | "decimal"
            | "bool"
            | "date"
            | "timestamp"
            | "bytes"
            | "null"
    ) {
        return Ok(None);
    }
    let Some(part) = parts.next() else {
        return wrong(format!("[\"{head}\", ...] lacks its value"));
    };
    let bad = |message| PlanError::new(message);
    let value = match head {
        "col" => return part.index().map(|index| Some(Expression::Column(index))),
        "bool" => match part {
            Json::Bool(value) => Value::Bool(value),
            other => return wrong(format!("a bool is true or false, not {other}")),
        },
        "float" => Value::Float(match &part {
            Json::Number(number) => number
                .parse::<f64>()
                .ok()
                .filter(|value| value.is_finite())
                .ok_or_else(|| PlanError::new(format!("{part} doesn't fit in a float")))?,
            Json::Text(word) => values::parse_float_word(word).ok_or_else(|| {
                PlanError::new(format!(
                    "a float is a number, \"NaN\", \"Infinity\" or \"-Infinity\", not {part}"
                ))
            })?,
            other => return wrong(format!("a float is a number, not {other}")),
        }),
        "null" => {
            let typed = Typed::parse(&part.text("the type of an empty value")?).map_err(bad)?;
            Value::Null(typed.ty)
        }
        _ => {
            let text = part.text(&format!("the value of [\"{head}\", ...]"))?;
            match head {
                "text" => Value::Text(text),
                "int" => Value::Int(text.parse().map_err(|_| {
                    PlanError::new(format!(
                        "\"{}\" isn't a whole number of 64 bits",
                        shorten(&text)
                    ))
                })?),
                "decimal" => {
                    let (value, digits, scale) =
                        values::parse_decimal_literal(&text).map_err(bad)?;
                    Value::Decimal {
                        value,
                        digits,
                        scale,
                    }
                }
                "date" => Value::Date(values::parse_date(&text).map_err(bad)?),
                "timestamp" => Value::Timestamp(values::parse_timestamp(&text).map_err(bad)?),
                _ => Value::Bytes(values::parse_bytes(&text).map_err(bad)?),
            }
        }
    };
    Ok(Some(Expression::Value(value)))
}

/// The options that can be left out go together in one object at the end. The field this word has there.
fn option_field(function: Function, word: &'static str) -> Option<(&'static str, &'static str)> {
    let word = word.strip_suffix('?')?;
    Some((
        match (word, function) {
            ("int", Function::Round) => "digits",
            ("int", Function::Extract) => "group",
            ("int", Function::Previous | Function::Next) => "offset",
            ("same", Function::Previous | Function::Next) => "default",
            ("pattern" | "errors" | "error", _) => word,
            _ => return None,
        },
        word,
    ))
}

/// Whether a word of a signature stands for a plain JSON value and not for an expression.
pub(crate) fn is_option(function: Function, word: &str) -> bool {
    match word.trim_end_matches(['*', '?']) {
        "unit" | "pattern" | "zone" | "name" | "errors" | "digits" | "scale" | "float"
        | "error" => true,
        "int" => matches!(
            function,
            Function::Round
                | Function::Extract
                | Function::Buckets
                | Function::Previous
                | Function::Next
        ),
        _ => false,
    }
}

/// Read an option, which is a plain JSON value. False when the word stands for an expression.
fn read_option(function: Function, word: &str, part: &Json, options: &mut Options) -> Result<bool> {
    if function == Function::ReplaceMatches && options.pattern.is_some() {
        let Json::Text(new) = part else {
            return wrong(format!("the new text is text, not {part}"));
        };
        options.replacement = Some(new.clone());
        return Ok(true);
    }
    if !is_option(function, word) {
        return Ok(false);
    }
    let text = |what: &str| match part {
        Json::Text(text) => Ok(text.clone()),
        other => wrong(format!("{what} is text, not {other}")),
    };
    let fraction = |what: &str| match part {
        Json::Number(number) => number
            .parse::<f64>()
            .ok()
            .filter(|value| (0.0..=1.0).contains(value))
            .ok_or_else(|| PlanError::new(format!("{what} goes from 0 to 1, and it is {part}"))),
        other => wrong(format!("{what} is a number from 0 to 1, not {other}")),
    };
    let digits = |what: &str| {
        part.whole(what).and_then(|number| {
            u8::try_from(number)
                .ok()
                .filter(|number| *number <= crate::types::MAX_DECIMAL_DIGITS)
                .ok_or_else(|| PlanError::new(format!("{what} is 38 at most, and not {number}")))
        })
    };
    match word {
        "unit" => {
            const UNITS: &[(&str, Unit)] = &[
                ("year", Unit::Year),
                ("quarter", Unit::Quarter),
                ("month", Unit::Month),
                ("week", Unit::Week),
                ("day", Unit::Day),
                ("hour", Unit::Hour),
                ("minute", Unit::Minute),
                ("second", Unit::Second),
            ];
            let units = match function {
                Function::Trunc => &UNITS[..5],
                _ => &UNITS[5..],
            };
            options.unit = Some(choose(Json::Text(text("the unit")?), "the unit", units)?);
        }
        "pattern" => options.pattern = Some(text("the pattern")?),
        "zone" => options.zone = Some(text("the time zone")?),
        "name" => options.name = Some(text("the name of a field")?),
        "errors" => {
            options.empty_on_error = choose(
                Json::Text(text("\"errors\"")?),
                "\"errors\"",
                &[("null", true)],
            )?;
        }
        "digits" => options.digits = Some(digits("the number of digits")?),
        "scale" => options.scale = Some(digits("the number of digits after the point")?),
        "float" => options.at = Some(fraction("the place of a percentile")?),
        "error" => options.error = Some(fraction("the error")?),
        _ => options.number = Some(part.whole("the number")?),
    }
    Ok(true)
}
