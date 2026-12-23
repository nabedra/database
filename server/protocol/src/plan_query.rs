//! What `query.collect`, `query.count` and `query.explain` take: a plan, or the text that asks for the
//! next part of a result.
//!
//! The runner of OLAP reads its own `next`. An OLTP one keeps nothing between two parts, so its `next`
//! holds the plan, the moment it reads and where the part before it ended ([`Part`]).
use crate::{
    plan::{Plan, Source},
    protocol::{Operation, ProtocolError, Scalar, deserialize_object, invalid},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Deserializer, Serialize, Serializer, ser::SerializeMap};
use serde_json::value::RawValue;
use std::sync::Arc;
use uuid::Uuid;

/// A plan with the text it was read from, which is what other processes and digests see.
#[derive(Debug, Clone)]
pub struct PlanText {
    plan: Arc<Plan>,
    json: Arc<RawValue>,
}

impl PlanText {
    pub fn parse(json: &str) -> Result<Self, ProtocolError> {
        let json = RawValue::from_string(json.to_owned())
            .map_err(|_| invalid("a plan is a JSON object"))?;
        Self::read(json)
    }

    pub(crate) fn read(json: Box<RawValue>) -> Result<Self, ProtocolError> {
        Ok(Self {
            plan: Arc::new(Plan::parse(json.get().as_bytes())?),
            json: json.into(),
        })
    }

    pub fn json(&self) -> &str {
        self.json.get()
    }

    pub fn plan(&self) -> &Plan {
        &self.plan
    }
}

impl PartialEq for PlanText {
    fn eq(&self, other: &Self) -> bool {
        self.json() == other.json()
    }
}

impl Serialize for PlanText {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.json.serialize(s)
    }
}

impl<'de> Deserialize<'de> for PlanText {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Self::read(Box::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

/// How the values of a result are written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResultFormat {
    #[default]
    Json,
    Arrow,
}

/// What `query.collect`, `query.count` and `query.explain` take.
#[derive(Debug, Clone, PartialEq)]
pub struct PlanPayload {
    pub plan: PlanText,
    pub format: ResultFormat,
    /// Where to go on, when this is a later part of an OLTP result.
    pub part: Option<Arc<Part>>,
}

/// `query.collect` for the next part of a result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NextPayload {
    pub next: String,
}

/// The payload of `query.collect`, `query.count` or `query.explain`.
pub(crate) fn decode(name: &str, raw: &RawValue) -> Result<Operation, ProtocolError> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Wire {
        plan: Option<Box<RawValue>>,
        next: Option<String>,
        format: Option<ResultFormat>,
    }
    let collect = name == "query.collect";
    let takes = || {
        invalid(if collect {
            "query.collect takes a \"plan\", with \"format\": \"arrow\" for Arrow, or \"next\" alone"
        } else {
            "query.count and query.explain take a \"plan\" alone"
        })
    };
    let wire: Wire = deserialize_object(&mut serde_json::Deserializer::from_str(raw.get()))
        .map_err(|_| takes())?;
    match (wire.plan, wire.next, wire.format) {
        (None, Some(next), None) if collect => Ok(Operation::Next(NextPayload { next })),
        (Some(plan), None, format) if collect || format.is_none() => {
            let payload = PlanPayload {
                plan: PlanText::read(plan)?,
                format: format.unwrap_or_default(),
                part: None,
            };
            Ok(match name {
                "query.collect" => Operation::CollectPlan(payload),
                "query.count" => Operation::CountPlan(payload),
                _ => Operation::ExplainPlan(payload),
            })
        }
        _ => Err(takes()),
    }
}

impl PlanPayload {
    /// The table of a plan that reads just one, as every OLTP plan does.
    pub fn table(&self) -> Option<Uuid> {
        match self.plan.plan().from {
            Source::Table(id) => Some(id),
            Source::Files(_) => None,
        }
    }

    /// The `next` that goes on with this query at `part`.
    pub fn next(&self, part: &Part) -> Result<String, ProtocolError> {
        let token = Token {
            version: PART_VERSION,
            plan: &self.plan.json,
            part,
        };
        let json = serde_json::to_vec(&token).map_err(|_| not_a_next())?;
        Ok(URL_SAFE_NO_PAD.encode(json))
    }

    /// Bytes of a `next`, apart from the key in it.
    pub fn next_bytes(&self) -> usize {
        self.plan.json().len().saturating_add(256) / 3 * 4
    }

    /// The query of a `next` that [`Self::next`] gave.
    pub(crate) fn resume(next: &str) -> Result<Self, ProtocolError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            version: u8,
            plan: Box<RawValue>,
            part: Part,
        }
        let json = URL_SAFE_NO_PAD.decode(next).map_err(|_| not_a_next())?;
        let wire: Wire = serde_json::from_slice(&json).map_err(|_| not_a_next())?;
        if wire.version != PART_VERSION {
            return Err(invalid(
                "this \"next\" is from another version of the server. Ask the query again",
            ));
        }
        Ok(Self {
            plan: PlanText::read(wire.plan)?,
            format: ResultFormat::Json,
            part: Some(Arc::new(wire.part)),
        })
    }
}

impl Serialize for PlanPayload {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut map = s.serialize_map(None)?;
        match &self.part {
            Some(part) => {
                let next = self.next(part).map_err(serde::ser::Error::custom)?;
                map.serialize_entry("next", &next)?;
            }
            None => map.serialize_entry("plan", &self.plan)?,
        }
        if self.format != ResultFormat::Json {
            map.serialize_entry("format", &self.format)?;
        }
        map.end()
    }
}

fn not_a_next() -> ProtocolError {
    invalid("\"next\" is the text of the answer before it, and this isn't one")
}

const PART_VERSION: u8 = 1;

#[derive(Serialize)]
struct Token<'a> {
    version: u8,
    plan: &'a RawValue,
    part: &'a Part,
}

/// Where one part of an OLTP result ended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Part {
    /// The moment every part reads.
    pub read_ts: u64,
    /// Rows the limit still allows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left: Option<u64>,
    pub from: Place,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Place {
    /// After the row with this key.
    After(Scalar),
    /// After this many rows, when the result was made in memory.
    Rows(u64),
}
