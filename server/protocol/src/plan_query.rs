//! What `query.collect`, `query.count` and `query.explain` take: a plan, or the text that asks for the
//! next part of a result.
//!
//! The runner of OLAP reads its own `next`. An OLTP one keeps nothing between two parts, so its `next`
//! holds the plan, the moment it reads and where the part before it ended ([`Part`]).
use crate::{
    plan::{Plan, Source},
    protocol::{ProtocolError, Scalar, invalid},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize, Serializer, ser::SerializeMap};
use serde_json::value::RawValue;
use std::sync::Arc;
use uuid::Uuid;

/// A plan with the text it was read from, which is what other processes and digests see.
#[derive(Debug, Clone)]
pub struct PlanQuery {
    pub plan: Arc<Plan>,
    json: Arc<RawValue>,
    /// The caller asked for `"format": "arrow"`.
    pub arrow: bool,
    /// Where to go on, when this is a later part of an OLTP result.
    pub part: Option<Arc<Part>>,
}

impl PlanQuery {
    pub(crate) fn read(json: Box<RawValue>, arrow: bool) -> Result<Self, ProtocolError> {
        Ok(Self {
            plan: Arc::new(Plan::parse(json.get().as_bytes())?),
            json: Arc::from(json),
            arrow,
            part: None,
        })
    }

    /// The table of a plan that reads just one, as every OLTP plan does.
    pub fn table(&self) -> Option<Uuid> {
        match self.plan.from {
            Source::Table(id) => Some(id),
            Source::Files(_) => None,
        }
    }

    /// The `next` that goes on with this query at `part`.
    pub fn next(&self, part: &Part) -> Result<String, ProtocolError> {
        let token = Token {
            version: PART_VERSION,
            plan: &*self.json,
            part,
        };
        let json = serde_json::to_vec(&token).map_err(|_| not_a_next())?;
        Ok(URL_SAFE_NO_PAD.encode(json))
    }

    /// Bytes of a `next`, apart from the values in it.
    pub fn next_bytes(&self) -> usize {
        self.json.get().len().saturating_add(256) / 3 * 4
    }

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
            part: Some(Arc::new(wire.part)),
            ..Self::read(wire.plan, false)?
        })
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
    /// After the row with these values in the columns of the order, the key last.
    After(Vec<Scalar>),
    /// After this many rows, when the result was made in memory.
    Rows(u64),
}

impl PartialEq for PlanQuery {
    fn eq(&self, other: &Self) -> bool {
        self.json.get() == other.json.get() && self.arrow == other.arrow && self.part == other.part
    }
}

impl Serialize for PlanQuery {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut map = s.serialize_map(None)?;
        match &self.part {
            Some(part) => {
                let next = self.next(part).map_err(serde::ser::Error::custom)?;
                map.serialize_entry("next", &next)?;
            }
            None => map.serialize_entry("plan", &*self.json)?,
        }
        if self.arrow {
            map.serialize_entry("format", "arrow")?;
        }
        map.end()
    }
}

/// `query.collect`: a plan, or the next part of a result.
#[derive(Debug, Clone, PartialEq)]
pub enum PlanPayload {
    Plan(PlanQuery),
    Next(String),
}

impl Serialize for PlanPayload {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Plan(query) => query.serialize(s),
            Self::Next(next) => {
                let mut map = s.serialize_map(Some(1))?;
                map.serialize_entry("next", next)?;
                map.end()
            }
        }
    }
}
