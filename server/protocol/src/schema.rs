//! The columns of a table, in the order they were declared.
use crate::types::ColumnType;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::MapAccess, ser::SerializeMap};
use std::{fmt, ops::Index};

/// Names and types of the live columns.
///
/// A table created with `columns` keeps their order. One created with the `schema` form, whose JSON
/// object has no order, keeps them by name, and so do the values this type is made from in code.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct Schema {
    columns: Vec<(String, ColumnType)>,
    /// Positions in `columns` by name, so finding one doesn't look at all of them.
    by_name: Vec<u16>,
    declared: bool,
}

impl Schema {
    /// Columns in the order of a `table.create` with `columns`. None when a name is there twice.
    pub fn declared(columns: Vec<(String, ColumnType)>) -> Option<Self> {
        let mut by_name: Vec<u16> = (0..u16::try_from(columns.len()).ok()?).collect();
        by_name.sort_unstable_by_key(|index| &columns[usize::from(*index)].0);
        if by_name
            .windows(2)
            .any(|pair| columns[usize::from(pair[0])].0 == columns[usize::from(pair[1])].0)
        {
            return None;
        }
        Some(Self {
            columns,
            by_name,
            declared: true,
        })
    }

    /// The same columns in the same order, in a table that speaks the `columns` form.
    pub fn into_declared(self) -> Self {
        Self {
            declared: true,
            ..self
        }
    }

    /// Whether the table speaks the `columns` form.
    pub fn is_declared(&self) -> bool {
        self.declared
    }

    fn find(&self, name: &str) -> Result<usize, usize> {
        self.by_name
            .binary_search_by_key(&name, |index| self.columns[usize::from(*index)].0.as_str())
    }

    pub fn position(&self, name: &str) -> Option<usize> {
        self.find(name)
            .ok()
            .map(|found| usize::from(self.by_name[found]))
    }

    pub fn get(&self, name: &str) -> Option<&ColumnType> {
        self.position(name).map(|index| &self.columns[index].1)
    }

    pub fn get_key_value(&self, name: &str) -> Option<(&String, &ColumnType)> {
        self.position(name)
            .map(|index| (&self.columns[index].0, &self.columns[index].1))
    }

    pub fn contains_key(&self, name: &str) -> bool {
        self.find(name).is_ok()
    }

    pub fn len(&self) -> usize {
        self.columns.len()
    }

    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&String, &ColumnType)> + Clone {
        self.columns.iter().map(|(name, ty)| (name, ty))
    }

    pub fn keys(&self) -> impl ExactSizeIterator<Item = &String> + Clone {
        self.columns.iter().map(|(name, _)| name)
    }

    pub fn values(&self) -> impl ExactSizeIterator<Item = &ColumnType> + Clone {
        self.columns.iter().map(|(_, ty)| ty)
    }

    /// Add a column, or change the type of one. A type the `schema` form has no name for makes the
    /// table speak the `columns` form from here on.
    pub fn insert(&mut self, name: String, ty: ColumnType) -> Option<ColumnType> {
        self.declared |= ty.legacy_name().is_none();
        match self.find(&name) {
            Ok(found) => {
                let index = usize::from(self.by_name[found]);
                Some(std::mem::replace(&mut self.columns[index].1, ty))
            }
            Err(place) => {
                let index = if self.declared {
                    self.columns.len()
                } else {
                    place
                };
                for position in &mut self.by_name {
                    *position += u16::from(usize::from(*position) >= index);
                }
                self.by_name.insert(place, index as u16);
                self.columns.insert(index, (name, ty));
                None
            }
        }
    }

    pub fn remove(&mut self, name: &str) -> Option<ColumnType> {
        let found = self.find(name).ok()?;
        let index = self.by_name.remove(found);
        for position in &mut self.by_name {
            *position -= u16::from(*position > index);
        }
        Some(self.columns.remove(usize::from(index)).1)
    }

    /// Only some of the columns, in the same order.
    pub fn only(&self, mut wanted: impl FnMut(&str) -> bool) -> Self {
        let mut kept = Self {
            declared: self.declared,
            ..Self::default()
        };
        for (name, ty) in &self.columns {
            if wanted(name) {
                kept.insert(name.clone(), ty.clone());
            }
        }
        kept
    }
}

impl fmt::Debug for Schema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}
impl Index<&str> for Schema {
    type Output = ColumnType;
    fn index(&self, name: &str) -> &ColumnType {
        self.get(name).expect("a column of the table")
    }
}
impl Index<&String> for Schema {
    type Output = ColumnType;
    fn index(&self, name: &String) -> &ColumnType {
        &self[name.as_str()]
    }
}
impl FromIterator<(String, ColumnType)> for Schema {
    fn from_iter<I: IntoIterator<Item = (String, ColumnType)>>(columns: I) -> Self {
        let mut schema = Self::default();
        schema.extend(columns);
        schema
    }
}
impl Extend<(String, ColumnType)> for Schema {
    fn extend<I: IntoIterator<Item = (String, ColumnType)>>(&mut self, columns: I) {
        for (name, ty) in columns {
            self.insert(name, ty);
        }
    }
}
impl<const N: usize> From<[(String, ColumnType); N]> for Schema {
    fn from(columns: [(String, ColumnType); N]) -> Self {
        columns.into_iter().collect()
    }
}

/// The `schema` form: a JSON object of the four types it has.
impl Serialize for Schema {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut map = s.serialize_map(Some(self.len()))?;
        for (name, ty) in &self.columns {
            let ty = ty.legacy_name().ok_or_else(|| {
                serde::ser::Error::custom(format_args!("the schema form has no type {ty}"))
            })?;
            map.serialize_entry(name, ty)?;
        }
        map.end()
    }
}
impl<'de> Deserialize<'de> for Schema {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Columns;
        impl<'de> serde::de::Visitor<'de> for Columns {
            type Value = Schema;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a map of columns and types")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Schema, M::Error> {
                let mut schema = Schema::default();
                while let Some((name, ty)) = map.next_entry::<String, String>()? {
                    let ty = ColumnType::from_legacy_name(&ty).ok_or_else(|| {
                        serde::de::Error::unknown_variant(
                            &ty,
                            &["utf8", "int64", "float64", "bool"],
                        )
                    })?;
                    if schema.contains_key(&name) {
                        return Err(serde::de::Error::custom("a column is there twice"));
                    }
                    schema.insert(name, ty);
                }
                Ok(schema)
            }
        }
        d.deserialize_map(Columns)
    }
}
