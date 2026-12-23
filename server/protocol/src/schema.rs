//! The columns of a table, in the order they were declared.
use crate::types::ColumnType;
use std::{fmt, ops::Index};

/// Names and types of the live columns.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct Schema {
    columns: Vec<(String, ColumnType)>,
    /// Positions in `columns` by name, so finding one doesn't look at all of them.
    by_name: Vec<u16>,
}

impl Schema {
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

    /// Add a column at the end, or change the type of one.
    pub fn insert(&mut self, name: String, ty: ColumnType) -> Option<ColumnType> {
        match self.find(&name) {
            Ok(found) => {
                let index = usize::from(self.by_name[found]);
                Some(std::mem::replace(&mut self.columns[index].1, ty))
            }
            Err(place) => {
                self.by_name.insert(place, self.columns.len() as u16);
                self.columns.push((name, ty));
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
        let mut kept = Self::default();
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
