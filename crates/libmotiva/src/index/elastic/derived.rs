use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;

use crate::matching::extractors::deletion_variants;

/// Fields yente only keeps in the inverted index, from where they cannot be read back.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum DerivedField {
  NamePartVariants,
}

#[derive(Default, Deserialize)]
struct DocValues {
  #[serde(default)]
  name_parts: Vec<String>,
}

impl DerivedField {
  pub(super) fn from_name(name: &str) -> Option<Self> {
    [Self::NamePartVariants].into_iter().find(|field| field.name() == name)
  }

  pub(super) const fn name(self) -> &'static str {
    match self {
      Self::NamePartVariants => "name_part_variants",
    }
  }
}

/// Computes fields again the way yente does when indexing, from what can be read of a document.
pub(super) fn derive(fields: &[DerivedField], doc_values: Option<&str>) -> Result<BTreeMap<&'static str, BTreeSet<String>>, serde_json::Error> {
  let doc_values = doc_values.map(serde_json::from_str::<DocValues>).transpose()?.unwrap_or_default();

  let values = fields.iter().map(|field| {
    let values = match field {
      DerivedField::NamePartVariants => doc_values.name_parts.iter().flat_map(|part| deletion_variants(part)).collect(),
    };

    (field.name(), values)
  });

  Ok(values.filter(|(_, values): &(_, BTreeSet<_>)| !values.is_empty()).collect())
}

#[cfg(test)]
mod tests {
  use std::collections::BTreeSet;

  use super::DerivedField::*;

  #[test]
  fn derive() {
    let derived = super::derive(&[NamePartVariants], Some(r#"{"name_parts":["abc","de"]}"#)).unwrap();

    assert_eq!(derived["name_part_variants"], BTreeSet::from(["abc", "ab", "ac", "bc", "de"].map(String::from)));
    assert!(super::derive(&[NamePartVariants], None).unwrap().is_empty());
  }
}
