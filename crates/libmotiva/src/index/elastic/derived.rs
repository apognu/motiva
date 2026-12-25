use std::{
  collections::{BTreeMap, BTreeSet, HashMap},
  sync::LazyLock,
};

use serde::Deserialize;

use crate::{
  matching::{addresses, extractors::deletion_variants},
  schemas::SCHEMAS,
};

static ADDRESS_PROPERTIES: LazyLock<HashMap<&str, Vec<String>>> = LazyLock::new(|| {
  SCHEMAS
    .iter()
    .map(|(name, schema)| {
      let properties = schema
        .properties(&SCHEMAS)
        .into_iter()
        .filter(|(_, property)| property._type == "address" && property.matchable)
        .map(|(property, _)| property.to_string())
        .collect();

      (name.as_str(), properties)
    })
    .collect()
});

/// Fields yente only keeps in the inverted index, from where they cannot be read back.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum DerivedField {
  NamePartVariants,
  AddressTokens,
  AddressTokenVariants,
}

#[derive(Deserialize)]
struct Source {
  #[serde(default)]
  schema: String,
  #[serde(default)]
  properties: HashMap<String, serde_json::Value>,
}

#[derive(Default, Deserialize)]
struct DocValues {
  #[serde(default)]
  name_parts: Vec<String>,
}

impl DerivedField {
  pub(super) fn from_name(name: &str) -> Option<Self> {
    [Self::NamePartVariants, Self::AddressTokens, Self::AddressTokenVariants].into_iter().find(|field| field.name() == name)
  }

  pub(super) const fn name(self) -> &'static str {
    match self {
      Self::NamePartVariants => "name_part_variants",
      Self::AddressTokens => "address_tokens",
      Self::AddressTokenVariants => "address_token_variants",
    }
  }
}

/// Computes fields again the way yente does when indexing, from what can be read of a document.
pub(super) fn derive(fields: &[DerivedField], source: &str, doc_values: Option<&str>) -> Result<BTreeMap<&'static str, BTreeSet<String>>, serde_json::Error> {
  let doc_values = doc_values.map(serde_json::from_str::<DocValues>).transpose()?.unwrap_or_default();
  let address_tokens = address_tokens(&serde_json::from_str(source)?);

  let values = fields.iter().map(|field| {
    let values = match field {
      DerivedField::NamePartVariants => doc_values.name_parts.iter().flat_map(|part| deletion_variants(part)).collect(),
      DerivedField::AddressTokens => address_tokens.clone(),
      DerivedField::AddressTokenVariants => address_tokens
        .iter()
        .filter(|token| !addresses::is_exact_token(token))
        .flat_map(|token| deletion_variants(token))
        .collect(),
    };

    (field.name(), values)
  });

  Ok(values.filter(|(_, values): &(_, BTreeSet<_>)| !values.is_empty()).collect())
}

fn address_tokens(source: &Source) -> BTreeSet<String> {
  ADDRESS_PROPERTIES
    .get(source.schema.as_str())
    .into_iter()
    .flatten()
    .filter_map(|property| source.properties.get(property)?.as_array())
    .flatten()
    .filter_map(|address| addresses::fingerprint(address.as_str()?))
    .flat_map(|fingerprint| fingerprint.split_whitespace().map(str::to_string).collect::<Vec<_>>())
    .collect()
}

#[cfg(test)]
mod tests {
  use std::collections::BTreeSet;

  use super::DerivedField::*;

  fn set(values: &[&str]) -> BTreeSet<String> {
    values.iter().map(|value| value.to_string()).collect()
  }

  #[test]
  fn derive() {
    let source = r#"{"schema":"Company","properties":{"name":["Abc"],"address":["Main Blvd. 5, Syria"],"notes":["Other Road"]}}"#;
    let derived = super::derive(&[NamePartVariants, AddressTokens, AddressTokenVariants], source, Some(r#"{"name_parts":["abc","de"]}"#)).unwrap();

    assert_eq!(derived["name_part_variants"], set(&["abc", "ab", "ac", "bc", "de"]));
    assert_eq!(derived["address_tokens"], set(&["main", "blvd", "5", "sy"]));
    assert_eq!(derived["address_token_variants"], set(&["main", "ain", "min", "man", "mai", "blvd", "lvd", "bvd", "bld", "blv"]));
  }

  #[test]
  fn derive_skips_empty_and_unrequested_fields() {
    let source = r#"{"schema":"Person","properties":{"name":["Abc"]}}"#;

    assert!(super::derive(&[NamePartVariants, AddressTokens], source, None).unwrap().is_empty());
    assert!(super::derive(&[AddressTokens], source, Some(r#"{"name_parts":["abc"]}"#)).unwrap().is_empty());
  }
}
