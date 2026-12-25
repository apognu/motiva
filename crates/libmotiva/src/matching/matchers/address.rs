use bumpalo::Bump;
use libmotiva_macros::scoring_feature;

use crate::{
  matching::{Detail, Feature, ScoreResult, addresses},
  model::{Entity, HasProperties, PropertyFilter, SearchEntity},
};

#[scoring_feature(AddressEntityMatch, name = "address_entity_match")]
fn score(&self, _bump: &Bump, lhs: &SearchEntity, rhs: &Entity, explain: bool) -> ScoreResult {
  if !lhs.schema.is_a("Address") || !rhs.schema.is_a("Address") {
    return (0.0, explain.then_some(Detail::Note("not an address"))).into();
  }

  let lhs_addresses = lhs.prop_group("address", PropertyFilter::Matchable);
  let rhs_addresses = rhs.prop_group("address", PropertyFilter::Matchable);

  match addresses::match_many(&lhs_addresses, &rhs_addresses, explain) {
    Some(matched) if matched.score > 0.0 => (matched.score, matched.detail.map(|detail| Detail::Labeled("address match", detail.into()))).into(),
    _ => (0.0, explain.then_some(Detail::Note("no address overlap"))).into(),
  }
}

#[cfg(test)]
mod tests {
  use bumpalo::Bump;
  use float_cmp::approx_eq;

  use crate::{
    matching::Feature,
    model::{Entity, SearchEntity},
  };

  fn score(lhs: &str, rhs: &str, explain: bool) -> (f64, Option<String>) {
    let lhs = SearchEntity::builder("Address").properties(&[("full", &[lhs])]).build();
    let rhs = Entity::builder("Address").properties(&[("full", &[rhs])]).build();

    let result = super::AddressEntityMatch.score(&Bump::new(), &lhs, &rhs, explain);

    (result.0, result.1.map(|detail| detail.to_string()))
  }

  #[test]
  fn address_entity_match() {
    assert!(approx_eq!(
      f64,
      score("Sunset Boulevard 12, Los Angeles", "Sunset Blvd 12, Los Angeles", false).0,
      0.973,
      epsilon = 0.001
    ));
    assert!(approx_eq!(
      f64,
      score("No.3, Chabanais avenue, 103-222, Los Angeles", "3 Chabanais ave, 103222, Los Angeles", false).0,
      0.098,
      epsilon = 0.001
    ));
    assert_eq!(score("Bahnhofstr. 12, Berlin", "Bahnhofstr. 12, Berlin", false).0, 1.0);
  }

  #[test]
  fn address_entity_match_details() {
    let lhs = SearchEntity::builder("Person").properties(&[("name", &["x"])]).build();
    let rhs = Entity::builder("Person").properties(&[("name", &["x"])]).build();

    assert_eq!(super::AddressEntityMatch.score(&Bump::new(), &lhs, &rhs, true).1.unwrap().to_string(), "not an address");

    assert_eq!(
      score("Sunset Boulevard 12, Los Angeles", "Sunset Blvd 12, LA", true).1.unwrap(),
      "address match: sunset boulevard~blvd 12 -los -angeles +la"
    );
    assert_eq!(score("Zzzz", "Qqqq", true).1.unwrap(), "no address overlap");
  }
}
