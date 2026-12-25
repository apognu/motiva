use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};
use unicode_normalization::UnicodeNormalization;

use crate::{
  HasProperties, MotivaError,
  matching::{
    addresses,
    extractors::{VARIANT_LENGTHS, deletion_variants},
    names::{self, NameKind},
    text::casefold,
  },
  model::{PropertyFilter, SearchEntity},
  schemas::SCHEMAS,
};

const NAME_PART_BOOST: f64 = 1.0;
const VARIANTS_BOOST: f64 = 6.0;
const SYMBOL_BOOST: f64 = 0.9;
const JOINED_BOOST: f64 = 1.0;
const WEAK_ALIAS_BOOST: f64 = 0.9;
const ADDRESS_BOOST: f64 = 1.0;

const MAX_VARIANT_PARTS: usize = 16;
const MAX_SYMBOL_PARTS: usize = 24;
const MAX_NAME_CLAUSES: usize = 900;
const MAX_SYMBOLS_PER_PART: usize = 30;

pub(super) fn build_shoulds(entity: &SearchEntity) -> Result<Vec<Value>, MotivaError> {
  let mut should = names_query(entity)?;

  let schema = SCHEMAS.get(entity.schema.as_str()).ok_or_else(|| MotivaError::InvalidSchema(entity.schema.as_str().to_string()))?;
  let properties = schema.properties(&SCHEMAS);

  for (property, values) in &entity.properties {
    let Some(prop) = properties.get(property) else {
      continue;
    };

    if !prop.matchable {
      continue;
    }

    let Some((group, boost)) = type_group(&prop._type) else {
      continue;
    };

    for value in values {
      should.push(term(group, value, boost));
    }
  }

  should.extend(address_query(&entity.prop_group("address", PropertyFilter::Matchable)));

  Ok(should)
}

/// Retrieves candidates sharing fingerprint tokens, each address weighing the same regardless of
/// its length, with typo-tolerant variants for word tokens only.
fn address_query(addresses: &[String]) -> Vec<Value> {
  let token_sets = addresses
    .iter()
    .filter_map(|address| addresses::fingerprint(address))
    .map(|fingerprint| fingerprint.split_whitespace().map(str::to_string).collect::<BTreeSet<_>>())
    .collect::<BTreeSet<_>>();

  let mut should = Vec::new();

  for tokens in token_sets {
    let boost = ADDRESS_BOOST / tokens.len() as f64;

    for token in &tokens {
      let exact = term("address_tokens", token, boost);

      if addresses::is_exact_token(token) {
        should.push(exact);
      } else {
        should.push(json!({ "dis_max": { "queries": [exact, terms("address_token_variants", deletion_variants(token), boost)] } }));
      }
    }
  }

  should
}

fn type_group(type_: &str) -> Option<(&'static str, f64)> {
  Some(match type_ {
    "identifier" => ("identifiers", 8.0),
    "phone" => ("phones", 3.0),
    "email" => ("emails", 3.0),
    "country" => ("countries", 1.5),
    "date" => ("dates", 1.0),
    "checksum" => ("checksums", 1.0),
    "entity" => ("entities", 1.0),
    "ip" => ("ips", 1.0),
    "url" => ("urls", 1.0),
    _ => return None,
  })
}

fn names_query(entity: &SearchEntity) -> Result<Vec<Value>, MotivaError> {
  let kind = NameKind::from(&entity.schema);

  let mut part_symbols = BTreeMap::<String, BTreeSet<String>>::new();
  let mut given_parts = BTreeSet::new();
  let mut joined = BTreeSet::new();

  for name in entity.prop_group("name", PropertyFilter::Matchable).iter() {
    let parts = names::analyze(kind, &name.nfc().collect::<String>());

    if !parts.is_empty() {
      joined.insert(parts.iter().map(|part| part.comparable.as_str()).collect::<String>());
    }

    if !entity.combined_names.contains(name) {
      given_parts.extend(parts.iter().map(|part| part.comparable.clone()));
    }

    for part in parts {
      part_symbols.entry(part.comparable).or_default().extend(part.symbols.iter().map(|symbol| symbol.to_string()));
    }
  }

  // Names we combined ourselves must not degrade how the given ones are searched.
  let within_limit = |part: &str, limit: usize| {
    let count = if given_parts.contains(part) { given_parts.len() } else { part_symbols.len() };

    count <= limit
  };

  let has_symbols = |part: &str| within_limit(part, MAX_SYMBOL_PARTS);
  let has_variants = |part: &str| within_limit(part, MAX_VARIANT_PARTS) && VARIANT_LENGTHS.contains(&part.chars().count());

  let variant_count = part_symbols.keys().filter(|part| has_variants(part)).count();
  let symbol_count = part_symbols
    .iter()
    .filter(|(part, _)| has_symbols(part))
    .map(|(_, symbols)| symbols.len().min(MAX_SYMBOLS_PER_PART))
    .sum::<usize>();

  let clause_count = part_symbols.len() + variant_count + symbol_count + usize::from(!joined.is_empty());

  if clause_count > MAX_NAME_CLAUSES {
    return Err(MotivaError::QueryTooComplex(format!("names require {clause_count} clauses, at most {MAX_NAME_CLAUSES} are allowed")));
  }

  let mut should = Vec::with_capacity(part_symbols.len() + 1);

  for (part, symbols) in &part_symbols {
    let mut channels = vec![term("name_parts", part, NAME_PART_BOOST)];

    if has_variants(part) {
      channels.push(terms("name_part_variants", deletion_variants(part), VARIANTS_BOOST));
    }

    if has_symbols(part) && !symbols.is_empty() {
      let queries = symbols.iter().take(MAX_SYMBOLS_PER_PART).map(|id| term("name_symbols", id, 1.0)).collect::<Vec<_>>();

      channels.push(json!({ "dis_max": { "queries": queries, "boost": SYMBOL_BOOST } }));
    }

    match channels.len() {
      1 => should.extend(channels),
      _ => should.push(json!({ "dis_max": { "queries": channels, "tie_breaker": 0.0 } })),
    }
  }

  if !joined.is_empty() {
    should.push(terms("name_joined", joined, JOINED_BOOST));
  }

  for weak in weak_names(entity) {
    should.push(term("name_parts", &weak, WEAK_ALIAS_BOOST));
  }

  Ok(should)
}

fn weak_names(entity: &SearchEntity) -> BTreeSet<String> {
  let Some(schema) = SCHEMAS.get(entity.schema.as_str()) else {
    return BTreeSet::new();
  };

  let properties = schema.properties(&SCHEMAS);

  entity
    .properties
    .iter()
    .filter(|(property, _)| properties.get(*property).is_some_and(|prop| prop._type == "name" && !prop.matchable))
    .flat_map(|(_, values)| values.iter().map(|value| casefold(value)))
    .collect()
}

fn term(field: &str, value: &str, boost: f64) -> Value {
  json!({ "term": { field: { "value": value, "boost": boost } } })
}

fn terms(field: &str, values: impl IntoIterator<Item = String>, boost: f64) -> Value {
  json!({ "terms": { field: values.into_iter().collect::<Vec<_>>(), "boost": boost } })
}

#[cfg(test)]
mod tests {
  use serde_json::{Value, json};
  use serde_json_assert::assert_json_include;

  use crate::{MotivaError, model::SearchEntity};

  fn part_clause<'c>(should: &'c [Value], part: &str) -> &'c Value {
    should
      .iter()
      .find(|clause| clause["dis_max"]["queries"][0]["term"]["name_parts"]["value"] == part)
      .unwrap_or_else(|| panic!("no clause for {part}"))
  }

  fn part_symbols(should: &[Value], part: &str) -> Vec<String> {
    part_clause(should, part)["dis_max"]["queries"]
      .as_array()
      .unwrap()
      .iter()
      .filter_map(|channel| channel.get("dis_max"))
      .flat_map(|dis_max| dis_max["queries"].as_array().unwrap())
      .map(|query| query["term"]["name_symbols"]["value"].as_str().unwrap().to_string())
      .collect()
  }

  #[test]
  fn person_shoulds() {
    let entity = SearchEntity::builder("Person")
      .properties(&[
        ("name", &["Vladimir Putin"]),
        ("alias", &["Mr. Vladimir Vladimirovich Putin"]),
        ("weakAlias", &["Vova"]),
        ("birthDate", &["1952-10-07"]),
        ("nationality", &["ru"]),
        ("idNumber", &["1234"]),
        ("phone", &["+44 20 7946 0958"]),
      ])
      .build();

    let should = super::build_shoulds(&entity).unwrap();

    assert!(should.iter().all(|clause| clause.get("match").and_then(|m| m.get("names")).is_none()));

    assert_json_include!(actual: part_clause(&should, "putin"), expected: json!({ "dis_max": { "queries": [{ "term": { "name_parts": { "value": "putin" } } }] } }));

    assert_json_include!(
      actual: part_clause(&should, "vladimir"),
      expected: json!({ "dis_max": { "queries": [{ "term": { "name_parts": { "value": "vladimir", "boost": 1.0 } } }, { "terms": { "boost": 6.0 } }], "tie_breaker": 0.0 } })
    );

    assert_json_include!(actual: part_clause(&should, "vladimirovich"), expected: json!({ "dis_max": { "queries": [{ "term": { "name_parts": { "value": "vladimirovich" } } }] } }));

    assert!(should.contains(&json!({ "terms": { "name_joined": ["vladimirputin", "vladimirvladimirovichputin"], "boost": 1.0 } })));
    assert!(should.contains(&json!({ "term": { "name_parts": { "value": "vova", "boost": 0.9 } } })));
    assert!(should.contains(&json!({ "term": { "dates": { "value": "1952-10-07", "boost": 1.0 } } })));
    assert!(should.contains(&json!({ "term": { "countries": { "value": "ru", "boost": 1.5 } } })));
    assert!(should.contains(&json!({ "term": { "identifiers": { "value": "1234", "boost": 8.0 } } })));
    assert!(should.contains(&json!({ "term": { "phones": { "value": "+442079460958", "boost": 3.0 } } })));
  }

  #[test]
  fn address_shoulds() {
    let entity = SearchEntity::builder("Address")
      .properties(&[("full", &["Main Boulevard 5, Damascus, Syria", "Main Blvd. 5, Damascus, Syria"])])
      .build();
    let should = super::build_shoulds(&entity).unwrap();

    let addresses = should.iter().filter(|clause| clause.to_string().contains("address_tokens")).collect::<Vec<_>>();

    assert_eq!(addresses.len(), 5);
    assert!(should.contains(&json!({ "term": { "address_tokens": { "value": "5", "boost": 0.2 } } })));
    assert!(should.contains(&json!({ "term": { "address_tokens": { "value": "sy", "boost": 0.2 } } })));

    assert_json_include!(
      actual: addresses.iter().find(|clause| clause.to_string().contains("\"damascus\"")).unwrap(),
      expected: json!({ "dis_max": { "queries": [{ "term": { "address_tokens": { "value": "damascus", "boost": 0.2 } } }, { "terms": { "boost": 0.2 } }] } })
    );
  }

  #[test]
  fn short_parts_have_no_variants() {
    let entity = SearchEntity::builder("Vessel").properties(&[("name", &["Al Xa"])]).build();
    let should = super::build_shoulds(&entity).unwrap();

    assert_eq!(
      should,
      vec![
        json!({ "term": { "name_parts": { "value": "al", "boost": 1.0 } } }),
        json!({ "term": { "name_parts": { "value": "xa", "boost": 1.0 } } }),
        json!({ "terms": { "name_joined": ["alxa"], "boost": 1.0 } }),
      ]
    );
  }

  #[test]
  fn organization_symbols() {
    let entity = SearchEntity::builder("Company").properties(&[("name", &["Gazprom Holding LLC 3"])]).build();
    let should = super::build_shoulds(&entity).unwrap();

    assert_eq!(part_symbols(&should, "holding"), vec!["SYMBOL:HOLDING"]);
    assert_eq!(part_symbols(&should, "llc"), vec!["ORGCLS:LLC"]);
    assert_eq!(part_symbols(&should, "3"), vec!["NUM:3"]);

    assert_json_include!(
      actual: part_clause(&should, "3"),
      expected: json!({ "dis_max": { "queries": [{ "term": { "name_parts": { "value": "3" } } }, { "dis_max": { "boost": 0.9 } }] } })
    );
  }

  #[test]
  fn symbols_bridge_scripts() {
    let symbols = |name: &str, part: &str| {
      let entity = SearchEntity::builder("Person").properties(&[("name", &[name])]).build();

      part_symbols(&super::build_shoulds(&entity).unwrap(), part)
    };

    assert!(symbols("Овсей Петров", "ovsei").contains(&"NAME:Q10000006".to_string()));
    assert!(symbols("Ovsey Petrov", "ovsey").contains(&"NAME:Q10000006".to_string()));
  }

  #[test]
  fn too_many_variants_are_skipped() {
    let name = (0..17).map(|index| format!("name{index:02}")).collect::<Vec<_>>().join(" ");
    let entity = SearchEntity::builder("Vessel").properties(&[("name", &[name.as_str()])]).build();
    let should = super::build_shoulds(&entity).unwrap();

    assert!(should.iter().all(|clause| clause.get("dis_max").is_none()));
  }

  #[test]
  fn combined_names_do_not_degrade_given_names() {
    let has_variants = |should: &[Value], part: &str| serde_json::to_string(should).unwrap().contains(&format!("\"{}\"", &part[1..]));

    let first_names = ["Alpha", "Bravo", "Charlie", "Delta", "Foxtrot", "Hotel", "India", "Juliet"];
    let last_names = ["Kilo", "Lima", "Mike", "November", "Oscar", "Papa", "Quebec", "Romeo", "Sierra"];

    let entity = SearchEntity::builder("Person")
      .properties(&[("name", &["Vladimir Putin"]), ("firstName", &first_names), ("lastName", &last_names)])
      .build();

    let should = super::build_shoulds(&entity).unwrap();

    assert!(has_variants(&should, "vladimir"));
    assert!(!has_variants(&should, "november"));

    let entity = SearchEntity::builder("Person")
      .properties(&[("name", &["Vladimir Putin"]), ("firstName", &["Charlie"]), ("lastName", &["November"])])
      .build();

    let should = super::build_shoulds(&entity).unwrap();

    assert!(has_variants(&should, "vladimir"));
    assert!(has_variants(&should, "november"));

    let given = first_names.iter().chain(&last_names).copied().collect::<Vec<_>>().join(" ");

    let entity = SearchEntity::builder("Person").properties(&[("name", &[given.as_str()])]).build();

    assert!(!has_variants(&super::build_shoulds(&entity).unwrap(), "november"));
  }

  #[test]
  fn too_many_clauses_fail() {
    let names = (0..1000).map(|index| format!("name{index:04}")).collect::<Vec<_>>();
    let names = names.iter().map(String::as_str).collect::<Vec<_>>();
    let entity = SearchEntity::builder("Vessel").properties(&[("name", &[names.join(" ").as_str()]), ("alias", &names)]).build();

    assert!(matches!(super::build_shoulds(&entity), Err(MotivaError::QueryTooComplex(_))));
  }
}
