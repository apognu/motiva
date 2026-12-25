//! Port of rigour's name analysis, as used by yente to index names since 5.6.

pub(crate) mod org_types;
pub(crate) mod prefixes;

use itertools::Itertools;

use crate::{
  matching::{
    text::{casefold, string_number, tokenize_name},
    translit::maybe_ascii,
  },
  model::Schema,
  symbols::{
    Symbol, SymbolCategory,
    tagger::{ORG_TAGGER, PERSON_TAGGER, Tagger},
  },
};

/// Shorter legal forms ("AB", "II") are too ambiguous to tell an organization from a person.
const MIN_ORG_CLASS_LENGTH: usize = 3;

const OBJECT_SCHEMAS: &[&str] = &["Vessel", "Asset", "Airplane", "Security"];

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum NameKind {
  Person,
  Organization,
  /// Either a person or an organization.
  Entity,
  Object,
  Unknown,
}

impl From<&Schema> for NameKind {
  fn from(schema: &Schema) -> Self {
    if schema.is_a("Person") {
      NameKind::Person
    } else if schema.is_a("Organization") {
      NameKind::Organization
    } else if schema.is_a("LegalEntity") {
      NameKind::Entity
    } else if OBJECT_SCHEMAS.contains(&schema.as_str()) {
      NameKind::Object
    } else {
      NameKind::Unknown
    }
  }
}

#[derive(Debug, PartialEq)]
pub(crate) struct NamePart {
  /// Form under which the part is indexed.
  pub(crate) comparable: String,
  pub(crate) symbols: Vec<Symbol>,
}

pub(crate) fn analyze(kind: NameKind, name: &str) -> Vec<NamePart> {
  let form = match kind {
    NameKind::Person => casefold(prefixes::strip_person(name)),
    NameKind::Organization | NameKind::Entity => prefixes::strip_org(&org_types::shorten(&casefold(name))).to_string(),
    NameKind::Object => prefixes::strip_object(&casefold(name)).to_string(),
    NameKind::Unknown => casefold(name),
  };

  let tokens = tokenize_name(&form);
  let mut symbols = vec![Vec::new(); tokens.len()];

  match kind {
    NameKind::Person => tag(&PERSON_TAGGER, &tokens, &mut symbols),
    NameKind::Organization => tag(&ORG_TAGGER, &tokens, &mut symbols),

    NameKind::Entity => {
      tag(&ORG_TAGGER, &tokens, &mut symbols);

      if !has_org_class(&tokens) {
        tag(&PERSON_TAGGER, &tokens, &mut symbols);
      }
    }

    NameKind::Object | NameKind::Unknown => {}
  }

  tokens
    .iter()
    .zip(symbols)
    .map(|(token, mut symbols)| {
      let number = integer(token);

      if let Some(number) = number
        && !symbols.iter().any(|symbol| symbol.category == SymbolCategory::Numeric)
      {
        symbols.push(Symbol::new(SymbolCategory::Numeric, number.to_string()));
      }

      NamePart {
        comparable: comparable(token, number),
        symbols: symbols.into_iter().unique().collect(),
      }
    })
    .collect()
}

fn tag(tagger: &Tagger, tokens: &[String], symbols: &mut [Vec<Symbol>]) {
  for tagged in tagger.tag(tokens) {
    for symbols in &mut symbols[tagged.tokens] {
      symbols.push(tagged.symbol.clone());
    }
  }
}

fn has_org_class(tokens: &[String]) -> bool {
  ORG_TAGGER
    .tag(tokens)
    .into_iter()
    .any(|tagged| tagged.symbol.category == SymbolCategory::OrgClass && tokens[tagged.tokens].iter().map(|token| token.chars().count()).sum::<usize>() >= MIN_ORG_CLASS_LENGTH)
}

fn is_numeric(token: &str) -> bool {
  token.chars().all(char::is_numeric)
}

fn integer(token: &str) -> Option<i64> {
  if !is_numeric(token) {
    return None;
  }

  token
    .parse()
    .ok()
    .or_else(|| string_number(token).filter(|value| value.fract() == 0.0 && *value <= i64::MAX as f64).map(|value| value as i64))
}

fn comparable(token: &str, number: Option<i64>) -> String {
  if let Some(number) = number {
    return number.to_string();
  }

  if is_numeric(token) {
    return match token.trim_start_matches('0') {
      "" => "0".to_string(),
      trimmed => trimmed.to_string(),
    };
  }

  maybe_ascii(token)
    .map(|ascii| ascii.chars().filter(|ch| ch.is_alphanumeric()).collect::<String>())
    .filter(|ascii| !ascii.is_empty())
    .unwrap_or_else(|| token.to_string())
}

#[cfg(test)]
mod tests {
  use std::collections::BTreeSet;

  use pyo3::Python;

  use super::{NameKind, analyze};
  use crate::{model::Schema, tests::python::rigour_analyze_name};

  fn comparables(kind: NameKind, name: &str) -> Vec<String> {
    analyze(kind, name).into_iter().map(|part| part.comparable).collect()
  }

  fn symbols(kind: NameKind, name: &str) -> Vec<(String, String)> {
    analyze(kind, name)
      .into_iter()
      .flat_map(|part| part.symbols.into_iter().map(move |symbol| (part.comparable.clone(), symbol.to_string())))
      .collect()
  }

  #[test]
  fn name_kinds() {
    for (schema, kind) in [
      ("Person", NameKind::Person),
      ("Company", NameKind::Organization),
      ("LegalEntity", NameKind::Entity),
      ("Vessel", NameKind::Object),
      ("Address", NameKind::Unknown),
    ] {
      assert_eq!(NameKind::from(&Schema::from(schema)), kind);
    }
  }

  #[test]
  fn analyze_comparables() {
    assert_eq!(comparables(NameKind::Person, "Mr. Bobby O'Brian 007"), vec!["bobby", "obrian", "7"]);
    assert_eq!(comparables(NameKind::Person, "Андрей Ходорковский"), vec!["andrei", "hodorkovsky"]);
    assert_eq!(comparables(NameKind::Person, "김정은"), vec!["gimjeongeun"]);
    assert_eq!(comparables(NameKind::Person, "習近平"), vec!["習近平"]);
    assert_eq!(comparables(NameKind::Organization, "The Gazprom Limited Liability Company"), vec!["gazprom", "llc"]);
    assert_eq!(comparables(NameKind::Object, "M/V Oceanic"), vec!["oceanic"]);
    assert_eq!(comparables(NameKind::Unknown, "00000000000000000000123"), vec!["123"]);
    assert_eq!(comparables(NameKind::Person, " - "), Vec::<String>::new());
  }

  #[test]
  fn analyze_symbols() {
    assert!(symbols(NameKind::Person, "Овсей").contains(&("ovsei".into(), "NAME:Q10000006".into())));
    assert_eq!(symbols(NameKind::Object, "Ocean 123456"), vec![("123456".into(), "NUM:123456".into())]);

    // A clear legal form rules out that the name is a person's.
    assert!(symbols(NameKind::Entity, "Ovsei").contains(&("ovsei".into(), "NAME:Q10000006".into())));
    assert_eq!(symbols(NameKind::Entity, "Ovsei LLC"), vec![("llc".into(), "ORGCLS:LLC".into())]);
  }

  #[test]
  #[serial_test::serial]
  fn against_rigour() {
    Python::initialize();

    let names = [
      (NameKind::Person, "Михаил Ходорковский"),
      (NameKind::Person, "Андрей Сергеевич Щёлоков"),
      (NameKind::Person, "Дмитрий Харитонов"),
      (NameKind::Person, "Володимир Зеленський"),
      (NameKind::Person, "김정은"),
      (NameKind::Person, "გიორგი მარგველაშვილი"),
      (NameKind::Person, "Գևորգ Հարությունյան"),
      (NameKind::Person, "ԼԵՒՈՆ Ուզունյան"),
      (NameKind::Person, "Χρήστος Παπαδόπουλος"),
      (NameKind::Person, "محمد بن سلمان"),
      (NameKind::Person, "नरेन्द्र मोदी"),
      (NameKind::Person, "習近平"),
      (NameKind::Person, "Prof. Dr. Jean-Luc O'Neil III"),
      (NameKind::Organization, "Gazprom Limited Liability Company"),
      (NameKind::Organization, "The Republic of South Africa Holding Bank"),
      (NameKind::Organization, "ООО Хлебозавод № 3"),
      (NameKind::Organization, "Общество с ограниченной ответственностью Ромашка"),
      (NameKind::Organization, "Weiß & Söhne Gesellschaft mit beschränkter Haftung"),
      (NameKind::Entity, "Joe Smith LLC"),
      (NameKind::Entity, "Schmidt AG 007"),
      (NameKind::Object, "M/V Ocean Star 3"),
      (NameKind::Unknown, "Second ١٢ Half 12345678901234567890123"),
    ];

    for (kind, name) in names {
      let parts = analyze(kind, name);
      let expected = rigour_analyze_name(kind, name).unwrap();

      assert_eq!(
        parts.iter().map(|part| part.comparable.clone()).collect::<Vec<_>>(),
        expected.iter().map(|(part, _)| part.clone()).collect::<Vec<_>>()
      );

      for (part, (_, expected)) in parts.iter().zip(expected) {
        // Debug builds only embed an excerpt of the names known to rigour.
        let comparable = |symbols: BTreeSet<String>| symbols.into_iter().filter(|symbol| !symbol.starts_with("NAME:Q")).collect::<BTreeSet<_>>();

        let actual = part.symbols.iter().map(|symbol| symbol.to_string()).collect::<BTreeSet<_>>();

        assert!(actual.is_subset(&expected), "{name}: {actual:?} vs {expected:?}");
        assert_eq!(comparable(actual), comparable(expected), "{name}: {}", part.comparable);
      }
    }
  }
}
