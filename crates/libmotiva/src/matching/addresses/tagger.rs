use std::{
  collections::{BTreeMap, HashMap, HashSet},
  io::BufReader,
  sync::LazyLock,
};

use serde::Deserialize;
use serde_jsonlines::JsonLinesReader;

use crate::matching::{
  needles::{Match, Needles},
  replacers::RigourData,
  text::{casefold, numeric_value, tokenize_address},
};

pub(crate) static ADDRESS_TAGGER: LazyLock<AddressTagger> = LazyLock::new(build_tagger);

static TERRITORIES: LazyLock<Vec<Territory>> = LazyLock::new(|| {
  let file = RigourData::get("territories/data.jsonl").expect("could not read territories");

  JsonLinesReader::new(BufReader::new(file.data.as_ref()))
    .read_all::<Territory>()
    .collect::<Result<_, _>>()
    .expect("could not parse territories")
});

pub(crate) static TERRITORY_CODES: LazyLock<HashSet<&'static str>> = LazyLock::new(|| TERRITORIES.iter().map(|territory| territory.code.as_str()).collect());

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Tag {
  Keyword(String),
  Ordinal(u32),
  Territory(Vec<String>),
}

pub(crate) struct AddressTagger(Needles<Tag>);

impl AddressTagger {
  #[cfg(test)]
  pub(crate) fn len(&self) -> usize {
    self.0.len()
  }

  pub(super) fn find(&self, text: &str) -> Vec<Match<'_, Tag>> {
    self.0.find(text)
  }
}

/// Phrases are normalized like the addresses they are looked up in.
fn normalize(phrase: &str) -> Option<String> {
  Some(tokenize_address(&casefold(phrase)).join(" ")).filter(|phrase| !phrase.is_empty())
}

#[derive(Deserialize)]
struct Ordinal {
  forms: Vec<String>,
  number: u32,
}

#[derive(Deserialize)]
struct Territory {
  code: String,
  name: String,
  full_name: Option<String>,
  #[serde(default)]
  names_strong: Vec<String>,
  #[serde(default)]
  names_weak: Vec<String>,
}

#[derive(Default)]
struct Entry {
  keyword: Option<String>,
  ordinal: Option<u32>,
  codes: Vec<String>,
}

#[derive(Default)]
struct Builder {
  entries: HashMap<String, Entry>,
}

impl Builder {
  fn entry(&mut self, phrase: &str) -> Option<&mut Entry> {
    normalize(phrase).map(|key| self.entries.entry(key).or_default())
  }

  fn add_keyword(&mut self, alias: &str, canonical: &str) {
    if let Some(entry) = self.entry(alias) {
      entry.keyword.get_or_insert_with(|| canonical.to_string());
    }
  }

  /// Only admits ordinal forms with a numeric character, since bare words ("first", "один") are
  /// too ambiguous, and rejects forms that look like a unit letter or postcode district ("1a").
  fn add_ordinal(&mut self, form: &str, number: u32) {
    if !form.chars().any(|ch| numeric_value(ch).is_some()) {
      return;
    }

    let Some(key) = normalize(form) else {
      return;
    };

    if is_digits_plus_letter(&key) {
      return;
    }

    self.entries.entry(key).or_default().ordinal.get_or_insert(number);
  }

  fn add_territory(&mut self, name: &str, code: &str) {
    if let Some(entry) = self.entry(name)
      && !entry.codes.iter().any(|existing| existing == code)
    {
      entry.codes.push(code.to_string());
    }
  }

  fn build(self) -> AddressTagger {
    AddressTagger(Needles::new(self.entries.into_iter().map(|(phrase, entry)| {
      let tag = match (entry.keyword, entry.ordinal) {
        (Some(canonical), _) => Tag::Keyword(canonical),
        (None, Some(number)) => Tag::Ordinal(number),
        (None, None) => Tag::Territory(entry.codes),
      };

      (phrase, tag)
    })))
  }
}

fn is_digits_plus_letter(key: &str) -> bool {
  let compact = key.chars().filter(|ch| *ch != ' ').collect::<Vec<_>>();

  match compact.split_last() {
    Some((last, digits)) => last.is_ascii_lowercase() && !digits.is_empty() && digits.iter().all(char::is_ascii_digit),
    None => false,
  }
}

fn build_tagger() -> AddressTagger {
  let mut builder = Builder::default();

  let forms = RigourData::get("addresses/forms.json").expect("could not read address forms");
  let forms = serde_json::from_slice::<BTreeMap<String, Vec<String>>>(&forms.data).expect("could not parse address forms");

  for (canonical, aliases) in &forms {
    builder.add_keyword(canonical, canonical);

    for alias in aliases {
      builder.add_keyword(alias, canonical);
    }
  }

  let ordinals = RigourData::get("text/ordinals.json").expect("could not read ordinals");
  let ordinals = serde_json::from_slice::<Vec<Ordinal>>(&ordinals.data).expect("could not parse ordinals");

  for ordinal in &ordinals {
    for form in &ordinal.forms {
      builder.add_ordinal(form, ordinal.number);
    }
  }

  for territory in TERRITORIES.iter() {
    let names = [&territory.name].into_iter().chain(&territory.full_name).chain(&territory.names_strong).chain(&territory.names_weak);

    for name in names {
      builder.add_territory(name, &territory.code);
    }
  }

  builder.build()
}

#[cfg(test)]
mod tests {
  use super::{ADDRESS_TAGGER, Tag};

  fn tag(text: &str) -> Option<Tag> {
    ADDRESS_TAGGER.find(text).into_iter().find(|m| m.start == 0 && m.end == text.len()).map(|m| m.payload.clone())
  }

  #[test]
  fn keywords() {
    assert_eq!(tag("boulevard"), Some(Tag::Keyword("blvd".into())));
    assert_eq!(tag("blvd"), Some(Tag::Keyword("blvd".into())));
    assert_eq!(tag("шоссе"), Some(Tag::Keyword("hwy".into())));
    assert_eq!(tag("№"), Some(Tag::Keyword("no".into())));
    assert_eq!(tag("&"), Some(Tag::Keyword("&".into())));
    assert_eq!(tag("gerard"), None);
  }

  #[test]
  fn ordinals() {
    assert_eq!(tag("30th"), Some(Tag::Ordinal(30)));
    assert_eq!(tag("1 й"), Some(Tag::Ordinal(1)));
    assert_eq!(tag("1a"), None);
  }

  #[test]
  fn territories() {
    assert_eq!(tag("saudi arabia"), Some(Tag::Territory(vec!["sa".into()])));
    assert_eq!(tag("syrian arab republic"), Some(Tag::Territory(vec!["sy".into()])));

    assert!(super::TERRITORY_CODES.contains("sy"));
  }

  #[test]
  fn boundaries() {
    assert!(ADDRESS_TAGGER.find("blvdx").is_empty());
    assert!(ADDRESS_TAGGER.find("xblvd").is_empty());
    assert_eq!(ADDRESS_TAGGER.find("main blvd").len(), 1);
  }
}
