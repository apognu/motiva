use std::{
  collections::{BTreeMap, BTreeSet, HashMap},
  io::BufReader,
  ops::Range,
  sync::LazyLock,
};

use serde::{Deserialize, de::DeserializeOwned};
use serde_jsonlines::JsonLinesReader;

use crate::{
  matching::{
    needles::Needles,
    replacers::RigourData,
    text::{casefold, tokenize_name},
  },
  symbols::{Symbol, SymbolCategory},
};

pub(crate) static ORG_TAGGER: LazyLock<Tagger> = LazyLock::new(|| {
  let mut builder = Builder::default();

  builder.add_ordinals();
  builder.add_org_symbols();
  builder.add_org_types();
  builder.add_territories();

  builder.build()
});

pub(crate) static PERSON_TAGGER: LazyLock<Tagger> = LazyLock::new(|| {
  let mut builder = Builder::default();

  builder.add_ordinals();
  builder.add_person_symbols();
  builder.add_person_names();

  builder.build()
});

pub(crate) struct Tagger(Needles<Vec<Symbol>>);

pub(crate) struct Tagged<'t> {
  pub(crate) tokens: Range<usize>,
  pub(crate) symbol: &'t Symbol,
}

impl Tagger {
  /// Finds the known phrases among the tokens of a casefolded name.
  pub(crate) fn tag(&self, tokens: &[String]) -> Vec<Tagged<'_>> {
    let mut bounds = Vec::with_capacity(tokens.len());
    let mut offset = 0;

    for token in tokens {
      bounds.push(offset..offset + token.len());
      offset += token.len() + 1;
    }

    self
      .0
      .find_overlapping(&tokens.join(" "))
      .filter_map(|found| {
        let first = bounds.iter().position(|bound| bound.start == found.start)?;
        let last = bounds.iter().position(|bound| bound.end == found.end)?;

        Some(found.payload.iter().map(move |symbol| Tagged { tokens: first..last + 1, symbol }))
      })
      .flatten()
      .collect()
  }

  /// Splits a name into its tokens, followed by the known phrases it contains.
  pub(crate) fn tag_name(&self, name: &str) -> Vec<(String, Option<Symbol>)> {
    let tokens = tokenize_name(&casefold(name));
    let tagged = self
      .tag(&tokens)
      .into_iter()
      .map(|tagged| (tokens[tagged.tokens].join(" "), Some(tagged.symbol.clone())))
      .collect::<Vec<_>>();

    tokens.into_iter().map(|token| (token, None)).chain(tagged).collect()
  }
}

#[derive(Deserialize)]
struct Ordinal {
  forms: Vec<String>,
  number: u32,
}

#[derive(Deserialize)]
struct SymbolsDictionary {
  org_symbols: BTreeMap<String, Vec<String>>,
  org_domains: BTreeMap<String, Vec<String>>,
  person_symbols: BTreeMap<String, Vec<String>>,
  person_name_parts: BTreeMap<String, Vec<String>>,
  person_nick: BTreeMap<String, Vec<String>>,
}

#[derive(Deserialize)]
struct OrgType {
  display: Option<String>,
  compare: Option<String>,
  generic: Option<String>,
  #[serde(default)]
  aliases: Vec<String>,
}

#[derive(Deserialize)]
struct Territory {
  code: String,
  name: String,
  full_name: Option<String>,
  #[serde(default)]
  names_strong: Vec<String>,
}

fn read_json<T: DeserializeOwned>(path: &str) -> T {
  let file = RigourData::get(path).unwrap_or_else(|| panic!("could not read {path}"));

  serde_json::from_slice(&file.data).unwrap_or_else(|err| panic!("could not parse {path}: {err}"))
}

/// Phrases are normalized like the names they are looked up in.
fn normalize(phrase: &str) -> String {
  tokenize_name(&casefold(phrase)).join(" ")
}

#[derive(Default)]
struct Builder {
  phrases: HashMap<String, Vec<Symbol>>,
}

impl Builder {
  fn add(&mut self, phrase: String, symbol: &Symbol) {
    if phrase.is_empty() {
      return;
    }

    let symbols = self.phrases.entry(phrase).or_default();

    if !symbols.contains(symbol) {
      symbols.push(symbol.clone());
    }
  }

  fn add_group(&mut self, category: SymbolCategory, group: BTreeMap<String, Vec<String>>) {
    for (key, phrases) in group {
      let symbol = Symbol::new(category, key.to_uppercase());

      for phrase in phrases {
        self.add(normalize(&phrase), &symbol);
      }
    }
  }

  fn add_ordinals(&mut self) {
    for ordinal in read_json::<Vec<Ordinal>>("text/ordinals.json") {
      let symbol = Symbol::new(SymbolCategory::Numeric, ordinal.number.to_string());

      for form in ordinal.forms {
        self.add(normalize(&form), &symbol);
      }
    }
  }

  fn add_org_symbols(&mut self) {
    let dictionary = read_json::<SymbolsDictionary>("names/symbols.json");

    self.add_group(SymbolCategory::Symbol, dictionary.org_symbols);
    self.add_group(SymbolCategory::Domain, dictionary.org_domains);
  }

  fn add_org_types(&mut self) {
    for org_type in read_json::<Vec<OrgType>>("names/org_types.json") {
      let Some(generic) = org_type.generic else {
        continue;
      };

      let symbol = Symbol::new(SymbolCategory::OrgClass, generic);

      for phrase in org_type.display.iter().chain(&org_type.compare).chain(&org_type.aliases) {
        self.add(normalize(phrase), &symbol);
      }
    }
  }

  fn add_territories(&mut self) {
    let file = RigourData::get("territories/data.jsonl").expect("could not read territories");

    for territory in JsonLinesReader::new(BufReader::new(file.data.as_ref())).read_all::<Territory>() {
      let territory = territory.expect("could not parse territories");
      let symbol = Symbol::new(SymbolCategory::Location, territory.code);

      for name in [territory.name].iter().chain(&territory.full_name).chain(&territory.names_strong) {
        self.add(normalize(name), &symbol);
      }
    }
  }

  fn add_person_symbols(&mut self) {
    let dictionary = read_json::<SymbolsDictionary>("names/symbols.json");

    self.add_group(SymbolCategory::Symbol, dictionary.person_symbols);
    self.add_group(SymbolCategory::Name, dictionary.person_name_parts);
    self.add_group(SymbolCategory::Nick, dictionary.person_nick);
  }

  fn add_person_names(&mut self) {
    let file = RigourData::get("names/person_names.txt").expect("could not read person names dictionary");

    for line in String::from_utf8_lossy(&file.data).lines() {
      let Some((names, id)) = line.trim().rsplit_once(" => ") else {
        continue;
      };

      let symbol = Symbol::new(SymbolCategory::Name, id);
      let names = names.split(", ").map(normalize).filter(|name| !name.is_empty()).collect::<BTreeSet<_>>();

      // A name that is only equivalent to itself brings nothing over comparing it directly.
      if names.len() < 2 {
        continue;
      }

      for name in names {
        self.add(name, &symbol);
      }
    }
  }

  fn build(self) -> Tagger {
    Tagger(Needles::new(self.phrases))
  }
}

#[cfg(test)]
mod tests {
  use crate::symbols::tagger::{ORG_TAGGER, PERSON_TAGGER, Tagger};

  fn tag(tagger: &Tagger, name: &str) -> Vec<(String, String)> {
    tagger.tag_name(name).into_iter().filter_map(|(text, symbol)| Some((text, symbol?.to_string()))).collect()
  }

  fn tagged(text: &str, symbol: &str) -> (String, String) {
    (text.to_string(), symbol.to_string())
  }

  #[test]
  fn person_names() {
    assert!(tag(&PERSON_TAGGER, "Ovsei Petrov").contains(&tagged("ovsei", "NAME:Q10000006")));
    assert!(tag(&PERSON_TAGGER, "ОВСЕЙ Петров").contains(&tagged("овсей", "NAME:Q10000006")));
  }

  #[test]
  fn org_symbols() {
    assert!(tag(&ORG_TAGGER, "Gazprom Holding").contains(&tagged("holding", "SYMBOL:HOLDING")));
    assert!(tag(&ORG_TAGGER, "Saudi Arabia Bank").contains(&tagged("bank", "DOMAIN:BANK")));
  }

  #[test]
  fn phrases_of_several_words() {
    assert!(tag(&ORG_TAGGER, "Saudi Arabia Bank").contains(&tagged("saudi arabia", "LOC:sa")));
    assert!(tag(&ORG_TAGGER, "Gazprom Limited Liability Company").contains(&tagged("limited liability company", "ORGCLS:LLC")));
  }

  #[test]
  fn token_positions() {
    let tokens = ["bank", "of", "saudi", "arabia"].map(str::to_string);
    let positions = ORG_TAGGER
      .tag(&tokens)
      .into_iter()
      .filter(|tagged| tagged.symbol.id == "sa")
      .map(|tagged| tagged.tokens)
      .collect::<Vec<_>>();

    assert_eq!(positions, vec![2..4]);
  }
}
