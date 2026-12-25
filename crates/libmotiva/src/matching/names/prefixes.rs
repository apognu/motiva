use std::sync::LazyLock;

use itertools::Itertools;
use regex::Regex;
use serde::Deserialize;

use crate::matching::replacers::RigourData;

pub(crate) static PREFIXES: LazyLock<Prefixes> = LazyLock::new(|| {
  let file = RigourData::get("names/stopwords.json").expect("could not read name prefixes");
  let dictionary = serde_json::from_slice::<PrefixDictionary>(&file.data).expect("could not parse name prefixes");

  Prefixes {
    person: build(&dictionary.person_name_prefixes),
    org: build(&dictionary.org_name_prefixes),
    object: build(&dictionary.obj_name_prefixes),
  }
});

pub(crate) struct Prefixes {
  person: Regex,
  org: Regex,
  object: Regex,
}

#[derive(Deserialize)]
struct PrefixDictionary {
  person_name_prefixes: Vec<String>,
  org_name_prefixes: Vec<String>,
  obj_name_prefixes: Vec<String>,
}

fn build(prefixes: &[String]) -> Regex {
  let prefixes = prefixes.iter().map(|prefix| regex::escape(prefix)).join("|");

  Regex::new(&format!(r"(?i)^\W*(({prefixes})\.?\s+)*")).expect("could not build name prefixes")
}

fn strip<'n>(prefix: &Regex, name: &'n str) -> &'n str {
  &name[prefix.find(name).map_or(0, |found| found.end())..]
}

pub(super) fn strip_person(name: &str) -> &str {
  strip(&PREFIXES.person, name)
}

pub(super) fn strip_org(name: &str) -> &str {
  strip(&PREFIXES.org, name)
}

pub(super) fn strip_object(name: &str) -> &str {
  strip(&PREFIXES.object, name)
}

#[cfg(test)]
mod tests {
  #[test]
  fn strip() {
    assert_eq!(super::strip_person("Mr. Dr. John Smith"), "John Smith");
    assert_eq!(super::strip_person("Drake"), "Drake");
    assert_eq!(super::strip_org("the charitable trust"), "charitable trust");
    assert_eq!(super::strip_object("m/v oceanic"), "oceanic");
  }
}
