use std::{collections::HashMap, sync::LazyLock};

use serde::Deserialize;

use crate::matching::{needles::Needles, replacers::RigourData, text::casefold};

pub(crate) static SHORT_FORMS: LazyLock<Needles<String>> = LazyLock::new(|| {
  let file = RigourData::get("names/org_types.json").expect("could not read org types dictionary");
  let org_types = serde_json::from_slice::<Vec<OrgType>>(&file.data).expect("could not parse org types dictionary");

  let mut forms = HashMap::new();

  for org_type in org_types {
    let display = org_type.display.as_deref().map(casefold);

    // An empty form is meaningful, those legal forms are removed from names.
    let Some(short) = org_type.compare.as_deref().map(casefold).or_else(|| display.clone()) else {
      continue;
    };

    for alias in org_type.aliases {
      forms.insert(casefold(&alias), short.clone());
    }

    if let Some(display) = display {
      forms.entry(display).or_insert(short);
    }
  }

  Needles::new(forms)
});

#[derive(Deserialize)]
struct OrgType {
  display: Option<String>,
  compare: Option<String>,
  #[serde(default)]
  aliases: Vec<String>,
}

/// Replaces legal forms with their short form in a casefolded name.
pub(super) fn shorten(name: &str) -> String {
  let mut output = String::with_capacity(name.len());
  let mut cursor = 0;

  for found in SHORT_FORMS.find(name) {
    output.push_str(&name[cursor..found.start]);
    output.push_str(found.payload);
    cursor = found.end;
  }

  output.push_str(&name[cursor..]);

  if output.is_empty() { name.to_string() } else { output }
}

#[cfg(test)]
mod tests {
  #[test]
  fn shorten() {
    assert_eq!(super::shorten("gazprom limited liability company"), "gazprom llc");
    assert_eq!(super::shorten("gazprom"), "gazprom");
    assert_eq!(super::shorten("limited liability company"), "llc");
  }
}
