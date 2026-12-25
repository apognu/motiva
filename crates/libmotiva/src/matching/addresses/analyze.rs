use itertools::Itertools;

use crate::matching::{
  addresses::tagger::{ADDRESS_TAGGER, Tag},
  text::{casefold, fold_digits, string_number, tokenize_address},
  translit::maybe_ascii,
};

#[derive(Clone, Debug, PartialEq)]
pub(super) enum TokenClass {
  Number { digits: String },
  Keyword { canonical: String },
  Territory { codes: Vec<String> },
  Text,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct AddressToken {
  /// Transliterated text of the token, or its original text when it cannot be latinized.
  pub(super) comparable: String,
  pub(super) class: TokenClass,
}

impl AddressToken {
  fn new(surface: &str, class: TokenClass) -> Self {
    let comparable = maybe_ascii(surface).filter(|ascii| !ascii.is_empty()).unwrap_or_else(|| surface.to_string());

    AddressToken { comparable, class }
  }
}

/// Splits an address into classified tokens, collapsing tagged multi-token phrases into one token.
pub(super) fn analyze(text: &str) -> Option<Vec<AddressToken>> {
  let words = tokenize_address(&casefold(text));

  if words.is_empty() {
    return None;
  }

  let norm = words.join(" ");
  let mut bounds = Vec::with_capacity(words.len());
  let mut offset = 0;

  for token in &words {
    bounds.push((offset, offset + token.len()));
    offset += token.len() + 1;
  }

  let matches = ADDRESS_TAGGER.find(&norm);
  let mut tokens = Vec::with_capacity(bounds.len());
  let (mut mi, mut ti) = (0, 0);

  while ti < bounds.len() {
    let (start, end) = bounds[ti];

    while mi < matches.len() && matches[mi].start < start {
      mi += 1;
    }

    if let Some(m) = matches.get(mi).filter(|m| m.start == start) {
      mi += 1;

      // Matches crossing a token boundary are dropped rather than splitting the token.
      if let Some(count) = bounds[ti..].iter().position(|(_, end)| *end == m.end) {
        let class = match m.payload {
          Tag::Keyword(canonical) => TokenClass::Keyword { canonical: canonical.clone() },
          Tag::Ordinal(number) => TokenClass::Number { digits: number.to_string() },
          Tag::Territory(codes) => TokenClass::Territory { codes: codes.clone() },
        };

        tokens.push(AddressToken::new(&norm[start..m.end], class));
        ti += count + 1;
        continue;
      }
    }

    let surface = &norm[start..end];

    let class = match number_class(surface) {
      Some(digits) => TokenClass::Number { digits },
      None => TokenClass::Text,
    };

    tokens.push(AddressToken::new(surface, class));
    ti += 1;
  }

  Some(tokens)
}

/// Canonical, script-independent form of an address, used to build the index tokens.
pub(crate) fn fingerprint(text: &str) -> Option<String> {
  let tokens = analyze(text)?;

  let mut forms = tokens.iter().map(|token| match &token.class {
    TokenClass::Number { digits } => digits.as_str(),
    TokenClass::Keyword { canonical } => canonical.as_str(),
    TokenClass::Territory { codes } if codes.len() == 1 => codes[0].as_str(),
    _ => token.comparable.as_str(),
  });

  Some(forms.join(" "))
}

fn ascii_digits(text: &str) -> String {
  fold_digits(text).chars().filter(char::is_ascii_digit).collect()
}

/// Keeps the surface digits (and their leading zeros) when there are any, otherwise falls back
/// to the parsed value, for numerals that do not fold per character ("Ⅻ").
fn number_digits(surface: &str, value: f64) -> String {
  let folded = ascii_digits(surface);

  if !folded.is_empty() {
    folded
  } else if value.fract() == 0.0 && value >= 0.0 {
    (value as u64).to_string()
  } else {
    value.to_string()
  }
}

/// Reads numbers, as well as house and unit numbers with a single trailing letter ("16В", "330N"),
/// so that "1а" and "1a" agree while "1a" and "1" do not. Postcodes ("sw1a") are not numbers.
fn number_class(surface: &str) -> Option<String> {
  if let Some(value) = string_number(surface) {
    return Some(number_digits(surface, value));
  }

  let mut chars = surface.chars();
  let last = chars.next_back()?;
  let head = chars.as_str();

  if head.is_empty() || !head.chars().all(char::is_numeric) {
    return None;
  }

  match maybe_ascii(&last.to_string())?.chars().collect::<Vec<_>>().as_slice() {
    [letter] if letter.is_ascii_alphabetic() => {
      let digits = ascii_digits(head);

      (!digits.is_empty()).then(|| format!("{digits}{}", letter.to_ascii_lowercase()))
    }

    _ => None,
  }
}

#[cfg(test)]
mod tests {
  use super::{AddressToken, TokenClass, analyze, fingerprint};

  fn number(digits: &str) -> TokenClass {
    TokenClass::Number { digits: digits.into() }
  }

  fn keyword(canonical: &str) -> TokenClass {
    TokenClass::Keyword { canonical: canonical.into() }
  }

  fn token(tokens: &[AddressToken], index: usize) -> (&str, &TokenClass) {
    (tokens[index].comparable.as_str(), &tokens[index].class)
  }

  #[test]
  fn address_token_comparable() {
    assert_eq!(AddressToken::new("fargo", TokenClass::Text).comparable, "fargo");
    assert_eq!(AddressToken::new("шоссе", TokenClass::Text).comparable, "shosse");
    assert_eq!(AddressToken::new("北京", TokenClass::Text).comparable, "北京");
  }

  #[test]
  fn analyze_empty() {
    assert_eq!(analyze(""), None);
    assert_eq!(analyze("  ,,, --- "), None);
  }

  #[test]
  fn analyze_classes() {
    let tokens = analyze("2221 30th Ave S Fargo, ND 58103-5872").unwrap();

    assert_eq!(tokens.len(), 8);
    assert_eq!(token(&tokens, 0), ("2221", &number("2221")));
    assert_eq!(token(&tokens, 1), ("30th", &number("30")));
    assert_eq!(token(&tokens, 2), ("ave", &keyword("av")));
    assert_eq!(token(&tokens, 4), ("fargo", &TokenClass::Text));
    assert_eq!(token(&tokens, 5), ("nd", &TokenClass::Text));
    assert_eq!(token(&tokens, 6), ("58103", &number("58103")));
    assert_eq!(token(&tokens, 7), ("5872", &number("5872")));
  }

  #[test]
  fn analyze_house_numbers() {
    let tokens = analyze("УЛ. МЯСНИЦКАЯ Д.39 К.1").unwrap();

    assert_eq!(token(&tokens, 3), ("39", &number("39")));
    assert_eq!(token(&tokens, 5), ("1", &number("1")));

    let tokens = analyze("УЛ. СОВЕТСКАЯ Д.21А, кв. 5б").unwrap();

    assert_eq!(token(&tokens, 3), ("21a", &number("21a")));
    assert_eq!(token(&tokens, 5), ("5b", &number("5b")));

    let tokens = analyze("Flat 3A, Unit 330N").unwrap();

    assert_eq!(token(&tokens, 1), ("3a", &number("3a")));
    assert_eq!(token(&tokens, 3), ("330n", &number("330n")));

    let tokens = analyze("ul. Lenina 17/1").unwrap();

    assert_eq!(token(&tokens, 2), ("17", &number("17")));
    assert_eq!(token(&tokens, 3), ("1", &number("1")));
  }

  #[test]
  fn analyze_non_numbers() {
    let tokens = analyze("London SW1A 2AA, Toronto M5H 2N2, Dublin D02 X285").unwrap();

    assert!(tokens.iter().all(|token| !matches!(token.class, TokenClass::Number { .. })));
    assert_eq!(analyze("1号楼").unwrap()[0].class, TokenClass::Text);
  }

  #[test]
  fn analyze_tagged_phrases() {
    assert_eq!(token(&analyze("ПРОЕЗД 1-Й ИРТЫШСКИЙ").unwrap(), 1), ("1 i", &number("1")));
    assert_eq!(token(&analyze("д. №17").unwrap(), 1), ("No17", &number("17")));
    assert_eq!(analyze("д. № 17").unwrap()[1].class, number("17"));

    let tokens = analyze("Воткинское шоссе, д. 170, Ижевск").unwrap();

    assert_eq!(token(&tokens, 0), ("votkinskoe", &TokenClass::Text));
    assert_eq!(token(&tokens, 1), ("shosse", &keyword("hwy")));
    assert_eq!(token(&tokens, 2), ("d", &keyword("d")));
    assert_eq!(token(&tokens, 3), ("170", &number("170")));

    let tokens = analyze("P.O. Box 7155, Damascus, Syrian Arab Republic").unwrap();

    assert_eq!(token(&tokens, tokens.len() - 1), ("syrian arab republic", &TokenClass::Territory { codes: vec!["sy".into()] }));
  }

  #[test]
  fn fingerprints() {
    assert_eq!(fingerprint(""), None);
    assert_eq!(fingerprint(" ,,, --- "), None);

    assert_eq!(fingerprint("Main Boulevard 5"), fingerprint("Main Blvd. 5"));
    assert_eq!(fingerprint("Damascus, Syrian Arab Republic"), fingerprint("Damascus, Syria"));
    assert!(fingerprint("Damascus, Syria").unwrap().ends_with(" sy"));
    assert_eq!(fingerprint("д. №17"), fingerprint("d 17"));
    assert_eq!(fingerprint("д. 16В"), fingerprint("d 16v"));

    assert_ne!(fingerprint("Д. 17 СТР. 1"), fingerprint("Д. 1 СТР. 17"));
    assert_ne!(fingerprint("58103 Fargo, Main Str. 17"), fingerprint("Main Street 17, Fargo 58103"));
    assert_ne!(fingerprint("SW1A 2AA London"), fingerprint("SW1E 2AA London"));
    assert_ne!(fingerprint("Flat 1A, 22 Baker Street"), fingerprint("Flat 1, 22 Baker Street"));

    assert_eq!(fingerprint("London SW1Y 5HX").as_deref(), Some("london sw1y 5hx"));
    assert_eq!(fingerprint("Toronto ON M5H 2N2").as_deref(), Some("toronto on m5h 2n2"));

    let cyrillic = fingerprint("Воткинское шоссе, д. 170").unwrap();

    assert!(cyrillic.is_ascii());
    assert!(cyrillic.contains("votkinskoe") && cyrillic.contains("170"));

    let chinese = fingerprint("北京市 100022").unwrap();

    assert!(!chinese.is_ascii());
    assert!(chinese.contains("100022"));
  }
}
