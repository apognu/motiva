use icu_properties::{CodePointMapData, props::GeneralCategory};

const SKIP_CHARS: &[char] = &['\'', '\u{2018}', '\u{2019}', '\u{02BC}', '\u{02B9}', '`', '\u{00B4}'];
const KEEP_CHARS: &[char] = &['\u{30FC}', '\u{FF70}', '\u{3005}'];

/// Folds the case of a string, along with the lowercase letters that have several forms.
pub(crate) fn casefold(text: &str) -> String {
  let mut folded = String::with_capacity(text.len());

  for ch in text.to_lowercase().chars() {
    match ch {
      'ß' => folded.push_str("ss"),
      'ſ' => folded.push('s'),
      'ς' => folded.push('σ'),
      '\u{00B5}' => folded.push('μ'),
      'ϐ' => folded.push('β'),
      'ϑ' => folded.push('θ'),
      'ϕ' => folded.push('φ'),
      'ϖ' => folded.push('π'),
      'ϰ' => folded.push('κ'),
      'ϱ' => folded.push('ρ'),
      'ϵ' => folded.push('ε'),
      _ => folded.push(ch),
    }
  }

  folded
}

/// Splits a casefolded name into tokens, removing full stops so that abbreviations hold together.
pub(crate) fn tokenize_name(text: &str) -> Vec<String> {
  tokenize(&text.replace('.', ""))
}

fn tokenize(text: &str) -> Vec<String> {
  use GeneralCategory::*;

  let categories = CodePointMapData::<GeneralCategory>::new();
  let mut buffer = String::with_capacity(text.len());

  for ch in text.chars() {
    if SKIP_CHARS.contains(&ch) {
      continue;
    }

    if KEEP_CHARS.contains(&ch) {
      buffer.push(ch);
      continue;
    }

    match categories.get(ch) {
      Control | SpaceSeparator | LineSeparator | ParagraphSeparator | ConnectorPunctuation | DashPunctuation | OpenPunctuation | ClosePunctuation | InitialPunctuation | FinalPunctuation
      | OtherPunctuation | MathSymbol | OtherSymbol => buffer.push(' '),

      Format | PrivateUse | Unassigned | ModifierLetter | NonspacingMark | EnclosingMark | OtherNumber | CurrencySymbol | ModifierSymbol => {}

      _ => buffer.push(ch),
    }
  }

  buffer.split_whitespace().map(str::to_string).collect()
}

#[cfg(test)]
mod tests {
  #[test]
  fn casefold() {
    assert_eq!(super::casefold("Hauptstraße"), "hauptstrasse");
    assert_eq!(super::casefold("ΧΡΗΣΤΟΣ"), super::casefold("χρηστος"));
    assert_eq!(super::casefold("Ισλα\u{00B5}ικό"), "ισλαμικό");
  }

  #[test]
  fn tokenize_name() {
    let tokenize = |name: &str| super::tokenize_name(name).join(" ");

    assert_eq!(tokenize(""), "");
    assert_eq!(tokenize("s.a.r.l. o'brien-smith"), "sarl obrien smith");
    assert_eq!(tokenize("smith & sons"), "smith sons");
    assert_eq!(tokenize("नरेन्द्र मोदी"), "नरनदर मोदी");
  }
}
