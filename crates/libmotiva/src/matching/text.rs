use icu_properties::{
  CodePointMapData,
  props::{GeneralCategory, GeneralCategoryGroup, Script},
};

const SKIP_CHARS: &[char] = &['\'', '\u{2018}', '\u{2019}', '\u{02BC}', '\u{02B9}', '`', '\u{00B4}'];
const KEEP_CHARS: &[char] = &['\u{30FC}', '\u{FF70}', '\u{3005}'];
const ADDRESS_KEEP_CHARS: &[char] = &['&', '\u{2116}'];

const DENSE_SCRIPTS: &[Script] = &[Script::Han, Script::Hiragana, Script::Katakana, Script::Hangul];

const DECIMAL_ZEROES: &[u32] = &[
  0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6, 0x0D66, 0x0DE6, 0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80, 0x1A90,
  0x1B50, 0x1BB0, 0x1C40, 0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0, 0xFF10,
];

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
      'և' => folded.push_str("եւ"),
      _ => folded.push(ch),
    }
  }

  folded
}

/// Splits a casefolded name into tokens, removing full stops so that abbreviations hold together.
pub(crate) fn tokenize_name(text: &str) -> Vec<String> {
  tokenize(&text.replace('.', ""), &[])
}

/// Splits a casefolded address into tokens.
///
/// Full stops separate tokens so abbreviations release their glued number ("д.39" → "д 39"),
/// while "&" and "№" are kept because they are keyword forms.
pub(crate) fn tokenize_address(text: &str) -> Vec<String> {
  tokenize(&text.replace('.', " "), ADDRESS_KEEP_CHARS)
}

fn tokenize(text: &str, keep: &[char]) -> Vec<String> {
  use GeneralCategory::*;

  let categories = CodePointMapData::<GeneralCategory>::new();
  let mut buffer = String::with_capacity(text.len());

  for ch in text.chars() {
    if SKIP_CHARS.contains(&ch) {
      continue;
    }

    if KEEP_CHARS.contains(&ch) || keep.contains(&ch) {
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

pub(super) fn scripts(text: &str) -> impl Iterator<Item = Script> + '_ {
  let categories = CodePointMapData::<GeneralCategory>::new();
  let scripts = CodePointMapData::<Script>::new();

  text
    .chars()
    .filter(move |ch| {
      let category = categories.get(*ch);

      GeneralCategoryGroup::Letter.contains(category) || GeneralCategoryGroup::Number.contains(category)
    })
    .map(move |ch| scripts.get(ch))
    .filter(|script| !matches!(*script, Script::Common | Script::Inherited | Script::Unknown))
}

pub(crate) fn is_dense_script(text: &str) -> bool {
  scripts(text).any(|script| DENSE_SCRIPTS.contains(&script))
}

pub(crate) fn string_number(text: &str) -> Option<f64> {
  if text.is_empty() {
    return None;
  }

  let value = match text.parse::<f64>() {
    Ok(value) => value,

    Err(_) => {
      let values = text.chars().map(numeric_value).collect::<Option<Vec<_>>>()?;

      match values.as_slice() {
        [value] => *value,
        values if values.iter().all(|value| is_digit_value(*value)) => values.iter().fold(0.0, |acc, value| acc * 10.0 + value),
        _ => return None,
      }
    }
  };

  value.is_finite().then_some(value)
}

/// Replaces every single-digit numeral, in any script, with its ASCII digit.
pub(crate) fn fold_digits(text: &str) -> String {
  text
    .chars()
    .map(|ch| match numeric_value(ch) {
      Some(value) if is_digit_value(value) => char::from_digit(value as u32, 10).unwrap_or(ch),
      _ => ch,
    })
    .collect()
}

fn is_digit_value(value: f64) -> bool {
  value.fract() == 0.0 && (0.0..10.0).contains(&value)
}

pub(crate) fn numeric_value(ch: char) -> Option<f64> {
  if let Some(digit) = ch.to_digit(10) {
    return Some(digit as f64);
  }

  let codepoint = ch as u32;

  if let Some(zero) = DECIMAL_ZEROES.iter().find(|zero| (**zero..**zero + 10).contains(&codepoint)) {
    return Some((codepoint - zero) as f64);
  }

  let value = match ch {
    '\u{00BC}' => 0.25,
    '\u{00BD}' => 0.5,
    '\u{00BE}' => 0.75,

    '\u{2150}' => 1.0 / 7.0,
    '\u{2151}' => 1.0 / 9.0,
    '\u{2152}' => 1.0 / 10.0,
    '\u{2153}' => 1.0 / 3.0,
    '\u{2154}' => 2.0 / 3.0,
    '\u{2155}' => 1.0 / 5.0,
    '\u{2156}' => 2.0 / 5.0,
    '\u{2157}' => 3.0 / 5.0,
    '\u{2158}' => 4.0 / 5.0,
    '\u{2159}' => 1.0 / 6.0,
    '\u{215A}' => 5.0 / 6.0,
    '\u{215B}' => 1.0 / 8.0,
    '\u{215C}' => 3.0 / 8.0,
    '\u{215D}' => 5.0 / 8.0,
    '\u{215E}' => 7.0 / 8.0,

    '\u{2160}'..='\u{216B}' => (codepoint - 0x2160 + 1) as f64,
    '\u{2170}'..='\u{217B}' => (codepoint - 0x2170 + 1) as f64,
    '\u{216C}' | '\u{217C}' | '\u{2186}' => 50.0,
    '\u{216D}' | '\u{217D}' | '\u{2183}' => 100.0,
    '\u{216E}' | '\u{217E}' => 500.0,
    '\u{216F}' | '\u{217F}' | '\u{2180}' => 1000.0,
    '\u{2181}' => 5000.0,
    '\u{2182}' => 10000.0,
    '\u{2185}' => 6.0,
    '\u{2187}' => 50000.0,
    '\u{2188}' => 100000.0,

    '〇' => 0.0,
    '一' | '壹' => 1.0,
    '二' | '貳' | '贰' => 2.0,
    '三' | '參' | '叁' => 3.0,
    '四' | '肆' => 4.0,
    '五' | '伍' => 5.0,
    '六' | '陸' | '陆' => 6.0,
    '七' | '柒' => 7.0,
    '八' | '捌' => 8.0,
    '九' | '玖' => 9.0,
    '十' | '拾' => 10.0,
    '廿' => 20.0,
    '卅' => 30.0,
    '百' | '佰' => 100.0,
    '千' | '仟' => 1000.0,
    '萬' | '万' => 10000.0,
    '億' | '亿' => 100000000.0,
    '兆' => 1_000_000_000_000.0,

    _ => return None,
  };

  Some(value)
}

#[cfg(test)]
mod tests {
  #[test]
  fn casefold() {
    assert_eq!(super::casefold("Hauptstraße"), "hauptstrasse");
    assert_eq!(super::casefold("ΧΡΗΣΤΟΣ"), super::casefold("χρηστος"));
    assert_eq!(super::casefold("Ισλα\u{00B5}ικό"), "ισλαμικό");
    assert_eq!(super::casefold("Երևան"), super::casefold("ԵՐԵՒԱՆ"));
  }

  #[test]
  fn tokenize_name() {
    let tokenize = |name: &str| super::tokenize_name(name).join(" ");

    assert_eq!(tokenize(""), "");
    assert_eq!(tokenize("s.a.r.l. o'brien-smith"), "sarl obrien smith");
    assert_eq!(tokenize("smith & sons"), "smith sons");
    assert_eq!(tokenize("नरेन्द्र मोदी"), "नरनदर मोदी");
  }

  #[test]
  fn tokenize_address() {
    let tokenize = |address: &str| super::tokenize_address(address).join(" ");

    assert_eq!(tokenize(""), "");
    assert_eq!(tokenize("  ,,, --- "), "");
    assert_eq!(tokenize("2221 30th ave s, fargo"), "2221 30th ave s fargo");
    assert_eq!(tokenize("17/1"), "17 1");
    assert_eq!(tokenize("58103-5872"), "58103 5872");
    assert_eq!(tokenize("p.o. box 7155"), "p o box 7155");
    assert_eq!(tokenize("д.39 к.1"), "д 39 к 1");
    assert_eq!(tokenize("sw1a 2aa"), "sw1a 2aa");
    assert_eq!(tokenize("пр. № 17, 5th & main"), "пр № 17 5th & main");
    assert_eq!(tokenize("o'connell street"), "oconnell street");
  }

  #[test]
  fn is_dense_script() {
    assert!(super::is_dense_script("北京市"));
    assert!(super::is_dense_script("서울"));
    assert!(!super::is_dense_script("berlin"));
    assert!(!super::is_dense_script("100022"));
  }

  #[test]
  fn numbers() {
    assert_eq!(super::string_number("17"), Some(17.0));
    assert_eq!(super::string_number("١٧"), Some(17.0));
    assert_eq!(super::string_number("Ⅻ"), Some(12.0));
    assert_eq!(super::string_number("17a"), None);
    assert_eq!(super::string_number(""), None);

    assert_eq!(super::fold_digits("١٧"), "17");
    assert_eq!(super::fold_digits("１２a"), "12a");
  }
}
