use std::{borrow::Borrow, collections::BTreeSet, ops::RangeInclusive, sync::LazyLock};

use any_ascii::any_ascii;
use itertools::Itertools;
use regex::Regex;
use rphonetic::{Encoder, Metaphone};
use unicode_general_category::{GeneralCategory, get_general_category};
use whatlang::Script;

use crate::matching::{latinize::latinize, replacers::stopwords::STOPWORDS};

static METAPHONE: LazyLock<Metaphone> = LazyLock::new(|| Metaphone::new(None));

const SEPARATOR_CATEGORIES: &[GeneralCategory] = {
  use GeneralCategory::*;

  &[
    Control,
    SpacingMark,
    SpaceSeparator,
    LineSeparator,
    ParagraphSeparator,
    ConnectorPunctuation,
    DashPunctuation,
    OpenPunctuation,
    ClosePunctuation,
    InitialPunctuation,
    FinalPunctuation,
    OtherPunctuation,
    MathSymbol,
    OtherSymbol,
  ]
};

#[inline(always)]
const fn is_ignored_separator(c: char) -> bool {
  matches!(c, '.' | '\'' | '’' | '"' | 'ʿ')
}

fn is_name_separator(c: char) -> bool {
  SEPARATOR_CATEGORIES.iter().contains(&get_general_category(c))
}

fn is_modern_alphabet(input: &str) -> bool {
  let Some(info) = whatlang::detect(input) else {
    return true;
  };

  matches!(info.script(), Script::Latin | Script::Greek | Script::Armenian | Script::Cyrillic)
}

fn tokenize_name(name: &str) -> Vec<String> {
  name
    .chars()
    .filter(|c| !is_ignored_separator(*c))
    .join("")
    .split(is_name_separator)
    .map(|token| token.to_string())
    .collect()
}

pub(crate) fn tokenize_names<'s, I, S>(names: I) -> impl Iterator<Item = Vec<String>>
where
  S: Borrow<str> + 's,
  I: Iterator<Item = &'s S> + 's,
{
  names.map(|s| tokenize_name(s.borrow()))
}

#[inline(always)]
pub(crate) fn clean_names<'s, I, S>(names: I) -> impl Iterator<Item = String> + Clone
where
  S: Borrow<str> + 's,
  I: Iterator<Item = &'s S> + Clone + 's,
{
  names
    .map(|s| {
      latinize(s.borrow())
        .to_lowercase()
        .chars()
        .filter(|c| !is_ignored_separator(*c))
        .join("")
        .split(is_name_separator)
        .map(|s| s.chars().filter(|c| c.is_alphanumeric() || c.is_whitespace()).collect::<String>())
        .join(" ")
    })
    .unique()
}

#[inline(always)]
pub(crate) fn clean_names_light<'s, I, S>(names: I) -> impl Iterator<Item = String> + Clone
where
  S: Borrow<str> + 's,
  I: Iterator<Item = &'s S> + Clone + 's,
{
  names
    .map(|s| {
      s.borrow()
        .to_lowercase()
        .chars()
        .filter(|c| !is_ignored_separator(*c))
        .join("")
        .split(is_name_separator)
        .map(|s| s.chars().filter(|c| c.is_alphanumeric() || c.is_whitespace()).collect::<String>())
        .join(" ")
    })
    .unique()
}

#[inline(always)]
pub(crate) fn normalize_identifiers<'s, I, S>(ids: I) -> impl Iterator<Item = String> + Clone
where
  S: Borrow<str> + 's,
  I: Iterator<Item = &'s S> + Clone + 's,
{
  ids
    .map(|s| latinize(s.borrow()).chars().filter(|c| c.is_alphanumeric()).collect::<String>().to_uppercase())
    .filter(|s| s.len() >= 2)
    .unique()
}

#[inline(always)]
pub(crate) fn clean_literal_names<'s, I, S>(names: I) -> impl Iterator<Item = String> + Clone
where
  S: Borrow<str> + 's,
  I: Iterator<Item = &'s S> + Clone + 's,
{
  names
    .map(|s| s.borrow().to_lowercase().chars().filter(|c| c.is_alphanumeric() || c.is_whitespace()).collect::<String>())
    .unique()
}

#[inline(always)]
pub(crate) fn clean_address_parts<'s, I, S>(names: I) -> impl Iterator<Item = String> + Clone
where
  S: Borrow<str> + 's,
  I: Iterator<Item = &'s S> + Clone + 's,
{
  names
    .map(|s| {
      latinize(s.borrow())
        .to_lowercase()
        .chars()
        .map(|c| match c {
          c if c.is_alphanumeric() || c.is_whitespace() => c,
          _ => ' ',
        })
        .collect::<String>()
    })
    .unique()
}

#[inline(always)]
pub(crate) fn tokenize_clean_names<'s, I, S>(names: I) -> impl Iterator<Item = String>
where
  S: Borrow<str> + 's,
  I: Iterator<Item = &'s S> + 's,
{
  names
    .flat_map(|s| s.borrow().split_whitespace())
    .map(|s| latinize(s).to_lowercase().chars().filter(|c| c.is_alphanumeric() || c.is_whitespace()).collect::<String>())
    .filter(|s| s.len() >= 2)
    .unique()
}

pub(crate) fn phonetic_name<'s, I, S>(names: I) -> impl Iterator<Item = String>
where
  S: Borrow<str> + 's,
  I: Iterator<Item = &'s S> + 's,
{
  tokenize_names(names)
    .flat_map(|s| s.into_iter().filter(|s| is_modern_alphabet(s) && s.chars().count() >= 3).map(|s| METAPHONE.encode(&any_ascii(&s))))
    .filter(|phoneme| phoneme.len() > 2)
}

pub(crate) fn phonetic_names_tuples<'s, I, S>(names: I) -> Vec<Vec<(String, Option<String>)>>
where
  S: Borrow<str> + 's,
  I: Iterator<Item = &'s S> + 's,
{
  tokenize_names(names)
    .map(|s| {
      s.into_iter()
        .filter(|name| name.len() >= 2)
        .map(|s| {
          let phoneme = METAPHONE.encode(&s);

          (s, { if phoneme.len() < 3 { None } else { Some(phoneme) } })
        })
        .collect()
    })
    .collect()
}

pub(crate) fn index_name_keys<'s, I, S>(names: I) -> impl Iterator<Item = String>
where
  S: Borrow<str> + 's,
  I: Iterator<Item = &'s S> + 's,
{
  tokenize_names(names)
    .map(|tokens| {
      let mut tokens = tokens
        .iter()
        .map(|token| if is_modern_alphabet(token) { latinize(token).to_lowercase() } else { token.to_lowercase() })
        .collect::<Vec<_>>();

      tokens.sort();
      tokens.join("")
    })
    .filter(|keys| keys.len() > 5)
}

pub(crate) fn index_name_parts<'s, I, S>(names: I) -> impl Iterator<Item = String>
where
  S: Borrow<str> + 's,
  I: Iterator<Item = &'s S> + 's,
{
  tokenize_names(names)
    .flatten()
    .filter(|s| s.chars().count() > 1)
    .map(|s| match is_modern_alphabet(&s) {
      true => latinize(&s).to_lowercase(),
      false => s.to_lowercase(),
    })
    .unique()
}

pub(crate) fn name_parts_flat<'s, I, S>(names: I) -> impl Iterator<Item = String>
where
  S: Borrow<str> + 's,
  I: Iterator<Item = &'s S> + 's,
{
  tokenize_names(names)
    .flatten()
    .filter(|s| s.chars().count() > 1)
    .map(|s| latinize(&s).to_lowercase().chars().filter(|c| c.is_alphanumeric() || c.is_whitespace()).collect::<String>())
    .unique()
}

pub(crate) fn last_name_parts<'s, I, S>(names: I) -> impl Iterator<Item = String>
where
  S: Borrow<str> + 's,
  I: Iterator<Item = &'s S> + 's,
{
  names
    .flat_map(|name| tokenize_name(strip_person_prefixes(name.borrow())).into_iter())
    .filter(|part| part.chars().count() > 1)
    .map(|part| latinize(&part).to_lowercase().chars().filter(|c| c.is_alphanumeric() || c.is_whitespace()).collect::<String>())
}

fn strip_person_prefixes(mut name: &str) -> &str {
  name = name.trim_start_matches(|c: char| !c.is_alphanumeric());

  while let Some(prefix) = STOPWORDS.0.find(name) {
    let trailing = name[prefix.end()..].chars().next();

    if prefix.start() != 0 || trailing.is_some_and(char::is_alphanumeric) {
      break;
    }

    name = name[prefix.end()..].trim_start_matches(|c: char| !c.is_alphanumeric());
  }

  name
}

pub(crate) fn name_parts<'s, I, S>(names: I) -> impl Iterator<Item = Vec<String>>
where
  S: Borrow<str> + 's,
  I: Iterator<Item = &'s S> + 's,
{
  tokenize_names(names)
    .map(|s| {
      s.iter()
        .map(|s| latinize(s).to_lowercase().chars().filter(|c| c.is_alphanumeric() || c.is_whitespace()).collect::<String>())
        .collect::<Vec<_>>()
    })
    .unique()
}

/// Lengths of the tokens that are indexed with their deletion variants.
pub(crate) const VARIANT_LENGTHS: RangeInclusive<usize> = 3..=64;
const VARIANT_TWO_DELETIONS_LENGTH: usize = 6;

pub(crate) fn deletion_variants(token: &str) -> BTreeSet<String> {
  let chars = token.chars().collect::<Vec<_>>();
  let mut variants = BTreeSet::from([token.to_string()]);

  if !VARIANT_LENGTHS.contains(&chars.len()) {
    return variants;
  }

  let without = |skip: &[usize]| chars.iter().enumerate().filter(|(index, _)| !skip.contains(index)).map(|(_, c)| c).collect::<String>();

  for i in 0..chars.len() {
    variants.insert(without(&[i]));
  }

  if chars.len() < VARIANT_TWO_DELETIONS_LENGTH {
    return variants;
  }

  for i in 0..chars.len() {
    for j in (i + 1)..chars.len() {
      variants.insert(without(&[i, j]));
    }
  }

  variants
}

pub(crate) fn flip_date(mut date: Vec<char>) -> Vec<char> {
  let (m1, m2) = (date[0], date[1]);
  let (d1, d2) = (date[2], date[3]);

  (date[0], date[1]) = (d1, d2);
  (date[2], date[3]) = (m1, m2);

  date
}

static NUMBERS_REGEX: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\d+").unwrap());

pub(crate) fn extract_numbers<'s, I, S>(haystack: I) -> impl Iterator<Item = &'s str>
where
  S: Borrow<str> + 's,
  I: Iterator<Item = &'s S> + 's,
{
  haystack.flat_map(|value| NUMBERS_REGEX.find_iter(value.borrow()).map(|number| number.as_str()))
}

#[cfg(test)]
mod tests {
  use std::collections::HashSet;

  use crate::{HasProperties, SearchEntity, model::PropertyFilter};

  #[test]
  fn name_tokenization() {
    let inputs: Vec<(&str, Vec<&str>)> = vec![("ben'laden,ossama", vec!["benladen", "ossama"]), ("Ser. Bobby O'Brian", vec!["Ser", "Bobby", "OBrian"])];

    for (input, expected) in inputs {
      let names = super::tokenize_names([input].iter()).flatten().collect::<Vec<_>>();

      assert_eq!(&names, &expected);
    }
  }

  #[test]
  fn is_modern_alphabet() {
    let input = &[
      ("Nicolas Sarkozy", true),
      ("Μιχαήλ Στασινόπουλος", true),
      ("Владимир Путин", true),
      ("Czas do szkoły", true),
      ("標準語", false),
      ("ในหนึ่งสัปดาห์มีเจ็ดวัน", false),
    ];

    for (text, expected) in input {
      assert_eq!(super::is_modern_alphabet(text), *expected);
    }
  }

  #[test]
  fn clean_names() {
    assert_eq!(super::clean_names(["Bob-a O'Brien#2nd"].iter()).collect::<Vec<_>>(), vec!["bob a obrien 2nd"]);
    assert_eq!(super::clean_names(["Владимир Владимирович Путин"].iter()).collect::<Vec<_>>(), vec!["vladimir vladimirovich putin"]);
  }

  #[test]
  fn clean_names_light() {
    assert_eq!(super::clean_names_light(["Vladimir Putin Jr."].iter()).collect::<Vec<_>>(), vec!["vladimir putin jr"]);
    assert_eq!(
      super::clean_names_light(["Владимир Владимирович Путин"].iter()).collect::<Vec<_>>(),
      vec!["владимир владимирович путин"]
    );
  }

  #[test]
  fn normalize_identifiers() {
    assert_eq!(super::normalize_identifiers(["FR12-34/uc12.3 (d)"].iter()).collect::<Vec<_>>(), vec!["FR1234UC123D"]);
  }

  #[test]
  fn tokenize_names() {
    let names = super::tokenize_names(["Barack Hussein Obama"].iter()).collect::<Vec<_>>();

    assert_eq!(names, vec![vec!["Barack", "Hussein", "Obama"]]);

    let names = super::tokenize_clean_names(["POLIN, Vladimir Anatolevich", "Владимир Анатольевич Полин", "Vladimir Anatolevich Polin"].iter());

    assert_eq!(
      HashSet::<String>::from_iter(names),
      HashSet::from_iter(vec!["polin".to_string(), "anatolevich".to_string(), "vladimir".to_string()])
    );
  }

  #[test]
  fn phonetic_name() {
    let names = super::phonetic_name(["Vladimir Putin", "Saddam Hussein", "Barack Hussein Obama"].iter()).collect::<Vec<_>>();

    assert_eq!(names, vec!["FLTMR", "PTN", "STM", "HSN", "BRK", "HSN", "OBM"]);
  }

  #[test]
  fn name_keys() {
    let names = super::index_name_keys(["Владимир Путин"].iter()).collect::<Vec<_>>();

    assert_eq!(names, vec!["putinvladimir"]);
  }

  #[test]
  fn name_parts() {
    let lhs = SearchEntity::builder("Person")
      .properties(&[("name", &["Vladimir Vladimorovich Putin"]), ("alias", &["Barack Hussein Obama"])])
      .build();
    let names = super::name_parts_flat(lhs.prop_group("name", PropertyFilter::All).iter()).collect::<Vec<_>>();

    assert_eq!(
      HashSet::<String>::from_iter(names),
      HashSet::from_iter(["vladimir", "vladimorovich", "putin", "barack", "hussein", "obama"].into_iter().map(str::to_string))
    );
  }

  #[test]
  fn deletion_variants() {
    assert_eq!(super::deletion_variants("ab").into_iter().collect::<Vec<_>>(), vec!["ab"]);
    assert_eq!(super::deletion_variants("abc").into_iter().collect::<Vec<_>>(), vec!["ab", "abc", "ac", "bc"]);
    assert_eq!(super::deletion_variants("aab").into_iter().collect::<Vec<_>>(), vec!["aa", "aab", "ab"]);
    assert_eq!(super::deletion_variants("abcdef").len(), 1 + 6 + 15);
    assert_eq!(super::deletion_variants("éa").len(), 1);
    assert_eq!(super::deletion_variants(&"a".repeat(65)).len(), 1);
  }
}
