use any_ascii::{any_ascii, any_ascii_char};
use icu_properties::props::Script;
use unicode_normalization::{UnicodeNormalization, char::is_combining_mark};

use crate::matching::text::scripts;

const LATINIZE_SCRIPTS: &[Script] = &[Script::Latin, Script::Cyrillic, Script::Greek, Script::Armenian, Script::Georgian, Script::Hangul];

const DIAERESIS: char = '\u{0308}';

#[derive(Clone, Copy, PartialEq)]
enum At {
  Any,
  WordStart,
  WordEnd,
}

type Rules = &'static [(&'static str, At, &'static str)];

/// Spellings where rigour differs from `any_ascii`. The first matching rule wins, so longer and
/// positional keys come first.
///
/// Rigour substitutes some letters itself, and leaves the others to ICU4X where we use `any_ascii`.
/// Its own substitutions are listed first for each script, except those `any_ascii` agrees with.
/// The groups mentioning ICU4X are not in its tables: they make up for the change of library.
const RULES: Rules = &[
  // Cyrillic
  ("ий", At::WordEnd, "y"),
  ("ый", At::WordEnd, "y"),
  ("й", At::Any, "i"),
  ("ё", At::Any, "yo"),
  ("ь", At::Any, ""),
  ("ъ", At::Any, ""),
  ("ђ", At::Any, "dj"),
  ("џ", At::Any, "dz"),
  ("љ", At::Any, "lj"),
  ("њ", At::Any, "nj"),
  ("ѓ", At::Any, "gj"),
  ("қ", At::Any, "q"),
  ("ҳ", At::Any, "h"),
  ("ҷ", At::Any, "j"),
  ("җ", At::Any, "j"),
  ("ҡ", At::Any, "k"),
  ("ӏ", At::Any, ""),
  ("ӡ", At::Any, "dz"),
  ("ҭ", At::Any, "t"),
  ("ҫ", At::Any, "s"),
  ("ӷ", At::Any, "g"),
  ("ӿ", At::Any, "h"),
  ("ѣ", At::Any, "e"),
  ("ѳ", At::Any, "f"),
  ("ѵ", At::Any, "i"),
  ("ѹ", At::Any, "u"),
  ("ѧ", At::Any, "ya"),
  ("ѡ", At::Any, "o"),
  // ICU4X: "h" and "e", where `any_ascii` has "kh" and "ie".
  ("х", At::Any, "h"),
  ("є", At::Any, "e"),
  // ICU4X: a base letter whose diacritic is then dropped, where `any_ascii` spells out the sound
  // ("ң" is "n" instead of "ng").
  ("ѕ", At::Any, "z"),
  ("ғ", At::Any, "g"),
  ("ҕ", At::Any, "g"),
  ("ң", At::Any, "n"),
  ("ӂ", At::Any, "z"),
  ("ӛ", At::Any, "a"),
  ("ӝ", At::Any, "z"),
  ("ӟ", At::Any, "z"),
  ("ӭ", At::Any, "e"),
  ("ӵ", At::Any, "c"),
  // Greek
  ("μπ", At::WordStart, "b"),
  ("ντ", At::WordStart, "d"),
  ("γκ", At::WordStart, "g"),
  ("μπ", At::Any, "mb"),
  ("γκ", At::Any, "ng"),
  ("αυ", At::Any, "av"),
  ("ευ", At::Any, "ev"),
  ("β", At::Any, "v"),
  ("η", At::Any, "i"),
  ("φ", At::Any, "f"),
  // ICU4X: "ou" is one sound, where `any_ascii` maps each letter by itself ("oy").
  ("ου", At::Any, "ou"),
  // ICU4X: gamma is nasal before another velar consonant.
  ("γγ", At::Any, "ng"),
  ("γξ", At::Any, "nx"),
  ("γχ", At::Any, "nch"),
  // ICU4X: "s", where `any_ascii` has "sh".
  ("ϸ", At::Any, "s"),
  // Georgian
  ("კ", At::Any, "k"),
  ("პ", At::Any, "p"),
  ("ტ", At::Any, "t"),
  ("წ", At::Any, "ts"),
  ("ჭ", At::Any, "ch"),
  ("ყ", At::Any, "k"),
  // ICU4X: archaic letters, where `any_ascii` has "w" and "x".
  ("ჳ", At::Any, "ui"),
  ("ჴ", At::Any, "q"),
  // Armenian
  ("շ", At::Any, "sh"),
  ("չ", At::Any, "ch"),
  ("ճ", At::Any, "ch"),
  ("ժ", At::Any, "zh"),
  ("խ", At::Any, "kh"),
  ("ց", At::Any, "ts"),
  ("ծ", At::Any, "ts"),
  ("ղ", At::Any, "gh"),
  ("ձ", At::Any, "dz"),
  ("թ", At::Any, "t"),
  ("ք", At::Any, "k"),
  ("փ", At::Any, "p"),
  ("ՙ", At::Any, ""),
  // ICU4X: base letters whose diacritic is then dropped, where `any_ascii` has "y" and "rr".
  ("ը", At::Any, "a"),
  ("ռ", At::Any, "r"),
  // ICU4X: "u" is one sound written with two letters, where `any_ascii` maps each by itself ("ow").
  ("ու", At::Any, "u"),
  // Latin
  ("ə", At::Any, "a"),
  ("ƅ", At::Any, "b"),
  ("ƍ", At::Any, "d"),
  ("ƨ", At::Any, "s"),
  ("ƪ", At::Any, "l"),
  ("ʒ", At::Any, "z"),
  ("ǯ", At::Any, "z"),
  ("ƹ", At::Any, "z"),
  ("ƺ", At::Any, "z"),
  ("ƻ", At::Any, "2"),
  ("ƾ", At::Any, ""),
  ("ǀ", At::Any, ""),
  ("ǁ", At::Any, ""),
  ("ǂ", At::Any, ""),
  ("ǃ", At::Any, ""),
  ("ɂ", At::Any, ""),
  ("ʕ", At::Any, ""),
  // ICU4X: closest letters by shape, where `any_ascii` goes by sound ("ŋ" is "n" instead of "ng").
  ("ŋ", At::Any, "n"),
  ("ƕ", At::Any, "hv"),
  ("ƣ", At::Any, "oi"),
  ("ẜ", At::Any, "s"),
  ("ẝ", At::Any, "s"),
];

/// Rules of a language, applied to the words holding one of its distinctive letters.
const VARIANTS: &[(&str, Rules)] = &[
  // Serbian and Macedonian
  ("ђћџљњјѓќѕ", &[("ш", At::Any, "s"), ("ч", At::Any, "c"), ("ж", At::Any, "z"), ("ц", At::Any, "c")]),
  // Ukrainian and Belarusian
  ("іїєґў", &[("г", At::Any, "h"), ("и", At::Any, "y")]),
];

const HANGUL_SYLLABLES: std::ops::RangeInclusive<char> = '가'..='힣';

/// Position of the initial consonant of syllables that start with a vowel, before which any final
/// consonant is ambiguous.
const HANGUL_SILENT_INITIAL: u32 = 11;

/// Hangul final consonants and the initial consonants they would be misread with, by their position
/// in Unicode's syllable composition.
///
/// ICU4X separates those with a hyphen, which `any_ascii` does not: "각아" is "gag-a", as "gaga" is
/// "가가". The pairs were obtained by comparing rigour's output for all of them.
const HANGUL_AMBIGUOUS: &[(u32, &[u32])] = &[
  (3, &[9, 10]),
  (5, &[12, 13]),
  (9, &[0]),
  (11, &[7]),
  (12, &[9, 10]),
  (13, &[16]),
  (14, &[17]),
  (18, &[9, 10]),
  (19, &[9, 10]),
  (21, &[0]),
  (22, &[12]),
  (24, &[1, 15]),
  (25, &[16]),
  (26, &[17]),
];

/// Transliterates casefolded text to ASCII the way rigour does, or returns `None` if it
/// contains a script that cannot be reasonably latinized.
pub(crate) fn maybe_ascii(text: &str) -> Option<String> {
  if text.is_ascii() {
    return Some(text.to_string());
  }

  if scripts(text).any(|script| !LATINIZE_SCRIPTS.contains(&script)) {
    return None;
  }

  let chars = text.nfc().map(strip_greek_accent).collect::<Vec<_>>();
  let mut output = String::with_capacity(text.len());

  for word in chars.chunk_by(|lhs, rhs| lhs.is_alphabetic() == rhs.is_alphabetic()) {
    push_word(&mut output, word);
  }

  Some(any_ascii(&output))
}

fn strip_greek_accent(ch: char) -> char {
  if !matches!(ch, '\u{0370}'..='\u{03FF}' | '\u{1F00}'..='\u{1FFF}') {
    return ch;
  }

  std::iter::once(ch).nfd().filter(|ch| *ch == DIAERESIS || !is_combining_mark(*ch)).nfc().next().unwrap_or(ch)
}

fn push_word(output: &mut String, word: &[char]) {
  let variant = VARIANTS
    .iter()
    .find(|(markers, _)| word.iter().any(|ch| markers.contains(*ch)))
    .map_or(&[] as Rules, |(_, rules)| rules);

  let mut index = 0;

  while index < word.len() {
    if let Some((length, replacement)) = match_rule(variant, word, index).or_else(|| match_rule(RULES, word, index)) {
      output.push_str(replacement);
      index += length;
      continue;
    }

    if index > 0 && is_ambiguous_hangul(word[index - 1], word[index]) {
      output.push('-');
    }

    // Syllables are capitalized by `any_ascii` to tell them apart ("SeoUl"), but not by ICU4X.
    if HANGUL_SYLLABLES.contains(&word[index]) {
      output.push_str(&any_ascii_char(word[index]).to_ascii_lowercase());
    } else {
      output.push(word[index]);
    }

    index += 1;
  }
}

fn match_rule(rules: Rules, word: &[char], index: usize) -> Option<(usize, &'static str)> {
  rules.iter().find_map(|(key, at, replacement)| {
    let length = key.chars().count();

    let positioned = match at {
      At::Any => true,
      At::WordStart => index == 0,
      At::WordEnd => index + length == word.len(),
    };

    (positioned && word[index..].iter().take(length).copied().eq(key.chars())).then_some((length, *replacement))
  })
}

fn is_ambiguous_hangul(previous: char, current: char) -> bool {
  if !HANGUL_SYLLABLES.contains(&previous) || !HANGUL_SYLLABLES.contains(&current) {
    return false;
  }

  let last = (previous as u32 - *HANGUL_SYLLABLES.start() as u32) % 28;
  let initial = (current as u32 - *HANGUL_SYLLABLES.start() as u32) / 588;

  last != 0 && (initial == HANGUL_SILENT_INITIAL || HANGUL_AMBIGUOUS.iter().any(|(ambiguous, initials)| *ambiguous == last && initials.contains(&initial)))
}

#[cfg(test)]
mod tests {
  use pyo3::Python;

  use crate::{matching::text::casefold, tests::python::rigour_maybe_ascii};

  #[test]
  fn maybe_ascii() {
    assert_eq!(super::maybe_ascii("fargo").as_deref(), Some("fargo"));
    assert_eq!(super::maybe_ascii("북경").as_deref(), Some("buggyeong"));
    assert_eq!(super::maybe_ascii("각아").as_deref(), Some("gag-a"));
    assert_eq!(super::maybe_ascii("北京"), None);
    assert_eq!(super::maybe_ascii("شارع"), None);
  }

  /// Rigour leaves some rare letters as is while `any_ascii` latinizes them, so those are skipped.
  /// "Ʀ" and phonetic letters are not covered, as ICU4X turns some of them into capitals.
  #[test]
  #[serial_test::serial]
  fn against_rigour() {
    Python::initialize();

    let ranges = [
      0x00C0..=0x01A5u32,
      0x01A7..=0x024F,
      0x0370..=0x03FF,
      0x0400..=0x052F,
      0x0531..=0x058F,
      0x10D0..=0x10FF,
      0x1E00..=0x1EFF,
      0x1F00..=0x1FFF,
    ];

    let letters = ranges
      .into_iter()
      .flatten()
      .filter_map(char::from_u32)
      .filter(|ch| ch.is_alphabetic())
      .map(|ch| casefold(&ch.to_string()));

    let words = [
      "шоссе тверская махачкала харьков ёлкина иртышский ходорковский дмитрий андрей подъезд київ їжака єдності григорія вулиця",
      "београд милошевића љубљана ђорђе αθήνα μπουμπουλίνας ευαγγελισμού βουλιαγμένης παπανδρέου χρήστος αύρα παϊσιος άγγελος σφίγξ συγχρονος",
      "თბილისი წყალი ყვარელი երևան երեւան գեւորգ հարությունյան պաուլ ուզունյան խաչատրյան պետրոսյան 서울 강남구 김정은 독립문 북경 strasse łódź ərdəbil đorđe қазақстан ñandú žižkov",
    ];

    let inputs = letters.chain(words.iter().flat_map(|words| words.split(' ')).map(str::to_string)).collect::<Vec<_>>();
    let expected = rigour_maybe_ascii(&inputs).unwrap();

    let differences = inputs
      .iter()
      .zip(expected)
      .map(|(input, expected)| (input, super::maybe_ascii(input).unwrap_or_default(), expected))
      .filter(|(_, actual, expected)| expected.is_ascii() && actual != expected)
      .collect::<Vec<_>>();

    assert!(differences.is_empty(), "{} differences: {differences:?}", differences.len());
  }
}
