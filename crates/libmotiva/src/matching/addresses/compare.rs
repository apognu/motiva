use itertools::Itertools;

use crate::matching::addresses::analyze::{AddressToken, TokenClass, analyze};

/// Edit budget, relative to the shorter token, beyond which two tokens do not align.
const MAX_EDITS_PCT: f64 = 0.30;
/// Similarity of tokens equivalent through their class without being equal ("boulevard" and "blvd").
const ALIAS_SIM: f64 = 0.90;
/// Penalty for each pair of numbers present on only one side each, a strong negative signal.
const NUMBER_MISMATCH_PENALTY: f64 = 0.7;

#[derive(Debug, PartialEq)]
pub(crate) struct AddressMatch {
  pub(crate) score: f64,
  /// How tokens were aligned, only described when asked to explain the match.
  pub(crate) detail: Option<String>,
}

struct Alignment {
  score: f64,
  pairs: Vec<(usize, usize)>,
}

/// Compares every query address with every result address and returns the best pair, or `None`
/// if either side has nothing to analyze.
pub(crate) fn match_many<S: AsRef<str>>(queries: &[S], results: &[S], explain: bool) -> Option<AddressMatch> {
  let queries = queries.iter().filter_map(|query| analyze(query.as_ref())).collect::<Vec<_>>();
  let results = results.iter().filter_map(|result| analyze(result.as_ref())).collect::<Vec<_>>();

  let mut best: Option<(Alignment, &[AddressToken], &[AddressToken])> = None;

  'outer: for query in &queries {
    for result in &results {
      let alignment = align_tokens(query, result);

      if best.as_ref().is_none_or(|(best, _, _)| alignment.score > best.score) {
        let perfect = alignment.score >= 1.0;

        best = Some((alignment, query, result));

        if perfect {
          break 'outer;
        }
      }
    }
  }

  best.map(|(alignment, query, result)| AddressMatch {
    score: alignment.score,
    detail: explain.then(|| describe(query, result, &alignment.pairs)),
  })
}

/// Greedily aligns the most similar token pairs first, weighting each token by its length.
fn align_tokens(query: &[AddressToken], result: &[AddressToken]) -> Alignment {
  let total: usize = query.iter().chain(result).map(token_length).sum();

  if total == 0 {
    return Alignment { score: 0.0, pairs: vec![] };
  }

  let candidates = query
    .iter()
    .enumerate()
    .cartesian_product(result.iter().enumerate())
    .map(|((qi, lhs), (ri, rhs))| (pair_similarity(lhs, rhs), qi, ri))
    .filter(|(similarity, _, _)| *similarity > 0.0)
    .sorted_by(|lhs, rhs| rhs.0.total_cmp(&lhs.0).then(lhs.1.cmp(&rhs.1)).then(lhs.2.cmp(&rhs.2)));

  let mut query_used = vec![false; query.len()];
  let mut result_used = vec![false; result.len()];
  let mut pairs = Vec::new();
  let mut matched = 0.0;

  for (similarity, qi, ri) in candidates {
    if query_used[qi] || result_used[ri] {
      continue;
    }

    query_used[qi] = true;
    result_used[ri] = true;
    pairs.push((qi, ri));
    matched += similarity * (token_length(&query[qi]) + token_length(&result[ri])) as f64;
  }

  let unmatched_numbers = |tokens: &[AddressToken], used: &[bool]| tokens.iter().zip(used).filter(|(token, used)| !**used && matches!(token.class, TokenClass::Number { .. })).count();

  let penalty = NUMBER_MISMATCH_PENALTY * unmatched_numbers(query, &query_used).min(unmatched_numbers(result, &result_used)) as f64;

  Alignment {
    score: (matched / total as f64 - penalty).max(0.0),
    pairs,
  }
}

fn token_length(token: &AddressToken) -> usize {
  token.comparable.chars().count()
}

/// Numbers match exactly or not at all, keywords and territories match on their canonical form.
fn pair_similarity(lhs: &AddressToken, rhs: &AddressToken) -> f64 {
  let alias = || if lhs.comparable == rhs.comparable { 1.0 } else { ALIAS_SIM };

  match (&lhs.class, &rhs.class) {
    (TokenClass::Number { digits: lhs }, TokenClass::Number { digits: rhs }) => (lhs == rhs) as u8 as f64,
    (TokenClass::Keyword { canonical: lhs }, TokenClass::Keyword { canonical: rhs }) if lhs == rhs => alias(),
    (TokenClass::Territory { codes: lhs }, TokenClass::Territory { codes: rhs }) if lhs.iter().any(|code| rhs.contains(code)) => alias(),
    _ => token_similarity(&lhs.comparable, &rhs.comparable),
  }
}

fn token_similarity(lhs: &str, rhs: &str) -> f64 {
  let (lhs_length, rhs_length) = (lhs.chars().count(), rhs.chars().count());

  if lhs_length == 0 || rhs_length == 0 {
    return 0.0;
  }

  let cutoff = (lhs_length.min(rhs_length) as f64 * MAX_EDITS_PCT).ceil() as usize;
  let distance = strsim::levenshtein(lhs, rhs);

  if distance > cutoff {
    return 0.0;
  }

  1.0 - distance as f64 / lhs_length.max(rhs_length) as f64
}

/// Lists aligned tokens in query order (`a~b` when they differ), then query-only (`-a`) and result-only (`+b`) tokens.
fn describe(query: &[AddressToken], result: &[AddressToken], pairs: &[(usize, usize)]) -> String {
  let aligned = pairs.iter().sorted_by_key(|(qi, _)| *qi).map(|(qi, ri)| {
    let (lhs, rhs) = (&query[*qi].comparable, &result[*ri].comparable);

    if lhs == rhs { lhs.to_string() } else { format!("{lhs}~{rhs}") }
  });

  let query_only = query
    .iter()
    .enumerate()
    .filter(|(qi, _)| !pairs.iter().any(|(aligned, _)| aligned == qi))
    .map(|(_, token)| format!("-{}", token.comparable));

  let result_only = result
    .iter()
    .enumerate()
    .filter(|(ri, _)| !pairs.iter().any(|(_, aligned)| aligned == ri))
    .map(|(_, token)| format!("+{}", token.comparable));

  aligned.chain(query_only).chain(result_only).join(" ")
}

#[cfg(test)]
mod tests {
  use super::match_many;

  fn compare(query: &str, result: &str) -> f64 {
    match_many(&[query], &[result], false).map_or(0.0, |m| m.score)
  }

  fn detail(query: &str, result: &str) -> String {
    match_many(&[query], &[result], true).unwrap().detail.unwrap()
  }

  #[test]
  fn identical_addresses() {
    assert_eq!(compare("Bahnhofstr. 12, Berlin", "Bahnhofstr. 12, Berlin"), 1.0);
    assert_eq!(compare("BAHNHOFSTR 12 BERLIN", "bahnhofstr. 12, berlin"), 1.0);
    assert_eq!(compare("Bahnhofstr. 12, 10115 Berlin", "10115 Berlin, Bahnhofstr. 12"), 1.0);
    assert_eq!(compare("شارع الملك فهد ١٧", "شارع الملك فهد 17"), 1.0);
  }

  #[test]
  fn similar_addresses() {
    assert!(compare("Тверская 4, Москва", "Tverskaya 4, Moskva") > 0.8);
    assert!(compare("Тверская Д.17, Москва", "Tverskaya 17, Moskva") > 0.7);
    assert!(compare("PO Box 7155, Damascus, Syria", "PO Box 7155, Damascus, Syrian Arab Republic") > 0.9);
    assert!(compare("30th Ave, Fargo", "30 Ave, Fargo") > 0.9);

    let typo = compare("Bahnhofstrasse 12, Berlin", "Bahnhofstrase 12, Berlin");

    assert!(typo > 0.9 && typo < 1.0);

    let alias = compare("Sunset Boulevard 12, Los Angeles", "Sunset Blvd 12, Los Angeles");

    assert!(alias > 0.95 && alias < 1.0);
  }

  #[test]
  fn different_addresses() {
    assert!(compare("Bahnhofstr. 12, Berlin", "Calle Mayor 3, Madrid") < 0.2);
    assert!(compare("Bahnhofstr. 12, Berlin", "Bahnhofstr. 14, Berlin") < 0.95);

    let mismatch = compare("Hauptstr. 5, 10115 Berlin", "Hauptstr. 7, 10115 Berlin");
    let subset = compare("Hauptstr. 5, 10115 Berlin", "Hauptstr., 10115 Berlin");

    assert!(mismatch < 0.5);
    assert!(subset > mismatch + 0.3);
  }

  #[test]
  fn best_pair() {
    let best = match_many(&["Calle Mayor 3, Madrid", "Bahnhofstr. 12, Berlin"], &["Rue de Rivoli 1, Paris", "Bahnhofstr. 12, Berlin"], true).unwrap();

    assert_eq!(best.score, 1.0);
    assert_eq!(best.detail.as_deref(), Some("bahnhofstr 12 berlin"));

    assert_eq!(match_many::<&str>(&[], &["Bahnhofstr. 12, Berlin"], true), None);
    assert_eq!(match_many(&[" ,,, "], &["Bahnhofstr. 12, Berlin"], true), None);
  }

  #[test]
  fn details() {
    let unrelated = detail("Bahnhofstr. 12, Berlin", "Calle Mayor 3, Madrid");

    assert!(unrelated.starts_with('-') && unrelated.contains("+calle"));

    assert_eq!(detail("Sunset Boulevard 12, Los Angeles", "Sunset Blvd 12, LA"), "sunset boulevard~blvd 12 -los -angeles +la");
    assert_eq!(detail("Bahnhofstrasse 12, Berlin", "Bahnhofstrase 12, Berlin"), "bahnhofstrasse~bahnhofstrase 12 berlin");
    assert_eq!(detail("Hauptstr. 5, 10115 Berlin", "Hauptstr. 7, 10115 Berlin"), "hauptstr 10115 berlin -5 +7");
    assert_eq!(detail("Bahnhofstr. 12, 10115 Berlin", "10115 Berlin, Bahnhofstr. 12"), "bahnhofstr 12 10115 berlin");
  }

  #[test]
  fn nomenklatura_parity() {
    let matched = match_many(&["No.3, Chabanais avenue, 103-222, Los Angeles"], &["3 Chabanais ave, 103222, Los Angeles"], true).unwrap();

    assert!((matched.score - 0.098).abs() < 0.001, "{}", matched.score);
    assert_eq!(matched.detail.as_deref(), Some("no 3~3 chabanais avenue~ave los angeles -103 -222 +103222"));
  }
}
